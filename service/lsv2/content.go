package lsv2

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/splitio/go-split-commons/v10/auth/tokensource"
	dtos "github.com/splitio/go-split-commons/v10/dtos/lsv2"
)

const (
	compressionGzip       = 1
	contentConnectTimeout = 10 * time.Second
	contentIdleTimeout    = 30 * time.Second
)

// ContentResult is a verified temp-file download. The caller owns Path and must
// remove it after applying the content.
type ContentResult struct {
	Outcome Outcome
	Path    string
	Size    int64
}

// ContentClient downloads and verifies version 2 content artifacts.
type ContentClient struct {
	baseURL     string
	client      *authenticatedClient
	now         func() time.Time
	idleTimeout time.Duration
}

// NewContentClient builds a content client with compression and redirects
// disabled. It has connect and idle timeouts but no total request timeout.
func NewContentClient(baseURL string, httpClient *http.Client, tokens *tokensource.TokenSource) *ContentClient {
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	clientCopy := *httpClient
	clientCopy.Timeout = 0
	clientCopy.CheckRedirect = noRedirect

	switch configured := clientCopy.Transport.(type) {
	case nil:
		clientCopy.Transport = rawContentTransport(http.DefaultTransport.(*http.Transport))
	case *http.Transport:
		clientCopy.Transport = rawContentTransport(configured)
	default:
		// Custom RoundTrippers control their own compression behavior.
	}

	return &ContentClient{
		baseURL:     baseURL,
		client:      &authenticatedClient{client: &clientCopy, tokens: tokens},
		now:         time.Now,
		idleTimeout: contentIdleTimeout,
	}
}

// Download streams file to a temporary file while computing its size and
// SHA-256 digest. Verification failures remove the temporary file.
func (c *ContentClient) Download(file *dtos.File) (*ContentResult, *Error) {
	if file == nil {
		return nil, &Error{Reason: "invalid_url", Retryable: false}
	}
	if file.Size < 0 {
		return nil, &Error{Reason: SizeMismatch, Retryable: false}
	}
	if file.Compression != dtos.CompressionNone && file.Compression != compressionGzip {
		return nil, &Error{Reason: FormatMismatch, Retryable: false}
	}
	if file.Compression != dtos.CompressionNone && file.Hash == "" {
		return nil, &Error{Reason: dtos.DTOMalformed, Retryable: false}
	}

	target, base, err := contentURLs(c.baseURL, file.URL)
	if err != nil {
		return nil, &Error{Reason: "invalid_url", Retryable: false, Cause: err}
	}
	authorize := strings.EqualFold(target.Scheme, base.Scheme) && strings.EqualFold(target.Host, base.Host)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	timer := time.AfterFunc(c.idleTimeout, cancel)
	defer timer.Stop()
	response, requestErr := c.client.getContext(ctx, target.String(), authorize)
	if requestErr != nil {
		switch requestErr.StatusCode {
		case http.StatusNotFound:
			return &ContentResult{Outcome: OutcomeContentNotFound}, nil
		case http.StatusForbidden:
			return &ContentResult{Outcome: OutcomeForbidden}, nil
		default:
			return nil, retryAfter(requestErr, c.now())
		}
	}
	body := &idleReadCloser{ReadCloser: response.Body, timer: timer, timeout: c.idleTimeout}
	defer body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, &Error{Reason: "http_" + strconv.Itoa(response.StatusCode), StatusCode: response.StatusCode, Retryable: false}
	}

	temporary, err := os.CreateTemp("", "lsv2-content-*")
	if err != nil {
		return nil, &Error{Reason: "io", Retryable: false, Cause: err}
	}
	path := temporary.Name()
	cleanup := func() {
		temporary.Close()
		os.Remove(path)
	}

	digest := sha256.New()
	writer := io.MultiWriter(temporary, digest)
	buffer := make([]byte, 32*1024)
	var prefix [2]byte
	prefixSize := 0
	actualSize := int64(0)
	for {
		read, readErr := body.Read(buffer)
		if read > 0 {
			if prefixSize < len(prefix) {
				prefixSize += copy(prefix[prefixSize:], buffer[:read])
			}
			actualSize += int64(read)
			if actualSize > file.Size {
				cleanup()
				return nil, &Error{Reason: SizeMismatch, Retryable: false}
			}
			if _, err := writer.Write(buffer[:read]); err != nil {
				cleanup()
				return nil, &Error{Reason: "io", Retryable: false, Cause: err}
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			cleanup()
			return nil, &Error{Reason: Network, Retryable: true, Cause: readErr}
		}
	}
	if actualSize != file.Size {
		cleanup()
		return nil, &Error{Reason: SizeMismatch, Retryable: false}
	}

	preRollout := file.Compression == dtos.CompressionNone && file.Hash == ""
	if !preRollout {
		actualHash := base64.StdEncoding.EncodeToString(digest.Sum(nil))
		if actualHash != file.Hash {
			cleanup()
			return nil, &Error{Reason: HashMismatch, Retryable: false}
		}
		gzipMagic := prefixSize == len(prefix) && prefix[0] == 0x1f && prefix[1] == 0x8b
		if (file.Compression == compressionGzip) != gzipMagic {
			cleanup()
			return nil, &Error{Reason: FormatMismatch, Retryable: false}
		}
	}
	if err := temporary.Close(); err != nil {
		os.Remove(path)
		return nil, &Error{Reason: "io", Retryable: false, Cause: err}
	}
	return &ContentResult{Outcome: OutcomeSuccess, Path: path, Size: actualSize}, nil
}

type idleReadCloser struct {
	io.ReadCloser
	timer   *time.Timer
	timeout time.Duration
}

func (r *idleReadCloser) Read(buffer []byte) (int, error) {
	read, err := r.ReadCloser.Read(buffer)
	if read > 0 {
		r.timer.Reset(r.timeout)
	}
	return read, err
}

func (r *idleReadCloser) Close() error {
	r.timer.Stop()
	return r.ReadCloser.Close()
}

func rawContentTransport(base *http.Transport) *http.Transport {
	transport := base.Clone()
	transport.DisableCompression = true
	transport.IdleConnTimeout = contentIdleTimeout
	transport.DialContext = (&net.Dialer{Timeout: contentConnectTimeout}).DialContext
	return transport
}

func contentURLs(baseURL string, rawTarget string) (*url.URL, *url.URL, error) {
	base, err := url.Parse(baseURL)
	if err != nil {
		return nil, nil, err
	}
	target, err := url.Parse(rawTarget)
	if err != nil {
		return nil, nil, err
	}
	if !target.IsAbs() || target.Host == "" || (target.Scheme != "http" && target.Scheme != "https") {
		return nil, nil, &url.Error{Op: "parse", URL: rawTarget, Err: os.ErrInvalid}
	}
	return target, base, nil
}
