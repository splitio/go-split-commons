package lsv2

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/splitio/go-split-commons/v10/auth/tokensource"
	dtos "github.com/splitio/go-split-commons/v10/dtos/lsv2"
	"github.com/splitio/go-toolkit/v5/logging"
)

const rfdPath = "/v2/largeSegmentDefinition/"

// RFDResult is a successful RFD protocol outcome.
type RFDResult struct {
	Entry   *dtos.Entry
	Outcome Outcome
}

// RFDClient retrieves and validates version 2 definitions.
type RFDClient struct {
	baseURL string
	client  *authenticatedClient
	logger  logging.LoggerInterface
	now     func() time.Time
}

// NewRFDClient builds an RFD client with a configurable base URL. Redirects are
// disabled so bearer tokens cannot be forwarded by a redirect.
func NewRFDClient(baseURL string, httpClient *http.Client, tokens *tokensource.TokenSource, logger logging.LoggerInterface) *RFDClient {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	clientCopy := *httpClient
	clientCopy.CheckRedirect = noRedirect
	if logger == nil {
		logger = logging.NewLogger(&logging.LoggerOptions{LogLevel: logging.LevelNone})
	}
	return &RFDClient{
		baseURL: baseURL,
		client:  &authenticatedClient{client: &clientCopy, tokens: tokens},
		logger:  logger,
		now:     time.Now,
	}
}

// Fetch retrieves a definition by name, optionally using since for a 304 response.
func (c *RFDClient) Fetch(name string, since *int64) (*RFDResult, *Error) {
	target, err := rfdURL(c.baseURL, name, since)
	if err != nil {
		return nil, &Error{Reason: "invalid_url", Retryable: false, Cause: err}
	}

	response, requestErr := c.client.get(target, true)
	if requestErr != nil {
		return c.mapHTTPError(requestErr)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, &Error{Reason: "http_" + strconv.Itoa(response.StatusCode), StatusCode: response.StatusCode, Retryable: false}
	}

	entry := &dtos.Entry{}
	decoder := json.NewDecoder(response.Body)
	if err := decoder.Decode(entry); err != nil {
		return nil, decodeError(err)
	}
	var trailing interface{}
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, &Error{Reason: dtos.DTOMalformed, Retryable: false}
		}
		return nil, decodeError(err)
	}
	if reason := entry.Validate(); reason != "" {
		return nil, &Error{Reason: reason, Retryable: false}
	}
	return &RFDResult{Entry: entry, Outcome: OutcomeSuccess}, nil
}

func (c *RFDClient) mapHTTPError(err *Error) (*RFDResult, *Error) {
	switch err.StatusCode {
	case http.StatusNotModified:
		return &RFDResult{Outcome: OutcomeNotModified}, nil
	case http.StatusNotFound:
		return &RFDResult{Outcome: OutcomeNotReady}, nil
	case http.StatusForbidden:
		c.logger.Error("Large Segment RFD request failed with http_403")
	}
	return nil, retryAfter(err, c.now())
}

func rfdURL(baseURL string, name string, since *int64) (string, error) {
	target, err := url.Parse(baseURL)
	if err != nil {
		return "", err
	}
	if !target.IsAbs() || target.Host == "" {
		return "", errors.New("invalid RFD base URL")
	}
	target.RawPath = strings.TrimRight(target.EscapedPath(), "/") + rfdPath + url.PathEscape(name)
	target.Path = strings.TrimRight(target.Path, "/") + rfdPath + name
	if since != nil {
		query := target.Query()
		query.Set("since", strconv.FormatInt(*since, 10))
		target.RawQuery = query.Encode()
	}
	return target.String(), nil
}

func decodeError(err error) *Error {
	var syntaxError *json.SyntaxError
	var typeError *json.UnmarshalTypeError
	if errors.As(err, &syntaxError) || errors.As(err, &typeError) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return &Error{Reason: dtos.DTOMalformed, Retryable: false, Cause: err}
	}
	return &Error{Reason: Network, Retryable: true, Cause: err}
}
