package lsv2

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dtos "github.com/splitio/go-split-commons/v10/dtos/lsv2"
)

func TestContentDownloadStreamsRawGzipToTempFile(t *testing.T) {
	content := gzipBytes(t, "a\nb\n")
	token := testJWT("token")
	baseline := tempPaths(t)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.RequestURI() != "/content/opaque?version=2" {
			t.Errorf("URI=%q", request.URL.RequestURI())
		}
		if request.Header.Get("Authorization") != "Bearer "+token {
			t.Errorf("authorization=%q", request.Header.Get("Authorization"))
		}
		if request.Header.Get("Accept-Encoding") != "" {
			t.Errorf("Accept-Encoding=%q", request.Header.Get("Accept-Encoding"))
		}
		if request.Header.Get("SplitSDKClientKey") != "" || request.Header.Get("SplitSDKAuthorization") != "" {
			t.Error("SDK key headers were sent")
		}
		writer.Header().Set("Content-Encoding", "gzip")
		_, _ = writer.Write(content)
	}))
	defer server.Close()

	client := NewContentClient(server.URL, server.Client(), newTokenSource(token))
	result, err := client.Download(contentFile(server.URL+"/content/opaque?version=2", content, 1))
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeSuccess || result.Size != int64(len(content)) {
		t.Fatalf("result=%+v", result)
	}
	downloaded, readErr := os.ReadFile(result.Path)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !bytes.Equal(downloaded, content) {
		t.Fatal("content was decompressed or changed")
	}
	os.Remove(result.Path)
	assertNoNewTempFiles(t, baseline)
}

func TestPreRolloutSkipsHashAndGzipSniffWithoutContentEncoding(t *testing.T) {
	content := gzipBytes(t, "pre-rollout")
	baseline := tempPaths(t)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		_, _ = writer.Write(content)
	}))
	defer server.Close()

	file := contentFile(server.URL, content, 0)
	file.Hash = ""
	client := NewContentClient(server.URL, server.Client(), newTokenSource(testJWT("token")))
	result, err := client.Download(file)
	if err != nil {
		t.Fatal(err)
	}
	downloaded, readErr := os.ReadFile(result.Path)
	if readErr != nil || !bytes.Equal(downloaded, content) {
		t.Fatalf("content mismatch: %v", readErr)
	}
	os.Remove(result.Path)
	assertNoNewTempFiles(t, baseline)
}

func TestContentVerificationFailures(t *testing.T) {
	plain := []byte("plain")
	compressed := gzipBytes(t, "gzip")
	tests := []struct {
		name        string
		content     []byte
		compression int
		mutate      func(*dtos.File)
		reason      string
	}{
		{
			name: "truncated body", content: plain, compression: 0,
			mutate: func(file *dtos.File) { file.Size++ }, reason: SizeMismatch,
		},
		{
			name: "wrong hash", content: plain, compression: 0,
			mutate: func(file *dtos.File) { file.Hash = hashBytes([]byte("different")) }, reason: HashMismatch,
		},
		{
			name: "missing gzip magic", content: plain, compression: 1,
			reason: FormatMismatch,
		},
		{
			name: "unexpected gzip magic", content: compressed, compression: 0,
			reason: FormatMismatch,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			baseline := tempPaths(t)
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				_, _ = writer.Write(test.content)
			}))
			defer server.Close()
			file := contentFile(server.URL, test.content, test.compression)
			if test.mutate != nil {
				test.mutate(file)
			}
			client := NewContentClient(server.URL, server.Client(), newTokenSource(testJWT("token")))
			_, err := client.Download(file)
			if err == nil || err.Reason != test.reason || err.Retryable {
				t.Fatalf("error=%+v", err)
			}
			assertNoNewTempFiles(t, baseline)
		})
	}
}

func TestContentRejectsInvalidMetadataBeforeRequest(t *testing.T) {
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		atomic.AddInt32(&requests, 1)
	}))
	defer server.Close()
	content := []byte("content")
	client := NewContentClient(server.URL, server.Client(), newTokenSource(testJWT("token")))

	unsupported := contentFile(server.URL, content, 2)
	if _, err := client.Download(unsupported); err == nil || err.Reason != FormatMismatch {
		t.Fatalf("unsupported compression error=%+v", err)
	}
	missingHash := contentFile(server.URL, content, 1)
	missingHash.Hash = ""
	if _, err := client.Download(missingHash); err == nil || err.Reason != dtos.DTOMalformed {
		t.Fatalf("missing hash error=%+v", err)
	}
	negativeSize := contentFile(server.URL, content, 0)
	negativeSize.Size = -1
	if _, err := client.Download(negativeSize); err == nil || err.Reason != SizeMismatch {
		t.Fatalf("negative size error=%+v", err)
	}
	if requests != 0 {
		t.Fatalf("requests=%d", requests)
	}
}

func TestContentStatusMapping(t *testing.T) {
	tests := []struct {
		name      string
		status    int
		outcome   Outcome
		reason    string
		retryable bool
	}{
		{name: "not found", status: 404, outcome: OutcomeContentNotFound},
		{name: "forbidden", status: 403, outcome: OutcomeForbidden},
		{name: "unavailable", status: 503, reason: "http_503", retryable: true},
		{name: "bad request", status: 400, reason: "http_400"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				if test.status == 503 {
					writer.Header().Set("Retry-After", "9")
				}
				writer.WriteHeader(test.status)
			}))
			defer server.Close()
			file := contentFile(server.URL, []byte{}, 0)
			client := NewContentClient(server.URL, server.Client(), newTokenSource(testJWT("token")))
			result, err := client.Download(file)
			if test.outcome != "" {
				if err != nil || result.Outcome != test.outcome {
					t.Fatalf("result=%+v error=%+v", result, err)
				}
				return
			}
			if err == nil || err.Reason != test.reason || err.Retryable != test.retryable {
				t.Fatalf("error=%+v", err)
			}
			if test.status == 503 && (err.RetryAfter == nil || *err.RetryAfter.DelaySeconds != 9) {
				t.Fatalf("Retry-After=%+v", err.RetryAfter)
			}
		})
	}
}

func TestContentUnauthorizedRefreshesOnce(t *testing.T) {
	stale := testJWT("stale")
	refreshed := testJWT("refreshed")
	content := []byte("content")
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		call := atomic.AddInt32(&requests, 1)
		if call == 1 {
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		if request.Header.Get("Authorization") != "Bearer "+refreshed {
			t.Errorf("authorization=%q", request.Header.Get("Authorization"))
		}
		_, _ = writer.Write(content)
	}))
	defer server.Close()

	client := NewContentClient(server.URL, server.Client(), newTokenSource(stale, refreshed))
	result, err := client.Download(contentFile(server.URL, content, 0))
	if err != nil {
		t.Fatal(err)
	}
	os.Remove(result.Path)
	if requests != 2 {
		t.Fatalf("requests=%d", requests)
	}
}

func TestContentJWTIsNotForwardedToDifferentHost(t *testing.T) {
	content := []byte("public")
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "" {
			t.Error("JWT was forwarded to a different host")
		}
		_, _ = writer.Write(content)
	}))
	defer server.Close()

	baseURL := strings.Replace(server.URL, "127.0.0.1", "localhost", 1)
	client := NewContentClient(baseURL, server.Client(), newTokenSource(testJWT("token")))
	result, err := client.Download(contentFile(server.URL, content, 0))
	if err != nil {
		t.Fatal(err)
	}
	os.Remove(result.Path)
}

func TestContentJWTIsNotForwardedOnSchemeDowngrade(t *testing.T) {
	content := []byte("public")
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "" {
			t.Error("JWT was forwarded over a downgraded scheme")
		}
		_, _ = writer.Write(content)
	}))
	defer server.Close()

	baseURL := "https://" + strings.TrimPrefix(server.URL, "http://")
	client := NewContentClient(baseURL, server.Client(), newTokenSource(testJWT("token")))
	result, err := client.Download(contentFile(server.URL, content, 0))
	if err != nil {
		t.Fatal(err)
	}
	os.Remove(result.Path)
}

func TestContentRedirectsAreNotFollowed(t *testing.T) {
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		call := atomic.AddInt32(&requests, 1)
		if call == 1 {
			writer.Header().Set("Location", "/other")
			writer.WriteHeader(http.StatusFound)
			return
		}
		t.Error("redirect was followed")
	}))
	defer server.Close()

	client := NewContentClient(server.URL, server.Client(), newTokenSource(testJWT("token")))
	_, err := client.Download(contentFile(server.URL, []byte{}, 0))
	if err == nil || err.Reason != "http_302" || requests != 1 {
		t.Fatalf("error=%+v requests=%d", err, requests)
	}
}

func TestContentStalledReadTimesOut(t *testing.T) {
	baseline := tempPaths(t)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		_, _ = writer.Write([]byte("first"))
		if flusher, ok := writer.(http.Flusher); ok {
			flusher.Flush()
		}
		select {
		case <-request.Context().Done():
		case <-time.After(2 * time.Second):
			t.Error("server did not observe request cancellation")
		}
	}))
	defer server.Close()

	client := NewContentClient(server.URL, server.Client(), newTokenSource(testJWT("token")))
	client.idleTimeout = 50 * time.Millisecond
	started := time.Now()
	_, err := client.Download(contentFile(server.URL, make([]byte, 1024), 0))
	if err == nil || err.Reason != Network || !err.Retryable {
		t.Fatalf("error=%+v", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("stalled read took %s to time out", elapsed)
	}
	assertNoNewTempFiles(t, baseline)
}

func TestContentNetworkFailureIsRetryable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {}))
	client := NewContentClient(server.URL, server.Client(), newTokenSource(testJWT("token")))
	server.Close()
	_, err := client.Download(contentFile(server.URL, []byte{}, 0))
	if err == nil || err.Reason != Network || !err.Retryable {
		t.Fatalf("error=%+v", err)
	}
}

func TestContentClientTimeoutsAndCompression(t *testing.T) {
	client := NewContentClient("", nil, nil)
	if client.client.client.Timeout != 0 {
		t.Fatalf("total timeout=%s", client.client.client.Timeout)
	}
	transport := client.client.client.Transport.(*http.Transport)
	if !transport.DisableCompression || transport.IdleConnTimeout != contentIdleTimeout || transport.DialContext == nil {
		t.Fatalf("transport=%+v", transport)
	}
}

func contentFile(target string, content []byte, compression int) *dtos.File {
	return &dtos.File{
		URL:         target,
		Compression: compression,
		Size:        int64(len(content)),
		Hash:        hashBytes(content),
	}
}

func hashBytes(content []byte) string {
	digest := sha256.Sum256(content)
	return base64.StdEncoding.EncodeToString(digest[:])
}

func gzipBytes(t *testing.T, value string) []byte {
	var output bytes.Buffer
	writer := gzip.NewWriter(&output)
	if _, err := writer.Write([]byte(value)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return output.Bytes()
}

func tempPaths(t *testing.T) map[string]struct{} {
	matches, err := filepath.Glob(filepath.Join(os.TempDir(), "lsv2-content-*"))
	if err != nil {
		t.Fatal(err)
	}
	paths := make(map[string]struct{}, len(matches))
	for _, path := range matches {
		paths[path] = struct{}{}
	}
	return paths
}

func assertNoNewTempFiles(t *testing.T, baseline map[string]struct{}) {
	for path := range tempPaths(t) {
		if _, existed := baseline[path]; !existed {
			t.Errorf("temporary file was not cleaned up: %s", path)
		}
	}
}

func TestContentRetryAfterHTTPDate(t *testing.T) {
	now := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Retry-After", now.Add(11*time.Second).Format(http.TimeFormat))
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	client := NewContentClient(server.URL, server.Client(), newTokenSource(testJWT("token")))
	client.now = func() time.Time { return now }
	_, err := client.Download(contentFile(server.URL, []byte{}, 0))
	if err == nil || err.RetryAfter == nil || err.RetryAfter.DelaySeconds == nil || *err.RetryAfter.DelaySeconds != 11 {
		t.Fatalf("Retry-After=%+v", err)
	}
}
