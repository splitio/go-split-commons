package lsv2

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/splitio/go-split-commons/v10/auth/tokensource"
	dtos "github.com/splitio/go-split-commons/v10/dtos/lsv2"
	"github.com/splitio/go-toolkit/v5/logging"
)

const emptyDefinition = `{"v":"2.0","t":"LS_EMPTY","cn":42}`

func TestRFDFetchParsesDTOAndBuildsRequest(t *testing.T) {
	token := testJWT("one")
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		paths = append(paths, request.URL.RequestURI())
		if request.Header.Get("Authorization") != "Bearer "+token {
			t.Errorf("authorization=%q", request.Header.Get("Authorization"))
		}
		if request.Header.Get("SplitSDKClientKey") != "" || request.Header.Get("SplitSDKAuthorization") != "" {
			t.Error("SDK key headers were sent")
		}
		_, _ = writer.Write([]byte(emptyDefinition))
	}))
	defer server.Close()

	client := NewRFDClient(server.URL, server.Client(), newTokenSource(token), nil)
	since := int64(42)
	result, err := client.Fetch("vip /%?# ü", &since)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeSuccess || result.Entry.ChangeNumber != 42 || result.Entry.Type != dtos.TypeEmpty {
		t.Fatalf("unexpected result: %+v", result)
	}
	if _, err := client.Fetch("plain", nil); err != nil {
		t.Fatal(err)
	}
	if paths[0] != "/v2/largeSegmentDefinition/vip%20%2F%25%3F%23%20%C3%BC?since=42" {
		t.Fatalf("escaped path=%q", paths[0])
	}
	if paths[1] != "/v2/largeSegmentDefinition/plain" {
		t.Fatalf("plain path=%q", paths[1])
	}
}

func TestRFDUnauthorizedRefreshesOnce(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		stale := testJWT("stale")
		refreshed := testJWT("refreshed")
		var requests int32
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			call := atomic.AddInt32(&requests, 1)
			expected := stale
			if call == 2 {
				expected = refreshed
			}
			if request.Header.Get("Authorization") != "Bearer "+expected {
				t.Errorf("request %d authorization=%q", call, request.Header.Get("Authorization"))
			}
			if call == 1 {
				writer.WriteHeader(http.StatusUnauthorized)
				return
			}
			_, _ = writer.Write([]byte(emptyDefinition))
		}))
		defer server.Close()

		client := NewRFDClient(server.URL, server.Client(), newTokenSource(stale, refreshed), nil)
		if _, err := client.Fetch("segment", nil); err != nil {
			t.Fatal(err)
		}
		if requests != 2 {
			t.Fatalf("requests=%d", requests)
		}
	})

	t.Run("second unauthorized fails", func(t *testing.T) {
		stale := testJWT("stale")
		refreshed := testJWT("refreshed")
		var requests int32
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			atomic.AddInt32(&requests, 1)
			writer.WriteHeader(http.StatusUnauthorized)
		}))
		defer server.Close()

		client := NewRFDClient(server.URL, server.Client(), newTokenSource(stale, refreshed), nil)
		_, err := client.Fetch("segment", nil)
		if err == nil || err.Reason != "http_401" || err.Retryable || requests != 2 {
			t.Fatalf("error=%+v requests=%d", err, requests)
		}
	})

	t.Run("stale refresh failure stops retry", func(t *testing.T) {
		stale := testJWT("stale")
		var requests int32
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			atomic.AddInt32(&requests, 1)
			writer.WriteHeader(http.StatusUnauthorized)
		}))
		defer server.Close()

		client := NewRFDClient(server.URL, server.Client(), newTokenSource(stale), nil)
		_, err := client.Fetch("segment", nil)
		if err == nil || err.Reason != "stale_token" || !err.Retryable || requests != 1 {
			t.Fatalf("error=%+v requests=%d", err, requests)
		}
	})
}

func TestRFDStatusMapping(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		outcome    Outcome
		reason     string
		retryable  bool
		retryAfter bool
	}{
		{name: "not modified", status: 304, outcome: OutcomeNotModified},
		{name: "not ready", status: 404, outcome: OutcomeNotReady},
		{name: "forbidden", status: 403, reason: "http_403"},
		{name: "throttled", status: 429, reason: "http_429", retryable: true, retryAfter: true},
		{name: "unavailable", status: 503, reason: "http_503", retryable: true},
		{name: "bad gateway", status: 502, reason: "http_502", retryable: true},
		{name: "bad request", status: 400, reason: "http_400"},
		{name: "unexpected success", status: 204, reason: "http_204"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				if test.retryAfter {
					writer.Header().Set("Retry-After", "17")
				}
				writer.WriteHeader(test.status)
			}))
			defer server.Close()
			var logs bytes.Buffer
			logger := logging.NewLogger(&logging.LoggerOptions{LogLevel: logging.LevelAll, ErrorWriter: &logs})
			client := NewRFDClient(server.URL, server.Client(), newTokenSource(testJWT("token")), logger)

			result, err := client.Fetch("segment", nil)
			if test.outcome != "" {
				if err != nil || result.Outcome != test.outcome {
					t.Fatalf("result=%+v error=%+v", result, err)
				}
				return
			}
			if err == nil || err.Reason != test.reason || err.Retryable != test.retryable {
				t.Fatalf("error=%+v", err)
			}
			if test.retryAfter && (err.RetryAfter == nil || err.RetryAfter.DelaySeconds == nil || *err.RetryAfter.DelaySeconds != 17) {
				t.Fatalf("Retry-After=%+v", err.RetryAfter)
			}
			if test.status == 403 && !strings.Contains(logs.String(), "http_403") {
				t.Fatal("403 was not logged")
			}
		})
	}
}

func TestRFDInvalidDefinitions(t *testing.T) {
	tests := []struct {
		body   string
		reason string
	}{
		{body: "not-json", reason: dtos.DTOMalformed},
		{body: `{"v":2,"t":"LS_EMPTY","cn":42}`, reason: dtos.DTOMalformed},
		{body: `{"v":"3.0","t":"LS_EMPTY","cn":42}`, reason: dtos.DTOVersion},
		{body: `{"v":"2.0","t":"UNKNOWN","cn":42}`, reason: dtos.DTOType},
		{body: `{"v":"2.0","t":"LS_NEW_DEFINITION","cn":42}`, reason: dtos.DTOMalformed},
		{body: emptyDefinition + `{}`, reason: dtos.DTOMalformed},
	}
	for _, test := range tests {
		t.Run(test.body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				_, _ = writer.Write([]byte(test.body))
			}))
			defer server.Close()
			client := NewRFDClient(server.URL, server.Client(), newTokenSource(testJWT("token")), nil)
			_, err := client.Fetch("segment", nil)
			if err == nil || err.Reason != test.reason || err.Retryable {
				t.Fatalf("error=%+v", err)
			}
		})
	}
}

func TestRFDRejectsInvalidBaseURL(t *testing.T) {
	client := NewRFDClient("://invalid", nil, newTokenSource(testJWT("token")), nil)
	_, err := client.Fetch("segment", nil)
	if err == nil || err.Reason != "invalid_url" || err.Retryable {
		t.Fatalf("error=%+v", err)
	}
}

func TestRFDNetworkFailureIsRetryable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {}))
	client := NewRFDClient(server.URL, server.Client(), newTokenSource(testJWT("token")), nil)
	server.Close()
	_, err := client.Fetch("segment", nil)
	if err == nil || err.Reason != Network || !err.Retryable || err.Cause == nil {
		t.Fatalf("error=%+v", err)
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
	future := now.Add(15 * time.Second).Format(http.TimeFormat)
	past := now.Add(-time.Second).Format(http.TimeFormat)
	tests := []struct {
		value string
		delay *int64
	}{
		{value: "17", delay: int64Pointer(17)},
		{value: future, delay: int64Pointer(15)},
		{value: past, delay: int64Pointer(0)},
		{value: "invalid", delay: nil},
		{value: "17 seconds", delay: nil},
	}
	for _, test := range tests {
		t.Run(test.value, func(t *testing.T) {
			parsed := parseRetryAfter(test.value, now)
			if parsed.Value != test.value {
				t.Fatalf("value=%q", parsed.Value)
			}
			if test.delay == nil && parsed.DelaySeconds != nil {
				t.Fatalf("delay=%d", *parsed.DelaySeconds)
			}
			if test.delay != nil && (parsed.DelaySeconds == nil || *parsed.DelaySeconds != *test.delay) {
				t.Fatalf("delay=%v, want %d", parsed.DelaySeconds, *test.delay)
			}
		})
	}
}

func newTokenSource(tokens ...string) *tokensource.TokenSource {
	var calls int32
	return tokensource.New(func() (string, interface{}, error) {
		call := atomic.AddInt32(&calls, 1)
		index := int(call - 1)
		if index >= len(tokens) {
			index = len(tokens) - 1
		}
		return tokens[index], nil, nil
	})
}

var testExpiry int64 = 4000000000

func testJWT(signature string) string {
	expiresAt := atomic.AddInt64(&testExpiry, 1)
	payload := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"exp":%d}`, expiresAt)))
	return fmt.Sprintf("e30.%s.%s", payload, signature)
}

func int64Pointer(value int64) *int64 {
	return &value
}
