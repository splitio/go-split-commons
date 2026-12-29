// Package lsv2 provides HTTP clients for Large Segments v2 definitions and content.
package lsv2

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/splitio/go-split-commons/v10/auth/tokensource"
)

// Outcome identifies a non-error protocol result.
type Outcome string

const (
	// OutcomeSuccess indicates a successful definition or download.
	OutcomeSuccess Outcome = "success"
	// OutcomeNotModified indicates that the definition has not changed.
	OutcomeNotModified Outcome = "not_modified"
	// OutcomeNotReady indicates that the definition is not ready.
	OutcomeNotReady Outcome = "ls_not_ready"
	// OutcomeContentNotFound identifies missing content, distinctly from a missing RFD.
	OutcomeContentNotFound Outcome = "content_not_found"
	// OutcomeForbidden indicates an authorization failure.
	OutcomeForbidden Outcome = "forbidden"

	// Network is a retryable transport failure.
	Network = "network"
	// SizeMismatch indicates a difference between declared and received bytes.
	SizeMismatch = "size_mismatch"
	// HashMismatch indicates a SHA-256 mismatch.
	HashMismatch = "hash_mismatch"
	// FormatMismatch indicates an invalid compression or wire format.
	FormatMismatch = "format_mismatch"
)

// RetryAfter preserves the response header and its optional parsed delay.
type RetryAfter struct {
	Value        string
	DelaySeconds *int64
}

// Error is a typed RFD or content failure.
type Error struct {
	Reason     string
	StatusCode int
	Retryable  bool
	RetryAfter *RetryAfter
	Cause      error
}

// Error returns the stable, non-sensitive reason.
func (e *Error) Error() string {
	return e.Reason
}

// Unwrap returns the underlying cause.
func (e *Error) Unwrap() error {
	return e.Cause
}

type httpError struct {
	statusCode int
	retryAfter string
}

func (e *httpError) Error() string {
	return fmt.Sprintf("http_%d", e.statusCode)
}

type authenticatedClient struct {
	client *http.Client
	tokens *tokensource.TokenSource
}

func (c *authenticatedClient) get(target string, authorize bool) (*http.Response, *Error) {
	return c.getContext(context.Background(), target, authorize)
}

func (c *authenticatedClient) getContext(ctx context.Context, target string, authorize bool) (*http.Response, *Error) {
	if !authorize {
		response, err := c.execute(ctx, target, "")
		if err != nil {
			return nil, err
		}
		return response, nil
	}
	if c.tokens == nil {
		return nil, &Error{Reason: "auth", Retryable: false}
	}

	grant, err := c.tokens.Current()
	if err != nil {
		return nil, fromAuthError(err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		response, requestErr := c.execute(ctx, target, grant.JWT())
		if requestErr == nil {
			return response, nil
		}
		var statusError *httpError
		if !errors.As(requestErr.Cause, &statusError) || statusError.statusCode != http.StatusUnauthorized || attempt == 1 {
			return nil, requestErr
		}
		grant, err = c.tokens.Refresh(grant)
		if err != nil {
			return nil, fromAuthError(err)
		}
	}
	return nil, &Error{Reason: "http_401", StatusCode: http.StatusUnauthorized, Retryable: false}
}

func (c *authenticatedClient) execute(ctx context.Context, target string, jwt string) (*http.Response, *Error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, &Error{Reason: "invalid_url", Retryable: false, Cause: err}
	}
	if jwt != "" {
		request.Header.Set("Authorization", "Bearer "+jwt)
	}

	response, err := c.client.Do(request)
	if err != nil {
		return nil, &Error{Reason: Network, Retryable: true, Cause: err}
	}
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		return response, nil
	}

	statusError := &httpError{statusCode: response.StatusCode, retryAfter: response.Header.Get("Retry-After")}
	response.Body.Close()
	return nil, &Error{
		Reason:     statusError.Error(),
		StatusCode: statusError.statusCode,
		Retryable:  isRetryableStatus(statusError.statusCode),
		Cause:      statusError,
	}
}

func fromAuthError(err error) *Error {
	var authError *tokensource.AuthError
	if errors.As(err, &authError) {
		return &Error{Reason: authError.Reason, Retryable: authError.Retryable, Cause: err}
	}
	return &Error{Reason: "auth", Retryable: false, Cause: err}
}

func isRetryableStatus(status int) bool {
	return status == http.StatusTooManyRequests || status >= http.StatusInternalServerError
}

func retryAfter(responseError *Error, now time.Time) *Error {
	var statusError *httpError
	if responseError == nil || !errors.As(responseError.Cause, &statusError) || statusError.retryAfter == "" {
		return responseError
	}
	responseError.RetryAfter = parseRetryAfter(statusError.retryAfter, now)
	return responseError
}

func parseRetryAfter(value string, now time.Time) *RetryAfter {
	parsed := &RetryAfter{Value: value}
	var seconds int64
	if secondsValue, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64); err == nil && secondsValue >= 0 {
		seconds = secondsValue
		parsed.DelaySeconds = &seconds
		return parsed
	}

	retryAt, err := http.ParseTime(value)
	if err != nil {
		return parsed
	}
	seconds = 0
	if retryAt.After(now) {
		delay := retryAt.Sub(now)
		seconds = int64((delay + time.Second - 1) / time.Second)
	}
	parsed.DelaySeconds = &seconds
	return parsed
}

func noRedirect(_ *http.Request, _ []*http.Request) error {
	return http.ErrUseLastResponse
}
