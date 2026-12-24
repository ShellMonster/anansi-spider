package anansi

import (
	"context"
	"errors"
	"fmt"
	"time"
)

var (
	// ErrDrop signals that a request or item should be discarded cleanly without
	// retrying or sending to the dead-letter sink.
	ErrDrop = errors.New("anansi: drop")

	// ErrLeaseLost signals that a frontier lease fencing token no longer matches
	// the active in-flight lease (e.g., expired and reclaimed by another worker).
	ErrLeaseLost = errors.New("anansi: lease lost")

	// ErrHandlerNotFound signals that a request's HandlerID has no matching route
	// registered in the Router.
	ErrHandlerNotFound = errors.New("anansi: handler not found")

	// ErrEngineClosed is returned when Run or Start is invoked on a closed Engine.
	ErrEngineClosed = errors.New("anansi: engine closed")

	// ErrDownloaderClosed is returned when Download is invoked on a closed Downloader.
	ErrDownloaderClosed = errors.New("anansi: downloader closed")

	// ErrClientClosed is returned when Do is invoked on a closed Client.
	ErrClientClosed = errors.New("anansi: client closed")

	// ErrDeadLetterSinkClosed is returned when WriteBatch or ReadBatch is
	// invoked on a closed DeadLetterSink.
	ErrDeadLetterSinkClosed = errors.New("anansi: dead letter sink closed")

	// ErrRobotsDisallowed is returned by an opted-in RobotsGuard when a target
	// URL is disallowed by the origin's robots.txt policy (or on fail-closed
	// robots.txt fetch failure).
	ErrRobotsDisallowed = errors.New("anansi: disallowed by robots.txt")
)

// EgressSaturatedError indicates that egress concurrency slots or pacing
// capacity are temporarily exhausted and the request should be deferred
// (NackDefer) without incrementing Lease.Failures.
type EgressSaturatedError struct {
	RetryAfter time.Duration
}

func (e *EgressSaturatedError) Error() string {
	if e == nil {
		return "anansi: egress saturated"
	}
	if e.RetryAfter > 0 {
		return fmt.Sprintf("anansi: egress saturated (retry after %s)", e.RetryAfter)
	}
	return "anansi: egress saturated"
}

// RetryError explicitly marks an error as retryable, optionally specifying a
// minimum delay before the next attempt.
type RetryError struct {
	Err   error
	After time.Duration
}

func (e *RetryError) Error() string {
	if e == nil {
		return "anansi: retry"
	}
	if e.Err == nil {
		if e.After > 0 {
			return fmt.Sprintf("anansi: retry after %s", e.After)
		}
		return "anansi: retry"
	}
	if e.After > 0 {
		return fmt.Sprintf("anansi: retry after %s: %v", e.After, e.Err)
	}
	return fmt.Sprintf("anansi: retry: %v", e.Err)
}

func (e *RetryError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// RetryOption configures a RetryError created by Retry.
type RetryOption func(*RetryError)

// WithRetryAfter sets the minimum delay before retrying a RetryError.
func WithRetryAfter(d time.Duration) RetryOption {
	return func(re *RetryError) {
		re.After = d
	}
}

// Retry wraps err in a RetryError. It returns nil if err is nil.
func Retry(err error, opts ...RetryOption) error {
	if err == nil {
		return nil
	}
	re := &RetryError{Err: err}
	for _, opt := range opts {
		if opt != nil {
			opt(re)
		}
	}
	return re
}

// FatalError marks an error as non-retryable, causing the engine to route the
// request directly to the dead-letter sink without consuming remaining retries.
type FatalError struct {
	Err error
}

func (e *FatalError) Error() string {
	if e == nil || e.Err == nil {
		return "anansi: fatal"
	}
	return fmt.Sprintf("anansi: fatal: %v", e.Err)
}

func (e *FatalError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Fatal wraps err in a FatalError. It returns nil if err is nil.
func Fatal(err error) error {
	if err == nil {
		return nil
	}
	return &FatalError{Err: err}
}

// IsDrop reports whether err (or any wrapped error) is ErrDrop.
func IsDrop(err error) bool {
	return errors.Is(err, ErrDrop)
}

// IsFatal reports whether err (or any wrapped error) is a *FatalError.
func IsFatal(err error) bool {
	var fe *FatalError
	return errors.As(err, &fe)
}

// isPolicyRejectionError reports whether err is a local security or response
// policy rejection that must not be retried automatically, escalated across
// fallback downloaders, or blamed on outbound egress resources.
func isPolicyRejectionError(err error) bool {
	return errors.Is(err, ErrBlockedAddress) ||
		errors.Is(err, ErrHostNotAllowed) ||
		errors.Is(err, ErrDisallowedContentType) ||
		errors.Is(err, ErrRobotsDisallowed)
}

// isClosedComponentError reports whether err indicates an operation was
// attempted against a closed runtime component.
func isClosedComponentError(err error) bool {
	return errors.Is(err, ErrEngineClosed) ||
		errors.Is(err, ErrDownloaderClosed) ||
		errors.Is(err, ErrClientClosed) ||
		errors.Is(err, ErrDeadLetterSinkClosed) ||
		errors.Is(err, ErrFrontierClosed) ||
		errors.Is(err, ErrFilterClosed) ||
		errors.Is(err, ErrRateLimiterClosed) ||
		errors.Is(err, ErrProxyPoolClosed) ||
		errors.Is(err, ErrAccountPoolClosed) ||
		errors.Is(err, ErrPipelineClosed)
}

// isNonEgressPoisonError reports whether err is a local short-circuit,
// closed-component error, or policy rejection that must not poison
// EgressPlanner, ProxyPool, or AccountPool health telemetry and must not
// trigger fallback or Client retries.
func isNonEgressPoisonError(err error) bool {
	return errors.Is(err, ErrHostCoolingDown) ||
		isPolicyRejectionError(err) ||
		isClosedComponentError(err)
}

// IsNonFallbackError reports whether err must NOT escalate to a fallback
// Downloader (e.g. context cancellation/deadline, ErrDrop, *FatalError,
// local circuit-breaker cooldown, SSRF/host/content-type policy rejections,
// lease/handler errors, or closed-component errors).
func IsNonFallbackError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, ErrDrop) ||
		errors.Is(err, ErrLeaseLost) ||
		errors.Is(err, ErrHandlerNotFound) ||
		IsFatal(err) ||
		isNonEgressPoisonError(err)
}

// IsRetryable reports whether err should be retried rather than dropped or
// immediately dead-lettered. Ordinary non-fatal errors (including *RetryError,
// *EgressSaturatedError, and context.DeadlineExceeded) are retryable; nil,
// ErrDrop, *FatalError, ErrLeaseLost, ErrHandlerNotFound, context.Canceled,
// closed-component errors, and policy rejections (ErrBlockedAddress,
// ErrHostNotAllowed, ErrDisallowedContentType, ErrRobotsDisallowed unless
// wrapped in *RetryError) are not.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	if IsDrop(err) || IsFatal(err) {
		return false
	}
	if errors.Is(err, ErrLeaseLost) ||
		errors.Is(err, ErrHandlerNotFound) ||
		errors.Is(err, context.Canceled) ||
		isClosedComponentError(err) {
		return false
	}
	var re *RetryError
	if errors.As(err, &re) {
		return true
	}
	if isPolicyRejectionError(err) {
		return false
	}
	return true
}

// RetryAfter extracts an explicit retry delay from *RetryError,
// *EgressSaturatedError, or any error implementing RetryAfter() time.Duration
// (such as *HostCooldownError) if present and positive.
func RetryAfter(err error) (time.Duration, bool) {
	if err == nil {
		return 0, false
	}
	var re *RetryError
	if errors.As(err, &re) && re.After > 0 {
		return re.After, true
	}
	var es *EgressSaturatedError
	if errors.As(err, &es) && es.RetryAfter > 0 {
		return es.RetryAfter, true
	}
	var ra interface{ RetryAfter() time.Duration }
	if errors.As(err, &ra) {
		if d := ra.RetryAfter(); d > 0 {
			return d, true
		}
	}
	return 0, false
}

// ExponentialBackoff computes overflow-safe exponential backoff starting from
// base for 0-based attempt (attempt <= 0 yields base), doubling each attempt up
// to maxDur (when maxDur > 0). Returns 0 when base <= 0.
func ExponentialBackoff(base, maxDur time.Duration, attempt int) time.Duration {
	if base <= 0 {
		return 0
	}
	if maxDur > 0 && base >= maxDur {
		return maxDur
	}
	d := base
	for i := 0; i < attempt; i++ {
		if maxDur > 0 && d > maxDur-d {
			return maxDur
		}
		if d > (1<<62)-1 {
			if maxDur > 0 {
				return maxDur
			}
			return time.Duration(1<<63 - 1)
		}
		d *= 2
	}
	if maxDur > 0 && d > maxDur {
		return maxDur
	}
	return d
}

// SleepContext waits for d or until ctx is canceled. When d <= 0 it returns
// ctx.Err() immediately.
func SleepContext(ctx context.Context, d time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// ResolveRetryAfter extracts an explicit retry delay from resp's Retry-After
// header (relative to now, defaulting to time.Now()), falling back to
// RetryAfter(err) if no response header is present.
func ResolveRetryAfter(resp *Response, err error, now time.Time) (time.Duration, bool) {
	if resp != nil {
		if d, ok := ParseRetryAfter(resp.Headers, now); ok {
			return d, true
		}
	}
	if err != nil {
		if d, ok := RetryAfter(err); ok {
			return d, true
		}
	}
	return 0, false
}
