package anansi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

const defaultConditionalTTL = 24 * time.Hour

// ConditionalOption configures ConditionalFetchMiddleware.
type ConditionalOption func(*conditionalConfig)

type conditionalConfig struct {
	ttl             time.Duration
	allowAuth       bool
	dropNotModified bool
	onStoreError    func(error)
}

// WithConditionalTTL sets the expiration TTL used when persisting ETag and
// Last-Modified validators in the FreshnessStore. Defaults to 24h.
func WithConditionalTTL(d time.Duration) ConditionalOption {
	return func(c *conditionalConfig) {
		if d > 0 {
			c.ttl = d
		}
	}
}

// WithConditionalAuthenticated controls whether requests carrying
// AccountIDMetaKey, SessionIDMetaKey, Authorization, Cookie, or
// AccountHeaderKeys (or responses carrying Set-Cookie) may participate in
// conditional validator storage. Defaults to false. When enabled, store keys
// are isolated per credential/account digest via ResponseCacheKey.
func WithConditionalAuthenticated(allow bool) ConditionalOption {
	return func(c *conditionalConfig) {
		c.allowAuth = allow
	}
}

// WithConditionalDropNotModified configures ConditionalFetchMiddleware to close
// 304 Not Modified responses and return (nil, ErrDrop) so handlers are skipped
// cleanly without consuming retry budgets. Defaults to false.
func WithConditionalDropNotModified(drop bool) ConditionalOption {
	return func(c *conditionalConfig) {
		c.dropNotModified = drop
	}
}

// WithConditionalOnStoreError registers a callback invoked when FreshnessStore
// Get or Set fails. ConditionalFetchMiddleware fails open on store errors so
// transient store outages never abort crawls.
func WithConditionalOnStoreError(fn func(error)) ConditionalOption {
	return func(c *conditionalConfig) {
		c.onStoreError = fn
	}
}

// ConditionalFetchMiddleware injects If-None-Match and If-Modified-Since
// headers from store on eligible GET/HEAD requests, persists ETag/Last-Modified
// validators from 200 OK responses, and optionally converts 304 Not Modified
// responses into ErrDrop.
//
// Auth and Set-Cookie isolation is enforced via SSOT IsCacheableRequest,
// IsCacheableResponse, and ResponseCacheKey. Caller-supplied conditional
// headers are never overwritten, and the caller's Request is never mutated.
func ConditionalFetchMiddleware(store FreshnessStore, opts ...ConditionalOption) Middleware {
	if store == nil {
		return func(next DownloadFunc) DownloadFunc { return next }
	}

	cfg := conditionalConfig{
		ttl: defaultConditionalTTL,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	return func(next DownloadFunc) DownloadFunc {
		return func(ctx context.Context, attempt *Attempt) (*Response, error) {
			if attempt == nil || attempt.Request == nil {
				return next(ctx, attempt)
			}
			req := attempt.Request
			if !IsCacheableRequest(req, cfg.allowAuth) {
				return next(ctx, attempt)
			}

			key, err := ResponseCacheKey(req, true)
			if err != nil {
				return next(ctx, attempt)
			}

			var existing *FreshnessEntry
			if entry, ok, getErr := store.Get(ctx, key); getErr != nil {
				if cfg.onStoreError != nil {
					cfg.onStoreError(getErr)
				}
			} else if ok && entry != nil {
				existing = entry
			}

			nextAttempt := attempt
			var clonedReq *Request
			if existing != nil {
				needETag := existing.ETag != "" && !hasNonEmptyHeader(req.Headers, "If-None-Match")
				needLastMod := existing.LastModified != "" && !hasNonEmptyHeader(req.Headers, "If-Modified-Since")
				if needETag || needLastMod {
					clonedReq = req.CloneForAttempt()
					if clonedReq.Headers == nil {
						clonedReq.Headers = make(http.Header, 2)
					}
					if needETag {
						clonedReq.Headers.Set("If-None-Match", existing.ETag)
					}
					if needLastMod {
						clonedReq.Headers.Set("If-Modified-Since", existing.LastModified)
					}
					attemptCopy := *attempt
					attemptCopy.Request = clonedReq
					nextAttempt = &attemptCopy
				}
			}

			resp, err := next(ctx, nextAttempt)
			if resp != nil && clonedReq != nil && resp.Request == clonedReq {
				resp.Request = req
			}
			if err != nil || resp == nil {
				return resp, err
			}

			if resp.StatusCode == http.StatusNotModified {
				if cfg.dropNotModified {
					_ = resp.Close()
					return nil, ErrDrop
				}
				return resp, nil
			}

			if resp.StatusCode == http.StatusOK && canStoreConditionalResponse(resp, cfg.allowAuth) {
				etag := strings.TrimSpace(firstHeaderValue(resp.Headers, "ETag"))
				lastMod := strings.TrimSpace(firstHeaderValue(resp.Headers, "Last-Modified"))
				if etag != "" || lastMod != "" {
					updated := &FreshnessEntry{
						ETag:         etag,
						LastModified: lastMod,
						UpdatedAt:    time.Now().UTC(),
					}
					if existing != nil {
						updated.ContentHash = existing.ContentHash
					}
					if setErr := store.Set(ctx, key, updated, cfg.ttl); setErr != nil {
						if cfg.onStoreError != nil {
							cfg.onStoreError(setErr)
						}
					}
				}
			}

			return resp, nil
		}
	}
}

func canStoreConditionalResponse(resp *Response, allowAuth bool) bool {
	if !IsCacheableResponse(resp, allowAuth) {
		return false
	}
	if !allowAuth && hasNonEmptyHeader(resp.Headers, "Set-Cookie") {
		return false
	}
	return true
}

func hasNonEmptyHeader(h http.Header, name string) bool {
	return strings.TrimSpace(firstHeaderValue(h, name)) != ""
}

func firstHeaderValue(h http.Header, name string) string {
	if len(h) == 0 {
		return ""
	}
	if vals := h[http.CanonicalHeaderKey(name)]; len(vals) > 0 {
		for _, v := range vals {
			if strings.TrimSpace(v) != "" {
				return v
			}
		}
	}
	for k, vals := range h {
		if !strings.EqualFold(k, name) {
			continue
		}
		for _, v := range vals {
			if strings.TrimSpace(v) != "" {
				return v
			}
		}
	}
	return ""
}

// SoftBlockError signals an application-level or WAF soft-block (for example an
// HTTP 200 interstitial, challenge page, or empty blocked payload) detected by a
// Validator or ResponseClassifierMiddleware.
//
// SoftBlockError unwraps to a *RetryError so IsRetryable returns true,
// RetryAfter extracts Cooldown, and FallbackDownloader may escalate the attempt
// (never classified as a local policy rejection). EgressPlanner.Observe and
// ObserveOutcome treat SoftBlockError as an egress block penalty (never
// rewarding ProxyPool EWMA or accelerating RateLimiter AIMD), and SessionPool
// retires the burned session when RetireSession is true.
type SoftBlockError struct {
	Reason        string
	StatusCode    int
	Cooldown      time.Duration
	RetireSession bool
	Defer         bool
	Err           error
}

// Error implements the error interface.
func (e *SoftBlockError) Error() string {
	if e == nil {
		return "anansi: soft block"
	}
	var b strings.Builder
	b.WriteString("anansi: soft block")
	if e.StatusCode > 0 {
		fmt.Fprintf(&b, " (status %d)", e.StatusCode)
	}
	if e.Reason != "" {
		b.WriteString(": ")
		b.WriteString(e.Reason)
	}
	if e.Cooldown > 0 {
		fmt.Fprintf(&b, " [cooldown %s]", e.Cooldown)
	}
	if e.Err != nil {
		fmt.Fprintf(&b, ": %v", e.Err)
	}
	return b.String()
}

// Unwrap exposes a *RetryError carrying Cooldown and Err so IsRetryable,
// RetryAfter, errors.Is, and errors.As treat SoftBlockError as retryable while
// preserving the underlying cause.
func (e *SoftBlockError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &RetryError{
		Err:   e.Err,
		After: e.Cooldown,
	}
}

// RetryAfter returns the configured soft-block cooldown delay if positive.
func (e *SoftBlockError) RetryAfter() time.Duration {
	if e == nil || e.Cooldown <= 0 {
		return 0
	}
	return e.Cooldown
}

// SoftBlockOption configures a *SoftBlockError constructed by SoftBlock.
type SoftBlockOption func(*SoftBlockError)

// WithSoftBlockStatus attaches the HTTP response status code (e.g. 200 or 403)
// observed on the soft-blocked response.
func WithSoftBlockStatus(statusCode int) SoftBlockOption {
	return func(e *SoftBlockError) {
		e.StatusCode = statusCode
	}
}

// WithSoftBlockCooldown sets the cooldown delay applied to retry backoff,
// RateLimiter TAT pushback, ProxyPool cooldown, and AccountPool cooldown.
func WithSoftBlockCooldown(d time.Duration) SoftBlockOption {
	return func(e *SoftBlockError) {
		if d >= 0 {
			e.Cooldown = d
		}
	}
}

// WithSoftBlockRetireSession controls whether SessionPool immediately retires
// the active session upon observing this soft-block. Defaults to true.
func WithSoftBlockRetireSession(retire bool) SoftBlockOption {
	return func(e *SoftBlockError) {
		e.RetireSession = retire
	}
}

// WithSoftBlockDefer controls whether Engine defers the lease via NackDefer
// (preserving Lease.Failures per Invariant 3, bounded by MaxThrottleDefers)
// instead of consuming retry budget via NackRetry. Defaults to false.
func WithSoftBlockDefer(deferBudget bool) SoftBlockOption {
	return func(e *SoftBlockError) {
		e.Defer = deferBudget
	}
}

// WithSoftBlockCause wraps an underlying error inside the *SoftBlockError.
func WithSoftBlockCause(err error) SoftBlockOption {
	return func(e *SoftBlockError) {
		e.Err = err
	}
}

// SoftBlock constructs a retryable *SoftBlockError with RetireSession defaulting
// to true.
func SoftBlock(reason string, opts ...SoftBlockOption) error {
	sb := &SoftBlockError{
		Reason:        reason,
		RetireSession: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(sb)
		}
	}
	return sb
}

// IsSoftBlock extracts a *SoftBlockError from err if present.
func IsSoftBlock(err error) (*SoftBlockError, bool) {
	if err == nil {
		return nil, false
	}
	var sb *SoftBlockError
	if errors.As(err, &sb) && sb != nil {
		return sb, true
	}
	return nil, false
}

// ResponseClassifierMiddleware wraps a DownloadFunc and runs classify on every
// non-nil response returned with a nil error. When classify returns a non-nil
// error (such as SoftBlock(...)), the response is closed cleanly and (nil, err)
// is returned so Engine, Client, FallbackDownloader, EgressPlanner.Observe, and
// SessionPool process the error consistently.
func ResponseClassifierMiddleware(classify func(ctx context.Context, req *Request, resp *Response) error) Middleware {
	if classify == nil {
		return func(next DownloadFunc) DownloadFunc { return next }
	}
	return func(next DownloadFunc) DownloadFunc {
		return func(ctx context.Context, attempt *Attempt) (*Response, error) {
			resp, err := next(ctx, attempt)
			if err != nil || resp == nil {
				return resp, err
			}
			var req *Request
			if attempt != nil {
				req = attempt.Request
			}
			if classErr := classify(ctx, req, resp); classErr != nil {
				_ = resp.Close()
				return nil, classErr
			}
			return resp, nil
		}
	}
}
