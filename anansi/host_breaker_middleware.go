package anansi

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	defaultBreakerBase     = 5 * time.Minute
	defaultBreakerMax      = 2 * time.Hour
	defaultBreakerMaxHosts = 4096
)

// CooldownStore persists per-host breaker cooldown deadlines across worker
// restarts or distributed replicas. Implementations must be safe for concurrent
// use.
type CooldownStore interface {
	GetCooldown(ctx context.Context, host string) (until time.Time, ok bool, err error)
	SetCooldown(ctx context.Context, host string, until time.Time) error
	ClearCooldown(ctx context.Context, host string) error
}

// HostBreakerOption configures a HostBreaker created by NewHostBreaker.
type HostBreakerOption func(*HostBreaker)

// WithBreakerBase sets the initial cooldown duration applied on the first Trip
// for a host. Defaults to 5m.
func WithBreakerBase(d time.Duration) HostBreakerOption {
	return func(b *HostBreaker) {
		if d > 0 {
			b.base = d
		}
	}
}

// WithBreakerMax sets the maximum exponential-backoff cooldown duration for a
// host. Defaults to 2h.
func WithBreakerMax(d time.Duration) HostBreakerOption {
	return func(b *HostBreaker) {
		if d > 0 {
			b.max = d
		}
	}
}

// WithBreakerMaxHosts sets the maximum number of tracked hosts retained in the
// breaker before expired or oldest entries are evicted. Defaults to 4096.
func WithBreakerMaxHosts(n int) HostBreakerOption {
	return func(b *HostBreaker) {
		if n > 0 {
			b.maxHosts = n
		}
	}
}

// WithBreakerClock overrides the clock used by HostBreaker. Defaults to time.Now.
func WithBreakerClock(fn func() time.Time) HostBreakerOption {
	return func(b *HostBreaker) {
		if fn != nil {
			b.now = fn
		}
	}
}

// WithBreakerCooldownStore attaches an optional persistent or distributed
// CooldownStore to HostBreaker. When nil (default), HostBreaker operates on
// its zero-overhead local LRU cache. When configured, errors from store calls
// gracefully fall back to the local cache.
func WithBreakerCooldownStore(store CooldownStore) HostBreakerOption {
	return func(b *HostBreaker) {
		b.store = store
	}
}

// WithBreakerOnStoreError registers an optional callback invoked when a
// CooldownStore operation returns an error before falling back to local state.
func WithBreakerOnStoreError(fn func(op, host string, err error)) HostBreakerOption {
	return func(b *HostBreaker) {
		b.onStoreError = fn
	}
}

func computeBreakerBackoff(base, maxDur time.Duration, failures int) time.Duration {
	if base <= 0 {
		return 0
	}
	if maxDur < base {
		maxDur = base
	}
	return ExponentialBackoff(base, maxDur, max(failures-1, 0))
}

func normalizeBreakerHost(host string) string {
	h := strings.TrimSpace(host)
	if h == "" {
		return ""
	}
	if strings.Contains(h, "://") {
		u, err := url.Parse(h)
		if err != nil {
			return ""
		}
		h = u.Hostname()
	} else if splitHost, _, err := net.SplitHostPort(h); err == nil {
		h = splitHost
	}
	if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = h[1 : len(h)-1]
	}
	h = strings.TrimSpace(h)
	h = strings.TrimRight(h, ".")
	return strings.ToLower(h)
}

// ErrHostCoolingDown is wrapped by *HostCooldownError when BreakerMiddleware
// short-circuits a request to a host that is currently in cooldown.
var ErrHostCoolingDown = errors.New("anansi: host cooling down")

// HostCooldownError reports that a destination host is currently tripped in a
// HostBreaker and should not be contacted until Remaining has elapsed. It
// implements RetryAfter() time.Duration so anansi.RetryAfter(err) integrates
// seamlessly with both Engine and Client.
type HostCooldownError struct {
	Host      string
	Remaining time.Duration
}

// Error implements the error interface.
func (e *HostCooldownError) Error() string {
	if e == nil {
		return ErrHostCoolingDown.Error()
	}
	if e.Host != "" && e.Remaining > 0 {
		return fmt.Sprintf("anansi: host %q cooling down (%s remaining)", e.Host, e.Remaining)
	}
	if e.Host != "" {
		return fmt.Sprintf("anansi: host %q cooling down", e.Host)
	}
	return ErrHostCoolingDown.Error()
}

// Unwrap returns ErrHostCoolingDown so errors.Is(err, ErrHostCoolingDown) matches.
func (e *HostCooldownError) Unwrap() error {
	return ErrHostCoolingDown
}

// RetryAfter returns the remaining cooldown duration for anansi.RetryAfter(err).
func (e *HostCooldownError) RetryAfter() time.Duration {
	if e == nil || e.Remaining < 0 {
		return 0
	}
	return e.Remaining
}

// BreakerMiddlewareOption configures BreakerMiddleware.
type BreakerMiddlewareOption func(*breakerMiddlewareConfig)

type breakerMiddlewareConfig struct {
	tripWhen func(resp *Response, err error) bool
}

// WithBreakerTripWhen sets a custom predicate determining whether a download
// response or error should trip the HostBreaker.
func WithBreakerTripWhen(fn func(resp *Response, err error) bool) BreakerMiddlewareOption {
	return func(c *breakerMiddlewareConfig) {
		c.tripWhen = fn
	}
}

func defaultBreakerTripWhen(resp *Response, err error) bool {
	if err != nil || resp == nil {
		return false
	}
	switch resp.StatusCode {
	case http.StatusForbidden, http.StatusTooManyRequests, http.StatusServiceUnavailable:
		return true
	default:
		return false
	}
}

// BreakerMiddleware wraps a DownloadFunc with per-host cooldown enforcement
// backed by b. Before invoking next, it checks b.CooldownContext(ctx, host) and
// immediately returns *HostCooldownError without hitting the network if cooling
// down. After next returns, tripped responses call b.TripContext(ctx, host)
// while successful 2xx/3xx responses call b.RecordSuccessContext(ctx, host).
func BreakerMiddleware(b *HostBreaker, opts ...BreakerMiddlewareOption) Middleware {
	if b == nil {
		return func(next DownloadFunc) DownloadFunc { return next }
	}

	cfg := breakerMiddlewareConfig{
		tripWhen: defaultBreakerTripWhen,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.tripWhen == nil {
		cfg.tripWhen = defaultBreakerTripWhen
	}

	return func(next DownloadFunc) DownloadFunc {
		return func(ctx context.Context, attempt *Attempt) (*Response, error) {
			if attempt == nil || attempt.Request == nil {
				return next(ctx, attempt)
			}

			host := normalizeBreakerHost(attempt.Request.URL)
			if host != "" {
				if rem, cooling := b.CooldownContext(ctx, host); cooling {
					return nil, &HostCooldownError{
						Host:      host,
						Remaining: rem,
					}
				}
			}

			resp, err := next(ctx, attempt)
			if host != "" {
				if cfg.tripWhen(resp, err) {
					b.TripContext(ctx, host)
				} else if err == nil && resp != nil && resp.StatusCode >= 200 && resp.StatusCode < 400 {
					b.RecordSuccessContext(ctx, host)
				}
			}
			return resp, err
		}
	}
}
