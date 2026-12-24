package anansi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
)

// Attempt encapsulates a single concrete execution attempt of a Request with
// resolved egress proxy, target IP, optional browser identity profile, and
// 1-based attempt counter.
type Attempt struct {
	Request    *Request
	Proxy      *ProxyEndpoint
	TargetIP   string
	AttemptNum int
	Profile    *BrowserProfile

	// profileStampedAcceptEncoding is set by IdentityMiddleware only when it
	// writes Accept-Encoding from the selected BrowserProfile onto
	// Request.Headers (not when the caller explicitly set Accept-Encoding).
	// HTTPDownloader uses this to narrow profile-stamped Accept-Encoding down
	// to encodings it actually decodes without altering caller-explicit headers
	// or Attempt.Profile metadata.
	profileStampedAcceptEncoding bool
}

// Downloader executes a single Attempt and returns its Response.
type Downloader interface {
	Download(ctx context.Context, attempt *Attempt) (*Response, error)
	Close() error
}

// DownloadFunc is a function adapter matching Downloader.Download.
type DownloadFunc func(ctx context.Context, attempt *Attempt) (*Response, error)

// Middleware wraps a DownloadFunc to inject cross-cutting concerns such as
// headers, cookies, decompression, metrics, or retries.
type Middleware func(next DownloadFunc) DownloadFunc

// Chain composes middlewares around base so that middlewares[0] runs outermost
// and base runs innermost. Nil middlewares are ignored.
func Chain(base DownloadFunc, middlewares ...Middleware) DownloadFunc {
	fn := base
	for i := len(middlewares) - 1; i >= 0; i-- {
		if middlewares[i] != nil {
			fn = middlewares[i](fn)
		}
	}
	return fn
}

// FallbackPredicate decides whether FallbackDownloader should discard the
// current result (resp, err) and advance to the next configured Downloader.
type FallbackPredicate func(req *Request, resp *Response, err error) bool

// FallbackOption configures a FallbackDownloader created by NewFallbackDownloader.
type FallbackOption func(*FallbackDownloader)

// WithFallbackWhen overrides the predicate that determines when a download
// attempt falls back to the next Downloader. By default, DefaultShouldFallback
// is used.
func WithFallbackWhen(fn func(req *Request, resp *Response, err error) bool) FallbackOption {
	return func(d *FallbackDownloader) {
		if fn != nil {
			d.shouldFallback = fn
		}
	}
}

// WithFallbackNonIdempotent controls whether non-idempotent HTTP methods
// (such as POST, PUT, PATCH, DELETE) may automatically fall back to subsequent
// downloaders. Defaults to false (only GET, HEAD, and OPTIONS fall back) to
// prevent unintended double-mutations.
func WithFallbackNonIdempotent(allow bool) FallbackOption {
	return func(d *FallbackDownloader) {
		d.allowNonIdempotent = allow
	}
}

// WithCloseFallbacks controls whether FallbackDownloader.Close also closes
// underlying downloaders. Defaults to false so caller-owned downloaders are not
// unexpectedly closed.
func WithCloseFallbacks(closeUnderlying bool) FallbackOption {
	return func(d *FallbackDownloader) {
		d.closeFallbacks = closeUnderlying
	}
}

// DefaultShouldFallback returns true when err is non-nil, is NOT classified
// as a non-fallback error by IsNonFallbackError, and the request uses a valid
// HTTP(S) URL without an unsupported-protocol-scheme error.
func DefaultShouldFallback(req *Request, _ *Response, err error) bool {
	if err == nil || IsNonFallbackError(err) {
		return false
	}
	if !isHTTPRequestScheme(req) {
		return false
	}
	if strings.Contains(strings.ToLower(err.Error()), "unsupported protocol scheme") {
		return false
	}
	return true
}

func isHTTPRequestScheme(req *Request) bool {
	if req == nil {
		return true
	}
	_, err := ValidateHTTPURL(req.URL)
	return err == nil
}

// FallbackDownloader composes an ordered chain of Downloaders, advancing to
// the next downloader whenever the configured predicate triggers (e.g. network
// failure or WAF challenge status falling back from HTTP/TLS to a headless
// browser).
type FallbackDownloader struct {
	downloaders        []Downloader
	shouldFallback     FallbackPredicate
	allowNonIdempotent bool
	closeFallbacks     bool

	closed    atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

// NewFallbackDownloader validates that downloaders contains at least one
// downloader and no nil entries, returning a composable FallbackDownloader.
func NewFallbackDownloader(downloaders []Downloader, opts ...FallbackOption) (*FallbackDownloader, error) {
	if len(downloaders) == 0 {
		return nil, errors.New("anansi: fallback downloader requires at least one downloader")
	}
	chain := make([]Downloader, len(downloaders))
	for i, dl := range downloaders {
		if dl == nil {
			return nil, fmt.Errorf("anansi: fallback downloader at index %d is nil", i)
		}
		chain[i] = dl
	}

	d := &FallbackDownloader{
		downloaders:    chain,
		shouldFallback: DefaultShouldFallback,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	return d, nil
}

// Download executes attempt against each downloader in order until one
// succeeds, the fallback predicate returns false, the method is non-idempotent
// (unless opted in), ctx is done, or the chain is exhausted.
func (d *FallbackDownloader) Download(ctx context.Context, attempt *Attempt) (*Response, error) {
	if attempt == nil || attempt.Request == nil {
		return nil, errors.New("anansi: download attempt or request is nil")
	}
	if d.closed.Load() {
		return nil, ErrDownloaderClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}

	canFallback := d.allowNonIdempotent || isIdempotentMethod(attempt.Request.Method)

	for i, dl := range d.downloaders {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		// Clone attempt and headers per step so mutations from a failed
		// primary downloader never leak into fallback downloaders.
		stepAttempt := cloneAttempt(attempt)

		resp, err := dl.Download(ctx, stepAttempt)

		isLast := i == len(d.downloaders)-1
		if isLast || !canFallback || !d.shouldFallback(stepAttempt.Request, resp, err) {
			return resp, err
		}

		// Close any discarded response stream before moving to the next downloader.
		if resp != nil {
			_ = resp.Close()
		}
	}

	return nil, errors.New("anansi: fallback downloader chain exhausted")
}

// EvictSession forwards session eviction to every underlying downloader in the
// fallback chain that implements SessionEvictor.
func (d *FallbackDownloader) EvictSession(sessionID string) {
	if d == nil || sessionID == "" {
		return
	}
	for _, dl := range d.downloaders {
		if ev, ok := dl.(SessionEvictor); ok {
			ev.EvictSession(sessionID)
		}
	}
}

// Close marks the FallbackDownloader closed and, when WithCloseFallbacks(true)
// is enabled, closes each underlying downloader.
// Calling Close multiple times is safe and idempotent.
func (d *FallbackDownloader) Close() error {
	d.closeOnce.Do(func() {
		d.closed.Store(true)
		if !d.closeFallbacks {
			return
		}
		var errs []error
		for _, dl := range d.downloaders {
			if dl != nil {
				if err := dl.Close(); err != nil {
					errs = append(errs, err)
				}
			}
		}
		d.closeErr = errors.Join(errs...)
	})
	return d.closeErr
}

func isIdempotentMethod(method string) bool {
	switch strings.ToUpper(strings.TrimSpace(method)) {
	case "", http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	default:
		return false
	}
}

func cloneAttempt(src *Attempt) *Attempt {
	if src == nil {
		return nil
	}
	cp := *src
	cp.Request = src.Request.CloneForAttempt()
	if src.Proxy != nil {
		p := *src.Proxy
		cp.Proxy = &p
	}
	if src.Profile != nil {
		prof := src.Profile.Clone()
		cp.Profile = &prof
	}
	return &cp
}

// BeforeRequest returns a Middleware that invokes fn on attempt.Request right
// before calling next. If fn returns a non-nil error, the request is
// short-circuited and next is not called.
func BeforeRequest(fn func(ctx context.Context, req *Request) error) Middleware {
	if fn == nil {
		return func(next DownloadFunc) DownloadFunc { return next }
	}
	return func(next DownloadFunc) DownloadFunc {
		return func(ctx context.Context, attempt *Attempt) (*Response, error) {
			if attempt != nil && attempt.Request != nil {
				if err := fn(ctx, attempt.Request); err != nil {
					return nil, err
				}
			}
			return next(ctx, attempt)
		}
	}
}

// DefaultHeadersMiddleware clones headers at construction and populates any
// missing header keys on attempt.Request.Headers before calling next. Existing
// header values on the request are preserved.
func DefaultHeadersMiddleware(headers http.Header) Middleware {
	if len(headers) == 0 {
		return func(next DownloadFunc) DownloadFunc { return next }
	}
	cloned := headers.Clone()
	return func(next DownloadFunc) DownloadFunc {
		return func(ctx context.Context, attempt *Attempt) (*Response, error) {
			if attempt != nil && attempt.Request != nil {
				if attempt.Request.Headers == nil {
					attempt.Request.Headers = make(http.Header, len(cloned))
				}
				for k, vals := range cloned {
					if len(vals) == 0 || attempt.Request.Headers.Get(k) != "" {
						continue
					}
					cp := make([]string, len(vals))
					copy(cp, vals)
					attempt.Request.Headers[http.CanonicalHeaderKey(k)] = cp
				}
			}
			return next(ctx, attempt)
		}
	}
}

// SetHeadersMiddleware clones headers at construction and sets (overwriting
// any existing values for those keys) on attempt.Request.Headers before calling
// next.
func SetHeadersMiddleware(headers http.Header) Middleware {
	if len(headers) == 0 {
		return func(next DownloadFunc) DownloadFunc { return next }
	}
	cloned := headers.Clone()
	return func(next DownloadFunc) DownloadFunc {
		return func(ctx context.Context, attempt *Attempt) (*Response, error) {
			if attempt != nil && attempt.Request != nil {
				if attempt.Request.Headers == nil {
					attempt.Request.Headers = make(http.Header, len(cloned))
				}
				for k, vals := range cloned {
					if len(vals) == 0 {
						attempt.Request.Headers.Del(k)
						continue
					}
					cp := make([]string, len(vals))
					copy(cp, vals)
					attempt.Request.Headers[http.CanonicalHeaderKey(k)] = cp
				}
			}
			return next(ctx, attempt)
		}
	}
}

// HeaderFuncMiddleware invokes fn to compute dynamic per-request headers (such
// as signed tokens or timestamps) and sets them onto attempt.Request.Headers
// before calling next. Returning a non-nil error short-circuits the request.
func HeaderFuncMiddleware(fn func(ctx context.Context, req *Request) (http.Header, error)) Middleware {
	if fn == nil {
		return func(next DownloadFunc) DownloadFunc { return next }
	}
	return func(next DownloadFunc) DownloadFunc {
		return func(ctx context.Context, attempt *Attempt) (*Response, error) {
			if attempt != nil && attempt.Request != nil {
				hdrs, err := fn(ctx, attempt.Request)
				if err != nil {
					return nil, err
				}
				if len(hdrs) > 0 {
					if attempt.Request.Headers == nil {
						attempt.Request.Headers = make(http.Header, len(hdrs))
					}
					for k, vals := range hdrs {
						if len(vals) == 0 {
							attempt.Request.Headers.Del(k)
							continue
						}
						cp := make([]string, len(vals))
						copy(cp, vals)
						attempt.Request.Headers[http.CanonicalHeaderKey(k)] = cp
					}
				}
			}
			return next(ctx, attempt)
		}
	}
}
