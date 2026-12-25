package anansi

import (
	"context"
	"net/http"
	"strings"
)

// IdentityOption configures IdentityMiddleware.
type IdentityOption func(*identityMiddlewareConfig)

type identityMiddlewareConfig struct {
	mode             RequestMode
	acceptCH         *AcceptCHCache
	overwriteHeaders bool
	rotateOnStatus   map[int]struct{}
	rotateConfigured bool
}

// WithIdentityMode sets the default RequestMode (ModeDocument, ModeFetch, or
// ModeTransportOnly) stamped by IdentityMiddleware.
func WithIdentityMode(mode RequestMode) IdentityOption {
	return func(c *identityMiddlewareConfig) {
		c.mode = mode
	}
}

// WithAcceptCHCache injects a shared AcceptCHCache into IdentityMiddleware.
func WithAcceptCHCache(cache *AcceptCHCache) IdentityOption {
	return func(c *identityMiddlewareConfig) {
		c.acceptCH = cache
	}
}

// WithOverwriteHeaders controls whether IdentityMiddleware overwrites headers
// already explicitly set on the Request. Defaults to false (preserves caller
// headers).
func WithOverwriteHeaders(overwrite bool) IdentityOption {
	return func(c *identityMiddlewareConfig) {
		c.overwriteHeaders = overwrite
	}
}

// WithRotateOnStatus configures HTTP response status codes that automatically
// trigger ProfilePicker.Rotate(proxyID, host). Defaults to [403]. Passing zero
// codes disables automatic rotation.
func WithRotateOnStatus(codes ...int) IdentityOption {
	return func(c *identityMiddlewareConfig) {
		c.rotateConfigured = true
		c.rotateOnStatus = make(map[int]struct{}, len(codes))
		for _, code := range codes {
			if code > 0 {
				c.rotateOnStatus[code] = struct{}{}
			}
		}
	}
}

var navOnlyHeaders = []string{
	"Upgrade-Insecure-Requests",
	"Sec-Fetch-User",
	"Cache-Control",
}

// IdentityMiddleware stamps a coherent BrowserProfile onto each Attempt:
//   - picks a profile from picker (sticky per (proxyID, host) or per-request random)
//   - sets attempt.Profile = &profile for downstream TLS/browser downloaders
//   - stamps User-Agent and low-entropy profile headers without clobbering
//     caller-explicit headers unless WithOverwriteHeaders(true) is configured
//   - enforces RequestMode (ModeDocument, ModeFetch, or ModeTransportOnly)
//   - replays HTTPS-only Accept-CH high-entropy hints in canonical Chrome order
//   - records Accept-CH headers from responses
//   - rotates the sticky identity automatically on configured block status codes
func IdentityMiddleware(picker *ProfilePicker, opts ...IdentityOption) Middleware {
	if picker == nil {
		picker = NewProfilePicker()
	}

	cfg := identityMiddlewareConfig{
		mode: ModeDocument,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.acceptCH == nil {
		cfg.acceptCH = NewAcceptCHCache()
	}
	if !cfg.rotateConfigured {
		cfg.rotateOnStatus = map[int]struct{}{
			http.StatusForbidden: {},
		}
	}

	return func(next DownloadFunc) DownloadFunc {
		return func(ctx context.Context, attempt *Attempt) (*Response, error) {
			if attempt == nil || attempt.Request == nil {
				return next(ctx, attempt)
			}

			req := attempt.Request
			proxyID := ""
			if attempt.Proxy != nil {
				proxyID = attempt.Proxy.ID
				if proxyID == "" {
					proxyID = DeriveProxyID(attempt.Proxy.URL)
				}
			}
			stickyKey := proxyID
			if sessionID := RequestSessionID(req); sessionID != "" {
				stickyKey = proxyID + "\x00" + sessionID
			}
			host := extractHost(req.URL)

			profile := picker.Pick(stickyKey, host)
			attempt.Profile = &profile

			if req.Headers == nil {
				req.Headers = make(http.Header, len(profile.Headers)+2)
			}

			mode := cfg.mode
			if m, ok := req.Meta(RequestModeMetaKey); ok {
				mode = m
			}

			attempt.profileStampedAcceptEncoding = false

			if mode == ModeTransportOnly {
				// Transport-only mode skips browser navigation/fetch header
				// stamping and sets only User-Agent if absent, preserving all
				// caller-owned headers (Authorization, signed headers, etc.).
				if profile.UA != "" && req.Headers.Get("User-Agent") == "" {
					req.Headers.Set("User-Agent", profile.UA)
				}
			} else {
				applyHeader := func(key, val string) bool {
					if cfg.overwriteHeaders || req.Headers.Get(key) == "" {
						req.Headers.Set(key, val)
						return true
					}
					return false
				}

				if profile.UA != "" {
					applyHeader("User-Agent", profile.UA)
				}

				for k, v := range profile.Headers {
					if mode == ModeFetch && (IsNavOnlyHeader(k) || IsFetchOverrideHeader(k)) {
						continue
					}
					if mode == ModeFetch && profile.Kind != ProfileCrawler &&
						(strings.EqualFold(k, "Accept") || strings.EqualFold(k, "Priority")) {
						continue
					}
					if mode == ModeDocument && profile.Kind != ProfileCrawler && strings.EqualFold(k, "Sec-Fetch-Site") {
						if site, ok := deriveRequestSecFetchSite(req.Headers, req.URL); ok && strings.EqualFold(strings.TrimSpace(v), "none") {
							v = site
						}
					}
					if applyHeader(k, v) && strings.EqualFold(k, "Accept-Encoding") {
						attempt.profileStampedAcceptEncoding = true
					}
				}

				if mode == ModeFetch {
					for _, h := range navOnlyHeaders {
						req.Headers.Del(h)
					}
					if profile.Kind != ProfileCrawler {
						applyHeader("Accept", "*/*")
						applyHeader("Priority", "u=1, i")
						applyHeader("Sec-Fetch-Dest", "empty")
						applyHeader("Sec-Fetch-Mode", "cors")
						site, _ := deriveRequestSecFetchSite(req.Headers, req.URL)
						applyHeader("Sec-Fetch-Site", site)
					}
				}

				// Replay HTTPS-only opted-in high-entropy Client Hints in canonical order.
				if hints := cfg.acceptCH.HintsFor(req.URL, &profile); len(hints) > 0 {
					for _, h := range hints {
						applyHeader(h.Name, h.Value)
					}
				}
			}

			resp, err := next(ctx, attempt)
			if resp != nil {
				if mode != ModeTransportOnly {
					targetURL := resp.URL
					if targetURL == "" {
						targetURL = req.URL
					}
					cfg.acceptCH.Record(targetURL, resp.Headers)
				}

				if _, shouldRotate := cfg.rotateOnStatus[resp.StatusCode]; shouldRotate {
					picker.Rotate(stickyKey, host)
				}
			} else if sb, ok := IsSoftBlock(err); ok && sb.RetireSession {
				if sid := RequestSessionID(req); sid != "" {
					picker.EvictSession(sid)
				} else {
					picker.Rotate(stickyKey, host)
				}
			}
			return resp, err
		}
	}
}

// IsNavOnlyHeader reports whether key is a browser navigation-only header
// (Upgrade-Insecure-Requests, Sec-Fetch-User, Cache-Control) that should be
// omitted or stripped on ModeFetch (XHR/fetch) requests.
func IsNavOnlyHeader(key string) bool {
	for _, h := range navOnlyHeaders {
		if strings.EqualFold(key, h) {
			return true
		}
	}
	return false
}

// IsFetchOverrideHeader reports whether key is a Fetch Metadata header
// (Sec-Fetch-Dest, Sec-Fetch-Mode, Sec-Fetch-Site) overridden for ModeFetch.
func IsFetchOverrideHeader(key string) bool {
	return strings.EqualFold(key, "Sec-Fetch-Dest") ||
		strings.EqualFold(key, "Sec-Fetch-Mode") ||
		strings.EqualFold(key, "Sec-Fetch-Site")
}

func deriveRequestSecFetchSite(headers http.Header, targetURL string) (string, bool) {
	if headers == nil {
		return "none", false
	}
	src := strings.TrimSpace(headers.Get("Origin"))
	if src == "" {
		src = strings.TrimSpace(headers.Get("Referer"))
	}
	if src == "" {
		return "none", false
	}
	return DeriveSecFetchSite(src, targetURL), true
}

// RandomUAMiddleware returns a convenience Middleware backed by built-in
// categorized BrowserProfile pools in per-request random mode. When no
// categories are provided, it draws across desktop Chrome, Firefox, Safari,
// and Edge profiles.
func RandomUAMiddleware(categories ...BrowserCategory) Middleware {
	cats := categories
	if len(cats) == 0 {
		cats = []BrowserCategory{
			CategoryChrome,
			CategoryFirefox,
			CategorySafari,
			CategoryEdge,
		}
	}
	picker := NewProfilePicker(
		WithBrowserCategories(cats...),
		WithPerRequestRandom(true),
	)
	return IdentityMiddleware(picker, WithRotateOnStatus())
}
