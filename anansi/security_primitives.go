package anansi

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
)

// ErrDisallowedContentType is wrapped by *DisallowedContentTypeError when a
// response's Content-Type header violates AllowedContentTypes or
// BlockedContentTypes before buffering the response body.
var ErrDisallowedContentType = errors.New("anansi: disallowed response content type")

// DisallowedContentTypeError reports that a response's Content-Type header was
// rejected before buffering the response body.
type DisallowedContentTypeError struct {
	ContentType string
	URL         string
}

func (e *DisallowedContentTypeError) Error() string {
	if e == nil {
		return ErrDisallowedContentType.Error()
	}
	if e.URL == "" {
		return fmt.Sprintf("anansi: disallowed content type %q", e.ContentType)
	}
	return fmt.Sprintf("anansi: disallowed content type %q for %q", e.ContentType, e.URL)
}

func (e *DisallowedContentTypeError) Unwrap() error {
	return ErrDisallowedContentType
}

// ErrHostNotAllowed is returned when a request or redirect destination host
// violates an AllowedHosts allowlist.
var ErrHostNotAllowed = errors.New("anansi: host not allowed")

// RedactURL replaces userinfo credentials (user:pass@) in standard URLs,
// schemeless user:pass@host:port endpoints, and malformed URLs with
// REDACTED:REDACTED@ so proxy or origin secrets never leak into logs or errors.
func RedactURL(rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return ""
	}
	if schemeIdx := strings.Index(trimmed, "://"); schemeIdx >= 0 {
		if u, err := url.Parse(trimmed); err == nil && u.User != nil {
			u.User = url.UserPassword("REDACTED", "REDACTED")
			return u.String()
		}
		rest := trimmed[schemeIdx+3:]
		authEnd := strings.IndexAny(rest, "/?#")
		if authEnd < 0 {
			authEnd = len(rest)
		}
		if atIdx := strings.LastIndexByte(rest[:authEnd], '@'); atIdx >= 0 {
			return trimmed[:schemeIdx+3] + "REDACTED:REDACTED@" + rest[atIdx+1:]
		}
		return trimmed
	}

	// Schemeless authority forms (e.g. "user:pass@proxy.example.com:8080/path").
	authEnd := strings.IndexAny(trimmed, "/?#")
	if authEnd < 0 {
		authEnd = len(trimmed)
	}
	if atIdx := strings.LastIndexByte(trimmed[:authEnd], '@'); atIdx >= 0 {
		return "REDACTED:REDACTED@" + trimmed[atIdx+1:]
	}
	return trimmed
}

type canonicalOrigin struct {
	scheme string
	host   string
	port   string
}

func extractCanonicalOrigin(u *url.URL) canonicalOrigin {
	if u == nil {
		return canonicalOrigin{}
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	host := canonicalHost(u.Hostname())
	port := u.Port()
	if port == "" {
		switch scheme {
		case "http", "ws":
			port = "80"
		case "https", "wss":
			port = "443"
		}
	}
	return canonicalOrigin{
		scheme: scheme,
		host:   host,
		port:   port,
	}
}

// SameOrigin reports whether a and b have the exact same canonical
// (scheme, host, port) origin, normalizing default ports (:80 for http/ws and
// :443 for https/wss) and case/trailing-dot differences.
func SameOrigin(a, b *url.URL) bool {
	if a == nil || b == nil {
		return false
	}
	oa := extractCanonicalOrigin(a)
	ob := extractCanonicalOrigin(b)
	if oa.scheme == "" || oa.host == "" || ob.scheme == "" || ob.host == "" {
		return false
	}
	return oa == ob
}

// IsSensitiveAuthHeader reports whether name is a standard or custom
// authentication, cookie, token, API-key, CSRF, credential, or session header
// (or matches any caller-supplied extraKeys such as AccountHeaderKeys(req))
// that must be stripped across cross-origin or scheme-downgrade redirects and
// excluded from shared response caches.
func IsSensitiveAuthHeader(name string, extraKeys ...string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "" {
		return false
	}
	for _, extra := range extraKeys {
		if strings.ToLower(strings.TrimSpace(extra)) == lower {
			return true
		}
	}
	switch lower {
	case "authorization",
		"proxy-authorization",
		"cookie",
		"cookie2",
		"www-authenticate",
		"proxy-authenticate",
		"x-api-key", "api-key", "apikey",
		"x-auth-token", "auth-token",
		"x-access-token", "access-token",
		"x-csrf-token", "x-xsrf-token", "csrf-token",
		"x-session-token", "x-session-id",
		"x-secret-key", "x-token":
		return true
	}
	return strings.Contains(lower, "auth") ||
		strings.Contains(lower, "token") ||
		strings.Contains(lower, "api-key") ||
		strings.Contains(lower, "apikey") ||
		strings.Contains(lower, "secret") ||
		strings.Contains(lower, "csrf") ||
		strings.Contains(lower, "xsrf") ||
		strings.Contains(lower, "credential") ||
		strings.Contains(lower, "session")
}

// StripSensitiveRedirectHeaders removes standard authentication/cookie headers,
// custom API-key/token/CSRF/session headers, and any caller-specified extraKeys
// (such as Account.Headers keys) from dst.
func StripSensitiveRedirectHeaders(dst http.Header, extraKeys []string) {
	if len(dst) == 0 {
		return
	}
	dst.Del("Authorization")
	dst.Del("Proxy-Authorization")
	dst.Del("Cookie")
	dst.Del("Cookie2")
	dst.Del("Www-Authenticate")
	dst.Del("Proxy-Authenticate")

	var extraLower map[string]struct{}
	if len(extraKeys) > 0 {
		extraLower = make(map[string]struct{}, len(extraKeys))
		for _, k := range extraKeys {
			dst.Del(k)
			if low := strings.ToLower(strings.TrimSpace(k)); low != "" {
				extraLower[low] = struct{}{}
			}
		}
	}

	for k := range dst {
		if IsSensitiveAuthHeader(k) {
			delete(dst, k)
			continue
		}
		if len(extraLower) > 0 {
			if _, ok := extraLower[strings.ToLower(strings.TrimSpace(k))]; ok {
				delete(dst, k)
			}
		}
	}
}

// CheckResponseContentType validates an HTTP response's Content-Type header
// against blocked and allowed media-type prefix lists, permitting bodyless
// 1xx, 204 No Content, and 304 Not Modified responses that omit Content-Type
// per RFC 9110 §15.3.5 / §15.4.5. If Content-Type is present on those status
// codes, it is still validated by CheckContentType.
func CheckResponseContentType(statusCode int, contentType string, allowed, blocked []string) error {
	if strings.TrimSpace(contentType) == "" && HasNoResponseBody(statusCode) {
		return nil
	}
	return CheckContentType(contentType, allowed, blocked)
}

// CheckContentType validates contentType against blocked and allowed media-type
// prefix lists (blocklist-first, then allowlist) after stripping ";" parameters.
// Violations return *DisallowedContentTypeError wrapping ErrDisallowedContentType.
func CheckContentType(contentType string, allowed, blocked []string) error {
	if len(blocked) == 0 && len(allowed) == 0 {
		return nil
	}
	mediaType := contentType
	if semi := strings.IndexByte(mediaType, ';'); semi >= 0 {
		mediaType = mediaType[:semi]
	}
	mediaType = strings.ToLower(strings.TrimSpace(mediaType))

	for _, raw := range blocked {
		prefix := strings.ToLower(strings.TrimSpace(raw))
		if prefix != "" && strings.HasPrefix(mediaType, prefix) {
			return &DisallowedContentTypeError{
				ContentType: strings.TrimSpace(contentType),
			}
		}
	}

	hasAllowed := false
	for _, raw := range allowed {
		prefix := strings.ToLower(strings.TrimSpace(raw))
		if prefix == "" {
			continue
		}
		hasAllowed = true
		if strings.HasPrefix(mediaType, prefix) {
			return nil
		}
	}
	if hasAllowed {
		return &DisallowedContentTypeError{
			ContentType: strings.TrimSpace(contentType),
		}
	}
	return nil
}

func normalizeAllowedHostValue(host string) string {
	h := strings.TrimSpace(host)
	if h == "" {
		return ""
	}
	if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = strings.TrimSpace(h[1 : len(h)-1])
	} else if splitHost, _, err := net.SplitHostPort(h); err == nil {
		h = strings.TrimSpace(splitHost)
		if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
			h = strings.TrimSpace(h[1 : len(h)-1])
		}
	}
	return canonicalHost(h)
}

func normalizeAllowedHosts(hosts []string) []string {
	if len(hosts) == 0 {
		return nil
	}
	out := make([]string, 0, len(hosts))
	for _, raw := range hosts {
		p := strings.TrimSpace(raw)
		if p == "" {
			continue
		}
		if strings.HasPrefix(p, "*.") {
			suffix := normalizeAllowedHostValue(p[2:])
			if suffix != "" {
				out = append(out, "*."+suffix)
			}
			continue
		}
		if norm := normalizeAllowedHostValue(p); norm != "" {
			out = append(out, norm)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// CheckAllowedHost validates host against allowedHosts using case-insensitive
// canonical host matching supporting exact hosts and "*.example.com" subdomain
// wildcards. Empty hosts are always rejected with ErrHostNotAllowed.
func CheckAllowedHost(host string, allowedHosts []string) error {
	normHost := normalizeAllowedHostValue(host)
	if normHost == "" {
		return fmt.Errorf("%w: empty host", ErrHostNotAllowed)
	}
	if len(allowedHosts) == 0 {
		return nil
	}
	for _, raw := range allowedHosts {
		p := strings.TrimSpace(raw)
		if p == "" {
			continue
		}
		if strings.HasPrefix(p, "*.") {
			suffix := normalizeAllowedHostValue(p[2:])
			if suffix != "" && len(normHost) > len(suffix)+1 &&
				strings.HasSuffix(normHost, suffix) &&
				normHost[len(normHost)-len(suffix)-1] == '.' {
				return nil
			}
			continue
		}
		if normHost == normalizeAllowedHostValue(p) {
			return nil
		}
	}
	return fmt.Errorf("%w: host %q", ErrHostNotAllowed, normHost)
}

// AllowedHostsMiddleware restricts requests to destinations matching at least
// one exact host or "*.example.com" subdomain wildcard in hosts, returning an
// error wrapping ErrHostNotAllowed before invoking downstream downloaders.
func AllowedHostsMiddleware(hosts ...string) Middleware {
	allowed := normalizeAllowedHosts(hosts)
	if len(allowed) == 0 {
		return func(next DownloadFunc) DownloadFunc { return next }
	}
	return func(next DownloadFunc) DownloadFunc {
		return func(ctx context.Context, attempt *Attempt) (*Response, error) {
			if attempt == nil || attempt.Request == nil {
				return next(ctx, attempt)
			}
			req := attempt.Request
			var host string
			if u, err := url.Parse(strings.TrimSpace(req.URL)); err == nil && u != nil {
				host = u.Hostname()
			}
			if err := CheckAllowedHost(host, allowed); err != nil {
				return nil, err
			}
			if len(req.Headers) > 0 {
				for k, vals := range req.Headers {
					if !strings.EqualFold(k, "Host") {
						continue
					}
					for _, v := range vals {
						hostOverride := strings.TrimSpace(v)
						if hostOverride == "" {
							continue
						}
						if err := CheckAllowedHost(hostOverride, allowed); err != nil {
							return nil, fmt.Errorf("host header %q: %w", hostOverride, err)
						}
					}
				}
			}
			return next(ctx, attempt)
		}
	}
}
