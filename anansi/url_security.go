package anansi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strings"
)

// CanonicalHost normalizes a hostname or IP literal to lowercase with leading/
// trailing whitespace and trailing FQDN dots stripped.
func CanonicalHost(host string) string {
	return strings.TrimRight(strings.ToLower(strings.TrimSpace(host)), ".")
}

// DefaultBucketKeyFromURL extracts the canonical Mercator bucket key from
// rawURL, falling back to "default" when rawURL is empty, unparseable, or has
// no host.
func DefaultBucketKeyFromURL(rawURL string) string {
	if rawURL == "" {
		return "default"
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return "default"
	}
	host := CanonicalHost(u.Hostname())
	if host == "" {
		return "default"
	}
	return host
}

// ExtractTargetIPHost extracts the host portion (IP literal or hostname) from a
// TargetIP override value, accepting bare IPs, bracketed IPv6 literals,
// hostnames, or host:port strings. Returns ("", false) when raw is empty.
func ExtractTargetIPHost(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", false
	}
	if strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]") {
		inner := strings.TrimSpace(s[1 : len(s)-1])
		if inner == "" {
			return "", false
		}
		return inner, true
	}
	if _, err := netip.ParseAddr(s); err == nil {
		return s, true
	}
	if host, _, err := net.SplitHostPort(s); err == nil {
		host = strings.TrimSpace(host)
		if host == "" {
			return "", false
		}
		return host, true
	}
	return s, true
}

// OverrideDialAddr rewrites origAddr ("host:port") to dial targetIP while
// preserving origAddr's port unless targetIP already specifies an explicit
// host:port. Returns (origAddr, false) when targetIP is empty or origAddr is
// not a valid host:port.
func OverrideDialAddr(addr, targetIP string) (string, bool) {
	targetIP = strings.TrimSpace(targetIP)
	if targetIP == "" {
		return addr, false
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr, false
	}
	bare := targetIP
	if strings.HasPrefix(bare, "[") && strings.HasSuffix(bare, "]") {
		bare = strings.TrimSpace(bare[1 : len(bare)-1])
	}
	if bare == "" {
		return addr, false
	}
	if ip, parseErr := netip.ParseAddr(bare); parseErr == nil {
		return net.JoinHostPort(ip.String(), port), true
	}
	if _, _, splitErr := net.SplitHostPort(targetIP); splitErr == nil {
		return targetIP, true
	}
	return net.JoinHostPort(bare, port), true
}

// DeriveProxyID returns a deterministic, credential-free proxy ID for rawURL.
// When rawURL contains no userinfo, rawURL is returned trimmed verbatim for
// backwards compatibility. When userinfo is present (or the URL is malformed
// while containing '@'), credentials are stripped and a 16-hex SHA-256 suffix
// of the full trimmed URL is appended so distinct credentials on the same
// host:port remain deterministically distinct without leaking user:pass into
// keys, metrics, or logs.
func DeriveProxyID(rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return ""
	}
	if !strings.Contains(trimmed, "@") {
		return trimmed
	}

	sum := sha256.Sum256([]byte(trimmed))
	suffix := hex.EncodeToString(sum[:8])

	if u, err := url.Parse(trimmed); err == nil {
		if u.User != nil {
			base := u.Host
			if u.Scheme != "" {
				base = u.Scheme + "://" + u.Host
			}
			if u.Path != "" && u.Path != "/" {
				base += u.Path
			}
			return base + "#" + suffix
		}
		// No userinfo in authority unless scheme-less "user:pass@host:port"
		// parsed as Scheme="user", Opaque="pass@host:port".
		if u.Opaque == "" || !strings.Contains(u.Opaque, "@") {
			return trimmed
		}
		if u2, err2 := url.Parse("http://" + trimmed); err2 == nil && u2.User != nil && u2.Host != "" {
			return u2.Host + "#" + suffix
		}
	}

	// Malformed URL containing '@' (e.g. unescaped '@' or spaces in password):
	// never leak the raw string; keep clean host after the last '@' or hash only.
	if schemeIdx := strings.Index(trimmed, "://"); schemeIdx > 0 {
		scheme := trimmed[:schemeIdx]
		rest := trimmed[schemeIdx+3:]
		if atIdx := strings.LastIndexByte(rest, '@'); atIdx >= 0 {
			hostPart := rest[atIdx+1:]
			if slashIdx := strings.IndexByte(hostPart, '/'); slashIdx >= 0 {
				hostPart = hostPart[:slashIdx]
			}
			if hostPart != "" && !strings.ContainsAny(hostPart, " \t\r\n") {
				return scheme + "://" + hostPart + "#" + suffix
			}
		}
	}
	return "proxy#" + suffix
}

// RedactProxyID redacts any credential-bearing URL passed as a proxyID before
// formatting it into error messages, callbacks, or logs.
func RedactProxyID(id string) string {
	if !strings.Contains(id, "@") {
		return id
	}
	return RedactURL(id)
}

type sanitizedURLError struct {
	msg   string
	cause error
}

func (e *sanitizedURLError) Error() string { return e.msg }
func (e *sanitizedURLError) Unwrap() error { return e.cause }

// SanitizeURLError redacts any embedded userinfo credentials from err (both
// *url.Error.URL and rawURL occurrences in err.Error()) while preserving
// errors.Is / errors.As matching on the underlying error chain.
func SanitizeURLError(err error, rawURL string) error {
	if err == nil {
		return nil
	}
	trimmedRaw := strings.TrimSpace(rawURL)
	redactedRaw := ""
	if strings.Contains(trimmedRaw, "@") {
		redactedRaw = RedactURL(trimmedRaw)
	}

	var ue *url.Error
	if errors.As(err, &ue) && ue != nil && strings.Contains(ue.URL, "@") {
		redactedURL := RedactURL(ue.URL)
		if err == ue {
			cp := *ue
			cp.URL = redactedURL
			if redactedRaw != "" && cp.Err != nil && strings.Contains(cp.Err.Error(), trimmedRaw) {
				cp.Err = &sanitizedURLError{
					msg:   strings.ReplaceAll(cp.Err.Error(), trimmedRaw, redactedRaw),
					cause: cp.Err,
				}
			}
			return &cp
		}
		msg := strings.ReplaceAll(err.Error(), ue.URL, redactedURL)
		if redactedRaw != "" {
			msg = strings.ReplaceAll(msg, trimmedRaw, redactedRaw)
		}
		cp := *ue
		cp.URL = redactedURL
		return &sanitizedURLError{msg: msg, cause: &cp}
	}

	if redactedRaw != "" && strings.Contains(err.Error(), trimmedRaw) {
		return &sanitizedURLError{
			msg:   strings.ReplaceAll(err.Error(), trimmedRaw, redactedRaw),
			cause: err,
		}
	}
	return err
}

// ValidateHTTPURL parses and validates raw as a strict HTTP or HTTPS URL with
// an empty Opaque part and a non-empty Hostname. Disallowed schemes wrap
// ErrBlockedAddress.
func ValidateHTTPURL(raw string) (*url.URL, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, errors.New("anansi: empty URL")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("anansi: invalid URL %q: %w", RedactURL(trimmed), SanitizeURLError(err, trimmed))
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("%w: unsupported URL scheme %q", ErrBlockedAddress, u.Scheme)
	}
	if u.Opaque != "" {
		return nil, fmt.Errorf("anansi: invalid opaque URL %q", RedactURL(trimmed))
	}
	if u.Hostname() == "" {
		return nil, fmt.Errorf("anansi: URL %q missing host", RedactURL(trimmed))
	}
	return u, nil
}

// ResolveSafeDialer applies standard SafeDialer option precedence: an explicit
// SafeDialer takes precedence; otherwise when blockPrivate is true, a default
// SafeDialer is constructed (optionally backed by baseDial); otherwise nil.
func ResolveSafeDialer(
	sd *SafeDialer,
	blockPrivate bool,
	baseDial func(context.Context, string, string) (net.Conn, error),
) *SafeDialer {
	if sd != nil {
		return sd
	}
	if !blockPrivate {
		return nil
	}
	if baseDial != nil {
		return NewSafeDialer(WithBaseDialer(baseDial))
	}
	return NewSafeDialer()
}
