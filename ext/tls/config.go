package tls

import (
	"context"
	"crypto/x509"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

const (
	defaultRequestTimeout        = 30 * time.Second
	defaultDialTimeout           = 15 * time.Second
	defaultKeepAlive             = 30 * time.Second
	defaultResponseHeaderTimeout = 30 * time.Second
	defaultIdleConnTimeout       = 90 * time.Second
	defaultMaxIdleConns          = 256
	defaultMaxIdleConnsPerHost   = 64
	defaultMaxConnsPerHost       = 64
	defaultMaxBodyBytes          = 16 << 20 // 16 MiB
	defaultMaxPoolSize           = 128
	defaultClientPoolTTL         = 5 * time.Minute
	defaultClientCleanupInterval = 1 * time.Minute
)

// ProfileResolver dynamically selects a Profile for an individual Attempt.
// Returning a zero Profile falls back to Config.Profile.
type ProfileResolver func(attempt *anansi.Attempt) Profile

// Config configures a Downloader created by NewDownloader or NewDownloaderWithConfig.
// Config stores no context.Context values (ADR-05).
type Config struct {
	// Profile is the default browser TLS/HTTP2 profile (default DefaultProfile()).
	Profile Profile

	// CustomFingerprint optionally sets a custom JA3 / Akamai H2 fingerprint as
	// the default profile for this Downloader. When non-nil, it takes precedence
	// over Profile and is validated and compiled at NewDownloader time.
	CustomFingerprint *CustomFingerprint

	// CustomProfiles optionally registers named CustomFingerprints selectable via
	// MetaTLSProfile or Attempt.Profile.TLSKey. All entries are validated and
	// compiled at NewDownloader time.
	CustomProfiles map[string]CustomFingerprint

	// ProfileResolver optionally resolves a per-attempt Profile (e.g., bridging
	// a higher-level BrowserProfile middleware without double-picking).
	ProfileResolver ProfileResolver

	// ApplyProfileHeaders controls whether missing User-Agent and profile
	// DefaultHeaders are populated onto outgoing requests. Caller-supplied
	// headers on Request always take precedence. Default: true.
	ApplyProfileHeaders bool

	// DisableHTTP2 forces HTTP/1.1 when true.
	DisableHTTP2 bool

	// DisableHTTP3 disables HTTP/3 (QUIC/UDP) when true. Default: true.
	DisableHTTP3 bool

	// RandomTLSExtensionOrder enables TLS extension shuffling on tls-client.
	RandomTLSExtensionOrder bool

	// FollowRedirects controls whether HTTP 3xx redirects are followed. Default: true.
	FollowRedirects bool

	// CheckRedirect optionally customizes redirect handling when FollowRedirects is true.
	CheckRedirect func(req *http.Request, via []*http.Request) error

	// CookieJar stores session cookies shared across all pooled clients when
	// explicitly supplied by the caller.
	CookieJar http.CookieJar

	// EnableCookies allocates an isolated in-memory cookie jar per
	// (accountID, sessionID, proxyKey, profileKey) tuple (evicted with TTL/LRU sweep)
	// when CookieJar is nil.
	EnableCookies bool

	// InsecureSkipVerify disables TLS certificate verification (tests only).
	InsecureSkipVerify bool

	// RootCAs optionally supplies custom trusted root certificates.
	RootCAs *x509.CertPool

	// MaxBodyBytes bounds buffered response body size AFTER decompression.
	// Default: 16 MiB.
	MaxBodyBytes int64

	// TruncateOnMaxBody truncates responses exceeding MaxBodyBytes instead of
	// returning *anansi.BodyTooLargeError.
	TruncateOnMaxBody bool

	// AllowedContentTypes, when non-empty, restricts accepted responses to
	// Content-Type media types matching at least one case-insensitive prefix
	// (e.g., "text/html", "application/json", "text/"). Disallowed responses
	// are rejected with ErrDisallowedContentType before body decompression or
	// buffering.
	AllowedContentTypes []string

	// BlockedContentTypes rejects responses whose Content-Type media type
	// matches any case-insensitive prefix (evaluated before
	// AllowedContentTypes) with ErrDisallowedContentType before body
	// decompression or buffering.
	BlockedContentTypes []string

	// AllowedHosts, when non-empty, restricts requests, explicit Host header
	// overrides, and 3xx redirect destinations to exact hosts or "*.example.com"
	// wildcard patterns. Violations return anansi.ErrHostNotAllowed.
	AllowedHosts []string

	// RequestTimeout is the default per-attempt timeout when Request.Timeout <= 0.
	RequestTimeout time.Duration

	// DialTimeout bounds raw TCP connection establishment.
	DialTimeout time.Duration

	// KeepAlive sets TCP keep-alive probe interval.
	KeepAlive time.Duration

	// ResponseHeaderTimeout bounds time waiting for response headers.
	ResponseHeaderTimeout time.Duration

	// IdleConnTimeout bounds how long idle keep-alive connections stay pooled.
	IdleConnTimeout time.Duration

	// MaxIdleConns bounds total idle connections per pooled client.
	MaxIdleConns int

	// MaxIdleConnsPerHost bounds idle connections per host per pooled client.
	MaxIdleConnsPerHost int

	// MaxConnsPerHost bounds total active connections per host per pooled client.
	MaxConnsPerHost int

	// MaxPoolSize bounds the number of cached (profileKey, proxyKey) clients.
	// When full, expired/idle entries and then LRU entries are evicted.
	MaxPoolSize int

	// ClientPoolTTL is the idle eviction duration for cached (profileKey, proxyKey) clients.
	ClientPoolTTL time.Duration

	// ClientCleanupInterval controls how frequently expired/idle clients are swept.
	ClientCleanupInterval time.Duration

	// DialContext optionally overrides the underlying raw TCP dialer for direct
	// connections (e.g., to install an anansi.SafeDialer SSRF guard or custom DNS dialer).
	DialContext func(ctx context.Context, network, addr string) (net.Conn, error)

	// BlockPrivateIPs installs an anansi.SafeDialer on Downloader so private,
	// loopback, link-local/cloud metadata, and special-use IP addresses
	// (including TargetIP overrides, proxied destinations, and redirect targets)
	// are rejected with anansi.ErrBlockedAddress.
	BlockPrivateIPs bool

	// SafeDialer installs a custom *anansi.SafeDialer for direct dialing,
	// TargetIP validation, proxied destination validation, and redirect
	// validation. Takes precedence over BlockPrivateIPs when non-nil.
	SafeDialer *anansi.SafeDialer

	// now is an internal clock override used by deterministic tests.
	now func() time.Time
}

// DefaultConfig returns production-tuned defaults for ext/tls Downloader.
func DefaultConfig() Config {
	return Config{
		Profile:               DefaultProfile(),
		ApplyProfileHeaders:   true,
		DisableHTTP2:          false,
		DisableHTTP3:          true,
		FollowRedirects:       true,
		MaxBodyBytes:          defaultMaxBodyBytes,
		RequestTimeout:        defaultRequestTimeout,
		DialTimeout:           defaultDialTimeout,
		KeepAlive:             defaultKeepAlive,
		ResponseHeaderTimeout: defaultResponseHeaderTimeout,
		IdleConnTimeout:       defaultIdleConnTimeout,
		MaxIdleConns:          defaultMaxIdleConns,
		MaxIdleConnsPerHost:   defaultMaxIdleConnsPerHost,
		MaxConnsPerHost:       defaultMaxConnsPerHost,
		MaxPoolSize:           defaultMaxPoolSize,
		ClientPoolTTL:         defaultClientPoolTTL,
		ClientCleanupInterval: defaultClientCleanupInterval,
	}
}

func (c *Config) normalize() {
	if c.Profile.isZero() {
		c.Profile = DefaultProfile()
	} else {
		c.Profile = c.Profile.Clone()
	}
	if c.MaxBodyBytes <= 0 {
		c.MaxBodyBytes = defaultMaxBodyBytes
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = defaultRequestTimeout
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = defaultDialTimeout
	}
	if c.KeepAlive <= 0 {
		c.KeepAlive = defaultKeepAlive
	}
	if c.ResponseHeaderTimeout <= 0 {
		c.ResponseHeaderTimeout = defaultResponseHeaderTimeout
	}
	if c.IdleConnTimeout <= 0 {
		c.IdleConnTimeout = defaultIdleConnTimeout
	}
	if c.MaxIdleConns <= 0 {
		c.MaxIdleConns = defaultMaxIdleConns
	}
	if c.MaxIdleConnsPerHost <= 0 {
		c.MaxIdleConnsPerHost = defaultMaxIdleConnsPerHost
	}
	if c.MaxConnsPerHost <= 0 {
		c.MaxConnsPerHost = defaultMaxConnsPerHost
	}
	if c.MaxPoolSize <= 0 {
		c.MaxPoolSize = defaultMaxPoolSize
	}
	if c.ClientPoolTTL <= 0 {
		c.ClientPoolTTL = defaultClientPoolTTL
	}
	if c.ClientCleanupInterval <= 0 {
		c.ClientCleanupInterval = defaultClientCleanupInterval
	}
	c.AllowedContentTypes = anansi.NormalizeContentTypePrefixes(c.AllowedContentTypes)
	c.BlockedContentTypes = anansi.NormalizeContentTypePrefixes(c.BlockedContentTypes)
	c.AllowedHosts = trimNonEmptyHosts(c.AllowedHosts)
	if c.now == nil {
		c.now = time.Now
	}
}

func trimNonEmptyHosts(hosts []string) []string {
	if len(hosts) == 0 {
		return nil
	}
	out := make([]string, 0, len(hosts))
	for _, h := range hosts {
		if trimmed := strings.TrimSpace(h); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
