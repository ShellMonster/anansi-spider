package tls

import (
	"context"
	"crypto/x509"
	"net"
	"net/http"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// Option customizes Config for NewDownloader.
type Option func(*Config)

// WithProfile sets the default browser TLS/HTTP2 profile.
func WithProfile(profile Profile) Option {
	return func(c *Config) { c.Profile = profile.Clone() }
}

// WithProfileName sets the default profile by built-in name or alias.
// If name is unrecognized, the current profile is preserved.
func WithProfileName(name string) Option {
	return func(c *Config) {
		if p, ok := LookupProfile(name); ok {
			c.Profile = p
		}
	}
}

// WithProfileResolver installs a per-attempt profile selection hook.
func WithProfileResolver(fn ProfileResolver) Option {
	return func(c *Config) { c.ProfileResolver = fn }
}

// WithCustomFingerprint sets a custom JA3 / Akamai H2 fingerprint as the
// Downloader's default profile. It is validated and compiled at NewDownloader time.
func WithCustomFingerprint(fp CustomFingerprint) Option {
	return func(c *Config) {
		cp := fp.Clone()
		c.CustomFingerprint = &cp
	}
}

// WithCustomProfiles registers named custom JA3 / Akamai H2 fingerprints
// usable via MetaTLSProfile or Attempt.Profile.TLSKey. All profiles are
// validated and compiled at NewDownloader time.
func WithCustomProfiles(customs map[string]CustomFingerprint) Option {
	return func(c *Config) {
		if len(customs) == 0 {
			return
		}
		if c.CustomProfiles == nil {
			c.CustomProfiles = make(map[string]CustomFingerprint, len(customs))
		}
		for name, fp := range customs {
			c.CustomProfiles[name] = fp.Clone()
		}
	}
}

// WithApplyProfileHeaders toggles automatic filling of missing User-Agent and
// profile default headers.
func WithApplyProfileHeaders(enabled bool) Option {
	return func(c *Config) { c.ApplyProfileHeaders = enabled }
}

// WithDisableHTTP2 forces HTTP/1.1 when true.
func WithDisableHTTP2(disable bool) Option {
	return func(c *Config) { c.DisableHTTP2 = disable }
}

// WithDisableHTTP3 disables HTTP/3 on tls-client when true.
func WithDisableHTTP3(disable bool) Option {
	return func(c *Config) { c.DisableHTTP3 = disable }
}

// WithEnableHTTP3 enables HTTP/3 (QUIC) on tls-client when enabled is true
// (symmetric with WithDisableHTTP3; HTTP/3 is disabled by default).
func WithEnableHTTP3(enabled bool) Option {
	return func(c *Config) { c.DisableHTTP3 = !enabled }
}

// WithRandomTLSExtensionOrder enables TLS extension shuffling on tls-client.
func WithRandomTLSExtensionOrder(enabled bool) Option {
	return func(c *Config) { c.RandomTLSExtensionOrder = enabled }
}

// WithFollowRedirects controls whether 3xx redirects are followed.
func WithFollowRedirects(follow bool) Option {
	return func(c *Config) { c.FollowRedirects = follow }
}

// WithCheckRedirect sets a custom redirect policy (active when FollowRedirects is true).
func WithCheckRedirect(fn func(req *http.Request, via []*http.Request) error) Option {
	return func(c *Config) { c.CheckRedirect = fn }
}

// WithCookieJar enables session cookie persistence backed by jar.
func WithCookieJar(jar http.CookieJar) Option {
	return func(c *Config) {
		c.CookieJar = jar
		c.EnableCookies = jar != nil
	}
}

// WithCookies enables isolated per-(accountID, sessionID, proxyKey, profileKey)
// in-memory stdlib cookie jars when enabled is true and no explicit CookieJar
// was supplied via WithCookieJar.
func WithCookies(enabled bool) Option {
	return func(c *Config) { c.EnableCookies = enabled }
}

// WithInsecureSkipVerify disables TLS certificate verification (intended for tests).
func WithInsecureSkipVerify(skip bool) Option {
	return func(c *Config) { c.InsecureSkipVerify = skip }
}

// WithRootCAs sets custom trusted root CAs for TLS verification.
func WithRootCAs(pool *x509.CertPool) Option {
	return func(c *Config) { c.RootCAs = pool }
}

// WithMaxBodyBytes sets the maximum post-decompression response body size.
func WithMaxBodyBytes(n int64) Option {
	return func(c *Config) { c.MaxBodyBytes = n }
}

// WithTruncateOnMaxBody truncates oversized responses instead of returning *anansi.BodyTooLargeError.
func WithTruncateOnMaxBody(truncate bool) Option {
	return func(c *Config) { c.TruncateOnMaxBody = truncate }
}

// WithAllowedContentTypes restricts accepted response Content-Type values to
// media types matching at least one case-insensitive prefix (e.g., "text/html",
// "application/json", "text/"). Disallowed responses are rejected with
// ErrDisallowedContentType before decompressing or buffering the body.
func WithAllowedContentTypes(prefixes ...string) Option {
	return func(c *Config) {
		c.AllowedContentTypes = anansi.NormalizeContentTypePrefixes(prefixes)
	}
}

// WithBlockedContentTypes rejects responses whose Content-Type media type
// matches any case-insensitive prefix (e.g., "video/", "audio/",
// "application/octet-stream") with ErrDisallowedContentType before
// decompressing or buffering the body.
func WithBlockedContentTypes(prefixes ...string) Option {
	return func(c *Config) {
		c.BlockedContentTypes = anansi.NormalizeContentTypePrefixes(prefixes)
	}
}

// WithAllowedHosts restricts initial request URLs, explicit Host header
// overrides, and 3xx redirect destinations to exact hosts or "*.example.com"
// subdomain wildcards. Disallowed destinations fail with anansi.ErrHostNotAllowed.
func WithAllowedHosts(hosts ...string) Option {
	return func(c *Config) {
		c.AllowedHosts = trimNonEmptyHosts(hosts)
	}
}

// WithRequestTimeout sets the default per-attempt timeout.
func WithRequestTimeout(d time.Duration) Option {
	return func(c *Config) { c.RequestTimeout = d }
}

// WithDialTimeout sets the raw TCP dial timeout.
func WithDialTimeout(d time.Duration) Option {
	return func(c *Config) { c.DialTimeout = d }
}

// WithResponseHeaderTimeout sets the timeout waiting for response headers.
func WithResponseHeaderTimeout(d time.Duration) Option {
	return func(c *Config) { c.ResponseHeaderTimeout = d }
}

// WithIdleConnTimeout sets the keep-alive idle connection timeout.
func WithIdleConnTimeout(d time.Duration) Option {
	return func(c *Config) { c.IdleConnTimeout = d }
}

// WithMaxPoolSize sets the maximum number of cached (profileKey, proxyKey) clients.
func WithMaxPoolSize(n int) Option {
	return func(c *Config) { c.MaxPoolSize = n }
}

// WithClientPoolTTL sets the idle eviction TTL for cached clients.
func WithClientPoolTTL(ttl time.Duration) Option {
	return func(c *Config) { c.ClientPoolTTL = ttl }
}

// WithClientCleanupInterval sets how often idle clients are swept.
func WithClientCleanupInterval(d time.Duration) Option {
	return func(c *Config) { c.ClientCleanupInterval = d }
}

// WithDialContext overrides the underlying direct TCP dialer.
func WithDialContext(fn func(ctx context.Context, network, addr string) (net.Conn, error)) Option {
	return func(c *Config) { c.DialContext = fn }
}

// WithBlockPrivateIPs installs an anansi.SafeDialer on Downloader so private,
// loopback, link-local/cloud metadata, and special-use IP addresses (including
// TargetIP overrides, proxied destinations, and redirect targets) are rejected
// with anansi.ErrBlockedAddress.
func WithBlockPrivateIPs(block bool) Option {
	return func(c *Config) { c.BlockPrivateIPs = block }
}

// WithSafeDialer installs a custom *anansi.SafeDialer on Downloader for direct
// dialing, TargetIP validation, proxied destination validation, and redirect
// validation.
func WithSafeDialer(sd *anansi.SafeDialer) Option {
	return func(c *Config) { c.SafeDialer = sd }
}
