package anansi

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/ShellMonster/anansi-spider/internal/pool"
)

const (
	defaultMaxIdleConns          = 1024
	defaultMaxIdleConnsPerHost   = 128
	defaultMaxConnsPerHost       = 128
	defaultIdleConnTimeout       = 90 * time.Second
	defaultDialTimeout           = 15 * time.Second
	defaultKeepAlive             = 30 * time.Second
	defaultTLSHandshakeTimeout   = 10 * time.Second
	defaultResponseHeaderTimeout = 30 * time.Second
	defaultExpectContinueTimeout = 1 * time.Second
	defaultRequestTimeout        = 30 * time.Second
	defaultMaxBodyBytes          = 16 << 20 // 16 MiB
	defaultProxyTransportTTL     = 5 * time.Minute
	defaultProxyCleanupInterval  = 1 * time.Minute
	defaultMaxProxyTransports    = 256
	defaultMaxTargetIPTransports = 256
	keepAliveDrainLimit          = 64 << 10 // 64 KiB
	directReadMaxPrealloc        = 256 << 10
)

// HTTPDownloaderConfig tunes connection pooling, timeouts, response size
// limits, cookie session handling, and per-proxy transport caching.
type HTTPDownloaderConfig struct {
	MaxIdleConns          int
	MaxIdleConnsPerHost   int
	MaxConnsPerHost       int
	IdleConnTimeout       time.Duration
	DialTimeout           time.Duration
	KeepAlive             time.Duration
	TLSHandshakeTimeout   time.Duration
	ResponseHeaderTimeout time.Duration
	ExpectContinueTimeout time.Duration
	RequestTimeout        time.Duration
	DisableHTTP2          bool
	MaxBodyBytes          int64
	TruncateOnMaxBody     bool
	AllowedContentTypes   []string
	BlockedContentTypes   []string
	AllowedHosts          []string
	TLSClientConfig       *tls.Config
	CookieJar             http.CookieJar
	EnableCookies         bool
	CheckRedirect         func(req *http.Request, via []*http.Request) error
	ProxyTransportTTL     time.Duration
	ProxyCleanupInterval  time.Duration
	MaxProxyTransports    int
	bufferPool            *pool.BufferPool
	DialContext           func(ctx context.Context, network, addr string) (net.Conn, error)
	BlockPrivateIPs       bool
	SafeDialer            *SafeDialer
}

// DefaultHTTPDownloaderConfig returns production-tuned HTTPDownloader defaults.
func DefaultHTTPDownloaderConfig() HTTPDownloaderConfig {
	return HTTPDownloaderConfig{
		MaxIdleConns:          defaultMaxIdleConns,
		MaxIdleConnsPerHost:   defaultMaxIdleConnsPerHost,
		MaxConnsPerHost:       defaultMaxConnsPerHost,
		IdleConnTimeout:       defaultIdleConnTimeout,
		DialTimeout:           defaultDialTimeout,
		KeepAlive:             defaultKeepAlive,
		TLSHandshakeTimeout:   defaultTLSHandshakeTimeout,
		ResponseHeaderTimeout: defaultResponseHeaderTimeout,
		ExpectContinueTimeout: defaultExpectContinueTimeout,
		RequestTimeout:        defaultRequestTimeout,
		MaxBodyBytes:          defaultMaxBodyBytes,
		ProxyTransportTTL:     defaultProxyTransportTTL,
		ProxyCleanupInterval:  defaultProxyCleanupInterval,
		MaxProxyTransports:    defaultMaxProxyTransports,
		bufferPool:            pool.Default,
	}
}

func (c *HTTPDownloaderConfig) normalize() {
	if c.MaxIdleConns <= 0 {
		c.MaxIdleConns = defaultMaxIdleConns
	}
	if c.MaxIdleConnsPerHost <= 0 {
		c.MaxIdleConnsPerHost = defaultMaxIdleConnsPerHost
	}
	if c.MaxConnsPerHost <= 0 {
		c.MaxConnsPerHost = defaultMaxConnsPerHost
	}
	if c.IdleConnTimeout <= 0 {
		c.IdleConnTimeout = defaultIdleConnTimeout
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = defaultDialTimeout
	}
	if c.KeepAlive <= 0 {
		c.KeepAlive = defaultKeepAlive
	}
	if c.TLSHandshakeTimeout <= 0 {
		c.TLSHandshakeTimeout = defaultTLSHandshakeTimeout
	}
	if c.ResponseHeaderTimeout <= 0 {
		c.ResponseHeaderTimeout = defaultResponseHeaderTimeout
	}
	if c.ExpectContinueTimeout <= 0 {
		c.ExpectContinueTimeout = defaultExpectContinueTimeout
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = defaultRequestTimeout
	}
	if c.MaxBodyBytes <= 0 {
		c.MaxBodyBytes = defaultMaxBodyBytes
	} else if c.MaxBodyBytes > math.MaxInt64-1 {
		c.MaxBodyBytes = math.MaxInt64 - 1
	}
	if c.ProxyTransportTTL <= 0 {
		c.ProxyTransportTTL = defaultProxyTransportTTL
	}
	if c.ProxyCleanupInterval <= 0 {
		c.ProxyCleanupInterval = defaultProxyCleanupInterval
	}
	if c.MaxProxyTransports <= 0 {
		c.MaxProxyTransports = defaultMaxProxyTransports
	}
	if c.bufferPool == nil {
		c.bufferPool = pool.Default
	}
	c.AllowedContentTypes = NormalizeContentTypePrefixes(c.AllowedContentTypes)
	c.BlockedContentTypes = NormalizeContentTypePrefixes(c.BlockedContentTypes)
	c.AllowedHosts = normalizeAllowedHosts(c.AllowedHosts)
}

// HTTPDownloaderOption customizes an HTTPDownloader created by NewHTTPDownloader.
type HTTPDownloaderOption func(*HTTPDownloaderConfig)

// WithMaxBodyBytes sets the maximum buffered response body size in bytes.
func WithMaxBodyBytes(n int64) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.MaxBodyBytes = n }
}

// WithTruncateOnMaxBody controls whether responses exceeding MaxBodyBytes are
// truncated instead of returning *BodyTooLargeError.
func WithTruncateOnMaxBody(truncate bool) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.TruncateOnMaxBody = truncate }
}

// WithTLSConfig sets a custom *tls.Config for outgoing HTTPS connections.
func WithTLSConfig(tlsCfg *tls.Config) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.TLSClientConfig = tlsCfg }
}

// WithCookieJar enables session cookie persistence using jar.
func WithCookieJar(jar http.CookieJar) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) {
		c.CookieJar = jar
		c.EnableCookies = jar != nil
	}
}

// WithCookies enables in-memory stdlib cookie jars when enabled is true.
// Unless a custom jar is supplied via WithCookieJar, jars are isolated per
// (accountID, proxyKey) inside a bounded LRU cache so rotating proxies and
// multiple accounts never leak cookies across sessions.
func WithCookies(enabled bool) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.EnableCookies = enabled }
}

// WithHTTPMaxConnsPerHost sets the maximum total number of active connections
// (dialing, active, and idle) per host on each HTTP transport. Defaults to 128.
func WithHTTPMaxConnsPerHost(n int) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.MaxConnsPerHost = n }
}

// WithAllowedContentTypes restricts HTTPDownloader to responses whose
// Content-Type media type matches at least one of the given case-insensitive
// prefixes (e.g., "text/", "application/json"). Checked before reading response
// bodies; violations return *DisallowedContentTypeError (wrapping
// ErrDisallowedContentType).
func WithAllowedContentTypes(prefixes ...string) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) {
		c.AllowedContentTypes = append(c.AllowedContentTypes[:0], prefixes...)
	}
}

// WithBlockedContentTypes rejects responses whose Content-Type media type
// matches any of the given case-insensitive prefixes (e.g., "application/pdf",
// "video/", "application/octet-stream"). Checked before reading response
// bodies; violations return *DisallowedContentTypeError (wrapping
// ErrDisallowedContentType).
func WithBlockedContentTypes(prefixes ...string) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) {
		c.BlockedContentTypes = append(c.BlockedContentTypes[:0], prefixes...)
	}
}

// WithRequestTimeout sets the default per-attempt download timeout.
func WithRequestTimeout(d time.Duration) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.RequestTimeout = d }
}

// WithCheckRedirect sets a custom redirect policy on the underlying http.Client.
func WithCheckRedirect(fn func(req *http.Request, via []*http.Request) error) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.CheckRedirect = fn }
}

// WithProxyTransportTTL sets the idle eviction TTL for per-proxy transports.
func WithProxyTransportTTL(ttl time.Duration) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.ProxyTransportTTL = ttl }
}

// WithProxyCleanupInterval sets how often idle proxy transports are swept.
func WithProxyCleanupInterval(d time.Duration) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.ProxyCleanupInterval = d }
}

// WithMaxProxyTransports sets the maximum number of cached per-proxy transports
// retained simultaneously before oldest-lastUsed eviction runs (defaults to 256).
func WithMaxProxyTransports(n int) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.MaxProxyTransports = n }
}

// WithDisableHTTP2 disables automatic HTTP/2 negotiation when true.
func WithDisableHTTP2(disable bool) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.DisableHTTP2 = disable }
}

// WithHTTPDialContext sets a custom base DialContext function for outgoing
// connections made by HTTPDownloader.
func WithHTTPDialContext(fn func(ctx context.Context, network, addr string) (net.Conn, error)) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.DialContext = fn }
}

// WithBlockPrivateIPs installs a SafeDialer on HTTPDownloader transports so
// private, loopback, link-local/cloud metadata, and special-use IP addresses
// (including TargetIP overrides, proxied destinations, and redirect targets)
// are rejected with ErrBlockedAddress.
func WithBlockPrivateIPs(block bool) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.BlockPrivateIPs = block }
}

// WithSafeDialer installs a custom SafeDialer on HTTPDownloader for direct
// dialing, TargetIP validation, proxied destination validation, and redirect
// validation.
func WithSafeDialer(sd *SafeDialer) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) { c.SafeDialer = sd }
}

// WithHTTPAllowedHosts restricts HTTPDownloader to destination hosts matching
// at least one exact host or "*.example.com" subdomain wildcard on both the
// initial URL and every 3xx redirect hop. Violations return an error wrapping
// ErrHostNotAllowed.
func WithHTTPAllowedHosts(hosts ...string) HTTPDownloaderOption {
	return func(c *HTTPDownloaderConfig) {
		c.AllowedHosts = append(c.AllowedHosts[:0], hosts...)
	}
}

func (d *HTTPDownloader) buildCheckRedirect(
	req *Request,
	origURL *url.URL,
	useProxy bool,
	targetIP string,
) func(*http.Request, []*http.Request) error {
	userCheckRedirect := d.cfg.CheckRedirect
	origHost := ""
	if origURL != nil {
		origHost = canonicalHost(origURL.Hostname())
	}
	accountHeaderKeys := AccountHeaderKeys(req)

	return func(nextReq *http.Request, via []*http.Request) error {
		if nextReq == nil || nextReq.URL == nil {
			return fmt.Errorf("%w: missing redirect URL", ErrBlockedAddress)
		}
		if _, err := ValidateHTTPURL(nextReq.URL.String()); err != nil {
			return fmt.Errorf("anansi: invalid redirect URL: %w", err)
		}

		nextHost := canonicalHost(nextReq.URL.Hostname())
		if len(d.cfg.AllowedHosts) > 0 {
			if err := CheckAllowedHost(nextReq.URL.Hostname(), d.cfg.AllowedHosts); err != nil {
				return fmt.Errorf("anansi: disallowed redirect host %q: %w", nextReq.URL.Hostname(), err)
			}
			if nextReq.Host != "" {
				hostOverride := extractTargetIPHost(nextReq.Host)
				if canonicalHost(hostOverride) != nextHost {
					if err := CheckAllowedHost(hostOverride, d.cfg.AllowedHosts); err != nil {
						return fmt.Errorf("anansi: disallowed redirect Host header %q: %w", nextReq.Host, err)
					}
				}
			}
		}

		if d.safeDialer != nil {
			if !useProxy && targetIP != "" && origHost != "" && nextHost == origHost {
				if checkErr := d.safeDialer.checkHostSuffix(nextReq.URL.Hostname()); checkErr != nil {
					return fmt.Errorf("anansi: blocked redirect host %q: %w", nextReq.URL.Hostname(), checkErr)
				}
				if checkErr := d.safeDialer.CheckHost(nextReq.Context(), extractTargetIPHost(targetIP)); checkErr != nil {
					return fmt.Errorf("anansi: blocked redirect TargetIP %q: %w", targetIP, checkErr)
				}
			} else {
				if checkErr := d.safeDialer.CheckHost(nextReq.Context(), nextReq.URL.Hostname()); checkErr != nil {
					return fmt.Errorf("anansi: blocked redirect host %q: %w", nextReq.URL.Hostname(), checkErr)
				}
			}
			// Also validate any explicit Host header override carried across redirects (F-01).
			if nextReq.Host != "" {
				hostOverride := extractTargetIPHost(nextReq.Host)
				if canonicalHost(hostOverride) != nextHost {
					if checkErr := d.safeDialer.CheckHost(nextReq.Context(), hostOverride); checkErr != nil {
						return fmt.Errorf("anansi: blocked redirect Host header %q: %w", nextReq.Host, checkErr)
					}
				}
			}
		}

		// Strip credentials on cross-origin (scheme, host, or port mismatch)
		// redirects so Authorization, Cookie, Account.Headers, and custom API-key
		// headers never leak in cleartext or to foreign origins/ports (F-02).
		if shouldStripRedirectAuthHeaders(nextReq, via, origURL) {
			StripSensitiveRedirectHeaders(nextReq.Header, accountHeaderKeys)
		}

		if userCheckRedirect != nil {
			return userCheckRedirect(nextReq, via)
		}
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		return nil
	}
}

func shouldStripRedirectAuthHeaders(nextReq *http.Request, via []*http.Request, origURL *url.URL) bool {
	if nextReq == nil || nextReq.URL == nil {
		return true
	}
	if origURL != nil && canonicalHost(origURL.Hostname()) != "" && !SameOrigin(origURL, nextReq.URL) {
		return true
	}
	for _, prev := range via {
		if prev == nil || prev.URL == nil {
			continue
		}
		if !SameOrigin(prev.URL, nextReq.URL) {
			return true
		}
	}
	return false
}
