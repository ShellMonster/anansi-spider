package tls

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/internal/pool"
)

var (
	_ anansi.Downloader     = (*Downloader)(nil)
	_ anansi.SessionEvictor = (*Downloader)(nil)
)

var (
	// ErrClosed is returned when Download is called on a closed Downloader.
	// It aliases anansi.ErrDownloaderClosed for cross-downloader sentinel parity.
	ErrClosed = anansi.ErrDownloaderClosed
	// ErrUnknownProfile is returned when configured with a TLSClientKey that
	// does not exist in bogdanfinn/tls-client MappedTLSClients.
	ErrUnknownProfile = errors.New("anansi/tls: unknown tls-client profile")
	// ErrInvalidConfig is returned when Downloader options are incompatible
	// (e.g., enabling HTTP/3 together with SafeDialer or BlockPrivateIPs).
	ErrInvalidConfig = errors.New("anansi/tls: invalid configuration")
	// ErrDisallowedContentType is returned when a response Content-Type is
	// rejected by WithAllowedContentTypes or WithBlockedContentTypes before
	// body decompression or buffering. It aliases anansi.ErrDisallowedContentType
	// so errors.Is matches both sentinels.
	ErrDisallowedContentType = anansi.ErrDisallowedContentType
)

type rawResponse struct {
	statusCode    int
	finalURL      string
	headers       http.Header
	body          io.ReadCloser
	contentLength int64
	uncompressed  bool
	proto         string
	elapsed       time.Duration
	egressIP      string
	release       func()
}

// PoolStats reports live client pooling telemetry for a Downloader.
type PoolStats struct {
	TLSClientPoolSize int
}

// Downloader implements anansi.Downloader with browser TLS and HTTP/2
// fingerprint impersonation backed by bogdanfinn/tls-client + fhttp.
// It stores no context.Context values (ADR-05) and is safe for concurrent use
// by multiple worker goroutines.
type Downloader struct {
	cfg            Config
	tlsClient      *tlsClientEngine
	bufPool        *pool.BufferPool
	defaultProfile Profile
	customProfiles map[string]Profile
	initErr        error
	closed         atomic.Bool
}

// NewDownloader creates a Downloader initialized with DefaultConfig and
// customized by opts. Any CustomFingerprint or CustomProfiles options are
// validated and compiled eagerly; validation failures are reported by Err()
// and returned immediately by Download().
func NewDownloader(opts ...Option) *Downloader {
	cfg := DefaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return NewDownloaderWithConfig(cfg)
}

// NewDownloaderWithConfig creates a Downloader from cfg. Any CustomFingerprint
// or CustomProfiles are validated and compiled eagerly.
func NewDownloaderWithConfig(cfg Config) *Downloader {
	cfg.normalize()
	safeDialer := resolveSafeDialer(cfg)
	var initErr error
	if !cfg.DisableHTTP3 && safeDialer != nil {
		initErr = fmt.Errorf("%w: HTTP/3 cannot be enabled with SafeDialer or BlockPrivateIPs because QUIC UDP dials bypass SafeDialer", ErrInvalidConfig)
		cfg.DisableHTTP3 = true
	}
	baseDial := newBaseDialFunc(cfg)
	if safeDialer != nil {
		baseDial = safeDialer.DialContext
	}

	d := &Downloader{
		cfg:            cfg,
		tlsClient:      newTLSClientEngine(cfg, baseDial, safeDialer),
		bufPool:        pool.Default,
		defaultProfile: cfg.Profile,
		initErr:        initErr,
	}
	d.defaultProfile.compileTemplate()

	effectiveDisableH3 := cfg.DisableHTTP3 || cfg.DisableHTTP2 || safeDialer != nil || cfg.DialContext != nil
	if cfg.CustomFingerprint != nil {
		compiled, err := cfg.CustomFingerprint.toProfileWithDisableH3(effectiveDisableH3)
		if err != nil {
			if d.initErr == nil {
				d.initErr = err
			}
		} else {
			d.defaultProfile = compiled
		}
	}

	if len(cfg.CustomProfiles) > 0 {
		d.customProfiles = make(map[string]Profile, len(cfg.CustomProfiles))
		names := slices.Collect(maps.Keys(cfg.CustomProfiles))
		slices.Sort(names)
		for _, name := range names {
			trimmed := strings.TrimSpace(name)
			if trimmed == "" {
				if d.initErr == nil {
					d.initErr = fmt.Errorf("%w: custom profile name must not be empty", ErrInvalidFingerprint)
				}
				continue
			}
			fp := cfg.CustomProfiles[name].Clone()
			if strings.TrimSpace(fp.Name) == "" {
				fp.Name = trimmed
			}
			compiled, err := fp.toProfileWithDisableH3(effectiveDisableH3)
			if err != nil {
				if d.initErr == nil {
					d.initErr = fmt.Errorf("custom profile %q: %w", trimmed, err)
				}
				continue
			}
			d.customProfiles[strings.ToLower(trimmed)] = compiled
		}
	}

	return d
}

// Err returns any eager configuration/fingerprint validation error detected at
// NewDownloader / NewDownloaderWithConfig time.
func (d *Downloader) Err() error {
	if d == nil {
		return nil
	}
	return d.initErr
}

// Download executes attempt using bogdanfinn/tls-client + fhttp and returns the
// decoded anansi.Response.
func (d *Downloader) Download(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
	if attempt == nil || attempt.Request == nil {
		return nil, errors.New("anansi/tls: download attempt or request is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if d.closed.Load() {
		return nil, anansi.ErrDownloaderClosed
	}
	if d.initErr != nil {
		return nil, d.initErr
	}

	req := attempt.Request
	parsedURL, err := anansi.ValidateHTTPURL(req.URL)
	if err != nil {
		return nil, fmt.Errorf("anansi/tls: invalid request URL: %w", err)
	}

	method := strings.ToUpper(strings.TrimSpace(req.Method))
	if method == "" {
		method = http.MethodGet
	}

	profile, browserProfile, err := d.resolveAttemptProfile(attempt)
	if err != nil {
		return nil, err
	}

	timeout := req.Timeout
	if timeout <= 0 {
		timeout = d.cfg.RequestTimeout
	}

	reqCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, timeout)
	}

	rawResp, err := d.tlsClient.do(reqCtx, attempt, parsedURL.Hostname(), method, profile, browserProfile)
	if err != nil {
		if cancel != nil {
			cancel()
		}
		return nil, err
	}

	return buildAnansiResponse(
		req,
		method,
		attempt.TargetIP,
		rawResp,
		d.cfg.MaxBodyBytes,
		d.cfg.TruncateOnMaxBody,
		d.bufPool,
		cancel,
	)
}

func (d *Downloader) resolveProfile(attempt *anansi.Attempt) (Profile, error) {
	p, _, err := d.resolveAttemptProfile(attempt)
	return p, err
}

// resolveAttemptProfile selects the TLS/HTTP2 Profile and effective
// *anansi.BrowserProfile for attempt. When MetaTLSProfile or ProfileResolver
// overrides Attempt.Profile, or when Attempt.Profile maps onto an aliased or
// incompatible TLS Profile (different browser, OS/mobile form factor, or major
// version), browserProfile is returned as nil so the resolved TLS Profile's
// UserAgent, DefaultHeaders, and HeaderOrder govern coherently instead of
// producing a TLS/HTTP chimera fingerprint.
func (d *Downloader) resolveAttemptProfile(attempt *anansi.Attempt) (Profile, *anansi.BrowserProfile, error) {
	// 1. Explicit per-request MetaTLSProfile override.
	if attempt != nil && attempt.Request != nil {
		if name, ok := attempt.Request.Meta(MetaTLSProfile); ok && strings.TrimSpace(name) != "" {
			p, err := d.lookupProfileByName(name)
			return p, nil, err
		}
	}
	// 2. Custom ProfileResolver hook if configured.
	if d.cfg.ProfileResolver != nil {
		if p := d.cfg.ProfileResolver(attempt); !p.isZero() {
			return p, nil, nil
		}
	}
	// 3. Native Attempt.Profile (*anansi.BrowserProfile) TLSKey bridge.
	if attempt != nil && attempt.Profile != nil && strings.TrimSpace(attempt.Profile.TLSKey) != "" {
		p, err := d.lookupProfileByName(attempt.Profile.TLSKey)
		if err != nil {
			return Profile{}, nil, err
		}
		if !isAttemptProfileCompatible(attempt.Profile, p) {
			return p, nil, nil
		}
		return p, attempt.Profile, nil
	}
	// 4. Downloader default (WithCustomFingerprint if set, else Config.Profile).
	var bp *anansi.BrowserProfile
	if attempt != nil && attempt.Profile != nil && isAttemptProfileCompatible(attempt.Profile, d.defaultProfile) {
		bp = attempt.Profile
	}
	return d.defaultProfile, bp, nil
}

func (d *Downloader) lookupProfileByName(name string) (Profile, error) {
	trimmed := strings.TrimSpace(name)
	key := strings.ToLower(trimmed)
	if key == "" {
		return Profile{}, fmt.Errorf("%w: %q", ErrUnknownProfile, trimmed)
	}
	if p, ok := d.customProfiles[key]; ok {
		return p, nil
	}
	if p, ok := builtinProfileMap[key]; ok {
		return p, nil
	}
	if exactKey, _, ok := resolveTLSClientProfileWithKey(trimmed); ok {
		return Profile{
			Name:         exactKey,
			TLSClientKey: exactKey,
		}, nil
	}
	return Profile{}, fmt.Errorf("%w: %q", ErrUnknownProfile, trimmed)
}

// PruneIdleClients evicts expired and idle pooled clients and closes their
// idle connections.
func (d *Downloader) PruneIdleClients() int {
	if d == nil {
		return 0
	}
	return d.tlsClient.PruneIdle()
}

// EvictSession purges all cached scoped cookie jars and retires all pooled TLS
// clients associated with sessionID (implementing anansi.SessionEvictor).
// Clients with active in-flight requests are marked retired and closed only
// once their last borrower releases, never mid-request.
func (d *Downloader) EvictSession(sessionID string) {
	if d == nil || d.tlsClient == nil {
		return
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return
	}
	d.tlsClient.evictSession(sid)
}

// PoolStats returns the current pooled client count.
func (d *Downloader) PoolStats() PoolStats {
	if d == nil {
		return PoolStats{}
	}
	return PoolStats{
		TLSClientPoolSize: d.tlsClient.poolSize(),
	}
}

// Close shuts down the engine, closing all idle connections and releasing
// pooled clients. Calling Close multiple times is safe.
func (d *Downloader) Close() error {
	if d == nil {
		return nil
	}
	if !d.closed.CompareAndSwap(false, true) {
		return nil
	}
	return d.tlsClient.Close()
}

// resolveProxyKey derives a credential-free cache key, normalized URL, egress
// host, and expiration time for an optional ProxyEndpoint.
func resolveProxyKey(proxy *anansi.ProxyEndpoint) (proxyKey, proxyURLStr, egressIP string, expiresAt time.Time, err error) {
	if proxy == nil || strings.TrimSpace(proxy.URL) == "" {
		return "direct", "", "", time.Time{}, nil
	}
	raw := strings.TrimSpace(proxy.URL)
	parsed, parseErr := url.Parse(raw)
	if parseErr != nil {
		return "", "", "", time.Time{}, fmt.Errorf("anansi/tls: invalid proxy URL %q: %w", anansi.RedactURL(raw), anansi.SanitizeURLError(parseErr, raw))
	}
	if parsed.Scheme == "" || parsed.Host == "" {
		return "", "", "", time.Time{}, fmt.Errorf("anansi/tls: invalid proxy URL %q", anansi.RedactURL(raw))
	}
	canonical := parsed.String()
	id := strings.TrimSpace(proxy.ID)
	if id != "" {
		proxyKey = anansi.DeriveProxyID(id)
	} else {
		proxyKey = anansi.DeriveProxyID(canonical)
	}
	return proxyKey, canonical, parsed.Hostname(), proxy.ExpiresAt, nil
}
