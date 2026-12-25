package tls

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	fhttp "github.com/bogdanfinn/fhttp"
	tls_client "github.com/bogdanfinn/tls-client"
	"github.com/bogdanfinn/tls-client/profiles"
)

type tlsClientKey struct {
	accountID  string
	sessionID  string
	profileKey string
	proxyKey   string
	enableH3   bool
	targetHost string
	targetIP   string
}

type pooledTLSClient struct {
	client    tls_client.HttpClient
	dialFn    func(ctx context.Context, network, addr string) (net.Conn, error)
	proxyURL  string
	expiresAt time.Time
	lastUsed  atomic.Int64
	inFlight  int  // guarded by tlsClientEngine.mu
	retired   bool // guarded by tlsClientEngine.mu
}

func (e *tlsClientEngine) makeRelease(entry *pooledTLSClient) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			var toClose tls_client.HttpClient
			e.mu.Lock()
			entry.inFlight--
			if entry.retired && entry.inFlight == 0 {
				toClose = entry.client
			}
			e.mu.Unlock()
			if toClose != nil {
				e.closeTLSClient(toClose)
			}
		})
	}
}

func retireEntryLocked(entry *pooledTLSClient) tls_client.HttpClient {
	if entry == nil {
		return nil
	}
	entry.retired = true
	if entry.inFlight == 0 {
		return entry.client
	}
	return nil
}

func (e *tlsClientEngine) putPoolEntryLocked(key tlsClientKey, entry *pooledTLSClient) {
	e.pool[key] = entry
	if key.sessionID != "" && e.poolBySession != nil {
		bucket := e.poolBySession[key.sessionID]
		if bucket == nil {
			bucket = make(map[tlsClientKey]struct{})
			e.poolBySession[key.sessionID] = bucket
		}
		bucket[key] = struct{}{}
	}
}

func (e *tlsClientEngine) deletePoolEntryLocked(key tlsClientKey) {
	delete(e.pool, key)
	if key.sessionID != "" && e.poolBySession != nil {
		if bucket := e.poolBySession[key.sessionID]; bucket != nil {
			delete(bucket, key)
			if len(bucket) == 0 {
				delete(e.poolBySession, key.sessionID)
			}
		}
	}
}

func (e *tlsClientEngine) getClient(
	profile Profile,
	proxy *anansi.ProxyEndpoint,
	accountID string,
	sessionID string,
	origHost string,
	targetIP string,
) (tls_client.HttpClient, string, func(), error) {
	var (
		cp         profiles.ClientProfile
		profileKey string
	)
	if profile.customClientProfile != nil {
		cp = *profile.customClientProfile
		profileKey = profile.customPoolKey
		if profileKey == "" {
			profileKey = "custom:" + strings.TrimSpace(profile.Name)
		}
	} else {
		var ok bool
		cp, ok = ResolveTLSClientProfile(profile.TLSClientKey)
		if !ok {
			return nil, "", nil, fmt.Errorf("%w: %q", ErrUnknownProfile, profile.TLSClientKey)
		}
		profileKey = strings.TrimSpace(profile.TLSClientKey)
	}

	proxyKey, proxyURLStr, egressIP, expiresAt, err := resolveProxyKey(proxy)
	if err != nil {
		return nil, "", nil, err
	}

	var boundHost, boundIP string
	if proxyURLStr == "" {
		normIP := normalizeTargetIP(targetIP)
		normHost := normalizeHost(origHost)
		if normIP != "" && normHost != "" {
			boundHost = normHost
			boundIP = normIP
		}
	}

	// QUIC/UDP dials in tls-client bypass custom DialContext, SafeDialer, and
	// TargetIP routing; DisableHTTP2 forces HTTP/1.1 (incompatible with HTTP/3
	// protocol racing); and non-SOCKS5 proxies (HTTP/HTTPS/SOCKS4) only support
	// TCP and cannot tunnel QUIC/UDP. Force HTTP/3 off whenever any of those
	// are active.
	enableH3 := !e.cfg.DisableHTTP3 &&
		!e.cfg.DisableHTTP2 &&
		e.safeDialer == nil &&
		e.cfg.DialContext == nil &&
		boundIP == "" &&
		proxySupportsHTTP3(proxyURLStr)
	if !enableH3 && profile.hasOnlyH3ALPN {
		return nil, "", nil, fmt.Errorf("%w: ALPNProtocols must contain at least one non-h3 protocol when HTTP/3 is disabled", ErrInvalidFingerprint)
	}

	// Isolate pooled clients per (accountID, sessionID) whenever per-session
	// cookie jars are enabled so distinct accounts or CallSessionID sessions
	// sharing a proxy/profile never bleed cookies through a shared HttpClient.
	clientAccountID := ""
	clientSessionID := ""
	if e.proxyJars != nil {
		clientAccountID = accountID
		clientSessionID = sessionID
	}
	key := tlsClientKey{
		accountID:  clientAccountID,
		sessionID:  clientSessionID,
		profileKey: profileKey,
		proxyKey:   proxyKey,
		enableH3:   enableH3,
		targetHost: boundHost,
		targetIP:   boundIP,
	}
	jarKey := cookieJarKey{
		accountID:  clientAccountID,
		sessionID:  clientSessionID,
		proxyKey:   proxyKey,
		profileKey: profileKey,
	}

	now := e.cfg.now()
	nowNano := now.UnixNano()

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, "", nil, anansi.ErrDownloaderClosed
	}

	var evicted []tls_client.HttpClient
	if existing, exists := e.pool[key]; exists {
		if existing.proxyURL == proxyURLStr &&
			(existing.expiresAt.IsZero() || now.Before(existing.expiresAt)) {
			existing.lastUsed.Store(nowNano)
			existing.inFlight++
			if e.proxyJars != nil {
				if pj, ok := e.proxyJars[jarKey]; ok {
					pj.lastUsed = nowNano
				}
			}
			c := existing.client
			e.mu.Unlock()
			e.maybeSweep(now)
			return c, egressIP, e.makeRelease(existing), nil
		}
		e.deletePoolEntryLocked(key)
		if c := retireEntryLocked(existing); c != nil {
			evicted = append(evicted, c)
		}
	}

	// Enforce idle sweep and bounded pool capacity before creating a new client.
	if nowNano-e.lastSweep.Load() >= int64(e.cfg.ClientCleanupInterval) {
		_, prunedClients := e.pruneLocked(now)
		evicted = append(evicted, prunedClients...)
		e.lastSweep.Store(nowNano)
	}
	if len(e.pool) >= e.cfg.MaxPoolSize {
		_, prunedClients := e.pruneLocked(now)
		evicted = append(evicted, prunedClients...)
		for len(e.pool) >= e.cfg.MaxPoolSize {
			retired, victimClient := e.evictLRULocked()
			if !retired {
				break
			}
			if victimClient != nil {
				evicted = append(evicted, victimClient)
			}
		}
		e.evictExcessProxyJarsLocked()
	}

	jar, err := e.cookieJarLocked(jarKey, proxyURLStr, expiresAt, now)
	if err != nil {
		e.mu.Unlock()
		e.closeTLSClients(evicted)
		return nil, "", nil, err
	}

	client, dialFn, err := e.newClient(cp, proxyURLStr, enableH3, boundHost, boundIP, jar)
	if err != nil {
		e.mu.Unlock()
		e.closeTLSClients(evicted)
		return nil, "", nil, err
	}

	entry := &pooledTLSClient{
		client:    client,
		dialFn:    dialFn,
		proxyURL:  proxyURLStr,
		expiresAt: expiresAt,
		inFlight:  1,
	}
	entry.lastUsed.Store(nowNano)
	e.putPoolEntryLocked(key, entry)
	e.mu.Unlock()

	e.closeTLSClients(evicted)
	return client, egressIP, e.makeRelease(entry), nil
}

func (e *tlsClientEngine) newClient(
	cp profiles.ClientProfile,
	proxyURL string,
	enableH3 bool,
	boundHost string,
	boundIP string,
	jar fhttp.CookieJar,
) (tls_client.HttpClient, func(ctx context.Context, network, addr string) (net.Conn, error), error) {
	idleTimeout := e.cfg.IdleConnTimeout
	transportOpts := &tls_client.TransportOptions{
		IdleConnTimeout:       &idleTimeout,
		ResponseHeaderTimeout: e.cfg.ResponseHeaderTimeout,
		RootCAs:               e.cfg.RootCAs,
		MaxIdleConns:          e.cfg.MaxIdleConns,
		MaxIdleConnsPerHost:   e.cfg.MaxIdleConnsPerHost,
		MaxConnsPerHost:       e.cfg.MaxConnsPerHost,
		DisableCompression:    true,
	}

	opts := []tls_client.HttpClientOption{
		tls_client.WithClientProfile(cp),
		// Enforce per-attempt timeout via request context so per-Request
		// Timeouts and BodyStream lifecycles work accurately.
		tls_client.WithTimeoutMilliseconds(0),
		tls_client.WithTransportOptions(transportOpts),
	}

	if !enableH3 {
		opts = append(opts, tls_client.WithDisableHttp3())
	} else {
		opts = append(opts, tls_client.WithProtocolRacing())
	}
	if e.cfg.DisableHTTP2 {
		opts = append(opts, tls_client.WithForceHttp1())
	}
	if e.cfg.RandomTLSExtensionOrder {
		opts = append(opts, tls_client.WithRandomTLSExtensionOrder())
	}
	if e.cfg.InsecureSkipVerify {
		opts = append(opts, tls_client.WithInsecureSkipVerify())
	}
	if !e.cfg.FollowRedirects {
		opts = append(opts, tls_client.WithNotFollowRedirects())
	} else if redirectFn := e.redirectFunc(proxyURL != "", boundHost, boundIP); redirectFn != nil {
		opts = append(opts, tls_client.WithCustomRedirectFunc(redirectFn))
	}
	if jar != nil {
		opts = append(opts, tls_client.WithCookieJar(jar))
	}

	// tls-client rejects combining WithDialContext and WithProxyUrl.
	// Proxied clients use built-in HTTP/HTTPS/SOCKS5 proxy tunneling; direct
	// clients use an immutable per-client dialer bound solely to (boundHost, boundIP).
	var dialFn func(ctx context.Context, network, addr string) (net.Conn, error)
	if proxyURL != "" {
		opts = append(opts,
			tls_client.WithProxyUrl(proxyURL),
			tls_client.WithDialer(net.Dialer{
				Timeout:   e.cfg.DialTimeout,
				KeepAlive: e.cfg.KeepAlive,
			}),
		)
	} else {
		dialFn = newBoundTargetIPDialFunc(e.baseDial, boundHost, boundIP)
		opts = append(opts, tls_client.WithDialContext(dialFn))
	}

	client, err := tls_client.NewHttpClient(tls_client.NewNoopLogger(), opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("anansi/tls: create tls-client: %w", anansi.SanitizeURLError(err, proxyURL))
	}
	return client, dialFn, nil
}

// proxySupportsHTTP3 reports whether proxyURL can tunnel QUIC/UDP traffic for
// tls-client HTTP/3 protocol racing: direct connections (empty proxyURL) and
// SOCKS5/SOCKS5h proxies support UDP ASSOCIATE, whereas TCP-only HTTP, HTTPS,
// and SOCKS4 proxies do not.
func proxySupportsHTTP3(proxyURL string) bool {
	if proxyURL == "" {
		return true
	}
	u, err := url.Parse(proxyURL)
	if err != nil {
		return false
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	return scheme == "socks5" || scheme == "socks5h"
}
