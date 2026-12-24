package anansi

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

type targetIPBinding struct {
	host string
	ip   string
}

type cachedProxyTransport struct {
	proxyURL  string
	transport *http.Transport
	expiresAt time.Time
	lastUsed  atomic.Int64
}

type cachedTargetTransport struct {
	transport *http.Transport
	lastUsed  atomic.Int64
}

func (d *HTTPDownloader) newTransport(proxyURL *url.URL, binding *targetIPBinding) *http.Transport {
	dialFn := d.cfg.DialContext
	if dialFn == nil {
		dialer := &net.Dialer{
			Timeout:   d.cfg.DialTimeout,
			KeepAlive: d.cfg.KeepAlive,
		}
		dialFn = dialer.DialContext
	}
	if d.safeDialer != nil {
		dialFn = d.safeDialer.DialContext
	}

	var tlsCfg *tls.Config
	if d.cfg.TLSClientConfig != nil {
		tlsCfg = d.cfg.TLSClientConfig.Clone()
	}

	var boundHost, boundIP string
	if binding != nil {
		boundHost = canonicalHost(binding.host)
		boundIP = strings.TrimSpace(binding.ip)
	}

	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if boundHost != "" && boundIP != "" {
				if dialHost, _, err := net.SplitHostPort(addr); err == nil && canonicalHost(dialHost) == boundHost {
					addr = overrideDialAddr(addr, boundIP)
				}
			}
			return dialFn(ctx, network, addr)
		},
		ForceAttemptHTTP2:     !d.cfg.DisableHTTP2,
		MaxIdleConns:          d.cfg.MaxIdleConns,
		MaxIdleConnsPerHost:   d.cfg.MaxIdleConnsPerHost,
		MaxConnsPerHost:       d.cfg.MaxConnsPerHost,
		IdleConnTimeout:       d.cfg.IdleConnTimeout,
		TLSHandshakeTimeout:   d.cfg.TLSHandshakeTimeout,
		ResponseHeaderTimeout: d.cfg.ResponseHeaderTimeout,
		ExpectContinueTimeout: d.cfg.ExpectContinueTimeout,
		TLSClientConfig:       tlsCfg,
	}
	if proxyURL != nil {
		tr.Proxy = http.ProxyURL(proxyURL)
	}
	return tr
}

func overrideDialAddr(origAddr, targetIP string) string {
	addr, _ := OverrideDialAddr(origAddr, targetIP)
	return addr
}

func (d *HTTPDownloader) getProxyTransport(proxy *ProxyEndpoint) (*http.Transport, string, string, error) {
	parsedURL, err := url.Parse(strings.TrimSpace(proxy.URL))
	if err != nil || parsedURL.Scheme == "" || parsedURL.Host == "" {
		return nil, "", "", fmt.Errorf("anansi: invalid proxy URL %q", RedactURL(proxy.URL))
	}

	parsedStr := parsedURL.String()
	key := proxy.ID
	if key == "" {
		key = DeriveProxyID(parsedStr)
	}
	jarProxyKey := proxy.ID + "\x00" + DeriveProxyID(parsedStr)

	now := time.Now()
	nowNano := now.UnixNano()
	egressHost := parsedURL.Hostname()

	d.mu.RLock()
	entry, ok := d.proxyTransports[key]
	if ok && entry.proxyURL == parsedStr && (entry.expiresAt.IsZero() || now.Before(entry.expiresAt)) {
		entry.lastUsed.Store(nowNano)
		tr := entry.transport
		d.mu.RUnlock()
		d.maybeSweep(now)
		return tr, egressHost, jarProxyKey, nil
	}
	d.mu.RUnlock()

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, "", "", ErrDownloaderClosed
	}

	var toClose []*http.Transport
	if existing, exists := d.proxyTransports[key]; exists {
		if existing.proxyURL == parsedStr && (existing.expiresAt.IsZero() || now.Before(existing.expiresAt)) {
			existing.lastUsed.Store(nowNano)
			tr := existing.transport
			d.mu.Unlock()
			return tr, egressHost, jarProxyKey, nil
		}
		toClose = append(toClose, existing.transport)
		delete(d.proxyTransports, key)
	}

	if nowNano-d.lastSweep.Load() >= int64(d.cfg.ProxyCleanupInterval) {
		toClose = append(toClose, d.pruneLocked(now)...)
		d.lastSweep.Store(nowNano)
	}

	maxProxy := d.cfg.MaxProxyTransports
	if maxProxy <= 0 {
		maxProxy = defaultMaxProxyTransports
	}
	// Evict expired/idle entries first, then oldest-lastUsed entries so rotating
	// per-request session proxies cannot grow proxyTransports without bound (F-06).
	if len(d.proxyTransports) >= maxProxy {
		toClose = append(toClose, d.pruneLocked(now)...)
	}
	for len(d.proxyTransports) >= maxProxy {
		var oldestKey string
		var oldestNano int64
		first := true
		for k, entry := range d.proxyTransports {
			lu := entry.lastUsed.Load()
			if first || lu < oldestNano {
				first = false
				oldestKey = k
				oldestNano = lu
			}
		}
		if oldestKey == "" {
			break
		}
		toClose = append(toClose, d.proxyTransports[oldestKey].transport)
		delete(d.proxyTransports, oldestKey)
	}

	tr := d.newTransport(parsedURL, nil)
	newEntry := &cachedProxyTransport{
		proxyURL:  parsedURL.String(),
		transport: tr,
		expiresAt: proxy.ExpiresAt,
	}
	newEntry.lastUsed.Store(nowNano)
	d.proxyTransports[key] = newEntry
	d.mu.Unlock()

	for _, old := range toClose {
		old.CloseIdleConnections()
	}
	return tr, egressHost, jarProxyKey, nil
}

func (d *HTTPDownloader) getTargetIPTransport(origHost, targetIP string) (*http.Transport, error) {
	host := canonicalHost(origHost)
	ip := strings.TrimSpace(targetIP)
	key := host + "\x00" + ip

	now := time.Now()
	nowNano := now.UnixNano()

	d.mu.RLock()
	if entry, ok := d.targetTransports[key]; ok {
		entry.lastUsed.Store(nowNano)
		tr := entry.transport
		d.mu.RUnlock()
		d.maybeSweep(now)
		return tr, nil
	}
	d.mu.RUnlock()

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, ErrDownloaderClosed
	}
	if entry, ok := d.targetTransports[key]; ok {
		entry.lastUsed.Store(nowNano)
		tr := entry.transport
		d.mu.Unlock()
		return tr, nil
	}

	var toClose []*http.Transport
	if nowNano-d.lastSweep.Load() >= int64(d.cfg.ProxyCleanupInterval) {
		toClose = append(toClose, d.pruneLocked(now)...)
		d.lastSweep.Store(nowNano)
	}
	// Enforce bounded capacity via oldest-lastUsed eviction so arbitrary
	// TargetIP values cannot grow the transport cache without bound.
	for len(d.targetTransports) >= defaultMaxTargetIPTransports {
		var oldestKey string
		var oldestNano int64
		first := true
		for k, entry := range d.targetTransports {
			lu := entry.lastUsed.Load()
			if first || lu < oldestNano {
				first = false
				oldestKey = k
				oldestNano = lu
			}
		}
		if oldestKey == "" {
			break
		}
		toClose = append(toClose, d.targetTransports[oldestKey].transport)
		delete(d.targetTransports, oldestKey)
	}

	tr := d.newTransport(nil, &targetIPBinding{host: host, ip: ip})
	newEntry := &cachedTargetTransport{transport: tr}
	newEntry.lastUsed.Store(nowNano)
	d.targetTransports[key] = newEntry
	d.mu.Unlock()

	for _, old := range toClose {
		old.CloseIdleConnections()
	}
	return tr, nil
}

func (d *HTTPDownloader) maybeSweep(now time.Time) {
	nowNano := now.UnixNano()
	last := d.lastSweep.Load()
	if nowNano-last < int64(d.cfg.ProxyCleanupInterval) {
		return
	}
	if !d.lastSweep.CompareAndSwap(last, nowNano) {
		return
	}
	d.PruneIdleTransports()
}

// PruneIdleTransports evicts and closes idle connections for any cached
// per-proxy transports that have been idle longer than ProxyTransportTTL or
// whose ProxyEndpoint.ExpiresAt has elapsed.
func (d *HTTPDownloader) PruneIdleTransports() int {
	now := time.Now()
	d.mu.Lock()
	evicted := d.pruneLocked(now)
	d.lastSweep.Store(now.UnixNano())
	d.mu.Unlock()

	for _, tr := range evicted {
		tr.CloseIdleConnections()
	}
	return len(evicted)
}

func (d *HTTPDownloader) pruneLocked(now time.Time) []*http.Transport {
	cutoff := now.Add(-d.cfg.ProxyTransportTTL).UnixNano()
	var evicted []*http.Transport
	for k, entry := range d.proxyTransports {
		expired := !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt)
		idle := entry.lastUsed.Load() <= cutoff
		if expired || idle {
			evicted = append(evicted, entry.transport)
			delete(d.proxyTransports, k)
		}
	}
	for k, entry := range d.targetTransports {
		if entry.lastUsed.Load() <= cutoff {
			evicted = append(evicted, entry.transport)
			delete(d.targetTransports, k)
		}
	}
	return evicted
}

func (d *HTTPDownloader) proxyTransportCount() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.proxyTransports)
}

// closeIdleConnections closes idle TCP/TLS connections across direct and
// cached proxy transports without permanently marking the downloader closed.
func (d *HTTPDownloader) closeIdleConnections() {
	d.mu.RLock()
	transports := make([]*http.Transport, 0, len(d.proxyTransports)+len(d.targetTransports)+1)
	if d.directTransport != nil {
		transports = append(transports, d.directTransport)
	}
	for _, entry := range d.proxyTransports {
		if entry != nil && entry.transport != nil {
			transports = append(transports, entry.transport)
		}
	}
	for _, entry := range d.targetTransports {
		if entry != nil && entry.transport != nil {
			transports = append(transports, entry.transport)
		}
	}
	d.mu.RUnlock()

	for _, tr := range transports {
		tr.CloseIdleConnections()
	}
}

// Close closes idle connections on the direct transport and all cached proxy
// transports. Calling Close multiple times is safe.
func (d *HTTPDownloader) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	transports := make([]*http.Transport, 0, len(d.proxyTransports)+len(d.targetTransports)+1)
	transports = append(transports, d.directTransport)
	for k, entry := range d.proxyTransports {
		transports = append(transports, entry.transport)
		delete(d.proxyTransports, k)
	}
	for k, entry := range d.targetTransports {
		transports = append(transports, entry.transport)
		delete(d.targetTransports, k)
	}
	d.mu.Unlock()

	if d.cookieJars != nil {
		d.cookieJars.clear()
	}

	for _, tr := range transports {
		if tr != nil {
			tr.CloseIdleConnections()
		}
	}
	return nil
}
