package redis

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// RefreshFromAPI acquires the distributed leader lock (if configured), fetches
// proxies from APIURL using a bounded io.LimitReader, parses them, and adds
// them to Redis. Returns (true, nil) if this worker performed the refresh, or
// (false, nil) if another leader currently holds the lock.
func (p *ProxyPool) RefreshFromAPI(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if p.closed.Load() {
		return false, anansi.ErrProxyPoolClosed
	}
	if p.apiURL == "" {
		return false, nil
	}

	var lease anansi.LockLease
	if p.lock != nil {
		var acquired bool
		var err error
		lease, acquired, err = p.lock.Acquire(ctx, p.apiLockKey, p.lockOwner, defaultProxyLeaderLockTTL)
		if err != nil {
			return false, fmt.Errorf("anansi/redis: proxy api lock: %w", err)
		}
		if !acquired {
			return false, nil
		}
		defer func() {
			relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer cancel()
			_ = p.lock.Release(relCtx, lease)
		}()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.apiURL, nil)
	if err != nil {
		return true, fmt.Errorf("anansi/redis: build proxy api request: %w", anansi.SanitizeURLError(err, p.apiURL))
	}
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return true, fmt.Errorf("anansi/redis: fetch proxy api: %w", anansi.SanitizeURLError(err, p.apiURL))
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 32<<10))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return true, fmt.Errorf("anansi/redis: proxy api returned HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, p.maxAPIBodyBytes+1))
	if err != nil {
		return true, fmt.Errorf("anansi/redis: read proxy api body: %w", err)
	}
	if int64(len(body)) > p.maxAPIBodyBytes {
		return true, fmt.Errorf("anansi/redis: proxy api body exceeds %d bytes", p.maxAPIBodyBytes)
	}

	var endpoints []anansi.ProxyEndpoint
	if p.apiParser != nil {
		endpoints, err = p.apiParser(body)
		if err != nil {
			return true, fmt.Errorf("anansi/redis: parse proxy api body: %w", err)
		}
	} else {
		endpoints = ParseLineProxies(body, p.clock(), p.defaultProxyTTL)
	}

	if p.defaultProxyTTL > 0 {
		exp := p.clock().Add(p.defaultProxyTTL)
		for i := range endpoints {
			if endpoints[i].ExpiresAt.IsZero() {
				endpoints[i].ExpiresAt = exp
			}
		}
	}

	if len(endpoints) > 0 {
		if err := p.Add(ctx, endpoints...); err != nil {
			return true, err
		}
	} else {
		if err := p.RefreshSnapshot(ctx); err != nil {
			return true, err
		}
	}
	return true, nil
}

// ParseLineProxies parses newline/CRLF-delimited proxy lists (feapder format,
// e.g. "1.2.3.4:8080\r\nhttp://user:pass@5.6.7.8:3128\r\n") into ProxyEndpoints.
func ParseLineProxies(body []byte, now time.Time, ttl time.Duration) []anansi.ProxyEndpoint {
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = now.Add(ttl)
	}
	lines := bytes.Split(body, []byte{'\n'})
	out := make([]anansi.ProxyEndpoint, 0, len(lines))
	for _, line := range lines {
		s := strings.TrimSpace(string(bytes.TrimRight(line, "\r")))
		if s == "" || strings.HasPrefix(s, "#") {
			continue
		}
		rawURL := s
		if !strings.Contains(rawURL, "://") {
			rawURL = "http://" + rawURL
		}
		out = append(out, anansi.ProxyEndpoint{
			ID:        anansi.DeriveProxyID(rawURL),
			URL:       rawURL,
			ExpiresAt: expiresAt,
		})
	}
	return out
}

func (p *ProxyPool) snapshotRefreshLoop(ctx context.Context) {
	defer p.wg.Done()
	ticker := time.NewTicker(p.refreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			rCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := p.RefreshSnapshot(rCtx)
			cancel()
			if err != nil && ctx.Err() == nil && p.onError != nil {
				p.onError(err)
			}
		}
	}
}

func (p *ProxyPool) apiRefreshLoop(ctx context.Context) {
	defer p.wg.Done()
	ticker := time.NewTicker(p.apiRefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			rCtx, cancel := context.WithTimeout(ctx, defaultProxyAPITimeout+5*time.Second)
			_, err := p.RefreshFromAPI(rCtx)
			cancel()
			if err != nil && ctx.Err() == nil && p.onError != nil {
				p.onError(err)
			}
		}
	}
}
