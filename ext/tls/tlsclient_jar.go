package tls

import (
	"fmt"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"slices"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
)

type cookieJarKey struct {
	accountID  string
	sessionID  string
	proxyKey   string
	profileKey string
}

type pooledCookieJar struct {
	jar       fhttp.CookieJar
	proxyURL  string
	expiresAt time.Time
	lastUsed  int64 // guarded by tlsClientEngine.mu
}

func (e *tlsClientEngine) cookieJarLocked(
	jarKey cookieJarKey,
	proxyURL string,
	expiresAt, now time.Time,
) (fhttp.CookieJar, error) {
	if e.fhttpJar != nil {
		return e.fhttpJar, nil
	}
	if e.proxyJars == nil {
		return nil, nil
	}
	nowNano := now.UnixNano()
	if existing, ok := e.proxyJars[jarKey]; ok {
		if existing.proxyURL == proxyURL &&
			(existing.expiresAt.IsZero() || now.Before(existing.expiresAt)) {
			existing.lastUsed = nowNano
			return existing.jar, nil
		}
		e.deleteProxyJarLocked(jarKey)
	}
	if len(e.proxyJars) >= e.cfg.MaxPoolSize {
		e.evictExcessProxyJarsLocked()
	}
	stdJar, err := cookiejar.New(nil)
	if err != nil {
		return nil, fmt.Errorf("anansi/tls: create cookie jar: %w", err)
	}
	adapted := &cookieJarAdapter{jar: stdJar}
	e.putProxyJarLocked(jarKey, &pooledCookieJar{
		jar:       adapted,
		proxyURL:  proxyURL,
		expiresAt: expiresAt,
		lastUsed:  nowNano,
	})
	return adapted, nil
}

func (e *tlsClientEngine) putProxyJarLocked(jk cookieJarKey, pj *pooledCookieJar) {
	e.proxyJars[jk] = pj
	if jk.sessionID != "" && e.jarsBySession != nil {
		bucket := e.jarsBySession[jk.sessionID]
		if bucket == nil {
			bucket = make(map[cookieJarKey]struct{})
			e.jarsBySession[jk.sessionID] = bucket
		}
		bucket[jk] = struct{}{}
	}
}

func (e *tlsClientEngine) deleteProxyJarLocked(jk cookieJarKey) {
	delete(e.proxyJars, jk)
	if jk.sessionID != "" && e.jarsBySession != nil {
		if bucket := e.jarsBySession[jk.sessionID]; bucket != nil {
			delete(bucket, jk)
			if len(bucket) == 0 {
				delete(e.jarsBySession, jk.sessionID)
			}
		}
	}
}

func (e *tlsClientEngine) evictSessionJarsLocked(sessionID string) {
	if e.proxyJars == nil || e.jarsBySession == nil || sessionID == "" {
		return
	}
	bucket := e.jarsBySession[sessionID]
	if len(bucket) == 0 {
		return
	}
	for jk := range bucket {
		delete(e.proxyJars, jk)
	}
	delete(e.jarsBySession, sessionID)
}

func (e *tlsClientEngine) activeCookieJarsLocked() map[cookieJarKey]struct{} {
	activeJars := make(map[cookieJarKey]struct{}, len(e.pool))
	for k := range e.pool {
		activeJars[cookieJarKey{
			accountID:  k.accountID,
			sessionID:  k.sessionID,
			proxyKey:   k.proxyKey,
			profileKey: k.profileKey,
		}] = struct{}{}
	}
	return activeJars
}

func (e *tlsClientEngine) pruneProxyJarsLocked(now time.Time, cutoff int64) {
	if e.proxyJars == nil {
		return
	}
	activeJars := e.activeCookieJarsLocked()
	for jk, pj := range e.proxyJars {
		expired := !pj.expiresAt.IsZero() && !now.Before(pj.expiresAt)
		_, referenced := activeJars[jk]
		idle := pj.lastUsed <= cutoff
		if expired || (!referenced && idle) {
			e.deleteProxyJarLocked(jk)
		}
	}
}

func (e *tlsClientEngine) evictExcessProxyJarsLocked() {
	if e.proxyJars == nil || len(e.proxyJars) < e.cfg.MaxPoolSize {
		return
	}
	activeJars := e.activeCookieJarsLocked()
	for len(e.proxyJars) >= e.cfg.MaxPoolSize {
		var (
			victimKey cookieJarKey
			victimTS  int64
			found     bool
		)
		for jk, pj := range e.proxyJars {
			if _, referenced := activeJars[jk]; referenced {
				continue
			}
			if !found || pj.lastUsed < victimTS {
				victimKey = jk
				victimTS = pj.lastUsed
				found = true
			}
		}
		if !found {
			break
		}
		e.deleteProxyJarLocked(victimKey)
	}
}

// cookieJarAdapter adapts stdlib net/http.CookieJar to bogdanfinn/fhttp.CookieJar
// so one cookie jar can be shared seamlessly across pooled tls-client instances.
type cookieJarAdapter struct {
	jar http.CookieJar
}

func (a *cookieJarAdapter) SetCookies(u *url.URL, cookies []*fhttp.Cookie) {
	if a == nil || a.jar == nil || len(cookies) == 0 {
		return
	}
	stdCookies := make([]*http.Cookie, 0, len(cookies))
	for _, c := range cookies {
		if c == nil {
			continue
		}
		stdCookies = append(stdCookies, &http.Cookie{
			Name:       c.Name,
			Value:      c.Value,
			Quoted:     c.Quoted,
			Path:       c.Path,
			Domain:     c.Domain,
			Expires:    c.Expires,
			RawExpires: c.RawExpires,
			MaxAge:     c.MaxAge,
			Secure:     c.Secure,
			HttpOnly:   c.HttpOnly,
			SameSite:   http.SameSite(c.SameSite),
			Raw:        c.Raw,
			Unparsed:   slices.Clone(c.Unparsed),
		})
	}
	a.jar.SetCookies(u, stdCookies)
}

func (a *cookieJarAdapter) Cookies(u *url.URL) []*fhttp.Cookie {
	if a == nil || a.jar == nil {
		return nil
	}
	stdCookies := a.jar.Cookies(u)
	if len(stdCookies) == 0 {
		return nil
	}
	out := make([]*fhttp.Cookie, 0, len(stdCookies))
	for _, c := range stdCookies {
		if c == nil {
			continue
		}
		out = append(out, &fhttp.Cookie{
			Name:       c.Name,
			Value:      c.Value,
			Quoted:     c.Quoted,
			Path:       c.Path,
			Domain:     c.Domain,
			Expires:    c.Expires,
			RawExpires: c.RawExpires,
			MaxAge:     c.MaxAge,
			Secure:     c.Secure,
			HttpOnly:   c.HttpOnly,
			SameSite:   fhttp.SameSite(c.SameSite),
			Raw:        c.Raw,
			Unparsed:   slices.Clone(c.Unparsed),
		})
	}
	return out
}
