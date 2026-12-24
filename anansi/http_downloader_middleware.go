package anansi

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// UserAgentMiddleware rotates User-Agent headers round-robin across pool when
// a request does not already specify a User-Agent header.
func UserAgentMiddleware(pool []string) Middleware {
	agents := make([]string, 0, len(pool))
	for _, ua := range pool {
		if s := strings.TrimSpace(ua); s != "" {
			agents = append(agents, s)
		}
	}
	if len(agents) == 0 {
		return func(next DownloadFunc) DownloadFunc { return next }
	}

	var counter atomic.Uint64
	return func(next DownloadFunc) DownloadFunc {
		return func(ctx context.Context, attempt *Attempt) (*Response, error) {
			if attempt != nil && attempt.Request != nil {
				if attempt.Request.Headers == nil {
					attempt.Request.Headers = make(http.Header)
				}
				if attempt.Request.Headers.Get("User-Agent") == "" {
					idx := (counter.Add(1) - 1) % uint64(len(agents))
					attempt.Request.Headers.Set("User-Agent", agents[idx])
				}
			}
			return next(ctx, attempt)
		}
	}
}

const defaultResponseCacheMaxEntries = 1024

// ResponseCacheOption configures MemoryResponseCacheMiddleware.
type ResponseCacheOption func(*responseCacheConfig)

type responseCacheConfig struct {
	maxEntries         int
	cacheAuthenticated bool
}

// WithResponseCacheMaxEntries sets the maximum number of cached responses
// retained in memory before LRU eviction occurs. Defaults to 1024.
func WithResponseCacheMaxEntries(n int) ResponseCacheOption {
	return func(c *responseCacheConfig) {
		if n > 0 {
			c.maxEntries = n
		}
	}
}

// WithResponseCacheAuthenticated controls whether requests carrying
// Authorization, Cookie, or AccountPool identity (or responses with Set-Cookie)
// may be cached. Defaults to false. When enabled, cache keys are isolated per
// credential/account digest.
func WithResponseCacheAuthenticated(allow bool) ResponseCacheOption {
	return func(c *responseCacheConfig) {
		c.cacheAuthenticated = allow
	}
}

type responseCacheEntry struct {
	key       string
	resp      *Response
	expiresAt time.Time
	elem      *list.Element
}

// MemoryResponseCacheMiddleware caches buffered GET/HEAD 2xx/3xx responses in
// a bounded LRU cache (default 1024 entries) keyed by Request.Fingerprint()
// for ttl. Requests with Authorization/Cookie/account identity are bypassed by
// default unless opted in via WithResponseCacheAuthenticated(true). Cache hits
// set Response.FromCache = true and skip invoking downstream downloaders.
func MemoryResponseCacheMiddleware(ttl time.Duration, opts ...ResponseCacheOption) Middleware {
	if ttl <= 0 {
		return func(next DownloadFunc) DownloadFunc { return next }
	}

	cfg := responseCacheConfig{
		maxEntries: defaultResponseCacheMaxEntries,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var mu sync.Mutex
	entries := make(map[string]*responseCacheEntry)
	lru := list.New()

	return func(next DownloadFunc) DownloadFunc {
		return func(ctx context.Context, attempt *Attempt) (*Response, error) {
			if attempt == nil || attempt.Request == nil {
				return next(ctx, attempt)
			}
			req := attempt.Request
			if !IsCacheableRequest(req, cfg.cacheAuthenticated) {
				return next(ctx, attempt)
			}

			key, err := ResponseCacheKey(req, cfg.cacheAuthenticated)
			if err != nil {
				return next(ctx, attempt)
			}

			now := time.Now()
			mu.Lock()
			if ent, ok := entries[key]; ok {
				if now.Before(ent.expiresAt) {
					lru.MoveToFront(ent.elem)
					hit := cloneCachedResponse(ent.resp, req)
					mu.Unlock()
					return hit, nil
				}
				lru.Remove(ent.elem)
				delete(entries, key)
			}
			mu.Unlock()

			resp, err := next(ctx, attempt)
			if err != nil || !IsCacheableResponse(resp, cfg.cacheAuthenticated) {
				return resp, err
			}

			stored := cloneCachedResponse(resp, nil)
			stored.FromCache = false
			expiresAt := time.Now().Add(ttl)

			mu.Lock()
			if existing, ok := entries[key]; ok {
				existing.resp = stored
				existing.expiresAt = expiresAt
				lru.MoveToFront(existing.elem)
			} else {
				pruneNow := time.Now()
				for e := lru.Back(); e != nil && len(entries) >= cfg.maxEntries; {
					prev := e.Prev()
					old := e.Value.(*responseCacheEntry)
					if !pruneNow.Before(old.expiresAt) {
						lru.Remove(e)
						delete(entries, old.key)
					}
					e = prev
				}
				for len(entries) >= cfg.maxEntries {
					back := lru.Back()
					if back == nil {
						break
					}
					old := back.Value.(*responseCacheEntry)
					lru.Remove(back)
					delete(entries, old.key)
				}
				ent := &responseCacheEntry{
					key:       key,
					resp:      stored,
					expiresAt: expiresAt,
				}
				ent.elem = lru.PushFront(ent)
				entries[key] = ent
			}
			mu.Unlock()

			return resp, nil
		}
	}
}

// IsCacheableRequest reports whether req is eligible for response caching.
// Only buffered GET/HEAD requests are cacheable. When allowAuth is false,
// requests carrying AccountIDMetaKey, SessionIDMetaKey, or any header matching
// IsSensitiveAuthHeader (including AccountHeaderKeys(req)) are excluded.
func IsCacheableRequest(req *Request, allowAuth bool) bool {
	if req == nil || req.BodyMode == BodyStream {
		return false
	}
	if !isCacheableMethod(req.Method) {
		return false
	}
	if !allowAuth && hasAuthContext(req) {
		return false
	}
	return true
}

// IsCacheableResponse reports whether resp is eligible for response caching.
// Only buffered 2xx/3xx responses are cacheable. When allowAuth is false,
// responses carrying Set-Cookie headers are excluded.
func IsCacheableResponse(resp *Response, allowAuth bool) bool {
	if resp == nil || resp.BodyStream != nil {
		return false
	}
	if !isCacheableStatus(resp.StatusCode) {
		return false
	}
	if !allowAuth && resp.Headers != nil && len(resp.Headers.Values("Set-Cookie")) > 0 {
		return false
	}
	return true
}

func isCacheableMethod(method string) bool {
	switch strings.ToUpper(strings.TrimSpace(method)) {
	case "", http.MethodGet, http.MethodHead:
		return true
	default:
		return false
	}
}

func isCacheableStatus(code int) bool {
	return code >= 200 && code < 400
}

func hasAuthContext(req *Request) bool {
	if req == nil {
		return false
	}
	if RequestAccountID(req) != "" || RequestSessionID(req) != "" {
		return true
	}
	if len(req.Headers) == 0 {
		return false
	}
	extraKeys := AccountHeaderKeys(req)
	for k, vals := range req.Headers {
		if len(vals) == 0 {
			continue
		}
		if IsSensitiveAuthHeader(k, extraKeys...) {
			return true
		}
	}
	return false
}

// ResponseCacheKey computes the cache key for req. When allowAuth is true and
// req carries AccountIDMetaKey, SessionIDMetaKey, or any sensitive auth header
// (including AccountHeaderKeys(req)), a deterministic SHA-256 auth-context
// digest is appended so distinct accounts, sessions, or credentials never share
// cached entries.
func ResponseCacheKey(req *Request, allowAuth bool) (string, error) {
	if req == nil {
		return "", errors.New("anansi: nil request")
	}
	fp, err := req.Fingerprint()
	if err != nil {
		return "", err
	}
	if !allowAuth {
		return fp, nil
	}
	acctID := RequestAccountID(req)
	sessID := RequestSessionID(req)

	type headerEntry struct {
		lower string
		vals  []string
	}
	var sensitive []headerEntry
	if len(req.Headers) > 0 {
		extraKeys := AccountHeaderKeys(req)
		for k, vals := range req.Headers {
			if len(vals) == 0 {
				continue
			}
			if IsSensitiveAuthHeader(k, extraKeys...) {
				sensitive = append(sensitive, headerEntry{
					lower: strings.ToLower(strings.TrimSpace(k)),
					vals:  vals,
				})
			}
		}
	}
	if acctID == "" && sessID == "" && len(sensitive) == 0 {
		return fp, nil
	}
	slices.SortFunc(sensitive, func(a, b headerEntry) int {
		return strings.Compare(a.lower, b.lower)
	})
	h := sha256.New()
	h.Write([]byte(acctID))
	h.Write([]byte{0})
	h.Write([]byte(sessID))
	h.Write([]byte{0})
	for _, ent := range sensitive {
		h.Write([]byte{1})
		h.Write([]byte(ent.lower))
		h.Write([]byte{0})
		for _, v := range ent.vals {
			h.Write([]byte(v))
			h.Write([]byte{0})
		}
	}
	return fp + ":auth:" + hex.EncodeToString(h.Sum(nil)), nil
}

func cloneCachedResponse(src *Response, req *Request) *Response {
	if src == nil {
		return nil
	}
	var bodyCopy []byte
	if src.Body != nil {
		bodyCopy = make([]byte, len(src.Body))
		copy(bodyCopy, src.Body)
	}
	return &Response{
		Request:    req,
		StatusCode: src.StatusCode,
		URL:        src.URL,
		Headers:    src.Headers.Clone(),
		Body:       bodyCopy,
		Elapsed:    0,
		EgressIP:   src.EgressIP,
		TargetIP:   src.TargetIP,
		FromCache:  true,
	}
}
