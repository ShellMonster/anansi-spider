package redis

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

const defaultResponseCacheTTL = 5 * time.Minute

// ResponseCacheConfig configures the Redis HTTP Response Cache middleware.
type ResponseCacheConfig struct {
	Client              goredis.UniversalClient
	Spider              string
	KeyPrefix           string // optional override; defaults to {anansi:<spider>:cache}
	TTL                 time.Duration
	CompressThreshold   int  // bytes; defaults to 4096 when 0; negative disables compression
	CacheAuthenticated  bool // default false: bypass authenticated requests and Set-Cookie responses
	ShouldCacheRequest  func(*anansi.Request) bool
	ShouldCacheResponse func(*anansi.Response) bool
	OnError             func(error)
}

// ResponseCacheOption configures optional behavior on ResponseCache.
type ResponseCacheOption func(*ResponseCacheConfig)

// WithCacheAuthenticated controls whether requests with auth/account/session
// context and responses carrying Set-Cookie headers may be cached. Defaults to
// false (matching anansi.MemoryResponseCacheMiddleware). When true, keys are
// isolated per account/session/auth digest via anansi.ResponseCacheKey.
func WithCacheAuthenticated(allow bool) ResponseCacheOption {
	return func(cfg *ResponseCacheConfig) {
		cfg.CacheAuthenticated = allow
	}
}

type cachedResponsePayload struct {
	StatusCode int         `json:"status_code"`
	URL        string      `json:"url"`
	Headers    http.Header `json:"headers,omitempty"`
	Body       []byte      `json:"body,omitempty"`
}

// ResponseCache caches downloaded anansi.Response payloads in Redis keyed by
// anansi.ResponseCacheKey with a configurable TTL.
type ResponseCache struct {
	client              goredis.UniversalClient
	prefix              string
	ttl                 time.Duration
	compressThreshold   int
	cacheAuthenticated  bool
	shouldCacheRequest  func(*anansi.Request) bool
	shouldCacheResponse func(*anansi.Response) bool
	onError             func(error)
}

// NewResponseCache constructs a Redis ResponseCache.
func NewResponseCache(cfg ResponseCacheConfig, opts ...ResponseCacheOption) (*ResponseCache, error) {
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.Client == nil {
		return nil, ErrNilClient
	}
	prefix := cfg.KeyPrefix
	if prefix == "" {
		prefix = featureTag(cfg.Spider, "cache")
	}
	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = defaultResponseCacheTTL
	}
	threshold := cfg.CompressThreshold
	if threshold == 0 {
		threshold = defaultCompressThreshold
	}
	allowAuth := cfg.CacheAuthenticated
	customReqPred := cfg.ShouldCacheRequest
	reqPred := func(req *anansi.Request) bool {
		if !isRequestCacheSafe(req, allowAuth) {
			return false
		}
		if customReqPred != nil {
			return customReqPred(req)
		}
		return anansi.IsCacheableRequest(req, allowAuth)
	}
	customRespPred := cfg.ShouldCacheResponse
	respPred := func(resp *anansi.Response) bool {
		if !isResponseCacheSafe(resp, allowAuth) {
			return false
		}
		if customRespPred != nil {
			return customRespPred(resp)
		}
		return anansi.IsCacheableResponse(resp, allowAuth)
	}
	return &ResponseCache{
		client:              cfg.Client,
		prefix:              prefix,
		ttl:                 ttl,
		compressThreshold:   threshold,
		cacheAuthenticated:  allowAuth,
		shouldCacheRequest:  reqPred,
		shouldCacheResponse: respPred,
		onError:             cfg.OnError,
	}, nil
}

// ResponseCacheMiddleware constructs a Redis-backed anansi.Middleware directly.
func ResponseCacheMiddleware(cfg ResponseCacheConfig, opts ...ResponseCacheOption) (anansi.Middleware, error) {
	cache, err := NewResponseCache(cfg, opts...)
	if err != nil {
		return nil, err
	}
	return cache.Middleware(), nil
}

func requestHasAuthContext(req *anansi.Request) bool {
	if req == nil {
		return false
	}
	if anansi.RequestAccountID(req) != "" || anansi.RequestSessionID(req) != "" {
		return true
	}
	if len(req.Headers) == 0 {
		return false
	}
	extraKeys := anansi.AccountHeaderKeys(req)
	for k, vals := range req.Headers {
		if len(vals) == 0 {
			continue
		}
		if anansi.IsSensitiveAuthHeader(k, extraKeys...) {
			return true
		}
	}
	return false
}

func responseHasSetCookie(resp *anansi.Response) bool {
	if resp == nil || len(resp.Headers) == 0 {
		return false
	}
	for k, vals := range resp.Headers {
		if len(vals) == 0 {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(k), "set-cookie") {
			return true
		}
	}
	return false
}

func isRequestCacheSafe(req *anansi.Request, allowAuth bool) bool {
	if req == nil || req.BodyMode == anansi.BodyStream {
		return false
	}
	if !allowAuth && requestHasAuthContext(req) {
		return false
	}
	return true
}

func isResponseCacheSafe(resp *anansi.Response, allowAuth bool) bool {
	if resp == nil || resp.BodyStream != nil {
		return false
	}
	if !allowAuth && responseHasSetCookie(resp) {
		return false
	}
	return true
}

func (c *ResponseCache) cacheKey(req *anansi.Request) (string, error) {
	key, err := anansi.ResponseCacheKey(req, true)
	if err != nil {
		return "", err
	}
	return c.prefix + ":" + key, nil
}

// Get fetches a cached response for req by its canonical anansi.ResponseCacheKey.
// Returns (nil, false, nil) on cache miss.
func (c *ResponseCache) Get(ctx context.Context, req *anansi.Request) (*anansi.Response, bool, error) {
	if req == nil || req.BodyMode == anansi.BodyStream {
		return nil, false, nil
	}
	fullKey, err := c.cacheKey(req)
	if err != nil {
		return nil, false, err
	}
	raw, err := c.client.Get(ctx, fullKey).Bytes()
	if err == goredis.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("anansi/redis: cache get %q: %w", fullKey, err)
	}
	wireBytes, err := decodePayload(raw)
	if err != nil {
		return nil, false, err
	}
	stored, err := anansi.UnmarshalWire[cachedResponsePayload](wireBytes)
	if err != nil {
		return nil, false, err
	}
	var headers http.Header
	if stored.Headers != nil {
		headers = stored.Headers.Clone()
	}
	return &anansi.Response{
		Request:    req,
		StatusCode: stored.StatusCode,
		URL:        stored.URL,
		Headers:    headers,
		Body:       stored.Body,
		FromCache:  true,
	}, true, nil
}

// Set stores resp in Redis under req's canonical anansi.ResponseCacheKey with
// the configured TTL. Streaming payloads and, unless CacheAuthenticated is
// enabled, authenticated requests or Set-Cookie responses are never stored.
func (c *ResponseCache) Set(ctx context.Context, req *anansi.Request, resp *anansi.Response) error {
	if !isRequestCacheSafe(req, c.cacheAuthenticated) || !isResponseCacheSafe(resp, c.cacheAuthenticated) {
		return nil
	}
	fullKey, err := c.cacheKey(req)
	if err != nil {
		return err
	}
	payload := cachedResponsePayload{
		StatusCode: resp.StatusCode,
		URL:        resp.URL,
		Headers:    resp.Headers,
		Body:       resp.Body,
	}
	wireBytes, err := anansi.MarshalWire(payload)
	if err != nil {
		return fmt.Errorf("anansi/redis: cache marshal %q: %w", fullKey, err)
	}
	stored, err := encodePayload(wireBytes, c.compressThreshold)
	if err != nil {
		return err
	}
	if err := c.client.Set(ctx, fullKey, stored, c.ttl).Err(); err != nil {
		return fmt.Errorf("anansi/redis: cache set %q: %w", fullKey, err)
	}
	return nil
}

// Delete removes any cached response for req.
func (c *ResponseCache) Delete(ctx context.Context, req *anansi.Request) error {
	if req == nil {
		return nil
	}
	fullKey, err := c.cacheKey(req)
	if err != nil {
		return err
	}
	if err := c.client.Del(ctx, fullKey).Err(); err != nil {
		return fmt.Errorf("anansi/redis: cache delete %q: %w", fullKey, err)
	}
	return nil
}

// Middleware returns an anansi.Middleware that serves cache hits with
// Response.FromCache == true and populates Redis on cacheable misses.
func (c *ResponseCache) Middleware() anansi.Middleware {
	return func(next anansi.DownloadFunc) anansi.DownloadFunc {
		return func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			if attempt == nil || attempt.Request == nil || !c.shouldCacheRequest(attempt.Request) {
				return next(ctx, attempt)
			}

			cached, hit, err := c.Get(ctx, attempt.Request)
			if err != nil {
				if c.onError != nil {
					c.onError(err)
				}
			} else if hit {
				return cached, nil
			}

			resp, err := next(ctx, attempt)
			if err != nil || !c.shouldCacheResponse(resp) {
				return resp, err
			}

			if setErr := c.Set(ctx, attempt.Request, resp); setErr != nil && c.onError != nil {
				c.onError(setErr)
			}
			return resp, nil
		}
	}
}
