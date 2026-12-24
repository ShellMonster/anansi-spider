package redis_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
)

func TestSSOT_ResponseCacheAuthIsolationAndSetCookie(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	t.Run("DefaultBypassesAuthAndSetCookie", func(t *testing.T) {
		mw, err := aredis.ResponseCacheMiddleware(aredis.ResponseCacheConfig{
			Client: client,
			Spider: "ssot-cache-default",
			TTL:    time.Minute,
		})
		if err != nil {
			t.Fatalf("ResponseCacheMiddleware: %v", err)
		}

		var calls atomic.Int32
		next := mw(func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			n := calls.Add(1)
			acct := anansi.RequestAccountID(a.Request)
			headers := make(http.Header)
			if a.Request.URL == "https://cache.example/set-cookie" {
				headers.Add("Set-Cookie", "sid=secret")
			}
			return &anansi.Response{
				Request:    a.Request,
				StatusCode: http.StatusOK,
				URL:        a.Request.URL,
				Headers:    headers,
				Body:       []byte("body:" + acct + ":" + string(rune('0'+n))),
			}, nil
		})

		// Account A request MUST NOT be cached globally or served to Account B.
		reqA := anansi.NewRequest("https://cache.example/profile")
		_ = reqA.SetMeta(anansi.AccountIDMetaKey, "acct-A")
		respA, err := next(ctx, &anansi.Attempt{Request: reqA})
		if err != nil || respA.FromCache {
			t.Fatalf("Account A first call = (%v, %v), want cache miss", respA, err)
		}

		reqB := anansi.NewRequest("https://cache.example/profile")
		_ = reqB.SetMeta(anansi.AccountIDMetaKey, "acct-B")
		respB, err := next(ctx, &anansi.Attempt{Request: reqB})
		if err != nil || respB.FromCache {
			t.Fatalf("Account B call = (%v, %v), want cache miss (no cross-account leak)", respB, err)
		}
		if string(respB.Body) == string(respA.Body) {
			t.Fatalf("cross-account cache leak: Account B received Account A body %q", respB.Body)
		}

		// SessionIDMetaKey, Authorization, and Cookie headers must also bypass cache.
		reqSess := anansi.NewRequest("https://cache.example/sess")
		_ = reqSess.SetMeta(anansi.SessionIDMetaKey, "sess-1")
		_, _ = next(ctx, &anansi.Attempt{Request: reqSess})
		respSess2, err := next(ctx, &anansi.Attempt{Request: reqSess})
		if err != nil || respSess2.FromCache {
			t.Fatalf("session request should bypass cache by default, got FromCache=%v err=%v", respSess2.FromCache, err)
		}

		reqAuth := anansi.NewRequest("https://cache.example/auth", anansi.WithHeader("Authorization", "Bearer tok1"))
		_, _ = next(ctx, &anansi.Attempt{Request: reqAuth})
		respAuth2, err := next(ctx, &anansi.Attempt{Request: reqAuth})
		if err != nil || respAuth2.FromCache {
			t.Fatalf("Authorization request should bypass cache by default, got FromCache=%v err=%v", respAuth2.FromCache, err)
		}

		reqCookie := anansi.NewRequest("https://cache.example/cookie", anansi.WithHeader("Cookie", "a=1"))
		_, _ = next(ctx, &anansi.Attempt{Request: reqCookie})
		respCookie2, err := next(ctx, &anansi.Attempt{Request: reqCookie})
		if err != nil || respCookie2.FromCache {
			t.Fatalf("Cookie request should bypass cache by default, got FromCache=%v err=%v", respCookie2.FromCache, err)
		}

		// Set-Cookie response must not be cached by default.
		reqSC := anansi.NewRequest("https://cache.example/set-cookie")
		_, _ = next(ctx, &anansi.Attempt{Request: reqSC})
		respSC2, err := next(ctx, &anansi.Attempt{Request: reqSC})
		if err != nil || respSC2.FromCache {
			t.Fatalf("Set-Cookie response should not be cached by default, got FromCache=%v err=%v", respSC2.FromCache, err)
		}

		// Public unauthenticated GET still caches normally.
		reqPub := anansi.NewRequest("https://cache.example/public")
		respPub1, err := next(ctx, &anansi.Attempt{Request: reqPub})
		if err != nil || respPub1.FromCache {
			t.Fatalf("public first call = (%v, %v), want miss", respPub1, err)
		}
		respPub2, err := next(ctx, &anansi.Attempt{Request: reqPub})
		if err != nil || !respPub2.FromCache {
			t.Fatalf("public second call = (%v, %v), want cache hit", respPub2, err)
		}
	})

	t.Run("WithCacheAuthenticatedIsolatesByAccountAndAuth", func(t *testing.T) {
		mw, err := aredis.ResponseCacheMiddleware(
			aredis.ResponseCacheConfig{
				Client: client,
				Spider: "ssot-cache-auth",
				TTL:    time.Minute,
			},
			aredis.WithCacheAuthenticated(true),
		)
		if err != nil {
			t.Fatalf("ResponseCacheMiddleware: %v", err)
		}

		var calls atomic.Int32
		next := mw(func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			calls.Add(1)
			acct := anansi.RequestAccountID(a.Request)
			return &anansi.Response{
				Request:    a.Request,
				StatusCode: http.StatusOK,
				URL:        a.Request.URL,
				Body:       []byte("secret:" + acct),
			}, nil
		})

		reqA := anansi.NewRequest("https://cache.example/me", anansi.WithHeader("Authorization", "Bearer A"))
		_ = reqA.SetMeta(anansi.AccountIDMetaKey, "acct-A")
		respA1, err := next(ctx, &anansi.Attempt{Request: reqA})
		if err != nil || respA1.FromCache || string(respA1.Body) != "secret:acct-A" {
			t.Fatalf("Account A first = (%q, hit=%v, err=%v)", respA1.Body, respA1.FromCache, err)
		}

		reqB := anansi.NewRequest("https://cache.example/me", anansi.WithHeader("Authorization", "Bearer B"))
		_ = reqB.SetMeta(anansi.AccountIDMetaKey, "acct-B")
		respB1, err := next(ctx, &anansi.Attempt{Request: reqB})
		if err != nil || respB1.FromCache || string(respB1.Body) != "secret:acct-B" {
			t.Fatalf("Account B first = (%q, hit=%v, err=%v), want isolated miss", respB1.Body, respB1.FromCache, err)
		}

		respA2, err := next(ctx, &anansi.Attempt{Request: reqA})
		if err != nil || !respA2.FromCache || string(respA2.Body) != "secret:acct-A" {
			t.Fatalf("Account A second = (%q, hit=%v, err=%v), want isolated hit", respA2.Body, respA2.FromCache, err)
		}
		respB2, err := next(ctx, &anansi.Attempt{Request: reqB})
		if err != nil || !respB2.FromCache || string(respB2.Body) != "secret:acct-B" {
			t.Fatalf("Account B second = (%q, hit=%v, err=%v), want isolated hit", respB2.Body, respB2.FromCache, err)
		}
		if calls.Load() != 2 {
			t.Fatalf("upstream calls = %d, want 2", calls.Load())
		}
	})

	t.Run("CustomPredicatesCannotBypassSafetyGuards", func(t *testing.T) {
		var customReqCalls, customRespCalls atomic.Int32
		mw, err := aredis.ResponseCacheMiddleware(aredis.ResponseCacheConfig{
			Client: client,
			Spider: "ssot-cache-custom-guard",
			TTL:    time.Minute,
			ShouldCacheRequest: func(*anansi.Request) bool {
				customReqCalls.Add(1)
				return true
			},
			ShouldCacheResponse: func(*anansi.Response) bool {
				customRespCalls.Add(1)
				return true
			},
		})
		if err != nil {
			t.Fatalf("ResponseCacheMiddleware: %v", err)
		}

		var upstreamCalls atomic.Int32
		next := mw(func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			n := upstreamCalls.Add(1)
			resp := &anansi.Response{
				Request:    a.Request,
				StatusCode: http.StatusOK,
				URL:        a.Request.URL,
				Headers:    make(http.Header),
				Body:       []byte("resp-" + string(rune('0'+n))),
			}
			switch a.Request.URL {
			case "https://cache.example/custom-set-cookie":
				resp.Headers.Add("Set-Cookie", "sid=top-secret")
			case "https://cache.example/custom-set-cookie-raw":
				resp.Headers["set-cookie"] = []string{"sid=raw-secret"}
			case "https://cache.example/custom-stream-resp":
				resp.Body = nil
				resp.BodyStream = io.NopCloser(strings.NewReader("stream-body"))
			}
			return resp, nil
		})

		// 1. AccountIDMetaKey: must never cache or leak from Account A to Account B.
		reqA := anansi.NewRequest("https://cache.example/custom-acct")
		_ = reqA.SetMeta(anansi.AccountIDMetaKey, "acct-A")
		respA, err := next(ctx, &anansi.Attempt{Request: reqA})
		if err != nil || respA.FromCache {
			t.Fatalf("Account A = (%v, %v), want cache miss", respA, err)
		}
		reqB := anansi.NewRequest("https://cache.example/custom-acct")
		_ = reqB.SetMeta(anansi.AccountIDMetaKey, "acct-B")
		respB, err := next(ctx, &anansi.Attempt{Request: reqB})
		if err != nil || respB.FromCache || string(respB.Body) == string(respA.Body) {
			t.Fatalf("Account B leaked or hit cache: A=%q B=%q hit=%v err=%v", respA.Body, respB.Body, respB.FromCache, err)
		}

		// 2. SessionIDMetaKey, Authorization, Cookie, and custom Account.Headers must never cache.
		authCases := []struct {
			name string
			req  func() *anansi.Request
		}{
			{
				name: "SessionIDMetaKey",
				req: func() *anansi.Request {
					r := anansi.NewRequest("https://cache.example/custom-sess")
					_ = r.SetMeta(anansi.SessionIDMetaKey, "sess-1")
					return r
				},
			},
			{
				name: "Authorization",
				req: func() *anansi.Request {
					return anansi.NewRequest("https://cache.example/custom-auth", anansi.WithHeader("Authorization", "Bearer tok"))
				},
			},
			{
				name: "Cookie",
				req: func() *anansi.Request {
					return anansi.NewRequest("https://cache.example/custom-cookie", anansi.WithHeader("Cookie", "sid=1"))
				},
			},
			{
				name: "CustomAccountHeaders",
				req: func() *anansi.Request {
					r := anansi.NewRequest("https://cache.example/custom-acct-hdr", anansi.WithHeader("X-Tenant-Token", "secret-tenant"))
					_ = r.SetMeta(anansi.NewMetaKey[[]string]("_anansi_account_header_keys"), []string{"X-Tenant-Token"})
					return r
				},
			},
		}
		for _, tc := range authCases {
			r1, err := next(ctx, &anansi.Attempt{Request: tc.req()})
			if err != nil || r1.FromCache {
				t.Fatalf("%s first call = (hit=%v, err=%v), want miss", tc.name, r1.FromCache, err)
			}
			r2, err := next(ctx, &anansi.Attempt{Request: tc.req()})
			if err != nil || r2.FromCache {
				t.Fatalf("%s second call = (hit=%v, err=%v), want bypass (never cached)", tc.name, r2.FromCache, err)
			}
		}

		// 3. Streaming requests (BodyStream) must never cache.
		reqStream := anansi.NewRequest("https://cache.example/custom-stream-req")
		reqStream.BodyMode = anansi.BodyStream
		rS1, err := next(ctx, &anansi.Attempt{Request: reqStream})
		if err != nil || rS1.FromCache {
			t.Fatalf("BodyStream req first = (hit=%v, err=%v), want miss", rS1.FromCache, err)
		}
		rS2, err := next(ctx, &anansi.Attempt{Request: reqStream})
		if err != nil || rS2.FromCache {
			t.Fatalf("BodyStream req second = (hit=%v, err=%v), want bypass", rS2.FromCache, err)
		}

		if got := customReqCalls.Load(); got != 0 {
			t.Fatalf("custom ShouldCacheRequest invoked %d times for guarded requests, want 0", got)
		}

		// 4. Set-Cookie (canonical and non-canonical) and streaming responses must never cache.
		for _, u := range []string{
			"https://cache.example/custom-set-cookie",
			"https://cache.example/custom-set-cookie-raw",
			"https://cache.example/custom-stream-resp",
		} {
			req := anansi.NewRequest(u)
			r1, err := next(ctx, &anansi.Attempt{Request: req})
			if err != nil || r1.FromCache {
				t.Fatalf("%s first = (hit=%v, err=%v), want miss", u, r1.FromCache, err)
			}
			if r1.BodyStream != nil {
				_ = r1.BodyStream.Close()
			}
			r2, err := next(ctx, &anansi.Attempt{Request: req})
			if err != nil || r2.FromCache {
				t.Fatalf("%s second = (hit=%v, err=%v), want bypass (never cached)", u, r2.FromCache, err)
			}
			if r2.BodyStream != nil {
				_ = r2.BodyStream.Close()
			}
		}
		if got := customRespCalls.Load(); got != 0 {
			t.Fatalf("custom ShouldCacheResponse invoked %d times for guarded responses, want 0", got)
		}

		// 5. Safe unauthenticated custom-allowed request (e.g., POST) still honors custom predicate.
		reqPost := anansi.NewRequest("https://cache.example/custom-post", anansi.WithMethod(http.MethodPost))
		rP1, err := next(ctx, &anansi.Attempt{Request: reqPost})
		if err != nil || rP1.FromCache {
			t.Fatalf("custom POST first = (hit=%v, err=%v), want miss", rP1.FromCache, err)
		}
		rP2, err := next(ctx, &anansi.Attempt{Request: reqPost})
		if err != nil || !rP2.FromCache {
			t.Fatalf("custom POST second = (hit=%v, err=%v), want hit", rP2.FromCache, err)
		}
	})

	t.Run("DirectSetGetIsolatesAuthAndGuardsUnsafePayloads", func(t *testing.T) {
		defaultCache, err := aredis.NewResponseCache(aredis.ResponseCacheConfig{
			Client: client,
			Spider: "ssot-cache-direct-default",
			TTL:    time.Minute,
		})
		if err != nil {
			t.Fatalf("NewResponseCache(default): %v", err)
		}

		reqPub := anansi.NewRequest("https://cache.example/direct")
		reqA := anansi.NewRequest("https://cache.example/direct")
		_ = reqA.SetMeta(anansi.AccountIDMetaKey, "acct-A")
		reqB := anansi.NewRequest("https://cache.example/direct")
		_ = reqB.SetMeta(anansi.AccountIDMetaKey, "acct-B")

		respA := &anansi.Response{Request: reqA, StatusCode: http.StatusOK, URL: reqA.URL, Body: []byte("body-A")}
		respB := &anansi.Response{Request: reqB, StatusCode: http.StatusOK, URL: reqB.URL, Body: []byte("body-B")}

		// Under default CacheAuthenticated=false, direct Set refuses authenticated requests and Set-Cookie/stream payloads.
		if err := defaultCache.Set(ctx, reqA, respA); err != nil {
			t.Fatalf("Set(reqA, default): %v", err)
		}
		if _, hit, err := defaultCache.Get(ctx, reqA); err != nil || hit {
			t.Fatalf("Get(reqA, default) = (hit=%v, err=%v), want miss", hit, err)
		}
		if _, hit, err := defaultCache.Get(ctx, reqB); err != nil || hit {
			t.Fatalf("Get(reqB, default) = (hit=%v, err=%v), want miss", hit, err)
		}

		respSC := &anansi.Response{
			Request:    reqPub,
			StatusCode: http.StatusOK,
			URL:        reqPub.URL,
			Headers:    http.Header{"set-cookie": []string{"sid=1"}},
			Body:       []byte("cookie-body"),
		}
		if err := defaultCache.Set(ctx, reqPub, respSC); err != nil {
			t.Fatalf("Set(Set-Cookie): %v", err)
		}
		if _, hit, err := defaultCache.Get(ctx, reqPub); err != nil || hit {
			t.Fatalf("Get(Set-Cookie) = (hit=%v, err=%v), want miss", hit, err)
		}

		reqStream := anansi.NewRequest("https://cache.example/direct-stream")
		reqStream.BodyMode = anansi.BodyStream
		if err := defaultCache.Set(ctx, reqStream, &anansi.Response{StatusCode: http.StatusOK, URL: reqStream.URL, Body: []byte("x")}); err != nil {
			t.Fatalf("Set(BodyStream req): %v", err)
		}
		if _, hit, err := defaultCache.Get(ctx, reqStream); err != nil || hit {
			t.Fatalf("Get(BodyStream req) = (hit=%v, err=%v), want miss", hit, err)
		}

		streamResp := &anansi.Response{
			Request:    reqPub,
			StatusCode: http.StatusOK,
			URL:        reqPub.URL,
			BodyStream: io.NopCloser(strings.NewReader("stream")),
		}
		defer streamResp.BodyStream.Close()
		if err := defaultCache.Set(ctx, reqPub, streamResp); err != nil {
			t.Fatalf("Set(BodyStream resp): %v", err)
		}
		if _, hit, err := defaultCache.Get(ctx, reqPub); err != nil || hit {
			t.Fatalf("Get(BodyStream resp) = (hit=%v, err=%v), want miss", hit, err)
		}

		// Public entry must not be returned when querying with an authenticated request (always-isolated cacheKey).
		if err := defaultCache.Set(ctx, reqPub, &anansi.Response{Request: reqPub, StatusCode: http.StatusOK, URL: reqPub.URL, Body: []byte("public")}); err != nil {
			t.Fatalf("Set(reqPub): %v", err)
		}
		if _, hit, err := defaultCache.Get(ctx, reqA); err != nil || hit {
			t.Fatalf("Get(reqA) after Set(reqPub) = (hit=%v, err=%v), want isolated miss", hit, err)
		}

		// Under WithCacheAuthenticated(true), direct Set/Get/Delete isolate Account A and Account B strictly.
		authCache, err := aredis.NewResponseCache(
			aredis.ResponseCacheConfig{
				Client: client,
				Spider: "ssot-cache-direct-auth",
				TTL:    time.Minute,
			},
			aredis.WithCacheAuthenticated(true),
		)
		if err != nil {
			t.Fatalf("NewResponseCache(auth): %v", err)
		}

		if err := authCache.Set(ctx, reqA, respA); err != nil {
			t.Fatalf("auth Set(reqA): %v", err)
		}
		if _, hit, err := authCache.Get(ctx, reqB); err != nil || hit {
			t.Fatalf("auth Get(reqB) before Set(reqB) = (hit=%v, err=%v), want isolated miss", hit, err)
		}
		if err := authCache.Set(ctx, reqB, respB); err != nil {
			t.Fatalf("auth Set(reqB): %v", err)
		}

		gotA, hitA, err := authCache.Get(ctx, reqA)
		if err != nil || !hitA || string(gotA.Body) != "body-A" {
			t.Fatalf("auth Get(reqA) = (%v, hit=%v, err=%v), want body-A", gotA, hitA, err)
		}
		gotB, hitB, err := authCache.Get(ctx, reqB)
		if err != nil || !hitB || string(gotB.Body) != "body-B" {
			t.Fatalf("auth Get(reqB) = (%v, hit=%v, err=%v), want body-B", gotB, hitB, err)
		}
		if err := authCache.Delete(ctx, reqA); err != nil {
			t.Fatalf("auth Delete(reqA): %v", err)
		}
		if _, hit, err := authCache.Get(ctx, reqA); err != nil || hit {
			t.Fatalf("auth Get(reqA) after Delete = (hit=%v, err=%v), want miss", hit, err)
		}
		if gotB2, hitB2, err := authCache.Get(ctx, reqB); err != nil || !hitB2 || string(gotB2.Body) != "body-B" {
			t.Fatalf("auth Get(reqB) after Delete(reqA) = (%v, hit=%v, err=%v), want body-B intact", gotB2, hitB2, err)
		}
		// Streaming payloads remain rejected even with CacheAuthenticated=true.
		if err := authCache.Set(ctx, reqStream, respA); err != nil {
			t.Fatalf("auth Set(reqStream): %v", err)
		}
		if _, hit, err := authCache.Get(ctx, reqStream); err != nil || hit {
			t.Fatalf("auth Get(reqStream) = (hit=%v, err=%v), want miss", hit, err)
		}
	})
}

func TestSSOT_PolicyRuleDurationStringDecoding(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	rulesKey := "{anansi:ssot-policy:policy}:rules"
	// Operator-edited snake_case rule using Go duration strings ("200ms", "5s").
	if err := client.HSet(ctx, rulesKey,
		"default", `{"rate":5,"burst":2,"max_concurrency":4,"jitter":"200ms","min_interval":"100ms","max_interval":"500ms","adaptive":{"enabled":true,"min_rate":1,"max_rate":5,"beta":0.5,"additive_step":0.25,"cooldown_window":"5s"}}`,
		"domain:pascal.example", `{"Rate":8,"Burst":3,"Jitter":"150ms","Adaptive":{"Enabled":true,"CooldownWindow":3000000000}}`,
	).Err(); err != nil {
		t.Fatalf("HSet policy rules: %v", err)
	}

	pp, err := aredis.NewRedisPolicyProvider(ctx, aredis.PolicyProviderConfig{
		Client:        client,
		Spider:        "ssot-policy",
		DisablePubSub: true,
	})
	if err != nil {
		t.Fatalf("NewRedisPolicyProvider: %v", err)
	}
	defer pp.Close()

	cs := pp.ResolveConstraints(anansi.NewRequest("https://other.example/x"), nil, "")
	if len(cs) != 1 {
		t.Fatalf("expected 1 default constraint, got %+v", cs)
	}
	r := cs[0].Rule
	if r.Rate != 5 || r.Burst != 2 || r.MaxConcurrency != 4 || r.Jitter != 200*time.Millisecond ||
		r.MinInterval != 100*time.Millisecond || r.MaxInterval != 500*time.Millisecond ||
		!r.Adaptive.Enabled || r.Adaptive.CooldownWindow != 5*time.Second {
		t.Fatalf("unexpected decoded snake_case rule: %+v", r)
	}

	csP := pp.ResolveConstraints(anansi.NewRequest("https://pascal.example/x"), nil, "")
	if len(csP) != 1 {
		t.Fatalf("expected 1 pascal constraint, got %+v", csP)
	}
	rp := csP[0].Rule
	if rp.Rate != 8 || rp.Burst != 3 || rp.Jitter != 150*time.Millisecond || rp.Adaptive.CooldownWindow != 3*time.Second {
		t.Fatalf("unexpected decoded PascalCase rule: %+v", rp)
	}
}

func TestSSOT_LockRenewMonotonicTTL(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	lock, err := aredis.NewDistributedLock(aredis.LockConfig{
		Client: client,
		Spider: "ssot-lock",
	})
	if err != nil {
		t.Fatalf("NewDistributedLock: %v", err)
	}

	lease, ok, err := lock.Acquire(ctx, "job-1", "worker-a", 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("Acquire = (%+v, %v, %v)", lease, ok, err)
	}

	// Renewing with a shorter TTL (2s) must NOT shorten the existing 10s Redis TTL.
	renewed, err := lock.Renew(ctx, lease, 2*time.Second)
	if err != nil {
		t.Fatalf("Renew shorter TTL: %v", err)
	}
	redisKey := "{anansi:ssot-lock:lock}:job-1"
	ttlAfterShort, err := client.PTTL(ctx, redisKey).Result()
	if err != nil {
		t.Fatalf("PTTL: %v", err)
	}
	if ttlAfterShort < 5*time.Second {
		t.Fatalf("monotonic lock renew shortened TTL: got %v, want >= 5s", ttlAfterShort)
	}
	if renewed.ExpiresAt.Before(lease.ExpiresAt) {
		t.Fatalf("renewed ExpiresAt shortened: %v < %v", renewed.ExpiresAt, lease.ExpiresAt)
	}

	// Renewing with a longer TTL (30s) must extend the TTL.
	extended, err := lock.Renew(ctx, renewed, 30*time.Second)
	if err != nil {
		t.Fatalf("Renew longer TTL: %v", err)
	}
	ttlAfterLong, err := client.PTTL(ctx, redisKey).Result()
	if err != nil {
		t.Fatalf("PTTL: %v", err)
	}
	if ttlAfterLong < 20*time.Second {
		t.Fatalf("expected extended TTL >= 20s, got %v", ttlAfterLong)
	}
	if !extended.ExpiresAt.After(renewed.ExpiresAt) {
		t.Fatalf("extended ExpiresAt = %v, want > %v", extended.ExpiresAt, renewed.ExpiresAt)
	}
}

func TestSSOT_AccountLuaPreambleAndCanonicalHost(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC))

	relogged := false
	ap, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client: client,
		Spider: "ssot-acct",
		Clock:  clk.Now,
		ReloginFunc: func(_ context.Context, acct anansi.Account) (anansi.Account, error) {
			relogged = true
			acct.UserAgent = "refreshed-ua"
			return acct, nil
		},
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer ap.Close()

	if err := ap.Add(ctx, anansi.Account{ID: "a1", UserAgent: "initial-ua"}); err != nil {
		t.Fatalf("Add: %v", err)
	}

	lease, err := ap.Acquire(ctx, "Example.COM.")
	if err != nil {
		t.Fatalf("Acquire trailing dot host: %v", err)
	}
	if err := ap.Release(ctx, lease); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// Cooldown reported with trailing dot must block canonical host without trailing dot.
	if err := ap.Report(ctx, anansi.AccountOutcome{
		AccountID: "a1",
		Host:      "example.com.",
		Success:   false,
		Cooldown:  30 * time.Second,
	}); err != nil {
		t.Fatalf("Report cooldown: %v", err)
	}
	if _, err := ap.Acquire(ctx, "example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected ErrNoAvailableAccount for canonicalized host, got %v", err)
	}

	// Relogin refreshes account and clears cooldowns via shared _account_state.lua preamble.
	if err := ap.Report(ctx, anansi.AccountOutcome{
		AccountID:   "a1",
		Host:        "example.com",
		NeedRelogin: true,
	}); err != nil {
		t.Fatalf("Report relogin: %v", err)
	}
	if !relogged {
		t.Fatal("expected ReloginFunc to run")
	}
	lease2, err := ap.Acquire(ctx, "example.com")
	if err != nil {
		t.Fatalf("Acquire after relogin: %v", err)
	}
	if lease2.Account.UserAgent != "refreshed-ua" {
		t.Fatalf("UserAgent = %q, want refreshed-ua", lease2.Account.UserAgent)
	}
}

func TestSSOT_MultiShardPopBatchSurfacesPoisonErrWithHealthyLeases(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC))

	const shards = 4
	bPoison, bHealthy := findCrossShardBuckets(t, client, "ssot-pop", shards)

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "ssot-pop",
		Shards: shards,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	reqPoison := anansi.NewRequest("https://"+bPoison+"/bad", anansi.WithBucketKey(bPoison))
	reqHealthy := anansi.NewRequest("https://"+bHealthy+"/ok", anansi.WithBucketKey(bHealthy))
	if err := f.PushBatch(ctx, []*anansi.Request{reqPoison, reqHealthy}); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}

	// Corrupt reqPoison's payload on its shard.
	payloadKeys, err := client.Keys(ctx, "{anansi:ssot-pop:s*}:payload").Result()
	if err != nil {
		t.Fatalf("Keys: %v", err)
	}
	corrupted := false
	for _, pk := range payloadKeys {
		if ok, _ := client.HExists(ctx, pk, reqPoison.ID).Result(); ok {
			if err := client.HSet(ctx, pk, reqPoison.ID, "not-valid-json").Err(); err != nil {
				t.Fatalf("HSet corrupt: %v", err)
			}
			corrupted = true
			break
		}
	}
	if !corrupted {
		t.Fatal("failed to locate reqPoison payload key")
	}

	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 10 * time.Second, Now: clk.Now()})
	if !errors.Is(err, aredis.ErrCorruptPayload) || !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("PopBatch multi-shard err = %v, want ErrCorruptPayload + ErrLeaseLost", err)
	}
	if len(leases) != 1 || leases[0].ID != reqHealthy.ID {
		t.Fatalf("PopBatch multi-shard leases = %+v, want [%s]", leases, reqHealthy.ID)
	}
}

func TestSSOT_DeadLetterClosedSentinelAndProxyCanonicalHost(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	dlq, err := aredis.NewDeadLetterSink(aredis.DeadLetterConfig{
		Client: client,
		Spider: "ssot-dlq",
	})
	if err != nil {
		t.Fatalf("NewDeadLetterSink: %v", err)
	}
	_ = dlq.Close()
	if err := dlq.WriteBatch(ctx, []anansi.DeadLetterRecord{{ID: "1"}}); !errors.Is(err, anansi.ErrDeadLetterSinkClosed) || !errors.Is(err, aredis.ErrClosed) {
		t.Fatalf("WriteBatch closed err = %v, want ErrDeadLetterSinkClosed + ErrClosed", err)
	}
	if _, err := dlq.ReadBatch(ctx, 1); !errors.Is(err, anansi.ErrDeadLetterSinkClosed) {
		t.Fatalf("ReadBatch closed err = %v, want ErrDeadLetterSinkClosed", err)
	}

	clk := newFakeClock(time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC))
	pp, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         client,
		Spider:         "ssot-proxy",
		DisableRefresh: true,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewProxyPool: %v", err)
	}
	defer pp.Close()

	if err := pp.Add(ctx, anansi.ProxyEndpoint{URL: "http://user:pass@127.0.0.1:8080"}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	cands, err := pp.SampleCandidates(ctx, "target.example.", 1)
	if err != nil || len(cands) != 1 {
		t.Fatalf("SampleCandidates = (%+v, %v)", cands, err)
	}
	// Report per-host cooldown with trailing dot -> canonicalized host without dot must see it.
	pp.Report(ctx, anansi.ProxyOutcome{
		ProxyID:  cands[0].ID,
		Host:     "target.example.",
		Success:  false,
		Cooldown: time.Minute,
	})
	candsAfter, err := pp.SampleCandidates(ctx, "target.example", 1)
	if err != nil || len(candsAfter) != 0 {
		t.Fatalf("expected cooled proxy excluded for canonical host, got (%+v, %v)", candsAfter, err)
	}
}
