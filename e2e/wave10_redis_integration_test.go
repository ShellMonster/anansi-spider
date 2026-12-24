//go:build integration

package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
)

// -----------------------------------------------------------------------------
// Scenario 4: Live Redis Integration — ResponseCache Auth Isolation,
// DistributedLock Monotonic Renew, and AccountPool Relogin Rotation
// -----------------------------------------------------------------------------

func TestE2EWave10_RedisResponseCacheAuthIsolationClientAndEngine(t *testing.T) {
	redisClient, _ := startEphemeralRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var (
		profileHits   atomic.Int32
		setCookieHits atomic.Int32
		publicHits    atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/profile":
			n := profileHits.Add(1)
			acct := r.Header.Get("X-Account")
			if acct == "" {
				acct = r.Header.Get("Authorization")
			}
			w.Header().Set("Content-Type", "text/plain")
			_, _ = fmt.Fprintf(w, "profile:%s:%d", acct, n)
		case "/set-cookie":
			n := setCookieHits.Add(1)
			http.SetCookie(w, &http.Cookie{Name: "sid", Value: fmt.Sprintf("secret-%d", n), Path: "/"})
			w.Header().Set("Content-Type", "text/plain")
			_, _ = fmt.Fprintf(w, "cookie:%d", n)
		case "/public":
			n := publicHits.Add(1)
			w.Header().Set("Content-Type", "text/plain")
			_, _ = fmt.Fprintf(w, "public:%d", n)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	t.Run("ClientDefaultGuardsBypassAuthAndSetCookieDespiteCustomPredicates", func(t *testing.T) {
		spiderName := fmt.Sprintf("wave10-cache-default-%d", time.Now().UnixNano())
		cacheMW, err := aredis.ResponseCacheMiddleware(aredis.ResponseCacheConfig{
			Client: redisClient,
			Spider: spiderName,
			TTL:    time.Minute,
			// Intentionally permissive custom predicates MUST NOT bypass built-in auth/Set-Cookie guards.
			ShouldCacheRequest:  func(*anansi.Request) bool { return true },
			ShouldCacheResponse: func(*anansi.Response) bool { return true },
		})
		if err != nil {
			t.Fatalf("ResponseCacheMiddleware: %v", err)
		}

		dl := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
		t.Cleanup(func() { _ = dl.Close() })
		client, err := anansi.NewClient(
			anansi.WithClientDownloader(dl),
			anansi.WithClientMiddlewares(cacheMW),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		t.Cleanup(func() { _ = client.Close() })

		// 1. Account A -> Account B MUST NOT suffer cross-account cache poisoning.
		reqA := anansi.NewRequest(srv.URL+"/profile",
			anansi.WithHeader("Authorization", "Bearer tok-A"),
			anansi.WithHeader("X-Account", "acct-A"),
		)
		if err := reqA.SetMeta(anansi.AccountIDMetaKey, "acct-A"); err != nil {
			t.Fatalf("SetMeta(acct-A): %v", err)
		}
		respA1, err := client.Do(ctx, reqA)
		if err != nil {
			t.Fatalf("Account A first Do: %v", err)
		}
		bodyA1 := string(respA1.Body)
		if respA1.FromCache {
			t.Fatalf("Account A first call unexpectedly hit cache: %q", bodyA1)
		}
		_ = respA1.Close()

		reqB := anansi.NewRequest(srv.URL+"/profile",
			anansi.WithHeader("Authorization", "Bearer tok-B"),
			anansi.WithHeader("X-Account", "acct-B"),
		)
		if err := reqB.SetMeta(anansi.AccountIDMetaKey, "acct-B"); err != nil {
			t.Fatalf("SetMeta(acct-B): %v", err)
		}
		respB1, err := client.Do(ctx, reqB)
		if err != nil {
			t.Fatalf("Account B Do: %v", err)
		}
		bodyB1 := string(respB1.Body)
		if respB1.FromCache || bodyB1 == bodyA1 {
			t.Fatalf("cross-account cache leak: A=%q B=%q FromCache=%v", bodyA1, bodyB1, respB1.FromCache)
		}
		_ = respB1.Close()

		// Repeat Account A: still bypasses cache because CacheAuthenticated=false.
		respA2, err := client.Do(ctx, reqA)
		if err != nil {
			t.Fatalf("Account A second Do: %v", err)
		}
		if respA2.FromCache || string(respA2.Body) == bodyA1 {
			t.Fatalf("Account A unexpectedly cached under CacheAuthenticated=false: first=%q second=%q hit=%v", bodyA1, respA2.Body, respA2.FromCache)
		}
		_ = respA2.Close()

		// 2. Set-Cookie response MUST NOT be cached/replayed despite ShouldCacheResponse returning true.
		sc1, err := client.Get(ctx, srv.URL+"/set-cookie")
		if err != nil || sc1.FromCache {
			t.Fatalf("Set-Cookie first = (hit=%v, err=%v), want miss", sc1 != nil && sc1.FromCache, err)
		}
		scBody1 := string(sc1.Body)
		_ = sc1.Close()

		sc2, err := client.Get(ctx, srv.URL+"/set-cookie")
		if err != nil || sc2.FromCache || string(sc2.Body) == scBody1 {
			t.Fatalf("Set-Cookie replayed from cache: first=%q second=%q hit=%v err=%v", scBody1, sc2.Body, sc2.FromCache, err)
		}
		_ = sc2.Close()

		// 3. Public unauthenticated GET caches cleanly.
		pub1, err := client.Get(ctx, srv.URL+"/public")
		if err != nil || pub1.FromCache {
			t.Fatalf("public first = (hit=%v, err=%v), want miss", pub1 != nil && pub1.FromCache, err)
		}
		pubBody1 := string(pub1.Body)
		_ = pub1.Close()

		pub2, err := client.Get(ctx, srv.URL+"/public")
		if err != nil || !pub2.FromCache || string(pub2.Body) != pubBody1 {
			t.Fatalf("public second = (%q, hit=%v, err=%v), want cache hit with %q", pub2.Body, pub2.FromCache, err, pubBody1)
		}
		_ = pub2.Close()
	})

	t.Run("EngineDefaultGuardsPreventCrossAccountPoisoning", func(t *testing.T) {
		spiderName := fmt.Sprintf("wave10-cache-eng-%d", time.Now().UnixNano())
		cacheMW, err := aredis.ResponseCacheMiddleware(aredis.ResponseCacheConfig{
			Client:              redisClient,
			Spider:              spiderName,
			TTL:                 time.Minute,
			ShouldCacheRequest:  func(*anansi.Request) bool { return true },
			ShouldCacheResponse: func(*anansi.Response) bool { return true },
		})
		if err != nil {
			t.Fatalf("ResponseCacheMiddleware(engine): %v", err)
		}

		dl := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
		t.Cleanup(func() { _ = dl.Close() })

		acctPool := anansi.NewMemoryAccountPool([]anansi.Account{
			{ID: "eng-acct-A", Headers: http.Header{"X-Account": {"eng-acct-A"}}},
			{ID: "eng-acct-B", Headers: http.Header{"X-Account": {"eng-acct-B"}}},
		})
		t.Cleanup(func() { _ = acctPool.Close() })

		var (
			mu        sync.Mutex
			seenBody  []string
			seenCache []bool
		)
		r1 := anansi.NewRequest(srv.URL+"/profile", anansi.WithFilterRepeat(false))
		r2 := anansi.NewRequest(srv.URL+"/profile", anansi.WithFilterRepeat(false))
		spider := &e2eFuncSpider{
			name:  spiderName,
			seeds: []*anansi.Request{r1, r2},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
					mu.Lock()
					seenBody = append(seenBody, string(resp.Body))
					seenCache = append(seenCache, resp.FromCache)
					mu.Unlock()
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithFrontier(anansi.NewMemoryFrontier()),
			anansi.WithDownloader(dl),
			anansi.WithAccountPool(acctPool),
			anansi.WithMiddleware(cacheMW),
			anansi.WithConcurrency(1),
			anansi.WithPollInterval(5*time.Millisecond),
			anansi.WithShutdownTimeout(2*time.Second),
		)
		if err := eng.Run(ctx, spider); err != nil {
			t.Fatalf("Engine.Run: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(seenBody) != 2 {
			t.Fatalf("Engine parsed %d responses, want 2", len(seenBody))
		}
		if seenCache[0] || seenCache[1] || seenBody[0] == seenBody[1] {
			t.Fatalf("Engine cross-account cache leak: bodies=%v fromCache=%v", seenBody, seenCache)
		}
	})

	t.Run("WithCacheAuthenticatedIsolatesAccountAAndAccountB", func(t *testing.T) {
		spiderName := fmt.Sprintf("wave10-cache-auth-%d", time.Now().UnixNano())
		cacheMW, err := aredis.ResponseCacheMiddleware(
			aredis.ResponseCacheConfig{
				Client: redisClient,
				Spider: spiderName,
				TTL:    time.Minute,
			},
			aredis.WithCacheAuthenticated(true),
		)
		if err != nil {
			t.Fatalf("ResponseCacheMiddleware(auth): %v", err)
		}

		dl := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
		t.Cleanup(func() { _ = dl.Close() })
		client, err := anansi.NewClient(
			anansi.WithClientDownloader(dl),
			anansi.WithClientMiddlewares(cacheMW),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		t.Cleanup(func() { _ = client.Close() })

		hitsBefore := profileHits.Load()

		mkAuthReq := func(acct, tok string) *anansi.Request {
			req := anansi.NewRequest(srv.URL+"/profile",
				anansi.WithHeader("Authorization", "Bearer "+tok),
				anansi.WithHeader("X-Account", acct),
			)
			if err := req.SetMeta(anansi.AccountIDMetaKey, acct); err != nil {
				t.Fatalf("SetMeta(%s): %v", acct, err)
			}
			return req
		}

		// First calls for Account A and Account B miss and populate isolated Redis keys.
		respA1, err := client.Do(ctx, mkAuthReq("auth-A", "tok-A"))
		if err != nil || respA1.FromCache {
			t.Fatalf("auth-A first = (hit=%v, err=%v), want miss", respA1 != nil && respA1.FromCache, err)
		}
		bodyA := string(respA1.Body)
		_ = respA1.Close()

		respB1, err := client.Do(ctx, mkAuthReq("auth-B", "tok-B"))
		if err != nil || respB1.FromCache {
			t.Fatalf("auth-B first = (hit=%v, err=%v), want isolated miss", respB1 != nil && respB1.FromCache, err)
		}
		bodyB := string(respB1.Body)
		_ = respB1.Close()

		if bodyA == bodyB {
			t.Fatalf("expected distinct payloads for auth-A vs auth-B, got %q", bodyA)
		}

		// Second calls hit their own isolated cache entries without hitting origin again.
		respA2, err := client.Do(ctx, mkAuthReq("auth-A", "tok-A"))
		if err != nil || !respA2.FromCache || string(respA2.Body) != bodyA {
			t.Fatalf("auth-A second = (%q, hit=%v, err=%v), want hit %q", respA2.Body, respA2.FromCache, err, bodyA)
		}
		_ = respA2.Close()

		respB2, err := client.Do(ctx, mkAuthReq("auth-B", "tok-B"))
		if err != nil || !respB2.FromCache || string(respB2.Body) != bodyB {
			t.Fatalf("auth-B second = (%q, hit=%v, err=%v), want hit %q", respB2.Body, respB2.FromCache, err, bodyB)
		}
		_ = respB2.Close()

		if delta := profileHits.Load() - hitsBefore; delta != 2 {
			t.Fatalf("origin /profile hits = %d, want 2 (isolated cache hits)", delta)
		}
	})
}

func TestE2EWave10_RedisLockMonotonicRenewAndAccountPoolReloginRotation(t *testing.T) {
	redisClient, _ := startEphemeralRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("DistributedLockMonotonicRenew", func(t *testing.T) {
		spiderName := fmt.Sprintf("wave10-lock-%d", time.Now().UnixNano())
		lock, err := aredis.NewDistributedLock(aredis.LockConfig{
			Client: redisClient,
			Spider: spiderName,
		})
		if err != nil {
			t.Fatalf("NewDistributedLock: %v", err)
		}

		lease, ok, err := lock.Acquire(ctx, "leader-job", "worker-1", 10*time.Second)
		if err != nil || !ok {
			t.Fatalf("Acquire = (%+v, %v, %v)", lease, ok, err)
		}
		t.Cleanup(func() {
			relCtx, relCancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer relCancel()
			_ = lock.Release(relCtx, lease)
		})

		redisKey := fmt.Sprintf("{anansi:%s:lock}:leader-job", spiderName)

		// Renewing with a shorter TTL (2s) MUST NOT shorten the existing 10s Redis TTL.
		renewedShort, err := lock.Renew(ctx, lease, 2*time.Second)
		if err != nil {
			t.Fatalf("Renew(short 2s): %v", err)
		}
		pttlShort, err := redisClient.PTTL(ctx, redisKey).Result()
		if err != nil {
			t.Fatalf("PTTL(short): %v", err)
		}
		if pttlShort < 5*time.Second {
			t.Fatalf("monotonic Renew shortened Redis PTTL to %v, want >= 5s", pttlShort)
		}
		if renewedShort.ExpiresAt.Before(lease.ExpiresAt) {
			t.Fatalf("monotonic Renew shortened ExpiresAt: %v < %v", renewedShort.ExpiresAt, lease.ExpiresAt)
		}

		// Renewing with a longer TTL (30s) MUST extend Redis PTTL.
		renewedLong, err := lock.Renew(ctx, renewedShort, 30*time.Second)
		if err != nil {
			t.Fatalf("Renew(long 30s): %v", err)
		}
		pttlLong, err := redisClient.PTTL(ctx, redisKey).Result()
		if err != nil {
			t.Fatalf("PTTL(long): %v", err)
		}
		if pttlLong < 20*time.Second {
			t.Fatalf("expected extended Redis PTTL >= 20s, got %v", pttlLong)
		}
		if !renewedLong.ExpiresAt.After(renewedShort.ExpiresAt) {
			t.Fatalf("extended ExpiresAt = %v, want > %v", renewedLong.ExpiresAt, renewedShort.ExpiresAt)
		}

		// Stale token MUST fail fencing check with ErrLeaseLost.
		stale := renewedLong
		stale.Token = "worker-1:stale"
		if _, err := lock.Renew(ctx, stale, 10*time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("stale Renew err = %v, want anansi.ErrLeaseLost", err)
		}
		if err := lock.Release(ctx, renewedLong); err != nil {
			t.Fatalf("Release: %v", err)
		}
	})

	t.Run("AccountPoolAddClearsNeedsReloginAndReloginResetsCooldown", func(t *testing.T) {
		// 1. Without ReloginFunc: NeedRelogin parks the account; rotating credentials via Add clears needsRelogin immediately.
		spiderNoRelogin := fmt.Sprintf("wave10-acct-rot-%d", time.Now().UnixNano())
		poolNoRelogin, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
			Client: redisClient,
			Spider: spiderNoRelogin,
		})
		if err != nil {
			t.Fatalf("NewAccountPool(no-relogin): %v", err)
		}
		t.Cleanup(func() { _ = poolNoRelogin.Close() })

		if err := poolNoRelogin.Add(ctx, anansi.Account{
			ID:        "rot-1",
			UserAgent: "ua-v1",
			Headers:   http.Header{"Authorization": {"Bearer old-v1"}},
		}); err != nil {
			t.Fatalf("Add(rot-1 v1): %v", err)
		}

		l1, err := poolNoRelogin.Acquire(ctx, "api.example")
		if err != nil {
			t.Fatalf("Acquire(rot-1): %v", err)
		}
		if err := poolNoRelogin.Release(ctx, l1); err != nil {
			t.Fatalf("Release(rot-1): %v", err)
		}
		if err := poolNoRelogin.Report(ctx, anansi.AccountOutcome{
			AccountID:   "rot-1",
			Host:        "api.example",
			NeedRelogin: true,
		}); err != nil {
			t.Fatalf("Report(NeedRelogin): %v", err)
		}
		if _, err := poolNoRelogin.Acquire(ctx, "api.example"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("expected parked account to return ErrNoAvailableAccount, got %v", err)
		}

		// Rotate credentials via Add -> clears needsRelogin immediately.
		if err := poolNoRelogin.Add(ctx, anansi.Account{
			ID:        "rot-1",
			UserAgent: "ua-v2",
			Headers:   http.Header{"Authorization": {"Bearer rotated-v2"}},
		}); err != nil {
			t.Fatalf("Add(rot-1 v2): %v", err)
		}
		l2, err := poolNoRelogin.Acquire(ctx, "api.example")
		if err != nil {
			t.Fatalf("Acquire after Add credential rotation: %v", err)
		}
		if l2.Account.UserAgent != "ua-v2" || l2.Account.Headers.Get("Authorization") != "Bearer rotated-v2" {
			t.Fatalf("rotated account = %+v, want ua-v2 / Bearer rotated-v2", l2.Account)
		}
		_ = poolNoRelogin.Release(ctx, l2)

		// 2. With ReloginFunc: failed relogin backoff cleared by Add, and successful relogin clears host cooldowns.
		var (
			failRelogin  atomic.Bool
			reloginCount atomic.Int32
		)
		failRelogin.Store(true)

		spiderRelogin := fmt.Sprintf("wave10-acct-relogin-%d", time.Now().UnixNano())
		poolRelogin, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
			Client: redisClient,
			Spider: spiderRelogin,
			ReloginFunc: func(_ context.Context, acct anansi.Account) (anansi.Account, error) {
				reloginCount.Add(1)
				if failRelogin.Load() {
					return anansi.Account{}, errors.New("idp temporarily down")
				}
				acct.UserAgent = "ua-relogged"
				acct.Headers = http.Header{"Authorization": {"Bearer auto-refreshed"}}
				return acct, nil
			},
		})
		if err != nil {
			t.Fatalf("NewAccountPool(relogin): %v", err)
		}
		t.Cleanup(func() { _ = poolRelogin.Close() })

		if err := poolRelogin.Add(ctx, anansi.Account{ID: "rot-2", UserAgent: "ua-init"}); err != nil {
			t.Fatalf("Add(rot-2): %v", err)
		}

		// Failed ReloginFunc puts account into backoff cooldown.
		if err := poolRelogin.Report(ctx, anansi.AccountOutcome{
			AccountID:   "rot-2",
			Host:        "api.example",
			NeedRelogin: true,
		}); err == nil {
			t.Fatal("expected Report(NeedRelogin) to return ReloginFunc error")
		}
		if _, err := poolRelogin.Acquire(ctx, "api.example"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("expected backoff cooldown after failed relogin, got %v", err)
		}

		// Manual credential rotation via Add clears stale relogin failure state & backoff cooldown.
		if err := poolRelogin.Add(ctx, anansi.Account{ID: "rot-2", UserAgent: "ua-manual"}); err != nil {
			t.Fatalf("Add(rot-2 manual): %v", err)
		}
		lManual, err := poolRelogin.Acquire(ctx, "api.example")
		if err != nil {
			t.Fatalf("Acquire after Add cleared failed-relogin backoff: %v", err)
		}
		if lManual.Account.UserAgent != "ua-manual" {
			t.Fatalf("UserAgent = %q, want ua-manual", lManual.Account.UserAgent)
		}
		_ = poolRelogin.Release(ctx, lManual)

		// Apply a per-host cooldown, then verify successful ReloginFunc resets cooldowns cleanly.
		if err := poolRelogin.Report(ctx, anansi.AccountOutcome{
			AccountID: "rot-2",
			Host:      "api.example.",
			Success:   false,
			Cooldown:  30 * time.Second,
		}); err != nil {
			t.Fatalf("Report(host cooldown): %v", err)
		}
		if _, err := poolRelogin.Acquire(ctx, "api.example"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("expected ErrNoAvailableAccount during host cooldown, got %v", err)
		}

		failRelogin.Store(false)
		if err := poolRelogin.Report(ctx, anansi.AccountOutcome{
			AccountID:   "rot-2",
			Host:        "api.example",
			NeedRelogin: true,
		}); err != nil {
			t.Fatalf("Report(recovered NeedRelogin): %v", err)
		}
		lAuto, err := poolRelogin.Acquire(ctx, "api.example")
		if err != nil {
			t.Fatalf("Acquire after recovered relogin cooldown reset: %v", err)
		}
		if lAuto.Account.UserAgent != "ua-relogged" || lAuto.Account.Headers.Get("Authorization") != "Bearer auto-refreshed" {
			t.Fatalf("relogged account = %+v, want ua-relogged / Bearer auto-refreshed", lAuto.Account)
		}
		_ = poolRelogin.Release(ctx, lAuto)
		if reloginCount.Load() != 2 {
			t.Fatalf("reloginCount = %d, want 2", reloginCount.Load())
		}
	})
}
