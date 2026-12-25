//go:build integration

package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
)

// TestE2EWave16_RedisCooldownStoreSharedAcrossClientsAndEngines verifies live
// Redis-backed anansi.HostBreaker coordination across two independent Client
// instances and two independent Engine instances.
func TestE2EWave16_RedisCooldownStoreSharedAcrossClientsAndEngines(t *testing.T) {
	redisClient, _ := startEphemeralRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("TwoClientsShareHostBreakerCooldownViaRedis", func(t *testing.T) {
		var (
			rateLimitHits atomic.Int32
			okHits        atomic.Int32
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/rate-limit":
				rateLimitHits.Add(1)
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, "slow down")
			case "/ok":
				okHits.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "ok")
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		srvURL, err := url.Parse(srv.URL)
		if err != nil {
			t.Fatalf("parse srv URL: %v", err)
		}
		targetHost := srvURL.Hostname()

		spiderName := fmt.Sprintf("wave16-redis-cd-clients-%d", time.Now().UnixNano())
		store1, err := aredis.NewCooldownStore(redisClient, spiderName)
		if err != nil {
			t.Fatalf("NewCooldownStore(1): %v", err)
		}
		defer store1.Close()

		store2, err := aredis.NewCooldownStore(redisClient, spiderName)
		if err != nil {
			t.Fatalf("NewCooldownStore(2): %v", err)
		}
		defer store2.Close()

		breaker1 := anansi.NewHostBreaker(
			anansi.WithBreakerBase(1500*time.Millisecond),
			anansi.WithBreakerCooldownStore(store1),
		)
		breaker2 := anansi.NewHostBreaker(
			anansi.WithBreakerBase(1500*time.Millisecond),
			anansi.WithBreakerCooldownStore(store2),
		)

		dl1 := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(false), anansi.WithRequestTimeout(5*time.Second))
		defer dl1.Close()
		dl2 := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(false), anansi.WithRequestTimeout(5*time.Second))
		defer dl2.Close()

		client1, err := anansi.NewClient(
			anansi.WithClientDownloader(dl1),
			anansi.WithClientMiddlewares(anansi.BreakerMiddleware(breaker1)),
			anansi.WithClientMaxRetries(0),
		)
		if err != nil {
			t.Fatalf("NewClient(1): %v", err)
		}
		defer client1.Close()

		client2, err := anansi.NewClient(
			anansi.WithClientDownloader(dl2),
			anansi.WithClientMiddlewares(anansi.BreakerMiddleware(breaker2)),
			anansi.WithClientMaxRetries(0),
		)
		if err != nil {
			t.Fatalf("NewClient(2): %v", err)
		}
		defer client2.Close()

		// 1. Client 1 hits 429 -> trips Breaker 1 -> persists cooldown in Redis.
		resp1, err := client1.Get(ctx, srv.URL+"/rate-limit")
		if err != nil {
			t.Fatalf("client1 /rate-limit err = %v", err)
		}
		if resp1.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("client1 status = %d, want 429", resp1.StatusCode)
		}
		_ = resp1.Close()

		// 2. Client 2 immediately short-circuits locally via shared Redis cooldown (0 origin hits).
		_, err = client2.Get(ctx, srv.URL+"/ok")
		if !errors.Is(err, anansi.ErrHostCoolingDown) {
			t.Fatalf("client2 /ok err = %v, want anansi.ErrHostCoolingDown", err)
		}
		if okHits.Load() != 0 {
			t.Fatalf("client2 hit origin during active Redis cooldown: okHits=%d", okHits.Load())
		}

		// 3. Monotonic check: writing a shorter cooldown does not shorten the active Redis deadline.
		beforeUntil, ok, err := store2.GetCooldown(ctx, targetHost)
		if err != nil || !ok {
			t.Fatalf("store2.GetCooldown = (%v, %v, %v), want active", beforeUntil, ok, err)
		}
		if err := store2.SetCooldown(ctx, targetHost, time.Now().UTC().Add(50*time.Millisecond)); err != nil {
			t.Fatalf("store2.SetCooldown(shorter): %v", err)
		}
		afterUntil, ok, err := store1.GetCooldown(ctx, targetHost)
		if err != nil || !ok || afterUntil.Before(beforeUntil) {
			t.Fatalf("monotonic violation: before=%v after=%v ok=%v err=%v", beforeUntil, afterUntil, ok, err)
		}

		// 4. Clearing via breaker2.RecordSuccessContext allows Client 1 to proceed immediately.
		breaker2.RecordSuccessContext(ctx, targetHost)
		respOK, err := client1.Get(ctx, srv.URL+"/ok")
		if err != nil || respOK.StatusCode != http.StatusOK {
			t.Fatalf("client1 post-clear /ok = (%v, %v), want 200", respOK, err)
		}
		_ = respOK.Close()
		if okHits.Load() != 1 || rateLimitHits.Load() != 1 {
			t.Fatalf("unexpected hit counts: ok=%d rateLimit=%d", okHits.Load(), rateLimitHits.Load())
		}
	})

	t.Run("TwoEnginesCoordinateCooldownAndDeferViaRedis", func(t *testing.T) {
		var (
			blockedOnce atomic.Bool
			originHits  atomic.Int32
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			originHits.Add(1)
			if r.URL.Path == "/trip" && !blockedOnce.Swap(true) {
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, "blocked")
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "engine-ok")
		}))
		defer srv.Close()

		spiderName := fmt.Sprintf("wave16-redis-cd-engines-%d", time.Now().UnixNano())
		store1, err := aredis.NewCooldownStore(redisClient, spiderName)
		if err != nil {
			t.Fatalf("NewCooldownStore(e1): %v", err)
		}
		defer store1.Close()

		store2, err := aredis.NewCooldownStore(redisClient, spiderName)
		if err != nil {
			t.Fatalf("NewCooldownStore(e2): %v", err)
		}
		defer store2.Close()

		const cdDur = 250 * time.Millisecond
		breaker1 := anansi.NewHostBreaker(
			anansi.WithBreakerBase(cdDur),
			anansi.WithBreakerCooldownStore(store1),
		)
		breaker2 := anansi.NewHostBreaker(
			anansi.WithBreakerBase(cdDur),
			anansi.WithBreakerCooldownStore(store2),
		)

		dl1 := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(false), anansi.WithRequestTimeout(5*time.Second))
		defer dl1.Close()
		dl2 := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(false), anansi.WithRequestTimeout(5*time.Second))
		defer dl2.Close()

		// Engine 1 hits 403 -> trips Breaker 1 -> persists 250ms Redis cooldown.
		eng1 := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(dl1),
			anansi.WithMiddleware(anansi.BreakerMiddleware(breaker1)),
			anansi.WithDefaultMaxRetries(0),
			anansi.WithPollInterval(10*time.Millisecond),
			anansi.WithShutdownTimeout(2*time.Second),
		)
		defer eng1.Close()

		spider1 := &e2eFuncSpider{
			name:  spiderName + "-1",
			seeds: []*anansi.Request{anansi.NewRequest(srv.URL + "/trip")},
			register: func(r *anansi.Router) {
				r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
			},
		}
		if err := eng1.Run(ctx, spider1); err != nil {
			t.Fatalf("Engine 1 Run failed: %v", err)
		}
		trippedAt := time.Now()

		// Engine 2 starts immediately with its own Frontier & Breaker 2 backed by Redis:
		// its first attempt MUST short-circuit via ErrHostCoolingDown -> NackDefer
		// (preserving DefaultMaxRetries(0)), wait out the Redis cooldown, and then succeed.
		spyFrontier2 := newWave16SpyFrontier()
		defer spyFrontier2.Close()

		var eng2ParsedAt atomic.Int64
		spider2 := &e2eFuncSpider{
			name:  spiderName + "-2",
			seeds: []*anansi.Request{anansi.NewRequest(srv.URL + "/after")},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
					if string(resp.Body) != "engine-ok" {
						return fmt.Errorf("unexpected body %q", resp.Body)
					}
					eng2ParsedAt.Store(time.Now().UnixNano())
					return nil
				})
			},
		}

		eng2 := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithFrontier(spyFrontier2),
			anansi.WithDownloader(dl2),
			anansi.WithMiddleware(anansi.BreakerMiddleware(breaker2)),
			anansi.WithDefaultMaxRetries(0),
			anansi.WithMaxThrottleDefers(10),
			anansi.WithPollInterval(15*time.Millisecond),
			anansi.WithShutdownTimeout(2*time.Second),
		)
		defer eng2.Close()

		if err := eng2.Run(ctx, spider2); err != nil {
			t.Fatalf("Engine 2 Run failed: %v", err)
		}

		parsedAt := time.Unix(0, eng2ParsedAt.Load())
		if parsedAt.IsZero() {
			t.Fatal("Engine 2 did not parse /after")
		}
		if elapsed := parsedAt.Sub(trippedAt); elapsed < 150*time.Millisecond {
			t.Fatalf("Engine 2 completed too early (%v < 150ms), bypassing Redis cooldown", elapsed)
		}
		if originHits.Load() != 2 {
			t.Fatalf("originHits = %d, want 2 (1 from Engine 1 + 1 from Engine 2 after cooldown)", originHits.Load())
		}

		spyFrontier2.mu.Lock()
		defer spyFrontier2.mu.Unlock()
		if len(spyFrontier2.nacks) == 0 || spyFrontier2.nacks[0].Action != anansi.NackDefer {
			t.Fatalf("expected Engine 2 to NackDefer on Redis cooldown, got nacks=%+v", spyFrontier2.nacks)
		}
		for i, f := range spyFrontier2.popFailures {
			if f != 0 {
				t.Fatalf("Invariant 3 violated on Engine 2 pop[%d]: Failures=%d, want 0", i, f)
			}
		}
	})
}
