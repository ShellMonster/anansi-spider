//go:build integration

package redis_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

// newRealRedisClient connects to ANANSI_TEST_REDIS_ADDR if set, or spawns an
// isolated ephemeral redis-server on a random local port and tears it down cleanly.
func newRealRedisClient(t *testing.T) goredis.UniversalClient {
	t.Helper()

	addr := os.Getenv("ANANSI_TEST_REDIS_ADDR")
	if addr == "" {
		bin, err := exec.LookPath("redis-server")
		if err != nil {
			t.Skipf("redis-server not found in PATH and ANANSI_TEST_REDIS_ADDR unset: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("allocate ephemeral port: %v", err)
		}
		port := ln.Addr().(*net.TCPAddr).Port
		_ = ln.Close()

		dataDir := t.TempDir()
		cmd := exec.Command(bin,
			"--port", strconv.Itoa(port),
			"--bind", "127.0.0.1",
			"--save", "",
			"--appendonly", "no",
			"--dir", dataDir,
		)
		if err := cmd.Start(); err != nil {
			t.Fatalf("start ephemeral redis-server: %v", err)
		}
		t.Cleanup(func() {
			_ = cmd.Process.Signal(os.Interrupt)
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				_ = cmd.Process.Kill()
				<-done
			}
		})
		addr = fmt.Sprintf("127.0.0.1:%d", port)
	}

	client := goredis.NewClient(&goredis.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		if err := client.Ping(ctx).Err(); err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("redis-server at %s did not become ready: %v", addr, ctx.Err())
		}
		time.Sleep(25 * time.Millisecond)
	}

	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("FlushDB: %v", err)
	}
	return client
}

func TestIntegrationFrontierFullLifecycle(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()
	clk := newFakeClock(time.Unix(1_750_000_000, 0))

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "int-frontier",
		Shards: 4,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	reqs := []*anansi.Request{
		anansi.NewRequest("https://a.test/2", anansi.WithPriority(20), anansi.WithBucketKey("a.test")),
		anansi.NewRequest("https://a.test/1", anansi.WithPriority(10), anansi.WithBucketKey("a.test")),
		anansi.NewRequest("https://b.test/1", anansi.WithPriority(5), anansi.WithBucketKey("b.test")),
	}
	if err := f.PushBatch(ctx, reqs); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}

	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if err != nil || len(leases) != 2 {
		t.Fatalf("PopBatch: len=%d err=%v", len(leases), err)
	}

	// Defer lease 0 (Invariant 3: failures remain 0), let lease 1 expire.
	if err := f.NackBatch(ctx, []anansi.NackDecision{{
		Lease:  leases[0],
		Action: anansi.NackDefer,
		Delay:  2 * time.Second,
	}}); err != nil {
		t.Fatalf("NackDefer: %v", err)
	}

	// Advance 6s -> lease 0 delay elapsed (Failures=0), lease 1 expired and reclaimed (Failures=1).
	clk.Advance(6 * time.Second)
	popped, err := f.PopBatch(ctx, anansi.PopParams{Limit: 3, LeaseTTL: 10 * time.Second, Now: clk.Now()})
	if err != nil || len(popped) != 3 {
		t.Fatalf("PopBatch after advance: len=%d err=%v", len(popped), err)
	}

	// Stale token for lease 1 MUST fail with ErrLeaseLost (Invariant 2).
	if err := f.AckBatch(ctx, []anansi.Lease{leases[1]}); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("stale AckBatch = %v, want ErrLeaseLost", err)
	}

	// Verify deferred lease kept Failures=0 and expired lease incremented Failures=1.
	for _, l := range popped {
		switch l.ID {
		case leases[0].ID:
			if l.Failures != 0 {
				t.Fatalf("deferred lease failures = %d, want 0", l.Failures)
			}
		case leases[1].ID:
			if l.Failures != 1 {
				t.Fatalf("expired lease failures = %d, want 1", l.Failures)
			}
		}
	}

	if err := f.AckBatch(ctx, popped); err != nil {
		t.Fatalf("AckBatch all: %v", err)
	}
	if st, err := f.Stats(ctx); err != nil || st.Ready != 0 || st.InFlight != 0 || st.Buckets != 0 {
		t.Fatalf("final stats = %+v err=%v", st, err)
	}
}

func TestIntegrationFrontierPushBatchWithCount(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "int-count",
		Shards: 4,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	// Verify CountingFrontier interface satisfaction.
	var cf anansi.CountingFrontier = f

	// Batch 1: 3 unique URLs across buckets + 1 canonical URL duplicate + 1 duplicate ID + 1 nil.
	r1 := anansi.NewRequest("https://a.test/page?a=1&b=2", anansi.WithID("fixed-id-1"))
	r1DupFP := anansi.NewRequest("https://A.TEST:443/page?b=2&a=1")
	r1DupID := anansi.NewRequest("https://a.test/other", anansi.WithID("fixed-id-1"), anansi.WithFilterRepeat(false))
	r2 := anansi.NewRequest("https://b.test/page/2")
	r3 := anansi.NewRequest("https://c.test/page/3", anansi.WithFilterRepeat(false))

	n, err := cf.PushBatchWithCount(ctx, []*anansi.Request{r1, r1DupFP, r1DupID, nil, r2, r3})
	if err != nil {
		t.Fatalf("PushBatchWithCount batch 1: %v", err)
	}
	if n != 3 {
		t.Fatalf("batch 1 count = %d, want 3", n)
	}

	// Batch 2: all active duplicates (by active_fp and by ID) + 1 fresh request.
	n2, err := cf.PushBatchWithCount(ctx, []*anansi.Request{
		anansi.NewRequest("https://a.test/page?b=2&a=1"),
		anansi.NewRequest("https://b.test/page/2"),
		anansi.NewRequest("https://c.test/other", anansi.WithID(r3.ID), anansi.WithFilterRepeat(false)),
		anansi.NewRequest("https://d.test/new"),
	})
	if err != nil {
		t.Fatalf("PushBatchWithCount batch 2: %v", err)
	}
	if n2 != 1 {
		t.Fatalf("batch 2 count = %d, want 1", n2)
	}

	// Pop and Ack all 4 requests; afterwards pushing r1's URL again must succeed with count=1.
	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 10, LeaseTTL: 10 * time.Second})
	if err != nil || len(leases) != 4 {
		t.Fatalf("PopBatch: len=%d err=%v", len(leases), err)
	}
	if err := f.AckBatch(ctx, leases); err != nil {
		t.Fatalf("AckBatch: %v", err)
	}

	n3, err := cf.PushBatchWithCount(ctx, []*anansi.Request{
		anansi.NewRequest("https://a.test/page?a=1&b=2"),
	})
	if err != nil || n3 != 1 {
		t.Fatalf("re-push after Ack = (%d, %v), want (1, nil)", n3, err)
	}
}

func TestIntegrationRateLimiterPolicyAndEgressPlanner(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	policy, err := aredis.NewRedisPolicyProvider(ctx, aredis.PolicyProviderConfig{
		Client: client,
		Spider: "int-egress",
	})
	if err != nil {
		t.Fatalf("NewRedisPolicyProvider: %v", err)
	}
	defer policy.Close()

	if err := policy.SetRule(ctx, "domain:shop.test", anansi.RateRule{
		Rate:           50,
		Burst:          2,
		MaxConcurrency: 1,
	}); err != nil {
		t.Fatalf("SetRule domain: %v", err)
	}
	if err := policy.SetRule(ctx, "egress_ip", anansi.RateRule{
		Rate:           1,
		Burst:          1,
		MaxConcurrency: 1,
	}); err != nil {
		t.Fatalf("SetRule egress_ip: %v", err)
	}

	// Wait for Pub/Sub hot-reload to propagate on real Redis.
	req := anansi.NewRequest("https://shop.test/item/1")
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cs := policy.ResolveConstraints(req, &anansi.ProxyEndpoint{ID: "p1", URL: "http://10.0.0.1:8080"}, "")
		if len(cs) == 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	rl, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client:       client,
		Spider:       "int-egress",
		NoInlineWait: true,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	defer rl.Close()

	pool, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         client,
		Spider:         "int-egress",
		DisableRefresh: true,
	})
	if err != nil {
		t.Fatalf("NewProxyPool: %v", err)
	}
	defer pool.Close()

	if err := pool.Add(ctx,
		anansi.ProxyEndpoint{ID: "p1", URL: "http://10.0.0.1:8080"},
		anansi.ProxyEndpoint{ID: "p2", URL: "http://10.0.0.2:8080"},
	); err != nil {
		t.Fatalf("pool.Add: %v", err)
	}

	planner := anansi.NewEgressPlanner(policy, rl, anansi.WithPlannerProxyPool(pool), anansi.WithChoiceK(2))

	// First plan picks one proxy and consumes its 1 rps burst.
	plan1, err := planner.Plan(ctx, req)
	if err != nil || !plan1.Decision.Allowed || plan1.Proxy == nil {
		t.Fatalf("plan1 = (%+v, %v)", plan1, err)
	}

	// Second immediate plan via Power-of-K PeekPacing MUST pick the OTHER proxy!
	plan2, err := planner.Plan(ctx, req)
	if err != nil || !plan2.Decision.Allowed || plan2.Proxy == nil {
		t.Fatalf("plan2 = (%+v, %v)", plan2, err)
	}
	if plan2.Proxy.ID == plan1.Proxy.ID {
		t.Fatalf("Power-of-K failed to choose idle proxy: both chose %q", plan1.Proxy.ID)
	}

	// Acquire slot on plan1; second concurrent acquire on domain (cap=1) must fail saturated.
	rel, err := planner.AcquireSlot(ctx, plan1, 300*time.Millisecond)
	if err != nil {
		t.Fatalf("AcquireSlot: %v", err)
	}
	var sat *anansi.EgressSaturatedError
	if _, err := planner.AcquireSlot(ctx, plan2, 300*time.Millisecond); !errors.As(err, &sat) {
		t.Fatalf("expected EgressSaturatedError on shared domain cap=1, got %v", err)
	}
	if err := rel(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
}

func TestIntegrationBloomExpireLockProxyAPIDLQAndCache(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	// 1. Dual BloomFilter: real COMMAND INFO BF.MADD probe + Detect-Once & Pin.
	bf, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:        client,
		Spider:        "int-bf",
		Mode:          anansi.BloomAuto,
		ExpectedItems: 10000,
		FPRate:        0.001,
	})
	if err != nil {
		t.Fatalf("NewBloomFilter: %v", err)
	}
	defer bf.Close()

	if err := bf.AddBatch(ctx, []string{"fp1:aaa", "fp1:bbb"}); err != nil {
		t.Fatalf("Bloom AddBatch: %v", err)
	}
	hits, err := bf.ContainsBatch(ctx, []string{"fp1:aaa", "fp1:bbb", "fp1:ccc"})
	if err != nil || !hits[0] || !hits[1] || hits[2] {
		t.Fatalf("Bloom ContainsBatch = (%v, %v), want [true true false]", hits, err)
	}

	// 2. ExpireFilter real ZSET sliding window.
	ef, err := aredis.NewExpireFilter(aredis.ExpireFilterConfig{
		Client: client,
		Spider: "int-exp",
		TTL:    200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewExpireFilter: %v", err)
	}
	defer ef.Close()
	if err := ef.AddBatch(ctx, []string{"temp-key"}); err != nil {
		t.Fatalf("ExpireFilter AddBatch: %v", err)
	}
	time.Sleep(260 * time.Millisecond)
	ehits, err := ef.ContainsBatch(ctx, []string{"temp-key"})
	if err != nil || ehits[0] {
		t.Fatalf("expected expired key to be absent on real Redis, got %v err=%v", ehits, err)
	}

	// 3. DistributedLock with real TTL + Watchdog keeping it alive past 1 TTL.
	lock, err := aredis.NewDistributedLock(aredis.LockConfig{Client: client, Spider: "int-lock"})
	if err != nil {
		t.Fatalf("NewDistributedLock: %v", err)
	}
	lease, ok, err := lock.Acquire(ctx, "leader", "n1", 180*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("Acquire: ok=%v err=%v", ok, err)
	}
	stopWD := lock.StartWatchdog(ctx, lease, 180*time.Millisecond, func(err error) {
		t.Errorf("unexpected watchdog loss: %v", err)
	})
	time.Sleep(320 * time.Millisecond)
	// Lock MUST still be held because watchdog renewed it!
	if _, ok2, err := lock.Acquire(ctx, "leader", "n2", 180*time.Millisecond); err != nil || ok2 {
		t.Fatalf("expected lock still held by watchdog, got ok=%v err=%v", ok2, err)
	}
	stopWD()
	if err := lock.Release(ctx, lease); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// 4. ProxyPool leader-locked HTTP API refresher + shared Redis state across 2 instances.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("192.0.2.1:8080\r\n192.0.2.2:8080\r\n"))
	}))
	defer srv.Close()

	pool1, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         client,
		Spider:         "int-px",
		APIURL:         srv.URL,
		DisableRefresh: true,
	})
	if err != nil {
		t.Fatalf("NewProxyPool 1: %v", err)
	}
	defer pool1.Close()
	if _, err := pool1.RefreshFromAPI(ctx); err != nil {
		t.Fatalf("RefreshFromAPI: %v", err)
	}

	pool2, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         client,
		Spider:         "int-px",
		DisableRefresh: true,
	})
	if err != nil {
		t.Fatalf("NewProxyPool 2: %v", err)
	}
	defer pool2.Close()
	if pool2.Len() != 2 {
		t.Fatalf("pool2 should see 2 shared proxies from Redis, got %d", pool2.Len())
	}

	// 5. DeadLetterSink Redis Stream.
	dlq, err := aredis.NewDeadLetterSink(aredis.DeadLetterConfig{Client: client, Spider: "int-dlq"})
	if err != nil {
		t.Fatalf("NewDeadLetterSink: %v", err)
	}
	defer dlq.Close()
	if err := dlq.WriteBatch(ctx, []anansi.DeadLetterRecord{{
		ID:      "dl-1",
		Spider:  "int-dlq",
		Request: anansi.NewRequest("https://dead.test/x"),
		Reason:  "permanent 410",
	}}); err != nil {
		t.Fatalf("DLQ WriteBatch: %v", err)
	}
	dlRecs, err := dlq.ReadBatch(ctx, 10)
	if err != nil || len(dlRecs) != 1 || dlRecs[0].ID != "dl-1" {
		t.Fatalf("DLQ ReadBatch = (%+v, %v)", dlRecs, err)
	}

	// 6. ResponseCacheMiddleware with real Redis TTL expiration.
	cacheMW, err := aredis.ResponseCacheMiddleware(aredis.ResponseCacheConfig{
		Client: client,
		Spider: "int-cache",
		TTL:    200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("ResponseCacheMiddleware: %v", err)
	}
	hitsCount := 0
	fn := anansi.Chain(func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
		hitsCount++
		return &anansi.Response{Request: a.Request, StatusCode: 200, URL: a.Request.URL, Body: []byte("real-redis")}, nil
	}, cacheMW)

	req := anansi.NewRequest("https://cache.test/doc")
	r1, err := fn(ctx, &anansi.Attempt{Request: req, AttemptNum: 1})
	if err != nil || r1.FromCache || hitsCount != 1 {
		t.Fatalf("r1: fromCache=%v hits=%d err=%v", r1.FromCache, hitsCount, err)
	}
	r2, err := fn(ctx, &anansi.Attempt{Request: req, AttemptNum: 1})
	if err != nil || !r2.FromCache || hitsCount != 1 {
		t.Fatalf("r2: fromCache=%v hits=%d err=%v", r2.FromCache, hitsCount, err)
	}
	time.Sleep(260 * time.Millisecond)
	r3, err := fn(ctx, &anansi.Attempt{Request: req, AttemptNum: 1})
	if err != nil || r3.FromCache || hitsCount != 2 {
		t.Fatalf("r3 after TTL expiry: fromCache=%v hits=%d err=%v", r3.FromCache, hitsCount, err)
	}
}

func TestIntegrationRateLimiterTTLPreservation(t *testing.T) {
	client := newRealRedisClient(t)
	clk := newFakeClock(time.Unix(1_750_000_000, 0))
	ctx := context.Background()

	rl, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client:       client,
		Spider:       "int-rlttl",
		NoInlineWait: true,
		ColdKeyTTL:   10 * time.Second,
		Clock:        clk.Now,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	defer rl.Close()

	// 1. Concurrency slot ZSET PEXPIRE must never be shortened by a shorter-TTL slot.
	slotConstraint := anansi.RateConstraint{
		Scope: anansi.ScopeDomain,
		Key:   "slot-ttl.test",
		Rule:  anansi.RateRule{MaxConcurrency: 2},
	}
	slotKey := "{anansi:int-rlttl:rl}:slots:domain:slot-ttl.test"

	relLong, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{slotConstraint}, 2*time.Minute)
	if err != nil {
		t.Fatalf("AcquireSlot 2m: %v", err)
	}
	defer relLong(ctx)

	relShort, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{slotConstraint}, 10*time.Second)
	if err != nil {
		t.Fatalf("AcquireSlot 10s: %v", err)
	}
	defer relShort(ctx)

	slotPTTL, err := client.PTTL(ctx, slotKey).Result()
	if err != nil {
		t.Fatalf("slot PTTL: %v", err)
	}
	if slotPTTL < 2*time.Minute {
		t.Fatalf("real Redis slot PTTL shortened to %v, want >= 2m", slotPTTL)
	}

	// 2. Healthy AIMD Observe must never truncate a long Retry-After cooldown TTL.
	aimdConstraint := anansi.RateConstraint{
		Scope: anansi.ScopeDomain,
		Key:   "aimd-ttl.test",
		Rule: anansi.RateRule{
			Rate:  10,
			Burst: 1,
			Adaptive: anansi.AdaptiveConfig{
				Enabled:      true,
				MinRate:      2,
				MaxRate:      10,
				AdditiveStep: 1,
				Beta:         0.5,
			},
		},
	}
	gcraKey := "{anansi:int-rlttl:rl}:gcra:domain:aimd-ttl.test"

	if err := rl.Observe(ctx, anansi.RateFeedback{
		Constraints: []anansi.RateConstraint{aimdConstraint},
		StatusCode:  429,
		RetryAfter:  3 * time.Minute,
	}); err != nil {
		t.Fatalf("Observe 429: %v", err)
	}
	if err := rl.Observe(ctx, anansi.RateFeedback{
		Constraints: []anansi.RateConstraint{aimdConstraint},
		StatusCode:  200,
	}); err != nil {
		t.Fatalf("Observe 200: %v", err)
	}

	gcraPTTL, err := client.PTTL(ctx, gcraKey).Result()
	if err != nil {
		t.Fatalf("gcra PTTL: %v", err)
	}
	if gcraPTTL < 3*time.Minute {
		t.Fatalf("real Redis GCRA PTTL truncated to %v, want >= 3m", gcraPTTL)
	}

	dec, err := rl.ReservePacing(ctx, []anansi.RateConstraint{aimdConstraint})
	if err != nil {
		t.Fatalf("ReservePacing: %v", err)
	}
	if dec.Allowed || dec.Wait < 2*time.Minute+50*time.Second {
		t.Fatalf("expected ~3m cooldown intact on real Redis, got %+v", dec)
	}
}

func TestIntegrationProxyPoolPruningEvictionAndNoReportHGetAll(t *testing.T) {
	client := newRealRedisClient(t)
	rawClient, ok := client.(*goredis.Client)
	if !ok {
		t.Fatalf("expected *goredis.Client")
	}
	hook := newCmdCountHook()
	rawClient.AddHook(hook)

	clk := newFakeClock(time.Unix(1_750_000_000, 0))
	ctx := context.Background()

	pool, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         rawClient,
		Spider:         "int-pxprune",
		MaxFailedTimes: 2,
		DisableRefresh: true,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewProxyPool: %v", err)
	}
	defer pool.Close()

	poolKey := "{anansi:int-pxprune:proxy}:pool"
	metaKey := "{anansi:int-pxprune:proxy}:meta"
	cdKey := "{anansi:int-pxprune:proxy}:host_cd"
	scoreKey := "{anansi:int-pxprune:proxy}:host_score"

	assertHLen := func(label string, wantPool, wantMeta, wantCD, wantScore int64) {
		t.Helper()
		gotPool, _ := rawClient.HLen(ctx, poolKey).Result()
		gotMeta, _ := rawClient.HLen(ctx, metaKey).Result()
		gotCD, _ := rawClient.HLen(ctx, cdKey).Result()
		gotScore, _ := rawClient.HLen(ctx, scoreKey).Result()
		if gotPool != wantPool || gotMeta != wantMeta || gotCD != wantCD || gotScore != wantScore {
			t.Fatalf("%s: HLEN(pool=%d meta=%d cd=%d score=%d), want (%d %d %d %d)",
				label, gotPool, gotMeta, gotCD, gotScore, wantPool, wantMeta, wantCD, wantScore)
		}
	}

	now := clk.Now()
	p1 := "http://198.51.100.1:8080"
	p2 := "http://198.51.100.2:8080"
	p3 := "http://198.51.100.3:8080"

	if err := pool.Add(ctx,
		anansi.ProxyEndpoint{ID: p1, URL: p1},
		anansi.ProxyEndpoint{ID: p2, URL: p2},
		anansi.ProxyEndpoint{ID: p3, URL: p3, ExpiresAt: now.Add(30 * time.Second)},
	); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// Verify Report issues ZERO HGETALL commands on real Redis.
	hook.Reset()
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: p1, Host: "a.test", Success: false, Cooldown: time.Minute})
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: p2, Host: "a.test", Success: false, Cooldown: time.Minute})
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: p2, Host: "b.test", Success: true})
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: p3, Host: "a.test", Success: false, Cooldown: 2 * time.Minute})
	// 2nd failure on p1 on a different host triggers eviction and cleans up p1|a.test AND p1|b.test.
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: p1, Host: "b.test", Success: false, Cooldown: time.Minute})

	if hgetall := hook.Count("hgetall"); hgetall != 0 {
		t.Fatalf("Report issued %d HGETALL commands on real Redis, want 0", hgetall)
	}
	if pool.Len() != 2 {
		t.Fatalf("expected pool.Len()=2 after p1 eviction, got %d", pool.Len())
	}
	assertHLen("after p1 eviction", 2, 2, 2, 3)

	// Remove p2 -> cleans up all p2 host_cd and host_score entries atomically.
	if err := pool.Remove(ctx, p2); err != nil {
		t.Fatalf("Remove p2: %v", err)
	}
	assertHLen("after Remove p2", 1, 1, 1, 1)

	// Expire p3 and refresh -> atomic Lua prune clears pool, meta, host_cd, host_score to HLEN 0!
	clk.Advance(45 * time.Second)
	if err := pool.RefreshSnapshot(ctx); err != nil {
		t.Fatalf("RefreshSnapshot after p3 expiry: %v", err)
	}
	if pool.Len() != 0 {
		t.Fatalf("expected pool.Len()=0 after p3 expiry, got %d", pool.Len())
	}
	assertHLen("after p3 expiry", 0, 0, 0, 0)
}

func TestIntegrationAccountPoolFullLifecycleAndClusterSlot(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	// Start at 2026-05-10 08:30:00 UTC.
	clk := newFakeClock(time.Date(2026, 5, 10, 8, 30, 0, 0, time.UTC))

	var reloginCalls atomic.Int32
	pool1, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client:              client,
		Spider:              "int-accounts",
		Clock:               clk.Now,
		Location:            time.UTC,
		DefaultExclusiveTTL: 5 * time.Second,
		JitterFunc:          func(d time.Duration) time.Duration { return d / 2 },
		ReloginFunc: func(_ context.Context, acct anansi.Account) (anansi.Account, error) {
			reloginCalls.Add(1)
			acct.Cookies = []*http.Cookie{{Name: "session", Value: "refreshed-jwt"}}
			acct.Headers = http.Header{"X-Session": []string{"fresh-2"}}
			return acct, nil
		},
	})
	if err != nil {
		t.Fatalf("NewAccountPool 1: %v", err)
	}
	defer pool1.Close()

	// Second independent pool instance sharing the exact same real Redis state.
	pool2, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client:              client,
		Spider:              "int-accounts",
		Clock:               clk.Now,
		Location:            time.UTC,
		DefaultExclusiveTTL: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewAccountPool 2: %v", err)
	}
	defer pool2.Close()

	if err := pool1.Add(ctx,
		anansi.Account{
			ID:           "day-1",
			Cookies:      []*http.Cookie{{Name: "session", Value: "old-jwt"}},
			MaxDailyUses: 2,
			WorkHours:    [2]int{9, 17},
			ExclusiveTTL: 5 * time.Second,
		},
		anansi.Account{
			ID:           "night-1",
			WorkHours:    [2]int{22, 6},
			ExclusiveTTL: 5 * time.Second,
		},
	); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// 1. Daytime + overnight WorkHours check at 08:30 UTC: both outside work hours -> RetryAfter = 30m (day-1 opens at 09:00).
	_, err = pool1.Acquire(ctx, "shop.test")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected WorkHours rejection at 08:30, got %v", err)
	}
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 30*time.Minute {
		t.Fatalf("expected RetryAfter=30m at 08:30, got (%v, %v)", wait, ok)
	}

	// Advance to 09:00 UTC -> day-1 becomes eligible!
	clk.Advance(30 * time.Minute)
	l1, err := pool1.Acquire(ctx, "shop.test")
	if err != nil || l1.Account.ID != "day-1" {
		t.Fatalf("Acquire day-1 at 09:00: lease=%+v err=%v", l1, err)
	}

	// 2. Exclusive TTL leasing across pool1 and pool2 + stale fencing token rejection!
	if _, err := pool2.Acquire(ctx, "shop.test"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("pool2 must not acquire day-1 while leased by pool1, got %v", err)
	}
	stale := l1
	stale.Token = "0"
	if err := pool2.Release(ctx, stale); err != nil {
		t.Fatalf("stale Release err: %v", err)
	}
	if _, err := pool2.Acquire(ctx, "shop.test"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("stale token must not release lease")
	}

	// 3. Expired lease reclamation without Release (uses daily use #2 of 2).
	clk.Advance(6 * time.Second)
	l2, err := pool2.Acquire(ctx, "shop.test")
	if err != nil || l2.Account.ID != "day-1" || l2.Token == l1.Token {
		t.Fatalf("expected reclaimed day-1 with new token, got %+v err=%v", l2, err)
	}
	// Old l1 token must not release l2!
	_ = pool1.Release(ctx, l1)
	if _, err := pool1.Acquire(ctx, "shop.test"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("old l1 token must not release l2")
	}
	if err := pool2.Release(ctx, l2); err != nil {
		t.Fatalf("Release l2: %v", err)
	}

	// 4. Daily quota limit reached (2/2 used) -> blocked until midnight!
	if _, err := pool1.Acquire(ctx, "shop.test"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected daily limit block for day-1, got %v", err)
	}

	// 5. Advance to 23:00 UTC -> overnight night-1 [22, 6) becomes active!
	clk.Advance(14 * time.Hour)
	nl, err := pool1.Acquire(ctx, "shop.test")
	if err != nil || nl.Account.ID != "night-1" {
		t.Fatalf("expected night-1 active at 23:00, got %+v err=%v", nl, err)
	}
	// Ban night-1 permanently.
	if err := pool1.Report(ctx, anansi.AccountOutcome{AccountID: "night-1", Ban: true}); err != nil {
		t.Fatalf("Report ban night-1: %v", err)
	}

	// 6. Calendar-day rollover to next day 10:00 UTC -> day-1 daily quota resets!
	clk.Advance(11 * time.Hour)
	l3, err := pool1.Acquire(ctx, "shop.test")
	if err != nil || l3.Account.ID != "day-1" {
		t.Fatalf("expected day-1 quota reset after rollover, got %+v err=%v", l3, err)
	}
	// Apply 60s cooldown then shorter 10s cooldown (monotonic check), release, then trigger ReloginFunc!
	if err := pool1.Report(ctx, anansi.AccountOutcome{AccountID: "day-1", Host: "shop.test", Cooldown: 60 * time.Second}); err != nil {
		t.Fatalf("Report 60s cooldown: %v", err)
	}
	if err := pool1.Report(ctx, anansi.AccountOutcome{AccountID: "day-1", Host: "shop.test", Cooldown: 10 * time.Second}); err != nil {
		t.Fatalf("Report 10s cooldown: %v", err)
	}
	_ = pool1.Release(ctx, l3)
	if _, err := pool1.Acquire(ctx, "shop.test"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected day-1 in cooldown, got %v", err)
	} else if wait, ok := anansi.RetryAfter(err); !ok || wait != 60*time.Second {
		t.Fatalf("monotonic cooldown on real Redis = (%v, %v), want 60s", wait, ok)
	}

	// Trigger ReloginFunc on pool1 -> persists refreshed cookies/headers & clears cooldown -> pool2 sees refreshed session immediately!
	if err := pool1.Report(ctx, anansi.AccountOutcome{
		AccountID:   "day-1",
		Host:        "shop.test",
		StatusCode:  http.StatusUnauthorized,
		NeedRelogin: true,
	}); err != nil {
		t.Fatalf("Report relogin: %v", err)
	}
	if reloginCalls.Load() != 1 {
		t.Fatalf("expected 1 relogin call, got %d", reloginCalls.Load())
	}

	l4, err := pool2.Acquire(ctx, "shop.test")
	if err != nil {
		t.Fatalf("pool2 Acquire after relogin: %v", err)
	}
	if len(l4.Account.Cookies) != 1 || l4.Account.Cookies[0].Value != "refreshed-jwt" || l4.Account.Headers.Get("X-Session") != "fresh-2" {
		t.Fatalf("pool2 did not observe refreshed credentials: %+v", l4.Account)
	}
	_ = pool2.Release(ctx, l4)

	// 7. Redis Cluster single-slot check: verify all keys share exact Hash Tag
	// and compute identical Redis Cluster CRC16 slot (zero CROSSSLOT guarantee!).
	allKeys, err := client.Keys(ctx, "{anansi:int-accounts:accounts}:*").Result()
	if err != nil || len(allKeys) < 4 {
		t.Fatalf("expected account pool keys, got %v err=%v", allKeys, err)
	}
	wantSlot := redisClusterKeySlot(allKeys[0])
	for _, k := range allKeys {
		if !strings.HasPrefix(k, "{anansi:int-accounts:accounts}:") {
			t.Fatalf("key %q missing single-slot Hash Tag", k)
		}
		if slot := redisClusterKeySlot(k); slot != wantSlot {
			t.Fatalf("CROSSSLOT detected: %q slot=%d != %q slot=%d", k, slot, allKeys[0], wantSlot)
		}
	}
}

// redisClusterKeySlot implements Redis Cluster's exact HASH_SLOT(key) = CRC16(hashTag) % 16384.
func redisClusterKeySlot(key string) uint16 {
	s := key
	if start := strings.IndexByte(key, '{'); start >= 0 {
		if end := strings.IndexByte(key[start+1:], '}'); end > 0 {
			s = key[start+1 : start+1+end]
		}
	}
	var crc uint16
	for i := range len(s) {
		crc ^= uint16(s[i]) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = (crc << 1) ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc & 0x3FFF
}

type exceptionReplaceSpider struct {
	seedURL     string
	fallbackURL string
	gotURL      atomic.Value
	gotHeader   atomic.Value
	gotMeta     atomic.Value
	metaKey     anansi.MetaKey[string]
}

func (s *exceptionReplaceSpider) Name() string { return "int-nack-replace" }

func (s *exceptionReplaceSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		yield(anansi.NewRequest(s.seedURL, anansi.WithBucketKey("primary-bucket")), nil)
	}
}

func (s *exceptionReplaceSpider) Register(r *anansi.Router) {
	r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
		if resp.StatusCode >= http.StatusInternalServerError {
			return fmt.Errorf("upstream HTTP %d", resp.StatusCode)
		}
		s.gotURL.Store(resp.Request.URL)
		s.gotHeader.Store(resp.Request.Headers.Get("X-Retry-Fallback"))
		if v, ok := resp.Request.Meta(s.metaKey); ok {
			s.gotMeta.Store(v)
		}
		return nil
	})
}

func (s *exceptionReplaceSpider) OnException(_ context.Context, _ *anansi.Request, _ *anansi.Response, err error) (*anansi.Request, error) {
	repl := anansi.NewRequest(s.fallbackURL,
		anansi.WithBucketKey("fallback-bucket-cross-shard"),
		anansi.WithHeader("X-Retry-Fallback", "yes"),
	)
	_ = repl.SetMeta(s.metaKey, "from-on-exception")
	return repl, err
}

func TestIntegrationFrontierNackRetryReplacementAndExceptionHandler(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	// Part 1: Direct Frontier.NackBatch same-shard (1 shard) and cross-shard (8 shards) on real Redis.
	for _, shards := range []int{1, 8} {
		t.Run(fmt.Sprintf("direct-shards-%d", shards), func(t *testing.T) {
			clk := newFakeClock(time.Unix(1_760_000_000, 0))
			f, err := aredis.NewFrontier(aredis.FrontierConfig{
				Client: client,
				Spider: fmt.Sprintf("int-nack-rep-%d", shards),
				Shards: shards,
				Clock:  clk.Now,
			})
			if err != nil {
				t.Fatalf("NewFrontier: %v", err)
			}
			defer f.Close()

			origURL := "https://origin.test/a"
			fallbackURL := "https://mirror-7.test/b"
			orig := anansi.NewRequest(origURL)
			if err := f.PushBatch(ctx, []*anansi.Request{orig}); err != nil {
				t.Fatalf("PushBatch: %v", err)
			}

			leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
			if err != nil || len(leases) != 1 {
				t.Fatalf("PopBatch 1: len=%d err=%v", len(leases), err)
			}
			lease := leases[0]

			metaKey := anansi.NewMetaKey[string]("k")
			repl := anansi.NewRequest(fallbackURL,
				anansi.WithHeader("X-Mirrored", "true"),
				anansi.WithBody(bytes.Repeat([]byte("redis-gzip-replace-"), 300)),
			)
			_ = repl.SetMeta(metaKey, "v-replaced")
			lease.Request = repl

			if err := f.NackBatch(ctx, []anansi.NackDecision{{
				Lease:  lease,
				Action: anansi.NackRetry,
				Delay:  time.Second,
			}}); err != nil {
				t.Fatalf("NackBatch retry: %v", err)
			}

			clk.Advance(2 * time.Second)
			popped, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
			if err != nil || len(popped) != 1 {
				t.Fatalf("PopBatch 2: len=%d err=%v", len(popped), err)
			}
			got := popped[0]
			if got.ID != orig.ID || got.Request.URL != fallbackURL || got.Request.Headers.Get("X-Mirrored") != "true" {
				t.Fatalf("unexpected replaced request: id=%q url=%q hdr=%q", got.ID, got.Request.URL, got.Request.Headers.Get("X-Mirrored"))
			}
			if v, ok := got.Request.Meta(metaKey); !ok || v != "v-replaced" {
				t.Fatalf("meta lost on real Redis: (%q, %v)", v, ok)
			}
			if !bytes.Equal(got.Request.Body, repl.Body) {
				t.Fatalf("gzipped replacement body mismatch")
			}
			if got.Failures != 1 || got.Deliveries != 2 {
				t.Fatalf("counters = (%d, %d), want (1, 2)", got.Failures, got.Deliveries)
			}
			if err := f.AckBatch(ctx, popped); err != nil {
				t.Fatalf("AckBatch: %v", err)
			}
		})
	}

	// Part 2: Full Engine + ExceptionHandler.OnException with sharded Redis Frontier on real Redis.
	var primaryHits, fallbackHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fail":
			primaryHits.Add(1)
			http.Error(w, "upstream 503", http.StatusServiceUnavailable)
		case "/ok":
			fallbackHits.Add(1)
			if !strings.EqualFold(r.Header.Get("X-Retry-Fallback"), "yes") {
				http.Error(w, "missing header", http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("fallback-ok"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "int-eng-nack-replace",
		Shards: 4,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	spider := &exceptionReplaceSpider{
		seedURL:     srv.URL + "/fail",
		fallbackURL: srv.URL + "/ok",
		metaKey:     anansi.NewMetaKey[string]("trace"),
	}

	eng := anansi.NewEngine(
		anansi.WithFrontier(f),
		anansi.WithConcurrency(2),
		anansi.WithDefaultMaxRetries(2),
		anansi.WithRetryBackoff(10*time.Millisecond),
		anansi.WithPollInterval(10*time.Millisecond),
	)
	runCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := eng.Run(runCtx, spider); err != nil {
		t.Fatalf("Engine.Run: %v", err)
	}

	if primaryHits.Load() != 1 || fallbackHits.Load() != 1 {
		t.Fatalf("hits = (primary=%d fallback=%d), want (1, 1)", primaryHits.Load(), fallbackHits.Load())
	}
	if got, _ := spider.gotURL.Load().(string); got != srv.URL+"/ok" {
		t.Fatalf("spider handled URL = %q, want %q", got, srv.URL+"/ok")
	}
	if got, _ := spider.gotHeader.Load().(string); got != "yes" {
		t.Fatalf("spider handled header = %q, want yes", got)
	}
	if got, _ := spider.gotMeta.Load().(string); got != "from-on-exception" {
		t.Fatalf("spider handled meta = %q, want from-on-exception", got)
	}
}
