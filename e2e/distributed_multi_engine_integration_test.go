//go:build integration

package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	"github.com/ShellMonster/anansi-spider/ext/selector"
	"github.com/ShellMonster/anansi-spider/testkit"
)

// TestE2EDistributedMultiEngine_TwoEnginesSharedRedisFullStack runs two
// concurrent Engine instances sharing ONE live ephemeral Redis Frontier (4 shards),
// RateLimiter, BloomFilter (BloomAuto), AccountPool, and ProxyPool across a
// multi-host target site, verifying exact deduplicated item convergence and
// zero goroutine leaks.
func TestE2EDistributedMultiEngine_TwoEnginesSharedRedisFullStack(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	redisClient, closeRedis := startEphemeralRedis(t)

	var (
		hitsMu   sync.Mutex
		pageHits = make(map[string]int)
	)
	recordHit := func(key string) {
		hitsMu.Lock()
		pageHits[key]++
		hitsMu.Unlock()
	}

	// Host A (127.0.0.1) and Host B (localhost) form a multi-host site with
	// 12 unique articles (6 per host) plus overlapping cross-links to exercise
	// shared cross-engine BloomFilter deduplication.
	var hostBURL string
	hostASrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		switch {
		case r.URL.Path == "/index":
			var sb strings.Builder
			sb.WriteString("<html><body>")
			for i := 1; i <= 6; i++ {
				fmt.Fprintf(&sb, `<a href="/article/a-%d">A%d</a>`, i, i)
			}
			// Cross-link to Host B articles 1 & 2 (overlap with Host B index).
			fmt.Fprintf(&sb, `<a href="%s/article/b-1">B1</a><a href="%s/article/b-2">B2</a>`, hostBURL, hostBURL)
			sb.WriteString("</body></html>")
			_, _ = io.WriteString(w, sb.String())
		case strings.HasPrefix(r.URL.Path, "/article/"):
			id := strings.TrimPrefix(r.URL.Path, "/article/")
			recordHit(id)
			fmt.Fprintf(w, "<html><body><h1>Title-%s</h1></body></html>", id)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(hostASrv.Close)

	hostBSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		switch {
		case r.URL.Path == "/index":
			var sb strings.Builder
			sb.WriteString("<html><body>")
			for i := 1; i <= 6; i++ {
				fmt.Fprintf(&sb, `<a href="/article/b-%d">B%d</a>`, i, i)
			}
			// Cross-link to Host A articles 1 & 2 (overlap with Host A index).
			fmt.Fprintf(&sb, `<a href="%s/article/a-1">A1</a><a href="%s/article/a-2">A2</a>`, hostASrv.URL, hostASrv.URL)
			sb.WriteString("</body></html>")
			_, _ = io.WriteString(w, sb.String())
		case strings.HasPrefix(r.URL.Path, "/article/"):
			id := strings.TrimPrefix(r.URL.Path, "/article/")
			recordHit(id)
			fmt.Fprintf(w, "<html><body><h1>Title-%s</h1></body></html>", id)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(hostBSrv.Close)
	hostBURL = strings.Replace(hostBSrv.URL, "127.0.0.1", "localhost", 1)

	forwardProxy := startEphemeralForwardProxy(t, "", "")

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	spiderName := fmt.Sprintf("e2e-multi-eng-%d", time.Now().UnixNano())

	sharedFrontier, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: redisClient,
		Spider: spiderName,
		Shards: 4,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	t.Cleanup(func() { _ = sharedFrontier.Close() })

	sharedRL, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client:        redisClient,
		Spider:        spiderName,
		MaxInlineWait: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	t.Cleanup(func() { _ = sharedRL.Close() })

	sharedBloom, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:        redisClient,
		Spider:        spiderName,
		Mode:          anansi.BloomAuto,
		ExpectedItems: 10_000,
		FPRate:        0.001,
	})
	if err != nil {
		t.Fatalf("NewBloomFilter: %v", err)
	}
	t.Cleanup(func() { _ = sharedBloom.Close() })

	sharedProxies, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         redisClient,
		Spider:         spiderName,
		DisableRefresh: true,
	})
	if err != nil {
		t.Fatalf("NewProxyPool: %v", err)
	}
	t.Cleanup(func() { _ = sharedProxies.Close() })
	if err := sharedProxies.Add(ctx, anansi.ProxyEndpoint{
		ID:  "shared-proxy-1",
		URL: forwardProxy.URL(),
	}); err != nil {
		t.Fatalf("ProxyPool.Add: %v", err)
	}

	sharedAccounts, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client: redisClient,
		Spider: spiderName,
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	t.Cleanup(func() { _ = sharedAccounts.Close() })
	if err := sharedAccounts.Add(ctx,
		anansi.Account{ID: "shared-acct-1", ExclusiveTTL: 10 * time.Second, Headers: http.Header{"X-Multi-Acct": {"a1"}}},
		anansi.Account{ID: "shared-acct-2", ExclusiveTTL: 10 * time.Second, Headers: http.Header{"X-Multi-Acct": {"a2"}}},
		anansi.Account{ID: "shared-acct-3", ExclusiveTTL: 10 * time.Second, Headers: http.Header{"X-Multi-Acct": {"a3"}}},
		anansi.Account{ID: "shared-acct-4", ExclusiveTTL: 10 * time.Second, Headers: http.Header{"X-Multi-Acct": {"a4"}}},
	); err != nil {
		t.Fatalf("AccountPool.Add: %v", err)
	}

	// Pre-seed both host index URLs into the shared Redis Frontier before starting both engines.
	if err := sharedFrontier.PushBatch(ctx, []*anansi.Request{
		anansi.NewRequest(hostASrv.URL+"/index", anansi.WithHandler("index"), anansi.WithBucketKey("host-a")),
		anansi.NewRequest(hostBURL+"/index", anansi.WithHandler("index"), anansi.WithBucketKey("host-b")),
	}); err != nil {
		t.Fatalf("PushBatch seeds: %v", err)
	}

	sharedPipe := newUpsertMemoryPipeline()

	policy := anansi.NewPolicyRegistry().DefaultRule(anansi.RateRule{
		Rate:           100,
		Burst:          20,
		MaxConcurrency: 4,
	})
	plannerA := anansi.NewEgressPlanner(policy, sharedRL, anansi.WithPlannerProxyPool(sharedProxies))
	plannerB := anansi.NewEgressPlanner(policy, sharedRL, anansi.WithPlannerProxyPool(sharedProxies))

	dlA := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
	t.Cleanup(func() { _ = dlA.Close() })
	dlB := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
	t.Cleanup(func() { _ = dlB.Close() })

	var handledA, handledB atomic.Int32
	mkSpider := func(counter *atomic.Int32) *e2eFuncSpider {
		return &e2eFuncSpider{
			name: spiderName,
			register: func(r *anansi.Router) {
				r.Handle("index", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					counter.Add(1)
					doc := selector.New(resp, selector.WithMakeAbsoluteLinks(true))
					for _, link := range doc.CSS("a").Links() {
						if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("article"))); err != nil {
							return err
						}
					}
					return nil
				})
				r.Handle("article", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					counter.Add(1)
					doc := selector.New(resp)
					title := doc.CSS("h1").First()
					id := strings.TrimPrefix(title, "Title-")
					return scope.EmitItem(chaosArticleItem{ID: id, Title: title})
				})
			},
		}
	}

	mkEngine := func(dl anansi.Downloader, planner *anansi.EgressPlanner) *anansi.Engine {
		eng := anansi.NewEngine(
			anansi.WithConcurrency(2),
			anansi.WithKeepAlive(true),
			anansi.WithFrontier(sharedFrontier),
			anansi.WithFilter(sharedBloom),
			anansi.WithDownloader(dl),
			anansi.WithEgressPlanner(planner),
			anansi.WithAccountPool(sharedAccounts),
			anansi.WithPipeline(sharedPipe),
			anansi.WithItemBatchSize(2),
			anansi.WithItemFlushInterval(20*time.Millisecond),
			anansi.WithRequestBatchSize(4),
			anansi.WithRequestFlushInterval(20*time.Millisecond),
			anansi.WithLeaseTTL(5*time.Second),
			anansi.WithPollInterval(15*time.Millisecond),
			anansi.WithShutdownTimeout(3*time.Second),
		)
		t.Cleanup(func() { _ = eng.Close() })
		return eng
	}

	engA := mkEngine(dlA, plannerA)
	engB := mkEngine(dlB, plannerB)

	errCh := make(chan error, 2)
	go func() { errCh <- engA.Run(ctx, mkSpider(&handledA)) }()
	go func() { errCh <- engB.Run(ctx, mkSpider(&handledB)) }()

	// Poll until all 12 unique articles are persisted AND shared Redis Frontier is drained.
	deadline := time.Now().Add(15 * time.Second)
	for {
		rows := sharedPipe.Snapshot()
		st, stErr := sharedFrontier.Stats(ctx)
		if stErr == nil && len(rows) == 12 && st.Ready == 0 && st.InFlight == 0 {
			break
		}
		if time.Now().After(deadline) {
			engA.Stop()
			engB.Stop()
			t.Fatalf("multi-engine crawl did not converge in time: rows=%d stats=%+v err=%v", len(rows), st, stErr)
		}
		time.Sleep(25 * time.Millisecond)
	}

	engA.Stop()
	engB.Stop()
	for range 2 {
		if runErr := <-errCh; runErr != nil {
			t.Fatalf("Engine.Run error on shutdown: %v", runErr)
		}
	}

	rows := sharedPipe.Snapshot()
	if len(rows) != 12 {
		t.Fatalf("expected 12 deduplicated items, got %d: %+v", len(rows), rows)
	}
	for _, prefix := range []string{"a", "b"} {
		for i := 1; i <= 6; i++ {
			id := fmt.Sprintf("%s-%d", prefix, i)
			if rows[id] != "Title-"+id {
				t.Fatalf("row[%s] = %q, want Title-%s", id, rows[id], id)
			}
		}
	}
	if forwardProxy.TotalRequests() < 12 {
		t.Fatalf("expected >=12 proxied requests across both engines, got %d", forwardProxy.TotalRequests())
	}

	// Clean teardown before goroutine leak check.
	_ = engA.Close()
	_ = engB.Close()
	_ = dlA.Close()
	_ = dlB.Close()
	_ = sharedAccounts.Close()
	_ = sharedProxies.Close()
	_ = sharedBloom.Close()
	_ = sharedRL.Close()
	_ = sharedFrontier.Close()
	forwardProxy.Close()
	hostBSrv.Close()
	hostASrv.Close()
	closeRedis()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// TestE2EDistributedMultiEngine_WorkerCrashZombieFencingAndAccountRotation tests:
// 1. Worker A pops a lease and stalls past LeaseTTL; Worker B reclaims & finishes
//    the URL (Ack + BloomFilter); revived zombie Worker A gets ErrLeaseLost on
//    AckBatch and NackBatch without corrupting Frontier or BloomFilter.
// 2. Live Redis AccountPool relogin failure exponential backoff (5s -> 10s) is
//    cleared immediately by manual Add credential rotation.
func TestE2EDistributedMultiEngine_WorkerCrashZombieFencingAndAccountRotation(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	redisClient, closeRedis := startEphemeralRedis(t)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var (
		clkMu sync.Mutex
		now   = time.Unix(1_770_000_000, 0).UTC()
	)
	clock := func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clkMu.Lock()
		now = now.Add(d)
		clkMu.Unlock()
	}

	spiderName := fmt.Sprintf("e2e-zombie-%d", time.Now().UnixNano())

	// --- Part A: Worker crash & zombie fencing ---
	frontier, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: redisClient,
		Spider: spiderName,
		Shards: 4,
		Clock:  clock,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	t.Cleanup(func() { _ = frontier.Close() })

	bloom, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:        redisClient,
		Spider:        spiderName,
		Mode:          anansi.BloomAuto,
		ExpectedItems: 1000,
		FPRate:        0.001,
	})
	if err != nil {
		t.Fatalf("NewBloomFilter: %v", err)
	}
	t.Cleanup(func() { _ = bloom.Close() })

	req := anansi.NewRequest("https://zombie.example/target/1", anansi.WithBucketKey("zombie.example"))
	fp, err := req.Fingerprint()
	if err != nil {
		t.Fatalf("Fingerprint: %v", err)
	}
	if err := frontier.PushBatch(ctx, []*anansi.Request{req}); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}

	// Worker A pops the lease and stalls past LeaseTTL (5s).
	leasesA, err := frontier.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clock()})
	if err != nil || len(leasesA) != 1 {
		t.Fatalf("Worker A PopBatch: len=%d err=%v", len(leasesA), err)
	}
	advance(6 * time.Second)

	// Worker B reclaims the expired lease with a fresh fencing token.
	leasesB, err := frontier.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clock()})
	if err != nil || len(leasesB) != 1 {
		t.Fatalf("Worker B reclaim PopBatch: len=%d err=%v", len(leasesB), err)
	}
	if leasesB[0].Token == leasesA[0].Token {
		t.Fatalf("reclaimed lease reused Worker A token %q", leasesA[0].Token)
	}

	// Worker B completes the URL: AckBatch succeeds and BloomFilter records fp post-Ack.
	if err := frontier.AckBatch(ctx, leasesB); err != nil {
		t.Fatalf("Worker B AckBatch: %v", err)
	}
	if err := bloom.AddBatch(ctx, []string{fp}); err != nil {
		t.Fatalf("BloomFilter.AddBatch: %v", err)
	}

	// Revived zombie Worker A tries AckBatch, NackRetry, NackDefer, and NackDeadLetter -> ALL MUST fail with ErrLeaseLost!
	if err := frontier.AckBatch(ctx, leasesA); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("zombie Worker A AckBatch = %v, want ErrLeaseLost", err)
	}
	for _, action := range []anansi.NackAction{anansi.NackRetry, anansi.NackDefer, anansi.NackDeadLetter} {
		if err := frontier.NackBatch(ctx, []anansi.NackDecision{{Lease: leasesA[0], Action: action}}); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("zombie Worker A NackBatch(%v) = %v, want ErrLeaseLost", action, err)
		}
	}

	// Verify Frontier stays completely drained and BloomFilter intact.
	st, err := frontier.Stats(ctx)
	if err != nil || st.Ready != 0 || st.InFlight != 0 {
		t.Fatalf("zombie Worker A corrupted Frontier stats: %+v err=%v", st, err)
	}
	seen, err := bloom.ContainsBatch(ctx, []string{fp})
	if err != nil || !seen[0] {
		t.Fatalf("BloomFilter corrupted after zombie operations: seen=%v err=%v", seen, err)
	}

	// --- Part B: Live Redis AccountPool relogin backoff -> manual Add credential rotation ---
	var reloginFails atomic.Int32
	acctPool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client: redisClient,
		Spider: spiderName,
		Clock:  clock,
		ReloginFunc: func(_ context.Context, _ anansi.Account) (anansi.Account, error) {
			n := reloginFails.Add(1)
			return anansi.Account{}, fmt.Errorf("redis idp unavailable #%d", n)
		},
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	t.Cleanup(func() { _ = acctPool.Close() })

	if err := acctPool.Add(ctx, anansi.Account{
		ID:      "rot-acct-1",
		Cookies: []*http.Cookie{{Name: "sid", Value: "expired-token"}},
	}); err != nil {
		t.Fatalf("AccountPool.Add(initial): %v", err)
	}

	// Mark account needing relogin -> Report invokes ReloginFunc synchronously; failure #1 applies 5s backoff.
	err = acctPool.Report(ctx, anansi.AccountOutcome{
		AccountID:   "rot-acct-1",
		Host:        "api.example.com",
		StatusCode:  http.StatusUnauthorized,
		NeedRelogin: true,
	})
	if err == nil || !strings.Contains(err.Error(), "redis idp unavailable #1") {
		t.Fatalf("AccountPool.Report(NeedRelogin #1) err = %v, want redis idp unavailable #1", err)
	}
	_, err = acctPool.Acquire(ctx, "api.example.com")
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 5*time.Second {
		t.Fatalf("relogin backoff #1 RetryAfter = (%v, %v), want (5s, true)", wait, ok)
	}

	// Advance 5s -> failure #2 doubles backoff to 10s!
	advance(5 * time.Second)
	err = acctPool.Report(ctx, anansi.AccountOutcome{
		AccountID:   "rot-acct-1",
		Host:        "api.example.com",
		StatusCode:  http.StatusUnauthorized,
		NeedRelogin: true,
	})
	if err == nil || !strings.Contains(err.Error(), "redis idp unavailable #2") {
		t.Fatalf("AccountPool.Report(NeedRelogin #2) err = %v, want redis idp unavailable #2", err)
	}
	_, err = acctPool.Acquire(ctx, "api.example.com")
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 10*time.Second {
		t.Fatalf("relogin backoff #2 RetryAfter = (%v, %v), want (10s, true)", wait, ok)
	}
	if reloginFails.Load() != 2 {
		t.Fatalf("expected 2 relogin failure calls, got %d", reloginFails.Load())
	}

	// Manual Add credential rotation immediately clears needsRelogin + backoff WITHOUT waiting 10s!
	if err := acctPool.Add(ctx, anansi.Account{
		ID:      "rot-acct-1",
		Cookies: []*http.Cookie{{Name: "sid", Value: "fresh-rotated-token"}},
	}); err != nil {
		t.Fatalf("AccountPool.Add(rotate): %v", err)
	}
	lease, err := acctPool.Acquire(ctx, "api.example.com")
	if err != nil {
		t.Fatalf("Acquire after manual credential rotation failed: %v", err)
	}
	if len(lease.Account.Cookies) != 1 || lease.Account.Cookies[0].Value != "fresh-rotated-token" {
		t.Fatalf("expected fresh-rotated-token cookie, got %+v", lease.Account.Cookies)
	}
	_ = acctPool.Release(ctx, lease)

	_ = acctPool.Close()
	_ = bloom.Close()
	_ = frontier.Close()
	closeRedis()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}
