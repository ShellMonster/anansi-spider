package redis_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

type cmdCountHook struct {
	mu     sync.Mutex
	counts map[string]int
}

func newCmdCountHook() *cmdCountHook {
	return &cmdCountHook{counts: make(map[string]int)}
}

func (h *cmdCountHook) record(name string) {
	h.mu.Lock()
	h.counts[strings.ToLower(name)]++
	h.mu.Unlock()
}

func (h *cmdCountHook) Reset() {
	h.mu.Lock()
	clear(h.counts)
	h.mu.Unlock()
}

func (h *cmdCountHook) Count(name string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.counts[strings.ToLower(name)]
}

func (h *cmdCountHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }

func (h *cmdCountHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		h.record(cmd.Name())
		return next(ctx, cmd)
	}
}

func (h *cmdCountHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []goredis.Cmder) error {
		for _, c := range cmds {
			h.record(c.Name())
		}
		return next(ctx, cmds)
	}
}

func TestDistributedLockFencingAndWatchdog(t *testing.T) {
	mr, client := newTestMiniRedis(t)
	ctx := context.Background()

	lock, err := aredis.NewDistributedLock(aredis.LockConfig{
		Client: client,
		Spider: "ctrl",
	})
	if err != nil {
		t.Fatalf("NewDistributedLock: %v", err)
	}

	// Owner A acquires lock.
	leaseA, ok, err := lock.Acquire(ctx, "batch-advance", "worker-a", 500*time.Millisecond)
	if err != nil || !ok || leaseA.Token == "" {
		t.Fatalf("Acquire A = (%+v, %v, %v)", leaseA, ok, err)
	}

	// Owner B cannot acquire while held.
	if _, okB, err := lock.Acquire(ctx, "batch-advance", "worker-b", 500*time.Millisecond); err != nil || okB {
		t.Fatalf("Acquire B while held = (%v, %v), want (false, nil)", okB, err)
	}

	// Wrong token rejected on Renew and Release without touching A's lock.
	fakeLease := leaseA
	fakeLease.Token = "stale-token"
	if _, err := lock.Renew(ctx, fakeLease, 500*time.Millisecond); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("Renew stale = %v, want ErrLeaseLost", err)
	}
	if err := lock.Release(ctx, fakeLease); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("Release stale = %v, want ErrLeaseLost", err)
	}

	// Valid Renew succeeds.
	leaseA, err = lock.Renew(ctx, leaseA, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("Renew valid: %v", err)
	}

	// Watchdog notifies onLost if key is externally removed/stolen.
	lostCh := make(chan error, 1)
	stop := lock.StartWatchdog(ctx, leaseA, 60*time.Millisecond, func(err error) {
		select {
		case lostCh <- err:
		default:
		}
	})
	// Let at least one renewal succeed, then externally delete the key to trigger loss.
	time.Sleep(45 * time.Millisecond)
	mr.Del("{anansi:ctrl:lock}:batch-advance")
	select {
	case err := <-lostCh:
		if !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("watchdog onLost = %v, want ErrLeaseLost", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watchdog onLost callback")
	}
	stop()

	// Fresh acquire + Release frees the lock cleanly.
	leaseB, ok, err := lock.Acquire(ctx, "batch-advance", "worker-b", time.Second)
	if err != nil || !ok {
		t.Fatalf("Acquire B after delete: ok=%v err=%v", ok, err)
	}
	if err := lock.Release(ctx, leaseB); err != nil {
		t.Fatalf("Release B: %v", err)
	}
	// Second release returns ErrLeaseLost.
	if err := lock.Release(ctx, leaseB); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("second Release B = %v, want ErrLeaseLost", err)
	}
}

func TestProxyPoolLocalSnapshotCooldownEvictionAndAPIRefresher(t *testing.T) {
	mr, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	ctx := context.Background()

	var apiHits atomic.Int64
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiHits.Add(1)
		_, _ = w.Write([]byte("10.0.0.1:8080\r\nhttp://10.0.0.2:8080\r\n# comment\r\n\r\n"))
	}))
	defer apiSrv.Close()

	pool, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:          client,
		Spider:          "px",
		MaxFailedTimes:  2,
		DisableRefresh:  true,
		Clock:           clk.Now,
		APIURL:          apiSrv.URL,
		APIRefreshInterval: time.Hour, // manually trigger RefreshFromAPI below
		DefaultProxyTTL: 10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("NewProxyPool: %v", err)
	}
	defer pool.Close()

	// Leader-locked API refresh pulls both proxies in feapder \r\n format.
	ran, err := pool.RefreshFromAPI(ctx)
	if err != nil || !ran {
		t.Fatalf("RefreshFromAPI = (%v, %v), want (true, nil)", ran, err)
	}
	if pool.Len() != 2 || apiHits.Load() != 1 {
		t.Fatalf("pool.Len=%d apiHits=%d, want 2 and 1", pool.Len(), apiHits.Load())
	}

	// Verify tag_proxy per-host cooldown: cool down proxy 1 on host "a.com" only.
	p1 := "http://10.0.0.1:8080"
	p2 := "http://10.0.0.2:8080"
	pool.Report(ctx, anansi.ProxyOutcome{
		ProxyID:  p1,
		Host:     "a.com",
		Success:  false,
		Cooldown: 30 * time.Second,
	})

	// On host "a.com", only p2 is eligible.
	candsA, err := pool.SampleCandidates(ctx, "a.com", 5)
	if err != nil || len(candsA) != 1 || candsA[0].ID != p2 {
		t.Fatalf("SampleCandidates(a.com) = %+v (err=%v), want only %s", candsA, err, p2)
	}
	// On host "b.com", BOTH p1 and p2 are still eligible!
	candsB, err := pool.SampleCandidates(ctx, "b.com", 5)
	if err != nil || len(candsB) != 2 {
		t.Fatalf("SampleCandidates(b.com) = %+v (err=%v), want 2 proxies", candsB, err)
	}

	// Second consecutive failure on p1 hits MaxFailedTimes=2 -> auto-evicted!
	pool.Report(ctx, anansi.ProxyOutcome{
		ProxyID: p1,
		Host:    "b.com",
		Success: false,
	})
	if pool.Len() != 1 {
		t.Fatalf("expected p1 evicted after 2 failures, Len()=%d", pool.Len())
	}

	// Verify ZERO per-request Redis RTT on SampleCandidates: stop miniredis and
	// confirm SampleCandidates STILL serves from local read-only snapshot cache!
	mr.Close()
	candsOffline, err := pool.SampleCandidates(ctx, "b.com", 2)
	if err != nil || len(candsOffline) != 1 || candsOffline[0].ID != p2 {
		t.Fatalf("SampleCandidates offline (snapshot cache) = %+v err=%v, want [%s]", candsOffline, err, p2)
	}
}

func TestProxyPoolPruningRemoveEvictionAndNoReportHGetAll(t *testing.T) {
	mr, _ := newTestMiniRedis(t)
	rawClient := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rawClient.Close() })

	hook := newCmdCountHook()
	rawClient.AddHook(hook)

	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	ctx := context.Background()

	pool, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         rawClient,
		Spider:         "pxprune",
		MaxFailedTimes: 3,
		DisableRefresh: true,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewProxyPool: %v", err)
	}
	defer pool.Close()

	poolKey := "{anansi:pxprune:proxy}:pool"
	metaKey := "{anansi:pxprune:proxy}:meta"
	cdKey := "{anansi:pxprune:proxy}:host_cd"
	scoreKey := "{anansi:pxprune:proxy}:host_score"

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

	// 1. Add 3 proxies: p1 (to test MaxFailedTimes eviction), p2 (to test Remove), p3 (dynamic expiring).
	now := clk.Now()
	p1 := "http://10.1.0.1:8080"
	p2 := "http://10.1.0.2:8080"
	p3 := "http://10.1.0.3:8080"
	if err := pool.Add(ctx,
		anansi.ProxyEndpoint{ID: p1, URL: p1},
		anansi.ProxyEndpoint{ID: p2, URL: p2},
		anansi.ProxyEndpoint{ID: p3, URL: p3, ExpiresAt: now.Add(1 * time.Minute)},
	); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// 2. Verify Report does NOT issue HGETALL amplification while still updating
	// local snapshot optimistically and cleaning up ALL host entries on eviction.
	hook.Reset()

	// Report failures for p1 across 2 hosts, then 3rd failure on 3rd host -> eviction!
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: p1, Host: "h1.com", Success: false, Cooldown: 2 * time.Minute})
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: p1, Host: "h2.com", Success: false, Cooldown: 2 * time.Minute})

	// Local optimistic update must immediately hide p1 on h1.com without RefreshSnapshot.
	candsH1, err := pool.SampleCandidates(ctx, "h1.com", 5)
	if err != nil {
		t.Fatalf("SampleCandidates h1.com: %v", err)
	}
	for _, c := range candsH1 {
		if c.ID == p1 {
			t.Fatalf("expected p1 to be cooled down locally on h1.com without RefreshSnapshot")
		}
	}

	// Report for p2 on 2 hosts and p3 on 2 hosts (1 short cooldown, 1 long cooldown).
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: p2, Host: "h1.com", Success: false, Cooldown: 5 * time.Minute})
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: p2, Host: "h2.com", Success: true, Latency: 50 * time.Millisecond})
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: p3, Host: "h1.com", Success: false, Cooldown: 10 * time.Second})
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: p3, Host: "h2.com", Success: false, Cooldown: 5 * time.Minute})

	// 3rd consecutive failure on p1 hits MaxFailedTimes=3 on h3.com -> evicts p1 AND all its h1/h2/h3 entries!
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: p1, Host: "h3.com", Success: false, Cooldown: 2 * time.Minute})

	if hgetall := hook.Count("hgetall"); hgetall != 0 {
		t.Fatalf("Report issued %d HGETALL commands, want 0", hgetall)
	}
	if evals := hook.Count("evalsha") + hook.Count("eval"); evals < 7 {
		t.Fatalf("expected >= 7 eval/evalsha commands from 7 Reports, got %d", evals)
	}
	if pool.Len() != 2 {
		t.Fatalf("expected pool.Len()=2 immediately after p1 eviction, got %d", pool.Len())
	}

	// Verify p1's h1.com, h2.com, h3.com entries were all purged on eviction while p2 and p3 remain.
	// Remaining: pool=2 (p2,p3), meta=2 (p2,p3), cd=3 (p2|h1, p3|h1, p3|h2), score=4 (p2|h1, p2|h2, p3|h1, p3|h2).
	assertHLen("after p1 eviction", 2, 2, 3, 4)

	// 3. Remove(p2) must atomically purge p2 from pool, meta, host_cd, and host_score.
	if err := pool.Remove(ctx, p2); err != nil {
		t.Fatalf("Remove p2: %v", err)
	}
	// Remaining: pool=1 (p3), meta=1 (p3), cd=2 (p3|h1, p3|h2), score=2 (p3|h1, p3|h2).
	assertHLen("after Remove p2", 1, 1, 2, 2)

	// 4. Inject orphaned ghost entries directly into Redis + advance 15s so p3|h1 cooldown expires.
	rawClient.HSet(ctx, metaKey, "ghost", "1|0.5|0")
	rawClient.HSet(ctx, cdKey, "ghost|x.com", now.Add(10*time.Minute).UnixMilli())
	rawClient.HSet(ctx, scoreKey, "ghost|x.com", "0.5")

	clk.Advance(15 * time.Second)
	if err := pool.RefreshSnapshot(ctx); err != nil {
		t.Fatalf("RefreshSnapshot after 15s: %v", err)
	}
	// Ghost entries and expired p3|h1 cooldown must be pruned; p3|h2 cooldown & p3 scores remain.
	assertHLen("after ghost & expired cooldown prune", 1, 1, 1, 2)

	// 5. Advance past p3's 1m expiry -> RefreshSnapshot must atomically delete p3 and all its fields -> HLEN == 0!
	clk.Advance(1 * time.Minute)
	if err := pool.RefreshSnapshot(ctx); err != nil {
		t.Fatalf("RefreshSnapshot after p3 expiry: %v", err)
	}
	if pool.Len() != 0 {
		t.Fatalf("expected pool.Len()=0 after p3 expiry, got %d", pool.Len())
	}
	assertHLen("after p3 expiry", 0, 0, 0, 0)
}

func TestProxyPoolConcurrentReportAndSampleRaceFree(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	pool, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         client,
		Spider:         "pxrace",
		MaxFailedTimes: 100,
		DisableRefresh: true,
	})
	if err != nil {
		t.Fatalf("NewProxyPool: %v", err)
	}
	defer pool.Close()

	if err := pool.Add(ctx,
		anansi.ProxyEndpoint{ID: "p1", URL: "http://10.2.0.1:8080"},
		anansi.ProxyEndpoint{ID: "p2", URL: "http://10.2.0.2:8080"},
	); err != nil {
		t.Fatalf("Add: %v", err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				pid := "p1"
				if (id+i)%2 == 1 {
					pid = "p2"
				}
				pool.Report(ctx, anansi.ProxyOutcome{
					ProxyID: pid,
					Host:    "race.example",
					Success: i%3 != 0,
					Latency: 10 * time.Millisecond,
				})
				_, _ = pool.SampleCandidates(ctx, "race.example", 2)
			}
		}(g)
	}
	wg.Wait()
}

type onEvalOnceHook struct {
	fired atomic.Bool
	fn    func()
}

func (h *onEvalOnceHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }
func (h *onEvalOnceHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}
func (h *onEvalOnceHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		name := strings.ToLower(cmd.Name())
		if (name == "evalsha" || name == "eval") && h.fired.CompareAndSwap(false, true) {
			h.fn()
		}
		return next(ctx, cmd)
	}
}

func TestProxyPoolPruneCASProtectsConcurrentAdd(t *testing.T) {
	mr, _ := newTestMiniRedis(t)
	poolClient := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = poolClient.Close() })
	writerClient := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = writerClient.Close() })

	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	ctx := context.Background()

	pool, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         poolClient,
		Spider:         "pxcas",
		DisableRefresh: true,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewProxyPool: %v", err)
	}
	defer pool.Close()

	writerPool, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         writerClient,
		Spider:         "pxcas",
		DisableRefresh: true,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewProxyPool writer: %v", err)
	}
	defer writerPool.Close()

	p1 := "http://10.3.0.1:8080"
	if err := pool.Add(ctx, anansi.ProxyEndpoint{
		ID:        p1,
		URL:       p1,
		ExpiresAt: clk.Now().Add(1 * time.Minute),
	}); err != nil {
		t.Fatalf("Add expired candidate: %v", err)
	}

	// Advance past initial expiry, then simulate a concurrent Add refreshing p1
	// right after RefreshSnapshot's HGETALL and right before proxyPruneScript executes.
	clk.Advance(2 * time.Minute)
	var addErr error
	poolClient.AddHook(&onEvalOnceHook{
		fn: func() {
			addErr = writerPool.Add(ctx, anansi.ProxyEndpoint{
				ID:        p1,
				URL:       p1,
				ExpiresAt: clk.Now().Add(10 * time.Minute),
			})
		},
	})

	if err := pool.RefreshSnapshot(ctx); err != nil {
		t.Fatalf("RefreshSnapshot: %v", err)
	}
	if addErr != nil {
		t.Fatalf("concurrent Add failed: %v", addErr)
	}

	// CAS check in proxyPruneScript MUST preserve the concurrently refreshed proxy!
	exists, err := writerClient.HExists(ctx, "{anansi:pxcas:proxy}:pool", p1).Result()
	if err != nil || !exists {
		t.Fatalf("concurrently refreshed proxy p1 was clobbered by prune: exists=%v err=%v", exists, err)
	}
	if err := pool.RefreshSnapshot(ctx); err != nil {
		t.Fatalf("second RefreshSnapshot: %v", err)
	}
	if pool.Len() != 1 {
		t.Fatalf("expected pool.Len()=1 for concurrently refreshed proxy, got %d", pool.Len())
	}
}

func TestDeadLetterSinkRoundTripAndMaxLen(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	dlq, err := aredis.NewDeadLetterSink(aredis.DeadLetterConfig{
		Client: client,
		Spider: "dlqtest",
		MaxLen: 2,
	})
	if err != nil {
		t.Fatalf("NewDeadLetterSink: %v", err)
	}
	defer dlq.Close()

	now := time.Unix(1_700_000_000, 0).UTC()
	recs := []anansi.DeadLetterRecord{
		{
			ID:         "r1",
			Spider:     "dlqtest",
			BucketKey:  "example.com",
			Request:    anansi.NewRequest("https://example.com/1", anansi.WithHeader("X-Key", "v1")),
			Reason:     "timeout",
			Failures:   3,
			Deliveries: 3,
			FailedAt:   now,
		},
		{
			ID:         "r2",
			Spider:     "dlqtest",
			BucketKey:  "example.com",
			Request:    anansi.NewRequest("https://example.com/2"),
			Reason:     "fatal",
			Failures:   1,
			Deliveries: 1,
			FailedAt:   now.Add(time.Second),
		},
		{
			ID:         "r3",
			Spider:     "dlqtest",
			BucketKey:  "example.com",
			Request:    anansi.NewRequest("https://example.com/3"),
			Reason:     "500",
			Failures:   5,
			Deliveries: 5,
			FailedAt:   now.Add(2 * time.Second),
		},
	}

	if err := dlq.WriteBatch(ctx, recs); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	n, err := dlq.Len(ctx)
	if err != nil || n != 2 {
		t.Fatalf("Len() = (%d, %v), want (2, nil) due to MaxLen=2", n, err)
	}

	got, err := dlq.ReadBatch(ctx, 10)
	if err != nil || len(got) != 2 {
		t.Fatalf("ReadBatch = (len=%d, %v), want 2", len(got), err)
	}
	if got[0].ID != "r2" || got[1].ID != "r3" || got[1].Request.URL != "https://example.com/3" {
		t.Fatalf("unexpected DLQ records: %+v", got)
	}

	if err := dlq.Clear(ctx); err != nil {
		t.Fatalf("Clear: %v", err)
	}
	if n, _ := dlq.Len(ctx); n != 0 {
		t.Fatalf("expected Len=0 after Clear, got %d", n)
	}
}

func TestResponseCacheMiddlewareHitMissAndBypass(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	mw, err := aredis.ResponseCacheMiddleware(aredis.ResponseCacheConfig{
		Client: client,
		Spider: "cachetest",
		TTL:    time.Minute,
	})
	if err != nil {
		t.Fatalf("ResponseCacheMiddleware: %v", err)
	}

	var calls atomic.Int64
	base := func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		n := calls.Add(1)
		status := http.StatusOK
		if attempt.Request.URL == "https://example.com/err" {
			status = http.StatusInternalServerError
		}
		h := make(http.Header)
		h.Set("X-Origin-Call", string(rune('0'+n)))
		return &anansi.Response{
			Request:    attempt.Request,
			StatusCode: status,
			URL:        attempt.Request.URL,
			Headers:    h,
			Body:       []byte("hello-world"),
		}, nil
	}

	download := anansi.Chain(base, mw)

	// 1. Cache miss -> invokes base.
	req1 := anansi.NewRequest("HTTPS://Example.COM:443/page?b=2&a=1#frag")
	resp1, err := download(ctx, &anansi.Attempt{Request: req1, AttemptNum: 1})
	if err != nil || resp1.FromCache || calls.Load() != 1 {
		t.Fatalf("first call: fromCache=%v calls=%d err=%v", resp1.FromCache, calls.Load(), err)
	}

	// 2. Canonical equivalent URL -> cache hit (base NOT invoked!).
	req2 := anansi.NewRequest("https://example.com/page?a=1&b=2")
	resp2, err := download(ctx, &anansi.Attempt{Request: req2, AttemptNum: 1})
	if err != nil || !resp2.FromCache || calls.Load() != 1 {
		t.Fatalf("second call: fromCache=%v calls=%d err=%v", resp2.FromCache, calls.Load(), err)
	}
	if resp2.Text() != "hello-world" || resp2.Headers.Get("X-Origin-Call") != "1" {
		t.Fatalf("cached response mismatch: body=%q header=%q", resp2.Text(), resp2.Headers.Get("X-Origin-Call"))
	}

	// 3. POST bypasses cache.
	reqPost := anansi.NewRequest("https://example.com/page?a=1&b=2", anansi.WithMethod(http.MethodPost))
	if _, err := download(ctx, &anansi.Attempt{Request: reqPost, AttemptNum: 1}); err != nil {
		t.Fatalf("POST call: %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("POST should bypass cache, calls=%d want=2", calls.Load())
	}

	// 4. 500 responses are not cached.
	reqErr := anansi.NewRequest("https://example.com/err")
	_, _ = download(ctx, &anansi.Attempt{Request: reqErr, AttemptNum: 1})
	_, _ = download(ctx, &anansi.Attempt{Request: reqErr, AttemptNum: 2})
	if calls.Load() != 4 {
		t.Fatalf("500 responses should not be cached, calls=%d want=4", calls.Load())
	}
}
