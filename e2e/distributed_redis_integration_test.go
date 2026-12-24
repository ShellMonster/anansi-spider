//go:build integration

package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	"github.com/ShellMonster/anansi-spider/ext/selector"
	atls "github.com/ShellMonster/anansi-spider/ext/tls"
	"github.com/ShellMonster/anansi-spider/testkit"
)

type crossShardRetrySpider struct {
	e2eFuncSpider
	onException func(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) (*anansi.Request, error)
}

func (s *crossShardRetrySpider) OnException(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) (*anansi.Request, error) {
	if s.onException != nil {
		return s.onException(ctx, req, resp, err)
	}
	return req, err
}

func TestE2EDistributedRedis_FullStackAllSixInvariants(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	client, closeRedis := startEphemeralRedis(t)
	chaos := testkit.NewChaosServer(t)
	chaos.SetIndexCount(4)
	chaos.SetThrottleLimit(2)

	// Secondary local HTTP server on a distinct host/bucket for cross-shard NackRetry reassignment.
	var reboundHits atomic.Int32
	reboundSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reboundHits.Add(1)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = fmt.Fprint(w, `<!doctype html><html><body><h1>Article 99</h1></body></html>`)
	}))
	t.Cleanup(reboundSrv.Close)

	spiderName := fmt.Sprintf("e2e-dist-redis-%d", time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	// Wire ALL 7 Redis components: Frontier, RateLimiter, BloomFilter, ProxyPool,
	// AccountPool, DistributedLock, and Stream DeadLetterSink.
	redisFrontier, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: spiderName,
		Shards: 4,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	t.Cleanup(func() { _ = redisFrontier.Close() })
	faultyFrontier := testkit.NewFaultyFrontier(redisFrontier)

	redisRL, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client:        client,
		Spider:        spiderName,
		MaxInlineWait: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	t.Cleanup(func() { _ = redisRL.Close() })

	redisBloom, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:        client,
		Spider:        spiderName,
		Mode:          anansi.BloomAuto,
		ExpectedItems: 10_000,
		FPRate:        0.001,
	})
	if err != nil {
		t.Fatalf("NewBloomFilter: %v", err)
	}
	t.Cleanup(func() { _ = redisBloom.Close() })
	faultyFilter := testkit.NewFaultyFilter(redisBloom)

	forwardProxy := startEphemeralForwardProxy(t, "", "")

	redisProxies, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         client,
		Spider:         spiderName,
		DisableRefresh: true,
	})
	if err != nil {
		t.Fatalf("NewProxyPool: %v", err)
	}
	t.Cleanup(func() { _ = redisProxies.Close() })
	if err := redisProxies.Add(ctx, anansi.ProxyEndpoint{
		ID:  "dist-proxy-1",
		URL: forwardProxy.URL(),
	}); err != nil {
		t.Fatalf("ProxyPool.Add: %v", err)
	}

	redisAccounts, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client: client,
		Spider: spiderName,
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	t.Cleanup(func() { _ = redisAccounts.Close() })
	if err := redisAccounts.Add(ctx,
		anansi.Account{ID: "dist-acct-1", ExclusiveTTL: 10 * time.Second, Headers: http.Header{"X-Dist-Account": {"acct-1"}}},
		anansi.Account{ID: "dist-acct-2", ExclusiveTTL: 10 * time.Second, Headers: http.Header{"X-Dist-Account": {"acct-2"}}},
	); err != nil {
		t.Fatalf("AccountPool.Add: %v", err)
	}

	redisLock, err := aredis.NewDistributedLock(aredis.LockConfig{
		Client: client,
		Spider: spiderName,
	})
	if err != nil {
		t.Fatalf("NewDistributedLock: %v", err)
	}
	lockLease, ok, err := redisLock.Acquire(ctx, "crawl-leader", "worker-1", 5*time.Second)
	if err != nil || !ok {
		t.Fatalf("DistributedLock.Acquire: ok=%v err=%v", ok, err)
	}
	// Verify Lua fencing on DistributedLock before releasing.
	staleLock := lockLease
	staleLock.Token = "forged-token"
	if err := redisLock.Release(ctx, staleLock); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("stale DistributedLock.Release = %v, want ErrLeaseLost", err)
	}
	if err := redisLock.Release(ctx, lockLease); err != nil {
		t.Fatalf("valid DistributedLock.Release: %v", err)
	}

	redisDLQ, err := aredis.NewDeadLetterSink(aredis.DeadLetterConfig{
		Client: client,
		Spider: spiderName,
	})
	if err != nil {
		t.Fatalf("NewDeadLetterSink: %v", err)
	}
	t.Cleanup(func() { _ = redisDLQ.Close() })

	// FaultyPipeline fails first WriteBatch -> CommitBarrier Nack -> retry -> idempotent upsert.
	memPipe := newUpsertMemoryPipeline()
	faultyPipe := testkit.NewFaultyPipeline(memPipe)
	faultyPipe.SetOnWrite(func(call int64, _ *anansi.ItemBatch) error {
		if call == 1 {
			return errors.New("transient redis e2e db glitch")
		}
		return nil
	})

	// Track NackDefers (Invariant 3) and inject one ErrLeaseLost on AckBatch (Invariant 2 + 4).
	var deferCount atomic.Int32
	var ackFaultInjected atomic.Bool
	var faultedFP string
	faultyFrontier.SetOnNack(func(_ int64, decisions []anansi.NackDecision) error {
		for _, d := range decisions {
			if d.Action == anansi.NackDefer {
				deferCount.Add(1)
			}
		}
		return nil
	})
	faultyFrontier.SetOnAck(func(_ int64, leases []anansi.Lease) error {
		for _, l := range leases {
			if l.Request != nil && strings.HasSuffix(l.Request.URL, "/article/2") {
				if ackFaultInjected.CompareAndSwap(false, true) {
					faultedFP, _ = l.Request.Fingerprint()
					return anansi.ErrLeaseLost
				}
			}
		}
		return nil
	})

	tlsDL := atls.NewDownloader(atls.WithRequestTimeout(5 * time.Second))
	t.Cleanup(func() { _ = tlsDL.Close() })
	policy := anansi.NewPolicyRegistry().DefaultRule(anansi.RateRule{
		Rate:           50,
		Burst:          10,
		MaxConcurrency: 2,
	})
	planner := anansi.NewEgressPlanner(policy, redisRL, anansi.WithPlannerProxyPool(redisProxies))

	var throttleSucceeded atomic.Int32
	var reboundAttempt atomic.Int32

	spider := &crossShardRetrySpider{
		e2eFuncSpider: e2eFuncSpider{
			name: spiderName,
			seeds: []*anansi.Request{
				anansi.NewRequest(chaos.URL()+"/index?n=4", anansi.WithHandler("index"), anansi.WithBucketKey("shard-bucket-a")),
				anansi.NewRequest(chaos.URL()+"/throttle-429?key=redis-dist", anansi.WithHandler("throttle"), anansi.WithMaxRetries(0), anansi.WithBucketKey("shard-bucket-b")),
				// Cross-shard NackRetry bucket reassignment: starts in shard-bucket-src, reassigns to shard-bucket-dst on retry!
				anansi.NewRequest(chaos.URL()+"/waf-403", anansi.WithHandler("rebind"), anansi.WithMaxRetries(2), anansi.WithBucketKey("shard-bucket-src")),
				// Fatal request to verify Redis Stream DeadLetterSink captures WireEnvelope records.
				anansi.NewRequest(chaos.URL()+"/ok", anansi.WithHandler("fatal"), anansi.WithMaxRetries(0), anansi.WithBucketKey("shard-bucket-dlq")),
			},
			register: func(r *anansi.Router) {
				r.Handle("index", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					doc := selector.New(resp, selector.WithMakeAbsoluteLinks(true))
					for _, link := range doc.CSS("a").Links() {
						if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("article"), anansi.WithMaxRetries(4))); err != nil {
							return err
						}
					}
					return nil
				})
				r.Handle("article", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					doc := selector.New(resp)
					title := doc.CSS("h1").First()
					id := strings.TrimPrefix(title, "Article ")
					return scope.EmitItem(chaosArticleItem{ID: id, Title: title})
				})
				r.Handle("throttle", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
					if resp.StatusCode == http.StatusOK {
						throttleSucceeded.Add(1)
					}
					return nil
				})
				r.Handle("rebind", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					if resp.StatusCode == http.StatusForbidden && reboundAttempt.Add(1) == 1 {
						return errors.New("trigger cross-shard bucket reassignment")
					}
					doc := selector.New(resp)
					title := doc.CSS("h1").First()
					id := strings.TrimPrefix(title, "Article ")
					return scope.EmitItem(chaosArticleItem{ID: id, Title: title})
				})
				r.Handle("fatal", func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
					return anansi.Fatal(errors.New("intentional terminal dlq test"))
				})
			},
		},
		onException: func(_ context.Context, req *anansi.Request, _ *anansi.Response, err error) (*anansi.Request, error) {
			if req != nil && req.Handler == "rebind" {
				next := req.CloneForAttempt()
				next.URL = reboundSrv.URL + "/rebound"
				next.BucketKey = "shard-bucket-dst-reassigned"
				return next, err
			}
			return req, err
		},
	}

	eng := anansi.NewEngine(
		anansi.WithConcurrency(2),
		anansi.WithFrontier(faultyFrontier),
		anansi.WithFilter(faultyFilter),
		anansi.WithDownloader(tlsDL),
		anansi.WithEgressPlanner(planner),
		anansi.WithAccountPool(redisAccounts),
		anansi.WithPipeline(faultyPipe),
		anansi.WithDeadLetterSink(redisDLQ),
		anansi.WithItemBatchSize(2),
		anansi.WithItemFlushInterval(25*time.Millisecond),
		anansi.WithRequestBatchSize(4),
		anansi.WithRequestFlushInterval(25*time.Millisecond),
		anansi.WithLeaseTTL(120*time.Millisecond),
		anansi.WithRetryBackoff(20*time.Millisecond),
		anansi.WithThrottleCooldown(25*time.Millisecond),
		anansi.WithPollInterval(15*time.Millisecond),
		anansi.WithShutdownTimeout(3*time.Second),
	)

	if err := eng.Run(ctx, spider); err != nil {
		t.Fatalf("distributed Engine.Run failed: %v", err)
	}

	// Verify all 4 articles + 1 cross-shard rebound article (99) converged cleanly.
	rows := memPipe.Snapshot()
	for _, id := range []string{"1", "2", "3", "4", "99"} {
		want := "Article " + id
		if rows[id] != want {
			t.Fatalf("row[%s] = %q, want %q (all rows: %+v)", id, rows[id], want, rows)
		}
	}
	if reboundHits.Load() != 1 {
		t.Fatalf("expected cross-shard rebound server hit == 1, got %d", reboundHits.Load())
	}
	if throttleSucceeded.Load() != 1 || deferCount.Load() < 2 {
		t.Fatalf("Invariant 3 check: throttleSucceeded=%d deferCount=%d", throttleSucceeded.Load(), deferCount.Load())
	}
	if !ackFaultInjected.Load() || faultedFP == "" {
		t.Fatal("expected ErrLeaseLost Ack injection on article/2")
	}
	// Invariant 4: article/2 is in Redis BloomFilter ONLY after its reclaimed retry Ack succeeded.
	seen, err := redisBloom.ContainsBatch(ctx, []string{faultedFP})
	if err != nil || !seen[0] {
		t.Fatalf("expected faulted article/2 fingerprint in Redis BloomFilter after retry Ack; seen=%v err=%v", seen, err)
	}
	// Verify Redis Stream DeadLetterSink captured the fatal record.
	dlqRecs, err := redisDLQ.ReadBatch(ctx, 10)
	if err != nil {
		t.Fatalf("redisDLQ.ReadBatch: %v", err)
	}
	if len(dlqRecs) != 1 || dlqRecs[0].Request == nil || dlqRecs[0].Request.Handler != "fatal" {
		t.Fatalf("unexpected Redis DLQ records: %+v", dlqRecs)
	}
	// Verify Frontier completely drained (Ready=0, InFlight=0).
	st, err := redisFrontier.Stats(ctx)
	if err != nil || st.Ready != 0 || st.InFlight != 0 {
		t.Fatalf("expected drained Redis Frontier, got stats=%+v err=%v", st, err)
	}

	// E-02: Verify real traffic flowed through redisProxies (HTTP forward or persistent CONNECT
	// tunnels reused across keep-alive requests) AND health reporting persisted in Redis.
	if got := forwardProxy.TotalRequests(); got < 1 {
		t.Fatalf("expected non-zero proxied requests/tunnels through ephemeral forward proxy, got %d", got)
	}
	hostScores, err := client.HGetAll(ctx, fmt.Sprintf("{anansi:%s:proxy}:host_score", spiderName)).Result()
	if err != nil {
		t.Fatalf("HGetAll proxy host_score: %v", err)
	}
	if len(hostScores) == 0 {
		t.Fatalf("expected Redis ProxyPool host_score entries to be populated after EgressPlanner.Report")
	}
	metaEntries, err := client.HGetAll(ctx, fmt.Sprintf("{anansi:%s:proxy}:meta", spiderName)).Result()
	if err != nil {
		t.Fatalf("HGetAll proxy meta: %v", err)
	}
	if metaEntries["dist-proxy-1"] == "" {
		t.Fatalf("expected Redis ProxyPool meta entry for dist-proxy-1, got %+v", metaEntries)
	}

	// Clean teardown before goroutine leak assertion.
	_ = tlsDL.Close()
	_ = redisDLQ.Close()
	_ = redisAccounts.Close()
	_ = redisProxies.Close()
	_ = redisBloom.Close()
	_ = redisRL.Close()
	_ = redisFrontier.Close()
	forwardProxy.Close()
	reboundSrv.Close()
	chaos.Close()
	closeRedis()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}
