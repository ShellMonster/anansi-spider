//go:build integration

package e2e_test

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	arod "github.com/ShellMonster/anansi-spider/ext/rod"
	"github.com/ShellMonster/anansi-spider/ext/selector"
)

type phase2RecordingPipeline struct {
	mu      sync.Mutex
	batches []*anansi.ItemBatch
}

func (p *phase2RecordingPipeline) WriteBatch(_ context.Context, batch *anansi.ItemBatch) error {
	if batch == nil || batch.RowCount == 0 {
		return nil
	}
	cp := &anansi.ItemBatch{
		Table:      batch.Table,
		Op:         batch.Op,
		Columns:    slices.Clone(batch.Columns),
		UniqueKeys: slices.Clone(batch.UniqueKeys),
		UpdateCols: slices.Clone(batch.UpdateCols),
		RowCount:   batch.RowCount,
		Values:     make([][]any, len(batch.Values)),
	}
	for i := range batch.Values {
		cp.Values[i] = slices.Clone(batch.Values[i])
	}
	p.mu.Lock()
	p.batches = append(p.batches, cp)
	p.mu.Unlock()
	return nil
}

func (p *phase2RecordingPipeline) Close() error { return nil }

func (p *phase2RecordingPipeline) snapshot() []*anansi.ItemBatch {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.batches)
}

type phase2AccountSpy struct {
	anansi.AccountPool
	mu       sync.Mutex
	outcomes []anansi.AccountOutcome
}

func (a *phase2AccountSpy) Report(ctx context.Context, outcome anansi.AccountOutcome) error {
	a.mu.Lock()
	a.outcomes = append(a.outcomes, outcome)
	a.mu.Unlock()
	return a.AccountPool.Report(ctx, outcome)
}

func (a *phase2AccountSpy) snapshotOutcomes() []anansi.AccountOutcome {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.outcomes)
}

type phase2DeltaRecord struct {
	ID     string `anansi:"id,unique"`
	Status string `anansi:"status"`
	Price  int    `anansi:"price"`
}

func (phase2DeltaRecord) TableName() string { return "products" }

type phase2StreamEvent struct {
	ID      int    `anansi:"id,unique"`
	Kind    string `anansi:"kind"`
	Payload string `anansi:"payload"`
}

func (phase2StreamEvent) TableName() string { return "stream_events" }

// TestE2EPhase1Phase2_LiveRedisFullStack exercises all Phase 1 + Phase 2 live
// Redis integrations end-to-end with Engine:
//   - ext/redis.FreshnessStore + ConditionalFetchMiddleware (304) + DeltaPipeline (OpSave + OpUpdate)
//   - ext/redis.RobotsStore + opt-in pre-slot WithRobotsGuard (ErrRobotsDisallowed without poisoning pools)
//   - ext/redis.StreamPipeline columnar ItemBatch XADD with MAXLEN ~
//   - ext/redis.RateLimiter HTTP 200 SoftBlock AIMD multiplicative decrease end-to-end with Engine + Validator.
func TestE2EPhase1Phase2_LiveRedisFullStack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	t.Run("FreshnessStoreConditional304AndDeltaOpSaveOpUpdate", func(t *testing.T) {
		redisClient, _ := startEphemeralRedis(t)
		spiderTag := fmt.Sprintf("e2e-p2-fresh-%d", time.Now().UnixNano())

		freshnessStore, err := aredis.NewFreshnessStore(aredis.FreshnessStoreConfig{
			Client: redisClient,
			Spider: spiderTag,
		})
		if err != nil {
			t.Fatalf("NewFreshnessStore: %v", err)
		}
		t.Cleanup(func() { _ = freshnessStore.Close() })

		var (
			version    atomic.Int32
			notModHits atomic.Int32
			doc1Handle atomic.Int32
		)
		version.Store(1)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/doc/1":
				const etag = `"live-redis-doc1-v1"`
				w.Header().Set("ETag", etag)
				if r.Header.Get("If-None-Match") == etag {
					notModHits.Add(1)
					w.WriteHeader(http.StatusNotModified)
					return
				}
				w.Header().Set("Content-Type", "text/plain")
				_, _ = io.WriteString(w, "doc-1-body")
			case "/doc/2":
				w.Header().Set("Content-Type", "text/plain")
				fmt.Fprintf(w, "price=%d", version.Load()*100)
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(srv.Close)

		httpDL := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(false))
		t.Cleanup(func() { _ = httpDL.Close() })

		downstream := &phase2RecordingPipeline{}
		deltaPipe := anansi.NewDeltaPipeline(
			downstream,
			freshnessStore,
			anansi.WithDeltaTTL(time.Minute),
			anansi.WithDeltaKeyPrefix("e2e-delta:"),
		)
		t.Cleanup(func() { _ = deltaPipe.Close() })

		condMW := anansi.ConditionalFetchMiddleware(
			freshnessStore,
			anansi.WithConditionalTTL(time.Minute),
			anansi.WithConditionalDropNotModified(true),
		)

		runPass := func(name string) {
			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithDownloader(httpDL),
				anansi.WithMiddleware(condMW),
				anansi.WithPipeline(deltaPipe),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			t.Cleanup(func() { _ = eng.Close() })

			sp := &phase2Spider{
				name: name,
				seedFn: func(_ context.Context) iter.Seq2[*anansi.Request, error] {
					return anansi.SeedRequests(
						anansi.NewRequest(srv.URL+"/doc/1", anansi.WithHandler("doc1")),
						anansi.NewRequest(srv.URL+"/doc/2", anansi.WithHandler("doc2")),
					)
				},
				register: func(r *anansi.Router) {
					r.Handle("doc1", func(_ context.Context, sc *anansi.Scope, _ *anansi.Response) error {
						doc1Handle.Add(1)
						return sc.EmitItem(phase2DeltaRecord{ID: "doc-1", Status: "active", Price: 50})
					})
					r.Handle("doc2", func(_ context.Context, sc *anansi.Scope, resp *anansi.Response) error {
						p := 100
						status := "v1"
						if strings.Contains(string(resp.Body), "200") {
							p = 200
							status = "v2"
						}
						if err := sc.EmitItem(phase2DeltaRecord{ID: "doc-2", Status: status, Price: p}); err != nil {
							return err
						}
						return sc.EmitUpdateItem(phase2DeltaRecord{ID: "doc-2-upd", Status: status, Price: p}, "price")
					})
				},
			}
			if err := eng.Run(ctx, sp); err != nil {
				t.Fatalf("%s Engine.Run failed: %v", name, err)
			}
		}

		// Pass 1: populates Redis FreshnessStore (ETag for /doc/1 + OpSave/OpUpdate hashes).
		runPass("redis-fresh-pass1")
		if got := len(downstream.snapshot()); got < 2 {
			t.Fatalf("Pass 1 expected >= 2 downstream batches (OpSave + OpUpdate), got %d", got)
		}
		afterPass1 := len(downstream.snapshot())

		// Pass 2 (unchanged): /doc/1 gets 304 Not Modified (handler skipped), /doc/2 OpSave & OpUpdate suppressed by DeltaPipeline.
		runPass("redis-fresh-pass2")
		if notModHits.Load() != 1 {
			t.Fatalf("Pass 2 expected 1 HTTP 304 Not Modified hit on /doc/1, got %d", notModHits.Load())
		}
		if doc1Handle.Load() != 1 {
			t.Fatalf("expected /doc/1 handler to run only once (304 dropped), got %d", doc1Handle.Load())
		}
		if got := len(downstream.snapshot()); got != afterPass1 {
			t.Fatalf("Pass 2 unchanged OpSave/OpUpdate must be suppressed by Redis DeltaPipeline: before=%d after=%d", afterPass1, got)
		}

		// Pass 3 (changed price on /doc/2): both OpSave and OpUpdate must pass through DeltaPipeline.
		version.Store(2)
		runPass("redis-fresh-pass3")
		batches := downstream.snapshot()
		var saveV2, updateV2 int
		for _, b := range batches[afterPass1:] {
			switch b.Op {
			case anansi.OpSave:
				saveV2 += b.RowCount
			case anansi.OpUpdate:
				updateV2 += b.RowCount
			}
		}
		if saveV2 != 1 || updateV2 != 1 {
			t.Fatalf("Pass 3 expected 1 OpSave and 1 OpUpdate delta row, got OpSave=%d OpUpdate=%d", saveV2, updateV2)
		}
		if notModHits.Load() != 2 {
			t.Fatalf("expected 2 cumulative HTTP 304 hits on /doc/1, got %d", notModHits.Load())
		}

		keys, err := redisClient.Keys(ctx, freshnessStore.Prefix()+":*").Result()
		if err != nil || len(keys) == 0 {
			t.Fatalf("expected live Redis keys under %s:*, got keys=%d err=%v", freshnessStore.Prefix(), len(keys), err)
		}
	})

	t.Run("RobotsStorePreSlotGuardNoPoolPoisoning", func(t *testing.T) {
		redisClient, _ := startEphemeralRedis(t)
		spiderTag := fmt.Sprintf("e2e-p2-robots-%d", time.Now().UnixNano())

		robotsStore, err := aredis.NewRobotsStore(aredis.RobotsStoreConfig{
			Client: redisClient,
			Spider: spiderTag,
		})
		if err != nil {
			t.Fatalf("NewRobotsStore: %v", err)
		}
		t.Cleanup(func() { _ = robotsStore.Close() })

		var (
			robotsFetches atomic.Int32
			privateHits   atomic.Int32
			publicHits    atomic.Int32
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/robots.txt":
				robotsFetches.Add(1)
				w.Header().Set("Content-Type", "text/plain")
				_, _ = io.WriteString(w, "User-agent: *\nDisallow: /private/\nAllow: /public/\n")
			case "/private/secret":
				privateHits.Add(1)
				_, _ = io.WriteString(w, "SHOULD-NOT-BE-FETCHED")
			case "/public/ok":
				publicHits.Add(1)
				_, _ = io.WriteString(w, "PUBLIC-OK")
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(srv.Close)

		fwdProxy := startEphemeralForwardProxy(t, "", "")
		memProxy := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
			{ID: "robots-proxy-1", URL: fwdProxy.URL()},
		})
		t.Cleanup(func() { _ = memProxy.Close() })
		proxySpy := &phase2ProxySpy{MemoryProxyPool: memProxy}

		memAcct := anansi.NewMemoryAccountPool([]anansi.Account{{ID: "robots-acct-1"}})
		t.Cleanup(func() { _ = memAcct.Close() })
		acctSpy := &phase2AccountSpy{AccountPool: memAcct}

		httpDL := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(false))
		t.Cleanup(func() { _ = httpDL.Close() })

		runEngine := func(name string) (visited []string, disallowedErrs int, dlqCount int) {
			dlq := anansi.NewMemoryDeadLetterSink(64)
			t.Cleanup(func() { _ = dlq.Close() })

			guard := anansi.NewRobotsGuard(
				anansi.WithRobotsStore(robotsStore),
				anansi.WithRobotsTTL(time.Minute),
				anansi.WithRobotsUserAgent("AnansiE2E"),
			)
			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithDownloader(httpDL),
				anansi.WithRobotsGuard(guard),
				anansi.WithProxyPool(proxySpy),
				anansi.WithAccountPool(acctSpy),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithDefaultMaxRetries(2),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			t.Cleanup(func() { _ = eng.Close() })

			var mu sync.Mutex
			sp := &phase2Spider{
				name: name,
				seedFn: func(_ context.Context) iter.Seq2[*anansi.Request, error] {
					return anansi.SeedRequests(
						anansi.NewRequest(srv.URL+"/private/secret", anansi.WithHandler("p")),
						anansi.NewRequest(srv.URL+"/public/ok", anansi.WithHandler("p")),
					)
				},
				register: func(r *anansi.Router) {
					r.Handle("p", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
						mu.Lock()
						visited = append(visited, resp.URL)
						mu.Unlock()
						return nil
					})
				},
				onFailed: func(_ context.Context, _ *anansi.Request, _ *anansi.Response, failErr error) error {
					if errors.Is(failErr, anansi.ErrRobotsDisallowed) {
						mu.Lock()
						disallowedErrs++
						mu.Unlock()
					}
					return nil
				},
			}
			if err := eng.Run(ctx, sp); err != nil {
				t.Fatalf("%s Engine.Run failed: %v", name, err)
			}
			recs, err := dlq.ReadBatch(ctx, 10)
			if err != nil {
				t.Fatalf("dlq.ReadBatch: %v", err)
			}
			for _, rec := range recs {
				if rec.Failures != 1 || !strings.Contains(rec.Reason, anansi.ErrRobotsDisallowed.Error()) {
					t.Fatalf("unexpected DLQ record: %+v", rec)
				}
			}
			return visited, disallowedErrs, len(recs)
		}

		v1, dis1, dlq1 := runEngine("redis-robots-run1")
		v2, dis2, dlq2 := runEngine("redis-robots-run2")

		if !slices.Equal(v1, []string{srv.URL + "/public/ok"}) || !slices.Equal(v2, []string{srv.URL + "/public/ok"}) {
			t.Fatalf("unexpected visited URLs: run1=%v run2=%v", v1, v2)
		}
		if dis1 != 1 || dis2 != 1 || dlq1 != 1 || dlq2 != 1 {
			t.Fatalf("expected ErrRobotsDisallowed once per run (OnFailed + DLQ), got dis=(%d,%d) dlq=(%d,%d)", dis1, dis2, dlq1, dlq2)
		}
		if privateHits.Load() != 0 {
			t.Fatalf("disallowed /private/secret must never be requested on origin, got %d hits", privateHits.Load())
		}
		if robotsFetches.Load() != 1 {
			t.Fatalf("expected 1 total /robots.txt fetch shared across 2 Engines via live Redis RobotsStore, got %d", robotsFetches.Load())
		}

		// Pre-slot RobotsGuard must NEVER poison ProxyPool or AccountPool on Disallow.
		for _, po := range proxySpy.snapshotOutcomes() {
			if !po.Success {
				t.Fatalf("ProxyPool was poisoned by robots Disallow: %+v", po)
			}
		}
		for _, ao := range acctSpy.snapshotOutcomes() {
			if !ao.Success {
				t.Fatalf("AccountPool was poisoned by robots Disallow: %+v", ao)
			}
		}
		if len(proxySpy.snapshotOutcomes()) != 2 || len(acctSpy.snapshotOutcomes()) != 2 {
			t.Fatalf("expected outcomes only for the 2 allowed /public/ok requests: proxy=%d acct=%d",
				len(proxySpy.snapshotOutcomes()), len(acctSpy.snapshotOutcomes()))
		}
	})

	t.Run("StreamPipelineColumnarMaxLenApprox", func(t *testing.T) {
		redisClient, _ := startEphemeralRedis(t)
		spiderTag := fmt.Sprintf("e2e-p2-stream-%d", time.Now().UnixNano())

		streamPipe, err := aredis.NewStreamPipeline(
			aredis.StreamPipelineConfig{
				Client: redisClient,
				Spider: spiderTag,
			},
			aredis.WithStreamMaxLen(40),
			aredis.WithStreamChunkSize(32),
		)
		if err != nil {
			t.Fatalf("NewStreamPipeline: %v", err)
		}
		t.Cleanup(func() { _ = streamPipe.Close() })

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain")
			_, _ = io.WriteString(w, "batch-page:"+r.URL.Path)
		}))
		t.Cleanup(srv.Close)

		httpDL := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(false))
		t.Cleanup(func() { _ = httpDL.Close() })

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(httpDL),
			anansi.WithPipeline(streamPipe),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		t.Cleanup(func() { _ = eng.Close() })

		const totalItems = 250
		sp := &phase2Spider{
			name: "redis-stream-e2e",
			seedFn: func(_ context.Context) iter.Seq2[*anansi.Request, error] {
				return anansi.SeedRequests(anansi.NewRequest(srv.URL+"/emit", anansi.WithHandler("emit")))
			},
			register: func(r *anansi.Router) {
				r.Handle("emit", func(_ context.Context, sc *anansi.Scope, _ *anansi.Response) error {
					for i := 1; i <= totalItems; i++ {
						if err := sc.EmitItem(phase2StreamEvent{
							ID:      i,
							Kind:    "crawl_event",
							Payload: fmt.Sprintf("event-body-%03d", i),
						}); err != nil {
							return err
						}
					}
					return nil
				})
			},
		}
		if err := eng.Run(ctx, sp); err != nil {
			t.Fatalf("StreamPipeline Engine.Run failed: %v", err)
		}

		streamKey := streamPipe.StreamKeyFor("stream_events")
		xlen, err := redisClient.XLen(ctx, streamKey).Result()
		if err != nil {
			t.Fatalf("XLen(%s): %v", streamKey, err)
		}
		if xlen < 40 || xlen >= totalItems {
			t.Fatalf("Redis Stream XLen after %d writes with MAXLEN ~ 40 = %d, want in [40, %d)", totalItems, xlen, totalItems)
		}

		entries, err := redisClient.XRevRangeN(ctx, streamKey, "+", "-", 1).Result()
		if err != nil || len(entries) != 1 {
			t.Fatalf("XRevRangeN(%s) = (%d, %v)", streamKey, len(entries), err)
		}
		wireRaw, ok := entries[0].Values["w"].(string)
		if !ok || wireRaw == "" {
			t.Fatalf("missing wire field 'w' in Redis Stream entry: %+v", entries[0].Values)
		}
		rec, err := anansi.UnmarshalWire[aredis.StreamRecord]([]byte(wireRaw))
		if err != nil {
			t.Fatalf("UnmarshalWire[StreamRecord]: %v", err)
		}
		if rec.Table != "stream_events" || rec.Op != "save" || !slices.Equal(rec.Columns, []string{"id", "kind", "payload"}) {
			t.Fatalf("unexpected StreamRecord schema: %+v", rec)
		}
		if len(rec.Values) != 3 || rec.Values[1] != "crawl_event" {
			t.Fatalf("unexpected StreamRecord values: %+v", rec.Values)
		}
	})

	t.Run("RateLimiterSoftBlockAIMDEndToEnd", func(t *testing.T) {
		redisClient, _ := startEphemeralRedis(t)
		spiderTag := fmt.Sprintf("e2e-p2-rl-sb-%d", time.Now().UnixNano())

		redisRL, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
			Client:        redisClient,
			Spider:        spiderTag,
			MaxInlineWait: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewRateLimiter: %v", err)
		}
		t.Cleanup(func() { _ = redisRL.Close() })

		var (
			attempts              atomic.Int32
			rateAtAttempt2Arrival float64
			rateAtAttempt2Found   bool
			rateAtAttempt2Err     error
			targetHost            string
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := attempts.Add(1)
			if n == 1 {
				// HTTP 200 soft-block trap.
				w.Header().Set("Content-Type", "text/html")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "WAF_SOFT_BLOCK_200")
				return
			}
			// Snapshot live Redis AIMD rate BEFORE attempt 2 completes so we
			// observe the exact multiplicative decrease (10.0 * 0.5 = 5.0).
			rateAtAttempt2Arrival, rateAtAttempt2Found, rateAtAttempt2Err = redisRL.EffectiveRate(
				r.Context(),
				anansi.ScopeDomain,
				targetHost,
			)
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "GENUINE_200_CONTENT")
		}))
		t.Cleanup(srv.Close)

		srvURL, err := url.Parse(srv.URL)
		if err != nil {
			t.Fatalf("parse server URL: %v", err)
		}
		targetHost = srvURL.Hostname()

		policy := anansi.NewPolicyRegistry().
			DomainRule(targetHost, anansi.RateRule{
				Rate:           10,
				Burst:          5,
				MaxConcurrency: 1,
				Adaptive: anansi.AdaptiveConfig{
					Enabled:        true,
					MinRate:        2,
					MaxRate:        10,
					Beta:           0.5,
					AdditiveStep:   1,
					CooldownWindow: 60 * time.Millisecond,
				},
			})

		httpDL := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(false))
		t.Cleanup(func() { _ = httpDL.Close() })

		var handledBody string
		sp := &phase2Spider{
			name: "redis-rl-softblock-e2e",
			seedFn: func(_ context.Context) iter.Seq2[*anansi.Request, error] {
				return anansi.SeedRequests(anansi.NewRequest(srv.URL+"/item", anansi.WithHandler("item")))
			},
			validate: func(_ context.Context, resp *anansi.Response) error {
				if strings.Contains(string(resp.Body), "WAF_SOFT_BLOCK_200") {
					return anansi.SoftBlock(
						"waf_200",
						anansi.WithSoftBlockStatus(http.StatusOK),
						anansi.WithSoftBlockCooldown(60*time.Millisecond),
					)
				}
				return nil
			},
			register: func(r *anansi.Router) {
				r.Handle("item", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
					handledBody = string(resp.Body)
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(httpDL),
			anansi.WithPolicyProvider(policy),
			anansi.WithRateLimiter(redisRL),
			anansi.WithDefaultMaxRetries(2),
			anansi.WithRetryBackoff(10*time.Millisecond),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		t.Cleanup(func() { _ = eng.Close() })

		if err := eng.Run(ctx, sp); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}
		if handledBody != "GENUINE_200_CONTENT" || attempts.Load() != 2 {
			t.Fatalf("unexpected outcome: attempts=%d handledBody=%q", attempts.Load(), handledBody)
		}
		if rateAtAttempt2Err != nil || !rateAtAttempt2Found || rateAtAttempt2Arrival != 5.0 {
			t.Fatalf("live Redis AIMD rate after HTTP 200 SoftBlock = (%v, %v, %v), want (5.0, true, nil)",
				rateAtAttempt2Arrival, rateAtAttempt2Found, rateAtAttempt2Err)
		}
		finalRate, ok, err := redisRL.EffectiveRate(ctx, anansi.ScopeDomain, targetHost)
		if err != nil || !ok || finalRate != 6.0 {
			t.Fatalf("live Redis AIMD final rate after healthy retry = (%v, %v, %v), want (6.0, true, nil)",
				finalRate, ok, err)
		}
	})
}

// TestE2EPhase1Phase2_LiveChromiumRenderSpecStorageStateAndMarkdown exercises
// Wave 12 + Wave 14B end-to-end with live headless Chromium via ext/rod:
//   - RenderSpec (WaitSelector, Click, Wait, CaptureXHRPatterns, CaptureScreenshot, CaptureStorageState)
//   - StorageState export & round-trip re-injection into a fresh incognito BrowserContext
//   - ext/selector.Markdown() + JSONLD() + MetaMap() on the dynamically rendered HTML.
//
// Skips cleanly when no local Chromium/Chrome binary is installed.
func TestE2EPhase1Phase2_LiveChromiumRenderSpecStorageStateAndMarkdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	rodOpts := rodTestOptions(t, arod.WithRequestTimeout(25*time.Second))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/app":
			http.SetCookie(w, &http.Cookie{
				Name:     "rod_sess",
				Value:    "e2e-cookie-42",
				Path:     "/",
				HttpOnly: true,
			})
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			fmt.Fprint(w, `<!doctype html>
<html>
<head>
  <title>Anansi Rod E2E</title>
  <meta name="description" content="Dynamic SPA rendered by ext/rod" />
  <script type="application/ld+json">{"@context":"https://schema.org","@type":"TechArticle","headline":"Anansi Rod E2E"}</script>
</head>
<body>
  <nav><a href="/chrome">Top Chrome Nav</a></nav>
  <div id="mount"></div>
  <button id="load-btn" type="button">Load Article</button>
  <main id="article-root"></main>
  <script>
    setTimeout(function() {
      const ready = document.createElement('span');
      ready.id = 'app-ready';
      ready.textContent = 'ready';
      document.getElementById('mount').appendChild(ready);
    }, 50);

    document.getElementById('load-btn').addEventListener('click', function() {
      fetch('/api/article/42')
        .then(function(r) { return r.json(); })
        .then(function(data) {
          window.localStorage.setItem('rod_token', 'ls-token-99');
          document.getElementById('article-root').innerHTML =
            '<h1 id="article-loaded">' + data.title + '</h1>' +
            '<p>' + data.summary + ' with <a href="/docs/phase2">Phase 2 docs</a>.</p>';
        });
    });
  </script>
</body>
</html>`)

		case "/api/article/42":
			w.Header().Set("Content-Type", "application/json")
			_ = json.MarshalWrite(w, map[string]any{
				"id":      42,
				"title":   "Anansi Phase 2 Rendered",
				"summary": "Captured via RenderSpec and parsed to Markdown",
			}, anansi.JSONMarshalOptions())

		case "/verify-state":
			cookieVal := "MISSING"
			if c, err := r.Cookie("rod_sess"); err == nil {
				cookieVal = c.Value
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			fmt.Fprintf(w, `<!doctype html>
<html>
<body>
  <div id="cookie-echo">%s</div>
  <div id="ls-echo"></div>
  <script>
    document.getElementById('ls-echo').textContent = window.localStorage.getItem('rod_token') || 'MISSING';
  </script>
</body>
</html>`, cookieVal)

		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	rodDL := arod.NewRenderDownloader(rodOpts...)
	t.Cleanup(func() { _ = rodDL.Close() })

	var (
		mu             sync.Mutex
		gotMarkdown    string
		gotXHRs        []arod.CapturedXHR
		gotScreenshot  []byte
		gotExported    *arod.StorageState
		gotVerifyHTML  string
		gotJSONLDCount int
		gotTitle       string
	)

	sp := &phase2Spider{
		name: "e2e-live-chromium-render-spec",
		seedFn: func(_ context.Context) iter.Seq2[*anansi.Request, error] {
			return anansi.SeedRequests(anansi.NewRequest(
				srv.URL+"/app",
				anansi.WithHandler("app"),
				arod.WithRenderSpec(arod.RenderSpec{
					WaitSelector:        "#app-ready",
					WaitSelectorTimeout: 5 * time.Second,
					Actions: []arod.RenderAction{
						{Type: arod.ActionClick, Selector: "#load-btn", Timeout: 5 * time.Second},
						{Type: arod.ActionWait, Selector: "#article-loaded", Timeout: 5 * time.Second},
					},
					CaptureXHRPatterns:  []string{"/api/article/*"},
					CaptureScreenshot:   true,
					ScreenshotFormat:    "png",
					CaptureStorageState: true,
				}),
			))
		},
		register: func(r *anansi.Router) {
			r.Handle("app", func(_ context.Context, sc *anansi.Scope, resp *anansi.Response) error {
				doc := selector.New(resp)
				md := doc.Markdown(selector.WithMarkdownMainContentOnly(true))
				meta := doc.MetaMap()
				lds := doc.JSONLD()

				xhrs := arod.CapturedXHRs(resp)
				shot := arod.Screenshot(resp)
				state, ok := arod.ExportedStorageState(resp)
				if !ok || state == nil {
					return errors.New("expected exported StorageState from RenderSpec")
				}

				mu.Lock()
				gotMarkdown = md
				gotXHRs = slices.Clone(xhrs)
				gotScreenshot = bytes.Clone(shot)
				gotExported = state
				gotJSONLDCount = len(lds)
				gotTitle = meta["title"]
				mu.Unlock()

				return sc.EmitRequest(anansi.NewRequest(
					srv.URL+"/verify-state",
					anansi.WithHandler("verify"),
					anansi.WithRender(true),
					arod.WithStorageState(*state),
				))
			})
			r.Handle("verify", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
				mu.Lock()
				gotVerifyHTML = string(resp.Body)
				mu.Unlock()
				return nil
			})
		},
	}

	eng := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithRenderDownloader(rodDL),
		anansi.WithDefaultMaxRetries(0),
		anansi.WithPollInterval(10*time.Millisecond),
	)
	t.Cleanup(func() { _ = eng.Close() })

	if err := eng.Run(ctx, sp); err != nil {
		t.Fatalf("Engine.Run with live Chromium failed: %v", err)
	}

	// Verify XHR capture.
	if len(gotXHRs) != 1 || gotXHRs[0].StatusCode != http.StatusOK || !strings.Contains(gotXHRs[0].URL, "/api/article/42") {
		t.Fatalf("unexpected captured XHRs: %+v", gotXHRs)
	}
	if !strings.Contains(string(gotXHRs[0].Body), `"Anansi Phase 2 Rendered"`) {
		t.Fatalf("unexpected captured XHR body: %q", string(gotXHRs[0].Body))
	}

	// Verify PNG screenshot.
	pngSig := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}
	if len(gotScreenshot) < len(pngSig) || !bytes.Equal(gotScreenshot[:len(pngSig)], pngSig) {
		t.Fatalf("expected valid PNG screenshot, got %d bytes", len(gotScreenshot))
	}

	// Verify exported StorageState (HttpOnly cookie + localStorage).
	if gotExported == nil || gotExported.LocalStorage["rod_token"] != "ls-token-99" {
		t.Fatalf("unexpected exported StorageState: %+v", gotExported)
	}
	foundCookie := false
	for _, c := range gotExported.Cookies {
		if c.Name == "rod_sess" && c.Value == "e2e-cookie-42" && c.HTTPOnly {
			foundCookie = true
		}
	}
	if !foundCookie {
		t.Fatalf("expected exported HttpOnly cookie rod_sess=e2e-cookie-42, got %+v", gotExported.Cookies)
	}

	// Verify exported StorageState re-injected cleanly into fresh incognito BrowserContext.
	if !strings.Contains(gotVerifyHTML, `<div id="cookie-echo">e2e-cookie-42</div>`) ||
		!strings.Contains(gotVerifyHTML, `<div id="ls-echo">ls-token-99</div>`) {
		t.Fatalf("StorageState re-injection failed in fresh incognito context:\n%s", gotVerifyHTML)
	}

	// Verify ext/selector structured extraction + Markdown on rendered HTML.
	if gotJSONLDCount != 1 || gotTitle != "Anansi Rod E2E" {
		t.Fatalf("unexpected selector metadata: jsonld=%d title=%q", gotJSONLDCount, gotTitle)
	}
	if strings.Contains(gotMarkdown, "Top Chrome Nav") {
		t.Fatalf("expected Markdown MainContentOnly to strip <nav> chrome, got:\n%s", gotMarkdown)
	}
	for _, want := range []string{
		"# Anansi Phase 2 Rendered",
		"Captured via RenderSpec and parsed to Markdown",
		"[Phase 2 docs](" + srv.URL + "/docs/phase2)",
	} {
		if !strings.Contains(gotMarkdown, want) {
			t.Fatalf("Markdown missing %q:\n%s", want, gotMarkdown)
		}
	}
}
