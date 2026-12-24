//go:build integration

package redis_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
)

func TestWave14_Integration_RealRedis(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("FreshnessStoreTTLAndConditionalDelta", func(t *testing.T) {
		client := newRealRedisClient(t)
		store, err := aredis.NewFreshnessStore(aredis.FreshnessStoreConfig{
			Client: client,
			Spider: "int-w14-fresh",
		})
		if err != nil {
			t.Fatalf("NewFreshnessStore: %v", err)
		}

		if err := store.Set(ctx, "k-ttl", &anansi.FreshnessEntry{ETag: `"e1"`, ContentHash: "h1"}, 150*time.Millisecond); err != nil {
			t.Fatalf("Set k-ttl: %v", err)
		}
		got, ok, err := store.Get(ctx, "k-ttl")
		if err != nil || !ok || got.ETag != `"e1"` {
			t.Fatalf("Get k-ttl = (%+v, %v, %v)", got, ok, err)
		}
		got.ETag = `"mut"`
		got2, ok, err := store.Get(ctx, "k-ttl")
		if err != nil || !ok || got2.ETag != `"e1"` {
			t.Fatalf("defensive copy check failed: (%+v, %v, %v)", got2, ok, err)
		}

		// Wait for real Redis PX expiration.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			_, hit, err := store.Get(ctx, "k-ttl")
			if err != nil {
				t.Fatalf("Get waiting expiry: %v", err)
			}
			if !hit {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if _, hit, err := store.Get(ctx, "k-ttl"); err != nil || hit {
			t.Fatalf("expected k-ttl to expire in live Redis, hit=%v err=%v", hit, err)
		}

		// Non-positive TTL has no expiry (PTTL == -1).
		if err := store.Set(ctx, "k-perm", &anansi.FreshnessEntry{ETag: `"perm"`}, 0); err != nil {
			t.Fatalf("Set k-perm: %v", err)
		}
		keys, err := client.Keys(ctx, store.Prefix()+":*").Result()
		if err != nil || len(keys) == 0 {
			t.Fatalf("Keys = (%v, %v)", keys, err)
		}
		if pttl, err := client.PTTL(ctx, keys[0]).Result(); err != nil || pttl != -1 {
			t.Fatalf("expected persistent key PTTL=-1, got %v err=%v", pttl, err)
		}

		// Wire with DeltaPipeline on live Redis.
		downstream := &recordingPipeline{}
		delta := anansi.NewDeltaPipeline(downstream, store, anansi.WithDeltaTTL(time.Minute))
		b := &anansi.ItemBatch{
			Table:      "items",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "val"},
			UniqueKeys: []string{"id"},
			RowCount:   1,
			Values:     [][]any{{"1"}, {"v1"}},
		}
		if err := delta.WriteBatch(ctx, b); err != nil {
			t.Fatalf("Delta WriteBatch 1: %v", err)
		}
		if err := delta.WriteBatch(ctx, b); err != nil {
			t.Fatalf("Delta WriteBatch 2: %v", err)
		}
		if len(downstream.batches) != 1 {
			t.Fatalf("expected 2nd identical batch suppressed, got %d batches", len(downstream.batches))
		}

		if err := store.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, _, err := store.Get(ctx, "k-perm"); !errors.Is(err, anansi.ErrFreshnessStoreClosed) {
			t.Fatalf("Get after Close = %v, want ErrFreshnessStoreClosed", err)
		}
		if err := client.Ping(ctx).Err(); err != nil {
			t.Fatalf("client closed unexpectedly: %v", err)
		}
	})

	t.Run("RobotsStoreAndRobotsGuard", func(t *testing.T) {
		client := newRealRedisClient(t)
		store, err := aredis.NewRobotsStore(aredis.RobotsStoreConfig{
			Client: client,
			Spider: "int-w14-robots",
		})
		if err != nil {
			t.Fatalf("NewRobotsStore: %v", err)
		}
		defer store.Close()

		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/robots.txt":
				hits.Add(1)
				_, _ = w.Write([]byte("User-agent: *\nDisallow: /blocked\n"))
			case "/ok":
				_, _ = w.Write([]byte("ok"))
			}
		}))
		defer srv.Close()

		dl := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(false))
		defer dl.Close()

		runOnce := func(name string) []string {
			var mu sync.Mutex
			var out []string
			guard := anansi.NewRobotsGuard(anansi.WithRobotsStore(store), anansi.WithRobotsTTL(time.Minute))
			eng := anansi.NewEngine(
				anansi.WithDownloader(dl),
				anansi.WithRobotsGuard(guard),
				anansi.WithConcurrency(1),
				anansi.WithDefaultMaxRetries(0),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()
			spider := &wave14TestSpider{
				name: name,
				seeds: []*anansi.Request{
					anansi.NewRequest(srv.URL+"/blocked", anansi.WithHandler("p")),
					anansi.NewRequest(srv.URL+"/ok", anansi.WithHandler("p")),
				},
				register: func(r *anansi.Router) {
					r.Handle("p", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
						mu.Lock()
						out = append(out, resp.URL)
						mu.Unlock()
						return nil
					})
				},
			}
			if err := eng.Run(ctx, spider); err != nil {
				t.Fatalf("eng.Run: %v", err)
			}
			return out
		}

		if got := runOnce("int-robots-1"); !slices.Equal(got, []string{srv.URL + "/ok"}) {
			t.Fatalf("run 1 visited = %v, want [%s/ok]", got, srv.URL)
		}
		if got := runOnce("int-robots-2"); !slices.Equal(got, []string{srv.URL + "/ok"}) {
			t.Fatalf("run 2 visited = %v, want [%s/ok]", got, srv.URL)
		}
		if hits.Load() != 1 {
			t.Fatalf("expected 1 total /robots.txt fetch across 2 engines sharing live Redis store, got %d", hits.Load())
		}

		// Oversized body (> 512 KiB) rejected.
		over := bytes.Repeat([]byte("x"), (512<<10)+1)
		if err := store.Set(ctx, "https://big.example", &anansi.RobotsCacheEntry{Body: over, StatusCode: 200}, time.Minute); !errors.Is(err, aredis.ErrPayloadTooLarge) {
			t.Fatalf("Set oversized body err = %v, want ErrPayloadTooLarge", err)
		}
	})

	t.Run("StreamPipelineChunkedXAddAndMaxLenApprox", func(t *testing.T) {
		client := newRealRedisClient(t)
		pipe, err := aredis.NewStreamPipeline(
			aredis.StreamPipelineConfig{Client: client, Spider: "int-w14-stream"},
			aredis.WithStreamMaxLen(50),
			aredis.WithStreamChunkSize(64),
		)
		if err != nil {
			t.Fatalf("NewStreamPipeline: %v", err)
		}

		const totalRows = 400
		ids := make([]any, totalRows)
		vals := make([]any, totalRows)
		for i := range totalRows {
			ids[i] = i
			vals[i] = "payload-row"
		}
		batch := &anansi.ItemBatch{
			Table:      "events",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "body"},
			UniqueKeys: []string{"id"},
			RowCount:   totalRows,
			Values:     [][]any{ids, vals},
		}
		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}

		streamKey := pipe.StreamKeyFor("events")
		xlen, err := client.XLen(ctx, streamKey).Result()
		if err != nil {
			t.Fatalf("XLen: %v", err)
		}
		// Real Redis MAXLEN ~ 50 trims whole stream macro-nodes; length must be
		// >= 50 and well below totalRows (400).
		if xlen < 50 || xlen >= totalRows {
			t.Fatalf("XLen after 400 writes with MAXLEN ~ 50 = %d, want in [50, %d)", xlen, totalRows)
		}

		// Verify last entry decodes cleanly via UnmarshalWire[StreamRecord].
		rev, err := client.XRevRangeN(ctx, streamKey, "+", "-", 1).Result()
		if err != nil || len(rev) != 1 {
			t.Fatalf("XRevRangeN = (%d, %v)", len(rev), err)
		}
		rec, err := anansi.UnmarshalWire[aredis.StreamRecord]([]byte(rev[0].Values["w"].(string)))
		if err != nil {
			t.Fatalf("UnmarshalWire: %v", err)
		}
		if rec.Table != "events" || rec.Op != "save" || len(rec.Values) != 2 {
			t.Fatalf("unexpected decoded StreamRecord: %+v", rec)
		}

		if err := pipe.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := pipe.WriteBatch(ctx, batch); !errors.Is(err, anansi.ErrPipelineClosed) {
			t.Fatalf("WriteBatch after Close = %v, want ErrPipelineClosed", err)
		}
	})

	t.Run("RateLimiterSoftBlockAIMDParityLiveRedis", func(t *testing.T) {
		client := newRealRedisClient(t)
		clk := newFakeClock(time.Unix(1_760_000_000, 0))

		memRL := anansi.NewMemoryRateLimiter(
			anansi.WithLimiterMaxInlineWait(0),
			anansi.WithRateLimiterClock(clk.Now),
		)
		defer memRL.Close()

		redisRL, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
			Client:       client,
			Spider:       "int-w14-sb",
			NoInlineWait: true,
			Clock:        clk.Now,
		})
		if err != nil {
			t.Fatalf("NewRateLimiter: %v", err)
		}
		defer redisRL.Close()

		c := anansi.RateConstraint{
			Scope: anansi.ScopeDomain,
			Key:   "live-waf.example",
			Rule: anansi.RateRule{
				Rate:  10,
				Burst: 1,
				Adaptive: anansi.AdaptiveConfig{
					Enabled:        true,
					MinRate:        2,
					MaxRate:        10,
					AdditiveStep:   1,
					Beta:           0.5,
					CooldownWindow: 3 * time.Second,
				},
			},
		}

		// HTTP 200 with SoftBlock=true and RetryAfter=0 must halve rate 10 -> 5
		// and apply Adaptive.CooldownWindow in live Redis Lua identically to MemoryRateLimiter.
		fb := anansi.RateFeedback{
			Constraints: []anansi.RateConstraint{c},
			StatusCode:  http.StatusOK,
			SoftBlock:   true,
		}
		if err := memRL.Observe(ctx, fb); err != nil {
			t.Fatalf("memRL.Observe: %v", err)
		}
		if err := redisRL.Observe(ctx, fb); err != nil {
			t.Fatalf("redisRL.Observe: %v", err)
		}

		memRate, memOK := memRL.EffectiveRate(c.Scope, c.Key)
		redisRate, redisOK, err := redisRL.EffectiveRate(ctx, c.Scope, c.Key)
		if err != nil {
			t.Fatalf("redisRL.EffectiveRate: %v", err)
		}
		if !memOK || !redisOK || memRate != 5.0 || redisRate != memRate {
			t.Fatalf("live Redis SoftBlock AIMD mismatch: mem=(%v,%v) redis=(%v,%v) want 5.0",
				memRate, memOK, redisRate, redisOK)
		}

		memDec, err := memRL.PeekPacing(ctx, []anansi.RateConstraint{c})
		if err != nil {
			t.Fatalf("memRL.PeekPacing: %v", err)
		}
		redisDec, err := redisRL.PeekPacing(ctx, []anansi.RateConstraint{c})
		if err != nil {
			t.Fatalf("redisRL.PeekPacing: %v", err)
		}
		if memDec.Allowed || redisDec.Allowed || redisDec.Wait < 2900*time.Millisecond {
			t.Fatalf("expected ~3s cooldown after SoftBlock: mem=%+v redis=%+v", memDec, redisDec)
		}
	})
}
