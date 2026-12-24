package redis_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"iter"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

type pipelineBatchCountHook struct {
	mu        sync.Mutex
	pipelines int
	xadds     int
}

func (h *pipelineBatchCountHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }
func (h *pipelineBatchCountHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return next
}
func (h *pipelineBatchCountHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []goredis.Cmder) error {
		xaddInBatch := 0
		for _, c := range cmds {
			if c.Name() == "xadd" {
				xaddInBatch++
			}
		}
		if xaddInBatch > 0 {
			h.mu.Lock()
			h.pipelines++
			h.xadds += xaddInBatch
			h.mu.Unlock()
		}
		return next(ctx, cmds)
	}
}

type recordingPipeline struct {
	mu      sync.Mutex
	batches []*anansi.ItemBatch
	failErr error
}

func (p *recordingPipeline) WriteBatch(_ context.Context, batch *anansi.ItemBatch) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failErr != nil {
		return p.failErr
	}
	p.batches = append(p.batches, batch)
	return nil
}

func (p *recordingPipeline) Close() error { return nil }

type wave14TestSpider struct {
	name     string
	seeds    []*anansi.Request
	register func(r *anansi.Router)
}

func (s *wave14TestSpider) Name() string { return s.name }
func (s *wave14TestSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		for _, req := range s.seeds {
			if !yield(req, nil) {
				return
			}
		}
	}
}
func (s *wave14TestSpider) Register(r *anansi.Router) { s.register(r) }

func TestWave14_FreshnessStoreCRUDTTLCopyCloseAndWiring(t *testing.T) {
	mr, client := newTestMiniRedis(t)
	ctx := context.Background()

	if _, err := aredis.NewFreshnessStore(aredis.FreshnessStoreConfig{}); !errors.Is(err, aredis.ErrNilClient) {
		t.Fatalf("nil client err = %v, want ErrNilClient", err)
	}

	store, err := aredis.NewFreshnessStore(aredis.FreshnessStoreConfig{
		Client: client,
		Spider: "my{bad}%spider}",
	})
	if err != nil {
		t.Fatalf("NewFreshnessStore: %v", err)
	}

	wantPrefix := "{anansi:my%7Bbad%7D%25spider%7D:freshness}"
	if got := store.Prefix(); got != wantPrefix {
		t.Fatalf("Prefix() = %q, want %q", got, wantPrefix)
	}

	// Miss on absent key.
	if got, ok, err := store.Get(ctx, "missing"); err != nil || ok || got != nil {
		t.Fatalf("Get missing = (%+v, %v, %v), want (nil, false, nil)", got, ok, err)
	}

	// Set with positive TTL, verify exact cluster-safe hashed key and defensive copies.
	now := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	in := &anansi.FreshnessEntry{
		ETag:         `"v1"`,
		LastModified: "Fri, 01 May 2026 10:00:00 GMT",
		ContentHash:  "sha256:abc",
		UpdatedAt:    now,
	}
	if err := store.Set(ctx, "item:1", in, 5*time.Second); err != nil {
		t.Fatalf("Set: %v", err)
	}
	// Mutate caller input after Set.
	in.ETag = `"mutated-input"`

	sum := sha256.Sum256([]byte("item:1"))
	wantRedisKey := wantPrefix + ":" + hex.EncodeToString(sum[:])
	if !mr.Exists(wantRedisKey) {
		t.Fatalf("expected Redis key %q to exist", wantRedisKey)
	}
	if pttl, err := client.PTTL(ctx, wantRedisKey).Result(); err != nil || pttl <= 0 || pttl > 5*time.Second {
		t.Fatalf("PTTL = (%v, %v), want in (0, 5s]", pttl, err)
	}

	got1, ok, err := store.Get(ctx, "item:1")
	if err != nil || !ok || got1 == nil {
		t.Fatalf("Get item:1 = (%+v, %v, %v)", got1, ok, err)
	}
	if got1.ETag != `"v1"` || got1.LastModified != "Fri, 01 May 2026 10:00:00 GMT" || got1.ContentHash != "sha256:abc" || !got1.UpdatedAt.Equal(now) {
		t.Fatalf("Get item:1 mismatch: %+v", got1)
	}

	// Mutate returned copy and ensure subsequent Get is unaffected.
	got1.ETag = `"mutated-output"`
	got2, ok, err := store.Get(ctx, "item:1")
	if err != nil || !ok || got2.ETag != `"v1"` {
		t.Fatalf("defensive copy violated: got %+v ok=%v err=%v", got2, ok, err)
	}

	// TTL expiry via miniredis fast-forward.
	mr.FastForward(6 * time.Second)
	if got, ok, err := store.Get(ctx, "item:1"); err != nil || ok || got != nil {
		t.Fatalf("Get after expiry = (%+v, %v, %v), want miss", got, ok, err)
	}

	// Non-positive TTL stores without expiration.
	if err := store.Set(ctx, "item:forever", &anansi.FreshnessEntry{ETag: `"perm"`}, 0); err != nil {
		t.Fatalf("Set ttl=0: %v", err)
	}
	sumPerm := sha256.Sum256([]byte("item:forever"))
	permKey := wantPrefix + ":" + hex.EncodeToString(sumPerm[:])
	if ttl := mr.TTL(permKey); ttl != 0 {
		t.Fatalf("expected no expiration for ttl=0, got mr.TTL=%v", ttl)
	}
	mr.FastForward(24 * time.Hour)
	if got, ok, err := store.Get(ctx, "item:forever"); err != nil || !ok || got.ETag != `"perm"` {
		t.Fatalf("Get ttl=0 after 24h = (%+v, %v, %v), want hit", got, ok, err)
	}

	// Wiring with ConditionalFetchMiddleware.
	t.Run("ConditionalFetchMiddleware", func(t *testing.T) {
		var sawIfNoneMatch atomic.Value
		var callCount atomic.Int32
		mw := anansi.ConditionalFetchMiddleware(store,
			anansi.WithConditionalTTL(time.Minute),
			anansi.WithConditionalDropNotModified(true),
		)
		next := mw(func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			n := callCount.Add(1)
			if inm := a.Request.Headers.Get("If-None-Match"); inm != "" {
				sawIfNoneMatch.Store(inm)
				return &anansi.Response{
					Request:    a.Request,
					StatusCode: http.StatusNotModified,
					URL:        a.Request.URL,
				}, nil
			}
			h := make(http.Header)
			h.Set("ETag", `"etag-redis-1"`)
			return &anansi.Response{
				Request:    a.Request,
				StatusCode: http.StatusOK,
				URL:        a.Request.URL,
				Headers:    h,
				Body:       []byte("hello-" + string(rune('0'+n))),
			}, nil
		})

		req := anansi.NewRequest("https://cond.example/page")
		resp1, err := next(ctx, &anansi.Attempt{Request: req})
		if err != nil || resp1.StatusCode != http.StatusOK {
			t.Fatalf("1st conditional fetch = (%+v, %v), want 200", resp1, err)
		}
		resp2, err := next(ctx, &anansi.Attempt{Request: anansi.NewRequest("https://cond.example/page")})
		if !errors.Is(err, anansi.ErrDrop) || resp2 != nil {
			t.Fatalf("2nd conditional fetch = (%+v, %v), want (nil, ErrDrop)", resp2, err)
		}
		if got, _ := sawIfNoneMatch.Load().(string); got != `"etag-redis-1"` {
			t.Fatalf("If-None-Match = %q, want %q", got, `"etag-redis-1"`)
		}
	})

	// Wiring with DeltaPipeline.
	t.Run("DeltaPipeline", func(t *testing.T) {
		downstream := &recordingPipeline{}
		delta := anansi.NewDeltaPipeline(downstream, store, anansi.WithDeltaTTL(time.Minute))

		batch1 := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "price"},
			UniqueKeys: []string{"id"},
			RowCount:   2,
			Values: [][]any{
				{"sku-1", "sku-2"},
				{100, 200},
			},
		}
		if err := delta.WriteBatch(ctx, batch1); err != nil {
			t.Fatalf("WriteBatch 1: %v", err)
		}
		if len(downstream.batches) != 1 || downstream.batches[0].RowCount != 2 {
			t.Fatalf("expected 2 rows written on first batch, got %+v", downstream.batches)
		}

		// Identical batch suppressed via Redis FreshnessStore.
		if err := delta.WriteBatch(ctx, batch1); err != nil {
			t.Fatalf("WriteBatch 2: %v", err)
		}
		if len(downstream.batches) != 1 {
			t.Fatalf("expected unchanged batch suppressed, got %d batches", len(downstream.batches))
		}

		// Modified row forwarded.
		batch3 := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "price"},
			UniqueKeys: []string{"id"},
			RowCount:   2,
			Values: [][]any{
				{"sku-1", "sku-2"},
				{100, 250},
			},
		}
		if err := delta.WriteBatch(ctx, batch3); err != nil {
			t.Fatalf("WriteBatch 3: %v", err)
		}
		if len(downstream.batches) != 2 || downstream.batches[1].RowCount != 1 || downstream.batches[1].Values[0][0] != "sku-2" {
			t.Fatalf("expected only sku-2 forwarded, got %+v", downstream.batches)
		}
	})

	// Idempotent non-owning Close fails closed with ErrFreshnessStoreClosed.
	if err := store.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
	if _, _, err := store.Get(ctx, "item:forever"); !errors.Is(err, anansi.ErrFreshnessStoreClosed) {
		t.Fatalf("Get after Close err = %v, want ErrFreshnessStoreClosed", err)
	}
	if err := store.Set(ctx, "item:x", &anansi.FreshnessEntry{ETag: "x"}, time.Minute); !errors.Is(err, anansi.ErrFreshnessStoreClosed) {
		t.Fatalf("Set after Close err = %v, want ErrFreshnessStoreClosed", err)
	}
	// Non-owning: Redis client remains usable.
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("caller Redis client closed by FreshnessStore.Close: %v", err)
	}
}

func TestWave14_RobotsStoreCanonicalOriginCapTTLCloseAndGuard(t *testing.T) {
	mr, client := newTestMiniRedis(t)
	ctx := context.Background()

	if _, err := aredis.NewRobotsStore(aredis.RobotsStoreConfig{}); !errors.Is(err, aredis.ErrNilClient) {
		t.Fatalf("nil client err = %v, want ErrNilClient", err)
	}

	store, err := aredis.NewRobotsStore(aredis.RobotsStoreConfig{
		Client: client,
		Spider: "bot{1}%a}",
	})
	if err != nil {
		t.Fatalf("NewRobotsStore: %v", err)
	}

	wantPrefix := "{anansi:bot%7B1%7D%25a%7D:robots}"
	if got := store.Prefix(); got != wantPrefix {
		t.Fatalf("Prefix() = %q, want %q", got, wantPrefix)
	}

	// Origin canonicalization: uppercase, default :443, trailing dot, path all resolve to same key.
	body := []byte("User-agent: *\nDisallow: /private/\n")
	in := &anansi.RobotsCacheEntry{
		Body:       append([]byte(nil), body...),
		StatusCode: http.StatusOK,
		FetchedAt:  time.Now().UTC(),
	}
	if err := store.Set(ctx, "HTTPS://Example.COM:443/ignored", in, 5*time.Second); err != nil {
		t.Fatalf("Set: %v", err)
	}
	in.Body[0] = 'X' // mutate caller slice after Set

	sum := sha256.Sum256([]byte("https://example.com"))
	wantKey := wantPrefix + ":" + hex.EncodeToString(sum[:])
	if !mr.Exists(wantKey) {
		t.Fatalf("expected canonical Redis key %q to exist", wantKey)
	}

	for _, variant := range []string{"https://example.com", "https://EXAMPLE.com.", "https://example.com:443"} {
		got, ok, err := store.Get(ctx, variant)
		if err != nil || !ok || !bytes.Equal(got.Body, body) {
			t.Fatalf("Get(%q) = (%+v, %v, %v), want body %q", variant, got, ok, err, body)
		}
		got.Body[0] = 'Z' // mutate returned copy
	}
	// Non-default port must NOT collide.
	if got, ok, err := store.Get(ctx, "https://example.com:8443"); err != nil || ok || got != nil {
		t.Fatalf("Get non-default port = (%+v, %v, %v), want miss", got, ok, err)
	}

	// Body cap enforcement: 512 KiB allowed, 512 KiB + 1 byte rejected.
	atLimit := bytes.Repeat([]byte("a"), 512<<10)
	if err := store.Set(ctx, "https://limit.example", &anansi.RobotsCacheEntry{Body: atLimit, StatusCode: 200}, time.Minute); err != nil {
		t.Fatalf("Set 512 KiB failed: %v", err)
	}
	overLimit := bytes.Repeat([]byte("a"), (512<<10)+1)
	if err := store.Set(ctx, "https://over.example", &anansi.RobotsCacheEntry{Body: overLimit, StatusCode: 200}, time.Minute); !errors.Is(err, aredis.ErrPayloadTooLarge) {
		t.Fatalf("Set 512 KiB + 1 err = %v, want ErrPayloadTooLarge", err)
	}

	// TTL expiry.
	mr.FastForward(6 * time.Second)
	if got, ok, err := store.Get(ctx, "https://example.com"); err != nil || ok || got != nil {
		t.Fatalf("Get after TTL expiry = (%+v, %v, %v), want miss", got, ok, err)
	}

	// Wiring with anansi.NewRobotsGuard(anansi.WithRobotsStore(store)).
	t.Run("RobotsGuardIntegration", func(t *testing.T) {
		var robotsHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/robots.txt":
				robotsHits.Add(1)
				_, _ = w.Write([]byte("User-agent: *\nDisallow: /secret\n"))
			case "/public":
				_, _ = w.Write([]byte("ok-public"))
			case "/secret":
				_, _ = w.Write([]byte("should-not-reach"))
			}
		}))
		defer srv.Close()

		dl := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(false))
		defer dl.Close()

		runWithGuard := func(name string) []string {
			guard := anansi.NewRobotsGuard(
				anansi.WithRobotsStore(store),
				anansi.WithRobotsTTL(time.Minute),
			)
			var visited []string
			var mu sync.Mutex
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
					anansi.NewRequest(srv.URL+"/secret", anansi.WithHandler("page")),
					anansi.NewRequest(srv.URL+"/public", anansi.WithHandler("page")),
				},
				register: func(r *anansi.Router) {
					r.Handle("page", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
						mu.Lock()
						visited = append(visited, resp.URL)
						mu.Unlock()
						return nil
					})
				},
			}
			if err := eng.Run(ctx, spider); err != nil {
				t.Fatalf("%s Run: %v", name, err)
			}
			return visited
		}

		if visited := runWithGuard("robots-run-1"); !slices.Equal(visited, []string{srv.URL + "/public"}) {
			t.Fatalf("visited = %v, want [%s/public]", visited, srv.URL)
		}
		if robotsHits.Load() != 1 {
			t.Fatalf("robotsHits after run 1 = %d, want 1", robotsHits.Load())
		}

		// A second RobotsGuard sharing the same Redis RobotsStore serves from Redis with 0 HTTP fetches.
		if visited := runWithGuard("robots-run-2"); !slices.Equal(visited, []string{srv.URL + "/public"}) {
			t.Fatalf("run 2 visited = %v, want [%s/public]", visited, srv.URL)
		}
		if robotsHits.Load() != 1 {
			t.Fatalf("expected 0 new /robots.txt fetches on warm Redis store, got total=%d", robotsHits.Load())
		}
	})

	// Close fails closed without closing caller's Redis client.
	if err := store.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
	if _, _, err := store.Get(ctx, "https://example.com"); !errors.Is(err, aredis.ErrClosed) {
		t.Fatalf("Get after Close err = %v, want ErrClosed", err)
	}
	if err := store.Set(ctx, "https://example.com", in, time.Minute); !errors.Is(err, aredis.ErrClosed) {
		t.Fatalf("Set after Close err = %v, want ErrClosed", err)
	}
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("caller Redis client closed by RobotsStore.Close: %v", err)
	}
}

func TestWave14_StreamPipelineSaveUpdateChunkingMaxLenAndClose(t *testing.T) {
	_, client := newTestMiniRedis(t)
	hook := &pipelineBatchCountHook{}
	client.AddHook(hook)
	ctx := context.Background()

	if _, err := aredis.NewStreamPipeline(aredis.StreamPipelineConfig{}); !errors.Is(err, aredis.ErrNilClient) {
		t.Fatalf("nil client err = %v, want ErrNilClient", err)
	}

	pipe, err := aredis.NewStreamPipeline(
		aredis.StreamPipelineConfig{Client: client, Spider: "sp{1}"},
		aredis.WithStreamMaxLen(4),
		aredis.WithStreamChunkSize(2),
	)
	if err != nil {
		t.Fatalf("NewStreamPipeline: %v", err)
	}

	wantKey := "{anansi:sp%7B1%7D:items}:articles"
	if got := pipe.StreamKeyFor("articles"); got != wantKey {
		t.Fatalf("StreamKeyFor = %q, want %q", got, wantKey)
	}

	// Malformed batch rejected via SSOT anansi.ValidateItemBatch.
	badBatch := &anansi.ItemBatch{
		Table:    "articles",
		Columns:  []string{"id", "title"},
		RowCount: 2,
		Values:   [][]any{{"1"}}, // wrong column count
	}
	if err := pipe.WriteBatch(ctx, badBatch); err == nil {
		t.Fatal("expected ValidateItemBatch error on malformed batch")
	}

	// Write 5 rows with chunkSize=2 and maxLen=4 -> 3 pipelines, 5 XADDs, trimmed to 4.
	saveBatch := &anansi.ItemBatch{
		Table:      "articles",
		Op:         anansi.OpSave,
		Columns:    []string{"id", "title", "elapsed"},
		UniqueKeys: []string{"id"},
		RowCount:   5,
		Values: [][]any{
			{"a1", "a2", "a3", "a4", "a5"},
			{"t1", "t2", "t3", "t4", "t5"},
			{10 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond, 40 * time.Millisecond, 50 * time.Millisecond},
		},
	}
	if err := pipe.WriteBatch(ctx, saveBatch); err != nil {
		t.Fatalf("WriteBatch OpSave: %v", err)
	}

	hook.mu.Lock()
	gotPipelines, gotXAdds := hook.pipelines, hook.xadds
	hook.mu.Unlock()
	if gotPipelines != 3 || gotXAdds != 5 {
		t.Fatalf("chunked pipelining counts = (pipelines=%d, xadds=%d), want (3, 5)", gotPipelines, gotXAdds)
	}

	msgs, err := client.XRange(ctx, wantKey, "-", "+").Result()
	if err != nil {
		t.Fatalf("XRange: %v", err)
	}
	if len(msgs) != 4 {
		t.Fatalf("XRange len = %d, want 4 after MAXLEN ~ 4", len(msgs))
	}
	// Latest message should be a5 with OpSave ("save") and exact WireEnvelope payload.
	lastRaw, ok := msgs[len(msgs)-1].Values["w"].(string)
	if !ok {
		t.Fatalf("missing wire field 'w' in %+v", msgs[len(msgs)-1].Values)
	}
	rec, err := anansi.UnmarshalWire[aredis.StreamRecord]([]byte(lastRaw))
	if err != nil {
		t.Fatalf("UnmarshalWire StreamRecord: %v", err)
	}
	if rec.Table != "articles" || rec.Op != "save" || !slices.Equal(rec.Columns, []string{"id", "title", "elapsed"}) {
		t.Fatalf("unexpected StreamRecord metadata: %+v", rec)
	}
	if len(rec.Values) != 3 || rec.Values[0] != "a5" || rec.Values[1] != "t5" {
		t.Fatalf("unexpected StreamRecord values: %+v", rec.Values)
	}

	// Custom stream key + OpUpdate.
	updPipe, err := aredis.NewStreamPipeline(
		aredis.StreamPipelineConfig{Client: client, Spider: "sp"},
		aredis.WithStreamKey("{anansi:custom}:updates"),
	)
	if err != nil {
		t.Fatalf("NewStreamPipeline custom: %v", err)
	}
	updBatch := &anansi.ItemBatch{
		Table:      "articles",
		Op:         anansi.OpUpdate,
		Columns:    []string{"id", "title"},
		UniqueKeys: []string{"id"},
		UpdateCols: []string{"title"},
		RowCount:   1,
		Values:     [][]any{{"a5"}, {"t5-updated"}},
	}
	if err := updPipe.WriteBatch(ctx, updBatch); err != nil {
		t.Fatalf("WriteBatch OpUpdate: %v", err)
	}
	updMsgs, err := client.XRange(ctx, "{anansi:custom}:updates", "-", "+").Result()
	if err != nil || len(updMsgs) != 1 {
		t.Fatalf("XRange updates = (%d, %v), want 1", len(updMsgs), err)
	}
	updRec, err := anansi.UnmarshalWire[aredis.StreamRecord]([]byte(updMsgs[0].Values["w"].(string)))
	if err != nil {
		t.Fatalf("UnmarshalWire update: %v", err)
	}
	if updRec.Op != "update" || !slices.Equal(updRec.UniqueKeys, []string{"id"}) || !slices.Equal(updRec.UpdateCols, []string{"title"}) {
		t.Fatalf("unexpected update StreamRecord: %+v", updRec)
	}

	// Close idempotent, non-owning, returns anansi.ErrPipelineClosed.
	if err := pipe.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}
	if err := pipe.Close(); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
	if err := pipe.WriteBatch(ctx, saveBatch); !errors.Is(err, anansi.ErrPipelineClosed) {
		t.Fatalf("WriteBatch after Close err = %v, want ErrPipelineClosed", err)
	}
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("caller Redis client closed by StreamPipeline.Close: %v", err)
	}
}

func TestWave14_RateLimiterSoftBlockAIMDParityWithMemory(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	memRL := anansi.NewMemoryRateLimiter(
		anansi.WithLimiterMaxInlineWait(0),
		anansi.WithRateLimiterClock(clk.Now),
	)
	defer memRL.Close()

	redisRL, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client:       client,
		Spider:       "w14-softblock",
		NoInlineWait: true,
		Clock:        clk.Now,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	defer redisRL.Close()

	c := anansi.RateConstraint{
		Scope: anansi.ScopeDomain,
		Key:   "waf.example",
		Rule: anansi.RateRule{
			Rate:  10,
			Burst: 1,
			Adaptive: anansi.AdaptiveConfig{
				Enabled:        true,
				MinRate:        2,
				MaxRate:        10,
				AdditiveStep:   1,
				Beta:           0.5,
				CooldownWindow: 2 * time.Second,
			},
		},
	}

	steps := []struct {
		name     string
		feedback anansi.RateFeedback
		wantRate float64
		wantWait time.Duration
	}{
		{
			name: "HTTP200_SoftBlock_NoRetryAfter",
			feedback: anansi.RateFeedback{
				Constraints: []anansi.RateConstraint{c},
				StatusCode:  http.StatusOK,
				SoftBlock:   true,
			},
			wantRate: 5.0,
			wantWait: 2 * time.Second, // Adaptive.CooldownWindow applied
		},
		{
			name: "HTTP200_Healthy_Recovers",
			feedback: anansi.RateFeedback{
				Constraints: []anansi.RateConstraint{c},
				StatusCode:  http.StatusOK,
			},
			wantRate: 6.0,
		},
		{
			name: "HTTP200_SoftBlock_WithRetryAfter",
			feedback: anansi.RateFeedback{
				Constraints: []anansi.RateConstraint{c},
				StatusCode:  http.StatusOK,
				SoftBlock:   true,
				RetryAfter:  4 * time.Second,
			},
			wantRate: 3.0,
			wantWait: 4 * time.Second,
		},
		{
			name: "HTTP200_SoftBlockError_DetectedViaErr",
			feedback: anansi.RateFeedback{
				Constraints: []anansi.RateConstraint{c},
				StatusCode:  http.StatusOK,
				Err:         anansi.SoftBlock("captcha interstitial", anansi.WithSoftBlockStatus(http.StatusOK)),
			},
			wantRate: 2.0, // clamped to MinRate=2
		},
	}

	for _, tc := range steps {
		t.Run(tc.name, func(t *testing.T) {
			if err := memRL.Observe(ctx, tc.feedback); err != nil {
				t.Fatalf("memRL.Observe: %v", err)
			}
			if err := redisRL.Observe(ctx, tc.feedback); err != nil {
				t.Fatalf("redisRL.Observe: %v", err)
			}

			memRate, memOK := memRL.EffectiveRate(c.Scope, c.Key)
			redisRate, redisOK, err := redisRL.EffectiveRate(ctx, c.Scope, c.Key)
			if err != nil {
				t.Fatalf("redisRL.EffectiveRate: %v", err)
			}
			if !memOK || !redisOK || memRate != tc.wantRate || redisRate != memRate {
				t.Fatalf("rate mismatch: mem=(%v,%v) redis=(%v,%v) want=%v",
					memRate, memOK, redisRate, redisOK, tc.wantRate)
			}

			if tc.wantWait > 0 {
				memDec, err := memRL.PeekPacing(ctx, []anansi.RateConstraint{c})
				if err != nil {
					t.Fatalf("memRL.PeekPacing: %v", err)
				}
				redisDec, err := redisRL.PeekPacing(ctx, []anansi.RateConstraint{c})
				if err != nil {
					t.Fatalf("redisRL.PeekPacing: %v", err)
				}
				if memDec.Allowed || redisDec.Allowed {
					t.Fatalf("expected cooldown denial: mem=%+v redis=%+v", memDec, redisDec)
				}
				if redisDec.Wait < tc.wantWait-50*time.Millisecond || memDec.Wait < tc.wantWait-50*time.Millisecond {
					t.Fatalf("expected wait >= %v, got mem=%v redis=%v", tc.wantWait, memDec.Wait, redisDec.Wait)
				}
			}
			// Advance past cooldown before next step.
			clk.Advance(10 * time.Second)
		})
	}
}
