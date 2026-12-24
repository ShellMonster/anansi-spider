//go:build integration

package redis_test

import (
	"bufio"
	"context"
	"encoding/csv"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
)

type e2eRedisItem struct {
	ID    int64  `anansi:"id,unique" json:"id"`
	Title string `anansi:"title,update" json:"title"`
	URL   string `anansi:"url" json:"url"`
}

func (e2eRedisItem) TableName() string { return "items" }

type e2eRedisDetailPayload struct {
	ID    int64  `json:"id"`
	Title string `json:"title"`
}

type e2eRedisSpider struct {
	name     string
	seeds    []*anansi.Request
	register func(r *anansi.Router)
}

func (s *e2eRedisSpider) Name() string { return s.name }

func (s *e2eRedisSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		for _, req := range s.seeds {
			if !yield(req, nil) {
				return
			}
		}
	}
}

func (s *e2eRedisSpider) Register(r *anansi.Router) { s.register(r) }

// frontierSpy embeds *aredis.Frontier (preserving anansi.CountingFrontier) while
// recording PopBatch leases and NackBatch decisions for invariant verification.
type frontierSpy struct {
	*aredis.Frontier
	mu     sync.Mutex
	popped []anansi.Lease
	nacks  []anansi.NackDecision
}

var _ anansi.CountingFrontier = (*frontierSpy)(nil)

func (s *frontierSpy) PopBatch(ctx context.Context, params anansi.PopParams) ([]anansi.Lease, error) {
	leases, err := s.Frontier.PopBatch(ctx, params)
	if len(leases) > 0 {
		s.mu.Lock()
		s.popped = append(s.popped, leases...)
		s.mu.Unlock()
	}
	return leases, err
}

func (s *frontierSpy) NackBatch(ctx context.Context, decisions []anansi.NackDecision) error {
	if len(decisions) > 0 {
		s.mu.Lock()
		s.nacks = append(s.nacks, decisions...)
		s.mu.Unlock()
	}
	return s.Frontier.NackBatch(ctx, decisions)
}

// rateLimiterSpy embeds *aredis.RateLimiter (preserving anansi.PacingPeeker)
// while capturing Observe feedback and immediate post-Observe PeekPacing state.
type rateLimiterSpy struct {
	*aredis.RateLimiter
	mu                  sync.Mutex
	observed            []anansi.RateFeedback
	post429PeekDecision *anansi.PaceDecision
}

var _ anansi.PacingPeeker = (*rateLimiterSpy)(nil)

func (s *rateLimiterSpy) Observe(ctx context.Context, fb anansi.RateFeedback) error {
	err := s.RateLimiter.Observe(ctx, fb)
	var peek *anansi.PaceDecision
	if err == nil && fb.StatusCode == http.StatusTooManyRequests && len(fb.Constraints) > 0 {
		if dec, peekErr := s.RateLimiter.PeekPacing(ctx, fb.Constraints); peekErr == nil {
			peek = &dec
		}
	}
	s.mu.Lock()
	s.observed = append(s.observed, fb)
	if peek != nil && s.post429PeekDecision == nil {
		s.post429PeekDecision = peek
	}
	s.mu.Unlock()
	return err
}

func TestIntegrationE2ERedisMultiStageCrawlAndPostAckBloom(t *testing.T) {
	client := newRealRedisClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var (
		listHits   atomic.Int32
		detailHits [4]atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/list":
			listHits.Add(1)
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = io.WriteString(w, `<!doctype html><html><body>
				<a href="/item/1">Item 1</a>
				<a href="/item/2">Item 2</a>
				<a href="/item/3">Item 3</a>
				<a href="/item/1">Duplicate Item 1</a>
			</body></html>`)
		case "/item/1", "/item/2", "/item/3":
			id, _ := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/item/"))
			detailHits[id].Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"id":%d,"title":"Redis Item %d"}`, id, id)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	const spiderName = "e2e-redis-crawl"

	frontier, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: spiderName,
		Shards: 4,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer frontier.Close()

	rl, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client:        client,
		Spider:        spiderName,
		MaxInlineWait: 250 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	defer rl.Close()

	bf, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:        client,
		Spider:        spiderName,
		Mode:          anansi.BloomAuto,
		ExpectedItems: 10000,
		FPRate:        0.001,
	})
	if err != nil {
		t.Fatalf("NewBloomFilter: %v", err)
	}
	defer bf.Close()

	dlq, err := aredis.NewDeadLetterSink(aredis.DeadLetterConfig{
		Client: client,
		Spider: spiderName,
	})
	if err != nil {
		t.Fatalf("NewDeadLetterSink: %v", err)
	}
	defer dlq.Close()

	downloader := anansi.NewHTTPDownloader()
	defer downloader.Close()

	outDir := t.TempDir()
	csvPipe := anansi.NewCSVPipeline(outDir)
	defer csvPipe.Close()
	jsonlPipe := anansi.NewJSONLPipeline(outDir)
	defer jsonlPipe.Close()

	var (
		afterItemsCount atomic.Int32
		callbackErrMu   sync.Mutex
		callbackErrs    []string
	)
	recordCallbackErr := func(msg string) {
		callbackErrMu.Lock()
		callbackErrs = append(callbackErrs, msg)
		callbackErrMu.Unlock()
	}

	makeSpider := func() *e2eRedisSpider {
		return &e2eRedisSpider{
			name: spiderName,
			seeds: []*anansi.Request{
				// Deliberately emit duplicate URLs (exact + fragment variant) so
				// CountingFrontier.PushBatchWithCount keeps PendingWork exact.
				anansi.NewRequest(srv.URL+"/list", anansi.WithHandler("list")),
				anansi.NewRequest(srv.URL+"/list", anansi.WithHandler("list")),
				anansi.NewRequest(srv.URL+"/list#dup-fragment", anansi.WithHandler("list")),
			},
			register: func(r *anansi.Router) {
				r.Handle("list", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					for _, link := range anansi.ExtractLinks(resp) {
						if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("detail"))); err != nil {
							return err
						}
					}
					return nil
				})
				r.Handle("detail", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					payload, err := resp.JSON[e2eRedisDetailPayload]()
					if err != nil {
						return err
					}
					item := e2eRedisItem{
						ID:    payload.ID,
						Title: payload.Title,
						URL:   resp.URL,
					}
					if err := scope.EmitItem(item); err != nil {
						return err
					}
					reqFP, err := scope.Request().Fingerprint()
					if err != nil {
						return err
					}
					scope.AfterItems(func(hookCtx context.Context) error {
						afterItemsCount.Add(1)

						// 1. Items must already be written to CSV & JSONL before AfterItems runs.
						if data, err := os.ReadFile(filepath.Join(outDir, "items.csv")); err != nil || !strings.Contains(string(data), item.Title) {
							recordCallbackErr(fmt.Sprintf("items.csv missing %q during AfterItems (err=%v)", item.Title, err))
						}
						if data, err := os.ReadFile(filepath.Join(outDir, "items.jsonl")); err != nil || !strings.Contains(string(data), item.Title) {
							recordCallbackErr(fmt.Sprintf("items.jsonl missing %q during AfterItems (err=%v)", item.Title, err))
						}

						// 2. Invariant 4: AfterItems runs BEFORE CommitBarrier Acks the lease,
						// so BloomFilter MUST NOT contain this URL's fingerprint yet.
						hits, err := bf.ContainsBatch(hookCtx, []string{reqFP})
						if err != nil {
							recordCallbackErr(fmt.Sprintf("bf.ContainsBatch in AfterItems: %v", err))
						} else if len(hits) != 1 || hits[0] {
							recordCallbackErr(fmt.Sprintf("Invariant 4 violated: fingerprint %q present in BloomFilter before AckBatch", reqFP))
						}
						return nil
					})
					return nil
				})
			},
		}
	}

	eng := anansi.NewEngine(
		anansi.WithFrontier(frontier),
		anansi.WithRateLimiter(rl),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           100,
			Burst:          10,
			MaxConcurrency: 3,
			Adaptive: anansi.AdaptiveConfig{
				Enabled:      true,
				MinRate:      10,
				MaxRate:      100,
				AdditiveStep: 5,
				Beta:         0.5,
			},
		})),
		anansi.WithFilter(bf),
		anansi.WithDeadLetterSink(dlq),
		anansi.WithDownloader(downloader),
		anansi.WithPipeline(csvPipe, jsonlPipe),
		anansi.WithConcurrency(3),
		anansi.WithItemBatchSize(2),
		anansi.WithItemFlushInterval(20*time.Millisecond),
		anansi.WithRequestBatchSize(4),
		anansi.WithRequestFlushInterval(20*time.Millisecond),
		anansi.WithPollInterval(15*time.Millisecond),
	)
	defer eng.Close()

	// Run 1: must terminate cleanly without PendingWork hang despite duplicate seeds & links.
	if err := eng.Run(ctx, makeSpider()); err != nil {
		t.Fatalf("Run 1 failed: %v", err)
	}
	if err := csvPipe.Close(); err != nil {
		t.Fatalf("csvPipe.Close: %v", err)
	}
	if err := jsonlPipe.Close(); err != nil {
		t.Fatalf("jsonlPipe.Close: %v", err)
	}

	if got := listHits.Load(); got != 1 {
		t.Fatalf("listHits = %d, want 1", got)
	}
	for id := 1; id <= 3; id++ {
		if got := detailHits[id].Load(); got != 1 {
			t.Fatalf("detailHits[%d] = %d, want 1", id, got)
		}
	}
	if got := afterItemsCount.Load(); got != 3 {
		t.Fatalf("afterItemsCount = %d, want 3", got)
	}
	if len(callbackErrs) > 0 {
		t.Fatalf("AfterItems verification failures: %v", callbackErrs)
	}

	// Verify Frontier drained completely and DLQ is empty.
	st, err := frontier.Stats(ctx)
	if err != nil || st.Ready != 0 || st.InFlight != 0 || st.Buckets != 0 {
		t.Fatalf("final frontier stats = (%+v, %v), want all zero", st, err)
	}
	if dlqLen, err := dlq.Len(ctx); err != nil || dlqLen != 0 {
		t.Fatalf("dlq.Len = (%d, %v), want (0, nil)", dlqLen, err)
	}

	// Verify CSV output on disk.
	csvFile, err := os.Open(filepath.Join(outDir, "items.csv"))
	if err != nil {
		t.Fatalf("open items.csv: %v", err)
	}
	defer csvFile.Close()
	csvRows, err := csv.NewReader(csvFile).ReadAll()
	if err != nil {
		t.Fatalf("read items.csv: %v", err)
	}
	if len(csvRows) != 4 {
		t.Fatalf("items.csv rows = %d, want 4: %v", len(csvRows), csvRows)
	}
	if !slices.Equal(csvRows[0], []string{"id", "title", "url"}) {
		t.Fatalf("items.csv header = %v, want [id title url]", csvRows[0])
	}
	dataRows := csvRows[1:]
	slices.SortFunc(dataRows, func(a, b []string) int { return strings.Compare(a[0], b[0]) })
	for i, id := range []int{1, 2, 3} {
		want := []string{strconv.Itoa(id), fmt.Sprintf("Redis Item %d", id), fmt.Sprintf("%s/item/%d", srv.URL, id)}
		if !slices.Equal(dataRows[i], want) {
			t.Fatalf("items.csv row %d = %v, want %v", i, dataRows[i], want)
		}
	}

	// Verify JSONL output on disk.
	jsonlFile, err := os.Open(filepath.Join(outDir, "items.jsonl"))
	if err != nil {
		t.Fatalf("open items.jsonl: %v", err)
	}
	defer jsonlFile.Close()
	var gotJSON []e2eRedisItem
	scanner := bufio.NewScanner(jsonlFile)
	for scanner.Scan() {
		var row e2eRedisItem
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			t.Fatalf("unmarshal jsonl line %q: %v", scanner.Text(), err)
		}
		gotJSON = append(gotJSON, row)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan items.jsonl: %v", err)
	}
	if len(gotJSON) != 3 {
		t.Fatalf("items.jsonl rows = %d, want 3", len(gotJSON))
	}
	slices.SortFunc(gotJSON, func(a, b e2eRedisItem) int { return int(a.ID - b.ID) })
	for i, id := range []int64{1, 2, 3} {
		want := e2eRedisItem{ID: id, Title: fmt.Sprintf("Redis Item %d", id), URL: fmt.Sprintf("%s/item/%d", srv.URL, id)}
		if gotJSON[i] != want {
			t.Fatalf("items.jsonl row %d = %+v, want %+v", i, gotJSON[i], want)
		}
	}

	// Verify post-Ack BloomFilter entries exist for all crawled URLs and NOT for an uncrawled URL.
	fps := make([]string, 0, 5)
	for _, rawURL := range []string{
		srv.URL + "/list",
		srv.URL + "/item/1",
		srv.URL + "/item/2",
		srv.URL + "/item/3",
		srv.URL + "/item/999",
	} {
		fp, err := anansi.NewRequest(rawURL).Fingerprint()
		if err != nil {
			t.Fatalf("Fingerprint(%q): %v", rawURL, err)
		}
		fps = append(fps, fp)
	}
	hits, err := bf.ContainsBatch(ctx, fps)
	if err != nil {
		t.Fatalf("bf.ContainsBatch post-run: %v", err)
	}
	wantHits := []bool{true, true, true, true, false}
	if !slices.Equal(hits, wantHits) {
		t.Fatalf("post-Ack BloomFilter hits = %v, want %v", hits, wantHits)
	}

	// Run 2: Re-open BloomFilter via BloomAuto (verifying Detect-Once & Pin reuse)
	// and re-run the same seeds -> zero new HTTP requests and clean termination!
	bf2, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:        client,
		Spider:        spiderName,
		Mode:          anansi.BloomAuto,
		ExpectedItems: 10000,
		FPRate:        0.001,
	})
	if err != nil {
		t.Fatalf("NewBloomFilter run 2: %v", err)
	}
	defer bf2.Close()
	if bf2.Backend() != bf.Backend() {
		t.Fatalf("Detect-Once & Pin mismatch: run2=%v want %v", bf2.Backend(), bf.Backend())
	}

	eng2 := anansi.NewEngine(
		anansi.WithFrontier(frontier),
		anansi.WithRateLimiter(rl),
		anansi.WithFilter(bf2),
		anansi.WithDeadLetterSink(dlq),
		anansi.WithDownloader(downloader),
		anansi.WithConcurrency(2),
		anansi.WithPollInterval(15*time.Millisecond),
	)
	defer eng2.Close()

	if err := eng2.Run(ctx, makeSpider()); err != nil {
		t.Fatalf("Run 2 failed: %v", err)
	}

	if got := listHits.Load(); got != 1 {
		t.Fatalf("Run 2 should have skipped /list via BloomFilter; listHits = %d, want 1", got)
	}
	for id := 1; id <= 3; id++ {
		if got := detailHits[id].Load(); got != 1 {
			t.Fatalf("Run 2 should have skipped /item/%d via BloomFilter; detailHits = %d, want 1", id, got)
		}
	}
}

func TestIntegrationE2ERedis429RetryAfterObserveNackDeferAndDLQ(t *testing.T) {
	client := newRealRedisClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var (
		throttledHits atomic.Int32
		deadHits      atomic.Int32
		tsMu          sync.Mutex
		hitTimes      []time.Time
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/throttled":
			attempt := throttledHits.Add(1)
			tsMu.Lock()
			hitTimes = append(hitTimes, time.Now())
			tsMu.Unlock()
			if attempt == 1 {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, "slow down")
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":42,"title":"Recovered After 429"}`)
		case "/dead":
			deadHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "poison")
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	const spiderName = "e2e-redis-429"

	baseFrontier, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: spiderName,
		Shards: 2,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer baseFrontier.Close()
	fSpy := &frontierSpy{Frontier: baseFrontier}

	baseRL, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client:        client,
		Spider:        spiderName,
		MaxInlineWait: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	defer baseRL.Close()
	rlSpy := &rateLimiterSpy{RateLimiter: baseRL}

	bf, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:        client,
		Spider:        spiderName,
		Mode:          anansi.BloomAuto,
		ExpectedItems: 1000,
		FPRate:        0.001,
	})
	if err != nil {
		t.Fatalf("NewBloomFilter: %v", err)
	}
	defer bf.Close()

	dlq, err := aredis.NewDeadLetterSink(aredis.DeadLetterConfig{
		Client: client,
		Spider: spiderName,
	})
	if err != nil {
		t.Fatalf("NewDeadLetterSink: %v", err)
	}
	defer dlq.Close()

	downloader := anansi.NewHTTPDownloader()
	defer downloader.Close()

	outDir := t.TempDir()
	jsonlPipe := anansi.NewJSONLPipeline(outDir)
	defer jsonlPipe.Close()

	var recoveredItems atomic.Int32
	throttledReq := anansi.NewRequest(srv.URL+"/throttled", anansi.WithHandler("throttled"))
	deadReq := anansi.NewRequest(srv.URL+"/dead", anansi.WithHandler("dead"))

	spider := &e2eRedisSpider{
		name:  spiderName,
		seeds: []*anansi.Request{throttledReq, deadReq},
		register: func(r *anansi.Router) {
			r.Handle("throttled", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				payload, err := resp.JSON[e2eRedisDetailPayload]()
				if err != nil {
					return err
				}
				if err := scope.EmitItem(e2eRedisItem{
					ID:    payload.ID,
					Title: payload.Title,
					URL:   resp.URL,
				}); err != nil {
					return err
				}
				recoveredItems.Add(1)
				return nil
			})
			r.Handle("dead", func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
				return anansi.Fatal(errors.New("permanent parse failure"))
			})
		},
	}

	eng := anansi.NewEngine(
		anansi.WithFrontier(fSpy),
		anansi.WithRateLimiter(rlSpy),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           20,
			Burst:          2,
			MaxConcurrency: 2,
			Adaptive: anansi.AdaptiveConfig{
				Enabled:      true,
				MinRate:      2,
				MaxRate:      20,
				AdditiveStep: 1,
				Beta:         0.5,
			},
		})),
		anansi.WithFilter(bf),
		anansi.WithDeadLetterSink(dlq),
		anansi.WithDownloader(downloader),
		anansi.WithPipeline(jsonlPipe),
		anansi.WithConcurrency(2),
		// Zero retry budget: proves 429 NackDefer preserves Failures==0 (Invariant 3).
		anansi.WithDefaultMaxRetries(0),
		anansi.WithMaxInlineWait(100*time.Millisecond),
		anansi.WithItemBatchSize(1),
		anansi.WithItemFlushInterval(20*time.Millisecond),
		anansi.WithPollInterval(25*time.Millisecond),
	)
	defer eng.Close()

	if err := eng.Run(ctx, spider); err != nil {
		t.Fatalf("Engine.Run failed: %v", err)
	}
	if err := jsonlPipe.Close(); err != nil {
		t.Fatalf("jsonlPipe.Close: %v", err)
	}

	// 1. /throttled received 429 then recovered with 200 after >= ~1s Retry-After cooldown.
	if got := throttledHits.Load(); got != 2 {
		t.Fatalf("throttledHits = %d, want 2", got)
	}
	if got := recoveredItems.Load(); got != 1 {
		t.Fatalf("recoveredItems = %d, want 1", got)
	}
	tsMu.Lock()
	if len(hitTimes) != 2 {
		tsMu.Unlock()
		t.Fatalf("hitTimes len = %d, want 2", len(hitTimes))
	}
	elapsed := hitTimes[1].Sub(hitTimes[0])
	tsMu.Unlock()
	if elapsed < 900*time.Millisecond {
		t.Fatalf("elapsed between 429 and retry = %v, want >= 900ms (Retry-After: 1)", elapsed)
	}

	// 2. Frontier spy proves NackDefer (not NackRetry) and Failures == 0 on recovery pop (Invariant 3).
	fSpy.mu.Lock()
	var sawDefer bool
	for _, d := range fSpy.nacks {
		if d.Lease.ID == throttledReq.ID {
			if d.Action == anansi.NackRetry {
				fSpy.mu.Unlock()
				t.Fatalf("expected NackDefer for 429, got NackRetry: %+v", d)
			}
			if d.Action == anansi.NackDefer {
				sawDefer = true
			}
		}
	}
	var throttledPops []anansi.Lease
	for _, l := range fSpy.popped {
		if l.ID == throttledReq.ID {
			throttledPops = append(throttledPops, l)
		}
	}
	fSpy.mu.Unlock()

	if !sawDefer {
		t.Fatalf("expected at least one NackDefer for throttled request %q", throttledReq.ID)
	}
	if len(throttledPops) < 2 {
		t.Fatalf("expected >= 2 pops for throttled request, got %d", len(throttledPops))
	}
	for i, l := range throttledPops {
		if l.Failures != 0 {
			t.Fatalf("Invariant 3 violated: throttled pop[%d] had Failures=%d, want 0 (lease=%+v)", i, l.Failures, l)
		}
	}

	// 3. RateLimiter spy proves Redis Observe received 429 + RetryAfter=1s and applied cooldown.
	rlSpy.mu.Lock()
	var saw429Observe bool
	for _, fb := range rlSpy.observed {
		if fb.StatusCode == http.StatusTooManyRequests && fb.RetryAfter >= time.Second {
			saw429Observe = true
			break
		}
	}
	peekAfter429 := rlSpy.post429PeekDecision
	rlSpy.mu.Unlock()

	if !saw429Observe {
		t.Fatalf("expected RateLimiter.Observe to receive 429 with RetryAfter >= 1s")
	}
	if peekAfter429 == nil || peekAfter429.Allowed || peekAfter429.Wait < 500*time.Millisecond {
		t.Fatalf("expected Redis GCRA cooldown active immediately after Observe(429), got %+v", peekAfter429)
	}

	// 4. Verify DeadLetterSink persisted /dead AND Invariant 4: /throttled IS in BloomFilter, /dead is NOT!
	if got := deadHits.Load(); got != 1 {
		t.Fatalf("deadHits = %d, want 1", got)
	}
	dlRecs, err := dlq.ReadBatch(ctx, 10)
	if err != nil {
		t.Fatalf("dlq.ReadBatch: %v", err)
	}
	if len(dlRecs) != 1 || dlRecs[0].Request == nil || dlRecs[0].Request.URL != srv.URL+"/dead" {
		t.Fatalf("dlq records = %+v, want 1 record for /dead", dlRecs)
	}

	throttledFP, _ := throttledReq.Fingerprint()
	deadFP, _ := deadReq.Fingerprint()
	bfHits, err := bf.ContainsBatch(ctx, []string{throttledFP, deadFP})
	if err != nil {
		t.Fatalf("bf.ContainsBatch: %v", err)
	}
	if !bfHits[0] || bfHits[1] {
		t.Fatalf("BloomFilter post-run hits [throttled, dead] = %v, want [true, false]", bfHits)
	}
}
