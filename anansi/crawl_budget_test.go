package anansi_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type spyFrontier struct {
	anansi.Frontier
	mu          sync.Mutex
	pushedURLs  []string
}

func (f *spyFrontier) PushBatch(ctx context.Context, reqs []*anansi.Request) error {
	f.mu.Lock()
	for _, r := range reqs {
		f.pushedURLs = append(f.pushedURLs, r.URL)
	}
	f.mu.Unlock()
	return f.Frontier.PushBatch(ctx, reqs)
}

func (f *spyFrontier) PushBatchWithCount(ctx context.Context, reqs []*anansi.Request) (int, error) {
	f.mu.Lock()
	for _, r := range reqs {
		f.pushedURLs = append(f.pushedURLs, r.URL)
	}
	f.mu.Unlock()
	if cf, ok := f.Frontier.(anansi.CountingFrontier); ok {
		return cf.PushBatchWithCount(ctx, reqs)
	}
	err := f.Frontier.PushBatch(ctx, reqs)
	if err != nil {
		return 0, err
	}
	return len(reqs), nil
}

type spyFilter struct {
	anansi.Filter
	mu          sync.Mutex
	checkedKeys []string
	addedKeys   []string
}

func (f *spyFilter) ContainsBatch(ctx context.Context, keys []string) ([]bool, error) {
	f.mu.Lock()
	f.checkedKeys = append(f.checkedKeys, keys...)
	f.mu.Unlock()
	return f.Filter.ContainsBatch(ctx, keys)
}

func (f *spyFilter) AddBatch(ctx context.Context, keys []string) error {
	f.mu.Lock()
	f.addedKeys = append(f.addedKeys, keys...)
	f.mu.Unlock()
	return f.Filter.AddBatch(ctx, keys)
}

func TestDepthPropagationAndMaxDepthEmitBoundary(t *testing.T) {
	baseFrontier := anansi.NewMemoryFrontier()
	defer baseFrontier.Close()
	sf := &spyFrontier{Frontier: baseFrontier}

	baseFilter := anansi.NewMemorySetFilter()
	defer baseFilter.Close()
	sflt := &spyFilter{Filter: baseFilter}

	dl := &wave13Downloader{
		fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
			}, nil
		},
	}

	var mu sync.Mutex
	seenDepth := make(map[string]int)

	excessSeed := anansi.NewRequest("https://example.com/excess-seed")
	_ = excessSeed.SetMeta(anansi.DepthMetaKey, 3)

	spider := &wave13Spider{
		name: "max-depth",
		seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
			return anansi.SeedRequests(
				anansi.NewRequest("https://example.com/d0"),
				excessSeed,
			)
		},
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				d := anansi.RequestDepth(scope.Request())
				mu.Lock()
				seenDepth[resp.URL] = d
				mu.Unlock()

				switch resp.URL {
				case "https://example.com/d0":
					return scope.EmitRequest(anansi.NewRequest("https://example.com/d1"))
				case "https://example.com/d1":
					if err := scope.EmitRequest(anansi.NewRequest("https://example.com/d2")); err != nil {
						return err
					}
					// Explicit DepthMetaKey override must be preserved.
					pinned := anansi.NewRequest("https://example.com/pinned-d1")
					_ = pinned.SetMeta(anansi.DepthMetaKey, 1)
					return scope.EmitRequest(pinned)
				case "https://example.com/d2":
					// Depth 3 exceeds WithMaxDepth(2): MUST drop before Frontier & Filter!
					return scope.EmitRequest(anansi.NewRequest("https://example.com/d3-dropped"))
				}
				return nil
			})
		},
	}

	eng := anansi.NewEngine(
		anansi.WithDownloader(dl),
		anansi.WithFrontier(sf),
		anansi.WithFilter(sflt),
		anansi.WithMaxDepth(2),
		anansi.WithConcurrency(2),
		anansi.WithPollInterval(5*time.Millisecond),
		anansi.WithRequestFlushInterval(5*time.Millisecond),
	)
	defer eng.Close()

	if err := eng.Run(context.Background(), spider); err != nil {
		t.Fatalf("Engine.Run: %v", err)
	}

	wantDepths := map[string]int{
		"https://example.com/d0":        0,
		"https://example.com/d1":        1,
		"https://example.com/d2":        2,
		"https://example.com/pinned-d1": 1,
	}
	if len(seenDepth) != len(wantDepths) {
		t.Fatalf("seenDepth = %v, want %v", seenDepth, wantDepths)
	}
	for u, wantD := range wantDepths {
		if gotD, ok := seenDepth[u]; !ok || gotD != wantD {
			t.Errorf("depth[%q] = (%d, %v), want %d", u, gotD, ok, wantD)
		}
	}

	// Verify excess-depth child and seed NEVER entered Frontier or Filter.
	for _, dropped := range []string{"https://example.com/d3-dropped", "https://example.com/excess-seed"} {
		if slices.Contains(sf.pushedURLs, dropped) {
			t.Fatalf("excess-depth URL %q entered Frontier.PushBatch", dropped)
		}
		fp, _ := anansi.NewRequest(dropped).Fingerprint()
		if slices.Contains(sflt.checkedKeys, fp) || slices.Contains(sflt.addedKeys, fp) {
			t.Fatalf("excess-depth URL %q touched Filter", dropped)
		}
	}
}

func TestWithDepthPriorityBFSAndDFS(t *testing.T) {
	runOrder := func(delta int) ([]string, map[string]int) {
		dl := &wave13Downloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{
					Request:    attempt.Request,
					StatusCode: http.StatusOK,
					URL:        attempt.Request.URL,
				}, nil
			},
		}

		// Use a channel to ensure depth-2 child "a1" has flushed into Frontier
		// before deciding whether "a1" (depth 2) or "c" (depth 1) runs next.
		a1Pushed := make(chan struct{})
		var order []string
		priorities := make(map[string]int)
		spider := &wave13Spider{
			name: "depth-priority",
			seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
				return anansi.SeedURLs([]string{"https://example.com/root"})
			},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					order = append(order, resp.URL)
					priorities[resp.URL] = scope.Request().Priority
					switch resp.URL {
					case "https://example.com/root":
						_ = scope.EmitRequest(anansi.NewRequest("https://example.com/a"))
						_ = scope.EmitRequest(anansi.NewRequest("https://example.com/b"))
						_ = scope.EmitRequest(anansi.NewRequest("https://example.com/c"))
					case "https://example.com/a":
						_ = scope.EmitRequest(anansi.NewRequest("https://example.com/a1"))
						scope.AfterRequests(func(context.Context) error {
							close(a1Pushed)
							return nil
						})
					case "https://example.com/b":
						<-a1Pushed
					}
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithDownloader(dl),
			anansi.WithDepthPriority(delta),
			anansi.WithConcurrency(1),
			anansi.WithFlushWorkers(1),
			anansi.WithRequestBatchSize(10),
			anansi.WithRequestFlushInterval(2*time.Millisecond),
			anansi.WithPollInterval(2*time.Millisecond),
		)
		defer eng.Close()

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run(delta=%d): %v", delta, err)
		}
		return order, priorities
	}

	// Lower Request.Priority runs earlier: +1 = BFS, -1 = DFS.
	bfs, bfsPrio := runOrder(+1)
	if bfsPrio["https://example.com/a"] != 1 || bfsPrio["https://example.com/a1"] != 2 {
		t.Fatalf("BFS priorities = %v, want a=1 a1=2", bfsPrio)
	}
	if slices.Index(bfs, "https://example.com/c") >= slices.Index(bfs, "https://example.com/a1") {
		t.Fatalf("BFS expected depth-1 'c' before depth-2 'a1', got order = %v", bfs)
	}

	dfs, dfsPrio := runOrder(-1)
	if dfsPrio["https://example.com/a"] != -1 || dfsPrio["https://example.com/a1"] != -2 {
		t.Fatalf("DFS priorities = %v, want a=-1 a1=-2", dfsPrio)
	}
	if slices.Index(dfs, "https://example.com/a1") >= slices.Index(dfs, "https://example.com/c") {
		t.Fatalf("DFS expected depth-2 'a1' before depth-1 'c', got order = %v", dfs)
	}
}

type budgetItem struct {
	URL string `anansi:"url"`
}

func (budgetItem) TableName() string { return "budget_items" }

type recordingPipeline struct {
	mu    sync.Mutex
	items int
}

func (p *recordingPipeline) WriteBatch(_ context.Context, batch *anansi.ItemBatch) error {
	p.mu.Lock()
	p.items += batch.RowCount
	p.mu.Unlock()
	return nil
}

func (p *recordingPipeline) Close() error { return nil }

func (p *recordingPipeline) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.items
}

func TestCrawlBudgetMaxRequestsPreservesFrontierAndResumes(t *testing.T) {
	frontier := anansi.NewMemoryFrontier()
	defer frontier.Close()
	filter := anansi.NewMemorySetFilter()
	defer filter.Close()

	const totalURLs = 40
	const maxReqs = 6

	// Pre-populate Frontier so all 40 URLs are queued prior to Run 1.
	reqs := make([]*anansi.Request, totalURLs)
	fps := make([]string, totalURLs)
	for i := range totalURLs {
		reqs[i] = anansi.NewRequest(fmt.Sprintf("https://example.com/p/%02d", i))
		fp, err := reqs[i].Fingerprint()
		if err != nil {
			t.Fatalf("Fingerprint: %v", err)
		}
		fps[i] = fp
	}
	if err := frontier.PushBatch(context.Background(), reqs); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}

	var mu sync.Mutex
	crawledRun1 := make(map[string]int)
	var dlCount atomic.Int64

	dl := &wave13Downloader{
		fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			dlCount.Add(1)
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
			}, nil
		},
	}

	pipe := &recordingPipeline{}
	spider1 := &wave13Spider{
		name: "budget-max-reqs",
		seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
			return anansi.SeedRequests()
		},
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				mu.Lock()
				crawledRun1[resp.URL]++
				mu.Unlock()
				return scope.EmitItem(budgetItem{URL: resp.URL})
			})
		},
	}

	eng1 := anansi.NewEngine(
		anansi.WithFrontier(frontier),
		anansi.WithFilter(filter),
		anansi.WithDownloader(dl),
		anansi.WithPipeline(pipe),
		anansi.WithConcurrency(8), // full concurrency!
		anansi.WithCrawlBudget(anansi.CrawlBudget{MaxRequests: maxReqs}),
		anansi.WithPollInterval(5*time.Millisecond),
		anansi.WithItemFlushInterval(5*time.Millisecond),
	)
	defer eng1.Close()

	if err := eng1.Run(context.Background(), spider1); err != nil {
		t.Fatalf("Run 1 error: %v", err)
	}

	if dlCount.Load() != maxReqs {
		t.Fatalf("Run 1 downloaded %d requests, want exactly %d", dlCount.Load(), maxReqs)
	}
	if len(crawledRun1) != maxReqs {
		t.Fatalf("Run 1 handled %d URLs, want %d", len(crawledRun1), maxReqs)
	}
	if pipe.count() != maxReqs {
		t.Fatalf("Run 1 flushed %d items, want %d", pipe.count(), maxReqs)
	}

	// Unpopped URLs MUST remain intact in Frontier and untouched in Filter!
	fStats, err := frontier.Stats(context.Background())
	if err != nil {
		t.Fatalf("frontier.Stats: %v", err)
	}
	if fStats.Ready != totalURLs-maxReqs || fStats.InFlight != 0 {
		t.Fatalf("post-Run1 frontier stats = %+v, want Ready=%d InFlight=0", fStats, totalURLs-maxReqs)
	}

	inFilter, err := filter.ContainsBatch(context.Background(), fps)
	if err != nil {
		t.Fatalf("filter.ContainsBatch: %v", err)
	}
	filteredCount := 0
	for i, seen := range inFilter {
		_, wasCrawled := crawledRun1[reqs[i].URL]
		if seen != wasCrawled {
			t.Fatalf("filter poisoned/mismatched for %s: inFilter=%v wasCrawled=%v", reqs[i].URL, seen, wasCrawled)
		}
		if seen {
			filteredCount++
		}
	}
	if filteredCount != maxReqs {
		t.Fatalf("filteredCount = %d, want %d", filteredCount, maxReqs)
	}

	// Run 2 resumes the remaining 34 URLs cleanly with zero duplicates.
	crawledRun2 := make(map[string]int)
	spider2 := &wave13Spider{
		name: "budget-resume",
		seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
			return anansi.SeedRequests()
		},
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				mu.Lock()
				crawledRun2[resp.URL]++
				mu.Unlock()
				return scope.EmitItem(budgetItem{URL: resp.URL})
			})
		},
	}

	eng2 := anansi.NewEngine(
		anansi.WithFrontier(frontier),
		anansi.WithFilter(filter),
		anansi.WithDownloader(dl),
		anansi.WithPipeline(pipe),
		anansi.WithConcurrency(8),
		anansi.WithPollInterval(5*time.Millisecond),
		anansi.WithItemFlushInterval(5*time.Millisecond),
	)
	defer eng2.Close()

	if err := eng2.Run(context.Background(), spider2); err != nil {
		t.Fatalf("Run 2 error: %v", err)
	}
	if len(crawledRun2) != totalURLs-maxReqs {
		t.Fatalf("Run 2 crawled %d URLs, want %d", len(crawledRun2), totalURLs-maxReqs)
	}
	if pipe.count() != totalURLs {
		t.Fatalf("total flushed items = %d, want %d", pipe.count(), totalURLs)
	}
}

func TestCrawlBudgetMaxItemsPhase1Stop(t *testing.T) {
	frontier := anansi.NewMemoryFrontier()
	defer frontier.Close()
	filter := anansi.NewMemorySetFilter()
	defer filter.Close()

	const totalURLs = 50
	reqs := make([]*anansi.Request, totalURLs)
	for i := range totalURLs {
		reqs[i] = anansi.NewRequest(fmt.Sprintf("https://example.com/item/%02d", i))
	}
	if err := frontier.PushBatch(context.Background(), reqs); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}

	dl := &wave13Downloader{
		fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
			}, nil
		},
	}

	pipe := &recordingPipeline{}
	spider := &wave13Spider{
		name: "budget-max-items",
		seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
			return anansi.SeedRequests()
		},
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				return scope.EmitItem(budgetItem{URL: resp.URL})
			})
		},
	}

	eng := anansi.NewEngine(
		anansi.WithFrontier(frontier),
		anansi.WithFilter(filter),
		anansi.WithDownloader(dl),
		anansi.WithPipeline(pipe),
		anansi.WithConcurrency(4),
		anansi.WithCrawlBudget(anansi.CrawlBudget{MaxItems: 5}),
		anansi.WithPollInterval(5*time.Millisecond),
		anansi.WithItemFlushInterval(5*time.Millisecond),
	)
	defer eng.Close()

	if err := eng.Run(context.Background(), spider); err != nil {
		t.Fatalf("Engine.Run: %v", err)
	}

	saved := pipe.count()
	if saved < 5 || saved >= totalURLs {
		t.Fatalf("saved items = %d, expected >= 5 and << %d", saved, totalURLs)
	}
	fStats, err := frontier.Stats(context.Background())
	if err != nil {
		t.Fatalf("frontier.Stats: %v", err)
	}
	if fStats.Ready != int64(totalURLs-saved) || fStats.InFlight != 0 {
		t.Fatalf("frontier stats = %+v, want Ready=%d InFlight=0", fStats, totalURLs-saved)
	}
}

func TestCrawlBudgetMaxDurationSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontier := anansi.NewMemoryFrontier()
		defer frontier.Close()
		filter := anansi.NewMemorySetFilter()
		defer filter.Close()

		const totalURLs = 20
		reqs := make([]*anansi.Request, totalURLs)
		for i := range totalURLs {
			reqs[i] = anansi.NewRequest(fmt.Sprintf("https://example.com/slow/%02d", i))
		}
		if err := frontier.PushBatch(context.Background(), reqs); err != nil {
			t.Fatalf("PushBatch: %v", err)
		}

		dl := &wave13Downloader{
			fn: func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				if err := anansi.SleepContext(ctx, 500*time.Millisecond); err != nil {
					return nil, err
				}
				return &anansi.Response{
					Request:    attempt.Request,
					StatusCode: http.StatusOK,
					URL:        attempt.Request.URL,
				}, nil
			},
		}

		var completed atomic.Int64
		spider := &wave13Spider{
			name: "budget-max-duration",
			seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
				return anansi.SeedRequests()
			},
			register: func(r *anansi.Router) {
				r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
					completed.Add(1)
					return nil
				})
			},
		}

		start := time.Now()
		eng := anansi.NewEngine(
			anansi.WithFrontier(frontier),
			anansi.WithFilter(filter),
			anansi.WithDownloader(dl),
			anansi.WithConcurrency(1),
			anansi.WithCrawlBudget(anansi.CrawlBudget{MaxDuration: 1200 * time.Millisecond}),
			anansi.WithPollInterval(10*time.Millisecond),
		)
		defer eng.Close()

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run: %v", err)
		}
		elapsed := time.Since(start)
		if elapsed < 1200*time.Millisecond || elapsed > 3*time.Second {
			t.Fatalf("elapsed = %v, expected ~1.2s", elapsed)
		}
		done := int(completed.Load())
		if done != 2 {
			t.Fatalf("completed = %d, want 2 (500ms each within 1200ms budget)", done)
		}
		fStats, err := frontier.Stats(context.Background())
		if err != nil {
			t.Fatalf("frontier.Stats: %v", err)
		}
		if fStats.Ready != int64(totalURLs-done) || fStats.InFlight != 0 {
			t.Fatalf("frontier stats = %+v, want Ready=%d InFlight=0", fStats, totalURLs-done)
		}
	})
}

func TestCrawlBudgetMaxRequestsIgnoresLocalDeferrals(t *testing.T) {
	t.Run("BreakerMiddlewareCooldown", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := anansi.NewMemoryFrontier()
			defer frontier.Close()
			filter := anansi.NewMemorySetFilter()
			defer filter.Close()

			const totalURLs = 10
			const maxReqs = 3
			reqs := make([]*anansi.Request, totalURLs)
			for i := range totalURLs {
				reqs[i] = anansi.NewRequest(fmt.Sprintf("https://example.com/p/%02d", i))
			}
			if err := frontier.PushBatch(context.Background(), reqs); err != nil {
				t.Fatalf("PushBatch: %v", err)
			}

			breaker := anansi.NewHostBreaker(
				anansi.WithBreakerBase(40*time.Millisecond),
				anansi.WithBreakerMax(40*time.Millisecond),
			)
			// Pre-trip example.com so initial attempts hit BreakerMiddleware
			// (ErrHostCoolingDown) without contacting the network.
			breaker.Trip("example.com")

			var cooldownHits atomic.Int64
			var actualDownloads atomic.Int64
			var handled atomic.Int64

			countCooldownMW := func(next anansi.DownloadFunc) anansi.DownloadFunc {
				return func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					resp, err := next(ctx, attempt)
					if errors.Is(err, anansi.ErrHostCoolingDown) {
						cooldownHits.Add(1)
					}
					return resp, err
				}
			}

			dl := &wave13Downloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					actualDownloads.Add(1)
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusOK,
						URL:        attempt.Request.URL,
					}, nil
				},
			}

			spider := &wave13Spider{
				name: "budget-breaker-defer",
				seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
					return anansi.SeedRequests()
				},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
						handled.Add(1)
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithFrontier(frontier),
				anansi.WithFilter(filter),
				anansi.WithDownloader(dl),
				anansi.WithMiddleware(countCooldownMW, anansi.BreakerMiddleware(breaker)),
				anansi.WithConcurrency(2),
				anansi.WithCrawlBudget(anansi.CrawlBudget{MaxRequests: maxReqs}),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run: %v", err)
			}
			if cooldownHits.Load() == 0 {
				t.Fatal("expected at least 1 BreakerMiddleware ErrHostCoolingDown short-circuit")
			}
			if actualDownloads.Load() != maxReqs {
				t.Fatalf("actualDownloads = %d, want %d (cooldown deferrals must not burn MaxRequests)", actualDownloads.Load(), maxReqs)
			}
			if handled.Load() != maxReqs {
				t.Fatalf("handled = %d, want %d", handled.Load(), maxReqs)
			}
			fStats, err := frontier.Stats(context.Background())
			if err != nil {
				t.Fatalf("frontier.Stats: %v", err)
			}
			if fStats.Ready != totalURLs-maxReqs || fStats.InFlight != 0 {
				t.Fatalf("frontier stats = %+v, want Ready=%d InFlight=0", fStats, totalURLs-maxReqs)
			}
		})
	})

	t.Run("EgressSaturatedDownloadError", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := anansi.NewMemoryFrontier()
			defer frontier.Close()

			const totalURLs = 6
			const maxReqs = 2
			reqs := make([]*anansi.Request, totalURLs)
			for i := range totalURLs {
				reqs[i] = anansi.NewRequest(fmt.Sprintf("https://example.com/sat/%02d", i))
			}
			if err := frontier.PushBatch(context.Background(), reqs); err != nil {
				t.Fatalf("PushBatch: %v", err)
			}

			var satDefers atomic.Int64
			var actualDownloads atomic.Int64
			dl := &wave13Downloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					if satDefers.Add(1) <= 3 {
						return nil, &anansi.EgressSaturatedError{RetryAfter: 10 * time.Millisecond}
					}
					actualDownloads.Add(1)
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusOK,
						URL:        attempt.Request.URL,
					}, nil
				},
			}

			spider := &wave13Spider{
				name: "budget-egress-sat-defer",
				seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
					return anansi.SeedRequests()
				},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
				},
			}

			eng := anansi.NewEngine(
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithConcurrency(1),
				anansi.WithCrawlBudget(anansi.CrawlBudget{MaxRequests: maxReqs}),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run: %v", err)
			}
			if actualDownloads.Load() != maxReqs {
				t.Fatalf("actualDownloads = %d, want %d (EgressSaturatedError must not burn MaxRequests)", actualDownloads.Load(), maxReqs)
			}
		})
	})
}
