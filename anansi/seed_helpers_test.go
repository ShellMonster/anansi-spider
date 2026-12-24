package anansi

import (
	"context"
	"iter"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type seedTestSpider struct {
	name    string
	seedFn  func(context.Context) iter.Seq2[*Request, error]
	handler HandlerFunc
}

func (s *seedTestSpider) Name() string { return s.name }
func (s *seedTestSpider) Seed(ctx context.Context) iter.Seq2[*Request, error] {
	return s.seedFn(ctx)
}
func (s *seedTestSpider) Register(r *Router) {
	if s.handler != nil {
		r.Default(s.handler)
		r.Handle("list", s.handler)
	} else {
		noop := func(context.Context, *Scope, *Response) error { return nil }
		r.Default(noop)
		r.Handle("list", noop)
	}
}

type stubSeedDownloader struct {
	downloads atomic.Int64
	mu        sync.Mutex
	seenURLs  []string
}

func (d *stubSeedDownloader) Download(_ context.Context, attempt *Attempt) (*Response, error) {
	req := attempt.Request
	d.downloads.Add(1)
	d.mu.Lock()
	d.seenURLs = append(d.seenURLs, req.URL)
	d.mu.Unlock()
	return &Response{
		Request:    req,
		URL:        req.URL,
		StatusCode: http.StatusOK,
		Headers:    http.Header{"Content-Type": []string{"text/plain"}},
		Body:       []byte("ok"),
	}, nil
}

func (d *stubSeedDownloader) Close() error { return nil }

type recordingFilter struct {
	mu           sync.Mutex
	seen         map[string]struct{}
	containsHits atomic.Int64
	addHits      atomic.Int64
	closed       atomic.Bool
}

func newRecordingFilter() *recordingFilter {
	return &recordingFilter{seen: make(map[string]struct{})}
}

func (f *recordingFilter) ContainsBatch(_ context.Context, fps []string) ([]bool, error) {
	f.containsHits.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]bool, len(fps))
	for i, fp := range fps {
		_, out[i] = f.seen[fp]
	}
	return out, nil
}

func (f *recordingFilter) AddBatch(_ context.Context, fps []string) error {
	f.addHits.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, fp := range fps {
		f.seen[fp] = struct{}{}
	}
	return nil
}

func (f *recordingFilter) Close() error {
	f.closed.Store(true)
	return nil
}

func TestSeedRequests_EmptyAndNilOnly(t *testing.T) {
	cases := []struct {
		name string
		seq  iter.Seq2[*Request, error]
	}{
		{name: "no_args", seq: SeedRequests()},
		{name: "nil_only", seq: SeedRequests(nil, nil)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.seq == nil {
				t.Fatal("expected non-nil iterator")
			}
			count := 0
			for req, err := range tc.seq {
				count++
				t.Fatalf("unexpected yielded element (%v, %v)", req, err)
			}
			if count != 0 {
				t.Fatalf("expected 0 elements, got %d", count)
			}
		})
	}
}

func TestSeedRequests_OrderCloneIsolationAndExplicitID(t *testing.T) {
	metaKey := NewMetaKey[string]("tag")

	r1 := NewRequest(
		"https://example.com/1",
		WithID("req-explicit-1"),
		WithHandler("list"),
		WithHeader("X-Trace", "orig-1"),
		WithPriority(10),
	)
	if err := r1.SetMeta(metaKey, "v1"); err != nil {
		t.Fatalf("SetMeta: %v", err)
	}
	r2 := NewRequest(
		"https://example.com/2",
		WithID("req-explicit-2"),
		WithHeader("X-Trace", "orig-2"),
	)

	seq := SeedRequests(nil, r1, nil, r2, nil)

	// Mutate caller-owned requests after SeedRequests construction.
	r1.URL = "https://mutated.invalid/1"
	r1.ID = "mutated-id"
	r1.Priority = 999
	r1.Headers.Set("X-Trace", "mutated-header")
	r1.RawMeta[metaKey.Name()][0] = 'X'

	var firstRun []*Request
	for req, err := range seq {
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		firstRun = append(firstRun, req)
	}
	if len(firstRun) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(firstRun))
	}
	if firstRun[0].URL != "https://example.com/1" || firstRun[1].URL != "https://example.com/2" {
		t.Fatalf("unexpected URL order: %q, %q", firstRun[0].URL, firstRun[1].URL)
	}
	if firstRun[0].ID != "req-explicit-1" || firstRun[1].ID != "req-explicit-2" {
		t.Fatalf("explicit IDs not preserved: %q, %q", firstRun[0].ID, firstRun[1].ID)
	}
	if got := firstRun[0].Headers.Get("X-Trace"); got != "orig-1" {
		t.Fatalf("expected header orig-1, got %q", got)
	}
	if v, ok := firstRun[0].Meta(metaKey); !ok || v != "v1" {
		t.Fatalf("expected meta v1, got (%q, %v)", v, ok)
	}

	// Mutate yielded requests from iteration #1 and verify iteration #2 is clean.
	firstRun[0].URL = "https://corrupted.invalid/1"
	firstRun[0].ID = "corrupted-id"
	firstRun[0].BucketKey = "corrupted-bucket"
	firstRun[0].Headers.Set("X-Trace", "corrupted-header")
	if err := firstRun[0].SetMeta(metaKey, "corrupted"); err != nil {
		t.Fatalf("SetMeta: %v", err)
	}

	var secondRun []*Request
	for req, err := range seq {
		if err != nil {
			t.Fatalf("unexpected err on second run: %v", err)
		}
		secondRun = append(secondRun, req)
	}
	if len(secondRun) != 2 {
		t.Fatalf("expected 2 requests on second run, got %d", len(secondRun))
	}
	if secondRun[0] == firstRun[0] {
		t.Fatal("expected distinct *Request clone on second iteration")
	}
	if secondRun[0].URL != "https://example.com/1" || secondRun[0].ID != "req-explicit-1" {
		t.Fatalf("second run corrupted: url=%q id=%q", secondRun[0].URL, secondRun[0].ID)
	}
	if secondRun[0].BucketKey != "" {
		t.Fatalf("expected empty BucketKey on second run, got %q", secondRun[0].BucketKey)
	}
	if got := secondRun[0].Headers.Get("X-Trace"); got != "orig-1" {
		t.Fatalf("expected header orig-1 on second run, got %q", got)
	}
	if v, ok := secondRun[0].Meta(metaKey); !ok || v != "v1" {
		t.Fatalf("expected meta v1 on second run, got (%q, %v)", v, ok)
	}
}

func TestSeedRequests_EarlyBreakNoPanic(t *testing.T) {
	seq := SeedRequests(
		NewRequest("https://example.com/1"),
		NewRequest("https://example.com/2"),
		NewRequest("https://example.com/3"),
	)

	var seen []string
	for req, err := range seq {
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		seen = append(seen, req.URL)
		break
	}
	if len(seen) != 1 || seen[0] != "https://example.com/1" {
		t.Fatalf("expected early break after first item, got %v", seen)
	}

	// Subsequent full iteration still yields all 3 items.
	count := 0
	for range seq {
		count++
	}
	if count != 3 {
		t.Fatalf("expected 3 items on full iteration after break, got %d", count)
	}
}

func TestSeedRequests_ConcurrentIterationAndEngineRunRace(t *testing.T) {
	metaKey := NewMetaKey[int]("seq")
	reqs := make([]*Request, 0, 8)
	for i := range 8 {
		r := NewRequest(
			"https://example.com/item/"+string(rune('a'+i)),
			WithHeader("X-Item", string(rune('a'+i))),
			WithHandler("list"),
		)
		if err := r.SetMeta(metaKey, i); err != nil {
			t.Fatalf("SetMeta: %v", err)
		}
		reqs = append(reqs, r)
	}
	sharedSeq := SeedRequests(reqs...)

	// 1. Concurrent direct iteration with aggressive mutation of yielded copies.
	var wg sync.WaitGroup
	for g := range 12 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			idx := 0
			for req, err := range sharedSeq {
				if err != nil {
					t.Errorf("goroutine %d err: %v", id, err)
					return
				}
				if got, ok := req.Meta(metaKey); !ok || got != idx {
					t.Errorf("goroutine %d idx %d: meta=(%d,%v)", id, idx, got, ok)
					return
				}
				req.BucketKey = "mutated"
				req.Headers.Set("X-Item", "mutated")
				_ = req.SetMeta(metaKey, -1)
				idx++
			}
			if idx != 8 {
				t.Errorf("goroutine %d: expected 8 items, got %d", id, idx)
			}
		}(g)
	}
	wg.Wait()

	// 2. Concurrent Engine.Run calls sharing the same spider & cached SeedRequests iterator.
	spider := &seedTestSpider{
		name: "concurrent-seed-requests",
		seedFn: func(context.Context) iter.Seq2[*Request, error] {
			return sharedSeq
		},
	}

	var runWg sync.WaitGroup
	for range 4 {
		runWg.Add(1)
		go func() {
			defer runWg.Done()
			dl := &stubSeedDownloader{}
			eng := NewEngine(
				WithDownloader(dl),
				WithConcurrency(4),
				WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := eng.Run(ctx, spider); err != nil {
				t.Errorf("Engine.Run failed: %v", err)
				return
			}
			if got := dl.downloads.Load(); got != 8 {
				t.Errorf("expected 8 downloads, got %d", got)
			}
		}()
	}
	runWg.Wait()
}

func TestSeedURLs_EmptyReturnsNonNilNoOp(t *testing.T) {
	for _, tc := range []struct {
		name string
		urls []string
	}{
		{name: "nil", urls: nil},
		{name: "empty", urls: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seq := SeedURLs(tc.urls, WithHandler("list"))
			if seq == nil {
				t.Fatal("expected non-nil iterator")
			}
			for req, err := range seq {
				t.Fatalf("unexpected element (%v, %v)", req, err)
			}
		})
	}
}

func TestSeedURLs_OrderOptionsLazyFreshIDAndSliceIsolation(t *testing.T) {
	urls := []string{"https://example.com/a", "https://example.com/b"}
	opts := []RequestOption{
		WithHandler("list"),
		WithHeader("X-Suite", "seed"),
		WithPriority(5),
	}

	seq := SeedURLs(urls, opts...)

	// Mutate caller slices after construction.
	urls[0] = "https://mutated.invalid/a"
	opts[0] = WithHandler("mutated")

	collect := func() []*Request {
		var out []*Request
		for req, err := range seq {
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			out = append(out, req)
		}
		return out
	}

	run1 := collect()
	run2 := collect()

	if len(run1) != 2 || len(run2) != 2 {
		t.Fatalf("expected 2 requests per run, got %d and %d", len(run1), len(run2))
	}
	wantURLs := []string{"https://example.com/a", "https://example.com/b"}
	for i, wantURL := range wantURLs {
		for runIdx, run := range [][]*Request{run1, run2} {
			req := run[i]
			if req.URL != wantURL {
				t.Fatalf("run %d idx %d: expected URL %q, got %q", runIdx, i, wantURL, req.URL)
			}
			if req.Handler != "list" {
				t.Fatalf("run %d idx %d: expected handler list, got %q", runIdx, i, req.Handler)
			}
			if req.Headers.Get("X-Suite") != "seed" {
				t.Fatalf("run %d idx %d: expected header seed, got %q", runIdx, i, req.Headers.Get("X-Suite"))
			}
			if req.Priority != 5 {
				t.Fatalf("run %d idx %d: expected priority 5, got %d", runIdx, i, req.Priority)
			}
			if req.ID == "" {
				t.Fatalf("run %d idx %d: expected non-empty UUIDv7 ID", runIdx, i)
			}
		}
		if run1[i].ID == run2[i].ID {
			t.Fatalf("idx %d: expected fresh UUIDv7 per iteration, got duplicate %q", i, run1[i].ID)
		}
	}
	if run1[0].ID == run1[1].ID {
		t.Fatalf("expected distinct IDs within single iteration, got %q", run1[0].ID)
	}

	// Explicit WithID overrides fresh generation consistently.
	fixedSeq := SeedURLs([]string{"https://example.com/fixed"}, WithID("fixed-seed-id"))
	for range 2 {
		for req, err := range fixedSeq {
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if req.ID != "fixed-seed-id" {
				t.Fatalf("expected fixed-seed-id, got %q", req.ID)
			}
		}
	}
}

func TestSeedURLs_MalformedAndEmptyURLPreservedForEngineValidation(t *testing.T) {
	badURLs := []string{"", "://bad-url"}
	seq := SeedURLs(badURLs, WithHandler("list"))

	var yielded []string
	for req, err := range seq {
		if err != nil {
			t.Fatalf("SeedURLs itself should not return iterator error, got: %v", err)
		}
		yielded = append(yielded, req.URL)
	}
	if !slices.Equal(yielded, badURLs) {
		t.Fatalf("expected SeedURLs to preserve malformed URLs %v, got %v", badURLs, yielded)
	}

	// Verify Engine surfaces normal seed validation error (identical to NewRequest).
	for _, rawURL := range badURLs {
		t.Run("engine_rejects_"+rawURL, func(t *testing.T) {
			dl := &stubSeedDownloader{}
			eng := NewEngine(
				WithDownloader(dl),
				WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			spider := &seedTestSpider{
				name: "bad-url-seed",
				seedFn: func(context.Context) iter.Seq2[*Request, error] {
					return SeedURLs([]string{rawURL})
				},
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			if err := eng.Run(ctx, spider); err == nil {
				t.Fatalf("expected Engine.Run to return validation error for %q", rawURL)
			}
		})
	}
}

func TestSeedURLs_EarlyBreakAndConcurrentRace(t *testing.T) {
	seq := SeedURLs([]string{
		"https://example.com/1",
		"https://example.com/2",
		"https://example.com/3",
	}, WithHandler("list"))

	count := 0
	for range seq {
		count++
		break
	}
	if count != 1 {
		t.Fatalf("expected early break at 1, got %d", count)
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n := 0
			for req, err := range seq {
				if err != nil {
					t.Errorf("unexpected err: %v", err)
					return
				}
				if req.ID == "" {
					t.Error("expected non-empty ID")
					return
				}
				n++
			}
			if n != 3 {
				t.Errorf("expected 3 items, got %d", n)
			}
		}()
	}
	wg.Wait()
}

func TestFilterOptions_LastOptionWins(t *testing.T) {
	t.Run("MemoryDedup_Then_FilterNil_DisablesDedup", func(t *testing.T) {
		eng := NewEngine(WithMemoryDedup(), WithFilter(nil))
		defer eng.Close()
		if eng.cfg.filter != nil {
			t.Fatalf("expected filter == nil, got %T", eng.cfg.filter)
		}
	})

	t.Run("MemoryBloomDedup_Then_FilterNil_DisablesDedup", func(t *testing.T) {
		eng := NewEngine(WithMemoryBloomDedup(1000, 0.01), WithFilter(nil))
		defer eng.Close()
		if eng.cfg.filter != nil {
			t.Fatalf("expected filter == nil, got %T", eng.cfg.filter)
		}
	})

	t.Run("InvalidBloom_Then_FilterNil_ClearsBloomConfig", func(t *testing.T) {
		spider := &seedTestSpider{
			name:   "clear-invalid-bloom",
			seedFn: func(context.Context) iter.Seq2[*Request, error] { return SeedRequests() },
		}
		eng, err := NewAirSpider(spider, WithMemoryBloomDedup(0, 0.01), WithFilter(nil))
		if err != nil {
			t.Fatalf("expected WithFilter(nil) to clear invalid bloom config, got err: %v", err)
		}
		defer eng.Close()
		if eng.cfg.filter != nil {
			t.Fatalf("expected filter == nil, got %T", eng.cfg.filter)
		}
	})

	t.Run("MemoryDedup_Then_FilterCustom_UsesCustom", func(t *testing.T) {
		custom := newRecordingFilter()
		eng := NewEngine(WithMemoryDedup(), WithFilter(custom))
		if eng.cfg.filter != custom {
			t.Fatalf("expected custom filter, got %T", eng.cfg.filter)
		}
		if err := eng.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if custom.closed.Load() {
			t.Fatal("Engine.Close must not close user-supplied custom Filter")
		}
	})

	t.Run("FilterCustom_Then_MemoryDedup_UsesMemorySetFilter", func(t *testing.T) {
		custom := newRecordingFilter()
		eng := NewEngine(WithFilter(custom), WithMemoryDedup())
		defer eng.Close()
		if _, ok := eng.cfg.filter.(*MemorySetFilter); !ok {
			t.Fatalf("expected *MemorySetFilter, got %T", eng.cfg.filter)
		}
	})

	t.Run("FilterCustom_Then_MemoryBloomDedup_UsesMemoryBloomFilter", func(t *testing.T) {
		custom := newRecordingFilter()
		eng := NewEngine(WithFilter(custom), WithMemoryBloomDedup(1000, 0.01))
		defer eng.Close()
		if _, ok := eng.cfg.filter.(*MemoryBloomFilter); !ok {
			t.Fatalf("expected *MemoryBloomFilter, got %T", eng.cfg.filter)
		}
	})

	t.Run("MemoryBloomDedup_Then_MemoryDedup_UsesMemorySetFilter", func(t *testing.T) {
		eng := NewEngine(WithMemoryBloomDedup(1000, 0.01), WithMemoryDedup())
		defer eng.Close()
		if _, ok := eng.cfg.filter.(*MemorySetFilter); !ok {
			t.Fatalf("expected *MemorySetFilter, got %T", eng.cfg.filter)
		}
	})

	t.Run("MemoryDedup_Then_MemoryBloomDedup_UsesMemoryBloomFilter", func(t *testing.T) {
		eng := NewEngine(WithMemoryDedup(), WithMemoryBloomDedup(1000, 0.01))
		defer eng.Close()
		if _, ok := eng.cfg.filter.(*MemoryBloomFilter); !ok {
			t.Fatalf("expected *MemoryBloomFilter, got %T", eng.cfg.filter)
		}
	})

	t.Run("Behavioral_RunRespectsLastFilterOption", func(t *testing.T) {
		spider := &seedTestSpider{
			name: "filter-behavior",
			seedFn: func(context.Context) iter.Seq2[*Request, error] {
				return SeedURLs([]string{"https://example.com/same"})
			},
		}

		// 1. WithMemoryDedup() followed by WithFilter(nil): second run still downloads.
		dlNoDedup := &stubSeedDownloader{}
		engNoDedup := NewEngine(
			WithDownloader(dlNoDedup),
			WithPollInterval(5*time.Millisecond),
			WithMemoryDedup(),
			WithFilter(nil),
		)
		defer engNoDedup.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := engNoDedup.Run(ctx, spider); err != nil {
			t.Fatalf("first run failed: %v", err)
		}
		if err := engNoDedup.Run(ctx, spider); err != nil {
			t.Fatalf("second run failed: %v", err)
		}
		if got := dlNoDedup.downloads.Load(); got != 2 {
			t.Fatalf("expected 2 downloads when dedup disabled via WithFilter(nil), got %d", got)
		}

		// 2. WithFilter(custom) followed by WithMemoryDedup(): custom is never touched,
		// and owned MemorySetFilter deduplicates the second run.
		custom := newRecordingFilter()
		dlMem := &stubSeedDownloader{}
		engMem := NewEngine(
			WithDownloader(dlMem),
			WithPollInterval(5*time.Millisecond),
			WithFilter(custom),
			WithMemoryDedup(),
		)
		defer engMem.Close()

		if err := engMem.Run(ctx, spider); err != nil {
			t.Fatalf("first run (mem dedup) failed: %v", err)
		}
		if err := engMem.Run(ctx, spider); err != nil {
			t.Fatalf("second run (mem dedup) failed: %v", err)
		}
		if got := dlMem.downloads.Load(); got != 1 {
			t.Fatalf("expected 1 download with MemorySetFilter overriding custom, got %d", got)
		}
		if custom.containsHits.Load() != 0 || custom.addHits.Load() != 0 {
			t.Fatalf("expected overridden custom filter to be unused, got contains=%d add=%d",
				custom.containsHits.Load(), custom.addHits.Load())
		}
	})
}
