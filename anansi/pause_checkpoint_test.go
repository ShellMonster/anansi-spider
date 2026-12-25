package anansi_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type stubDownloaderFunc func(ctx context.Context, att *anansi.Attempt) (*anansi.Response, error)

func (f stubDownloaderFunc) Download(ctx context.Context, att *anansi.Attempt) (*anansi.Response, error) {
	return f(ctx, att)
}
func (f stubDownloaderFunc) Close() error { return nil }

type pauseTestItem struct {
	URL string `anansi:"url,unique"`
}

func (pauseTestItem) TableName() string { return "pause_items" }

type collectItemsPipeline struct {
	mu    sync.Mutex
	items []string
}

func (p *collectItemsPipeline) WriteBatch(_ context.Context, batch *anansi.ItemBatch) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, raw := range batch.RawItems {
		if it, ok := raw.(pauseTestItem); ok {
			p.items = append(p.items, it.URL)
		}
	}
	return nil
}
func (p *collectItemsPipeline) Close() error { return nil }
func (p *collectItemsPipeline) snapshot() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, len(p.items))
	copy(out, p.items)
	return out
}

type staticSpider struct {
	name    string
	urls    []string
	handler anansi.HandlerFunc
}

func (s *staticSpider) Name() string { return s.name }
func (s *staticSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		for _, u := range s.urls {
			if !yield(anansi.NewRequest(u), nil) {
				return
			}
		}
	}
}
func (s *staticSpider) Register(r *anansi.Router) {
	r.Default(s.handler)
}

func TestEnginePauseResumeSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		urls := []string{
			"https://example.com/1",
			"https://example.com/2",
			"https://example.com/3",
			"https://example.com/4",
			"https://example.com/5",
		}

		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		var startedOnce sync.Once
		var downloads atomic.Int32

		dl := stubDownloaderFunc(func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
			n := downloads.Add(1)
			if n == 1 {
				startedOnce.Do(func() { close(firstStarted) })
				<-releaseFirst
			}
			return &anansi.Response{
				Request:    att.Request,
				StatusCode: http.StatusOK,
				Body:       []byte("ok"),
			}, nil
		})

		pipe := &collectItemsPipeline{}
		spider := &staticSpider{
			name: "pause-resume",
			urls: urls,
			handler: func(_ context.Context, s *anansi.Scope, resp *anansi.Response) error {
				return s.EmitItem(pauseTestItem{URL: resp.Request.URL})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(dl),
			anansi.WithPipeline(pipe),
			anansi.WithPollInterval(5*time.Millisecond),
			anansi.WithItemFlushInterval(5*time.Millisecond),
		)
		defer eng.Close()

		if eng.Paused() {
			t.Fatal("new engine should not start paused")
		}

		runErrCh := make(chan error, 1)
		go func() {
			runErrCh <- eng.Run(context.Background(), spider)
		}()

		<-firstStarted
		// Pause while the first request is in-flight; idempotent double Pause.
		eng.Pause()
		eng.Pause()
		if !eng.Paused() {
			t.Fatal("expected Paused() == true")
		}

		// Release the in-flight request: parse, item flush, and ack must complete
		// cleanly while workers do NOT pop any of the remaining 4 URLs.
		close(releaseFirst)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()

		select {
		case err := <-runErrCh:
			t.Fatalf("engine prematurely exited while paused: err=%v", err)
		default:
		}

		if got := downloads.Load(); got != 1 {
			t.Fatalf("downloads while paused = %d, want 1", got)
		}
		if got := len(pipe.snapshot()); got != 1 {
			t.Fatalf("flushed items while paused = %d, want 1", got)
		}

		// Resume (idempotent) and verify all remaining URLs complete cleanly.
		eng.Resume()
		eng.Resume()
		if eng.Paused() {
			t.Fatal("expected Paused() == false after Resume")
		}

		if err := <-runErrCh; err != nil {
			t.Fatalf("Engine.Run returned error: %v", err)
		}
		if got := downloads.Load(); got != int32(len(urls)) {
			t.Fatalf("total downloads = %d, want %d", got, len(urls))
		}
		if got := len(pipe.snapshot()); got != len(urls) {
			t.Fatalf("total items = %d, want %d", got, len(urls))
		}
	})
}

func TestEnginePausePreventsIdleExitOnZeroSeedsSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spider := &staticSpider{
			name:    "empty-paused",
			urls:    nil,
			handler: func(context.Context, *anansi.Scope, *anansi.Response) error { return nil },
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(2),
			anansi.WithDownloader(stubDownloaderFunc(func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{Request: att.Request, StatusCode: 200}, nil
			})),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		defer eng.Close()

		eng.Pause()

		done := make(chan error, 1)
		go func() {
			done <- eng.Run(context.Background(), spider)
		}()

		time.Sleep(50 * time.Millisecond)
		synctest.Wait()

		select {
		case err := <-done:
			t.Fatalf("bounded crawl exited prematurely while paused: err=%v", err)
		default:
		}

		eng.Resume()
		if err := <-done; err != nil {
			t.Fatalf("Run after Resume failed: %v", err)
		}
	})
}

func TestEngineStopAndCancelWhilePausedNoDeadlockSynctest(t *testing.T) {
	t.Run("StopWhilePaused", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			eng := anansi.NewEngine(
				anansi.WithConcurrency(4),
				anansi.WithDownloader(stubDownloaderFunc(func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
					return &anansi.Response{Request: att.Request, StatusCode: 200}, nil
				})),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()
			eng.Pause()

			spider := &staticSpider{
				name:    "stop-paused",
				urls:    []string{"https://example.com/a", "https://example.com/b"},
				handler: func(context.Context, *anansi.Scope, *anansi.Response) error { return nil },
			}

			done := make(chan error, 1)
			go func() {
				done <- eng.Run(context.Background(), spider)
			}()

			time.Sleep(25 * time.Millisecond)
			synctest.Wait()

			eng.Stop()
			if err := <-done; err != nil {
				t.Fatalf("Stop while paused returned err=%v, want nil", err)
			}
		})
	})

	t.Run("CancelCtxWhilePaused", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			eng := anansi.NewEngine(
				anansi.WithConcurrency(4),
				anansi.WithDownloader(stubDownloaderFunc(func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
					return &anansi.Response{Request: att.Request, StatusCode: 200}, nil
				})),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()
			eng.Pause()

			spider := &staticSpider{
				name:    "cancel-paused",
				urls:    []string{"https://example.com/a", "https://example.com/b"},
				handler: func(context.Context, *anansi.Scope, *anansi.Response) error { return nil },
			}

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() {
				done <- eng.Run(ctx, spider)
			}()

			time.Sleep(25 * time.Millisecond)
			synctest.Wait()

			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("ctx.Cancel while paused returned err=%v, want context.Canceled", err)
			}
		})
	})
}

func TestCheckpointBudgetSaveAndResumeSetFilter(t *testing.T) {
	cpDir := filepath.Join(t.TempDir(), "cp")
	urls := []string{
		"https://example.com/p1",
		"https://example.com/p2",
		"https://example.com/p3",
		"https://example.com/p4",
		"https://example.com/p5",
	}

	var mu sync.Mutex
	visits := map[string]int{}
	recordVisit := func(u string) {
		mu.Lock()
		visits[u]++
		mu.Unlock()
	}

	makeSpider := func() anansi.Spider {
		return &staticSpider{
			name: "checkpoint-set",
			urls: urls,
			handler: func(ctx context.Context, s *anansi.Scope, resp *anansi.Response) error {
				recordVisit(resp.Request.URL)
				// Emit a link back to p1 from every page to verify restored Filter
				// suppresses already-acked URLs across fresh Engine instances.
				if resp.Request.URL != urls[0] {
					_ = s.EmitRequest(anansi.NewRequest(urls[0]))
				}
				return nil
			},
		}
	}

	dl := stubDownloaderFunc(func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
		return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("ok")}, nil
	})

	// Run 1: stop after 2 requests via CrawlBudget.
	eng1 := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithDownloader(dl),
		anansi.WithMemoryDedup(),
		anansi.WithCheckpointDir(cpDir),
		anansi.WithCrawlBudget(anansi.CrawlBudget{MaxRequests: 2}),
		anansi.WithPollInterval(5*time.Millisecond),
		anansi.WithRequestFlushInterval(5*time.Millisecond),
	)
	if err := eng1.Run(context.Background(), makeSpider()); err != nil {
		t.Fatalf("Run 1 failed: %v", err)
	}
	_ = eng1.Close()

	// Verify atomic checkpoint file exists, permissions are 0600, WireEnvelope wrapped, and no temp files remain.
	cpFile := filepath.Join(cpDir, anansi.CheckpointFileName)
	info, err := os.Stat(cpFile)
	if err != nil {
		t.Fatalf("expected checkpoint.json: %v", err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("checkpoint.json mode = %o, want 0600", info.Mode().Perm())
	}
	raw, err := os.ReadFile(cpFile)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(raw), `{"v":1,"p":`) {
		t.Fatalf("checkpoint.json is not a v1 WireEnvelope: %s", string(raw[:min(len(raw), 64)]))
	}
	entries, err := os.ReadDir(cpDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != anansi.CheckpointFileName {
		t.Fatalf("unexpected files in checkpoint dir (temp leak?): %v", entries)
	}

	snap, err := anansi.LoadCheckpoint(cpDir)
	if err != nil || snap == nil {
		t.Fatalf("LoadCheckpoint failed: snap=%v err=%v", snap, err)
	}
	if snap.SpiderName != "checkpoint-set" || len(snap.Pending) != 3 {
		t.Fatalf("unexpected snapshot: spider=%q pending=%d", snap.SpiderName, len(snap.Pending))
	}

	// Run 2: brand-new Engine instance resumes from cpDir and finishes remaining 3 URLs without re-crawling Run 1 URLs.
	eng2 := anansi.NewEngine(
		anansi.WithConcurrency(2),
		anansi.WithDownloader(dl),
		anansi.WithMemoryDedup(),
		anansi.WithCheckpointDir(cpDir),
		anansi.WithPollInterval(5*time.Millisecond),
		anansi.WithRequestFlushInterval(5*time.Millisecond),
	)
	if err := eng2.Run(context.Background(), makeSpider()); err != nil {
		t.Fatalf("Run 2 failed: %v", err)
	}
	_ = eng2.Close()

	mu.Lock()
	defer mu.Unlock()
	if len(visits) != len(urls) {
		t.Fatalf("visited %d URLs, want %d: %v", len(visits), len(urls), visits)
	}
	for _, u := range urls {
		if visits[u] != 1 {
			t.Fatalf("URL %s visited %d times, want exactly 1 (no re-crawl across resume)", u, visits[u])
		}
	}
}

func TestCheckpointStopSaveAndResumeBloomFilter(t *testing.T) {
	cpDir := filepath.Join(t.TempDir(), "cp-bloom")
	urls := make([]string, 8)
	for i := range urls {
		urls[i] = fmt.Sprintf("https://bloom.example.com/item/%d", i)
	}

	var mu sync.Mutex
	visits := map[string]int{}
	dl := stubDownloaderFunc(func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
		return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("ok")}, nil
	})

	makeSpider := func(stopAfter int, eng *anansi.Engine) anansi.Spider {
		var seen atomic.Int32
		return &staticSpider{
			name: "checkpoint-bloom",
			urls: urls,
			handler: func(ctx context.Context, s *anansi.Scope, resp *anansi.Response) error {
				mu.Lock()
				visits[resp.Request.URL]++
				mu.Unlock()
				if stopAfter > 0 && int(seen.Add(1)) >= stopAfter {
					eng.Stop()
				}
				// Re-emit item 0 to ensure restored BloomFilter suppresses already-acked URLs.
				if resp.Request.URL != urls[0] {
					_ = s.EmitRequest(anansi.NewRequest(urls[0]))
				}
				return nil
			},
		}
	}

	eng1 := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithDownloader(dl),
		anansi.WithMemoryBloomDedup(1000, 0.001),
		anansi.WithCheckpointDir(cpDir),
		anansi.WithPollInterval(5*time.Millisecond),
		anansi.WithRequestFlushInterval(5*time.Millisecond),
	)
	if err := eng1.Run(context.Background(), makeSpider(3, eng1)); err != nil {
		t.Fatalf("Run 1 failed: %v", err)
	}
	_ = eng1.Close()

	eng2 := anansi.NewEngine(
		anansi.WithConcurrency(2),
		anansi.WithDownloader(dl),
		anansi.WithMemoryBloomDedup(1000, 0.001),
		anansi.WithCheckpointDir(cpDir),
		anansi.WithPollInterval(5*time.Millisecond),
		anansi.WithRequestFlushInterval(5*time.Millisecond),
	)
	if err := eng2.Run(context.Background(), makeSpider(0, eng2)); err != nil {
		t.Fatalf("Run 2 failed: %v", err)
	}
	_ = eng2.Close()

	mu.Lock()
	defer mu.Unlock()
	if len(visits) != len(urls) {
		t.Fatalf("visited %d URLs, want %d: %v", len(visits), len(urls), visits)
	}
	for _, u := range urls {
		if visits[u] != 1 {
			t.Fatalf("URL %s visited %d times, want 1", u, visits[u])
		}
	}
}

func TestCheckpointPeriodicSaveSynctest(t *testing.T) {
	cpDir := filepath.Join(t.TempDir(), "periodic")

	synctest.Test(t, func(t *testing.T) {
		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(stubDownloaderFunc(func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{Request: att.Request, StatusCode: 200}, nil
			})),
			anansi.WithMemoryDedup(),
			anansi.WithCheckpointDir(cpDir),
			anansi.WithCheckpointInterval(5*time.Second),
			anansi.WithPollInterval(10*time.Millisecond),
		)
		defer eng.Close()
		eng.Pause()

		spider := &staticSpider{
			name:    "periodic-spider",
			urls:    []string{"https://example.com/1", "https://example.com/2"},
			handler: func(context.Context, *anansi.Scope, *anansi.Response) error { return nil },
		}

		done := make(chan error, 1)
		go func() {
			done <- eng.Run(context.Background(), spider)
		}()

		time.Sleep(6 * time.Second)
		synctest.Wait()

		snap, err := anansi.LoadCheckpoint(cpDir)
		if err != nil {
			t.Fatalf("LoadCheckpoint failed: %v", err)
		}
		if snap == nil || len(snap.Pending) != 2 {
			t.Fatalf("expected periodic checkpoint with 2 pending requests, got %+v", snap)
		}

		eng.Stop()
		if err := <-done; err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
	})
}

func TestCheckpointCodecRoundTripsAndValidation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Bloom filter round-trip across scalable growth layers.
	bf1, err := anansi.NewMemoryBloomFilter(128, 0.01)
	if err != nil {
		t.Fatal(err)
	}
	defer bf1.Close()

	keys := make([]string, 500)
	for i := range keys {
		keys[i] = fmt.Sprintf("fp1:bloom-cp-%05d", i)
	}
	if err := bf1.AddBatch(ctx, keys); err != nil {
		t.Fatal(err)
	}
	rawBloom, err := bf1.ExportCheckpoints()
	if err != nil {
		t.Fatalf("ExportCheckpoints failed: %v", err)
	}

	bf2, err := anansi.NewMemoryBloomFilter(64, 0.05)
	if err != nil {
		t.Fatal(err)
	}
	defer bf2.Close()
	if err := bf2.ImportCheckpoints(rawBloom); err != nil {
		t.Fatalf("ImportCheckpoints failed: %v", err)
	}

	hits, err := bf2.ContainsBatch(ctx, keys)
	if err != nil {
		t.Fatal(err)
	}
	for i, h := range hits {
		if !h {
			t.Fatalf("false negative after Bloom checkpoint restore for %s", keys[i])
		}
	}

	// Corrupt bloom checkpoint rejected.
	if err := bf2.ImportCheckpoints([]byte("not-gzip")); err == nil {
		t.Fatal("expected error importing corrupt bloom checkpoint")
	}

	// Incompatible filter kind rejected by MemorySetFilter.
	sf := anansi.NewMemorySetFilter()
	defer sf.Close()
	if err := sf.ImportCheckpoints([]byte(`{"kind":"bloom","keys":[]}`)); err == nil {
		t.Fatal("expected error importing wrong filter kind into MemorySetFilter")
	}

	// Missing checkpoint directory returns (nil, nil).
	if snap, err := anansi.LoadCheckpoint(filepath.Join(t.TempDir(), "nonexistent")); err != nil || snap != nil {
		t.Fatalf("LoadCheckpoint on missing dir = (%v, %v), want (nil, nil)", snap, err)
	}

	// Corrupt checkpoint file fails fast.
	badDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(badDir, anansi.CheckpointFileName), []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := anansi.LoadCheckpoint(badDir); err == nil {
		t.Fatal("expected error loading corrupt checkpoint.json")
	}
}

func TestHealthMonitorPauseAwareAndHealthzAfterResumeSynctest(t *testing.T) {
	t.Run("EngineHealthMonitorNoStagnationWhilePausedAndHealthyOnResume", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			firstStarted := make(chan struct{})
			releaseFirst := make(chan struct{})
			var startedOnce sync.Once
			var downloads atomic.Int32

			dl := stubDownloaderFunc(func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
				if downloads.Add(1) == 1 {
					startedOnce.Do(func() { close(firstStarted) })
					<-releaseFirst
				}
				return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("ok")}, nil
			})

			var stagnationAlerts atomic.Int32
			notifier := anansi.NotifierFunc(func(_ context.Context, a anansi.Alert) error {
				if a.Kind == anansi.AlertStagnation {
					stagnationAlerts.Add(1)
				}
				return nil
			})

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithDownloader(dl),
				anansi.WithNotifier(notifier),
				anansi.WithHealthMonitor(anansi.HealthMonitorConfig{
					Spider:           "pause-health",
					CheckInterval:    50 * time.Millisecond,
					StagnationWindow: 200 * time.Millisecond,
				}),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			admin := anansi.NewAdminHandler(anansi.WithAdminEngine(eng))

			spider := &staticSpider{
				name: "pause-health",
				urls: []string{
					"https://example.com/1",
					"https://example.com/2",
					"https://example.com/3",
				},
				handler: func(context.Context, *anansi.Scope, *anansi.Response) error { return nil },
			}

			done := make(chan error, 1)
			go func() {
				done <- eng.Run(context.Background(), spider)
			}()

			<-firstStarted
			eng.Pause()
			close(releaseFirst)

			// Stay paused well past StagnationWindow while HealthMonitor ticks repeatedly.
			time.Sleep(1 * time.Second)
			synctest.Wait()

			if got := stagnationAlerts.Load(); got != 0 {
				t.Fatalf("emitted %d AlertStagnation alerts while paused, want 0", got)
			}

			// Resume and immediately query GET /healthz: must stay 200 OK.
			eng.Resume()
			rec := httptest.NewRecorder()
			admin.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("GET /healthz immediately after Resume status=%d body=%s, want 200", rec.Code, rec.Body.String())
			}

			if err := <-done; err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			if got := stagnationAlerts.Load(); got != 0 {
				t.Fatalf("emitted %d AlertStagnation alerts overall, want 0", got)
			}
		})
	})

	t.Run("AttachedAdminHealthMonitorResetsStagnationOnResumeWithoutCheckDuringPause", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			eng := anansi.NewEngine()
			defer eng.Close()

			// Populate backlog in Frontier so stagnation check is active.
			if err := eng.Frontier().PushBatch(context.Background(), []*anansi.Request{
				anansi.NewRequest("https://example.com/queued"),
			}); err != nil {
				t.Fatal(err)
			}

			var stagnationAlerts atomic.Int32
			hm := anansi.NewHealthMonitor(
				anansi.HealthMonitorConfig{
					Spider:           "attached-health",
					StagnationWindow: 200 * time.Millisecond,
				},
				eng.RuntimeStats(),
				eng.Frontier(),
				anansi.NotifierFunc(func(_ context.Context, a anansi.Alert) error {
					if a.Kind == anansi.AlertStagnation {
						stagnationAlerts.Add(1)
					}
					return nil
				}),
			)
			admin := anansi.NewAdminHandler(
				anansi.WithAdminEngine(eng),
				anansi.WithAdminHealth(hm),
			)

			// Prime lastProgressAt before pause.
			if alerts := hm.CheckOnce(context.Background()); len(alerts) != 0 {
				t.Fatalf("unexpected initial alerts: %v", alerts)
			}

			// Pause past StagnationWindow WITHOUT ticking CheckOnce during pause.
			eng.Pause()
			time.Sleep(1 * time.Second)

			// Calling CheckOnce while paused must not alert either.
			if alerts := hm.CheckOnce(context.Background()); len(alerts) != 0 {
				t.Fatalf("unexpected alerts while paused: %v", alerts)
			}

			// Advance another full StagnationWindow while still paused (no CheckOnce), then Resume.
			time.Sleep(1 * time.Second)
			eng.Resume()

			// Immediately after Resume, GET /healthz must return 200 OK (not 503).
			rec := httptest.NewRecorder()
			admin.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("GET /healthz right after Resume status=%d body=%s, want 200", rec.Code, rec.Body.String())
			}
			if got := stagnationAlerts.Load(); got != 0 {
				t.Fatalf("emitted %d AlertStagnation alerts, want 0", got)
			}
		})
	})
}

func TestMemoryFrontierExportBucketCooldowns(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	f := anansi.NewMemoryFrontier(anansi.WithFrontierClock(func() time.Time { return now }))

	ctx := context.Background()
	activeUntil := now.Add(30 * time.Second)
	exactUntil := now
	pastUntil := now.Add(-5 * time.Second)

	if err := f.CooldownBucket(ctx, "active.example.com", activeUntil); err != nil {
		t.Fatalf("CooldownBucket active: %v", err)
	}
	if err := f.CooldownBucket(ctx, "exact.example.com", exactUntil); err != nil {
		t.Fatalf("CooldownBucket exact: %v", err)
	}
	if err := f.CooldownBucket(ctx, "past.example.com", pastUntil); err != nil {
		t.Fatalf("CooldownBucket past: %v", err)
	}

	// Zero now uses frontier clock.
	got, err := f.ExportBucketCooldowns(time.Time{})
	if err != nil {
		t.Fatalf("ExportBucketCooldowns(zero): %v", err)
	}
	if len(got) != 1 || !got["active.example.com"].Equal(activeUntil) {
		t.Fatalf("ExportBucketCooldowns(zero) = %v, want only active.example.com=%v", got, activeUntil)
	}

	// Returned map is a fresh copy (mutations do not affect frontier state).
	got["active.example.com"] = now.Add(time.Hour)
	got["injected.example.com"] = now.Add(time.Hour)
	got2, err := f.ExportBucketCooldowns(now)
	if err != nil {
		t.Fatalf("ExportBucketCooldowns(now): %v", err)
	}
	if len(got2) != 1 || !got2["active.example.com"].Equal(activeUntil) {
		t.Fatalf("frontier state mutated by caller map edit: %v", got2)
	}

	// Querying after activeUntil returns empty.
	gotAfter, err := f.ExportBucketCooldowns(activeUntil)
	if err != nil {
		t.Fatalf("ExportBucketCooldowns(activeUntil): %v", err)
	}
	if len(gotAfter) != 0 {
		t.Fatalf("expected empty cooldowns at deadline, got %v", gotAfter)
	}

	// Closed frontier returns ErrFrontierClosed.
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := f.ExportBucketCooldowns(now); !errors.Is(err, anansi.ErrFrontierClosed) {
		t.Fatalf("ExportBucketCooldowns on closed frontier = %v, want ErrFrontierClosed", err)
	}
}

func TestCheckpointBucketCooldownPersistenceSynctest(t *testing.T) {
	t.Run("ActiveCooldownSurvivesRestartWhileSiblingProceeds", func(t *testing.T) {
		cpDir := filepath.Join(t.TempDir(), "cp-cooldown")

		synctest.Test(t, func(t *testing.T) {
			ctx := context.Background()
			startTime := time.Now()
			cooldownDur := 5 * time.Second
			cooldownDeadline := startTime.Add(cooldownDur)

			f1 := anansi.NewMemoryFrontier()
			defer f1.Close()

			if err := f1.PushBatch(ctx, []*anansi.Request{
				anansi.NewRequest("https://slow.example.com/1"),
				anansi.NewRequest("https://fast.example.com/1"),
			}); err != nil {
				t.Fatalf("PushBatch: %v", err)
			}
			if err := f1.CooldownBucket(ctx, "slow.example.com", cooldownDeadline); err != nil {
				t.Fatalf("CooldownBucket: %v", err)
			}

			// Run 1 starts paused, persists checkpoint on Stop without popping.
			eng1 := anansi.NewEngine(
				anansi.WithConcurrency(2),
				anansi.WithFrontier(f1),
				anansi.WithDownloader(stubDownloaderFunc(func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
					return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK}, nil
				})),
				anansi.WithCheckpointDir(cpDir),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng1.Close()
			eng1.Pause()

			emptySpider := &staticSpider{
				name:    "cooldown-cp",
				urls:    nil,
				handler: func(context.Context, *anansi.Scope, *anansi.Response) error { return nil },
			}
			run1Done := make(chan error, 1)
			go func() {
				run1Done <- eng1.Run(ctx, emptySpider)
			}()
			time.Sleep(20 * time.Millisecond)
			synctest.Wait()
			eng1.Stop()
			if err := <-run1Done; err != nil {
				t.Fatalf("Run 1 failed: %v", err)
			}

			snap, err := anansi.LoadCheckpoint(cpDir)
			if err != nil || snap == nil {
				t.Fatalf("LoadCheckpoint: snap=%v err=%v", snap, err)
			}
			if len(snap.BucketCooldowns) != 1 || !snap.BucketCooldowns["slow.example.com"].Equal(cooldownDeadline) {
				t.Fatalf("BucketCooldowns = %v, want slow.example.com=%v", snap.BucketCooldowns, cooldownDeadline)
			}

			// Run 2 restores into a fresh Engine + MemoryFrontier.
			var mu sync.Mutex
			downloadTimes := map[string]time.Time{}
			dl2 := stubDownloaderFunc(func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
				mu.Lock()
				downloadTimes[att.Request.URL] = time.Now()
				mu.Unlock()
				return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("ok")}, nil
			})

			eng2 := anansi.NewEngine(
				anansi.WithConcurrency(2),
				anansi.WithDownloader(dl2),
				anansi.WithCheckpointDir(cpDir),
				anansi.WithPollInterval(10*time.Millisecond),
			)
			defer eng2.Close()

			if err := eng2.Run(ctx, emptySpider); err != nil {
				t.Fatalf("Run 2 failed: %v", err)
			}

			mu.Lock()
			defer mu.Unlock()
			fastAt, okFast := downloadTimes["https://fast.example.com/1"]
			slowAt, okSlow := downloadTimes["https://slow.example.com/1"]
			if !okFast || !okSlow {
				t.Fatalf("missing downloads: %v", downloadTimes)
			}
			if !fastAt.Before(cooldownDeadline) {
				t.Fatalf("fast.example.com should proceed before slow cooldown deadline: fastAt=%v deadline=%v", fastAt, cooldownDeadline)
			}
			if slowAt.Before(cooldownDeadline) {
				t.Fatalf("slow.example.com downloaded before restored cooldown deadline: slowAt=%v deadline=%v", slowAt, cooldownDeadline)
			}
		})
	})

	t.Run("ExpiredCooldownsIgnoredOnRestore", func(t *testing.T) {
		cpDir := filepath.Join(t.TempDir(), "cp-expired-cd")

		synctest.Test(t, func(t *testing.T) {
			now := time.Now().UTC()
			snap := anansi.CheckpointSnapshot{
				Version:    anansi.CheckpointFormatVersion,
				SpiderName: "expired-cd",
				SavedAt:    now.Add(-time.Minute),
				SeedDone:   true,
				Pending:    []*anansi.Request{anansi.NewRequest("https://expired.example.com/1")},
				BucketCooldowns: map[string]time.Time{
					"expired.example.com": now.Add(-10 * time.Second),
					"":                    now.Add(time.Hour),
				},
			}
			if err := anansi.SaveCheckpoint(cpDir, snap); err != nil {
				t.Fatalf("SaveCheckpoint: %v", err)
			}

			var downloadedAt time.Time
			dl := stubDownloaderFunc(func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
				downloadedAt = time.Now().UTC()
				return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK}, nil
			})

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithDownloader(dl),
				anansi.WithCheckpointDir(cpDir),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			spider := &staticSpider{
				name:    "expired-cd",
				urls:    nil,
				handler: func(context.Context, *anansi.Scope, *anansi.Response) error { return nil },
			}
			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			if downloadedAt.IsZero() || downloadedAt.Sub(now) > time.Second {
				t.Fatalf("expected expired cooldown to be ignored immediately, downloaded delta=%v", downloadedAt.Sub(now))
			}
		})
	})

	t.Run("BackwardCompatibleV1SnapshotWithoutBucketCooldowns", func(t *testing.T) {
		cpDir := t.TempDir()
		legacyJSON := `{"v":1,"p":{"version":1,"spider_name":"legacy-v1","saved_at":"2026-12-25T00:00:00Z","seed_done":true,"pending":[{"id":"req-1","url":"https://legacy.example.com/page","method":"GET","filter_repeat":true}]}}`
		if err := os.WriteFile(filepath.Join(cpDir, anansi.CheckpointFileName), []byte(legacyJSON), 0o600); err != nil {
			t.Fatalf("write legacy checkpoint: %v", err)
		}

		snap, err := anansi.LoadCheckpoint(cpDir)
		if err != nil || snap == nil {
			t.Fatalf("LoadCheckpoint legacy v1: snap=%v err=%v", snap, err)
		}
		if len(snap.BucketCooldowns) != 0 || len(snap.Pending) != 1 || snap.Pending[0].URL != "https://legacy.example.com/page" {
			t.Fatalf("unexpected legacy snapshot: %+v", snap)
		}

		var gotURL string
		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(stubDownloaderFunc(func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
				gotURL = att.Request.URL
				return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK}, nil
			})),
			anansi.WithCheckpointDir(cpDir),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		defer eng.Close()

		spider := &staticSpider{
			name:    "legacy-v1",
			urls:    nil,
			handler: func(context.Context, *anansi.Scope, *anansi.Response) error { return nil },
		}
		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run legacy restore failed: %v", err)
		}
		if gotURL != "https://legacy.example.com/page" {
			t.Fatalf("restored URL = %q, want https://legacy.example.com/page", gotURL)
		}
	})
}
