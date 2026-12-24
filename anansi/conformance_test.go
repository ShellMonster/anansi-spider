package anansi_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/testkit"
)

func TestMemoryFrontierConformance(t *testing.T) {
	testkit.RunFrontierConformance(t, func(t *testing.T) anansi.Frontier {
		return anansi.NewMemoryFrontier()
	})
}

func TestMemoryRateLimiterConformance(t *testing.T) {
	testkit.RunRateLimiterConformance(t, func(t *testing.T) anansi.RateLimiter {
		return anansi.NewMemoryRateLimiter()
	})
}

func TestHTTPDownloaderSecurityConformance(t *testing.T) {
	testkit.RunDownloaderSecurityConformance(t, testkit.DownloaderConformanceOptions{
		NewNormal: func(t *testing.T, maxBodyBytes int64, truncate bool) anansi.Downloader {
			return anansi.NewHTTPDownloader(
				anansi.WithMaxBodyBytes(maxBodyBytes),
				anansi.WithTruncateOnMaxBody(truncate),
				anansi.WithRequestTimeout(5*time.Second),
			)
		},
		NewSSRFHardened: func(t *testing.T) anansi.Downloader {
			sd := anansi.NewSafeDialer(anansi.WithBlockPrivateHostSuffixes(true))
			return anansi.NewHTTPDownloader(
				anansi.WithSafeDialer(sd),
				anansi.WithRequestTimeout(3*time.Second),
			)
		},
		NewRedirectSSRFDownloader: func(t *testing.T) anansi.Downloader {
			sd := anansi.NewSafeDialer(
				anansi.WithAllowLoopback(true),
				anansi.WithBlockPrivateHostSuffixes(true),
			)
			return anansi.NewHTTPDownloader(
				anansi.WithSafeDialer(sd),
				anansi.WithRequestTimeout(3*time.Second),
			)
		},
	})
}

func TestMemoryAccountPoolConformance(t *testing.T) {
	testkit.RunAccountPoolConformance(t, func(t *testing.T, relogin anansi.ReloginFunc) anansi.AccountPool {
		var opts []anansi.MemoryAccountPoolOption
		if relogin != nil {
			opts = append(opts, anansi.WithAccountRelogin(relogin))
		}
		return anansi.NewMemoryAccountPool(nil, opts...)
	})
}

func TestMemoryProxyPoolConformance(t *testing.T) {
	testkit.RunProxyPoolConformance(t, func(t *testing.T) anansi.ProxyPool {
		return anansi.NewMemoryProxyPool(nil)
	})
}

func TestMemorySetFilterConformance(t *testing.T) {
	testkit.RunFilterConformance(t, func(t *testing.T) anansi.Filter {
		return anansi.NewMemorySetFilter()
	})
}

func TestMemoryBloomFilterConformance(t *testing.T) {
	testkit.RunFilterConformance(t, func(t *testing.T) anansi.Filter {
		bf, err := anansi.NewMemoryBloomFilter(4096, 0.001)
		if err != nil {
			t.Fatalf("NewMemoryBloomFilter: %v", err)
		}
		return bf
	})
}

func TestJSONLPipelineConformance(t *testing.T) {
	testkit.RunPipelineConformance(t, func(t *testing.T) anansi.Pipeline {
		return anansi.NewJSONLPipeline(t.TempDir())
	})
}

func TestCSVPipelineConformance(t *testing.T) {
	testkit.RunPipelineConformance(t, func(t *testing.T) anansi.Pipeline {
		return anansi.NewCSVPipeline(t.TempDir())
	})
}

// --- Reference in-memory TaskStore & BatchStore verifying storage conformance suites ---

type refTaskStore struct {
	mu    sync.Mutex
	tasks []anansi.SeedTask
}

func (s *refTaskStore) EnqueueBatch(_ context.Context, tasks []anansi.SeedTask) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, tk := range tasks {
		exists := false
		for _, cur := range s.tasks {
			if cur.ID == tk.ID {
				exists = true
				break
			}
		}
		if !exists {
			s.tasks = append(s.tasks, tk)
		}
	}
	return nil
}

func (s *refTaskStore) ClaimBatch(_ context.Context, spider, owner string, limit int, leaseTTL time.Duration) ([]anansi.SeedTask, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	var out []anansi.SeedTask
	for i := range s.tasks {
		if len(out) >= limit {
			break
		}
		if s.tasks[i].Spider == spider && s.tasks[i].State == anansi.TaskPending {
			s.tasks[i].State = anansi.TaskRunning
			s.tasks[i].LeaseOwner = owner
			s.tasks[i].LeaseUntil = now.Add(leaseTTL)
			s.tasks[i].Attempts++
			s.tasks[i].UpdatedAt = now
			out = append(out, s.tasks[i])
		}
	}
	return out, nil
}

func (s *refTaskStore) MarkDone(_ context.Context, taskID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.tasks {
		if s.tasks[i].ID == taskID {
			if s.tasks[i].State != anansi.TaskRunning {
				return anansi.ErrLeaseLost
			}
			s.tasks[i].State = anansi.TaskDone
			s.tasks[i].LeaseOwner = ""
			s.tasks[i].LeaseUntil = time.Time{}
			return nil
		}
	}
	return anansi.ErrLeaseLost
}

func (s *refTaskStore) MarkFailed(_ context.Context, taskID string, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.tasks {
		if s.tasks[i].ID == taskID {
			if s.tasks[i].State != anansi.TaskRunning {
				return anansi.ErrLeaseLost
			}
			s.tasks[i].State = anansi.TaskFailed
			s.tasks[i].LastError = reason
			s.tasks[i].LeaseOwner = ""
			s.tasks[i].LeaseUntil = time.Time{}
			return nil
		}
	}
	return anansi.ErrLeaseLost
}

func (s *refTaskStore) ReclaimExpired(_ context.Context, spider string, now time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for i := range s.tasks {
		if s.tasks[i].Spider == spider && s.tasks[i].State == anansi.TaskRunning &&
			!s.tasks[i].LeaseUntil.IsZero() && !s.tasks[i].LeaseUntil.After(now) {
			if s.tasks[i].MaxAttempts > 0 && s.tasks[i].Attempts >= s.tasks[i].MaxAttempts {
				s.tasks[i].State = anansi.TaskFailed
			} else {
				s.tasks[i].State = anansi.TaskPending
			}
			s.tasks[i].LeaseOwner = ""
			s.tasks[i].LeaseUntil = time.Time{}
			n++
		}
	}
	return n, nil
}

func (s *refTaskStore) Close() error { return nil }

type refBatchStore struct {
	mu      sync.Mutex
	records map[string]*anansi.BatchRecord
}

func (s *refBatchStore) CurrentBatch(_ context.Context, spider string) (*anansi.BatchRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.records[spider]
	if rec == nil {
		return nil, nil
	}
	cp := *rec
	return &cp, nil
}

func (s *refBatchStore) AdvanceBatch(_ context.Context, spider string, prevVersion int64) (*anansi.BatchRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.records == nil {
		s.records = make(map[string]*anansi.BatchRecord)
	}
	cur := s.records[spider]
	var curVer int64
	if cur != nil {
		curVer = cur.Version
	}
	if curVer != prevVersion {
		return nil, fmt.Errorf("batch version conflict: want %d got %d", prevVersion, curVer)
	}
	next := &anansi.BatchRecord{
		Spider:    spider,
		Version:   prevVersion + 1,
		StartedAt: time.Now().UTC(),
	}
	s.records[spider] = next
	cp := *next
	return &cp, nil
}

func (s *refBatchStore) UpdateProgress(_ context.Context, spider string, version int64, doneDelta, failedDelta int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.records[spider]
	if cur == nil || cur.Version != version {
		return fmt.Errorf("batch %q v%d not found", spider, version)
	}
	cur.DoneTasks += doneDelta
	cur.FailedTasks += failedDelta
	return nil
}

func (s *refBatchStore) Close() error { return nil }

func TestReferenceStorageConformance(t *testing.T) {
	testkit.RunTaskStoreConformance(t, func(t *testing.T) anansi.TaskStore {
		return &refTaskStore{}
	})
	testkit.RunBatchStoreConformance(t, func(t *testing.T) anansi.BatchStore {
		return &refBatchStore{}
	})
}

// --- ChaosServer Endpoints & TLS Verification ---

func TestChaosServerEndpointsAndTLS(t *testing.T) {
	tlsChaos := testkit.NewTLSChaosServer(t)
	dl := anansi.NewHTTPDownloader(
		anansi.WithTLSConfig(tlsChaos.TLSConfig()),
		anansi.WithRequestTimeout(5*time.Second),
	)
	t.Cleanup(func() { _ = dl.Close() })

	ctx := context.Background()

	// /auth-401 rejects missing auth, tracks Proxy-Authorization leak, accepts configured token.
	tlsChaos.SetAuthToken("wave7a-secret")
	unauthReq := anansi.NewRequest(tlsChaos.URL()+"/auth-401", anansi.WithHeader("Proxy-Authorization", "Basic leak"))
	resp401, err := dl.Download(ctx, &anansi.Attempt{Request: unauthReq, AttemptNum: 1})
	if err != nil {
		t.Fatalf("Download(/auth-401): %v", err)
	}
	if resp401.StatusCode != http.StatusUnauthorized {
		t.Fatalf("/auth-401 status=%d, want 401", resp401.StatusCode)
	}
	if !tlsChaos.ProxyAuthLeaked() || tlsChaos.ProxyAuthLeakCount() != 1 {
		t.Fatalf("expected ProxyAuthLeaked=true count=1, got %v/%d", tlsChaos.ProxyAuthLeaked(), tlsChaos.ProxyAuthLeakCount())
	}

	authReq := anansi.NewRequest(tlsChaos.URL()+"/auth-401", anansi.WithHeader("Authorization", "Bearer wave7a-secret"))
	resp200, err := dl.Download(ctx, &anansi.Attempt{Request: authReq, AttemptNum: 1})
	if err != nil || resp200.StatusCode != http.StatusOK {
		t.Fatalf("/auth-401 authorized: status=%v err=%v", resp200, err)
	}

	// Verify adversarial HTML / encoding / chained-gzip endpoints serve expected content.
	for _, tc := range []struct {
		path    string
		minLen  int
		contain string
	}{
		{"/lying-utf16", 40, `<meta charset="utf-16">`},
		{"/gbk-large", 18 << 10, "anansi-gbk-padding"},
		{"/base-href-evil", 40, `file:///etc/`},
		{"/base-href-empty", 40, `https://evil.invalid/`},
		{"/js-hostile", 40, `alert('trap')`},
	} {
		r, err := dl.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(tlsChaos.URL() + tc.path), AttemptNum: 1})
		if err != nil {
			t.Fatalf("Download(%s): %v", tc.path, err)
		}
		if r.StatusCode != http.StatusOK || len(r.Body) < tc.minLen || !strings.Contains(r.Text(), tc.contain) {
			t.Fatalf("%s unexpected response: status=%d len=%d", tc.path, r.StatusCode, len(r.Body))
		}
	}

	// Verify /chained-gzip returns 5-layer Content-Encoding header.
	rawResp, err := tlsChaos.Client().Get(tlsChaos.URL() + "/chained-gzip")
	if err != nil {
		t.Fatalf("GET /chained-gzip: %v", err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(rawResp.Body, 1<<20))
	_ = rawResp.Body.Close()
	if ce := rawResp.Header.Get("Content-Encoding"); ce != "gzip, gzip, gzip, gzip, gzip" {
		t.Fatalf("/chained-gzip Content-Encoding=%q", ce)
	}
}

// --- Adversarial Root E2E Test with Fault Injection + Goroutine Leak Guard ---

type chaosArticleItem struct {
	ID    string `anansi:"id,pk"`
	Title string `anansi:"title"`
}

func (chaosArticleItem) TableName() string { return "chaos_articles" }

type chaosE2ESpider struct {
	chaos       *testkit.ChaosServer
	wafOpened   atomic.Bool
	throttledOK atomic.Bool
	articles    atomic.Int32
}

func (s *chaosE2ESpider) Name() string { return "chaos-e2e" }

func (s *chaosE2ESpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		seeds := []*anansi.Request{
			anansi.NewRequest(s.chaos.URL()+"/index?n=3", anansi.WithHandler("index")),
			anansi.NewRequest(s.chaos.URL()+"/throttle-429?key=e2e", anansi.WithHandler("throttle")),
			anansi.NewRequest(s.chaos.URL()+"/waf-403", anansi.WithHandler("waf")),
			anansi.NewRequest(s.chaos.URL()+"/empty-gzip", anansi.WithHandler("noop")),
			anansi.NewRequest(s.chaos.URL()+"/status/204", anansi.WithHandler("noop")),
		}
		for _, req := range seeds {
			if !yield(req, nil) {
				return
			}
		}
	}
}

func (s *chaosE2ESpider) Register(r *anansi.Router) {
	r.Handle("index", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		for _, link := range anansi.ExtractLinks(resp) {
			if strings.Contains(link, "/article/") {
				if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("article"))); err != nil {
					return err
				}
			}
		}
		return nil
	})
	r.Handle("article", func(ctx context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		id := strings.TrimPrefix(resp.URL, s.chaos.URL()+"/article/")
		subResp, err := scope.Fetch(ctx, anansi.NewRequest(s.chaos.URL()+"/api/item/"+id))
		if err != nil {
			return err
		}
		var apiData struct {
			ID string `json:"id"`
		}
		apiData, err = subResp.JSON[struct {
			ID string `json:"id"`
		}]()
		if err != nil {
			return err
		}
		if err := scope.EmitItem(chaosArticleItem{ID: apiData.ID, Title: "Article " + apiData.ID}); err != nil {
			return err
		}
		s.articles.Add(1)
		return nil
	})
	r.Handle("throttle", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
		if resp.StatusCode == http.StatusOK {
			s.throttledOK.Store(true)
		}
		return nil
	})
	r.Handle("waf", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
		if resp.StatusCode == http.StatusForbidden {
			s.chaos.SetWAFOpen(true)
			return anansi.Retry(errors.New("waf 403"), anansi.WithRetryAfter(10*time.Millisecond))
		}
		if resp.StatusCode == http.StatusOK {
			s.wafOpened.Store(true)
		}
		return nil
	})
	r.Handle("noop", func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
		return nil
	})
}

func TestAdversarialChaosEngineE2E(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	chaos := testkit.NewChaosServer(t)
	chaos.SetThrottleLimit(1)

	frontier := testkit.NewFaultyFrontier(anansi.NewMemoryFrontier())
	filter := testkit.NewFaultyFilter(anansi.NewMemorySetFilter())
	pipe := testkit.NewFaultyPipeline(anansi.NewJSONLPipeline(t.TempDir()))
	dl := testkit.NewFaultyDownloader(anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second)))

	// Inject deterministic faults across layers:
	// 1) Transient download failure on call 1 -> recovered via retry.
	dl.SetOnDownload(func(call int64, _ *anansi.Attempt) error {
		if call == 1 {
			return errors.New("injected transient transport error")
		}
		return nil
	})
	// 2) Pipeline failure on first WriteBatch -> engine retries parent lease and commits cleanly!
	pipe.SetOnWrite(func(call int64, _ *anansi.ItemBatch) error {
		if call == 1 {
			return errors.New("injected transient pipeline failure")
		}
		return nil
	})
	// 3) Post-Ack filter failure on call 1 (verifying Invariant 4: AckBatch already ran!).
	var ackBeforeFilterErr atomic.Bool
	filter.SetOnAdd(func(call int64, _ []string) error {
		if call == 1 {
			if frontier.AckCalls() > 0 {
				ackBeforeFilterErr.Store(true)
			}
			return errors.New("injected post-ack filter failure")
		}
		return nil
	})

	spider := &chaosE2ESpider{chaos: chaos}
	eng := anansi.NewEngine(
		anansi.WithFrontier(frontier),
		anansi.WithFilter(filter),
		anansi.WithPipeline(pipe),
		anansi.WithDownloader(dl),
		anansi.WithConcurrency(4),
		anansi.WithDefaultMaxRetries(5),
		anansi.WithRetryBackoff(15*time.Millisecond),
		anansi.WithThrottleCooldown(20*time.Millisecond),
		anansi.WithItemBatchSize(1),
		anansi.WithItemFlushInterval(20*time.Millisecond),
		anansi.WithRequestFlushInterval(20*time.Millisecond),
		anansi.WithPollInterval(10*time.Millisecond),
		anansi.WithShutdownTimeout(3*time.Second),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := eng.Run(ctx, spider); err != nil {
		t.Fatalf("Engine.Run: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Engine.Close: %v", err)
	}
	_ = dl.Close()
	_ = pipe.Close()
	_ = filter.Close()
	_ = frontier.Close()
	chaos.Close()

	if !spider.wafOpened.Load() {
		t.Fatal("expected /waf-403 to recover after SetWAFOpen(true)")
	}
	if !spider.throttledOK.Load() {
		t.Fatal("expected /throttle-429 to recover after Retry-After")
	}
	if pipe.WrittenRows() < 3 {
		t.Fatalf("expected >= 3 committed article rows, got %d", pipe.WrittenRows())
	}
	if pipe.FailedWrites() < 1 {
		t.Fatalf("expected injected pipeline fault to trigger, FailedWrites=%d", pipe.FailedWrites())
	}
	if !ackBeforeFilterErr.Load() {
		t.Fatal("expected Frontier.AckBatch to execute before Filter.AddBatch (Invariant 4)")
	}
	if frontier.AckCalls() == 0 || dl.DownloadCalls() == 0 {
		t.Fatalf("unexpected zero counters: acks=%d downloads=%d", frontier.AckCalls(), dl.DownloadCalls())
	}

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}
