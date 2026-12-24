package anansi_test

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestRuntimeStatsHistogramQuantilesAndBuckets(t *testing.T) {
	t.Parallel()

	stats := anansi.NewRuntimeStats()
	empty := stats.Snapshot()
	if len(empty.LatencyBuckets) != 32 {
		t.Fatalf("len(LatencyBuckets) = %d, want 32", len(empty.LatencyBuckets))
	}
	if !empty.LatencyBuckets[31].Inf {
		t.Fatal("last bucket must have Inf=true")
	}
	if empty.DownloadLatencyP50 != 0 || empty.DownloadLatencyP95 != 0 || empty.DownloadLatencyP99 != 0 {
		t.Fatalf("empty quantiles should be 0, got P50=%v P95=%v P99=%v",
			empty.DownloadLatencyP50, empty.DownloadLatencyP95, empty.DownloadLatencyP99)
	}

	// 90 fast requests (~5ms), 8 medium requests (~100ms), 2 slow requests (~2s).
	for range 90 {
		stats.RecordDownload(200, 5*time.Millisecond, nil)
	}
	for range 8 {
		stats.RecordDownload(200, 100*time.Millisecond, nil)
	}
	for range 2 {
		stats.ObserveDuration(anansi.MetricDownloadDuration, 2*time.Second)
	}
	// Edge cases: negative duration clamps to lowest bucket; > 60s goes to +Inf.
	stats.ObserveDuration(anansi.MetricDownloadDuration, -5*time.Millisecond)
	stats.ObserveDuration(anansi.MetricDownloadDuration, 120*time.Second)

	snap := stats.Snapshot()
	if snap.LatencyCount != 102 {
		t.Fatalf("LatencyCount = %d, want 102", snap.LatencyCount)
	}
	if snap.LatencyBuckets[31].Count != 102 {
		t.Fatalf("+Inf bucket count = %d, want 102", snap.LatencyBuckets[31].Count)
	}
	// Verify cumulative monotonicity across all 32 buckets.
	for i := 1; i < len(snap.LatencyBuckets); i++ {
		if snap.LatencyBuckets[i].Count < snap.LatencyBuckets[i-1].Count {
			t.Fatalf("non-monotonic cumulative buckets at %d: %d < %d",
				i, snap.LatencyBuckets[i].Count, snap.LatencyBuckets[i-1].Count)
		}
	}
	// P50 should land in the (3ms, 5ms] bucket, P95 in (75ms, 100ms], P99 in (1.5s, 2s].
	if snap.DownloadLatencyP50 < 3*time.Millisecond || snap.DownloadLatencyP50 > 5*time.Millisecond {
		t.Fatalf("P50 = %v, want in [3ms, 5ms]", snap.DownloadLatencyP50)
	}
	if snap.DownloadLatencyP95 < 75*time.Millisecond || snap.DownloadLatencyP95 > 100*time.Millisecond {
		t.Fatalf("P95 = %v, want in [75ms, 100ms]", snap.DownloadLatencyP95)
	}
	if snap.DownloadLatencyP99 < 1500*time.Millisecond || snap.DownloadLatencyP99 > 2*time.Second {
		t.Fatalf("P99 = %v, want in [1.5s, 2s]", snap.DownloadLatencyP99)
	}
	if !(snap.DownloadLatencyP50 <= snap.DownloadLatencyP95 && snap.DownloadLatencyP95 <= snap.DownloadLatencyP99) {
		t.Fatalf("non-monotonic quantiles: P50=%v P95=%v P99=%v",
			snap.DownloadLatencyP50, snap.DownloadLatencyP95, snap.DownloadLatencyP99)
	}

	// Concurrent safety under -race.
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 200 {
				d := time.Duration(id*10+i) * time.Millisecond
				stats.RecordDownload(200, d, nil)
				if i%50 == 0 {
					_ = stats.Snapshot()
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestRuntimeStatsHistogramZeroAllocs(t *testing.T) {
	stats := anansi.NewRuntimeStats()
	if allocs := testing.AllocsPerRun(1000, func() {
		stats.RecordDownload(200, 12*time.Millisecond, nil)
	}); allocs != 0 {
		t.Fatalf("RecordDownload allocs/op = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		stats.ObserveDuration(anansi.MetricDownloadDuration, 42*time.Millisecond)
	}); allocs != 0 {
		t.Fatalf("ObserveDuration allocs/op = %v, want 0", allocs)
	}
}

func BenchmarkRuntimeStatsObserveDuration(b *testing.B) {
	stats := anansi.NewRuntimeStats()
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		stats.ObserveDuration(anansi.MetricDownloadDuration, time.Duration(i%1000)*time.Millisecond)
	}
}

func TestAdminHandlerEndpointsAndAuth(t *testing.T) {
	t.Parallel()

	eng := anansi.NewEngine()
	defer eng.Close()

	stats := eng.RuntimeStats()
	for range 10 {
		stats.RecordDownload(200, 10*time.Millisecond, nil)
	}
	stats.RecordDownload(500, 250*time.Millisecond, errors.New("server error"))
	stats.RecordItemsSaved(42)
	stats.SetGauge("custom_queue_depth", 7)

	var notifierCalls atomic.Int32
	hm := anansi.NewHealthMonitor(
		anansi.HealthMonitorConfig{
			Spider:         "admin-test",
			MinSamples:     5,
			MaxFailureRate: 0.5,
			MaxDeadLetters: 1,
		},
		stats,
		eng.Frontier(),
		anansi.NotifierFunc(func(context.Context, anansi.Alert) error {
			notifierCalls.Add(1)
			return nil
		}),
	)

	h := anansi.NewAdminHandler(
		anansi.WithAdminEngine(eng),
		anansi.WithAdminHealth(hm),
		anansi.WithAdminBearerToken("s3cr3t-token"),
	)

	// 1. Auth enforcement (missing, wrong, non-bearer).
	for _, hdr := range []string{"", "Bearer wrong", "Basic dXNlcjpwYXNz"} {
		req := httptest.NewRequest(http.MethodGet, "/stats", nil)
		if hdr != "" {
			req.Header.Set("Authorization", hdr)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("auth=%q status=%d, want 401", hdr, rec.Code)
		}
	}

	authReq := func(method, path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, nil)
		req.Header.Set("Authorization", "Bearer s3cr3t-token")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 2. Method enforcement: POST/PUT/DELETE -> 405 Method Not Allowed.
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		rec := authReq(method, "/stats")
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s /stats status=%d, want 405", method, rec.Code)
		}
		if allow := rec.Header().Get("Allow"); allow != "GET, HEAD" {
			t.Fatalf("Allow header = %q, want %q", allow, "GET, HEAD")
		}
	}

	// 3. GET /healthz healthy -> 200 OK; HEAD /healthz -> 200 with empty body.
	rec := authReq(http.MethodGet, "/healthz")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /healthz status=%d body=%s", rec.Code, rec.Body.String())
	}
	var healthBody struct {
		Status  string   `json:"status"`
		Healthy bool     `json:"healthy"`
		Paused  bool     `json:"paused"`
		Reasons []string `json:"reasons"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &healthBody, anansi.JSONUnmarshalOptions()); err != nil {
		t.Fatalf("unmarshal /healthz: %v", err)
	}
	if !healthBody.Healthy || healthBody.Status != "ok" || healthBody.Paused {
		t.Fatalf("unexpected healthy response: %+v", healthBody)
	}

	headRec := authReq(http.MethodHead, "/healthz")
	if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 {
		t.Fatalf("HEAD /healthz code=%d len=%d", headRec.Code, headRec.Body.Len())
	}

	// 4. GET /stats includes quantiles, buckets, and live paused flag.
	eng.Pause()
	statsRec := authReq(http.MethodGet, "/stats")
	if statsRec.Code != http.StatusOK {
		t.Fatalf("GET /stats status=%d", statsRec.Code)
	}
	var statsBody struct {
		anansi.StatsSnapshot
		Paused bool `json:"paused"`
	}
	if err := json.Unmarshal(statsRec.Body.Bytes(), &statsBody, anansi.JSONUnmarshalOptions()); err != nil {
		t.Fatalf("unmarshal /stats: %v", err)
	}
	if !statsBody.Paused || statsBody.DownloadsTotal != 11 || statsBody.ItemsSaved != 42 {
		t.Fatalf("unexpected /stats body: %+v", statsBody)
	}
	if statsBody.DownloadLatencyP50 <= 0 || statsBody.DownloadLatencyP99 < statsBody.DownloadLatencyP50 {
		t.Fatalf("unexpected /stats latencies: P50=%v P99=%v", statsBody.DownloadLatencyP50, statsBody.DownloadLatencyP99)
	}
	if len(statsBody.LatencyBuckets) != 32 {
		t.Fatalf("expected 32 latency buckets, got %d", len(statsBody.LatencyBuckets))
	}

	// 5. GET /batch -> 404 when BatchCoordinator not configured.
	if batchRec := authReq(http.MethodGet, "/batch"); batchRec.Code != http.StatusNotFound {
		t.Fatalf("GET /batch without coordinator status=%d, want 404", batchRec.Code)
	}

	// 6. GET /metrics -> valid Prometheus exposition text.
	metricsRec := authReq(http.MethodGet, "/metrics")
	if metricsRec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status=%d", metricsRec.Code)
	}
	metricsText := metricsRec.Body.String()
	for _, want := range []string{
		"anansi_downloads_total 11\n",
		"anansi_errors_total 1\n",
		"anansi_items_saved_total 42\n",
		`anansi_http_responses_total{code="200"} 10` + "\n",
		`anansi_download_duration_seconds_bucket{le="0.001"}`,
		`anansi_download_duration_seconds_bucket{le="+Inf"} 11` + "\n",
		"anansi_download_duration_seconds_count 11\n",
		"anansi_engine_paused 1\n",
		"custom_queue_depth 7\n",
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, metricsText)
		}
	}

	// 7. Breach HealthMonitor threshold -> /healthz returns 503 WITHOUT calling Notifier.
	stats.RecordDeadLetter()
	stats.RecordDeadLetter()
	unhealthyRec := authReq(http.MethodGet, "/healthz")
	if unhealthyRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /healthz after dead-letter breach status=%d, want 503", unhealthyRec.Code)
	}
	if notifierCalls.Load() != 0 {
		t.Fatalf("read-only /healthz triggered %d notifier calls, want 0", notifierCalls.Load())
	}

	// 8. Unknown path -> 404.
	if nfRec := authReq(http.MethodGet, "/unknown"); nfRec.Code != http.StatusNotFound {
		t.Fatalf("GET /unknown status=%d, want 404", nfRec.Code)
	}
}

type adminMemoryBatchStore struct {
	mu    sync.Mutex
	batch *anansi.BatchRecord
}

func (s *adminMemoryBatchStore) CurrentBatch(_ context.Context, _ string) (*anansi.BatchRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.batch == nil {
		return nil, nil
	}
	cp := *s.batch
	return &cp, nil
}
func (s *adminMemoryBatchStore) AdvanceBatch(_ context.Context, spider string, prev int64) (*anansi.BatchRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batch = &anansi.BatchRecord{Spider: spider, Version: prev + 1, StartedAt: time.Now(), TotalTasks: 10, DoneTasks: 4, FailedTasks: 1}
	cp := *s.batch
	return &cp, nil
}
func (s *adminMemoryBatchStore) UpdateProgress(_ context.Context, _ string, _ int64, doneDelta, failedDelta int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.batch != nil {
		s.batch.DoneTasks += doneDelta
		s.batch.FailedTasks += failedDelta
	}
	return nil
}
func (s *adminMemoryBatchStore) Close() error { return nil }

func TestAdminHandlerBatchEndpoint(t *testing.T) {
	t.Parallel()

	bs := &adminMemoryBatchStore{}
	bc := anansi.NewBatchCoordinator(
		anansi.BatchCoordinatorConfig{
			TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{Spider: "shop"},
			BatchInterval:         time.Hour,
		},
		nil,
		bs,
		nil,
		nil,
		nil,
	)
	if err := bc.SyncAndMaybeAdvance(context.Background()); err != nil {
		t.Fatalf("SyncAndMaybeAdvance failed: %v", err)
	}

	h := anansi.NewAdminHandler(
		anansi.WithAdminStats(anansi.NewRuntimeStats()),
		anansi.WithAdminBatchCoordinator(bc),
	)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/batch", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /batch status=%d body=%s", rec.Code, rec.Body.String())
	}
	var prog anansi.BatchProgress
	if err := json.Unmarshal(rec.Body.Bytes(), &prog, anansi.JSONUnmarshalOptions()); err != nil {
		t.Fatalf("unmarshal /batch: %v", err)
	}
	if prog.Spider != "shop" || prog.Version != 1 || prog.TotalTasks != 10 || prog.DoneTasks != 4 || prog.RemainingTasks != 5 {
		t.Fatalf("unexpected BatchProgress: %+v", prog)
	}

	metricsRec := httptest.NewRecorder()
	h.ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(metricsRec.Body.String(), "anansi_batch_remaining_tasks 5\n") {
		t.Fatalf("expected batch gauge in /metrics:\n%s", metricsRec.Body.String())
	}
}

func TestAdminMetricsOpenMetricsHistogramCompliance(t *testing.T) {
	t.Parallel()

	t.Run("NilEngineAndStatsEmitsAllZeroBuckets", func(t *testing.T) {
		h := anansi.NewAdminHandler()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /metrics status=%d, want 200", rec.Code)
		}
		body := rec.Body.String()
		for _, want := range []string{
			`anansi_download_duration_seconds_bucket{le="0.001"} 0` + "\n",
			`anansi_download_duration_seconds_bucket{le="60"} 0` + "\n",
			`anansi_download_duration_seconds_bucket{le="+Inf"} 0` + "\n",
			"anansi_download_duration_seconds_sum 0\n",
			"anansi_download_duration_seconds_count 0\n",
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("/metrics with nil engine/stats missing %q:\n%s", want, body)
			}
		}
		if got := strings.Count(body, "anansi_download_duration_seconds_bucket{"); got != 32 {
			t.Fatalf("bucket line count = %d, want 32", got)
		}
	})

	t.Run("NegativeDurationClampedToZeroSum", func(t *testing.T) {
		stats := anansi.NewRuntimeStats()
		stats.ObserveDuration(anansi.MetricDownloadDuration, -25*time.Millisecond)
		stats.RecordDownload(200, -10*time.Millisecond, nil)

		snap := stats.Snapshot()
		if snap.LatencySum < 0 || snap.LatencySum != 0 {
			t.Fatalf("LatencySum = %v, want 0", snap.LatencySum)
		}
		if snap.AvgLatency < 0 {
			t.Fatalf("AvgLatency = %v, want >= 0", snap.AvgLatency)
		}
		if snap.LatencyCount != 2 || snap.LatencyBuckets[len(snap.LatencyBuckets)-1].Count != 2 {
			t.Fatalf("count=%d +Inf=%d, want 2", snap.LatencyCount, snap.LatencyBuckets[len(snap.LatencyBuckets)-1].Count)
		}

		h := anansi.NewAdminHandler(anansi.WithAdminStats(stats))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		body := rec.Body.String()
		if !strings.Contains(body, "anansi_download_duration_seconds_sum 0\n") {
			t.Fatalf("expected non-negative _sum 0 in /metrics:\n%s", body)
		}
		if !strings.Contains(body, `anansi_download_duration_seconds_bucket{le="+Inf"} 2`+"\n") {
			t.Fatalf("expected +Inf bucket 2 in /metrics:\n%s", body)
		}
	})

	t.Run("ConcurrentRecordAndSnapshotExactInfCountMatch", func(t *testing.T) {
		stats := anansi.NewRuntimeStats()
		done := make(chan struct{})
		var wg sync.WaitGroup
		for g := range 4 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; ; i++ {
					select {
					case <-done:
						return
					default:
					}
					stats.RecordDownload(200, time.Duration((id+i)%500)*time.Millisecond, nil)
				}
			}(g)
		}
		for range 500 {
			snap := stats.Snapshot()
			infCount := snap.LatencyBuckets[len(snap.LatencyBuckets)-1].Count
			if int64(infCount) != snap.LatencyCount {
				close(done)
				wg.Wait()
				t.Fatalf("skew detected: +Inf bucket=%d != LatencyCount=%d", infCount, snap.LatencyCount)
			}
			if snap.LatencySum < 0 {
				close(done)
				wg.Wait()
				t.Fatalf("negative LatencySum: %v", snap.LatencySum)
			}
		}
		close(done)
		wg.Wait()
	})
}
