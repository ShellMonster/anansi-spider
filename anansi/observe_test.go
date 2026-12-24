package anansi_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestRuntimeStatsMetricsAndConcurrency(t *testing.T) {
	t.Parallel()

	stats := anansi.NewRuntimeStats()
	var m anansi.Metrics = stats

	const workers = 8
	const perWorker = 50
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for j := range perWorker {
				if j%2 == 0 {
					m.IncCounter(anansi.MetricDownloadsTotal, 1,
						anansi.MetricLabel{Key: "status", Value: "success"},
						anansi.MetricLabel{Key: "status_code", Value: "200"},
					)
				} else {
					m.IncCounter(anansi.MetricDownloadsTotal, 1,
						anansi.MetricLabel{Key: "status", Value: "error"},
						anansi.MetricLabel{Key: "status_code", Value: "500"},
					)
				}
				m.ObserveDuration(anansi.MetricDownloadDuration, 10*time.Millisecond)
				m.IncCounter(anansi.MetricRetriesTotal, 1)
				m.IncCounter(anansi.MetricDefersTotal, 1)
				m.IncCounter(anansi.MetricDeadLettersTotal, 1)
				m.IncCounter(anansi.MetricItemsSavedTotal, 2)
			}
		})
	}
	wg.Wait()

	snap := stats.Snapshot()
	wantTotal := int64(workers * perWorker)
	if snap.DownloadsTotal != wantTotal {
		t.Fatalf("DownloadsTotal=%d want %d", snap.DownloadsTotal, wantTotal)
	}
	if snap.DownloadsSuccess != wantTotal/2 || snap.DownloadsError != wantTotal/2 {
		t.Fatalf("success/error=%d/%d want %d/%d", snap.DownloadsSuccess, snap.DownloadsError, wantTotal/2, wantTotal/2)
	}
	if snap.StatusCodes[200] != wantTotal/2 || snap.StatusCodes[500] != wantTotal/2 {
		t.Fatalf("unexpected status codes: %v", snap.StatusCodes)
	}
	if snap.Retries != wantTotal || snap.Defers != wantTotal || snap.DeadLetters != wantTotal {
		t.Fatalf("unexpected counters: retries=%d defers=%d dlq=%d", snap.Retries, snap.Defers, snap.DeadLetters)
	}
	if snap.ItemsSaved != wantTotal*2 {
		t.Fatalf("ItemsSaved=%d want %d", snap.ItemsSaved, wantTotal*2)
	}
	if snap.AvgLatency != 10*time.Millisecond {
		t.Fatalf("AvgLatency=%v want 10ms", snap.AvgLatency)
	}
}

type mockStatsFrontier struct {
	anansi.Frontier
	mu    sync.Mutex
	stats anansi.FrontierStats
}

func (f *mockStatsFrontier) Stats(context.Context) (anansi.FrontierStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stats, nil
}

func (f *mockStatsFrontier) setStats(s anansi.FrontierStats) {
	f.mu.Lock()
	f.stats = s
	f.mu.Unlock()
}

func TestHealthMonitorDeterministicSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stats := anansi.NewRuntimeStats()
		frontier := &mockStatsFrontier{
			stats: anansi.FrontierStats{Ready: 10, InFlight: 2},
		}

		var mu sync.Mutex
		var alerts []anansi.Alert
		notifier := anansi.NotifierFunc(func(_ context.Context, a anansi.Alert) error {
			mu.Lock()
			alerts = append(alerts, a)
			mu.Unlock()
			return nil
		})

		hm := anansi.NewHealthMonitor(anansi.HealthMonitorConfig{
			Spider:           "orders",
			CheckInterval:    10 * time.Second,
			MinSamples:       5,
			MaxFailureRate:   0.5,
			MaxDeadLetters:   2,
			StagnationWindow: 30 * time.Second,
		}, stats, frontier, notifier)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			hm.Run(ctx)
		}()

		// Below MinSamples -> failure rate alert must not fire yet.
		for range 4 {
			stats.RecordDownload(500, time.Millisecond, errors.New("boom"))
		}
		time.Sleep(15 * time.Second)
		synctest.Wait()

		mu.Lock()
		if len(alerts) != 0 {
			t.Fatalf("expected 0 alerts below MinSamples & StagnationWindow, got %v", alerts)
		}
		mu.Unlock()

		// Push past MinSamples (5/5 = 100% failure > 50%) and DeadLetters (3 > 2).
		stats.RecordDownload(500, time.Millisecond, errors.New("boom"))
		stats.RecordDeadLetter()
		stats.RecordDeadLetter()
		stats.RecordDeadLetter()

		// Advance past StagnationWindow (30s from first check at t=10s -> t=40s).
		time.Sleep(35 * time.Second)
		synctest.Wait()

		cancel()
		<-done

		mu.Lock()
		gotKinds := map[anansi.AlertKind]int{}
		for _, a := range alerts {
			gotKinds[a.Kind]++
		}
		mu.Unlock()

		if gotKinds[anansi.AlertHighFailureRate] == 0 {
			t.Errorf("expected AlertHighFailureRate, got %v", gotKinds)
		}
		if gotKinds[anansi.AlertDeadLetters] == 0 {
			t.Errorf("expected AlertDeadLetters, got %v", gotKinds)
		}
		if gotKinds[anansi.AlertStagnation] == 0 {
			t.Errorf("expected AlertStagnation, got %v", gotKinds)
		}
	})
}

func TestHealthMonitorStagnationResetsOnProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stats := anansi.NewRuntimeStats()
		frontier := &mockStatsFrontier{stats: anansi.FrontierStats{Ready: 5}}

		hm := anansi.NewHealthMonitor(anansi.HealthMonitorConfig{
			Spider:           "progress",
			StagnationWindow: 20 * time.Second,
		}, stats, frontier, nil)

		if got := hm.CheckOnce(context.Background()); len(got) != 0 {
			t.Fatalf("initial check should not alert: %v", got)
		}

		// Advance 15s and record a successful download -> resets stagnation timer.
		time.Sleep(15 * time.Second)
		stats.RecordDownload(200, time.Millisecond, nil)
		if got := hm.CheckOnce(context.Background()); len(got) != 0 {
			t.Fatalf("check after progress should not alert: %v", got)
		}

		// Advance another 15s (30s total, but only 15s since progress) -> still no alert.
		time.Sleep(15 * time.Second)
		if got := hm.CheckOnce(context.Background()); len(got) != 0 {
			t.Fatalf("check within window after progress should not alert: %v", got)
		}

		// Advance 10s more (25s since last progress >= 20s) -> stagnation alert fires!
		time.Sleep(10 * time.Second)
		got := hm.CheckOnce(context.Background())
		if len(got) != 1 || got[0].Kind != anansi.AlertStagnation {
			t.Fatalf("expected AlertStagnation, got %v", got)
		}

		// Drain frontier -> stagnation clears.
		frontier.setStats(anansi.FrontierStats{Ready: 0, InFlight: 0})
		if got := hm.CheckOnce(context.Background()); len(got) != 0 {
			t.Fatalf("expected no alert with empty frontier, got %v", got)
		}
	})
}

func TestWebhookNotifiersFeishuDingTalkWeComGeneric(t *testing.T) {
	t.Parallel()

	fixedTime := time.Unix(1700000000, 0).UTC()
	fixedClock := func() time.Time { return fixedTime }

	alert := anansi.Alert{
		Kind:       anansi.AlertHighFailureRate,
		Severity:   anansi.SeverityWarning,
		Spider:     "shop",
		Title:      "Failure spike",
		Message:    "failure rate 80%",
		Fields:     map[string]string{"rate": "0.80"},
		OccurredAt: fixedTime,
	}

	// 1. Feishu HMAC-SHA256 verification.
	t.Run("Feishu", func(t *testing.T) {
		secret := "feishu-secret-key"
		var gotBody []byte
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotBody, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		n := anansi.FeishuNotifier(srv.URL, secret,
			anansi.WithNotifierHTTPClient(srv.Client()),
			anansi.WithNotifierClock(fixedClock),
		)
		if err := n.Notify(context.Background(), alert); err != nil {
			t.Fatalf("FeishuNotifier failed: %v", err)
		}

		var payload struct {
			Timestamp string `json:"timestamp"`
			Sign      string `json:"sign"`
			MsgType   string `json:"msg_type"`
			Content   struct {
				Text string `json:"text"`
			} `json:"content"`
		}
		if err := json.Unmarshal(gotBody, &payload); err != nil {
			t.Fatalf("unmarshal feishu payload: %v", err)
		}
		wantTS := strconv.FormatInt(fixedTime.Unix(), 10)
		mac := hmac.New(sha256.New, []byte(fmt.Sprintf("%d\n%s", fixedTime.Unix(), secret)))
		wantSign := base64.StdEncoding.EncodeToString(mac.Sum(nil))
		if payload.Timestamp != wantTS || payload.Sign != wantSign {
			t.Fatalf("feishu signature mismatch: got (%q, %q), want (%q, %q)", payload.Timestamp, payload.Sign, wantTS, wantSign)
		}
		if payload.MsgType != "text" || payload.Content.Text == "" {
			t.Fatalf("unexpected feishu payload: %+v", payload)
		}
	})

	// 2. DingTalk HMAC-SHA256 verification.
	t.Run("DingTalk", func(t *testing.T) {
		secret := "SECdingtalk"
		var gotQuery map[string][]string
		var gotBody []byte
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotQuery = r.URL.Query()
			gotBody, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		n := anansi.DingTalkNotifier(srv.URL+"/robot/send?access_token=abc", secret,
			anansi.WithNotifierHTTPClient(srv.Client()),
			anansi.WithNotifierClock(fixedClock),
		)
		if err := n.Notify(context.Background(), alert); err != nil {
			t.Fatalf("DingTalkNotifier failed: %v", err)
		}

		tsMs := fixedTime.UnixMilli()
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write([]byte(fmt.Sprintf("%d\n%s", tsMs, secret)))
		wantSign := base64.StdEncoding.EncodeToString(mac.Sum(nil))
		if gotQuery["access_token"][0] != "abc" || gotQuery["timestamp"][0] != strconv.FormatInt(tsMs, 10) || gotQuery["sign"][0] != wantSign {
			t.Fatalf("dingtalk query mismatch: got %v, want sign=%q", gotQuery, wantSign)
		}
		if len(gotBody) == 0 {
			t.Fatalf("empty dingtalk body")
		}
	})

	// 3. WeCom verification.
	t.Run("WeCom", func(t *testing.T) {
		var gotBody []byte
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotBody, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		n := anansi.WeComNotifier(srv.URL, anansi.WithNotifierHTTPClient(srv.Client()))
		if err := n.Notify(context.Background(), alert); err != nil {
			t.Fatalf("WeComNotifier failed: %v", err)
		}
		var payload struct {
			MsgType string `json:"msgtype"`
			Text    struct {
				Content string `json:"content"`
			} `json:"text"`
		}
		if err := json.Unmarshal(gotBody, &payload); err != nil {
			t.Fatalf("unmarshal wecom payload: %v", err)
		}
		if payload.MsgType != "text" || payload.Text.Content == "" {
			t.Fatalf("unexpected wecom payload: %+v", payload)
		}
	})

	// 4. Generic Webhook + custom headers + non-2xx error.
	t.Run("Webhook", func(t *testing.T) {
		var gotAuth string
		var gotAlert anansi.Alert
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("X-Token")
			body, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(body, &gotAlert)
			w.WriteHeader(http.StatusAccepted)
		}))
		defer srv.Close()

		hdr := make(http.Header)
		hdr.Set("X-Token", "secret-123")
		n := anansi.WebhookNotifier(srv.URL, hdr, anansi.WithNotifierHTTPClient(srv.Client()))
		if err := n.Notify(context.Background(), alert); err != nil {
			t.Fatalf("WebhookNotifier failed: %v", err)
		}
		if gotAuth != "secret-123" || gotAlert.Spider != "shop" || gotAlert.Kind != anansi.AlertHighFailureRate {
			t.Fatalf("unexpected webhook delivery: auth=%q alert=%+v", gotAuth, gotAlert)
		}

		failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "bad gateway", http.StatusBadGateway)
		}))
		defer failSrv.Close()
		failN := anansi.WebhookNotifier(failSrv.URL, nil, anansi.WithNotifierHTTPClient(failSrv.Client()))
		if err := failN.Notify(context.Background(), alert); err == nil {
			t.Fatalf("expected error on HTTP 502")
		}
	})
}

func TestRateLimitedNotifierSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var sent atomic.Int32
		var failNext atomic.Bool
		inner := anansi.NotifierFunc(func(_ context.Context, _ anansi.Alert) error {
			if failNext.Swap(false) {
				return errors.New("transient webhook failure")
			}
			sent.Add(1)
			return nil
		})

		rl := anansi.RateLimitedNotifier(inner, 1*time.Minute)

		a1 := anansi.Alert{Kind: anansi.AlertStagnation, Spider: "s1"}
		a2 := anansi.Alert{Kind: anansi.AlertDeadLetters, Spider: "s1"}
		a3 := anansi.Alert{Kind: anansi.AlertStagnation, Spider: "s2"}

		// First error rolls back dedup reservation so immediate retry succeeds.
		failNext.Store(true)
		if err := rl.Notify(context.Background(), a1); err == nil {
			t.Fatalf("expected error on transient failure")
		}
		if err := rl.Notify(context.Background(), a1); err != nil {
			t.Fatalf("retry after failure should succeed: %v", err)
		}
		// Duplicate within cooldown is suppressed.
		if err := rl.Notify(context.Background(), a1); err != nil {
			t.Fatalf("suppressed notify returned err: %v", err)
		}
		// Distinct (Kind, Spider) passes immediately.
		_ = rl.Notify(context.Background(), a2)
		_ = rl.Notify(context.Background(), a3)

		if got := sent.Load(); got != 3 {
			t.Fatalf("expected 3 deliveries, got %d", got)
		}

		// After cooldown elapses, a1 is delivered again.
		time.Sleep(61 * time.Second)
		synctest.Wait()
		_ = rl.Notify(context.Background(), a1)
		if got := sent.Load(); got != 4 {
			t.Fatalf("expected 4 deliveries after cooldown, got %d", got)
		}
	})
}

func BenchmarkRuntimeStatsRecordDownload(b *testing.B) {
	stats := anansi.NewRuntimeStats()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		stats.RecordDownload(200, 5*time.Millisecond, nil)
	}
}

func BenchmarkRuntimeStatsIncCounter(b *testing.B) {
	stats := anansi.NewRuntimeStats()
	l1 := anansi.MetricLabel{Key: "status", Value: "success"}
	l2 := anansi.MetricLabel{Key: "status_code", Value: "200"}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		stats.IncCounter(anansi.MetricDownloadsTotal, 1, l1, l2)
	}
}
