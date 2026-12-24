package main

import (
	"context"
	"testing"
	"time"
)

func TestChaosSoakSmoke(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Duration = 2 * time.Second
	cfg.Concurrency = 8
	cfg.RequestTimeout = 100 * time.Millisecond
	cfg.ShutdownTimeout = 5 * time.Second
	cfg.SampleInterval = 150 * time.Millisecond

	report, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("chaos soak failed: %v\nreport=%+v", err, report)
	}

	t.Logf(
		"soak ok: elapsed=%s shutdown=%s items=%d reqs=%d (429=%d waf=%d slow=%d reset=%d redir=%d gzip=%d plain=%d) goroutines=%d->%d(peak %d) heap=%.2fMiB->%.2fMiB(peak %.2fMiB) fds=%d->%d(peak %d)",
		report.Elapsed.Round(time.Millisecond),
		report.ShutdownDuration.Round(time.Millisecond),
		report.ItemsEmitted,
		report.Chaos.TotalRequests,
		report.Chaos.RateLimited429,
		report.Chaos.WAFSoftBlocks,
		report.Chaos.SlowDrips,
		report.Chaos.ConnResets,
		report.Chaos.Redirects,
		report.Chaos.GzipResponses,
		report.Chaos.PlainResponses,
		report.Baseline.Goroutines, report.Final.Goroutines, report.Peak.Goroutines,
		bytesToMiB(report.Baseline.HeapInuse), bytesToMiB(report.Final.HeapInuse), bytesToMiB(report.Peak.HeapInuse),
		report.Baseline.OpenFDs, report.Final.OpenFDs, report.Peak.OpenFDs,
	)

	if report.ItemsEmitted == 0 {
		t.Fatal("expected ItemsEmitted > 0")
	}
	if report.Chaos.RateLimited429 == 0 {
		t.Fatal("expected 429 storm faults to fire")
	}
	if report.Chaos.WAFSoftBlocks == 0 {
		t.Fatal("expected HTTP 200 WAF soft-block faults to fire")
	}
	if report.Chaos.SlowDrips == 0 {
		t.Fatal("expected slow-drip tarpit faults to fire")
	}
	if report.Chaos.ConnResets == 0 {
		t.Fatal("expected abrupt connection reset faults to fire")
	}
	if report.Chaos.Redirects == 0 {
		t.Fatal("expected 3xx redirect chains to fire")
	}
	if report.Chaos.GzipResponses == 0 || report.Chaos.PlainResponses == 0 {
		t.Fatalf("expected mixed gzip and plain responses, got gzip=%d plain=%d",
			report.Chaos.GzipResponses, report.Chaos.PlainResponses)
	}
}
