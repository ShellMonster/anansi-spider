package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	cfg := DefaultConfig()
	flag.DurationVar(&cfg.Duration, "duration", cfg.Duration, "total soak duration (e.g. 2s, 10m, 1h)")
	flag.IntVar(&cfg.Concurrency, "concurrency", cfg.Concurrency, "number of engine worker goroutines")
	flag.DurationVar(&cfg.RequestTimeout, "request-timeout", cfg.RequestTimeout, "per-attempt HTTP timeout")
	flag.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", cfg.ShutdownTimeout, "Phase 2 graceful shutdown timeout")
	flag.DurationVar(&cfg.SampleInterval, "sample-interval", cfg.SampleInterval, "resource sampling interval")
	flag.IntVar(&cfg.MaxGoroutineDelta, "max-goroutine-delta", cfg.MaxGoroutineDelta, "max allowed goroutine delta after shutdown")
	flag.Float64Var(&cfg.MaxHeapDeltaMiB, "max-heap-mb", cfg.MaxHeapDeltaMiB, "max allowed HeapInuse growth in MiB")
	flag.IntVar(&cfg.MaxFDDelta, "max-fd-delta", cfg.MaxFDDelta, "max allowed open FD delta after shutdown")
	flag.BoolVar(&cfg.Verbose, "verbose", false, "enable engine info logs")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	report, err := Run(ctx, cfg)
	fmt.Printf(
		"soak finished: elapsed=%s shutdown=%s items=%d reqs=%d (429=%d waf=%d slow=%d reset=%d redir=%d gzip=%d plain=%d)\n",
		report.Elapsed.Round(1e6),
		report.ShutdownDuration.Round(1e6),
		report.ItemsEmitted,
		report.Chaos.TotalRequests,
		report.Chaos.RateLimited429,
		report.Chaos.WAFSoftBlocks,
		report.Chaos.SlowDrips,
		report.Chaos.ConnResets,
		report.Chaos.Redirects,
		report.Chaos.GzipResponses,
		report.Chaos.PlainResponses,
	)
	fmt.Printf(
		"resources: goroutines baseline=%d peak=%d final=%d | heap_inuse baseline=%.2fMiB peak=%.2fMiB final=%.2fMiB | fds baseline=%d peak=%d final=%d (supported=%v)\n",
		report.Baseline.Goroutines, report.Peak.Goroutines, report.Final.Goroutines,
		bytesToMiB(report.Baseline.HeapInuse), bytesToMiB(report.Peak.HeapInuse), bytesToMiB(report.Final.HeapInuse),
		report.Baseline.OpenFDs, report.Peak.OpenFDs, report.Final.OpenFDs, report.Final.FDSupported,
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "ERROR: %v\n", err)
		os.Exit(1)
	}
}
