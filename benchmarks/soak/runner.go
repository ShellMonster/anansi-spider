package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// Config controls a chaos soak run.
type Config struct {
	Duration          time.Duration
	Concurrency       int
	RequestTimeout    time.Duration
	ShutdownTimeout   time.Duration
	SampleInterval    time.Duration
	MaxGoroutineDelta int
	MaxHeapDeltaMiB   float64
	MaxFDDelta        int
	Verbose           bool
}

// DefaultConfig returns bounded defaults suitable for quick smoke soak runs.
func DefaultConfig() Config {
	return Config{
		Duration:          2 * time.Second,
		Concurrency:       8,
		RequestTimeout:    120 * time.Millisecond,
		ShutdownTimeout:   5 * time.Second,
		SampleInterval:    200 * time.Millisecond,
		MaxGoroutineDelta: 20,
		MaxHeapDeltaMiB:   64,
		MaxFDDelta:        32,
	}
}

func (c *Config) normalize() {
	def := DefaultConfig()
	if c.Duration <= 0 {
		c.Duration = def.Duration
	}
	if c.Concurrency <= 0 {
		c.Concurrency = def.Concurrency
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = def.RequestTimeout
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = def.ShutdownTimeout
	}
	if c.SampleInterval <= 0 {
		c.SampleInterval = def.SampleInterval
	}
	if c.MaxGoroutineDelta <= 0 {
		c.MaxGoroutineDelta = def.MaxGoroutineDelta
	}
	if c.MaxHeapDeltaMiB <= 0 {
		c.MaxHeapDeltaMiB = def.MaxHeapDeltaMiB
	}
	if c.MaxFDDelta <= 0 {
		c.MaxFDDelta = def.MaxFDDelta
	}
}

// ResourceSnapshot captures process runtime resource usage at a point in time.
type ResourceSnapshot struct {
	Goroutines int
	HeapInuse  uint64
	OpenFDs    int
	FDSupported bool
}

// Report summarizes a completed chaos soak run.
type Report struct {
	Elapsed          time.Duration
	ShutdownDuration time.Duration
	ItemsEmitted     int64
	Chaos            ChaosStats
	Baseline         ResourceSnapshot
	Peak             ResourceSnapshot
	Final            ResourceSnapshot
}

// Validate checks that resource curves stayed within configured bounds.
func (r Report) Validate(cfg Config) error {
	cfg.normalize()
	var errs []string

	goroutineDelta := r.Final.Goroutines - r.Baseline.Goroutines
	if goroutineDelta > cfg.MaxGoroutineDelta {
		errs = append(errs, fmt.Sprintf("goroutine leak: baseline=%d final=%d delta=%d > max=%d",
			r.Baseline.Goroutines, r.Final.Goroutines, goroutineDelta, cfg.MaxGoroutineDelta))
	}

	var peakHeapDeltaBytes uint64
	if r.Peak.HeapInuse > r.Baseline.HeapInuse {
		peakHeapDeltaBytes = r.Peak.HeapInuse - r.Baseline.HeapInuse
	}
	peakHeapDeltaMiB := float64(peakHeapDeltaBytes) / (1024 * 1024)
	if peakHeapDeltaMiB > cfg.MaxHeapDeltaMiB {
		errs = append(errs, fmt.Sprintf("heap growth exceeded bound: baseline=%.2fMiB peak=%.2fMiB delta=%.2fMiB > max=%.2fMiB",
			bytesToMiB(r.Baseline.HeapInuse), bytesToMiB(r.Peak.HeapInuse), peakHeapDeltaMiB, cfg.MaxHeapDeltaMiB))
	}

	if r.Baseline.FDSupported && r.Final.FDSupported {
		fdDelta := r.Final.OpenFDs - r.Baseline.OpenFDs
		if fdDelta > cfg.MaxFDDelta {
			errs = append(errs, fmt.Sprintf("open FD leak: baseline=%d final=%d delta=%d > max=%d",
				r.Baseline.OpenFDs, r.Final.OpenFDs, fdDelta, cfg.MaxFDDelta))
		}
	}

	if r.ShutdownDuration >= cfg.ShutdownTimeout {
		errs = append(errs, fmt.Sprintf("graceful shutdown hit timeout: %s >= %s", r.ShutdownDuration, cfg.ShutdownTimeout))
	}

	if len(errs) > 0 {
		return errors.New("soak validation failed: " + strings.Join(errs, "; "))
	}
	return nil
}

type soakItem struct {
	ID    string `anansi:"id,unique" json:"id"`
	Seq   int64  `anansi:"seq" json:"seq"`
	Title string `anansi:"title" json:"title"`
}

func (soakItem) TableName() string { return "soak_items" }

type countingPipeline struct {
	count atomic.Int64
}

func (p *countingPipeline) WriteBatch(_ context.Context, batch *anansi.ItemBatch) error {
	if batch != nil {
		p.count.Add(int64(batch.RowCount))
	}
	return nil
}

func (p *countingPipeline) Close() error { return nil }

type soakSpider struct {
	baseURL  string
	nextPage atomic.Int64
	stopping atomic.Bool
}

func (s *soakSpider) Name() string { return "chaos-soak" }

func (s *soakSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	reqs := make([]*anansi.Request, 0, 32)
	for range 32 {
		reqs = append(reqs, s.makeNextRequest())
	}
	return anansi.SeedRequests(reqs...)
}

func (s *soakSpider) makeNextRequest() *anansi.Request {
	id := s.nextPage.Add(1)
	switch {
	case id%5 == 0:
		return anansi.NewRequest(fmt.Sprintf("%s/redirect/0?id=%d", s.baseURL, id), anansi.WithHandler("page"))
	case id%11 == 0 && id > 11:
		// Occasional repeat URL to exercise MemoryBloomFilter dedup.
		return anansi.NewRequest(fmt.Sprintf("%s/page/%d", s.baseURL, id-11), anansi.WithHandler("page"))
	default:
		return anansi.NewRequest(fmt.Sprintf("%s/page/%d", s.baseURL, id), anansi.WithHandler("page"))
	}
}

func (s *soakSpider) Register(r *anansi.Router) {
	r.Handle("page", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		item, err := resp.JSON[soakItem]()
		if err != nil {
			return err
		}
		if err := scope.EmitItem[soakItem](item); err != nil {
			return err
		}
		if !s.stopping.Load() {
			// Keep the frontier fed continuously until Phase 1 stops.
			for range 2 {
				if err := scope.EmitRequest(s.makeNextRequest()); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// Run executes the chaos soak harness and returns a bounded resource report.
func Run(ctx context.Context, cfg Config) (Report, error) {
	cfg.normalize()
	if ctx == nil {
		ctx = context.Background()
	}

	baseline := settleAndSample(150 * time.Millisecond)

	chaos := newChaosServer(cfg.RequestTimeout * 3)
	proxy1 := newLocalForwardProxy()
	proxy2 := newLocalForwardProxy()

	dl := anansi.NewHTTPDownloader(
		anansi.WithCookies(true),
		anansi.WithRequestTimeout(cfg.RequestTimeout),
		anansi.WithHTTPMaxConnsPerHost(cfg.Concurrency*2),
	)
	sessionPool := anansi.NewSessionPool(
		anansi.WithSessionMaxActive(64),
		anansi.WithSessionMaxUses(20),
		anansi.WithSessionMaxErrors(2),
		anansi.WithSessionEvictors(dl),
	)
	breaker := anansi.NewHostBreaker(
		anansi.WithBreakerBase(25*time.Millisecond),
		anansi.WithBreakerMax(100*time.Millisecond),
		anansi.WithBreakerMaxHosts(64),
	)
	bloom, err := anansi.NewMemoryBloomFilter(100_000, 0.01)
	if err != nil {
		chaos.Close()
		proxy1.Close()
		proxy2.Close()
		return Report{}, fmt.Errorf("create memory bloom filter: %w", err)
	}
	proxyPool := anansi.NewMemoryProxyPool(
		[]anansi.ProxyEndpoint{
			{ID: "proxy-1", URL: proxy1.URL()},
			{ID: "proxy-2", URL: proxy2.URL()},
		},
		anansi.WithProxyDefaultCooldown(120*time.Millisecond),
	)
	rateLimiter := anansi.NewMemoryRateLimiter(
		anansi.WithLimiterMaxInlineWait(80 * time.Millisecond),
	)
	policy := anansi.NewPolicyRegistry().DefaultRule(anansi.RateRule{
		Rate:           250,
		Burst:          50,
		MaxConcurrency: cfg.Concurrency,
		Adaptive: anansi.AdaptiveConfig{
			Enabled:      true,
			MinRate:      25,
			MaxRate:      500,
			Beta:         0.7,
			AdditiveStep: 10,
		},
	})
	frontier := anansi.NewMemoryFrontier()
	pipe := &countingPipeline{}

	classify := anansi.ResponseClassifierMiddleware(func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
		if strings.Contains(string(resp.Body), "WAF CHALLENGE") {
			return anansi.SoftBlock(
				"waf interstitial",
				anansi.WithSoftBlockStatus(resp.StatusCode),
				anansi.WithSoftBlockCooldown(20*time.Millisecond),
			)
		}
		return nil
	})

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if cfg.Verbose {
		logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	}

	eng := anansi.NewEngine(
		anansi.WithFrontier(frontier),
		anansi.WithDownloader(dl),
		anansi.WithSessionPool(sessionPool),
		anansi.WithProxyPool(proxyPool),
		anansi.WithRateLimiter(rateLimiter),
		anansi.WithPolicyProvider(policy),
		anansi.WithFilter(bloom),
		anansi.WithMiddleware(
			anansi.BreakerMiddleware(breaker),
			classify,
		),
		anansi.WithPipeline(pipe),
		anansi.WithConcurrency(cfg.Concurrency),
		anansi.WithDefaultMaxRetries(2),
		anansi.WithRetryBackoff(10*time.Millisecond),
		anansi.WithItemBatchSize(16),
		anansi.WithItemFlushInterval(25*time.Millisecond),
		anansi.WithPollInterval(10*time.Millisecond),
		anansi.WithShutdownTimeout(cfg.ShutdownTimeout),
		anansi.WithLogger(logger),
	)

	spider := &soakSpider{baseURL: chaos.URL()}

	var peakMu sync.Mutex
	peak := baseline
	stopSampler := make(chan struct{})
	var samplerWg sync.WaitGroup
	samplerWg.Go(func() {
		ticker := time.NewTicker(cfg.SampleInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stopSampler:
				return
			case <-ticker.C:
				snap := sampleResources()
				peakMu.Lock()
				if snap.Goroutines > peak.Goroutines {
					peak.Goroutines = snap.Goroutines
				}
				if snap.HeapInuse > peak.HeapInuse {
					peak.HeapInuse = snap.HeapInuse
				}
				if snap.FDSupported && snap.OpenFDs > peak.OpenFDs {
					peak.OpenFDs = snap.OpenFDs
					peak.FDSupported = true
				}
				peakMu.Unlock()
			}
		}
	})

	start := time.Now()
	var shutdownStart atomic.Int64
	stopTimer := time.AfterFunc(cfg.Duration, func() {
		spider.stopping.Store(true)
		shutdownStart.Store(time.Now().UnixNano())
		eng.Stop()
	})
	defer stopTimer.Stop()

	runErr := eng.Run(ctx, spider)
	elapsed := time.Since(start)
	var shutdownDur time.Duration
	if s := shutdownStart.Load(); s > 0 {
		shutdownDur = time.Since(time.Unix(0, s))
	}

	close(stopSampler)
	samplerWg.Wait()

	// Tear down all components and local chaos infrastructure before final sampling.
	_ = eng.Close()
	_ = dl.Close()
	_ = sessionPool.Close()
	_ = proxyPool.Close()
	_ = rateLimiter.Close()
	_ = bloom.Close()
	_ = frontier.Close()
	_ = pipe.Close()
	proxy1.Close()
	proxy2.Close()
	chaos.Close()

	finalSnap := settleAndSample(250 * time.Millisecond)

	peakMu.Lock()
	peakSnap := peak
	peakMu.Unlock()

	report := Report{
		Elapsed:          elapsed,
		ShutdownDuration: shutdownDur,
		ItemsEmitted:     pipe.count.Load(),
		Chaos:            chaos.Stats(),
		Baseline:         baseline,
		Peak:             peakSnap,
		Final:            finalSnap,
	}

	if runErr != nil {
		return report, fmt.Errorf("engine run failed: %w", runErr)
	}
	if err := report.Validate(cfg); err != nil {
		return report, err
	}
	return report, nil
}

func sampleResources() ResourceSnapshot {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	fds, ok := countOpenFDs()
	return ResourceSnapshot{
		Goroutines:  runtime.NumGoroutine(),
		HeapInuse:   ms.HeapInuse,
		OpenFDs:     fds,
		FDSupported: ok,
	}
}

func settleAndSample(maxWait time.Duration) ResourceSnapshot {
	deadline := time.Now().Add(maxWait)
	var best ResourceSnapshot
	for i := range 6 {
		runtime.GC()
		debug.FreeOSMemory()
		snap := sampleResources()
		if i == 0 || snap.Goroutines < best.Goroutines {
			best = snap
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(35 * time.Millisecond)
	}
	return best
}

func countOpenFDs() (int, bool) {
	for _, dir := range []string{"/dev/fd", "/proc/self/fd"} {
		entries, err := os.ReadDir(dir)
		if err == nil {
			return len(entries), true
		}
	}
	return -1, false
}

func bytesToMiB(b uint64) float64 {
	return float64(b) / (1024 * 1024)
}
