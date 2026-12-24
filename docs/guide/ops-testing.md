# Ops, CLI & Testing

Anansi Spider ships built-in Day-2 runtime controls, lock-free latency observability, a read-only Admin HTTP server, a DLQ/checkpoint/VCR CLI, deterministic conformance/VCR test suites, and a chaos soak harness.

## Pause/Resume, `HealthMonitor` & Read-Only Admin HTTP (`/metrics`)

- **Live flow control**: `eng.Pause()` suspends `Frontier.PopBatch` while in-flight downloads, parses, item flushes, and acks drain cleanly; `eng.Resume()` wakes workers and resets `HealthMonitor` stagnation tracking; `eng.Paused()` reports state.
- **Lock-free latency histograms**: `eng.Stats()` returns a `StatsSnapshot` containing download/item/DLQ counters plus a zero-allocation 32-bucket logarithmic latency histogram (`DownloadLatencyP50`, `DownloadLatencyP95`, `DownloadLatencyP99`, `LatencyBuckets`).
- **`HealthMonitor` & `Notifier`**: Periodically evaluates failure rate, dead-letter thresholds, and frontier stagnation (suppressing false alerts while paused), sending alerts via `WebhookNotifier`, `FeishuNotifier`, `DingTalkNotifier`, `WeComNotifier`, and `RateLimitedNotifier`.
- **Read-only `NewAdminHandler`**: Zero-dep `GET`/`HEAD`-only `http.Handler` serving `/healthz`, `/stats`, `/batch`, and Prometheus `/metrics` with optional constant-time Bearer token authentication (`WithAdminBearerToken`).

```go
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func runWithOpsControls(ctx context.Context, spider anansi.Spider, pipe anansi.Pipeline) error {
	notifier := anansi.RateLimitedNotifier(
		anansi.WebhookNotifier("https://hooks.example.com/alerts", nil),
		5*time.Minute,
	)

	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithPipeline(pipe),
		anansi.WithNotifier(notifier),
		anansi.WithHealthMonitor(anansi.HealthMonitorConfig{
			Spider:           spider.Name(),
			CheckInterval:    30 * time.Second,
			MinSamples:       50,
			MaxFailureRate:   0.25,
			MaxDeadLetters:   100,
			StagnationWindow: 5 * time.Minute,
		}),
	)
	if err != nil {
		return err
	}
	defer eng.Close()

	// Expose read-only /healthz, /stats, /batch, and Prometheus /metrics
	admin := anansi.NewAdminHandler(
		anansi.WithAdminEngine(eng),
		anansi.WithAdminBearerToken(os.Getenv("ANANSI_ADMIN_TOKEN")),
	)
	adminSrv := &http.Server{
		Addr:              "127.0.0.1:9090",
		Handler:           admin,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		_ = adminSrv.ListenAndServe()
	}()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = adminSrv.Shutdown(shutCtx)
	}()

	// Example live maintenance pause/resume window while Engine runs
	go func() {
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			eng.Pause()
			snap := eng.Stats()
			fmt.Printf("paused=%v items=%d dlq=%d p95=%s\n",
				eng.Paused(), snap.ItemsSaved, snap.DeadLetters, snap.DownloadLatencyP95)
			eng.Resume()
		}
	}()

	return eng.Start(ctx)
}
```

Scrape Prometheus metrics or inspect JSON runtime stats with `curl`:

```bash
curl -H "Authorization: Bearer $ANANSI_ADMIN_TOKEN" http://127.0.0.1:9090/metrics
curl -H "Authorization: Bearer $ANANSI_ADMIN_TOKEN" http://127.0.0.1:9090/stats
```

## CLI (`cmd/anansi`) Operational Workflow

Use `cmd/anansi` to inspect dead-letter streams, disk checkpoints, or VCR cassettes (with automatic `RedactURL` scrubbing) and safely replay failed requests during incident recovery:

```bash
# 0. Verify CLI version and Go runtime
go run ./cmd/anansi version

# 1. Inspect a DLQ file, disk checkpoint, or testkit VCR cassette (URL-redacted summary & samples)
go run ./cmd/anansi inspect -file ./deadletters.jsonl -kind dlq -limit 10
go run ./cmd/anansi inspect -file ./checkpoints/checkpoint.json -kind checkpoint -limit 10

# 2. Dry-run validate & deduplicate by canonical fp1: fingerprint before executing anything
go run ./cmd/anansi replay -input ./deadletters.jsonl -validate-only

# 3. Filter to one spider, assign fresh UUIDv7 IDs, and export a normalized WireEnvelope replay batch
go run ./cmd/anansi replay \
  -input ./deadletters.jsonl \
  -spider catalog \
  -dedup \
  -reset-id \
  -wire \
  -output ./replay.wire.jsonl

# 4. Execute validated replay requests through AirSpider with bounded concurrency and timeout
go run ./cmd/anansi replay \
  -input ./replay.wire.jsonl \
  -execute \
  -out-dir ./replay-out \
  -concurrency 4 \
  -timeout 2m \
  -log-level info
```

## Deterministic Testing, VCR Cassettes & Chaos Soak

- **Conformance suites (`testkit`)**: Validate custom SPI backends against `RunFrontierConformance`, `RunFilterConformance`, `RunRateLimiterConformance`, `RunProxyPoolConformance`, `RunAccountPoolConformance`, `RunDownloaderSecurityConformance`, `RunPipelineConformance`, `RunTaskStoreConformance`, and `RunBatchStoreConformance`.
- **Chaos & fault injection (`testkit`)**: `NewChaosServer(t)`, `FaultyFrontier`, `FaultyDownloader`, `FaultyFilter`, `FaultyPipeline`, and `AssertNoGoroutineLeak`.
- **SSOT-scrubbed VCR cassettes (`testkit.OpenCassette`)**: Record and replay deterministic offline tests keyed by `fp1:` fingerprint (`VCRReplayOnly`, `VCRRecord`, `VCRRecordMissing`), automatically redacting URL credentials and sensitive auth headers.

### Complete `testkit` VCR Record/Replay Unit Test (`OpenCassette` + `VCRReplayOnly`)

Record fixtures once (via `VCRRecord` / `VCRRecordMissing`), then run CI strictly offline with `testkit.VCRReplayOnly` so any unexpected URL fails closed with `testkit.ErrVCRMiss`, while `testkit.AssertNoGoroutineLeak` verifies zero leaked workers:

```go
package main

import (
	"context"
	"fmt"
	"iter"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/testkit"
)

type CatalogEntry struct {
	SKU   string `anansi:"sku,unique"`
	Title string `anansi:"title,update"`
}

func (CatalogEntry) TableName() string { return "catalog_entries" }

type vcrCatalogSpider struct {
	targetURL string
}

func (vcrCatalogSpider) Name() string { return "vcr-catalog" }

func (s vcrCatalogSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs([]string{s.targetURL}, anansi.WithHandler("item"))
}

func (vcrCatalogSpider) Register(r *anansi.Router) {
	r.Handle("item", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		var body struct {
			SKU   string `json:"sku"`
			Title string `json:"title"`
		}
		var err error
		body, err = resp.JSON[struct {
			SKU   string `json:"sku"`
			Title string `json:"title"`
		}]()
		if err != nil {
			return err
		}
		return scope.EmitItem[CatalogEntry](CatalogEntry{
			SKU:   body.SKU,
			Title: body.Title,
		})
	})
}

func TestCatalogSpiderVCRRecordAndReplay(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()
	cassettePath := filepath.Join(t.TempDir(), "catalog.vcr.jsonl")

	// Phase 1: Record once against a local upstream test server
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"sku":"SKU-42","title":"Deterministic VCR Widget"}`)
	}))
	targetURL := srv.URL + "/items/SKU-42"

	recCassette, err := testkit.OpenCassette(cassettePath, testkit.VCRRecord)
	if err != nil {
		t.Fatalf("open record cassette: %v", err)
	}
	baseDL := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
	recDL := recCassette.Downloader(baseDL)

	recResp, err := recDL.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(targetURL),
	})
	if err != nil {
		t.Fatalf("record download: %v", err)
	}
	_ = recResp.Close()
	_ = baseDL.Close()
	if err := recCassette.Close(); err != nil {
		t.Fatalf("close record cassette: %v", err)
	}
	srv.Close() // Upstream is now completely offline

	// Phase 2: Replay strictly offline with VCRReplayOnly inside an AirSpider Engine
	replayCassette, err := testkit.OpenCassette(cassettePath, testkit.VCRReplayOnly)
	if err != nil {
		t.Fatalf("open replay cassette: %v", err)
	}
	defer replayCassette.Close()

	outDir := t.TempDir()
	pipe := anansi.NewJSONLPipeline(outDir)
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		vcrCatalogSpider{targetURL: targetURL},
		anansi.WithDownloader(replayCassette.Downloader(nil)),
		anansi.WithConcurrency(2),
		anansi.WithPollInterval(10*time.Millisecond),
		anansi.WithPipeline(pipe),
	)
	if err != nil {
		t.Fatalf("new air spider: %v", err)
	}
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("replay crawl failed: %v", err)
	}
	if err := pipe.Close(); err != nil {
		t.Fatalf("close pipeline: %v", err)
	}

	raw, err := os.ReadFile(filepath.Join(outDir, "catalog_entries.jsonl"))
	if err != nil {
		t.Fatalf("read output: %v", err)
	}
	if !strings.Contains(string(raw), "SKU-42") {
		t.Fatalf("expected SKU-42 in output, got: %s", string(raw))
	}

	testkit.AssertNoGoroutineLeak(t, baseGoroutines, 2, 3*time.Second)
}
```

### Running Unit, Soak & Integration Suites

```bash
# Root + all 6 ext/* modules (includes AST arch_guard_test.go)
go vet ./... && go test -race -count=1 ./...
for mod in ext/redis ext/sql ext/rod ext/tls ext/selector ext/mongo; do
  (cd "$mod" && go vet ./... && go test -race -count=1 ./...)
done

# Chaos soak harness (429/WAF/slow-drip/reset/redirect/gzip + goroutine/heap/FD bounds)
(cd benchmarks && GOWORK=off go run ./soak -duration 10s -concurrency 8)

# Integration suites (//go:build integration)
(cd ext/redis && go test -race -tags=integration -count=1 ./...)
(cd ext/sql   && go test -race -tags=integration -count=1 ./...) # ANANSI_TEST_PG_DSN / ANANSI_TEST_MYSQL_DSN
(cd ext/mongo && go test -race -tags=integration -count=1 ./...) # ANANSI_TEST_MONGO_URI
(cd ext/rod   && go test -race -tags=integration -count=1 ./...) # local Chromium/Chrome
(cd ext/tls   && go test -race -tags=integration -count=1 ./...) # live TLS fingerprint check
```

See [Production Recipes](../recipes.md) for `GOWORK=off` and release tag verification commands.
