# Ops, CLI & Testing

Anansi Spider ships built-in Day-2 runtime controls, lock-free latency observability, a read-only Admin HTTP server, a DLQ/checkpoint/VCR CLI, deterministic conformance/VCR test suites, and a chaos soak harness.

## Pause/Resume, `HealthMonitor` & Read-Only Admin HTTP

- **Live flow control**: `eng.Pause()` suspends `Frontier.PopBatch` while in-flight downloads, parses, item flushes, and acks drain cleanly; `eng.Resume()` wakes workers and resets `HealthMonitor` stagnation tracking; `eng.Paused()` reports state.
- **Lock-free latency histograms**: `eng.Stats()` returns a `StatsSnapshot` containing download/item/DLQ counters plus a zero-allocation 32-bucket logarithmic latency histogram (`DownloadLatencyP50`, `DownloadLatencyP95`, `DownloadLatencyP99`, `LatencyBuckets`).
- **`HealthMonitor` & `Notifier`**: Periodically evaluates failure rate, dead-letter thresholds, and frontier stagnation (suppressing false alerts while paused), sending alerts via `WebhookNotifier`, `FeishuNotifier`, `DingTalkNotifier`, `WeComNotifier`, and `RateLimitedNotifier`.
- **Read-only `NewAdminHandler`**: Zero-dep `GET`/`HEAD`-only `http.Handler` serving `/healthz`, `/stats`, `/batch`, and Prometheus `/metrics` with optional constant-time Bearer token authentication (`WithAdminBearerToken`).

```go
package main

import (
	"net/http"
	"os"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func wireObservability(spider anansi.Spider, pipe anansi.Pipeline) (*anansi.Engine, http.Handler, error) {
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
		return nil, nil, err
	}

	admin := anansi.NewAdminHandler(
		anansi.WithAdminEngine(eng),
		anansi.WithAdminBearerToken(os.Getenv("ANANSI_ADMIN_TOKEN")),
	)
	return eng, admin, nil
}
```

## CLI (`cmd/anansi`)

Inspect dead-letter streams, disk checkpoints, or VCR cassettes (with automatic `RedactURL` scrubbing) and replay validated requests:

```bash
# Print CLI version and Go runtime
go run ./cmd/anansi version

# Validate and deduplicate a JSONL DLQ or request file
go run ./cmd/anansi replay -input deadletters.jsonl -validate-only

# Normalize and deduplicate into a fresh replay file (add -wire for WireEnvelope JSON)
go run ./cmd/anansi replay -input deadletters.jsonl -output replay.jsonl

# Execute validated requests directly through AirSpider into JSONL output
go run ./cmd/anansi replay -input deadletters.jsonl -execute -out-dir ./replay-out -concurrency 4

# Inspect DLQ, checkpoint, or testkit VCR files (redacted summary & samples)
go run ./cmd/anansi inspect -file ./checkpoints/checkpoint.json -kind auto -limit 10
```

## Deterministic Testing, VCR Cassettes & Chaos Soak

- **Conformance suites (`testkit`)**: Validate custom SPI backends against `RunFrontierConformance`, `RunFilterConformance`, `RunRateLimiterConformance`, `RunProxyPoolConformance`, `RunAccountPoolConformance`, `RunDownloaderSecurityConformance`, `RunPipelineConformance`, `RunTaskStoreConformance`, and `RunBatchStoreConformance`.
- **Chaos & fault injection (`testkit`)**: `NewChaosServer(t)`, `FaultyFrontier`, `FaultyDownloader`, `FaultyFilter`, `FaultyPipeline`, and `AssertNoGoroutineLeak`.
- **SSOT-scrubbed VCR cassettes (`testkit.OpenCassette`)**: Record and replay deterministic offline tests keyed by `fp1:` fingerprint (`VCRReplayOnly`, `VCRRecord`, `VCRRecordMissing`), automatically redacting URL credentials and sensitive auth headers:

```go
package main

import (
	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/testkit"
)

func buildVCRDownloader() (anansi.Downloader, func() error, error) {
	cassette, err := testkit.OpenCassette("testdata/catalog.vcr.jsonl", testkit.VCRRecordMissing)
	if err != nil {
		return nil, nil, err
	}
	baseDL := anansi.NewHTTPDownloader()
	dl := cassette.Downloader(baseDL)
	return dl, func() error {
		_ = baseDL.Close()
		return cassette.Close()
	}, nil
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
(cd benchmarks && go run ./soak -duration 10s -concurrency 8)

# Integration suites (//go:build integration)
(cd ext/redis && go test -race -tags=integration -count=1 ./...)
(cd ext/sql   && go test -race -tags=integration -count=1 ./...) # ANANSI_TEST_PG_DSN / ANANSI_TEST_MYSQL_DSN
(cd ext/mongo && go test -race -tags=integration -count=1 ./...) # ANANSI_TEST_MONGO_URI
(cd ext/rod   && go test -race -tags=integration -count=1 ./...) # local Chromium/Chrome
(cd ext/tls   && go test -race -tags=integration -count=1 ./...) # live TLS fingerprint check
```

See [Production Recipes](../recipes.md) for `GOWORK=off` and release tag verification commands.
