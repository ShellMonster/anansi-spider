# Modules & SPI Reference

**Modules:** Root `anansi` + 7 `ext/*` submodules · **GoDoc:** [pkg.go.dev/github.com/ShellMonster/anansi-spider](https://pkg.go.dev/github.com/ShellMonster/anansi-spider)

Canonical reference for all 8 Go modules, SPI-to-backend mappings, sentinel error disposition, and workspace verification commands. For runnable end-to-end patterns, see the [Examples & Cookbook](guide/examples.md) and topic guides below.

## All 8 Modules & GoDoc Reference

| Module | Import Path & GoDoc | Core Capabilities |
| :--- | :--- | :--- |
| **Root `anansi`** | [`github.com/ShellMonster/anansi-spider/anansi`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi) | Zero-dep Go 1.27 SPIs, `Engine`, `AirSpider`, `Client`, `SafeDialer`, `HTTPDownloader`, `FallbackDownloader`, `EgressPlanner`, `SessionPool`, `HostBreaker`, `AntiBotClassifierMiddleware`, `DeltaPipeline`, `FSBlobStore`, `CSVPipeline`, `JSONLPipeline`, `NewAdminHandler`, `RobotsGuard`, `ParseCURL`, `ParseSitemap`/`ParseFeed`, `testkit` |
| **`ext/redis`** | [`github.com/ShellMonster/anansi-spider/ext/redis`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/redis) | Sharded Mercator `Frontier`, dual-mode `BloomFilter` (`BloomAuto`/`BloomNative`/`BloomRedisStack`), `ExpireFilter`, GCRA + TTL-slot `RateLimiter`, `ProxyPool`, `AccountPool`, `CooldownStore`, `DistributedLock`, `DeadLetterSink`, `ResponseCache`, `FreshnessStore`, `RobotsStore`, `StreamPipeline`, `RedisPolicyProvider` |
| **`ext/sql`** | [`github.com/ShellMonster/anansi-spider/ext/sql`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/sql) | PostgreSQL (`pgx/v5` `UNNEST` Upsert) & MySQL chunked Upsert `Pipeline`s, relational `PostgresFrontier`/`MySQLFrontier`, `PostgresCooldownStore`/`MySQLCooldownStore`, Control Plane `TaskStore`/`BatchStore`, and session-scoped `MySQLDistributedLock` |
| **`ext/mongo`** | [`github.com/ShellMonster/anansi-spider/ext/mongo`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/mongo) | MongoDB v2 chunked `BulkWrite` columnar `Pipeline` with idempotent Upsert/Ignore default, `WithAutoEnsureUniqueIndex`, and cycle-safe `bson:",inline"` traversal |
| **`ext/tls`** | [`github.com/ShellMonster/anansi-spider/ext/tls`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/tls) | Single-engine `bogdanfinn/tls-client` `Downloader` with Chrome 144–154 / Firefox / Safari profiles, custom JA3 + Akamai HTTP/2 fingerprints, SSOT header ordering, `SafeDialer` parity, and `SessionEvictor` |
| **`ext/rod`** | [`github.com/ShellMonster/anansi-spider/ext/rod`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/rod) | Pooled headless Chromium `RenderDownloader`, per-attempt incognito `BrowserContext`, localhost `SafeDialer` SSRF guard proxy, `RenderSpec`, `StorageState`, isolated-world stealth, and `WithLightweightCDP` |
| **`ext/selector`** | [`github.com/ShellMonster/anansi-spider/ext/selector`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/selector) | Lazy multi-charset HTML decoding (`utf-8`/`gbk`/`gb18030`/`big5`/`shift_jis`), shared DOM CSS/XPath, `gjson`, cached Regex, `JSONLD()`, `MetaMap()`, and bounded GFM `Markdown()` |
| **`ext/js`** | [`github.com/ShellMonster/anansi-spider/ext/js`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/js) | Pure-Go, zero-CGO `grafana/sobek` JS `Sandbox` with fresh VM per call, timeout watchdog, stack/script/output limits, `ExtractGlobal[T]`, `EvalJSON[T]`, and `Call` |

> [!NOTE]
> Root module `github.com/ShellMonster/anansi-spider` enforces **zero external dependencies** (ADR-01). Every `ext/*` submodule is an independent `go.mod` tagged in lockstep (e.g. `v0.1.0` & `ext/<name>/v0.1.0`) and depends unidirectionally on root `anansi`.

## SPI Contracts & Built-In Backends

| SPI Contract | In-Memory / Stdlib (`anansi`) | Distributed / Extension Backends |
| :--- | :--- | :--- |
| **`Frontier`** | `MemoryFrontier` (+ `WithCheckpointDir`) | `ext/redis.Frontier` (sharded Mercator), `ext/sql.PostgresFrontier`, `ext/sql.MySQLFrontier` |
| **`Filter`** | `MemorySetFilter`, `MemoryBloomFilter` | `ext/redis.BloomFilter` (`BloomAuto`/`Native`/`RedisStack`), `ext/redis.ExpireFilter` |
| **`RateLimiter`** | `MemoryRateLimiter` (GCRA + AIMD) | `ext/redis.RateLimiter` (Lua batch GCRA + ZSET TTL slots + AIMD) |
| **`ProxyPool`** | `MemoryProxyPool` | `ext/redis.ProxyPool` (atomic local snapshot cache + optional HTTP refresher) |
| **`AccountPool`** | `MemoryAccountPool` | `ext/redis.AccountPool` (Lua-fenced exclusive leases, daily caps, work hours) |
| **`CooldownStore`** | In-process `HostBreaker` map | `ext/redis.CooldownStore`, `ext/sql.PostgresCooldownStore`, `ext/sql.MySQLCooldownStore` |
| **`DistributedLock`** | Single-process coordinator | `ext/redis.DistributedLock`, `ext/sql.MySQLDistributedLock` |
| **`Downloader`** | `HTTPDownloader`, `FallbackDownloader` | `ext/tls.Downloader`, `ext/rod.RenderDownloader` |
| **`Pipeline`** | `ConsolePipeline`, `CSVPipeline`, `JSONLPipeline`, `DeltaPipeline` | `ext/sql.PostgresPipeline`, `ext/sql.MySQLPipeline`, `ext/mongo.MongoPipeline`, `ext/redis.StreamPipeline` |
| **`BlobStore`** | `FSBlobStore` (O(1)-RAM content-addressed) | Custom object-store implementations of `anansi.BlobStore` |

## Sentinel Errors & Engine Disposition

| Sentinel / Error | Trigger | Engine & Client Behavior |
| :--- | :--- | :--- |
| **`anansi.ErrDrop`** | Handler, `ModifyRequest`, or middleware discards a request | Drop silently; no retry, no DLQ, no egress penalty |
| **`anansi.Fatal(err)`** | Unrecoverable application or validation error | Non-retryable, non-fallback; route straight to `DeadLetterSink` |
| **`anansi.Retry(err, ...)`** | Explicit retry request with optional `WithRetryAfter(d)` | Retry up to budget; obeys `RetryAfter` before exponential backoff |
| **`*anansi.SoftBlockError`** | `AntiBotClassifierMiddleware`, `ResponseClassifierMiddleware`, or `Validator` | Unwraps to `*RetryError`; triggers AIMD backoff, proxy penalty, session retirement, and `NackDefer` when `Defer=true` (Invariant 3) |
| **`anansi.ErrHostCoolingDown`** | Local `BreakerMiddleware` short-circuit (no network I/O) | Non-fallback, fails fast in `Client`; in `Engine`, defers via `NackDefer` + `CooldownBucket` without poisoning egress pools |
| **`anansi.ErrBlockedAddress`** | `SafeDialer` blocks private/loopback/metadata IP or suffix | Policy rejection: non-retryable, non-fallback (`IsTLSHandshakeError` returns `false`), no egress penalty |
| **`anansi.ErrHostNotAllowed`** | `AllowedHostsMiddleware` / `CheckAllowedHost` host mismatch | Policy rejection: non-retryable, non-fallback, no egress penalty |
| **`anansi.ErrDisallowedContentType`** | `CheckResponseContentType` rejects non-allowed MIME type | Policy rejection: non-retryable, non-fallback, no egress penalty |
| **`anansi.ErrRobotsDisallowed`** | Opt-in `RobotsGuard` disallows URL (or fail-closed fetch error) | Policy rejection: non-retryable, non-fallback, no egress penalty |
| **`anansi.ErrLeaseLost`** | Stale `Lease.Token` on `AckBatch`/`NackBatch`/`ExtendBatch` (Invariant 2) | Non-retryable; worker aborts stale settlement cleanly |
| **Closed sentinels** (`Err*Closed`, e.g. `ErrEngineClosed`, `ErrDownloaderClosed`, `ErrClientClosed`, `ErrPipelineClosed`, `ErrDeadLetterSinkClosed`, `ErrFrontierClosed`, `ErrFilterClosed`, `ErrRateLimiterClosed`, `ErrProxyPoolClosed`, `ErrAccountPoolClosed`) | Call attempted after component `Close()` | Non-retryable, non-fallback; fails fast without poisoning pools |

## Workspace, Release & Integration Commands

Run `go vet` and `go test -race` across root and all 7 `ext/*` modules (in both workspace and standalone `GOWORK=off` modes), plus release tag and soak verification:

```bash
# 1. Root module (AST architecture guard, CLI, and core examples)
go vet ./... && go test -race -count=1 ./...
go build ./cmd/anansi ./examples/...

# 2. All 7 ext/* submodules (workspace mode + standalone GOWORK=off)
for mod in ext/redis ext/sql ext/rod ext/tls ext/selector ext/mongo ext/js; do
  (cd "$mod" && go vet ./... && go test -race -count=1 ./...)
  (cd "$mod" && GOWORK=off go vet ./... && GOWORK=off go test -race -count=1 ./...)
done

# 3. Release gate (ADR-01 zero-dep root, synchronized ext/* pins, GOWORK=off)
./scripts/verify_release_tags.sh --check-current

# 4. Chaos soak harness (429/WAF/slow-drip/reset/redirect/gzip + resource bounds)
(cd benchmarks && GOWORK=off go run ./soak -duration 10s -concurrency 8)
```

> [!TIP]
> Always verify `ext/*` changes with `GOWORK=off` in addition to `go.work` so independent module consumers never break on missing `go.mod` pins or accidental cross-module imports.

### Integration Test Suites (`//go:build integration`)

| Module | Prerequisites / Env | Command |
| :--- | :--- | :--- |
| **`ext/redis`** | Local `redis-server` in `PATH` or `ANANSI_TEST_REDIS_ADDR` | `(cd ext/redis && go test -race -tags=integration -count=1 -v ./...)` |
| **`ext/sql`** | `ANANSI_TEST_PG_DSN` and/or `ANANSI_TEST_MYSQL_DSN` | `(cd ext/sql && go test -race -tags=integration -count=1 -v ./...)` |
| **`ext/mongo`** | `ANANSI_TEST_MONGO_URI` | `(cd ext/mongo && go test -race -tags=integration -count=1 -v ./...)` |
| **`ext/rod`** | Locally installed Chrome / Chromium binary | `(cd ext/rod && go test -race -tags=integration -count=1 -v ./...)` |
| **`ext/tls`** | Live outbound TLS network access | `(cd ext/tls && go test -race -tags=integration -count=1 -v ./...)` |

## Guide Index

- **Getting Started**: [Quickstart](guide/quickstart.md) · [Examples & Cookbook](guide/examples.md)
- **Core Crawling**: [AirSpider](guide/air-spider.md) · [Distributed Engine](guide/distributed-spider.md) · [Task Spider](guide/task-spider.md) · [Batch Spider](guide/batch-spider.md) · [Requests & Routing](guide/request-response.md) · [Standalone Client](guide/client.md) · [Dedup & Checkpoints](guide/dedup-checkpoint.md)
- **Egress, Anti-Bot & JS**: [Rate Limits & Egress](guide/rate-limit-egress.md) · [Anti-Bot, Sessions & TLS](guide/anti-bot-sessions.md) · [JS & Headless Browser](guide/browser-rod.md)
- **Parsing & Storage**: [Selectors & Feeds](guide/selector-parsing.md) · [Pipelines, Delta & Blobs](guide/pipelines-storage.md) · [Utilities & Helpers](guide/utilities.md)
- **Ops & Reference**: [Execution Modes & Topology](reference/execution-modes.md) · [Ops, CLI & Testing](reference/ops-testing.md) · [Architecture v5](architecture.md) · [FAQ & Troubleshooting](guide/faq.md)
