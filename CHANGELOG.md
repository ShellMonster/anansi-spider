# Changelog

All notable changes to **Anansi Spider** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [v0.1.0] - 2026-12-25

Initial public release of Anansi Spider.

### Requirements

- **Go 1.27+** required across the workspace.
- Zero external dependencies in the root module `github.com/ShellMonster/anansi-spider` (`package anansi`), built purely on the Go 1.27 standard library (`encoding/json/v2`, `uuid.NewV7()`, `iter.Seq2`, generic methods).

### Added

#### Core Runtime (`anansi`)

- **Engine, `AirSpider` & `Client`**: Full crawl `Engine` with two-phase graceful shutdown, single-node `AirSpider`, standalone `Client` (`HTTPClient()` / `RoundTripper()` adapters), `SafeDialer` SSRF protection, `HTTPDownloader`, composable `FallbackDownloader`, and `SessionPool`.
- **Scheduling, Rate Limiting & Egress**: Mercator two-level bucketed `Frontier`, two-phase GCRA (`ReservePacing`) + TTL-leased concurrency slot (`AcquireSlot`) `RateLimiter`, decoupled Power-of-K-Choices `EgressPlanner`, and ref-counted `CommitBarrier` with strict post-Ack deduplication.
- **Columnar Pipelines & Operations**: Schema-compiled columnar `ItemBatch` pipelines (`CSVPipeline`, `JSONLPipeline`, `DeltaPipeline`), O(1)-RAM streaming `FSBlobStore`, atomic `WireEnvelope` disk checkpoints with persisted bucket cooldowns, `CrawlBudget`, opt-in `RobotsGuard` (strictly OFF by default), read-only `AdminHandler`, and Control Plane (`TaskCoordinator` / `BatchCoordinator`).
- **Anti-Bot & Soft-Block Handling**: `HostBreaker` + `BreakerMiddleware`, `AntiBotClassifierMiddleware`, `ResponseClassifierMiddleware`, and `WithSoftBlockDefer` preserving failure budgets on deferral.
- **Browser Identity & HTTP Protocol Fidelity**: Chrome 144/146/150 desktop identity profiles, SSOT browser header ordering, RFC 9218 `Priority`, `ModeFetch`, and `ParseAcceptLanguageTags`.
- **Crawler Utility Helpers**: `ParseCURL`, `ParseCookieHeader`, `StripTrackingParams`, `CleanText`, `ParseWebTime`, and `RetryDo`.

#### CLI (`cmd/anansi`)

- Standalone CLI with `inspect` (DLQ, checkpoint, and VCR inspection with URL redaction), `replay` (validation, deduplication, and `AirSpider` execution), and `version` subcommands.

#### Extension Submodules (`ext/*`)

- **`ext/redis`**: Cluster-sharded Mercator `Frontier`, dual `BloomFilter` (`BloomAuto` / `BloomNative` / `BloomRedisStack`), GCRA/Slot `RateLimiter`, `ProxyPool`, `AccountPool`, monotonic `CooldownStore`, distributed `Lock`, `Cache`, `FreshnessStore`, and `StreamPipeline`.
- **`ext/sql`**: PostgreSQL (`pgx/v5` `UNNEST`) and MySQL chunked Upsert pipelines, relational `PostgresFrontier` / `MySQLFrontier`, `CooldownStore`, Control Plane stores (`TaskStore` / `BatchStore`), and `MySQLDistributedLock`.
- **`ext/mongo`**: Chunked MongoDB v2 `BulkWrite` columnar Upsert/Ignore pipeline.
- **`ext/tls`**: Single-engine `bogdanfinn/tls-client` browser TLS/HTTP2/HTTP3 impersonation (Chrome 144–150 profiles, custom JA3 & Akamai H2 fingerprints), `SafeDialer` parity, and `EvictSession`.
- **`ext/rod`**: Pooled headless Chromium `RenderDownloader` with stealth hardening, isolated-world DOM queries, Worker target stealth, `WithLightweightCDP`, per-attempt incognito `BrowserContext`, `RenderSpec` actions & XHR capture, and localhost SSRF guard proxy.
- **`ext/selector`**: Multi-charset lazy decoding (`gbk`/`gb18030`/`big5`/`shift_jis`/`utf-8`) with CSS, XPath, JSON (`gjson`), Regex, `JSONLD()`, `MetaMap()`, and bounded GFM `Markdown()` extraction.
- **`ext/js`**: Pure-Go, zero-CGO sandboxed ECMAScript evaluator powered by `grafana/sobek` for SSR state extraction and pure-JS token signers.

#### Documentation, Examples & Verification

- Bilingual English and Simplified Chinese Docsify documentation (`docs/` and `docs/zh-cn/`).
- 12 runnable examples across core `examples/` and `examples/ext/`.
- `testkit` SPI conformance, chaos server, and SSOT-scrubbed VCR cassettes, plus standalone `e2e/` and `benchmarks/` suites.
