# AGENTS.md — Anansi Spider Engineering Rulebook

This document is the authoritative engineering contract for all contributors and AI agents working on `anansi-spider`. Follow every rule strictly.

## 1. Repository & Multi-Module Layout (`go.work`)

```text
.
├── go.work                  # Go 1.27 workspace uniting root + all 7 ext/* modules
├── go.mod                   # Root module: github.com/ShellMonster/anansi-spider (ZERO external deps)
├── anansi/                  # package anansi (import github.com/ShellMonster/anansi-spider/anansi): SPI contracts, Engine, Client, SafeDialer, Security/SSOT primitives, HTTP downloader, arch_guard_test.go
├── internal/                # Zero-dep internal helpers (barrier, buffer, deltahash, dns, histogram, pool, ringcache, robots, schema, strutil)
├── cmd/anansi/              # CLI utility (including DLQ inspection & replay)
├── testkit/                 # Shared conformance, chaos-server, fault-injection & leak test suite
├── docs/architecture.md     # Final v5 architecture reference
├── e2e/                     # Standalone out-of-go.work cross-module E2E & adversarial test suite
├── benchmarks/              # Standalone out-of-go.work multi-scale crawl & micro-benchmark harness
├── .githooks/pre-push       # Blocks direct pushes to main
├── .github/workflows/ci.yml # Go 1.27 vet + test -race (workspace & GOWORK=off) across all 8 modules
├── ext/redis/               # Independent go.mod -> Redis Frontier, Dual Bloom/ExpireFilter, GCRA/Slot, ProxyPool, AccountPool, Lock, DLQ, Cache, Policy
├── ext/sql/                 # Independent go.mod -> PostgreSQL (pgx/v5) & MySQL columnar pipelines, Stores & MySQLDistributedLock
├── ext/rod/                 # Independent go.mod -> Pooled headless Chromium RenderDownloader + per-attempt incognito BrowserContext & SSRF guard proxy
├── ext/tls/                 # Independent go.mod -> Single-engine bogdanfinn/tls-client Downloader (composable fallback via root anansi.FallbackDownloader)
├── ext/selector/            # Independent go.mod -> Multi-charset HTML/CSS/XPath/JSON/Regex parsing & link extraction
├── ext/mongo/               # Independent go.mod -> MongoDB v2 chunked BulkWrite columnar Pipeline
└── ext/js/                  # Independent go.mod -> Pure-Go zero-CGO sandboxed JS evaluator via grafana/sobek
```

**Dependency Direction Rule (Non-Negotiable)**:
- Root module `github.com/ShellMonster/anansi-spider` (core package `anansi` imported as `github.com/ShellMonster/anansi-spider/anansi`) **MUST have zero heavy external dependencies** (zero third-party `require` entries in root `go.mod`) and **MUST keep 0 `.go` files in the repository root**.
- `ext/redis`, `ext/sql`, `ext/rod`, `ext/tls`, `ext/selector`, `ext/mongo`, and `ext/js` are independent `go.mod` submodules that depend **unidirectionally** on root `github.com/ShellMonster/anansi-spider`.
- **Zero import cycles**: root `anansi` MUST NEVER import any `ext/*` module, and `ext/*` modules MUST NOT import each other unless explicitly approved by a new ADR. (`ext/tls` is single-engine `bogdanfinn/tls-client`; fallback chains compose via root `anansi.FallbackDownloader`.)

## 2. Architecture Decision Records (ADR-01 .. ADR-12)

- **ADR-01 (Multi-Module Workspace)**: `go.work` multi-module layout; root `anansi` stays pure Go 1.27 stdlib with zero heavy external dependencies.
- **ADR-02 (Mercator Two-Level Frontier)**: Two-level bucketed `Frontier` (domain/bucket readiness ZSET + per-bucket priority ZSET) with separated `:payload` and `:meta` hashes. Redis shards by `hash(bucketKey) % Shards` using Redis Cluster Hash Tag `{anansi:<spider>:s<shard>}`.
- **ADR-03 (Two-Phase Rate Limiting)**: Atomic dry-run batch GCRA `ReservePacing` + TTL-leased `AcquireSlot` (ZSET in Redis, auto-expiring on worker crash) + AIMD/`Retry-After` feedback via `Observe`.
- **ADR-04 (Decoupled Egress Orchestration)**: `ProxyPool` and `RateLimiter` have **zero coupling**; `EgressPlanner` orchestrates them unidirectionally via Power-of-K-Choices. `ScopeTargetIP` resolves DNS via `singleflight` + TTL-cached DNS resolver.
- **ADR-05 (Idiomatic Go 1.27 API)**: NEVER embed `context.Context` in structs; pass explicit `ctx` + `*Scope` to handlers; use Go 1.27 generic methods on concrete types (`Request.SetMeta[T]`, `Request.Meta[T]`, `Response.JSON[T]`, `Scope.EmitItem[T]`, `Scope.EmitUpdateItem[T]`); pull-based seeds via `iter.Seq2[*Request, error]`.
- **ADR-06 (CommitBarrier & Post-Ack Dedup)**: Ref-counted `CommitBarrier` coordinates M:N delayed Ack across child requests and buffered items. Irreversible `Filter.AddBatch` (BloomFilter) executes **ONLY after `Frontier.AckBatch` succeeds**.
- **ADR-07 (Columnar Item Pipeline)**: Columnar `ItemBatch` + `RawItems` + `TableName() string` (`TableNamer`). NO `[]map[string]any` pipeline.
- **ADR-08 (Wire Format & Identity)**: Versioned `WireEnvelope` + Go 1.27 `encoding/json/v2` + stdlib `uuid.NewV7()` + `http.Header` + `fp1:` SHA-256 canonical fingerprint prefix.
- **ADR-09 (Control Plane / Data Plane Separation)**: Control Plane (`TaskCoordinator` / `BatchCoordinator` with `lease_until` crash recovery and `batch_version` fencing) is strictly separated from Data Plane (`Engine`), bridged via `EventListener` / `TaskEvent`.
- **ADR-10 (Deterministic Testing)**: Concurrency and time-sensitive unit tests MUST use Go's `testing/synctest` and pass with `-race`. External service tests (Redis, Postgres, MySQL, Chromium) MUST be gated by `//go:build integration`.
- **ADR-11 (Dual Redis BloomFilter)**: `BloomAuto` performs Detect-Once & Pin in `:dedup:meta` via `COMMAND INFO BF.MADD`; `BloomNative` uses 64MB-capped sharded `SETBIT` Lua; `BloomRedisStack` uses `BF.*`. Fail-fast if the pinned backend is unavailable (never silently downgrade).
- **ADR-12 (Hot-Path Performance Rules)**:
  - Tiered `sync.Pool` byte buffers with a strict max-return cap to prevent memory retention spikes.
  - Compiled `sync.Map` struct schema extractor (reflect once per concrete type, never per row).
  - `unique.Make` string interning for repetitive bucket keys, hosts, and column names.
  - 64-shard `sync.RWMutex` maps for concurrent in-memory state.
  - Tuned `http.Transport` + `io.LimitReader` + body drain-before-close for HTTP keep-alive reuse.
  - Redis `EVALSHA` batching + local `ProxyPool` snapshot cache.
  - PostgreSQL `pgx/v5` `UNNEST` Upsert + MySQL chunked multi-row Upsert.
  - Hot paths MUST include `-benchmem` benchmarks to track allocations.

## 3. Six System Invariants (MUST NEVER Be Violated)

1. **Scoped Concurrency Slot**: A concurrency slot (`RateLimiter.AcquireSlot`) wraps **ONLY** `Downloader.Download` — NEVER `Sleep`, `Parse`, or `ItemBuffer` — and MUST be TTL-leased in Redis.
2. **Fencing Token Enforcement**: `Lease.Token` MUST be verified atomically in Lua on every `AckBatch`, `NackBatch`, and `ExtendBatch` operation. Stale tokens return `ErrLeaseLost`.
3. **Deferral Preserves Failure Budget**: `NackDefer` (e.g., pacing wait or egress saturation) MUST NEVER increment `Lease.Failures`.
4. **Post-Ack Dedup Only**: BloomFilter `AddBatch` MUST ONLY run after `Frontier.AckBatch` succeeds so crashed/retried requests are never permanently suppressed.
5. **Idempotent Persistence Default**: All built-in DB pipelines (`ext/sql`) MUST default to idempotent Upsert (`ON CONFLICT DO UPDATE` / `ON DUPLICATE KEY UPDATE`) or Ignore semantics to guarantee at-least-once safety.
6. **Two-Phase Graceful Shutdown**: Cancel `fetchCtx` first to stop popping/downloading new work; drain in-flight parses, item flushes, and acks under a `context.WithoutCancel` derived `drainCtx` bounded by `ShutdownTimeout`.

## 4. Absolute Go Bans

- **NO** embedding or storing `context.Context` inside any struct.
- **NO** `[]map[string]any` item pipeline.
- **NO** `reflect.MethodByName` anywhere in the codebase.
- **NO** unguarded `io.ReadAll` on network/HTTP response bodies (always bound with `io.LimitReader`).
- **NO** direct commits or pushes to `main`.

## 5. Git & PR Workflow

1. **Enable repo hooks once per clone**:
   ```sh
   git config core.hooksPath .githooks
   ```
2. **Never push directly to `main`**. All changes land via Pull Requests.
3. **Branch naming**: `feat/<slug>`, `fix/<slug>`, `perf/<slug>`, `docs/<slug>`, `chore/<slug>`.
4. **Conventional Commits**: `type(scope): concise imperative subject` (e.g., `feat(frontier): implement sharded redis mercator queue`).
5. **PR Requirements**:
   - Open PRs **ready for review** (not draft) with title `type(scope): subject`.
   - PR body <= 40 lines with headings in order (drop empty sections): `## Why`, `## What changed`, `## Scope`, `## Tradeoffs`, `## Blast Radius`, `## Verification`.
   - Before opening/updating a PR, run `go vet ./...` and `go test -race ./...` across root and all affected `ext/*` modules.

## 6. Shift-Left Engineering & Guardrail Discipline

Apply defect prevention in strict priority order:

1. **Structural elimination first**: eliminate entire defect classes via architecture, data structures, ownership invariants, and type constraints rather than relying on reviewer vigilance.
2. **Mechanical enforcement second**: lock every invariant into automated unit tests, `-race` concurrent stress tests, and `anansi/arch_guard_test.go` (`go/ast` checks executed automatically in `go test ./...`).
3. **Durable rule distillation third**: record root-cause engineering lessons in `AGENTS.md` (not in agent Skill files) so every contributor and agent inherits them automatically.

### Single Source of Truth (SSOT) Engineering Rule (Non-Negotiable)

- **One Canonical Owner per Rule/Algorithm**:
  - **Security checks**: `RedactURL`, `DeriveProxyID`, `SanitizeURLError`, `SameOrigin`, `CanonicalOrigin`, `IsSensitiveAuthHeader`, `AccountHeaderKeys`, `StripSensitiveRedirectHeaders`, `CheckResponseContentType`, `CheckAllowedHost`, `ValidateHTTPURL`, `ResolveSafeDialer`.
  - **Protocol, identity, rate-limit & cache rules**: `ChromiumSecCHUA`, `IsCacheableRequest`/`IsCacheableResponse`/`ResponseCacheKey`, `StricterRateRule`/`ValidateRateRule`/`EffectiveAdaptiveBounds`, `CanonicalHost`, `ResolveBucketKey`, `JSONMarshalOptions`/`JSONUnmarshalOptions`.
  - **Shared sentinel errors**: `ErrPipelineClosed`, `ErrDownloaderClosed`, `ErrDisallowedContentType`, `ErrHostNotAllowed`, `ErrDeadLetterSinkClosed`, `ErrEngineClosed`, `ErrClientClosed`.
  - Every such rule, algorithm, or sentinel MUST live in **ONE** canonical owner: zero-dep root `package anansi` (or zero-dep `internal/*`) when consumed across modules, or a private package helper / shared embedded Lua preamble when intra-module.
- **Zero Copy-Paste Across Siblings**: NEVER duplicate security, protocol, codec, or validation logic across `HTTPDownloader` / `ext/tls` / `ext/rod`, `Memory*` / `ext/redis`, `Postgres*` / `MySQL*`, `CSVPipeline` / `JSONLPipeline`, or multiple `ext/redis/lua/*.lua` files.
- **Documented Exceptions Only**: Divergent implementations are permitted ONLY when forced by an ADR or physical backend boundary (e.g., ADR-01 keeping `golang.org/x/net/idna` punycode in `ext/tls`, ADR-11 RAM `maphash` Bloom vs Redis FNV-1a 64 MiB `SETBIT` shards, Postgres column-major `pgx` slice dedup vs MySQL row-major bind-buffer dedup) and MUST carry an explicit rationale comment.
- **Pre-v1.0 API & Production File Headroom**: Never leak `internal/*` types in exported structs; wire every exported `MetaKey` option end-to-end; aim for `<= 400` lines per non-test `.go` file (leaving 100+ lines of maintenance headroom below the 500-line AST guard in `anansi/arch_guard_test.go`).

### Verified Defect-Class Checklist (Waves 1–10)

1. **Pooled Resources & Streams**:
   - Reference-count active borrowers before closing or evicting pooled clients/handles (`inFlight`/`retired`), deferring teardown until the last borrower releases.
   - Never return dirty, partially-read, or errored decoders/buffers to `sync.Pool`.
   - Synchronize `Read`/`Close` on streaming wrappers without deadlocking blocked reads (e.g., atomic/once teardown rather than holding a read mutex across `Close`).
   - Cover every pool and stream wrapper with `-race` concurrent use + eviction/TTL/close stress tests.
2. **Shared Mutable State**:
   - Use reference-counted maps (`map[K]int`) whenever multiple concurrent entries can share a key (e.g., `activeFingerprints`, host-bound `TargetIP` registries) instead of boolean/delete-on-first-exit maps.
   - Use monotonic TTL extensions (`if curTTL < target { PEXPIRE }`) in Redis Lua scripts so shorter leases never shorten an existing longer TTL.
   - Snapshot immutable identity fields (`ID`, `Fingerprint`, `BucketKey`) BEFORE invoking user callbacks (`OnException`, middlewares) that may mutate request structs in place.
3. **Security & Protocol Boundaries**:
   - Enforce `SafeDialer.CheckHost` on initial destinations, every 3xx redirect hop, and `TargetIP` overrides (including non-literal hostnames and warm keep-alive/HTTP/2 connection pools), even when routing through outbound proxies; never classify `ErrBlockedAddress` as a fallback/retryable TLS error.
   - Filter profile-stamped `Accept-Encoding` headers down to encodings the active downloader actually decodes (e.g., `gzip`/`identity` on stdlib `HTTPDownloader`, `gzip`/`br`/`zstd`/`deflate` on `ext/tls`).
   - Restrict proxy credentials strictly to `Proxy` auth challenges (never leak them to origin `401` challenges).
   - Share `anansi.JSONMarshalOptions()` / `anansi.JSONUnmarshalOptions()` across all Go 1.27 `encoding/json/v2` codecs so `time.Duration` round-trips consistently across wire envelopes and metadata.
   - Bound every package-level cache (`anansi/arch_guard_test.go` enforces an explicit `// bounded:` or `// per-type:` justification on every package-level `sync.Map`).
4. **Modularity & Error Isolation**:
   - **File Modularity Cap**: Every non-test `.go` file across root and `ext/*` MUST stay `<= 500` lines (mechanically enforced by `anansi/arch_guard_test.go`; split by responsibility and embed large Redis Lua scripts via `//go:embed lua/*.lua`).
   - **Local Short-Circuit Error Isolation**: Local middleware short-circuits that never hit the network (such as `ErrHostCoolingDown` from `BreakerMiddleware`) MUST NOT poison `EgressPlanner.Observe` / `ProxyPool.Report` / `AccountPool.Report`, MUST NOT trigger `FallbackDownloader` cascades, MUST fail fast in `Client`, and MUST defer via `NackDefer` + `CooldownBucket` in `Engine` (Invariant 3).
5. **Redirect & Subresource Credential Isolation**:
   - Always enforce origin + scheme-downgrade (`https -> http`) credential stripping across multi-hop and bounce-back redirects (protecting against `fhttp` CVE-2023-45289), propagate `CheckRedirect` header/host mutations, and keep sensitive auth headers out of browser-wide `Network.setExtraHTTPHeaders` (inject same-origin only).
6. **Decompression, Rewriting & Recursion Amplification Bounds**:
   - Bound Zstd decoder window/memory (`WithDecoderMaxWindow`/`WithDecoderMaxMemory`), cap `WithMakeAbsoluteLinks` output expansion within `MaxDecodeBytes`, guard recursive `bson:",inline"` pointer struct traversal with per-chain ancestor cycle sets, and cap known-`Content-Length` pre-allocation against spoofed headers.
7. **Strict Host & Browser SSRF Containment**:
   - Reject `%`-zone suffixes on non-IPv6 hostnames and validate explicit `Host` overrides; route `SafeDialer`-guarded Chromium sessions through an in-process localhost guard proxy (`ProxyBypassList: "<-loopback>"`, disabling non-proxied WebRTC UDP & popup blocking) so popups, Workers, WebSockets, and DNS rebinding cannot bypass SSRF guards.
8. **Bounded Maps/Pools & Panic-Safe Barrier Settlement**:
   - Bound every host/proxy/transport/FD map (`proxyTransports`, per-proxy host stats, `hostCooldowns`, CSV/JSONL FDs), recover panics across user callbacks/hooks/pipelines so `CommitBarrier`/`barrierWg` never deadlocks shutdown, and clear `needsRelogin` + apply failure backoff across distributed `AccountPool` lifecycles.
9. **SSOT Drift Prevention, Session-Lock Hygiene & Policy Error Isolation (Waves 9–10)**:
   - Enforce non-bypassable response-cache auth/`Set-Cookie`/`BodyStream` guards (`IsCacheableRequest`/`IsCacheableResponse`/`ResponseCacheKey`; opt-in `WithResponseCacheAuthenticated` in root and `WithCacheAuthenticated` in `ext/redis`) across both in-memory and Redis caches so authenticated/session responses never leak across accounts.
   - Inject all sensitive headers — including custom `Account.Headers` via `AccountHeaderKeys` + `IsSensitiveAuthHeader` + `CanonicalOrigin` — same-origin only in `ext/rod` (never page-wide via `Network.setExtraHTTPHeaders`).
   - Evict potentially lock-tainted `MySQLDistributedLock` connections via `driver.ErrBadConn` so MySQL immediately drops session-scoped `GET_LOCK`s, and fail closed (`ErrLeaseLost`) when `Renew` is canceled in flight.
   - Exempt bodyless `1xx`/`204`/`304` responses without `Content-Type` via shared `CheckResponseContentType`, and isolate policy rejections (`ErrBlockedAddress`, `ErrHostNotAllowed`, `ErrDisallowedContentType`, closed-component sentinels) from `FallbackDownloader` cascades, retry loops, and `EgressPlanner`/`ProxyPool`/`AccountPool` failure reporting.
