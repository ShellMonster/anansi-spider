# Anansi Spider — Final v5 Architecture Reference

Anansi Spider is a distributed Go 1.27 web crawler framework built around a zero-dependency core SPI (`package anansi`), Mercator two-level scheduling, two-phase GCRA + TTL-slot rate limiting, decoupled Power-of-K egress planning, `CommitBarrier` post-Ack deduplication, columnar `ItemBatch` pipelines, and strict Control Plane / Data Plane separation.

## 1. End-to-End Data Flow

```mermaid
flowchart TB
    subgraph Scheduling ["1. Scheduling & Egress"]
        Seed["Spider.Seed (iter.Seq2 / SeedURLs / SeedRequests)"]
        FilterCheck["Opt-in Filter.ContainsBatch"]
        Frontier["Frontier (Mercator Two-Level)"]
        Acct["Optional AccountPool.Acquire"]
        Egress["EgressPlanner (Power-of-K + PeekPacing)"]
        ProxyPool["ProxyPool (Snapshot Cache)"]
        RateLimiter["RateLimiter (GCRA + TTL Slot)"]

        Seed --> FilterCheck
        FilterCheck --> Frontier
        Frontier -->|"PopBatch -> Lease"| Acct
        Acct --> Egress
        Egress --> ProxyPool
        Egress --> RateLimiter
        Egress -->|"NackDefer if paced/saturated"| Frontier
    end

    subgraph Execution ["2. Download & Parse"]
        Downloader["Middleware Chain -> Downloader (HTTP / ext/tls / ext/rod)"]
        Validator["Validator & Router.Lookup"]
        Handler["HandlerFunc(ctx, *Scope, *Response)"]
        DLQ["DeadLetterSink + FailedHandler"]

        Downloader -->|"Release Slot Immediately"| Validator
        Validator --> Handler
        Downloader -->|"Policy / Fatal / MaxRetries"| DLQ
    end

    subgraph Commit ["3. CommitBarrier & Post-Ack"]
        ItemBuf["Columnar ItemBuffer"]
        Pipeline["Pipeline (PG UNNEST / MySQL / Mongo / CSV / JSONL)"]
        Barrier["CommitBarrier (Ref-Counted M:N)"]
        BloomAdd["Filter.AddBatch"]
        Listener["EventListener -> Control Plane"]

        ItemBuf -->|"Flush ItemBatch"| Pipeline
        Pipeline -->|"Batch Committed"| Barrier
        Barrier -->|"TaskCommitted / TaskDeadLettered"| Listener
    end

    Egress -->|"Attempt + Slot Lease"| Downloader
    Downloader -->|"ErrHostCoolingDown: NackDefer + CooldownBucket"| Frontier
    Handler -->|"EmitRequest"| Barrier
    Handler -->|"EmitItem / EmitUpdateItem"| ItemBuf
    Barrier -->|"Push Child Reqs"| Frontier
    Barrier -->|"AckBatch (Fencing Token)"| Frontier
    Frontier -->|"Post-Ack Only (if Filter set)"| BloomAdd
```

- **Seeding & Pre-Push Dedup**: Pull-based `iter.Seq2[*Request, error]` (`Spider.Seed`), depth gating (`WithMaxDepth`, `WithDepthPriority`), active in-queue/in-flight dedup (`FilterRepeat`), and opt-in historical `Filter.ContainsBatch`.
- **Pre-Slot Governance & Egress Planning**: Opt-in RFC 9309 `RobotsGuard` runs before `AccountPool.Acquire`, `SessionPool.Acquire`, `EgressPlanner.Plan`, and `AcquireSlot`. `EgressPlanner` samples `K` proxies (`ProxyPool`), resolves `[]RateConstraint` (`internal/dns.Resolver` with `singleflight` + TTL/negative cache for `ScopeTargetIP`), ranks via `PeekPacing`, reserves via `ReservePacing`, and defers via `NackDefer` on pacing/saturation (**Invariant 3**).
- **Scoped Download & Post-`Validator` Observe**: TTL-leased `AcquireSlot` wraps **only** `Downloader.Download` (**Invariant 1**). Local short-circuits (`ErrHostCoolingDown`) and policy/closed errors (`IsNonFallbackError`) never poison egress pools or trigger `FallbackDownloader`. `Validator.Validate` runs **before** `ObserveOutcome` / `AccountPool.Report` / `SessionPool.RecordOutcome` so `*SoftBlockError` (including `AntiBotClassifierMiddleware` with `WithSoftBlockDefer(true)` -> `NackDefer` bounded by `WithMaxThrottleDefers`) triggers AIMD backoff, proxy penalty, and `SessionEvictor` retirement.
- **CommitBarrier & Post-Ack Dedup**: `CommitBarrier` ref-counts columnar `ItemBuffer -> Pipeline` flushes and child `Frontier.PushBatch` calls (recovering user panics), executes fencing-verified `Frontier.AckBatch` (**Invariant 2**), runs irreversible `Filter.AddBatch` **strictly post-Ack** (**Invariant 4**), and emits `TaskCommitted` / `TaskDeadLettered`.

## 2. Module & Workspace Topology (`go.work`)

```mermaid
graph TD
    Root["github.com/ShellMonster/anansi-spider/anansi (package anansi, ZERO external deps)"]
    Redis["ext/redis"]
    SQL["ext/sql"]
    Rod["ext/rod"]
    TLS["ext/tls"]
    Selector["ext/selector"]
    Mongo["ext/mongo"]
    JS["ext/js"]
    E2E["e2e/ (standalone go.mod, out-of-go.work)"]
    Bench["benchmarks/ (standalone go.mod, out-of-go.work)"]

    Redis --> Root
    SQL --> Root
    Rod --> Root
    TLS --> Root
    Selector --> Root
    Mongo --> Root
    JS --> Root
    E2E -.-> Root
    E2E -.-> Redis
    E2E -.-> SQL
    E2E -.-> Rod
    E2E -.-> TLS
    E2E -.-> Selector
    E2E -.-> Mongo
    Bench -.-> Root
    Bench -.-> TLS
    Bench -.-> Selector
```

| Module / Directory | Role & Architectural Boundary |
| --- | --- |
| `anansi/` (root `go.mod`) | Pure Go 1.27 stdlib (zero `require`): SPI contracts, SSOT security/protocol primitives, `Engine`, `Client`, `CommitBarrier`, `EgressPlanner`, `SessionPool`, `SafeDialer`, `HTTPDownloader`, `FallbackDownloader`, file/blob pipelines, checkpoints, admin/stats, `arch_guard_test.go`. |
| `internal/*` (10 pkgs) | Zero-dep helpers: `barrier`, `buffer`, `deltahash`, `dns`, `histogram`, `pool`, `ringcache`, `robots`, `schema`, `strutil`. |
| `cmd/anansi/`, `testkit/` | CLI (`inspect`, `replay`) and shared conformance, `ChaosServer`, fault/leak, and SSOT-scrubbed VCR cassette suites. |
| `ext/redis` | Cluster-safe Mercator `Frontier`, Dual `BloomFilter`/`ExpireFilter`, GCRA+Slot `RateLimiter`, `ProxyPool`, `AccountPool`, `CooldownStore`, `DistributedLock`, DLQ, `ResponseCache`, `RedisPolicyProvider`, `FreshnessStore`, `RobotsStore`, `StreamPipeline`. |
| `ext/sql` | PostgreSQL (`pgx/v5`) & MySQL columnar pipelines, `PostgresFrontier`/`MySQLFrontier` (`FOR UPDATE SKIP LOCKED`), `PostgresCooldownStore`/`MySQLCooldownStore`, Task/Batch Control Plane stores, `MySQLDistributedLock`, migrations. |
| `ext/rod` | Pooled stealth headless Chromium `RenderDownloader`: per-attempt incognito `BrowserContext`, `Page.createIsolatedWorld`, split browser+page Worker stealth, coherent `UserAgentMetadata`, `WithLightweightCDP` support, localhost `ssrfGuardProxy`, `RenderSpec`/XHR/screenshots/`StorageState`. |
| `ext/tls` | Single-engine `bogdanfinn/tls-client` HTTP/2/3 `Downloader`: Chrome 144–150 profiles, SSOT header ordering, `CustomFingerprint`, `SafeDialer` parity, `ChromiumSecCHUA`, `EvictSession`, `IsTLSHandshakeError`. |
| `ext/selector` | Multi-charset HTML/CSS (`goquery`), XPath, JSON (`gjson`), Regex, `JSONLD()`, `MetaMap()`, byte-bounded GFM `Markdown()`, WHATWG absolute link extraction. |
| `ext/mongo` | MongoDB v2 chunked `BulkWrite` columnar `MongoPipeline` (`ConflictUpsert`/`ConflictIgnore`, cycle-safe `bson:",inline"`). |
| `ext/js` | Pure-Go zero-CGO sandboxed ECMAScript evaluator (`grafana/sobek`): fresh isolated VMs, hard timeout/stack/byte budgets, `EvalJSON`/`Call`/`ExtractGlobalJSON`. |
| `e2e/`, `benchmarks/` | Standalone out-of-`go.work` cross-module E2E/adversarial, multi-scale benchmark, and chaos soak verification modules. |

- **3-Tier JS Execution Model**: Choose the lightest runtime per route — **Tier 1** (`ext/js` pure-Go `sobek` sandbox, `< 10 MiB` RAM for SSR state & JS signers) → **Tier 2** (`ext/rod` `WithControlURL` + `WithLightweightCDP(true)` for lightweight CDP engines such as Lightpanda) → **Tier 3** (`ext/rod` stealth headless Chromium with isolated-world DOM queries, split Worker stealth, and `ssrfGuardProxy`).

## 3. Redis Key & Lua Schema (`ext/redis`)

Spider namespaces escape `%`, `{`, `}` via `normalizeSpider` so Redis Cluster hash tags can never be truncated. Multi-key scripts live in `ext/redis/lua/*.lua` (`//go:embed`, `EVALSHA`) with shared preambles `_common.lua` (monotonic `PEXPIRE`) and `_account_state.lua`.

### Mercator Frontier (`tag = {anansi:<spider>:s<shard>}`, `s = fnv64a(bucketKey) % Shards`)

| Key Pattern | Type | Purpose |
| --- | --- | --- |
| `{tag}:frontier:schedule` | ZSET | Bucket readiness epoch ms (`CooldownBucket` updates monotonically in `O(log B)`) |
| `{tag}:bucket:<bucketKey>:ready` | ZSET | Score `0`; lexicographic `<16-hex-priority>:<16-digit-enq_seq>:<reqID>` (lossless 64-bit priority) |
| `{tag}:inflight`, `{tag}:delayed` | ZSET | Lease expiry (`PopBatch` reclaim) & deferred/backoff retry schedules |
| `{tag}:payload`, `{tag}:meta` | HASH | `WireEnvelope` JSON (`>= 4 KiB` gzip, `64 MiB` cap) & `token\|deliveries\|failures\|prioKey\|fp\|bucket` |
| `{tag}:active_fp`, `{tag}:bucket_cooldown` | HASH | Ref-counted active dedup & per-bucket cooldown expiry epoch ms |
| `{tag}:token_seq`, `{tag}:enq_seq` | STRING | Monotonic per-shard fencing token & FIFO sequence counters |

### Dedup, Rate Limiting, Egress & Feature Keys

| Subsystem | Key Pattern(s) | Mechanics |
| --- | --- | --- |
| **Dual Bloom (ADR-11)** | `{anansi:<spider>:dedup}:{meta,bf:<shard>,bf:stack}` | `BloomAuto` Detect-Once & Pin (`COMMAND INFO BF.MADD` + `HSETNX`); `BloomNative` 64 MiB `SETBIT` Lua; `BloomRedisStack` `BF.*` (fail-fast on mismatch) |
| **`ExpireFilter`** | `{anansi:<spider>:expire_dedup}:zset` | Sliding-window TTL deduplication ZSET |
| **`RateLimiter` (ADR-03)** | `{anansi:<spider>:rl}:{gcra,slots}:<scope>:<key>` | Single-slot dry-run `PeekPacing`/`ReservePacing` GCRA + TTL-leased slot ZSET + SoftBlock AIMD parity (`Observe`) |
| **`ProxyPool` (ADR-04)** | `{anansi:<spider>:proxy}:{pool,meta,host_cd,host_score}` | Atomic local snapshot cache; per-host field `<len(proxyID)>:<proxyID>:<host>` |
| **`AccountPool`** | `{anansi:<spider>:accounts}:{data,config,state,host_cd,ids,seq}` | Single-slot Lua-fenced exclusive TTL leases, LRU `:ids`, daily quotas, DST `WorkHours`, cooldowns, lock-free relogin |
| **`CooldownStore`** | `{anansi:<spider>:cooldown}:<sha256(host)>` | Atomic monotonic Lua deadline & `PEXPIRE` backing distributed `HostBreaker` cooldowns |
| **`DistributedLock`** | `{anansi:<spider>:lock}:<key>` | `SET NX PX` + UUIDv7 token Lua renew/release (`ErrLeaseLost`) + `StartWatchdog` (`ttl/3`) |
| **`ResponseCache`** | `{anansi:<spider>:cache}:<key>` | `WireEnvelope` STRING cache keyed by `anansi.ResponseCacheKey` with auth/`Set-Cookie`/`BodyStream` guards |
| **`FreshnessStore` / `RobotsStore`** | `{anansi:<spider>:freshness}:<sha256>`, `{anansi:<spider>:robots}:<sha256(origin)>` | Conditional/delta freshness (`ETag`/`ContentHash`) & RFC 9309 robots cache (`<= 512 KiB`) |
| **`StreamPipeline` / DLQ / Policy** | `{anansi:<spider>:items}:<tableName>`, `{anansi:<spider>:dlq}:stream`, `{anansi:<spider>:policy}:{rules,reload}` | Columnar `XADD` (`MAXLEN ~`), `WireEnvelope` DLQ stream (field `w`), Pub/Sub `PolicyRegistry` reload |

## 4. SQL & MongoDB Persistence (`ext/sql`, `ext/mongo`)

- **PostgreSQL (`pgx/v5`)**: Compiled per-type `internal/schema` extractor feeds columnar `ItemBatch` into generic `encodePGNullableSlice` + `UNNEST($1::...)` with intra-chunk unique-key dedup and `ON CONFLICT (...) DO UPDATE` / `DO NOTHING` (**Invariant 5**).
- **MySQL & `MySQLDistributedLock`**: Chunked multi-row `ON DUPLICATE KEY UPDATE` / `INSERT IGNORE` (bounded by `max_allowed_packet` and `65535` placeholders, with deadlock retry); zero-Redis `MySQLDistributedLock` pins one `*sql.Conn` per `GET_LOCK`, evicts tainted connections via `driver.ErrBadConn`, and fails closed (`ErrLeaseLost`) on canceled `Renew`.
- **SQL Frontier & Cooldown Stores**: `PostgresFrontier` / `MySQLFrontier` (`Ensure*FrontierSchema`) implement relational Mercator queues with transactional `FOR UPDATE SKIP LOCKED` claims, atomic fencing tokens (**Invariant 2**), `NackDefer` (**Invariant 3**), and per-bucket cooldowns; `PostgresCooldownStore` / `MySQLCooldownStore` (`Ensure*CooldownSchema`) persist distributed `HostBreaker` deadlines via monotonic `GREATEST` upserts.
- **SQL Control Plane Stores**: `PostgresTaskStore` / `MySQLTaskStore` (`lease_until` reclaim, `TaskLeaseExtender`, 1:N `TaskChildTracker`), `PostgresBatchStore` / `MySQLBatchStore` (`batch_version` CAS fencing), and schema helpers (`migrations.go`).
- **MongoDB (`ext/mongo`)**: MongoDB v2 chunked `BulkWrite` columnar `MongoPipeline` defaulting to idempotent `ConflictUpsert` / `ConflictIgnore` with cycle-safe `bson:",inline"` traversal.

## 5. Control Plane / Data Plane & Two-Phase Shutdown (ADR-09, Invariant 6)

```mermaid
stateDiagram-v2
    [*] --> TaskPending: Seeded / Batch Reset
    TaskPending --> TaskRunning: ClaimBatch (sets lease_owner, lease_until, batch_version)
    TaskRunning --> TaskDone: All 1:N child events committed -> MarkDone
    TaskRunning --> TaskFailed: TaskDeadLettered -> MarkFailed (attempts >= max)
    TaskRunning --> TaskPending: ReclaimExpired (now > lease_until)
    TaskFailed --> TaskPending: Next Batch (AdvanceBatch increments batch_version)
    TaskDone --> TaskPending: Next Batch (AdvanceBatch increments batch_version)
```

- **Crash Recovery & 1:N Fan-Out**: `TaskCoordinator` claims tasks with `lease_until`, reclaims expired leases (`ReclaimExpired`), extends active claims (`TaskLeaseExtender`), and settles 1:N `SeedBuilder` fan-out via `TaskChildTracker`.
- **Batch Fencing & Gating**: `BatchCoordinator` combines `DistributedLock`, CAS-fenced `AdvanceBatch(spider, prevVersion)`, optional `DependencyChecker`, and rolling `Progress()` / `ETA`.
- **Two-Phase Shutdown (Invariant 6)**: **Phase 1** cancels `fetchCtx` (`SIGINT`/`SIGTERM`, `Engine.Stop`, or `CrawlBudget`) to halt popping, seeding, and new downloads; **Phase 2** derives `drainCtx := context.WithTimeout(context.WithoutCancel(ctx), ShutdownTimeout)` to finish active parses, flush `ItemBuffer`, settle `CommitBarrier` (`AckBatch` -> post-Ack `Filter.AddBatch`), and `NackDefer` unstarted leases.

## 6. Wire Format, SSOT Boundaries & Hot-Path Budget (ADR-08, ADR-12)

- **Wire & Identity**: Versioned `WireEnvelope{Version: 1}` + shared `anansi.JSONMarshalOptions()`/`JSONUnmarshalOptions()` (`encoding/json/v2`), `uuid.NewV7()`, `net/http.Header`, zero-alloc clean-URL `fp1:` SHA-256 fingerprint (`fpCache`), `ChromiumSecCHUA` GREASE parity, and `SessionIDMetaKey` isolation.
- **SSOT Security & Protocol Ownership**: Canonical zero-dep owners in `anansi` (`RedactURL`, `DeriveProxyID`, `SanitizeURLError`, `SameOrigin`, `CanonicalOrigin`, `IsSensitiveAuthHeader`, `AccountHeaderKeys`, `StripSensitiveRedirectHeaders`, `CheckResponseContentType`, `CheckAllowedHost`, `ValidateHTTPURL`, `ResolveSafeDialer`, `IsCacheableRequest`/`IsCacheableResponse`/`ResponseCacheKey`, `StricterRateRule`/`EffectiveAdaptiveBounds`, shared closed/policy sentinels) with zero copy-paste across siblings.
- **Defense-in-Depth & Resume**: TOCTOU-free `SafeDialer` (Happy Eyeballs, `%`-zone rejection, redirect/proxy/`TargetIP`/`Host` validation) and atomic disk checkpoints (`ExportPending` + `ExportBucketCooldowns` before `ExportCheckpoints`).

| Hot Path | Design Choice | Budget / Goal |
| --- | --- | --- |
| Response body buffers | Tiered `sync.Pool` (`4KB`/`32KB`/`256KB`, max-return cap `<= 512KB`) | Near-zero GC churn on typical pages |
| HTTP transport | Tuned `http.Transport`, `io.LimitReader`, pooled drain-before-close | > 95% TCP/TLS connection reuse |
| Fingerprinting | Clean-URL zero-alloc fast path + atomic `fpCache` | 0 heap allocs on repeated clean URLs |
| Struct -> Columnar | Per-type compiled `sync.Map` schema (`internal/schema`) | 0 reflection lookups per row after warmup |
| Strings & Maps | `unique.Make` interning + 64-shard `sync.RWMutex` maps | Minimal heap retention; linear scaling |
| Redis & DB writes | `EVALSHA` batching + local `ProxyPool` snapshot; PG `UNNEST` / MySQL / Mongo chunked upsert | < 1 RTT/batch; 10k+ rows/sec per worker |

## 7. ADRs, System Invariants & AST Architecture Guard

### 12 Architecture Decision Records
- **ADR-01**: `go.work` multi-module workspace; zero heavy external deps in root `anansi`.
- **ADR-02**: Mercator two-level bucketed `Frontier`; Redis hash-tag sharding `{anansi:<spider>:s<shard>}`.
- **ADR-03**: Two-phase rate limiting: dry-run batch GCRA (`PeekPacing`/`ReservePacing`) + TTL-leased slot ZSET + AIMD/`Retry-After`.
- **ADR-04**: Zero coupling between `ProxyPool` & `RateLimiter` via `EgressPlanner` Power-of-K; `singleflight` + TTL/negative DNS cache.
- **ADR-05**: No `context.Context` in structs; explicit `ctx` + `*Scope`; Go 1.27 generic methods; `iter.Seq2[*Request, error]`.
- **ADR-06**: Ref-counted `CommitBarrier` for M:N delayed Ack; irreversible `Filter.AddBatch` post-Ack only.
- **ADR-07**: Columnar `ItemBatch` + `RawItems` + `TableName() string` (no `[]map[string]any`).
- **ADR-08**: Versioned `WireEnvelope` + `encoding/json/v2` + stdlib `uuid.NewV7()` + `http.Header` + `fp1:` fingerprint.
- **ADR-09**: Control Plane (`TaskCoordinator`/`BatchCoordinator`) strictly separated from Data Plane (`Engine`).
- **ADR-10**: Deterministic concurrency/time tests (`testing/synctest` + `-race`); external tests gated by `//go:build integration`.
- **ADR-11**: Dual Redis BloomFilter (`BloomAuto` Detect-Once & Pin, `BloomNative` 64 MiB Lua, `BloomRedisStack` `BF.*`); fail-fast on mismatch.
- **ADR-12**: Hot-path rules (`sync.Pool`, `sync.Map` schema, `unique.Make`, 64-shard maps, tuned HTTP, `EVALSHA`, PG `UNNEST`/MySQL chunked upsert, `-benchmem`).

### Six System Invariants
1. Concurrency slot (`AcquireSlot`) wraps **only** `Downloader.Download` (never `Sleep`/`Parse`/`ItemBuffer`) and is TTL-leased in Redis.
2. `Lease.Token` is verified atomically in Lua on `AckBatch`, `NackBatch`, and `ExtendBatch` (`ErrLeaseLost` on mismatch).
3. `NackDefer` never increments `Lease.Failures`.
4. `Filter.AddBatch` runs only after `Frontier.AckBatch` succeeds.
5. Built-in DB pipelines (`ext/sql`, `ext/mongo`) default to idempotent Upsert/Ignore.
6. Two-phase graceful shutdown cancels `fetchCtx` first, then drains under `context.WithoutCancel` `drainCtx` bounded by `ShutdownTimeout`.

### 8-Rule AST Architecture Guard (`anansi/arch_guard_test.go`)
1. Zero third-party `require` directives in root `go.mod` (ADR-01).
2. Strict unidirectional `ext/* -> root` imports (`e2e/` and `benchmarks/` exempted).
3. Zero `context.Context` struct fields (Go Ban #1, ADR-05).
4. Zero `[]map[string]any` / `[]map[string]interface{}` types (Go Ban #2, ADR-07).
5. Zero `reflect.MethodByName` calls (Go Ban #3, ADR-12).
6. Explicit `// bounded:` or `// per-type:` justification on every package-level `sync.Map`.
7. Strict `<= 500`-line production `.go` file cap across root and all `ext/*` modules (target `<= 400`).
8. Zero `.go` files at repository root (core package lives in `anansi/`).

## 8. Deep-Dive Guides

- [AirSpider, Engine & Coordinators](guide/spiders.md) — Spider modes, lifecycle hooks, `Pause`/`Resume`, and Control Plane coordinators.
- [Rate Limiting, Proxies & Accounts](guide/rate-limit-egress.md) — `RateRule`, `EgressPlanner`, `ProxyPool`, `AccountPool`, and `HostBreaker`.
- [Dedup, Checkpoints & Budgets](guide/dedup-checkpoint.md) — Active vs. historical dedup, `BloomAuto`, disk checkpoints, depth, robots, and `CrawlBudget`.
- [Soft-Block, Sessions & TLS](guide/anti-bot-sessions.md) — `*SoftBlockError`, `SessionPool`, `IdentityMiddleware`, `SafeDialer`, and `ext/tls`.
- [JS Execution & Browser (ext/js, ext/rod)](guide/browser-rod.md) — 3-tier JS stack (`ext/js` `sobek` sandbox, `WithLightweightCDP`, stealth Chromium `RenderDownloader`, `RenderSpec`, XHR, `StorageState`, `ssrfGuardProxy`).
- [Parsing, Selector & Feeds](guide/selector-parsing.md) — `ext/selector` CSS/XPath/JSON/Regex, `JSONLD`, `MetaMap`, `Markdown`, Sitemap/RSS/Atom.
- [Pipelines, Delta & Blobs](guide/pipelines-storage.md) — `ext/sql`, `ext/mongo`, `StreamPipeline`, `DeltaPipeline`, CSV/JSONL rotation, `BlobStore`.
- [Ops, CLI & Testing](guide/ops-testing.md) — `NewAdminHandler`, latency histograms, `cmd/anansi`, `testkit` VCR, `e2e/`, and `benchmarks/soak`.
