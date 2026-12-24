# Anansi Spider — Final v5 Architecture Reference

## 1. Design Philosophy & Overview

Anansi Spider is a high-performance, distributed Go 1.27 web crawler framework inspired by `feapder`, engineered around strict separation of concerns, Single Source of Truth (SSOT) security/protocol primitives, zero-allocation hot paths, deterministic concurrency testing, and cluster-safe distributed backends.

Core architectural pillars:
- **Zero-dependency core SPI & SSOT primitives (`package anansi`)** with 6 independent extension submodules (`ext/redis`, `ext/sql`, `ext/rod`, `ext/tls`, `ext/selector`, `ext/mongo`) unified via `go.work` (ADR-01).
- **Mercator two-level bucketed `Frontier`** with fencing tokens and Redis Cluster hash-tag sharding (ADR-02).
- **Two-phase rate limiting** combining atomic dry-run batch GCRA pacing (`PeekPacing` / `ReservePacing`) with TTL-leased concurrency slots and AIMD/`Retry-After` feedback (ADR-03).
- **Decoupled egress planning**: `EgressPlanner` orchestrates `ProxyPool` and `RateLimiter` via Power-of-K-Choices with zero cross-coupling (ADR-04).
- **Delayed M:N acknowledgement via `CommitBarrier`** and **post-Ack BloomFilter writes** to prevent data loss or premature deduplication (ADR-06).
- **Columnar `ItemBatch` pipelines** eliminating `[]map[string]any` allocations (ADR-07).
- **Control Plane / Data Plane separation** isolating batch/task lifecycle management from crawl execution (ADR-09).

---

## 2. End-to-End Data Flow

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

### Request Lifecycle
1. **Seeding, Discovery & Opt-In Historical Deduplication**:
   - `Spider.Seed(ctx)` yields requests via pull-based `iter.Seq2[*Request, error]` (with convenience helpers `SeedURLs`, `SeedRequests`, and pure-stdlib streaming XML parsers `ParseSitemap`/`SitemapRequests` with auto gzip `\x1f\x8b` detection and `ParseFeed` for RSS 2.0/Atom 1.0, each capped at `50 MiB` by default).
   - Seed requests default to depth `0` (`DepthMetaKey`/`RequestDepth`); `Engine` automatically propagates `parentDepth + 1` onto emitted child requests. When `WithMaxDepth` is set, excess-depth seeds and children are rejected at the emit/seed boundary **before** `Frontier.PushBatch` so they never enter `Frontier` or `Filter`. `WithDepthPriority(delta)` adjusts child `Priority` by `childDepth * delta` (positive = BFS, negative = DFS, since lower `Priority` runs first).
   - Active in-queue/in-flight deduplication runs inside `Frontier.PushBatch` when `Request.FilterRepeat == true`.
   - Cross-Ack historical `Filter` deduplication (`Filter.ContainsBatch` before push, `Filter.AddBatch` after Ack) is **explicit opt-in** (off by default) via `WithMemoryDedup()`, `WithMemoryBloomDedup(...)`, or `WithFilter(...)` (last-option-wins).
2. **Popping, Pause/Resume, Robots Governance & Lifecycle Hooks**:
   - `Engine` invokes optional `LifecycleHooks` (`OnStart`, `OnEnd`) and pulls batches of `Lease` values (`ID`, `BucketKey`, `Token`, `Deliveries`, `Failures`, `Request`) via `Frontier.PopBatch`. Calling `Engine.Pause()` suspends popping while in-flight downloads, parses, flushes, and acks drain cleanly; `Engine.Resume()` wakes workers and resets `HealthMonitor` stagnation tracking.
   - Optional `RequestModifier` can inspect or enrich cloned attempt requests before robots/egress execution; `ExceptionHandler` handles retryable/download errors (with immutable identity fields snapshotted before user callbacks), and `FailedHandler` observes terminal failures before dead-lettering.
   - **Opt-In Pre-Slot `RobotsGuard` (strictly OFF by default)**: When configured via `WithRobotsGuard` (zero `/robots.txt` traffic when omitted), `Engine` evaluates RFC 9309 rules **before** `AccountPool.Acquire`, `SessionPool.Acquire`, `EgressPlanner.Plan`, and `AcquireSlot` (also enforced pre-slot on `Scope.Fetch`). `/robots.txt` fetches are singleflight-coalesced, bounded to `500 KiB` (RFC 9309 §2.5) with line-boundary truncation, cached in `RobotsStore` (default bounded 4,096-origin `MemoryRobotsStore` or `ext/redis.RobotsStore`, 1h TTL), fail-open by default (`WithRobotsFailOpen(true)`) while always failing closed on `ErrBlockedAddress`, and optionally enforce `Crawl-delay` pre-slot via `WithRobotsRespectCrawlDelay`. Disallowed URLs return `ErrRobotsDisallowed` without burning retries or poisoning egress pools.
3. **Account Leasing, `SessionPool` & Egress Planning**:
   - When an `AccountPool` is configured, `Engine` acquires an exclusive TTL-bounded `AccountLease` for the target host and stamps `AccountIDMetaKey` + `AccountHeaderKeys` onto the attempt request (released/reported after validation).
   - When a `SessionPool` is configured (`WithSessionPool` / `WithClientSessionPool`), `Engine` / `Client` acquires a host-scoped sticky logical session (`SessionIDMetaKey`) and passes its preferred sticky proxy ID pre-plan into `EgressPlanner.Plan` (account proxy affinity takes precedence over session affinity when both exist) and binds the chosen proxy via `BindProxy` on first use.
   - `ResolveBucketKey` / `PolicyProvider.ResolveBucket` maps each request to a canonical bucket key; `ResolveConstraints` produces ordered `[]RateConstraint` across scopes (`ScopeGlobal`, `ScopeDomain`, `ScopeTargetIP`, `ScopeAccountDomain`, `ScopeEgressIP`, `ScopeEgressDomain`).
   - For `ScopeTargetIP`, DNS resolution in `EgressPlanner` uses `internal/dns.Resolver` (`singleflight` coalescing + bounded LRU TTL cache with negative NXDOMAIN caching via `WithNegativeTTL`).
   - `EgressPlanner` samples `K` candidate proxies from `ProxyPool.SampleCandidates` (backed by a local atomic snapshot cache), ranks them non-mutatingly via `PacingPeeker.PeekPacing` when supported, and commits `RateLimiter.ReservePacing` (atomic dry-run batch GCRA) on the chosen candidate without coupling `ProxyPool` to `RateLimiter`.
   - If all candidates require pacing delay beyond `MaxInlineWait` or slots are saturated, the lease is deferred via `Frontier.NackBatch` with `NackDefer` (preserving `Lease.Failures` — **Invariant 3**). `WithMaxThrottleDefers` bounds consecutive pacing/saturation deferrals per request so permanently throttled work does not loop forever.
4. **Scoped Download, Post-`Validator` Observe Ordering & Soft-Block Handling**:
   - `RateLimiter.AcquireSlot` acquires a TTL-leased concurrency slot wrapping **only** `Downloader.Download` (**Invariant 1**), and releases it immediately via `defer` when `Download` returns.
   - `Downloader` executes the middleware `Chain` (e.g., `IdentityMiddleware`, `ConditionalFetchMiddleware`, `ResponseClassifierMiddleware`, `AllowedHostsMiddleware`, `BreakerMiddleware`, response cache) on a `Request.CloneForAttempt()` copy (immutable `Body` shared; `Headers` and `RawMeta` deep-copied).
   - **Local Short-Circuit Isolation**: Local middleware short-circuits that never hit the network (such as `ErrHostCoolingDown` from `BreakerMiddleware`) do **not** poison `EgressPlanner.ObserveOutcome`, `ProxyPool.Report`, `AccountPool.Report`, or `SessionPool.RecordOutcome`, do **not** trigger `FallbackDownloader` cascades, release `CrawlBudget.MaxRequests` claims, fail fast in `Client`, and defer via `NackDefer` + `CooldownBucket` in `Engine` (**Invariant 3**).
   - **Policy & Closed Error Isolation**: Policy rejections (`ErrBlockedAddress`, `ErrHostNotAllowed`, `ErrDisallowedContentType`, `ErrRobotsDisallowed`) and closed-component sentinels (`ErrDownloaderClosed`, `ErrClientClosed`, `ErrEngineClosed`, etc.) are classified as non-fallback / non-retryable (`IsNonFallbackError`), failing fast without triggering `FallbackDownloader` cascades, retry loops, or egress pool failure penalties.
   - **Post-`Validator` `EgressPlanner.ObserveOutcome` Ordering & `*SoftBlockError`**: After the concurrency slot is released, `Validator.Validate` runs **before** `EgressPlanner.ObserveOutcome`, `AccountPool.Report`, and `SessionPool.RecordOutcome`. When a `Validator` or `ResponseClassifierMiddleware` returns `*SoftBlockError` (`SoftBlock(reason, opts...)`, e.g., an HTTP 200 WAF challenge page), `ObserveOutcome` sets `SoftBlock: true` so `ProxyPool` penalizes EWMA/cooldown and `RateLimiter` (both `MemoryRateLimiter` and `ext/redis.RateLimiter`) applies AIMD backoff and TAT pushback instead of rewarding burned proxies. `*SoftBlockError` unwraps to `*RetryError` (retryable and eligible for `FallbackDownloader` escalation, never a local policy rejection).
   - **`SessionPool` Retirement & `SessionEvictor`**: `SessionPool.RecordOutcome` retires active sessions on `*SoftBlockError` (when `RetireSession` is true, the default), HTTP `401`/`403`, or when `MaxErrors` (default `3`), `MaxUses`, or `TTL` (default `30m`) is reached, and invokes `SessionEvictor.EvictSession(sessionID)` outside the pool mutex across registered evictors (`HTTPDownloader`, `FallbackDownloader`, `ProfilePicker`, and `ext/tls.Downloader`).
5. **Parsing, Incremental Delta & `CrawlBudget`**:
   - `Router.Lookup(req.Handler)` dispatches validated responses to `HandlerFunc(ctx, scope, resp)`.
   - Inside the handler, `Scope` collects child requests (`EmitRequest`), typed items (`EmitItem[T]` / `EmitUpdateItem[T]`), synchronous sub-fetches (`Fetch`), and post-commit hooks (`AfterItems`, `AfterRequests`). Panics in user callbacks/hooks/pipelines are recovered so `CommitBarrier` never deadlocks shutdown.
   - `WithCrawlBudget(CrawlBudget{MaxRequests, MaxItems, MaxDuration})` enforces production stop budgets at full concurrency by triggering Phase 1 graceful shutdown (`Engine.Stop`) once any configured threshold is reached, draining in-flight work under `ShutdownTimeout` while leaving unpopped `Frontier` URLs and `Filter` state intact for seamless resume (**Invariant 6**).
6. **CommitBarrier & Post-Ack Deduplication**:
   - `CommitBarrier` tracks a reference count across all emitted items (flushed asynchronously in columnar batches by `ItemBuffer` -> `Pipeline.WriteBatch`, optionally wrapped by `DeltaPipeline`) and child requests (`Frontier.PushBatch`).
   - Only after all emitted items and child requests for a lease are durably committed does `CommitBarrier` invoke `Frontier.AckBatch` (verifying `Lease.Token` atomically — **Invariant 2**).
   - **Only after `Frontier.AckBatch` succeeds** does the engine invoke `Filter.AddBatch` (when a `Filter` is configured) with the request's `fp1:` fingerprint (**Invariant 4**, ADR-06).
   - Finally, `EventListener.OnTaskEvent` emits `TaskCommitted` (or `TaskDeadLettered` on terminal failure).

---

## 3. Module Boundaries (`go.work` & Standalone Verification Modules)

```mermaid
graph TD
    Root["github.com/ShellMonster/anansi-spider/anansi (package anansi, ZERO external deps)"]
    Redis["ext/redis"]
    SQL["ext/sql"]
    Rod["ext/rod"]
    TLS["ext/tls"]
    Selector["ext/selector"]
    Mongo["ext/mongo"]
    E2E["e2e/ (standalone go.mod, out-of-go.work)"]
    Bench["benchmarks/ (standalone go.mod, out-of-go.work)"]

    Redis --> Root
    SQL --> Root
    Rod --> Root
    TLS --> Root
    Selector --> Root
    Mongo --> Root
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

- **Root (`package anansi` in `anansi/`)**: Pure Go 1.27 stdlib only (zero `require` entries in `go.mod`, documented via `anansi/doc.go`). Defines all SPI interfaces, domain types, shared SSOT security/protocol/rate-limit/cache primitives, `Router`, `Scope`, `WireEnvelope`, core `Engine` (with `Pause`/`Resume`, `WithCheckpointDir`, `WithMaxDepth`/`WithDepthPriority`, `WithCrawlBudget`, opt-in `RobotsGuard`), `CommitBarrier`, `EgressPlanner` (`ObserveOutcome`), `SessionPool` (`SessionEvictor`), `*SoftBlockError` & `ResponseClassifierMiddleware`, standalone `Client` (`http.RoundTripper`), `FallbackDownloader`, `SafeDialer`, `HostBreaker` (+ `CooldownStore`), `AllowedHostsMiddleware`, `IdentityMiddleware`/`BrowserProfile`, streaming `ParseSitemap`/`ParseFeed`, incremental delta crawling (`FreshnessStore`, `ConditionalFetchMiddleware`, `DeltaPipeline`), lock-free 32-bucket latency histograms, read-only `NewAdminHandler`, `HealthMonitor` & `Notifier`, rotated/gzipped `CSVPipeline`/`JSONLPipeline`, `ConsolePipeline`, streaming `BlobStore`/`FSBlobStore`, in-memory backends, and tuned stdlib `net/http` `HTTPDownloader`. Also houses zero-dep `internal/*` helpers (`barrier`, `buffer`, `dns`, `pool`, `ringcache`, `schema`, `strutil`), `testkit/` (conformance/chaos/fault/leak suite + SSOT-scrubbed VCR cassettes), and `cmd/anansi/` (CLI: `replay` & `inspect`).
- **`ext/redis`**: Redis Cluster-compatible distributed `Frontier`, dual-mode `BloomFilter`, sliding-window `ExpireFilter`, atomic GCRA + TTL-slot `RateLimiter` (with SoftBlock AIMD parity), `ProxyPool`, Lua-fenced `AccountPool`, `DistributedLock`, `DeadLetterSink`, `ResponseCache`, `RedisPolicyProvider`, `FreshnessStore`, `RobotsStore`, and `StreamPipeline`.
- **`ext/sql`**: PostgreSQL (`pgx/v5`) and MySQL columnar `Pipeline` (`PostgresPipeline`, `MySQLPipeline`), SQL-backed Control Plane stores (`PostgresTaskStore`, `MySQLTaskStore`, `PostgresBatchStore`, `MySQLBatchStore`), session-scoped `MySQLDistributedLock`, and schema migration helpers (`migrations.go`).
- **`ext/rod`**: Pooled headless Chromium `RenderDownloader` with fresh per-attempt incognito `BrowserContext` isolation, same-origin sensitive header injection, localhost `ssrfGuardProxy`, WireEnvelope `RenderSpec` (wait selectors, declarative actions, bounded XHR capture, screenshots), and ephemeral incognito `StorageState`.
- **`ext/tls`**: Single-engine `bogdanfinn/tls-client` browser TLS/HTTP2/HTTP3 `Downloader` with `CustomFingerprint` (`JA3` + `AkamaiH2`), `SafeDialer` SSRF parity, `ChromiumSecCHUA` alignment, `EvictSession` (`SessionEvictor`) cookie/client-pool retirement, and `IsTLSHandshakeError` predicate for `anansi.FallbackDownloader`.
- **`ext/selector`**: Multi-charset (`gbk`/`gb18030`/`big5`/`shift_jis`/`utf-8`) lazy HTML/CSS (`goquery`), XPath (`htmlquery`), JSON (`gjson`), Regex, zero-new-dep structured extraction (`JSONLD()`, `MetaMap()`), byte-bounded GFM `Markdown()`, and WHATWG-compliant bounded absolute link extraction over `*anansi.Response`, reusing `internal/ringcache` for bounded CSS/Regex caches and `internal/strutil` for UTF-8/ASCII helpers.
- **`ext/mongo`**: MongoDB v2 chunked `BulkWrite` columnar `MongoPipeline` with idempotent `ConflictUpsert` / `ConflictIgnore` defaults and cycle-safe `bson:",inline"` traversal.
- **Standalone out-of-`go.work` verification modules (`e2e/`, `benchmarks/`)**: Each carries its own `go.mod` outside `go.work` so cross-module adversarial/integration tests (`e2e/`) and multi-scale crawl/micro benchmarks plus chaos soak testing (`benchmarks/`, `benchmarks/soak`) can import `anansi`, `testkit/`, and all `ext/*` modules together without polluting workspace dependency graphs. `anansi/arch_guard_test.go` enforces strict unidirectional `ext/* -> root` boundaries across the 7 workspace modules while exempting `e2e/` and `benchmarks/`.

---

## 4. Redis Key & Lua Schema (`ext/redis`)

All spider namespace segments pass through `normalizeSpider`, which losslessly escapes `%`, `{`, and `}` (`%25`, `%7B`, `%7D`) so user-supplied spider names can never truncate Redis Cluster hash tags `{anansi:<spider>:...}` or collapse cluster shards.

### 4.1 Mercator Frontier & Shard Hash Tags (ADR-02)
Every Mercator Frontier key is routed to shard `s = fnv64a(bucketKey) % Shards` and shares the Redis Cluster Hash Tag `tag = {anansi:<spider>:s<shard>}` so multi-key Lua scripts execute atomically on one slot:

| Key Pattern | Type | Purpose |
| --- | --- | --- |
| `{tag}:frontier:schedule` | ZSET | Member = `bucketKey`, Score = earliest ready epoch ms (supports bucket cooldowns) |
| `{tag}:bucket:<bucketKey>:ready` | ZSET | Score = `0`; lexicographically ordered member `<16-hex-priority>:<16-digit-enq_seq>:<reqID>` (lossless 64-bit signed priority ordering without IEEE-754 53-bit truncation) |
| `{tag}:inflight` | ZSET | Member = `reqID`, Score = `leaseExpiryEpochMs` |
| `{tag}:payload` | HASH | Field = `reqID`, Value = `WireEnvelope` JSON (transparently gzip-compressed at `>= 4 KiB` with `64 MiB` hard cap; write-once unless explicitly rewritten on retry) |
| `{tag}:meta` | HASH | Field = `reqID`, Value = pipe-delimited `token\|deliveries\|failures\|prioKey\|fp\|bucket` |
| `{tag}:active_fp` | HASH | Field = `fp1:...`, Value = reference count for active in-queue/in-flight deduplication |
| `{tag}:delayed` | ZSET | Member = `reqID`, Score = `readyAtEpochMs` for backoff/deferred re-queues |
| `{tag}:bucket_cooldown` | HASH | Field = `bucketKey`, Value = `cooldownUntilEpochMs` |
| `{tag}:token_seq` | STRING | Monotonic per-shard fencing token counter |
| `{tag}:enq_seq` | STRING | Monotonic per-shard FIFO enqueue sequence counter |

**Frontier Operations (embedded `ext/redis/lua/frontier_*.lua` via `EVALSHA`)**:
- **`PushBatch` / `CountingFrontier.PushBatchWithCount`**: Atomically deduplicates by `reqID` (`:meta`) and active `fp` (`:active_fp`), increments `:active_fp`, writes `:payload`/`:meta`, pushes into `:bucket:<bucket>:ready`, schedules the bucket in `:frontier:schedule`, and returns exact newly enqueued count.
- **`PopBatch`**: Reclaims expired `:inflight` entries (score <= `now`), promotes due `:delayed` requests, pops from ready buckets in `:frontier:schedule`, mints a fresh fencing `token` from `:token_seq`, increments `deliveries`, and returns payloads in one atomic round-trip. Corrupt payloads are quarantined (`ErrCorruptPayload`, optionally persisted to `DeadLetterSink`); newer wire versions are deferred (`ErrUnsupportedWireVersion`) without burning failures.
- **`ExtendBatch`**: Verifies `Lease.Token` atomically in `:meta` before extending `:inflight` expiry monotonically (`ErrLeaseLost` on mismatch — **Invariant 2**).
- **`AckBatch`**: Verifies `Lease.Token`, deletes `reqID` from `:inflight`, `:payload`, `:meta`, and decrements/removes `:active_fp`.
- **`NackBatch`**: Verifies `Lease.Token`: `NackDefer` re-queues without incrementing `failures` (**Invariant 3**); `NackRetry` increments `failures` (supporting cross-shard bucket moves via `frontier_move_in.lua`); `NackDeadLetter` atomically cleans up all shard entries.
- **`CooldownBucket`**: Updates `:bucket_cooldown` and `:frontier:schedule` monotonically in `O(log B)` without touching `:payload`.

### 4.2 Dual Redis BloomFilter (ADR-11) & `ExpireFilter`

| Key Pattern | Type | Purpose |
| --- | --- | --- |
| `{anansi:<spider>:dedup}:meta` | HASH | Pinned metadata: `backend` (`native` \| `redis_stack`), `version`, `shards`, `bits_per_shard`, `hash_k`, `expected_items`, `fp_rate`, `created_at` |
| `{anansi:<spider>:dedup}:bf:<shard>` | STRING | `BloomNative` 64 MiB-capped bitmap shard (`<= 536,870,912` bits) |
| `{anansi:<spider>:dedup}:bf:stack` | BF | Dedicated `BloomRedisStack` key isolated from `:bf:<shard>` to prevent `WRONGTYPE` collisions |
| `{anansi:<spider>:expire_dedup}:zset` | ZSET | Optional `ExpireFilter` sliding-window TTL deduplication (member = key, score = epoch ms) |

**Detect-Once & Pin Protocol**:
1. On startup, read `{anansi:<spider>:dedup}:meta`. If `backend` is already pinned, verify compatibility with `BloomConfig.Mode` and verify RedisBloom availability when pinned to `redis_stack` — **fail fast** on mismatch or absence (`ErrBloomBackendMismatch` / `ErrRedisBloomUnavailable`), never silently downgrading.
2. If unpinned, `BloomAuto` probes `COMMAND INFO BF.MADD` and atomically pins metadata via Lua `HSETNX` (`dedup_bloom_pin_meta.lua`) **before** calling `BF.RESERVE` with the pinned `(fp_rate, expected_items)` so concurrent workers cannot race into default-capacity=100 filters or orphan keys.

### 4.3 Two-Phase Rate Limiter (ADR-03)

All GCRA and slot keys for a spider share a **single** Cluster hash tag `{anansi:<spider>:rl}` so multi-constraint atomic Lua evaluations across `ScopeGlobal`, `ScopeDomain`, `ScopeTargetIP`, `ScopeAccountDomain`, `ScopeEgressIP`, and `ScopeEgressDomain` execute on one slot without `CROSSSLOT` errors:

| Key Pattern | Type | Purpose |
| --- | --- | --- |
| `{anansi:<spider>:rl}:gcra:<scope>:<key>` | HASH | Microsecond GCRA `tat`, AIMD dynamic `rate`, monotonic `PEXPIRE` |
| `{anansi:<spider>:rl}:slots:<scope>:<key>` | ZSET | Member = `slotLeaseID` (UUIDv7), Score = `expiryEpochMs` |

- **Phase 1 — `PeekPacing` & `ReservePacing` (`PacingPeeker` + Dry-Run Atomic Batch GCRA)**: `PeekPacing` evaluates wait times without mutating any TATs for Power-of-K proxy ranking. `ReservePacing` evaluates all constraints first and commits updated TATs **only** if every constraint fits within `MaxInlineWait`.
- **Phase 2 — `AcquireSlot` (TTL-Leased Concurrency ZSET)**: Atomically runs `ZREMRANGEBYSCORE` to evict expired slots, checks `ZCARD < MaxConcurrency` across **all** keys, and inserts `slotLeaseID` with monotonic `PEXPIRE`; returns `*EgressSaturatedError{RetryAfter}` on saturation without holding partial slots.
- **Feedback — `Observe`**: Atomically applies AIMD (bounded via `RateRule.EffectiveAdaptiveBounds`) and `Retry-After` / `CooldownWindow` TAT pushback. `ratelimit_observe.lua` enforces **SoftBlock AIMD parity**: `feedback.SoftBlock` or `anansi.IsSoftBlock(feedback.Err)` sets `throttled = 1` and forces `healthy = 0` so HTTP 200 soft-blocks trigger multiplicative rate reduction (`beta`) and TAT pushback identically to `429`/`503`.

### 4.4 ProxyPool & EgressPlanner (ADR-04)

| Key Pattern | Type | Purpose |
| --- | --- | --- |
| `{anansi:<spider>:proxy}:pool` | HASH | Field = credential-free `proxyID` (`anansi.DeriveProxyID`), Value = JSON `ProxyEndpoint` |
| `{anansi:<spider>:proxy}:meta` | HASH | Field = `proxyID`, Value = `failCount\|globalScore\|globalCooldownUntilMs` |
| `{anansi:<spider>:proxy}:host_cd` | HASH | Field = `<len(proxyID)>:<proxyID>:<host>`, Value = per-host cooldown expiry epoch ms |
| `{anansi:<spider>:proxy}:host_score` | HASH | Field = `<len(proxyID)>:<proxyID>:<host>`, Value = per-host EWMA health score |

- **Local Snapshot Cache & Optional API Refresher**: `ProxyPool` maintains an atomic copy-on-write in-memory snapshot so `SampleCandidates` performs zero Redis RTTs on the hot path, while an optional leader-locked (`DistributedLock`) HTTP API refresher refreshes proxies under a bounded `io.LimitReader` cap.
- **Zero Coupling**: `ProxyPool` and `RateLimiter` never reference each other; `EgressPlanner` unidirectionally samples `K` candidates, resolves `RateConstraint`s via `PolicyProvider`, ranks via `PeekPacing`, and reserves via `ReservePacing`.

### 4.5 Additional Redis Subsystems & Embedded Lua Scripts

| Subsystem | Key Pattern(s) | Summary |
| --- | --- | --- |
| **`AccountPool`** | `{anansi:<spider>:accounts}:{data,config,state,host_cd,ids,seq}` | Single-slot Lua state machine enforcing exclusive TTL leasing with monotonic fencing tokens, LRU/fair acquisition (`:ids` ZSET), daily quotas with calendar-day rollover, `UseInterval`+`UseJitter` pacing, DST-aware daytime/overnight `WorkHours` wait tables, monotonic global/per-host cooldowns, permanent bans, and lock-free `ReloginFunc` execution. |
| **`DistributedLock`** | `{anansi:<spider>:lock}:<key>` | `SET NX PX` with UUIDv7 fencing token verified atomically in Lua (`lock_renew.lua` with monotonic TTL via `_common.lua` `pexpire_monotonic`, `lock_release.lua`; `ErrLeaseLost` on mismatch), plus background `StartWatchdog` renewal (`ttl/3`). |
| **`DeadLetterSink`** | `{anansi:<spider>:dlq}:stream` | Redis Stream (field `w`) storing `WireEnvelope`-encoded `DeadLetterRecord`s with transparent 4 KiB gzip, 64 MiB cap, optional exact `MaxLen` trimming, and poison-pill-resilient `ReadBatch`. |
| **`ResponseCache`** | `{anansi:<spider>:cache}:<key>` | TTL-bounded Redis STRING cache keyed by `anansi.ResponseCacheKey`, storing `WireEnvelope`-encoded HTTP responses (4 KiB gzip + 64 MiB cap) as an `anansi.Middleware` with non-bypassable auth/`Set-Cookie`/`BodyStream` guards (opt-in `WithCacheAuthenticated(bool)`, default `false`; shared `anansi.IsCacheableRequest`/`anansi.IsCacheableResponse`). |
| **`RedisPolicyProvider`** | `{anansi:<spider>:policy}:rules` (HASH) & `{anansi:<spider>:policy}:reload` (Pub/Sub) | Hot-reloads `RateRule` snapshots (`default`, `global`, `target_ip`, `account_domain`, `egress_ip`, `egress_domain`, `domain:<p>`, `prefix:<p>`) into a lock-free `atomic.Pointer[anansi.PolicyRegistry]`, with optional fallback polling. |
| **`FreshnessStore`** | `{anansi:<spider>:freshness}:<sha256(key)>` (STRING) | Distributed `anansi.FreshnessStore` storing `WireEnvelope`-encoded `FreshnessEntry` payloads (`ETag`, `LastModified`, `ContentHash`, `UpdatedAt`) with optional millisecond `PX` expiration (`ttl > 0`), custom prefix override (`WithFreshnessKeyPrefix`), and non-owning `Close`. |
| **`RobotsStore`** | `{anansi:<spider>:robots}:<sha256(canonicalOrigin)>` (STRING) | Distributed `anansi.RobotsStore` storing `WireEnvelope`-encoded `RobotsCacheEntry` payloads with `<= 512 KiB` body cap (`WithRobotsMaxBodyBytes`), origin canonicalization (`anansi.CanonicalOrigin`), optional `WithRobotsKeyPrefix`, and fail-closed `ErrClosed` after non-owning `Close`. |
| **`StreamPipeline`** | `{anansi:<spider>:items}:<tableName>` (STREAM) | Columnar `anansi.Pipeline` emitting `WireEnvelope`-encoded `StreamRecord` rows (`table`, `op`, field `w`) via pipelined chunked `XADD` (default chunk size `256`) and approximate `MAXLEN ~ 100,000` trimming (`WithStreamKey`, `WithStreamMaxLen`, `WithStreamChunkSize`), avoiding `[]map[string]any` (ADR-07). |

**Embedded Lua & Shared Preambles**: Multi-key Redis scripts live in `ext/redis/lua/*.lua`, embedded via `//go:embed lua/*.lua lua/_common.lua lua/_account_state.lua` in `ext/redis/scripts.go` and executed through `go-redis` `EVALSHA` auto-caching. Per the SSOT rule, shared intra-module Lua helpers — `_common.lua` (`pexpire_monotonic`, `pexpire_monotonic_if_finite`) and `_account_state.lua` (12-field `:state` codec & relogin backoff) — are prepended at script load time (including `lock_renew.lua`, rate-limit, expire-dedup, frontier-extend, and account scripts) rather than copy-pasted across scripts.

---

## 5. SQL Columnar Batching (`ext/sql`, ADR-07 & Invariant 5)

Traditional `[]map[string]any` pipelines allocate heavily per row and force runtime map iteration. Anansi uses columnar `ItemBatch`:

1. **Table Resolution**: Structs implement `TableNamer` (`TableName() string`) or derive table names via compiled metadata.
2. **Compiled Schema Extractor**: `internal/schema` maintains a `sync.Map` keyed by `reflect.Type` (`// per-type:`) that compiles struct field offsets, `anansi:"..."` column tags, and unique keys **once per concrete type** (zero `reflect.MethodByName`, minimal reflection on the hot path).
3. **Columnar Buffering**: `ItemBuffer` appends extracted column values into `ItemBatch.Values[colIdx]` slices (`len(Values) == len(Columns)`, each slice length == `RowCount`) and appends the original item into `RawItems` for custom non-SQL pipelines.
4. **PostgreSQL (`pgx/v5`)**: Encodes each scalar column via generic `encodePGNullableSlice` (single-pass optimistic `[]T` fast path upgrading lazily to `[]*T` only on SQL `NULL`s) and sends one typed array per column via `UNNEST($1::text[], $2::bigint[], ...)` with intra-chunk unique-key deduplication and `INSERT INTO <table> (...) SELECT * FROM UNNEST(...) ON CONFLICT (<unique_keys>) DO UPDATE SET ...` (or `DO NOTHING` for ignore mode).
5. **MySQL**: Builds chunked parameterized multi-row statements respecting `max_allowed_packet` and placeholder limits (`65535`), with intra-chunk key deduplication, deadlock backoff retry, and `INSERT INTO <table> (...) VALUES (...), (...) ON DUPLICATE KEY UPDATE ...` (or `INSERT IGNORE`).
6. **Idempotency Default**: Built-in DB pipelines (`ext/sql`, `ext/mongo`) default to idempotent Upsert/Ignore (**Invariant 5**) so at-least-once delivery after crashes never duplicates rows.

---

## 6. Headless Browser Pool (`ext/rod`)

When `Request.Render == true`, the engine routes the `Attempt` to `ext/rod.RenderDownloader`:
- **Bounded Chromium Process Pool (`browserPool`)**: Reuses a bounded pool of managed headless Chromium processes (with OS process-group teardown on `Close()` so no orphan Chromium processes survive) and recycles unhealthy or dead browsers automatically.
- **Fresh Per-Attempt Incognito `BrowserContext`**: Every `Download` call creates and tears down its own fresh incognito `BrowserContext` and `Page`, guaranteeing zero cookie, storage, header, or proxy leakage between concurrent or sequential requests.
- **Same-Origin Sensitive Header Isolation**: Standard and custom auth/session/token headers (including `Account.Headers` identified via `anansi.AccountHeaderKeys` + `anansi.IsSensitiveAuthHeader`) are stripped from browser-wide `Network.setExtraHTTPHeaders` and injected **same-origin only** (matched via `anansi.CanonicalOrigin`), preventing cross-origin subresource or redirect credential leaks.
- **Localhost `ssrfGuardProxy` Containment**: When `SafeDialer` is enabled, each `BrowserContext` routes all traffic through an in-process localhost forward proxy (`ProxyBypassList: "<-loopback>"`) backed by `anansi.SafeDialer`, with non-proxied WebRTC UDP disabled and popup blocking preserved so popups, iframes, Workers, WebSockets, and DNS rebinding cannot bypass SSRF guards.
- **Download Denial & Crash Fast-Fail**: Browser file downloads are explicitly denied via CDP `Browser.setDownloadBehavior(deny)`. CDP crash events (`Inspector.targetCrashed`, `Target.targetCrashed`, `Target.detachedFromTarget`) cancel in-flight navigation/wait immediately and surface `ErrPageCrashed` instead of hanging until timeout.
- **Resource & Slot Discipline**: Supports blocking static assets (images/fonts/media), `Request.RenderWait` settling, and bounded HTML extraction (`MaxBodyBytes` with UTF-8-safe truncation); concurrency slots (`AcquireSlot`) wrap `Download` cleanly (**Invariant 1**).
- **WireEnvelope `RenderSpec`, Bounded XHR Capture & Screenshots**: `WithRenderSpec(RenderSpec)` stores a JSON/`WireEnvelope`-serializable `RenderSpec` under `RenderSpecMetaKey` (`_anansi_rod_render_spec`) so interactive rendering works across local and distributed Redis Frontiers. Supports post-navigation `WaitSelector`, up to `DefaultMaxRenderActions` (`32`) sequential `RenderAction`s (`ActionClick`, `ActionFill`, `ActionScroll`, `ActionWait`, `ActionEval`), bounded XHR/Fetch interception (`CaptureXHRPatterns`, default `32` captures / `1 MiB` per body, hard-capped at `256` captures / `16 MiB`, accessed via `CapturedXHRs(resp)`), PNG/JPEG screenshots (`CaptureScreenshot`, accessed via `Screenshot(resp)`), and `CaptureStorageState` (`ExportedStorageState(resp)`). Captured artifacts are stored attempt-locally under `RenderArtifactsMetaKey` (`Artifacts(resp)`) without mutating the caller's original `Request`.
- **Ephemeral Incognito `StorageState` & Cache Isolation**: `WithStorageState(StorageState)` (`StorageStateMetaKey`) injects bounded per-attempt cookies (max `512`) and exact same-origin `LocalStorage` entries (max `1,024`; `ErrStorageStateOriginMismatch` on origin mismatch) into the isolated incognito `BrowserContext` without touching shared on-disk Chrome profiles. Whenever cookies or `LocalStorage` are present and no explicit `SessionIDMetaKey` is set, `WithStorageState` stamps a deterministic `"rod-storage:<sha256[:32]>"` `SessionIDMetaKey` so response caches bypass unauthenticated caching and isolate per-state keys.

---

## 7. Control Plane vs. Data Plane: Task & Batch State Machine (ADR-09)

Control Plane (`TaskCoordinator`, `BatchCoordinator`) is strictly decoupled from Data Plane (`Engine`). The Data Plane only emits `TaskEvent` notifications (`TaskCommitted`, `TaskDeadLettered`) to an `EventListener`.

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

- **Crash Recovery & Lease Extension (`lease_until`)**: Workers reclaim expired `TaskRunning` rows via `TaskStore.ReclaimExpired(ctx, spider, now)`. Stores implementing the optional `TaskLeaseExtender` SPI (`ExtendClaimed`) renew active claimed task leases while their requests remain queued or in-flight in the Frontier.
- **1:N `SeedBuilder` Fan-Out Tracking (`TaskChildTracker`)**: When a single `SeedTask` expands into `N` child requests, `TaskCoordinator` stamps `_anansi_task_fanout` (`TaskEvent.TotalChildren`) and coordinates distributed countdown completion via the optional `TaskChildTracker` SPI (`InitTaskChildren`, `RecordTaskChildEvent`), ensuring multi-node workers settle a task only after all `N` child requests finish.
- **Batch Fencing, Upstream Gating & Progress (`BatchCoordinator`)**:
  - Uses `DistributedLock` + CAS-fenced `BatchStore.AdvanceBatch(ctx, spider, prevVersion)` so only one leader advances `batch_version` and stale workers cannot corrupt counters.
  - Optional `DependencyChecker` (`DependenciesDone(ctx)`) gates batch finalization/advancement until upstream crawlers finish.
  - `BatchCoordinator.Progress()` exposes `BatchProgress` (`TotalTasks`, `DoneTasks`, `FailedTasks`, `RemainingTasks`, rolling `ThroughputPerSec`, and `ETA`).
- **Distributed Locks (`ext/redis.DistributedLock` & `ext/sql.MySQLDistributedLock`)**:
  - `ext/redis.DistributedLock` uses Redis `SET NX PX` + Lua-verified fencing tokens and a `StartWatchdog` renewer.
  - `ext/sql.MySQLDistributedLock` provides a zero-Redis alternative using MySQL session-scoped `GET_LOCK` / `RELEASE_LOCK` on a pinned `*sql.Conn` per held lease, deterministic 64-byte SHA-256 lock-name hashing, background TTL expiry watching, `driver.ErrBadConn` tainted-connection eviction (forcing MySQL to drop abandoned session locks), and fail-closed `ErrLeaseLost` invalidation if `Renew` is canceled in flight.

---

## 8. Wire Serialization, Identity & Sessions (ADR-08)

- **Versioned `WireEnvelope` & Shared `encoding/json/v2` Options**: All durable request, account, dead-letter, cache, and policy payloads wrap serialized bytes in `WireEnvelope{Version: 1, Payload: ...}` using Go 1.27 stdlib `encoding/json/v2`. Every codec across root and `ext/*` shares `anansi.JSONMarshalOptions()` / `anansi.JSONUnmarshalOptions()` so `time.Duration` values round-trip consistently across wire envelopes and metadata.
- **Sortable IDs & Headers**: `Request.ID` defaults to RFC 9562 time-ordered `uuid.NewV7().String()` from Go 1.27 stdlib `uuid`; headers use native `net/http.Header` everywhere.
- **Canonical Fingerprint (`fp1:`) Fast Path**: `Request.Fingerprint()` produces `"fp1:" + hex(sha256(METHOD + "\n" + canonicalURL + "\n" + sha256(body)))` (lowercased scheme/host, stripped default ports/fragments, cleaned paths, sorted query parameters with a non-dropping raw fallback for malformed or high-param queries). Clean lowercase ASCII HTTP(S) URLs execute a zero-alloc `isCleanCanonicalHTTPURL` + stack-buffered SHA-256 fast path, and empty-body requests memoize their digest in a lock-free atomic `fpCache`.
- **Browser Identity & `ChromiumSecCHUA` Parity**: `IdentityMiddleware` stamps a coherent `*anansi.BrowserProfile` onto `Attempt.Profile` supporting `ModeDocument`, `ModeFetch`, and `ModeTransportOnly` (minimal `User-Agent` only, preserving caller-owned signed/API headers without browser navigation/Client-Hint stamping). Root exports `ChromiumSecCHUA` implementing Chromium's exact `user_agent_utils.cc` GREASE brand/version/6-way order permutation so root `IdentityMiddleware` and `ext/tls` stay 100% aligned.
- **End-to-End Logical Session Isolation (`SessionIDMetaKey`)**: `CallSessionID(id)` / `SessionIDMetaKey` (`RequestSessionID`) isolates cookie jars (keyed by account/session/proxy), `IdentityMiddleware` sticky browser profiles, and response-cache keys across logical sessions.

---

## 9. Two-Phase Graceful Shutdown (Invariant 6)

1. **Phase 1 (`fetchCtx` cancel)**: On `SIGINT`/`SIGTERM` or `Engine.Stop()`, cancel `fetchCtx`. Frontier pop loops, seed iterators, and new downloads stop immediately. In-flight downloads receive cancellation.
2. **Phase 2 (`drainCtx` with `ShutdownTimeout`)**: Derive `drainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)`. Active handlers finish parsing, `ItemBuffer` flushes remaining `ItemBatch` slices to `Pipeline`, `CommitBarrier` completes `Frontier.AckBatch` and opt-in `Filter.AddBatch`, and unstarted leases are cleanly deferred via `NackDefer`.

---

## 10. Performance Budget & Hot-Path Engineering (ADR-12)

| Hot Path | Design Choice | Budget / Goal |
| --- | --- | --- |
| Response body buffers | Tiered `sync.Pool` (`4KB`, `32KB`, `256KB`) with strict max-return cap (`<= 512KB`) | Near-zero GC churn on typical HTML/JSON pages |
| HTTP transport | Tuned `http.Transport` (`MaxIdleConnsPerHost`, `IdleConnTimeout`), `io.LimitReader`, pooled drain-before-close | > 95% TCP/TLS connection reuse |
| Fingerprinting | Clean-URL zero-alloc fast path + atomic `fpCache` | Zero heap allocs on repeated clean-URL calls |
| Struct -> Columnar extraction | Compiled `sync.Map` schema table per `reflect.Type` | 0 reflection lookups per row after warmup |
| Repetitive strings | `unique.Make` interning for bucket keys, hostnames, column names | Minimal heap retention for high-cardinality frontiers |
| In-memory maps | 64-shard `sync.RWMutex` striped maps | Linear scaling across GOMAXPROCS |
| Redis round-trips | `EVALSHA` batched Lua scripts + local `ProxyPool` snapshot cache | Amortized < 1 RTT per batch of N requests |
| SQL / Mongo writes | PG `pgx/v5` `UNNEST` Upsert; MySQL chunked multi-row Upsert; Mongo chunked `BulkWrite` | 10k+ rows/sec per pipeline worker |
| Regression guarding | `-benchmem` microbenchmarks & multi-scale crawl harness in `benchmarks/` | Tracked in CI/PR verification |

---

## 11. ADR & System Invariant Index

### ADRs
- **ADR-01**: `go.work` multi-module workspace; zero heavy external deps in root `anansi`.
- **ADR-02**: Mercator two-level bucketed `Frontier`; Redis hash-tag sharding `{anansi:<spider>:s<shard>}`.
- **ADR-03**: Two-phase rate limiting: dry-run atomic batch GCRA (`PeekPacing`/`ReservePacing`) + TTL-leased slot ZSET + AIMD/`Retry-After`.
- **ADR-04**: `ProxyPool` & `RateLimiter` zero coupling via `EgressPlanner` Power-of-K-Choices; `singleflight` + TTL/negative DNS cache.
- **ADR-05**: No `context.Context` in structs; explicit `ctx` + `*Scope`; Go 1.27 generic methods; `iter.Seq2[*Request, error]`.
- **ADR-06**: Ref-counted `CommitBarrier` for M:N delayed Ack; post-Ack BloomFilter writes only.
- **ADR-07**: Columnar `ItemBatch` + `RawItems` + `TableName() string` (no `[]map[string]any`).
- **ADR-08**: Versioned `WireEnvelope` + `encoding/json/v2` (`JSONMarshalOptions`/`JSONUnmarshalOptions`) + stdlib `uuid.NewV7()` + `http.Header` + `fp1:` fingerprint.
- **ADR-09**: Control Plane (`TaskCoordinator`/`BatchCoordinator`) strictly separated from Data Plane (`Engine`).
- **ADR-10**: Deterministic concurrency/time tests with `testing/synctest` + `-race`; integration tests behind `//go:build integration`.
- **ADR-11**: Dual Redis BloomFilter (`BloomAuto` Detect-Once & Pin, `BloomNative` 64 MiB-capped Lua, `BloomRedisStack` `BF.*` on `:bf:stack`); fail-fast on mismatch.
- **ADR-12**: Hot-path performance rules (`sync.Pool`, `sync.Map` schema, `unique.Make`, 64-shard maps, tuned HTTP, `EVALSHA`, PG `UNNEST`/MySQL chunked upsert, `-benchmem`).

### Six System Invariants
1. Concurrency slot wraps **only** `Downloader.Download`, never `Sleep`/`Parse`/`ItemBuffer`, and is TTL-leased in Redis.
2. Fencing Token checked atomically in Lua on `Ack`/`Nack`/`Extend`.
3. `NackDefer` never increments `Lease.Failures`.
4. BloomFilter written only after `Frontier.AckBatch` succeeds.
5. Built-in DB pipelines default to idempotent Upsert/Ignore.
6. Two-phase graceful shutdown (`fetchCtx` vs `context.WithoutCancel` `drainCtx` bounded by `ShutdownTimeout`).

---

## 12. Final v5 Architecture Additions, SSOT Boundaries & Verification

The Final v5 architecture solidifies the 7-module workspace (`root` + `ext/{redis,sql,rod,tls,selector,mongo}`) around strict SSOT ownership, defense-in-depth networking, and multi-tier verification:

- **SSOT Architecture Boundaries**: All cross-module security checks (`RedactURL`, `DeriveProxyID`, `SanitizeURLError`, `SameOrigin`, `CanonicalOrigin`, `IsSensitiveAuthHeader`, `AccountHeaderKeys`, `StripSensitiveRedirectHeaders`, `CheckResponseContentType`, `CheckAllowedHost`, `ValidateHTTPURL`, `ResolveSafeDialer`), protocol/rate-limit/cache primitives (`ChromiumSecCHUA`, `IsCacheableRequest`/`IsCacheableResponse`/`ResponseCacheKey`, `StricterRateRule`/`ValidateRateRule`/`EffectiveAdaptiveBounds`, `CanonicalHost`, `ResolveBucketKey`, `JSONMarshalOptions`/`JSONUnmarshalOptions`), and shared sentinel errors (`ErrPipelineClosed`, `ErrDownloaderClosed`, `ErrDisallowedContentType`, `ErrHostNotAllowed`, `ErrDeadLetterSinkClosed`, `ErrEngineClosed`, `ErrClientClosed`) live in a single canonical zero-dependency owner in root `package anansi` (or `internal/*`). Divergent implementations are allowed only across explicit ADR or physical backend boundaries (e.g., IDNA punycode in `ext/tls`, RAM `maphash` vs Redis FNV-1a Bloom, PG column-major vs MySQL row-major dedup).
- **Hardened `SafeDialer`, Cached Target-IP DNS & Policy Gating**: `SafeDialer` enforces TOCTOU-free IP-pinned dialing with RFC 8305 Happy Eyeballs racing (`WithHappyEyeballsDelay`), `%`-zone suffix rejection on non-IPv6 hostnames, `WithBlockedHostSuffixes` / `WithBlockPrivateHostSuffixes` pre-DNS blocking, and explicit `Host` override validation across direct dials, proxies, `TargetIP` overrides, and every 3xx redirect hop. For `ScopeTargetIP` rate limiting in `EgressPlanner`, `internal/dns.Resolver` provides `singleflight` coalescing and bounded LRU TTL caching with negative NXDOMAIN caching (`WithNegativeTTL`). `AllowedHostsMiddleware` (`CheckAllowedHost`) enforces exact/wildcard host allowlists (`ErrHostNotAllowed`), and `CheckResponseContentType` gates media types before body buffering while exempting bodyless `1xx`/`204`/`304` responses without `Content-Type`.
- **Rate-Limit Spacing, Circuit Breaking & Standalone `Client`**: `RateRule` supports randomized per-bucket spacing (`MinInterval`/`MaxInterval`), conservative rule merging (`StricterRateRule`), and clamped AIMD bounds (`EffectiveAdaptiveBounds`). `HostBreaker` (+ optional persistent `CooldownStore`) isolates WAF/anti-bot host cooldowns via `BreakerMiddleware`. `anansi.Client` (`http.RoundTripper`) provides requests-style outbound HTTP with `CallSessionID` isolation, `FallbackDownloader` composition, and Invariant 1 slot scoping.
- **Mechanical AST Architecture Guard (`anansi/arch_guard_test.go`)**: Pure-stdlib `go/ast` test suite executed automatically in `go test ./...` enforcing **8 rules**:
  1. Zero third-party `require` directives in root `go.mod` (ADR-01).
  2. Unidirectional `ext/* -> root` imports (zero root-to-ext or cross-ext imports; standalone `e2e/` and `benchmarks/` exempted).
  3. Zero `context.Context` struct fields (Go Ban #1, ADR-05).
  4. Zero `[]map[string]any` / `[]map[string]interface{}` types (Go Ban #2, ADR-07).
  5. Zero `reflect.MethodByName` calls (Go Ban #3, ADR-12).
  6. Explicit `// bounded:` or `// per-type:` justification on every package-level `sync.Map`.
  7. Strict `<= 500`-line production `.go` file cap across root and all `ext/*` modules (targeting `<= 400` lines for maintenance headroom).
  8. Zero `.go` files at the repository root (core package lives in `anansi/`).
- **Three-Tier Verification Architecture (`testkit/`, `e2e/`, `benchmarks/`)**:
  - `testkit/`: Shared conformance suites (Frontier, Filter, RateLimiter, ProxyPool, AccountPool, Downloader, Storage), deterministic `ChaosServer`, fault injectors, goroutine/FD leak checks, and SSOT-scrubbed `WireEnvelope` VCR cassettes (`OpenCassette` with `VCRReplayOnly`, `VCRRecord`, `VCRRecordMissing`, keyed by `fp1:` fingerprint, redacting URLs/auth headers via root SSOT primitives).
  - `e2e/`: Standalone cross-module E2E & adversarial suite verifying full stacks (`Engine`/`Client` + `ext/redis` + `ext/sql` + `ext/mongo` + `ext/tls` + `ext/rod` + `ext/selector`), multi-engine distributed crawls, redirects/SSRF, and browser crash/download hardening.
  - `benchmarks/`: Standalone multi-scale benchmark harness (`500`/`2k`/`10k` pages, `10k`–`1M` dedup, `-benchmem` hot-path microbenchmarks) plus `benchmarks/soak` (configurable chaos soak harness exercising `429`, WAF soft-blocks, slow drips, resets, redirects, and gzip while asserting bounded goroutine, `HeapInuse`, and open FD deltas).

---

## 13. Phase 1 & Phase 2 Capabilities (Waves 11–15)

- **Structured & Markdown Extraction (`ext/selector`)**: Zero-new-dep helpers reusing the lazily cached `golang.org/x/net/html` DOM tree: `Document.JSONLD()` extracts validated `<script type="application/ld+json">` blocks (bounded to `64` blocks, `2 MiB`/block, `4 MiB` total); `Document.MetaMap()` extracts `"title"`, safe base-resolved `"canonical"`, and lowercased `<meta name/property>` entries in one `<head>` pass (`512` entries, `16 KiB`/value); `Document.Markdown(opts...)` produces byte-bounded GFM Markdown (`DefaultMarkdownMaxBytes = 1 MiB`, hard cap `16 MiB`, depth-bounded, UTF-8 rune-safe truncation) stripping non-content tags and unsafe URL schemes (`javascript:`, `vbscript:`, `data:`), with `WithMarkdownMainContentOnly` / `WithMarkdownKeepChrome` and `WithMarkdownSkipSelectors`.
- **Incremental Delta Crawling**:
  - `ConditionalFetchMiddleware(store, opts...)` injects `If-None-Match` / `If-Modified-Since` headers on eligible `GET`/`HEAD` requests from a `FreshnessStore` (`MemoryFreshnessStore` or `ext/redis.FreshnessStore`), persists `200 OK` validators (default `24h` TTL), optionally converts `304 Not Modified` to `ErrDrop` (`WithConditionalDropNotModified`), enforces auth/`Set-Cookie` isolation via SSOT `IsCacheableRequest`/`IsCacheableResponse`/`ResponseCacheKey` (opt-in `WithConditionalAuthenticated`), and fails open on store errors.
  - `DeltaPipeline` (`NewDeltaPipeline(downstream, store, opts...)`) deduplicates intra-batch unique keys (last-write-wins), computes canonical type-tagged row content hashes (`"save:<sha256>"` over all columns / `"update:<sha256>"` over effective non-key update columns), writes only changed rows downstream, and persists updated hashes **strictly after** `downstream.WriteBatch` succeeds (default `7d` TTL, fail-open on store errors).
- **Resumable Single-Node Disk Checkpoints (`WithCheckpointDir`, `WithCheckpointInterval`)**: Periodically (default `30s`) and on shutdown persists `CheckpointSnapshot` (`CheckpointFormatVersion = 1`) as a `WireEnvelope` to `<dir>/checkpoint.json` via temp-file + `0700`/`0600` permissions + `fsync` + atomic rename (`SaveCheckpoint`/`LoadCheckpoint`, `64 MiB` read cap). Captures `CheckpointFrontier.ExportPending()` **before** `CheckpointFilter.ExportCheckpoints()` so concurrent `InFlight -> Ack -> Filter.AddBatch` transitions can appear in both (deduplicated on restore) and never be lost from either.
- **Day-2 Observability, File Pipelines & Streaming Blobs**:
  - **Pause-Aware Runtime & Lock-Free Histograms**: `Engine.Pause`/`Resume`/`Paused` cleanly suspend/resume Frontier popping while `HealthMonitor` suppresses false stagnation alerts during pauses and resets stagnation baselines on `Resume`. `RuntimeStats` tracks download latency via a lock-free, zero-allocation 32-bucket logarithmic atomic histogram (`1ms`..`60s` + `+Inf`, exposing `LatencyBucket` and P50/P95/P99 in `StatsSnapshot`).
  - **Read-Only `NewAdminHandler`**: Zero-dep `GET`/`HEAD`-only stdlib `http.Handler` serving `/healthz`, `/stats`, `/batch`, and Prometheus `/metrics` with optional constant-time Bearer auth (`WithAdminBearerToken`).
  - **Rotated/Gzipped Pipelines & `BlobStore`**: `CSVPipeline` (`WithCSVMaxFileBytes`, `WithCSVGzip`) and `JSONLPipeline` (`WithJSONLMaxFileBytes`, `WithJSONLGzip`) support size-based part rotation (re-writing CSV headers per part) and clean gzip trailer finalization. `BlobStore` / `FSBlobStore` provides O(1)-RAM content-addressed streaming persistence (`<dir>/<sha256[0:2]>/<sha256><safeExt>`, default `128 MiB` cap, 64-shard commit locks, `BlobMeta.Deduped`).
  - **CLI Inspection & Release Verification**: `cmd/anansi inspect` summarizes wire versions and status/error distributions for bounded (`64 MiB`) DLQ, checkpoint, and VCR files with `RedactURL`-scrubbed samples; `scripts/verify_release_tags.sh` (`<version>` or `--check-current`) verifies ADR-01 zero-dep root `go.mod`, synchronized `ext/*` pins, and standalone `GOWORK=off` `vet` + `test -race` in an isolated temporary copy.
