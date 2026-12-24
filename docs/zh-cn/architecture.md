# Anansi Spider — Final v5 架构设计参考

## 1. 设计理念与总览

Anansi Spider 是一款受 `feapder` 启发的高性能分布式 Go 1.27 网络爬虫框架，围绕严格的关注点分离、单一数据源（SSOT）安全/协议原语、零分配热路径、确定性并发测试与集群安全的分布式后端而构建。

核心架构支柱：
- **零依赖核心 SPI 与 SSOT 原语（`package anansi`）**：搭配 6 个独立扩展子模块（`ext/redis`、`ext/sql`、`ext/rod`、`ext/tls`、`ext/selector`、`ext/mongo`），通过 `go.work` 统一管理（ADR-01）。
- **Mercator 双层分桶 `Frontier`**：支持围栏令牌（Fencing Token）与 Redis Cluster Hash Tag 分片（ADR-02）。
- **两阶段限速**：结合原子演练（Dry-Run）批量 GCRA 节流（`PeekPacing` / `ReservePacing`）、TTL 租约并发槽以及 AIMD / `Retry-After` 自适应反馈（ADR-03）。
- **解耦出口调度**：`EgressPlanner` 通过 Power-of-K-Choices 单向编排 `ProxyPool` 与 `RateLimiter`，两者之间零耦合（ADR-04）。
- **基于 `CommitBarrier` 的 M:N 延迟确认**与 **Ack 后写入 BloomFilter**：从架构层面防止数据丢失或过早去重（ADR-06）。
- **列式 `ItemBatch` 管线**：彻底消除 `[]map[string]any` 内存分配（ADR-07）。
- **控制面 / 数据面分离**：将批次与任务生命周期管理同抓取执行彻底解耦（ADR-09）。

---

## 2. 端到端数据流

```mermaid
flowchart TB
    subgraph Scheduling ["1. 调度与出口规划"]
        Seed["Spider.Seed (iter.Seq2 / SeedURLs / SeedRequests)"]
        FilterCheck["按需启用 Filter.ContainsBatch"]
        Frontier["Frontier (Mercator 双层调度)"]
        Acct["可选 AccountPool.Acquire"]
        Egress["EgressPlanner (Power-of-K + PeekPacing)"]
        ProxyPool["ProxyPool (本地快照缓存)"]
        RateLimiter["RateLimiter (GCRA + TTL 并发槽)"]

        Seed --> FilterCheck
        FilterCheck --> Frontier
        Frontier -->|"PopBatch -> Lease"| Acct
        Acct --> Egress
        Egress --> ProxyPool
        Egress --> RateLimiter
        Egress -->|"节流或饱和时 NackDefer"| Frontier
    end

    subgraph Execution ["2. 下载与解析"]
        Downloader["中间件链 -> Downloader (HTTP / ext/tls / ext/rod)"]
        Validator["Validator 与 Router.Lookup"]
        Handler["HandlerFunc(ctx, *Scope, *Response)"]
        DLQ["DeadLetterSink + FailedHandler"]

        Downloader -->|"立即释放并发槽"| Validator
        Validator --> Handler
        Downloader -->|"策略拒绝 / 致命错误 / 达最大重试"| DLQ
    end

    subgraph Commit ["3. CommitBarrier 与 Ack 后处理"]
        ItemBuf["列式 ItemBuffer"]
        Pipeline["Pipeline (PG UNNEST / MySQL / Mongo / CSV / JSONL)"]
        Barrier["CommitBarrier (引用计数 M:N)"]
        BloomAdd["Filter.AddBatch"]
        Listener["EventListener -> 控制面"]

        ItemBuf -->|"刷盘 ItemBatch"| Pipeline
        Pipeline -->|"批次提交完成"| Barrier
        Barrier -->|"TaskCommitted / TaskDeadLettered"| Listener
    end

    Egress -->|"Attempt + 并发槽租约"| Downloader
    Downloader -->|"ErrHostCoolingDown: NackDefer + CooldownBucket"| Frontier
    Handler -->|"EmitRequest"| Barrier
    Handler -->|"EmitItem / EmitUpdateItem"| ItemBuf
    Barrier -->|"推送子请求"| Frontier
    Barrier -->|"AckBatch (围栏令牌)"| Frontier
    Frontier -->|"仅 Ack 后执行 (若配置 Filter)"| BloomAdd
```

### 请求生命周期
1. **种子生成、发现与按需历史去重**：
   - `Spider.Seed(ctx)` 通过拉模式 `iter.Seq2[*Request, error]` 产出请求（提供便捷辅助函数 `SeedURLs`、`SeedRequests`，以及纯标准库流式 XML 解析器 `ParseSitemap`/`SitemapRequests`——支持自动检测 `\x1f\x8b` gzip 压缩——和面向 RSS 2.0/Atom 1.0 的 `ParseFeed`，默认均限制在 `50 MiB` 以内）。
   - 种子请求默认深度为 `0`（`DepthMetaKey`/`RequestDepth`）；`Engine` 会自动为发射的子请求传播 `parentDepth + 1`。当配置 `WithMaxDepth` 时，超深度的种子与子请求会在发射/投种边界、进入 `Frontier.PushBatch` **之前**直接拒绝，绝不进入 `Frontier` 或 `Filter`。`WithDepthPriority(delta)` 按 `childDepth * delta` 调整子请求 `Priority`（正数为 BFS，负数为 DFS，因为数值越小的 `Priority` 越优先执行）。
   - 当 `Request.FilterRepeat == true` 时，在途/队列内活跃去重在 `Frontier.PushBatch` 内部执行。
   - 跨 Ack 历史 `Filter` 去重（入队前执行 `Filter.ContainsBatch`，Ack 后执行 `Filter.AddBatch`）为**显式按需开启**（默认关闭），通过 `WithMemoryDedup()`、`WithMemoryBloomDedup(...)` 或 `WithFilter(...)` 启用（遵循最后选项生效原则）。
2. **出队、暂停/恢复、Robots 合规治理与生命周期钩子**：
   - `Engine` 调用可选的 `LifecycleHooks`（`OnStart`、`OnEnd`），并通过 `Frontier.PopBatch` 批量拉取 `Lease`（包含 `ID`、`BucketKey`、`Token`、`Deliveries`、`Failures`、`Request`）。调用 `Engine.Pause()` 会暂停拉取新任务，同时让在途下载、解析、刷盘与 Ack 干净排空；`Engine.Resume()` 唤醒 Worker 并重置 `HealthMonitor` 停滞检测基准。
   - 可选的 `RequestModifier` 可在 robots/出口调度执行前审查或增强克隆后的尝试请求；`ExceptionHandler` 处理可重试/下载错误（在调用用户回调前先对不可变标识字段拍快照），`FailedHandler` 在写入死信前观测终态失败。
   - **按需启用的前置槽位 `RobotsGuard`（默认严格关闭）**：仅在通过 `WithRobotsGuard` 配置时启用（未配置时零 `/robots.txt` 网络流量），`Engine` 会在 `AccountPool.Acquire`、`SessionPool.Acquire`、`EgressPlanner.Plan` 与 `AcquireSlot` **之前**评估 RFC 9309 规则（`Scope.Fetch` 同样在获取槽位前执行校验）。`/robots.txt` 拉取经 `singleflight` 合并去重，响应体截断上限为 `500 KiB`（RFC 9309 §2.5）并按行边界截断，缓存于 `RobotsStore`（默认有界 4,096 源站容量的 `MemoryRobotsStore` 或 `ext/redis.RobotsStore`，TTL 1 小时），默认故障放行（`WithRobotsFailOpen(true)`）但对 `ErrBlockedAddress` 始终故障拒绝，并支持通过 `WithRobotsRespectCrawlDelay` 在槽位前落实 `Crawl-delay`。被禁止的 URL 返回 `ErrRobotsDisallowed`，既不消耗重试预算，也不污染出口池评分。
3. **账号租约、`SessionPool` 与出口规划**：
   - 配置 `AccountPool` 时，`Engine` 为目标主机申请独占的 TTL 有界 `AccountLease`，并在尝试请求上写入 `AccountIDMetaKey` 与 `AccountHeaderKeys`（在验证完成后释放与上报）。
   - 配置 `SessionPool`（`WithSessionPool` / `WithClientSessionPool`）时，`Engine` / `Client` 获取主机作用域的粘性逻辑会话（`SessionIDMetaKey`），在出口规划前将其首选粘性代理 ID 传入 `EgressPlanner.Plan`（同时存在时账号代理亲和度优先于会话亲和度），并在首次使用时通过 `BindProxy` 绑定选中的代理。
   - `ResolveBucketKey` / `PolicyProvider.ResolveBucket` 将每条请求映射至规范分桶键；`ResolveConstraints` 生成跨作用域的有序 `[]RateConstraint`（`ScopeGlobal`、`ScopeDomain`、`ScopeTargetIP`、`ScopeAccountDomain`、`ScopeEgressIP`、`ScopeEgressDomain`）。
   - 对于 `ScopeTargetIP`，`EgressPlanner` 中的 DNS 解析使用 `internal/dns.Resolver`（`singleflight` 合并 + 有界 LRU TTL 缓存，支持通过 `WithNegativeTTL` 进行 NXDOMAIN 负缓存）。
   - `EgressPlanner` 通过 `ProxyPool.SampleCandidates`（由本地原子快照缓存支撑）采样 `K` 个候选代理；若限速器支持 `PacingPeeker.PeekPacing`，则以无副作用方式对候选进行排序，随后在选定候选上提交 `RateLimiter.ReservePacing`（原子演练批量 GCRA），全程保持 `ProxyPool` 与 `RateLimiter` 零耦合。
   - 若所有候选所需节流等待时间超过 `MaxInlineWait` 或并发槽已饱和，则通过 `Frontier.NackBatch` 以 `NackDefer` 延迟重入队（保留 `Lease.Failures` —— **不变量 3**）。`WithMaxThrottleDefers` 限制单条请求的连续节流/饱和延迟次数，防止永久限流任务无限空转。
4. **作用域下载、后置 `Validator` 观测顺序与软封禁处理**：
   - `RateLimiter.AcquireSlot` 获取 TTL 租约并发槽，**仅包裹** `Downloader.Download`（**不变量 1**），并在 `Download` 返回时通过 `defer` 立即释放。
   - `Downloader` 在 `Request.CloneForAttempt()` 副本上执行中间件 `Chain`（如 `IdentityMiddleware`、`ConditionalFetchMiddleware`、`ResponseClassifierMiddleware`、`AllowedHostsMiddleware`、`BreakerMiddleware`、响应缓存；不可变 `Body` 共享，`Headers` 与 `RawMeta` 深拷贝）。
   - **本地短路错误隔离**：未实际访问网络的本地中间件短路错误（例如 `BreakerMiddleware` 返回的 `ErrHostCoolingDown`）**绝不**污染 `EgressPlanner.ObserveOutcome`、`ProxyPool.Report`、`AccountPool.Report` 或 `SessionPool.RecordOutcome`，**绝不**触发 `FallbackDownloader` 级联降级，立即释放 `CrawlBudget.MaxRequests` 额度，在 `Client` 中快速失败，并在 `Engine` 中通过 `NackDefer` + `CooldownBucket` 延迟退避（**不变量 3**）。
   - **策略与已关闭组件错误隔离**：策略拒绝错误（`ErrBlockedAddress`、`ErrHostNotAllowed`、`ErrDisallowedContentType`、`ErrRobotsDisallowed`）及已关闭组件哨兵错误（`ErrDownloaderClosed`、`ErrClientClosed`、`ErrEngineClosed` 等）统一归类为不可降级/不可重试错误（`IsNonFallbackError`），直接快速失败，不触发 `FallbackDownloader` 级联、重试循环或出口池扣分。
   - **后置 `Validator` 的 `EgressPlanner.ObserveOutcome` 顺序与 `*SoftBlockError`**：并发槽释放后，`Validator.Validate` 在 `EgressPlanner.ObserveOutcome`、`AccountPool.Report` 与 `SessionPool.RecordOutcome` **之前**执行。当 `Validator` 或 `ResponseClassifierMiddleware` 返回 `*SoftBlockError`（`SoftBlock(reason, opts...)`，例如返回 HTTP 200 的 WAF 验证页）时，`ObserveOutcome` 会设置 `SoftBlock: true`，使 `ProxyPool` 扣减 EWMA/进入冷却，并使 `RateLimiter`（同时覆盖 `MemoryRateLimiter` 与 `ext/redis.RateLimiter`）触发 AIMD 退避与 TAT 后移，避免反而奖励失效代理。`*SoftBlockError` 可解包为 `*RetryError`（可重试且可触发 `FallbackDownloader` 升级，绝不被视为本地策略拒绝）。
   - **`SessionPool` 退役与 `SessionEvictor`**：在遇到 `*SoftBlockError`（且 `RetireSession` 为 true，默认开启）、HTTP `401`/`403`，或达到 `MaxErrors`（默认 `3`）、`MaxUses`、`TTL`（默认 `30m`）阈值时，`SessionPool.RecordOutcome` 会退役当前会话，并在池互斥锁之外通知已注册的 `SessionEvictor.EvictSession(sessionID)`（涵盖 `HTTPDownloader`、`FallbackDownloader`、`ProfilePicker` 与 `ext/tls.Downloader`）。
5. **解析、增量变更与 `CrawlBudget`**：
   - `Router.Lookup(req.Handler)` 将通过校验的响应分发至 `HandlerFunc(ctx, scope, resp)`。
   - 在回调内，`Scope` 收集子请求（`EmitRequest`）、强类型数据项（`EmitItem[T]` / `EmitUpdateItem[T]`）、同步子拉取（`Fetch`）以及提交后钩子（`AfterItems`、`AfterRequests`）。用户回调、钩子与管线中的 panic 均会被捕获恢复，确保 `CommitBarrier` 永不导致关停死锁。
   - `WithCrawlBudget(CrawlBudget{MaxRequests, MaxItems, MaxDuration})` 在全并发下强制执行生产停止预算：任一阈值触达即触发第一阶段优雅关停（`Engine.Stop`），在 `ShutdownTimeout` 内排空在途任务，同时完好保留 `Frontier` 中未拉取 URL 与 `Filter` 状态以支持无缝续爬（**不变量 6**）。
6. **`CommitBarrier` 与 Ack 后去重**：
   - `CommitBarrier` 对所有发射的数据项（由 `ItemBuffer` 按列式批次异步刷入 `Pipeline.WriteBatch`，可选包裹 `DeltaPipeline`）与子请求（`Frontier.PushBatch`）维护引用计数。
   - 仅当某条租约发射的全部数据项与子请求均持久化提交成功后，`CommitBarrier` 才调用 `Frontier.AckBatch`（原子校验 `Lease.Token` —— **不变量 2**）。
   - **仅在 `Frontier.AckBatch` 成功后**，引擎才会使用请求的 `fp1:` 指纹调用 `Filter.AddBatch`（前提是配置了 `Filter`）（**不变量 4**，ADR-06）。
   - 最后，`EventListener.OnTaskEvent` 发出 `TaskCommitted`（或终态失败时发出 `TaskDeadLettered`）。

---

## 3. 模块边界（`go.work` 与独立验证模块）

```mermaid
graph TD
    Root["github.com/ShellMonster/anansi-spider/anansi (package anansi, 零外部依赖)"]
    Redis["ext/redis"]
    SQL["ext/sql"]
    Rod["ext/rod"]
    TLS["ext/tls"]
    Selector["ext/selector"]
    Mongo["ext/mongo"]
    E2E["e2e/ (独立 go.mod, 位于 go.work 之外)"]
    Bench["benchmarks/ (独立 go.mod, 位于 go.work 之外)"]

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

- **根模块（位于 `anansi/` 的 `package anansi`）**：纯 Go 1.27 标准库实现（`go.mod` 中零 `require` 条目，说明见 `anansi/doc.go`）。定义全部 SPI 接口、领域类型、共享 SSOT 安全/协议/限速/缓存原语、`Router`、`Scope`、`WireEnvelope`、核心 `Engine`（含 `Pause`/`Resume`、`WithCheckpointDir`、`WithMaxDepth`/`WithDepthPriority`、`WithCrawlBudget`、按需 `RobotsGuard`）、`CommitBarrier`、`EgressPlanner`（`ObserveOutcome`）、`SessionPool`（`SessionEvictor`）、`*SoftBlockError` 与 `ResponseClassifierMiddleware`、独立 `Client`（`http.RoundTripper`）、`FallbackDownloader`、`SafeDialer`、`HostBreaker`（+ `CooldownStore`）、`AllowedHostsMiddleware`、`IdentityMiddleware`/`BrowserProfile`、流式 `ParseSitemap`/`ParseFeed`、增量变更抓取（`FreshnessStore`、`ConditionalFetchMiddleware`、`DeltaPipeline`）、无锁 32 桶延迟直方图、只读 `NewAdminHandler`、`HealthMonitor` 与 `Notifier`、分片轮转/gzip 压缩 `CSVPipeline`/`JSONLPipeline`、`ConsolePipeline`、流式 `BlobStore`/`FSBlobStore`、纯内存后端，以及深度调优的标准库 `net/http` `HTTPDownloader`。同时包含零依赖内部辅助包 `internal/*`（`barrier`、`buffer`、`dns`、`pool`、`ringcache`、`schema`、`strutil`）、`testkit/`（一致性/混沌/故障/泄漏测试套件 + SSOT 脱敏 VCR 磁带）以及 `cmd/anansi/`（CLI：`replay` 与 `inspect`）。
- **`ext/redis`**：兼容 Redis Cluster 的分布式 `Frontier`、双模式 `BloomFilter`、滑动窗口 `ExpireFilter`、原子 GCRA + TTL 槽 `RateLimiter`（与内存版保持 SoftBlock AIMD 对等）、`ProxyPool`、Lua 围栏 `AccountPool`、`DistributedLock`、`DeadLetterSink`、`ResponseCache`、`RedisPolicyProvider`、`FreshnessStore`、`RobotsStore` 及 `StreamPipeline`。
- **`ext/sql`**：PostgreSQL（`pgx/v5`）与 MySQL 列式 `Pipeline`（`PostgresPipeline`、`MySQLPipeline`）、SQL 控制面存储（`PostgresTaskStore`、`MySQLTaskStore`、`PostgresBatchStore`、`MySQLBatchStore`）、会话级 `MySQLDistributedLock` 以及建表迁移助手（`migrations.go`）。
- **`ext/rod`**：池化无头 Chromium `RenderDownloader`，具备按次独立隐身 `BrowserContext` 隔离、同源敏感请求头注入、本地 `ssrfGuardProxy`、`WireEnvelope` 可序列化 `RenderSpec`（等待选择器、声明式动作、有界 XHR 捕获、截图）以及临时隐身 `StorageState`。
- **`ext/tls`**：单引擎 `bogdanfinn/tls-client` 浏览器 TLS/HTTP2/HTTP3 `Downloader`，支持 `CustomFingerprint`（`JA3` + `AkamaiH2`）、`SafeDialer` SSRF 对等防护、`ChromiumSecCHUA` 对齐、`EvictSession`（`SessionEvictor`）Cookie/客户端池退役，以及配合 `anansi.FallbackDownloader` 的 `IsTLSHandshakeError` 判定函数。
- **`ext/selector`**：基于 `*anansi.Response` 的多字符集（`gbk`/`gb18030`/`big5`/`shift_jis`/`utf-8`）惰性 HTML/CSS（`goquery`）、XPath（`htmlquery`）、JSON（`gjson`）、正则解析、零新增依赖结构化提取（`JSONLD()`、`MetaMap()`）、字节有界 GFM `Markdown()` 以及遵循 WHATWG 规范的有界绝对链接提取，复用 `internal/ringcache` 实现有界 CSS/正则缓存并复用 `internal/strutil` 处理 UTF-8/ASCII 辅助逻辑。
- **`ext/mongo`**：MongoDB v2 分块 `BulkWrite` 列式 `MongoPipeline`，默认提供幂等 `ConflictUpsert` / `ConflictIgnore` 语义及环安全的 `bson:",inline"` 结构遍历。
- **位于 `go.work` 之外的独立验证模块（`e2e/`、`benchmarks/`）**：各自维护独立 `go.mod`，使跨模块对抗/集成测试（`e2e/`）与多规模抓取/微基准测试及混沌长稳压测（`benchmarks/`、`benchmarks/soak`）能够同时引入 `anansi`、`testkit/` 与全部 `ext/*` 模块而不污染工作区依赖图。`anansi/arch_guard_test.go` 在 7 个工作区模块内强制执行单向 `ext/* -> root` 边界，并豁免 `e2e/` 与 `benchmarks/`。

---

## 4. Redis 键结构与 Lua 方案（`ext/redis`）

所有爬虫命名空间段均经过 `normalizeSpider` 处理，对 `%`、`{`、`}` 进行无损转义（`%25`、`%7B`、`%7D`），确保用户传入的爬虫名称永远不会截断 Redis Cluster Hash Tag `{anansi:<spider>:...}` 或破坏集群分片。

### 4.1 Mercator Frontier 与分片 Hash Tag（ADR-02）
每个 Mercator Frontier 键按 `s = fnv64a(bucketKey) % Shards` 路由至分片 `s`，并共享同一个 Redis Cluster Hash Tag `tag = {anansi:<spider>:s<shard>}`，从而保证多键 Lua 脚本在单一哈希槽内原子执行：

| 键模式 | 类型 | 用途 |
| --- | --- | --- |
| `{tag}:frontier:schedule` | ZSET | Member = `bucketKey`，Score = 最早就绪毫秒时间戳（支持分桶冷却） |
| `{tag}:bucket:<bucketKey>:ready` | ZSET | Score = `0`；按字典序排列的 member `<16-hex-priority>:<16-digit-enq_seq>:<reqID>`（无损 64 位有符号优先级排序，避免 IEEE-754 53 位精度截断） |
| `{tag}:inflight` | ZSET | Member = `reqID`，Score = `leaseExpiryEpochMs`（租约过期毫秒时间戳） |
| `{tag}:payload` | HASH | Field = `reqID`，Value = `WireEnvelope` JSON（`>= 4 KiB` 自动透明 gzip 压缩，硬上限 `64 MiB`；一次写入，除非重试显式覆写） |
| `{tag}:meta` | HASH | Field = `reqID`，Value = 竖线分隔的 `token\|deliveries\|failures\|prioKey\|fp\|bucket` |
| `{tag}:active_fp` | HASH | Field = `fp1:...`，Value = 队列中/在途活跃去重的引用计数 |
| `{tag}:delayed` | ZSET | Member = `reqID`，Score = `readyAtEpochMs`（退避/延迟重入队就绪时间） |
| `{tag}:bucket_cooldown` | HASH | Field = `bucketKey`，Value = `cooldownUntilEpochMs` |
| `{tag}:token_seq` | STRING | 分片内单调递增围栏令牌计数器 |
| `{tag}:enq_seq` | STRING | 分片内单调递增 FIFO 入队序号计数器 |

**Frontier 操作（内嵌 `ext/redis/lua/frontier_*.lua`，通过 `EVALSHA` 执行）**：
- **`PushBatch` / `CountingFrontier.PushBatchWithCount`**：原子按 `reqID`（`:meta`）与活跃 `fp`（`:active_fp`）去重，递增 `:active_fp`，写入 `:payload`/`:meta`，推入 `:bucket:<bucket>:ready`，在 `:frontier:schedule` 中调度分桶，并返回精确的新增入队条数。
- **`PopBatch`**：回收过期的 `:inflight` 条目（score <= `now`），晋升到期的 `:delayed` 请求，从 `:frontier:schedule` 的就绪分桶中弹出任务，由 `:token_seq` 签发全新围栏 `token`，递增 `deliveries`，并在一次原子往返内返回载荷。损坏载荷会被隔离（`ErrCorruptPayload`，可选持久化到 `DeadLetterSink`）；更高线协议版本的载荷则延迟放回（`ErrUnsupportedWireVersion`）而不消耗失败次数。
- **`ExtendBatch`**：在 `:meta` 中原子校验 `Lease.Token` 后再单调延长 `:inflight` 过期时间（不匹配返回 `ErrLeaseLost` —— **不变量 2**）。
- **`AckBatch`**：校验 `Lease.Token`，从 `:inflight`、`:payload`、`:meta` 删除 `reqID`，并递减/清理 `:active_fp`。
- **`NackBatch`**：校验 `Lease.Token`：`NackDefer` 重入队且不递增 `failures`（**不变量 3**）；`NackRetry` 递增 `failures`（通过 `frontier_move_in.lua` 支持跨分片迁移分桶）；`NackDeadLetter` 原子清理全部分片条目。
- **`CooldownBucket`**：以 `O(log B)` 复杂度单调更新 `:bucket_cooldown` 与 `:frontier:schedule`，不触碰 `:payload`。

### 4.2 双模式 Redis BloomFilter（ADR-11）与 `ExpireFilter`

| 键模式 | 类型 | 用途 |
| --- | --- | --- |
| `{anansi:<spider>:dedup}:meta` | HASH | 锁定元数据：`backend`（`native` \| `redis_stack`）、`version`、`shards`、`bits_per_shard`、`hash_k`、`expected_items`、`fp_rate`、`created_at` |
| `{anansi:<spider>:dedup}:bf:<shard>` | STRING | `BloomNative` 64 MiB 上限位图分片（`<= 536,870,912` 位） |
| `{anansi:<spider>:dedup}:bf:stack` | BF | 专用 `BloomRedisStack` 键，与 `:bf:<shard>` 隔离以防止 `WRONGTYPE` 冲突 |
| `{anansi:<spider>:expire_dedup}:zset` | ZSET | 可选 `ExpireFilter` 滑动窗口 TTL 去重（member = 键，score = 毫秒时间戳） |

**一次探测并锁定协议（Detect-Once & Pin）**：
1. 启动时读取 `{anansi:<spider>:dedup}:meta`。若 `backend` 已锁定，则校验其与 `BloomConfig.Mode` 的兼容性，并在锁定为 `redis_stack` 时验证 RedisBloom 模块可用性——不匹配或不可用时直接**快速失败**（`ErrBloomBackendMismatch` / `ErrRedisBloomUnavailable`），绝不静默降级。
2. 若尚未锁定，`BloomAuto` 探测 `COMMAND INFO BF.MADD`，并在调用 `BF.RESERVE`（传入锁定的 `(fp_rate, expected_items)`）**之前**通过 Lua `HSETNX`（`dedup_bloom_pin_meta.lua`）原子写入锁定元数据，防止并发 Worker 竞态创建默认容量=100 的过滤器或遗留孤儿键。

### 4.3 两阶段限速器（ADR-03）

同一爬虫的所有 GCRA 与并发槽键共享**单一** Cluster Hash Tag `{anansi:<spider>:rl}`，从而保证跨 `ScopeGlobal`、`ScopeDomain`、`ScopeTargetIP`、`ScopeAccountDomain`、`ScopeEgressIP` 与 `ScopeEgressDomain` 的多约束 Lua 脚本可在同一哈希槽原子执行，不触发 `CROSSSLOT` 错误：

| 键模式 | 类型 | 用途 |
| --- | --- | --- |
| `{anansi:<spider>:rl}:gcra:<scope>:<key>` | HASH | 微秒级 GCRA `tat`、AIMD 动态 `rate`、单调 `PEXPIRE` |
| `{anansi:<spider>:rl}:slots:<scope>:<key>` | ZSET | Member = `slotLeaseID`（UUIDv7），Score = `expiryEpochMs` |

- **阶段 1 —— `PeekPacing` 与 `ReservePacing`（`PacingPeeker` + 原子演练批量 GCRA）**：`PeekPacing` 不修改任何 TAT 即评估等待时间，用于 Power-of-K 代理候选排序；`ReservePacing` 先完整评估全部约束，仅当所有约束的等待时间均在 `MaxInlineWait` 以内时才原子提交更新后的 TAT。
- **阶段 2 —— `AcquireSlot`（TTL 租约并发槽 ZSET）**：原子执行 `ZREMRANGEBYSCORE` 清理过期槽位，校验**全部**键满足 `ZCARD < MaxConcurrency`，并以单调 `PEXPIRE` 写入 `slotLeaseID`；任一约束饱和时返回 `*EgressSaturatedError{RetryAfter}` 且不残留部分占用的槽位。
- **反馈 —— `Observe`**：原子应用 AIMD（边界由 `RateRule.EffectiveAdaptiveBounds` 钳制）及 `Retry-After` / `CooldownWindow` TAT 推后。`ratelimit_observe.lua` 强制保证 **SoftBlock AIMD 对等性**：当 `feedback.SoftBlock` 为真或 `anansi.IsSoftBlock(feedback.Err)` 命中时，设置 `throttled = 1` 并强制 `healthy = 0`，使 HTTP 200 软封禁与 `429`/`503` 一样触发乘性降速（`beta`）和 TAT 推后。

### 4.4 ProxyPool 与 EgressPlanner（ADR-04）

| 键模式 | 类型 | 用途 |
| --- | --- | --- |
| `{anansi:<spider>:proxy}:pool` | HASH | Field = 脱敏 `proxyID`（`anansi.DeriveProxyID`），Value = JSON `ProxyEndpoint` |
| `{anansi:<spider>:proxy}:meta` | HASH | Field = `proxyID`，Value = `failCount\|globalScore\|globalCooldownUntilMs` |
| `{anansi:<spider>:proxy}:host_cd` | HASH | Field = `<len(proxyID)>:<proxyID>:<host>`，Value = 按主机维度的冷却截止毫秒时间戳 |
| `{anansi:<spider>:proxy}:host_score` | HASH | Field = `<len(proxyID)>:<proxyID>:<host>`，Value = 按主机维度的 EWMA 健康评分 |

- **本地快照缓存与可选 API 刷新器**：`ProxyPool` 维护原子写时复制（Copy-on-Write）内存快照，使热路径上的 `SampleCandidates` 零 Redis RTT；可选的选主锁（`DistributedLock`）HTTP API 刷新器在有界 `io.LimitReader` 限制下刷新代理列表。
- **零耦合**：`ProxyPool` 与 `RateLimiter` 互不引用；`EgressPlanner` 单向采样 `K` 个候选、经 `PolicyProvider` 解析 `RateConstraint`、经 `PeekPacing` 排序并经 `ReservePacing` 预留节流配额。

### 4.5 其他 Redis 子系统与内嵌 Lua 脚本

| 子系统 | 键模式 | 摘要 |
| --- | --- | --- |
| **`AccountPool`** | `{anansi:<spider>:accounts}:{data,config,state,host_cd,ids,seq}` | 单槽 Lua 状态机，强制执行带单调围栏令牌的独占 TTL 租约、LRU/公平获取（`:ids` ZSET）、按日历日滚动的每日配额、`UseInterval`+`UseJitter` 节流、支持夏令时的日间/跨夜 `WorkHours` 等待表、单调全局/主机冷却、永久封禁以及无锁 `ReloginFunc` 执行。 |
| **`DistributedLock`** | `{anansi:<spider>:lock}:<key>` | 基于 `SET NX PX` 与 UUIDv7 围栏令牌，在 Lua 中原子校验（`lock_renew.lua` 通过 `_common.lua` `pexpire_monotonic` 单调续期、`lock_release.lua` 原子释放，不匹配返回 `ErrLeaseLost`），并支持后台 `StartWatchdog` 自动续期（周期 `ttl/3`）。 |
| **`DeadLetterSink`** | `{anansi:<spider>:dlq}:stream` | Redis Stream（字段 `w`）存储 `WireEnvelope` 编码的 `DeadLetterRecord`，支持 4 KiB 透明 gzip、64 MiB 上限、可选精确 `MaxLen` 裁剪及抗毒丸的 `ReadBatch`。 |
| **`ResponseCache`** | `{anansi:<spider>:cache}:<key>` | 以 `anansi.ResponseCacheKey` 为键的 TTL 有界 Redis STRING 缓存，存储 `WireEnvelope` 编码的 HTTP 响应（4 KiB gzip + 64 MiB 上限），作为 `anansi.Middleware` 提供不可绕过的认证/`Set-Cookie`/`BodyStream` 防护（按需 `WithCacheAuthenticated(bool)`，默认 `false`；共享 `anansi.IsCacheableRequest`/`anansi.IsCacheableResponse`）。 |
| **`RedisPolicyProvider`** | `{anansi:<spider>:policy}:rules`（HASH）与 `{anansi:<spider>:policy}:reload`（Pub/Sub） | 将 `RateRule` 快照（`default`、`global`、`target_ip`、`account_domain`、`egress_ip`、`egress_domain`、`domain:<p>`、`prefix:<p>`）热加载至无锁 `atomic.Pointer[anansi.PolicyRegistry]`，支持可选兜底轮询。 |
| **`FreshnessStore`** | `{anansi:<spider>:freshness}:<sha256(key)>`（STRING） | 分布式 `anansi.FreshnessStore`，存储 `WireEnvelope` 编码的 `FreshnessEntry` 载荷（`ETag`、`LastModified`、`ContentHash`、`UpdatedAt`），支持毫秒 `PX` 过期（`ttl > 0`）、自定义前缀（`WithFreshnessKeyPrefix`）及非拥有型 `Close`。 |
| **`RobotsStore`** | `{anansi:<spider>:robots}:<sha256(canonicalOrigin)>`（STRING） | 分布式 `anansi.RobotsStore`，存储 `WireEnvelope` 编码的 `RobotsCacheEntry` 载荷，响应体上限 `<= 512 KiB`（`WithRobotsMaxBodyBytes`），统一源站规范化（`anansi.CanonicalOrigin`），支持可选 `WithRobotsKeyPrefix` 及非拥有型 `Close` 后故障拒绝（`ErrClosed`）。 |
| **`StreamPipeline`** | `{anansi:<spider>:items}:<tableName>`（STREAM） | 列式 `anansi.Pipeline`，通过管道化分块 `XADD`（默认块大小 `256`）与近似裁剪 `MAXLEN ~ 100,000`（`WithStreamKey`、`WithStreamMaxLen`、`WithStreamChunkSize`）输出 `WireEnvelope` 编码的 `StreamRecord` 行（`table`、`op`、字段 `w`），全程避免 `[]map[string]any`（ADR-07）。 |

**内嵌 Lua 与共享前置代码**：多键 Redis 脚本存放于 `ext/redis/lua/*.lua`，由 `ext/redis/scripts.go` 通过 `//go:embed lua/*.lua lua/_common.lua lua/_account_state.lua` 内嵌，并经 `go-redis` `EVALSHA` 自动缓存执行。依据 SSOT 原则，模块内共享的 Lua 辅助代码——`_common.lua`（`pexpire_monotonic`、`pexpire_monotonic_if_finite`）与 `_account_state.lua`（12 字段 `:state` 编解码与重登退避）——在脚本加载期自动前置拼接（覆盖 `lock_renew.lua`、限速、过期去重、Frontier 续期与账号脚本），绝不跨脚本复制粘贴。

---

## 5. SQL 列式批处理（`ext/sql`，ADR-07 与不变量 5）

传统的 `[]map[string]any` 管线每行都会产生大量堆分配并强迫运行期遍历 map。Anansi 采用列式 `ItemBatch`：

1. **表名解析**：结构体实现 `TableNamer`（`TableName() string`）或通过编译期元数据推导表名。
2. **编译期 Schema 提取器**：`internal/schema` 维护一个以 `reflect.Type` 为键的 `sync.Map`（`// per-type:`），对每个具体类型**仅编译一次**结构体字段偏移量、`anansi:"..."` 列标签与唯一键（零 `reflect.MethodByName`，将热路径反射降至最低）。
3. **列式缓冲**：`ItemBuffer` 将提取出的列值追加至 `ItemBatch.Values[colIdx]` 切片（满足 `len(Values) == len(Columns)` 且每列切片长度等于 `RowCount`），同时把原始对象追加到 `RawItems` 供自定义非 SQL 管线使用。
4. **PostgreSQL（`pgx/v5`）**：通过泛型 `encodePGNullableSlice` 编码每个标量列（单遍乐观 `[]T` 快速路径，仅在遇到 SQL `NULL` 时惰性升级为 `[]*T`），每列仅发送一个强类型数组至 `UNNEST($1::text[], $2::bigint[], ...)`，并在批内完成唯一键去重，最终执行 `INSERT INTO <table> (...) SELECT * FROM UNNEST(...) ON CONFLICT (<unique_keys>) DO UPDATE SET ...`（忽略模式则为 `DO NOTHING`）。
5. **MySQL**：构建严格遵守 `max_allowed_packet` 与占位符上限（`65535`）的分块参数化多行语句，内置批内主键去重、死锁退避重试，以及 `INSERT INTO <table> (...) VALUES (...), (...) ON DUPLICATE KEY UPDATE ...`（或 `INSERT IGNORE`）。
6. **默认幂等性**：内置数据库管线（`ext/sql`、`ext/mongo`）默认采用幂等 Upsert/Ignore 语义（**不变量 5**），保证崩溃恢复后的至少一次投递绝不产生重复行。

---

## 6. 无头浏览器池（`ext/rod`）

当 `Request.Render == true` 时，引擎将 `Attempt` 路由至 `ext/rod.RenderDownloader`：
- **有界 Chromium 进程池（`browserPool`）**：复用有界数量的受管无头 Chromium 进程（`Close()` 时按 OS 进程组彻底回收，防止孤儿 Chromium 进程残留），并自动回收异常或崩溃的浏览器实例。
- **按次独立隐身 `BrowserContext`**：每次 `Download` 调用都会创建并销毁全新的隐身 `BrowserContext` 与 `Page`，彻底杜绝并发或串行请求之间的 Cookie、存储、请求头或代理串扰。
- **同源敏感请求头隔离**：标准及自定义认证/会话/令牌请求头（包含经 `anansi.AccountHeaderKeys` + `anansi.IsSensitiveAuthHeader` 识别的 `Account.Headers`）均从浏览器全局 `Network.setExtraHTTPHeaders` 中剥离，改为**仅同源注入**（按 `anansi.CanonicalOrigin` 匹配），防止跨源子资源或重定向泄漏凭证。
- **本地 `ssrfGuardProxy` 隔离**：启用 `SafeDialer` 时，每个 `BrowserContext` 将所有流量路由经由内置 `anansi.SafeDialer` 支撑的进程内 localhost 正向代理（`ProxyBypassList: "<-loopback>"`），同时禁用非代理 WebRTC UDP 并保留弹窗拦截，使弹窗、iframe、Worker、WebSocket 与 DNS 重绑定均无法绕过 SSRF 防护。
- **拒绝文件下载与崩溃快速失败**：通过 CDP `Browser.setDownloadBehavior(deny)` 显式禁止浏览器下载文件。监听 CDP 崩溃事件（`Inspector.targetCrashed`、`Target.targetCrashed`、`Target.detachedFromTarget`），在页面崩溃时立即取消在途导航/等待并返回 `ErrPageCrashed`，避免傻等到超时。
- **资源与槽位纪律**：支持拦截静态资源（图片/字体/媒体）、`Request.RenderWait` 稳定等待以及有界 HTML 提取（`MaxBodyBytes` 配合 UTF-8 安全截断）；并发槽（`AcquireSlot`）严格仅包裹 `Download`（**不变量 1**）。
- **`WireEnvelope` `RenderSpec`、有界 XHR 捕获与截图**：`WithRenderSpec(RenderSpec)` 将支持 JSON/`WireEnvelope` 序列化的 `RenderSpec` 存于 `RenderSpecMetaKey`（`_anansi_rod_render_spec`），让交互式渲染可无缝跨本地与分布式 Redis Frontier 传递。支持导航后 `WaitSelector`、最多 `DefaultMaxRenderActions`（`32`）步顺序 `RenderAction`（`ActionClick`、`ActionFill`、`ActionScroll`、`ActionWait`、`ActionEval`）、有界 XHR/Fetch 拦截（`CaptureXHRPatterns`，默认 `32` 条 / 单体 `1 MiB`，硬上限 `256` 条 / `16 MiB`，通过 `CapturedXHRs(resp)` 读取）、PNG/JPEG 截图（`CaptureScreenshot`，通过 `Screenshot(resp)` 读取）及 `CaptureStorageState`（`ExportedStorageState(resp)`）。捕获产物保存在尝试副本的 `RenderArtifactsMetaKey`（`Artifacts(resp)`）中，绝不修改调用方原始 `Request`。
- **临时隐身 `StorageState` 与缓存隔离**：`WithStorageState(StorageState)`（`StorageStateMetaKey`）向隔离的隐身 `BrowserContext` 注入有界单次 Cookie（上限 `512`）与严格同源 `LocalStorage` 条目（上限 `1,024`；源站不匹配时返回 `ErrStorageStateOriginMismatch`），全程不触碰磁盘共享 Chrome 配置目录。只要存在 Cookie 或 `LocalStorage` 且未显式指定 `SessionIDMetaKey`，`WithStorageState` 会自动写入确定性的 `"rod-storage:<sha256[:32]>"` `SessionIDMetaKey`，确保响应缓存跳过未认证缓存并按状态隔离缓存键。

---

## 7. 控制面 vs 数据面：任务与批次状态机（ADR-09）

控制面（`TaskCoordinator`、`BatchCoordinator`）与数据面（`Engine`）严格解耦。数据面仅向 `EventListener` 发送 `TaskEvent` 通知（`TaskCommitted`、`TaskDeadLettered`）。

```mermaid
stateDiagram-v2
    [*] --> TaskPending: 种子入库 / 批次重置
    TaskPending --> TaskRunning: ClaimBatch (写入 lease_owner, lease_until, batch_version)
    TaskRunning --> TaskDone: 全部 1:N 子事件已提交 -> MarkDone
    TaskRunning --> TaskFailed: TaskDeadLettered -> MarkFailed (attempts >= max)
    TaskRunning --> TaskPending: ReclaimExpired (now > lease_until)
    TaskFailed --> TaskPending: 下一批次 (AdvanceBatch 递增 batch_version)
    TaskDone --> TaskPending: 下一批次 (AdvanceBatch 递增 batch_version)
```

- **崩溃恢复与租约续期（`lease_until`）**：Worker 通过 `TaskStore.ReclaimExpired(ctx, spider, now)` 回收过期的 `TaskRunning` 记录。实现可选 `TaskLeaseExtender` SPI（`ExtendClaimed`）的存储可在请求仍处于 Frontier 队列中或在途时续期已认领任务的租约。
- **1:N `SeedBuilder` 扇出追踪（`TaskChildTracker`）**：当单条 `SeedTask` 展开为 `N` 条子请求时，`TaskCoordinator` 写入 `_anansi_task_fanout`（`TaskEvent.TotalChildren`），并通过可选 `TaskChildTracker` SPI（`InitTaskChildren`、`RecordTaskChildEvent`）协调分布式倒计数完成判定，确保多节点 Worker 仅在全部 `N` 条子请求完成后才结算任务。
- **批次围栏、上游门禁与进度观测（`BatchCoordinator`）**：
  - 结合 `DistributedLock` 与带 CAS 围栏的 `BatchStore.AdvanceBatch(ctx, spider, prevVersion)`，确保仅单一主节点推进 `batch_version`，过期 Worker 无法破坏计数。
  - 可选的 `DependencyChecker`（`DependenciesDone(ctx)`）在推进或收尾批次前检查上游爬虫依赖是否完成。
  - `BatchCoordinator.Progress()` 暴露 `BatchProgress`（`TotalTasks`、`DoneTasks`、`FailedTasks`、`RemainingTasks`、滚动 `ThroughputPerSec` 与 `ETA`）。
- **分布式锁（`ext/redis.DistributedLock` 与 `ext/sql.MySQLDistributedLock`）**：
  - `ext/redis.DistributedLock` 采用 Redis `SET NX PX` + Lua 校验围栏令牌与 `StartWatchdog` 自动续期。
  - `ext/sql.MySQLDistributedLock` 提供零 Redis 替代方案：在每个持有租约绑定的独占 `*sql.Conn` 上使用 MySQL 会话级 `GET_LOCK` / `RELEASE_LOCK`，支持确定性 64 字节 SHA-256 锁名哈希、后台 TTL 过期守护、通过 `driver.ErrBadConn` 驱逐可能污染锁状态的连接（强制 MySQL 立即释放废弃会话锁），以及 `Renew` 在途取消时的故障拒绝 `ErrLeaseLost` 失效机制。

---

## 8. 线协议序列化、身份伪装与会话（ADR-08）

- **带版本 `WireEnvelope` 与共享 `encoding/json/v2` 选项**：所有持久化请求、账号、死信、缓存与策略载荷均使用 Go 1.27 标准库 `encoding/json/v2` 封装在 `WireEnvelope{Version: 1, Payload: ...}` 中。根模块与全部 `ext/*` 模块的编解码器统一共享 `anansi.JSONMarshalOptions()` / `anansi.JSONUnmarshalOptions()`，保证 `time.Duration` 在线协议信封与元数据中一致往返。
- **可排序 ID 与标准请求头**：`Request.ID` 默认采用 Go 1.27 标准库 `uuid` 的 RFC 9562 时间有序 `uuid.NewV7().String()`；请求头全程使用原生 `net/http.Header`。
- **规范指纹（`fp1:`）快速路径**：`Request.Fingerprint()` 生成 `"fp1:" + hex(sha256(METHOD + "\n" + canonicalURL + "\n" + sha256(body)))`（协议与主机小写化、剔除默认端口与片段、规范化路径、排序查询参数；遇到畸形或高参数量查询时回退至不丢数据的原始查询串）。干净的小写 ASCII HTTP(S) URL 会走零分配的 `isCleanCanonicalHTTPURL` + 栈缓冲 SHA-256 快速路径，且空请求体会将摘要缓存于无锁原子字段 `fpCache`。
- **浏览器身份与 `ChromiumSecCHUA` 一致性**：`IdentityMiddleware` 在 `Attempt.Profile` 上写入一致的 `*anansi.BrowserProfile`，支持 `ModeDocument`、`ModeFetch` 以及 `ModeTransportOnly`（仅设置最小 `User-Agent`，保留调用方自有的签名/API 请求头而不注入浏览器导航/Client-Hint 头）。根模块导出 `ChromiumSecCHUA`，精确实现 Chromium `user_agent_utils.cc` 的 GREASE 品牌/版本/6 路顺序置换算法，确保根模块 `IdentityMiddleware` 与 `ext/tls` 保持 100% 对齐。
- **端到端逻辑会话隔离（`SessionIDMetaKey`）**：`CallSessionID(id)` / `SessionIDMetaKey`（`RequestSessionID`）按逻辑会话全面隔离 Cookie Jar（按账号/会话/代理分键）、`IdentityMiddleware` 粘性浏览器画像以及响应缓存键。

---

## 9. 两阶段优雅关停（不变量 6）

1. **阶段 1（取消 `fetchCtx`）**：收到 `SIGINT`/`SIGTERM` 或调用 `Engine.Stop()` 时，首先取消 `fetchCtx`。Frontier 出队循环、种子迭代器与新下载任务立即停止，在途下载收到取消信号。
2. **阶段 2（受 `ShutdownTimeout` 约束的 `drainCtx`）**：通过 `drainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)` 派生排空上下文。活跃解析器完成处理，`ItemBuffer` 将剩余 `ItemBatch` 切片刷入 `Pipeline`，`CommitBarrier` 完成 `Frontier.AckBatch` 与按需 `Filter.AddBatch`，尚未启动的租约则通过 `NackDefer` 干净退回队列。

---

## 10. 性能预算与热路径工程（ADR-12）

| 热路径 | 设计选型 | 预算 / 目标 |
| --- | --- | --- |
| 响应体缓冲区 | 分级 `sync.Pool`（`4KB`、`32KB`、`256KB`），带严格归还上限（`<= 512KB`） | 常规 HTML/JSON 页面接近零 GC 抖动 |
| HTTP 传输层 | 调优 `http.Transport`（`MaxIdleConnsPerHost`、`IdleConnTimeout`）、`io.LimitReader`、池化 drain-before-close | TCP/TLS 连接复用率 > 95% |
| 指纹计算 | 干净 URL 零分配快速路径 + 原子 `fpCache` | 重复调用干净 URL 时零堆分配 |
| 结构体 -> 列式提取 | 按 `reflect.Type` 编译的 `sync.Map` schema 缓存表 | 预热后每行 0 次反射查找 |
| 高频重复字符串 | 使用 `unique.Make` 驻留分桶键、主机名与列名 | 高基数 Frontier 下极低堆内存常驻 |
| 内存映射表 | 64 分片 `sync.RWMutex` 条带化映射 | 随 GOMAXPROCS 线性扩展 |
| Redis 网络往返 | `EVALSHA` 批量 Lua 脚本 + 本地 `ProxyPool` 快照缓存 | N 条请求批量摊薄后 < 1 次 RTT |
| SQL / Mongo 写入 | PG `pgx/v5` `UNNEST` Upsert；MySQL 分块多行 Upsert；Mongo 分块 `BulkWrite` | 单管线 Worker 达 10k+ rows/sec |
| 性能回归防护 | `benchmarks/` 中的 `-benchmem` 微基准与多规模抓取套件 | 在 CI/PR 验证中持续跟踪 |

---

## 11. ADR 与系统不变量索引

### 架构决策记录（ADRs）
- **ADR-01**：`go.work` 多模块工作区；根模块 `anansi` 保持零重型外部依赖。
- **ADR-02**：Mercator 双层分桶 `Frontier`；Redis Hash Tag 分片 `{anansi:<spider>:s<shard>}`。
- **ADR-03**：两阶段限速：原子演练批量 GCRA（`PeekPacing`/`ReservePacing`）+ TTL 租约并发槽 ZSET + AIMD/`Retry-After`。
- **ADR-04**：`ProxyPool` 与 `RateLimiter` 零耦合，经由 `EgressPlanner` Power-of-K-Choices 编排；`singleflight` + TTL/负缓存 DNS。
- **ADR-05**：禁止在结构体中嵌入 `context.Context`；显式传递 `ctx` + `*Scope`；采用 Go 1.27 泛型方法与 `iter.Seq2[*Request, error]`。
- **ADR-06**：引用计数 `CommitBarrier` 协调 M:N 延迟 Ack；严格仅在 Ack 后写入 BloomFilter。
- **ADR-07**：列式 `ItemBatch` + `RawItems` + `TableName() string`（禁用 `[]map[string]any`）。
- **ADR-08**：带版本 `WireEnvelope` + `encoding/json/v2`（`JSONMarshalOptions`/`JSONUnmarshalOptions`）+ 标准库 `uuid.NewV7()` + `http.Header` + `fp1:` 指纹。
- **ADR-09**：控制面（`TaskCoordinator`/`BatchCoordinator`）与数据面（`Engine`）严格分离。
- **ADR-10**：基于 `testing/synctest` + `-race` 的确定性并发/时间测试；外部依赖集成测试置于 `//go:build integration` 之后。
- **ADR-11**：双模式 Redis BloomFilter（`BloomAuto` 一次探测并锁定、`BloomNative` 64 MiB 上限 Lua、`BloomRedisStack` 独立 `:bf:stack` 键上的 `BF.*`）；不匹配即快速失败。
- **ADR-12**：热路径性能规范（`sync.Pool`、`sync.Map` schema、`unique.Make`、64 分片映射、调优 HTTP、`EVALSHA`、PG `UNNEST`/MySQL 分块 Upsert、`-benchmem`）。

### 六大系统不变量
1. 并发槽**仅包裹** `Downloader.Download`，绝不包裹 `Sleep`/`Parse`/`ItemBuffer`，且在 Redis 中必须带 TTL 租约。
2. `Ack`/`Nack`/`Extend` 均在 Lua 中原子校验围栏令牌（Fencing Token）。
3. `NackDefer` 绝不递增 `Lease.Failures`。
4. BloomFilter 严格仅在 `Frontier.AckBatch` 成功后写入。
5. 内置数据库管线默认采用幂等 Upsert/Ignore 语义。
6. 两阶段优雅关停（先取消 `fetchCtx`，再在受 `ShutdownTimeout` 约束的 `context.WithoutCancel` `drainCtx` 中排空）。

---

## 12. Final v5 架构增强、SSOT 边界与验证体系

Final v5 架构围绕严格 SSOT 归属、纵深网络防御与三层验证体系，全面巩固了 7 模块工作区（根模块 + `ext/{redis,sql,rod,tls,selector,mongo}`）：

- **SSOT 架构边界**：全部跨模块安全校验（`RedactURL`、`DeriveProxyID`、`SanitizeURLError`、`SameOrigin`、`CanonicalOrigin`、`IsSensitiveAuthHeader`、`AccountHeaderKeys`、`StripSensitiveRedirectHeaders`、`CheckResponseContentType`、`CheckAllowedHost`、`ValidateHTTPURL`、`ResolveSafeDialer`）、协议/限速/缓存原语（`ChromiumSecCHUA`、`IsCacheableRequest`/`IsCacheableResponse`/`ResponseCacheKey`、`StricterRateRule`/`ValidateRateRule`/`EffectiveAdaptiveBounds`、`CanonicalHost`、`ResolveBucketKey`、`JSONMarshalOptions`/`JSONUnmarshalOptions`）以及共享哨兵错误（`ErrPipelineClosed`、`ErrDownloaderClosed`、`ErrDisallowedContentType`、`ErrHostNotAllowed`、`ErrDeadLetterSinkClosed`、`ErrEngineClosed`、`ErrClientClosed`）均统一归属于根模块 `package anansi`（或 `internal/*`）中的唯一零依赖规范实现。仅在明确的 ADR 或物理后端边界强制要求时才允许差异化实现（例如 `ext/tls` 中的 IDNA punycode、内存 `maphash` Bloom 与 Redis FNV-1a Bloom、PG 列主序与 MySQL 行主序去重）。
- **加固的 `SafeDialer`、目标 IP DNS 缓存与策略门禁**：`SafeDialer` 在直连、代理、`TargetIP` 覆盖以及每一跳 3xx 重定向中统一执行无 TOCTOU 的 IP 固定拨号与 RFC 8305 Happy Eyeballs 竞速（`WithHappyEyeballsDelay`），拒绝非 IPv6 主机名上的 `%` 区域后缀，支持 `WithBlockedHostSuffixes` / `WithBlockPrivateHostSuffixes` DNS 前置拦截以及显式 `Host` 头覆写校验。面向 `EgressPlanner` 的 `ScopeTargetIP` 限速，`internal/dns.Resolver` 提供 `singleflight` 合并与带 NXDOMAIN 负缓存（`WithNegativeTTL`）的有界 LRU TTL 缓存。`AllowedHostsMiddleware`（`CheckAllowedHost`）执行精确/通配主机白名单（`ErrHostNotAllowed`），`CheckResponseContentType` 在缓冲响应体前校验媒体类型，同时豁免不含 `Content-Type` 的无体 `1xx`/`204`/`304` 响应。
- **限速抖动间隔、熔断隔离与独立 `Client`**：`RateRule` 支持随机化分桶间隔（`MinInterval`/`MaxInterval`）、保守规则合并（`StricterRateRule`）与有界 AIMD 钳制（`EffectiveAdaptiveBounds`）。`HostBreaker`（+ 可选持久化 `CooldownStore`）经由 `BreakerMiddleware` 隔离 WAF/反爬主机冷却期。`anansi.Client`（`http.RoundTripper`）提供 requests 风格的出站 HTTP 体验，内置 `CallSessionID` 隔离、`FallbackDownloader` 组合降级与不变量 1 槽位作用域约束。
- **机械式 AST 架构守卫（`anansi/arch_guard_test.go`）**：纯标准库 `go/ast` 测试套件在 `go test ./...` 中自动运行，强制执行 **8 条规则**：
  1. 根 `go.mod` 中零第三方 `require` 指令（ADR-01）。
  2. 严格单向 `ext/* -> root` 导入（禁止根导入扩展或扩展间互导；独立 `e2e/` 与 `benchmarks/` 豁免）。
  3. 结构体中零 `context.Context` 字段（Go 禁令 #1，ADR-05）。
  4. 零 `[]map[string]any` / `[]map[string]interface{}` 类型（Go 禁令 #2，ADR-07）。
  5. 零 `reflect.MethodByName` 调用（Go 禁令 #3，ADR-12）。
  6. 每个包级 `sync.Map` 必须附带显式 `// bounded:` 或 `// per-type:` 说明注释。
  7. 根模块与全部 `ext/*` 模块的生产 `.go` 文件严格 `<= 500` 行（目标 `<= 400` 行以留出维护余量）。
  8. 仓库根目录零 `.go` 文件（核心包统一置于 `anansi/`）。
- **三层验证架构（`testkit/`、`e2e/`、`benchmarks/`）**：
  - `testkit/`：共享一致性测试套件（Frontier、Filter、RateLimiter、ProxyPool、AccountPool、Downloader、Storage）、确定性 `ChaosServer`、故障注入器、Goroutine/FD 泄漏检测，以及经根 SSOT 原语脱敏的 `WireEnvelope` VCR 磁带（`OpenCassette`，支持 `VCRReplayOnly`、`VCRRecord`、`VCRRecordMissing`，按 `fp1:` 指纹索引并脱敏 URL 与认证请求头）。
  - `e2e/`：独立跨模块 E2E 与对抗测试套件，验证全栈组合（`Engine`/`Client` + `ext/redis` + `ext/sql` + `ext/mongo` + `ext/tls` + `ext/rod` + `ext/selector`）、多引擎分布式抓取、重定向/SSRF 防护以及浏览器崩溃/下载加固。
  - `benchmarks/`：独立多规模基准测试套件（`500`/`2k`/`10k` 页面、`10k`–`1M` 去重、`-benchmem` 热路径微基准）及 `benchmarks/soak`（可配置混沌长稳压测工具，持续施压 `429`、WAF 软封禁、慢速响应、连接重置、重定向与 gzip，同时断言 Goroutine、`HeapInuse` 与打开 FD 增量有界）。

---

## 13. Phase 1 与 Phase 2 进阶能力（Waves 11–15）

- **结构化与 Markdown 提取（`ext/selector`）**：复用惰性缓存的 `golang.org/x/net/html` DOM 树的零新增依赖助手：`Document.JSONLD()` 提取并校验 `<script type="application/ld+json">` 块（上限 `64` 块、单块 `2 MiB`、总计 `4 MiB`）；`Document.MetaMap()` 单遍扫描 `<head>` 提取 `"title"`、经安全基准解析的 `"canonical"` 与小写 `<meta name/property>` 条目（上限 `512` 条、单值 `16 KiB`）；`Document.Markdown(opts...)` 输出字节有界的 GFM Markdown（`DefaultMarkdownMaxBytes = 1 MiB`，硬上限 `16 MiB`，深度有界、UTF-8 rune 安全截断），自动剔除非正文标签与危险协议（`javascript:`、`vbscript:`、`data:`），支持 `WithMarkdownMainContentOnly` / `WithMarkdownKeepChrome` 与 `WithMarkdownSkipSelectors`。
- **增量变更抓取（Incremental Delta Crawling）**：
  - `ConditionalFetchMiddleware(store, opts...)` 从 `FreshnessStore`（`MemoryFreshnessStore` 或 `ext/redis.FreshnessStore`）为符合条件的 `GET`/`HEAD` 请求注入 `If-None-Match` / `If-Modified-Since`，持久化 `200 OK` 校验器（默认 `24h` TTL），可选将 `304 Not Modified` 转为 `ErrDrop`（`WithConditionalDropNotModified`），经由 SSOT `IsCacheableRequest`/`IsCacheableResponse`/`ResponseCacheKey` 强制执行认证/`Set-Cookie` 隔离（按需 `WithConditionalAuthenticated`），并在存储异常时故障放行。
  - `DeltaPipeline`（`NewDeltaPipeline(downstream, store, opts...)`）在批内按唯一键去重（最后写入生效），计算带类型标记的规范行内容哈希（全列 `"save:<sha256>"` / 有效非键更新列 `"update:<sha256>"`），仅向下游写入发生变更的行，并**严格在** `downstream.WriteBatch` 成功后持久化更新后的哈希（默认 `7d` TTL，存储异常时故障放行）。
- **可恢复单机磁盘检查点（`WithCheckpointDir`、`WithCheckpointInterval`）**：周期性（默认 `30s`）及关停时通过临时文件 + `0700`/`0600` 权限 + `fsync` + 原子重命名，将 `CheckpointSnapshot`（`CheckpointFormatVersion = 1`）以 `WireEnvelope` 形式持久化至 `<dir>/checkpoint.json`（`SaveCheckpoint`/`LoadCheckpoint`，读取上限 `64 MiB`）。保存时先采集 `CheckpointFrontier.ExportPending()` **再采集** `CheckpointFilter.ExportCheckpoints()`，从而确保并发的 `InFlight -> Ack -> Filter.AddBatch` 转换至多同时出现在两者中（恢复时自动去重），绝不会从两边同时丢失。
- **Day-2 可观测性、文件管线与流式 Blob 存储**：
  - **暂停感知运行时与无锁直方图**：`Engine.Pause`/`Resume`/`Paused` 可干净暂停/恢复 Frontier 出队，同时 `HealthMonitor` 在暂停期间自动抑制停滞误报并在 `Resume` 时重置基准。`RuntimeStats` 通过无锁零分配的 32 桶对数原子直方图追踪下载延迟（`1ms`..`60s` + `+Inf`，在 `StatsSnapshot` 中暴露 `LatencyBucket` 与 P50/P95/P99）。
  - **只读 `NewAdminHandler`**：零依赖的仅 `GET`/`HEAD` 标准库 `http.Handler`，提供 `/healthz`、`/stats`、`/batch` 与 Prometheus `/metrics` 端点，支持可选的常量时间 Bearer 鉴权（`WithAdminBearerToken`）。
  - **轮转/Gzip 文件管线与 `BlobStore`**：`CSVPipeline`（`WithCSVMaxFileBytes`、`WithCSVGzip`）与 `JSONLPipeline`（`WithJSONLMaxFileBytes`、`WithJSONLGzip`）支持按体积切片轮转（每个 CSV 分片自动重写表头）与干净的 gzip 尾帧收尾。`BlobStore` / `FSBlobStore` 提供 O(1) 内存占用的内容寻址流式持久化（`<dir>/<sha256[0:2]>/<sha256><safeExt>`，默认 `128 MiB` 上限，64 分片提交锁，`BlobMeta.Deduped`）。
  - **CLI 检查与发布验证**：`cmd/anansi inspect` 对有界（`64 MiB`）DLQ、检查点与 VCR 文件汇总线协议版本与状态/错误分布并输出经 `RedactURL` 脱敏的样本；`scripts/verify_release_tags.sh`（`<version>` 或 `--check-current`）在隔离临时副本中校验 ADR-01 零依赖根 `go.mod`、同步的 `ext/*` 版本锁定以及独立 `GOWORK=off` 下的 `vet` + `test -race`。
