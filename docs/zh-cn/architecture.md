# Anansi Spider — Final v5 架构设计参考

Anansi Spider 是一款分布式 Go 1.27 网络爬虫框架，围绕零依赖核心 SPI（`package anansi`）、Mercator 双层调度、两阶段 GCRA + TTL 并发槽限速、解耦 Power-of-K 出口规划、`CommitBarrier` Ack 后去重、列式 `ItemBatch` 管线以及严格的控制面/数据面分离而构建。

## 1. 端到端数据流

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

- **投种与入队前去重**：拉模式 `iter.Seq2[*Request, error]`（`Spider.Seed`）、深度门禁（`WithMaxDepth`、`WithDepthPriority`）、队列/在途活跃去重（`FilterRepeat`）以及按需启用的历史 `Filter.ContainsBatch`。
- **前置槽位治理与出口规划**：按需启用的 RFC 9309 `RobotsGuard` 在 `AccountPool.Acquire`、`SessionPool.Acquire`、`EgressPlanner.Plan` 与 `AcquireSlot` 之前执行；`EgressPlanner` 从 `ProxyPool` 采样 `K` 个代理，解析 `[]RateConstraint`（`ScopeTargetIP` 经 `internal/dns.Resolver` `singleflight` + TTL/负缓存解析），通过 `PeekPacing` 排序并由 `ReservePacing` 原子预留，节流或饱和时经 `NackDefer` 延迟重入队（**不变量 3**）。
- **作用域下载与后置 `Validator` 观测**：TTL 租约 `AcquireSlot` **仅包裹** `Downloader.Download`（**不变量 1**）；本地短路（`ErrHostCoolingDown`）与策略/已关闭错误（`IsNonFallbackError`）不污染出口池且不触发 `FallbackDownloader`；`Validator.Validate` 在 `ObserveOutcome` / `AccountPool.Report` / `SessionPool.RecordOutcome` **之前**运行，确保 `*SoftBlockError`（含 `AntiBotClassifierMiddleware` 搭配 `WithSoftBlockDefer(true)` -> 受 `WithMaxThrottleDefers` 约束的 `NackDefer`）触发 AIMD 退避、代理扣分与 `SessionEvictor` 会话退役。
- **`CommitBarrier` 与 Ack 后去重**：`CommitBarrier` 对列式 `ItemBuffer -> Pipeline` 刷盘与子请求 `Frontier.PushBatch` 维护引用计数（捕获用户 panic），执行围栏校验的 `Frontier.AckBatch`（**不变量 2**），**严格在 Ack 后**写入不可逆 `Filter.AddBatch`（**不变量 4**），最后发出 `TaskCommitted` / `TaskDeadLettered`。

## 2. 模块与工作区拓扑（`go.work`）

```mermaid
graph TD
    Root["github.com/ShellMonster/anansi-spider/anansi (package anansi, 零外部依赖)"]
    Redis["ext/redis"]
    SQL["ext/sql"]
    Rod["ext/rod"]
    TLS["ext/tls"]
    Selector["ext/selector"]
    Mongo["ext/mongo"]
    JS["ext/js"]
    E2E["e2e/ (独立 go.mod, 位于 go.work 之外)"]
    Bench["benchmarks/ (独立 go.mod, 位于 go.work 之外)"]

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

| 模块 / 目录 | 职责与架构边界 |
| --- | --- |
| `anansi/`（根 `go.mod`） | 纯 Go 1.27 标准库（零 `require`）：SPI 契约、SSOT 安全/协议原语、`Engine`、`Client`、`CommitBarrier`、`EgressPlanner`、`SessionPool`、`SafeDialer`、`HTTPDownloader`、`FallbackDownloader`、文件/Blob 管线、检查点、管理端点与 `arch_guard_test.go`。 |
| `internal/*`（10 个包） | 零依赖内部助手：`barrier`、`buffer`、`deltahash`、`dns`、`histogram`、`pool`、`ringcache`、`robots`、`schema`、`strutil`。 |
| `cmd/anansi/`、`testkit/` | CLI（`inspect`、`replay`）与共享一致性测试、`ChaosServer`、故障/泄漏检测及 SSOT 脱敏 VCR 磁带套件。 |
| `ext/redis` | 集群安全 Mercator `Frontier`、双模式 `BloomFilter`/`ExpireFilter`、GCRA+槽位 `RateLimiter`、`ProxyPool`、`AccountPool`、`CooldownStore`、`DistributedLock`、DLQ、`ResponseCache`、`RedisPolicyProvider`、`FreshnessStore`、`RobotsStore`、`StreamPipeline`。 |
| `ext/sql` | PostgreSQL（`pgx/v5`）与 MySQL 列式管线、`PostgresFrontier`/`MySQLFrontier`（`FOR UPDATE SKIP LOCKED`）、`PostgresCooldownStore`/`MySQLCooldownStore`、控制面 Task/Batch 存储、`MySQLDistributedLock` 及迁移助手。 |
| `ext/rod` | 池化隐身无头 Chromium `RenderDownloader`：按次隐身 `BrowserContext`、`Page.createIsolatedWorld`、浏览器+页面分层 Worker 隐身、一致 `UserAgentMetadata`、`WithLightweightCDP` 支持、本地 `ssrfGuardProxy` 与 `RenderSpec`/XHR/截图/`StorageState`。 |
| `ext/tls` | 单引擎 `bogdanfinn/tls-client` HTTP/2/3 `Downloader`：Chrome 144–150 画像、SSOT 请求头排序、`CustomFingerprint`、`SafeDialer` 对等、`ChromiumSecCHUA`、`EvictSession`、`IsTLSHandshakeError`。 |
| `ext/selector` | 多字符集 HTML/CSS（`goquery`）、XPath、JSON（`gjson`）、正则、`JSONLD()`、`MetaMap()`、字节有界 GFM `Markdown()` 与 WHATWG 绝对链接提取。 |
| `ext/mongo` | MongoDB v2 分块 `BulkWrite` 列式 `MongoPipeline`（`ConflictUpsert`/`ConflictIgnore`，环安全 `bson:",inline"`）。 |
| `ext/js` | 纯 Go 零 CGO 沙箱 ECMAScript 执行器（`grafana/sobek`）：每次执行独立 VM、严格超时/栈深/字节预算、`EvalJSON`/`Call`/`ExtractGlobalJSON`。 |
| `e2e/`、`benchmarks/` | 位于 `go.work` 之外的独立跨模块 E2E/对抗、多规模基准与混沌长稳验证模块。 |

- **三层 JS 执行模型**：按路由复杂度选用最轻量运行时——**第一层**（`ext/js` 纯 Go `sobek` 沙箱，`< 10 MiB` 内存提取 SSR 状态与纯 JS 签名）→ **第二层**（`ext/rod` `WithControlURL` + `WithLightweightCDP(true)` 对接 Lightpanda 等轻量 CDP 引擎）→ **第三层**（`ext/rod` 隐身无头 Chromium，具备隔离世界 DOM 查询、分层 Worker 隐身与 `ssrfGuardProxy`）。

## 3. Redis 键结构与 Lua 方案（`ext/redis`）

爬虫命名空间经 `normalizeSpider` 转义 `%`、`{`、`}` 以防截断 Redis Cluster Hash Tag。多键脚本存放于 `ext/redis/lua/*.lua`（`//go:embed`、`EVALSHA`），统一前置共享片段 `_common.lua`（单调 `PEXPIRE`）与 `_account_state.lua`。

### Mercator Frontier（`tag = {anansi:<spider>:s<shard>}`，`s = fnv64a(bucketKey) % Shards`）

| 键模式 | 类型 | 用途 |
| --- | --- | --- |
| `{tag}:frontier:schedule` | ZSET | 分桶最早就绪毫秒时间戳（`CooldownBucket` 以 `O(log B)` 单调更新） |
| `{tag}:bucket:<bucketKey>:ready` | ZSET | Score `0`；字典序 `<16-hex-priority>:<16-digit-enq_seq>:<reqID>`（无损 64 位优先级） |
| `{tag}:inflight`、`{tag}:delayed` | ZSET | 租约过期回收（`PopBatch`）与延迟/退避重试调度 |
| `{tag}:payload`、`{tag}:meta` | HASH | `WireEnvelope` JSON（`>= 4 KiB` gzip、`64 MiB` 上限）与 `token\|deliveries\|failures\|prioKey\|fp\|bucket` |
| `{tag}:active_fp`、`{tag}:bucket_cooldown` | HASH | 引用计数活跃去重与分桶冷却截止毫秒时间戳 |
| `{tag}:token_seq`、`{tag}:enq_seq` | STRING | 分片内单调递增围栏令牌与 FIFO 入队序号 |

### 去重、限速、出口与功能键

| 子系统 | 键模式 | 核心机制 |
| --- | --- | --- |
| **双模式 Bloom（ADR-11）** | `{anansi:<spider>:dedup}:{meta,bf:<shard>,bf:stack}` | `BloomAuto` 一次探测并锁定（`COMMAND INFO BF.MADD` + `HSETNX`）；`BloomNative` 64 MiB `SETBIT` Lua；`BloomRedisStack` `BF.*`（不匹配快速失败） |
| **`ExpireFilter`** | `{anansi:<spider>:expire_dedup}:zset` | 滑动窗口 TTL 去重 ZSET |
| **`RateLimiter`（ADR-03）** | `{anansi:<spider>:rl}:{gcra,slots}:<scope>:<key>` | 单槽原子演练 `PeekPacing`/`ReservePacing` GCRA + TTL 租约并发槽 ZSET + SoftBlock AIMD 对等（`Observe`） |
| **`ProxyPool`（ADR-04）** | `{anansi:<spider>:proxy}:{pool,meta,host_cd,host_score}` | 原子本地快照缓存；按主机字段 `<len(proxyID)>:<proxyID>:<host>` |
| **`AccountPool`** | `{anansi:<spider>:accounts}:{data,config,state,host_cd,ids,seq}` | 单槽 Lua 围栏独占 TTL 租约、LRU `:ids`、每日配额、夏令时 `WorkHours`、冷却与无锁重登 |
| **`CooldownStore`** | `{anansi:<spider>:cooldown}:<sha256(host)>` | 原子单调 Lua 截止时间与 `PEXPIRE`，支撑分布式 `HostBreaker` 冷却共享 |
| **`DistributedLock`** | `{anansi:<spider>:lock}:<key>` | `SET NX PX` + UUIDv7 令牌 Lua 续期/释放（`ErrLeaseLost`）+ `StartWatchdog`（`ttl/3`） |
| **`ResponseCache`** | `{anansi:<spider>:cache}:<key>` | 按 `anansi.ResponseCacheKey` 索引的 `WireEnvelope` STRING 缓存，具备认证/`Set-Cookie`/`BodyStream` 防护 |
| **`FreshnessStore` / `RobotsStore`** | `{anansi:<spider>:freshness}:<sha256>`、`{anansi:<spider>:robots}:<sha256(origin)>` | 条件/增量新鲜度（`ETag`/`ContentHash`）与 RFC 9309 robots 缓存（`<= 512 KiB`） |
| **`StreamPipeline` / DLQ / Policy** | `{anansi:<spider>:items}:<tableName>`、`{anansi:<spider>:dlq}:stream`、`{anansi:<spider>:policy}:{rules,reload}` | 列式 `XADD`（`MAXLEN ~`）、`WireEnvelope` 死信流（字段 `w`）、Pub/Sub 热加载 `PolicyRegistry` |

## 4. SQL 与 MongoDB 持久化（`ext/sql`、`ext/mongo`）

- **PostgreSQL（`pgx/v5`）**：按类型编译的 `internal/schema` 提取器将列式 `ItemBatch` 经泛型 `encodePGNullableSlice` + `UNNEST($1::...)` 批量写入，内置批内唯一键去重与 `ON CONFLICT (...) DO UPDATE` / `DO NOTHING`（**不变量 5**）。
- **MySQL 与 `MySQLDistributedLock`**：遵守 `max_allowed_packet` 与 `65535` 占位符上限的分块多行 `ON DUPLICATE KEY UPDATE` / `INSERT IGNORE`（支持死锁重试）；零 Redis `MySQLDistributedLock` 绑定独占 `*sql.Conn` 执行 `GET_LOCK`，经 `driver.ErrBadConn` 驱逐污染连接并在 `Renew` 取消时故障拒绝（`ErrLeaseLost`）。
- **SQL Frontier 与冷却存储**：`PostgresFrontier` / `MySQLFrontier`（`Ensure*FrontierSchema`）通过事务性 `FOR UPDATE SKIP LOCKED` 实现关系型 Mercator 队列，具备原子围栏令牌（**不变量 2**）、`NackDefer`（**不变量 3**）与分桶冷却；`PostgresCooldownStore` / `MySQLCooldownStore`（`Ensure*CooldownSchema`）经单调 `GREATEST` Upsert 持久化分布式 `HostBreaker` 冷却截止时间。
- **SQL 控制面存储**：`PostgresTaskStore` / `MySQLTaskStore`（`lease_until` 回收、`TaskLeaseExtender`、1:N `TaskChildTracker`）、`PostgresBatchStore` / `MySQLBatchStore`（`batch_version` CAS 围栏）及建表迁移助手（`migrations.go`）。
- **MongoDB（`ext/mongo`）**：MongoDB v2 分块 `BulkWrite` 列式 `MongoPipeline`，默认幂等 `ConflictUpsert` / `ConflictIgnore` 并提供环安全的 `bson:",inline"` 遍历。

## 5. 控制面 / 数据面与两阶段优雅关停（ADR-09、不变量 6）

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

- **崩溃恢复与 1:N 扇出**：`TaskCoordinator` 通过 `lease_until` 认领任务、经 `ReclaimExpired` 回收过期租约、经 `TaskLeaseExtender` 续期在途任务，并通过 `TaskChildTracker` 追踪 1:N `SeedBuilder` 子请求完成度。
- **批次围栏与门禁**：`BatchCoordinator` 结合 `DistributedLock`、CAS 围栏 `AdvanceBatch(spider, prevVersion)`、可选 `DependencyChecker` 与滚动 `Progress()` / `ETA`。
- **两阶段优雅关停（不变量 6）**：**阶段 1** 取消 `fetchCtx`（`SIGINT`/`SIGTERM`、`Engine.Stop` 或 `CrawlBudget` 触发），立即停止出队、投种与新下载；**阶段 2** 派生 `drainCtx := context.WithTimeout(context.WithoutCancel(ctx), ShutdownTimeout)` 完成在途解析、`ItemBuffer` 刷盘、`CommitBarrier` 结算（`AckBatch` -> Ack 后 `Filter.AddBatch`），并通过 `NackDefer` 退回未启动租约。

## 6. 线协议、SSOT 边界与热路径预算（ADR-08、ADR-12）

- **线协议与身份**：带版本 `WireEnvelope{Version: 1}` + 共享 `anansi.JSONMarshalOptions()`/`JSONUnmarshalOptions()`（`encoding/json/v2`）、`uuid.NewV7()`、`net/http.Header`、干净 URL 零分配 `fp1:` SHA-256 指纹（`fpCache`）、`ChromiumSecCHUA` GREASE 对齐以及 `SessionIDMetaKey` 会话隔离。
- **SSOT 安全与协议归属**：全部跨模块原语归属于零依赖根包 `anansi`（`RedactURL`、`DeriveProxyID`、`SanitizeURLError`、`SameOrigin`、`CanonicalOrigin`、`IsSensitiveAuthHeader`、`AccountHeaderKeys`、`StripSensitiveRedirectHeaders`、`CheckResponseContentType`、`CheckAllowedHost`、`ValidateHTTPURL`、`ResolveSafeDialer`、`IsCacheableRequest`/`IsCacheableResponse`/`ResponseCacheKey`、`StricterRateRule`/`EffectiveAdaptiveBounds` 及共享关闭/策略哨兵），杜绝跨模块复制粘贴。
- **纵深防御与续爬**：无 TOCTOU 的 `SafeDialer`（Happy Eyeballs、拒绝非 IPv6 `%` 区域后缀、重定向/代理/`TargetIP`/`Host` 全链路校验）与原子磁盘检查点（先 `ExportPending` + `ExportBucketCooldowns` 后 `ExportCheckpoints`）。

| 热路径 | 设计选型 | 预算 / 目标 |
| --- | --- | --- |
| 响应体缓冲区 | 分级 `sync.Pool`（`4KB`/`32KB`/`256KB`，归还上限 `<= 512KB`） | 常规页面接近零 GC 抖动 |
| HTTP 传输层 | 调优 `http.Transport`、`io.LimitReader`、池化 drain-before-close | TCP/TLS 连接复用率 > 95% |
| 指纹计算 | 干净 URL 零分配快速路径 + 原子 `fpCache` | 重复干净 URL 零堆分配 |
| 结构体 -> 列式 | 按类型编译的 `sync.Map` schema（`internal/schema`） | 预热后每行 0 次反射查找 |
| 字符串与映射 | `unique.Make` 驻留 + 64 分片 `sync.RWMutex` 映射 | 极低堆常驻；线性扩展 |
| Redis 与 DB 写入 | `EVALSHA` 批处理 + 本地 `ProxyPool` 快照；PG `UNNEST` / MySQL / Mongo 分块 Upsert | < 1 RTT/批；单 Worker 10k+ rows/s |

## 7. ADR、系统不变量与 AST 架构守卫

### 12 条架构决策记录（ADRs）
- **ADR-01**：`go.work` 多模块工作区；根模块 `anansi` 零重型外部依赖。
- **ADR-02**：Mercator 双层分桶 `Frontier`；Redis Hash Tag 分片 `{anansi:<spider>:s<shard>}`。
- **ADR-03**：两阶段限速：原子演练批量 GCRA（`PeekPacing`/`ReservePacing`）+ TTL 租约并发槽 ZSET + AIMD/`Retry-After`。
- **ADR-04**：`ProxyPool` 与 `RateLimiter` 零耦合，经 `EgressPlanner` Power-of-K 编排；`singleflight` + TTL/负缓存 DNS。
- **ADR-05**：禁止结构体嵌入 `context.Context`；显式传递 `ctx` + `*Scope`；Go 1.27 泛型方法与 `iter.Seq2[*Request, error]`。
- **ADR-06**：引用计数 `CommitBarrier` 协调 M:N 延迟 Ack；不可逆 `Filter.AddBatch` 仅在 Ack 后执行。
- **ADR-07**：列式 `ItemBatch` + `RawItems` + `TableName() string`（禁用 `[]map[string]any`）。
- **ADR-08**：带版本 `WireEnvelope` + `encoding/json/v2` + 标准库 `uuid.NewV7()` + `http.Header` + `fp1:` 指纹。
- **ADR-09**：控制面（`TaskCoordinator`/`BatchCoordinator`）与数据面（`Engine`）严格分离。
- **ADR-10**：确定性并发/时间测试（`testing/synctest` + `-race`）；外部集成测试置于 `//go:build integration` 之后。
- **ADR-11**：双模式 Redis BloomFilter（`BloomAuto` 探测并锁定、`BloomNative` 64 MiB Lua、`BloomRedisStack` `BF.*`）；不匹配即快速失败。
- **ADR-12**：热路径规范（`sync.Pool`、`sync.Map` schema、`unique.Make`、64 分片映射、调优 HTTP、`EVALSHA`、PG `UNNEST`/MySQL 分块 Upsert、`-benchmem`）。

### 六大系统不变量
1. 并发槽（`AcquireSlot`）**仅包裹** `Downloader.Download`（绝不包裹 `Sleep`/`Parse`/`ItemBuffer`），且在 Redis 中带 TTL 租约。
2. `AckBatch`、`NackBatch`、`ExtendBatch` 均在 Lua 中原子校验 `Lease.Token`（不匹配返回 `ErrLeaseLost`）。
3. `NackDefer` 绝不递增 `Lease.Failures`。
4. `Filter.AddBatch` 严格仅在 `Frontier.AckBatch` 成功后执行。
5. 内置数据库管线（`ext/sql`、`ext/mongo`）默认采用幂等 Upsert/Ignore 语义。
6. 两阶段优雅关停先取消 `fetchCtx`，再在受 `ShutdownTimeout` 约束的 `context.WithoutCancel` `drainCtx` 中排空。

### 8 条机械式 AST 架构守卫（`anansi/arch_guard_test.go`）
1. 根 `go.mod` 零第三方 `require` 指令（ADR-01）。
2. 严格单向 `ext/* -> root` 导入（豁免独立 `e2e/` 与 `benchmarks/`）。
3. 结构体中零 `context.Context` 字段（Go 禁令 #1，ADR-05）。
4. 零 `[]map[string]any` / `[]map[string]interface{}` 类型（Go 禁令 #2，ADR-07）。
5. 零 `reflect.MethodByName` 调用（Go 禁令 #3，ADR-12）。
6. 每个包级 `sync.Map` 必须附带显式 `// bounded:` 或 `// per-type:` 注释说明。
7. 根模块与全部 `ext/*` 生产 `.go` 文件严格 `<= 500` 行（目标 `<= 400`）。
8. 仓库根目录零 `.go` 文件（核心包统一置于 `anansi/`）。

## 8. 深入专题指南

- [AirSpider、Engine 与协调器](guide/spiders.md) — 运行模式、生命周期钩子、`Pause`/`Resume` 与控制面协调器。
- [限速、代理池与账号池](guide/rate-limit-egress.md) — `RateRule`、`EgressPlanner`、`ProxyPool`、`AccountPool` 与 `HostBreaker`。
- [去重、检查点与抓取预算](guide/dedup-checkpoint.md) — 活跃去重与历史去重、`BloomAuto`、磁盘检查点、深度、Robots 与 `CrawlBudget`。
- [软封禁、会话与 TLS 指纹](guide/anti-bot-sessions.md) — `*SoftBlockError`、`SessionPool`、`IdentityMiddleware`、`SafeDialer` 与 `ext/tls`。
- [JS 执行与无头浏览器（ext/js、ext/rod）](guide/browser-rod.md) — 三层 JS 栈（`ext/js` `sobek` 沙箱、`WithLightweightCDP`、隐身 Chromium `RenderDownloader`、`RenderSpec`、XHR、`StorageState` 与 `ssrfGuardProxy`）。
- [解析、Selector 与订阅源](guide/selector-parsing.md) — `ext/selector` CSS/XPath/JSON/正则、`JSONLD`、`MetaMap`、`Markdown` 与 Sitemap/RSS/Atom。
- [管线、增量与 Blob 存储](guide/pipelines-storage.md) — `ext/sql`、`ext/mongo`、`StreamPipeline`、`DeltaPipeline`、CSV/JSONL 轮转与 `BlobStore`。
- [运维、CLI 与测试](guide/ops-testing.md) — `NewAdminHandler`、延迟直方图、`cmd/anansi`、`testkit` VCR、`e2e/` 与 `benchmarks/soak`。
