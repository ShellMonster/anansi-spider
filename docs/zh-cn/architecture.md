# Anansi Spider — Final v5 架构设计参考

Anansi Spider 是一款面向生产环境的分布式 Go 1.27 网络爬虫框架，采用零依赖核心接口（`package anansi`）、Mercator 双层调度、两阶段 GCRA + TTL 并发槽限速、解耦的 Power-of-K 代理出口调度、`CommitBarrier` Ack 后去重、列式 `ItemBatch` 批量入库管线，以及严格的控制面/数据面分离设计。

## 1. 端到端数据流

```mermaid
flowchart TB
    subgraph Scheduling ["1. 调度与代理出口"]
        Seed["Spider.Seed<br/>(iter.Seq2)"] --> FilterCheck["Filter.Contains<br/>(按需启用)"]
        FilterCheck --> Frontier["Frontier<br/>(Mercator)"]
        Frontier -->|"PopBatch"| Acct["Account /<br/>SessionPool"]
        Acct --> Egress["EgressPlanner<br/>(Power-of-K)"]
        ProxyPool["ProxyPool<br/>(快照缓存)"] -.->|"采样 K 个"| Egress
        RateLimiter["RateLimiter<br/>(GCRA + 槽位)"] -.->|"预留与槽位"| Egress
        Egress -.->|"NackDefer"| Frontier
    end

    subgraph Execution ["2. 下载与解析"]
        Downloader["中间件 -> Downloader<br/>(HTTP / ext/tls / ext/rod)"]
        Validator["Validator 与<br/>Router"]
        Handler["HandlerFunc<br/>(ctx, *Scope, *Response)"]
        DLQ["DeadLetterSink<br/>+ FailedHandler"]

        Downloader -->|"释放并发槽"| Validator
        Validator --> Handler
        Downloader -.->|"致命 / 达重试上限"| DLQ
    end

    subgraph Commit ["3. CommitBarrier 与 Ack 后去重"]
        ItemBuf["列式<br/>ItemBuffer"] -->|"刷盘"| Pipeline["Pipeline<br/>(PG / MySQL / Mongo / CSV)"]
        Pipeline -->|"已提交"| Barrier["CommitBarrier<br/>(引用计数 M:N)"]
        Barrier -->|"仅 Ack 后"| BloomAdd["Filter.AddBatch"]
        Barrier -->|"TaskEvents"| Listener["EventListener<br/>-> 控制面"]
    end

    Egress -->|"Attempt + 槽位"| Downloader
    Downloader -.->|"冷却退避"| Frontier
    Handler -->|"EmitRequest"| Barrier
    Handler -->|"EmitItem"| ItemBuf
    Barrier -.->|"子请求与 Ack"| Frontier
```

- **拉取种子与入队前去重**：通过拉模式迭代器 `iter.Seq2[*Request, error]`（`Spider.Seed`）产出种子，依次经过深度限制（`WithMaxDepth`、`WithDepthPriority`）、队列/在途活跃去重（`FilterRepeat`）以及按需启用的历史去重检查（`Filter.ContainsBatch`）。
- **前置校验与代理出口调度**：显式启用的 RFC 9309 `RobotsGuard` 会在 `AccountPool.Acquire`、`SessionPool.Acquire`、`EgressPlanner.Plan` 与 `AcquireSlot` 之前拦截违规请求；随后 `EgressPlanner` 从 `ProxyPool` 采样 `K` 个候选代理，解析 `[]RateConstraint`（`ScopeTargetIP` 通过 `internal/dns.Resolver` 的 `singleflight` + TTL/负缓存解析），经 `PeekPacing` 优选后由 `ReservePacing` 原子预留配额；遇到限速或出口打满时走 `NackDefer` 延迟回队，不扣减重试次数（**不变量 3**）。
- **并发槽隔离与后置 `Validator` 观测**：TTL 租约 `AcquireSlot` **仅包裹** `Downloader.Download`（**不变量 1**）；本地熔断短路（`ErrHostCoolingDown`）与策略拒绝/已关闭错误（`IsNonFallbackError`）既不污染代理与账号池，也不触发 `FallbackDownloader` 降级；`Validator.Validate` 位于 `ObserveOutcome`、`AccountPool.Report` 与 `SessionPool.RecordOutcome` **之前**执行，确保 `*SoftBlockError`（含 `AntiBotClassifierMiddleware` 配合 `WithSoftBlockDefer(true)` 触发的受 `WithMaxThrottleDefers` 约束的软封禁自动退避 `NackDefer`）能够及时驱动 AIMD 降速、代理降权与 `SessionEvictor` 会话淘汰。
- **`CommitBarrier` 与 Ack 后去重**：`CommitBarrier` 对列式 `ItemBuffer -> Pipeline` 落盘与子请求 `Frontier.PushBatch` 维护引用计数（同时捕获用户回调 panic 防止死锁），随后执行带原子令牌校验的 `Frontier.AckBatch`（防止旧节点超时后误提交，**不变量 2**），**严格在 Ack 成功后**才写入不可逆的 `Filter.AddBatch`（**不变量 4**），最后发出 `TaskCommitted` / `TaskDeadLettered` 控制面事件。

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
| `anansi/`（根 `go.mod`） | 纯 Go 1.27 标准库（零第三方 `require`）：核心接口契约、SSOT 安全与协议原语、`Engine`、`Client`、`CommitBarrier`、`EgressPlanner`、`SessionPool`、`SafeDialer`、`HTTPDownloader`、`FallbackDownloader`、文件/Blob 管线、断点续爬、运维接口与 `arch_guard_test.go`。 |
| `internal/*`（10 个包） | 零依赖内部工具包：`barrier`、`buffer`、`deltahash`、`dns`、`histogram`、`pool`、`ringcache`、`robots`、`schema`、`strutil`。 |
| `cmd/anansi/`、`testkit/` | CLI 工具（`inspect`、`replay`）与共享一致性测试、`ChaosServer`、故障与泄漏检测及 SSOT 脱敏 VCR 录制回放套件。 |
| `ext/redis` | 集群安全 Mercator `Frontier`、双模式 `BloomFilter`/`ExpireFilter`、GCRA + 并发槽 `RateLimiter`、`ProxyPool`、`AccountPool`、`CooldownStore`、`DistributedLock`、死信流、`ResponseCache`、`RedisPolicyProvider`、`FreshnessStore`、`RobotsStore`、`StreamPipeline`。 |
| `ext/sql` | PostgreSQL（`pgx/v5`）与 MySQL 列式批量入库管线、`PostgresFrontier`/`MySQLFrontier`（`FOR UPDATE SKIP LOCKED`）、`PostgresCooldownStore`/`MySQLCooldownStore`、控制面 Task/Batch 存储、`MySQLDistributedLock` 与建表迁移助手。 |
| `ext/rod` | 池化隐身无头 Chromium `RenderDownloader`：每次请求独立隐身 `BrowserContext`、`Page.createIsolatedWorld`、浏览器+页面双层 Worker 隐身、一致 `UserAgentMetadata`、`WithLightweightCDP` 支持、本地 `ssrfGuardProxy` 与 `RenderSpec`/XHR/截图/`StorageState`。 |
| `ext/tls` | 单引擎 `bogdanfinn/tls-client` HTTP/2/3 `Downloader`：Chrome 144–150 画像、SSOT 请求头排序、`CustomFingerprint`、`SafeDialer` 对齐、`ChromiumSecCHUA`、`EvictSession` 与 `IsTLSHandshakeError`。 |
| `ext/selector` | 多字符集 HTML/CSS（`goquery`）、XPath、JSON（`gjson`）、正则、`JSONLD()`、`MetaMap()`、字节可控的 GFM `Markdown()` 与 WHATWG 绝对链接提取。 |
| `ext/mongo` | MongoDB v2 分块 `BulkWrite` 列式 `MongoPipeline`（`ConflictUpsert`/`ConflictIgnore`，环安全 `bson:",inline"` 展开）。 |
| `ext/js` | 纯 Go 零 CGO 沙箱 ECMAScript 执行器（`grafana/sobek`）：每次调用独立隔离 VM、严格超时/栈深/字节预算、`EvalJSON`/`Call`/`ExtractGlobalJSON`。 |
| `e2e/`、`benchmarks/` | 位于 `go.work` 之外的独立跨模块 E2E/对抗测试、多规模基准与混沌长稳压测模块。 |

- **三层 JS 执行模型**：按页面渲染复杂度选用最轻量的执行层——**第一层**（`ext/js` 纯 Go `sobek` 沙箱，`< 10 MiB` 内存提取 SSR 首屏状态与纯 JS 签名）→ **第二层**（`ext/rod` `WithControlURL` + `WithLightweightCDP(true)` 接入 Lightpanda 等轻量 CDP 引擎）→ **第三层**（`ext/rod` 完整隐身无头 Chromium，具备隔离世界 DOM 查询、分层 Worker 隐身与 `ssrfGuardProxy`）。

## 3. Redis 键结构与 Lua 方案（`ext/redis`）

爬虫命名空间会经 `normalizeSpider` 转义 `%`、`{`、`}`，避免破坏 Redis Cluster Hash Tag。多键原子操作脚本统一收拢在 `ext/redis/lua/*.lua`（`//go:embed` 加载、`EVALSHA` 执行），并共享前置片段 `_common.lua`（单调 `PEXPIRE`）与 `_account_state.lua`。

### Mercator Frontier（`tag = {anansi:<spider>:s<shard>}`，`s = fnv64a(bucketKey) % Shards`）

| 键模式 | 类型 | 用途 |
| --- | --- | --- |
| `{tag}:frontier:schedule` | ZSET | 各分桶最早可抓取的毫秒时间戳（`CooldownBucket` 以 `O(log B)` 单调推后） |
| `{tag}:bucket:<bucketKey>:ready` | ZSET | Score 固定为 `0`；按字典序 `<16-hex-priority>:<16-digit-enq_seq>:<reqID>` 排列（无损 64 位优先级） |
| `{tag}:inflight`、`{tag}:delayed` | ZSET | 在途租约超时自动回收（`PopBatch`）与延迟/退避重试调度 |
| `{tag}:payload`、`{tag}:meta` | HASH | `WireEnvelope` JSON（`>= 4 KiB` 自动 gzip，上限 `64 MiB`）与 `token\|deliveries\|failures\|prioKey\|fp\|bucket` |
| `{tag}:active_fp`、`{tag}:bucket_cooldown` | HASH | 引用计数活跃去重表与分桶冷却截止毫秒时间戳 |
| `{tag}:token_seq`、`{tag}:enq_seq` | STRING | 分片内单调递增的租约校验令牌与 FIFO 入队序号 |

### 去重、限速、代理出口与辅助功能键

| 子系统 | 键模式 | 核心机制 |
| --- | --- | --- |
| **双模式 Bloom（ADR-11）** | `{anansi:<spider>:dedup}:{meta,bf:<shard>,bf:stack}` | `BloomAuto` 首次探测并锁定模式（`COMMAND INFO BF.MADD` + `HSETNX`）；`BloomNative` 使用 64 MiB 上限分片 `SETBIT` Lua；`BloomRedisStack` 使用 `BF.*`（不匹配即快速失败） |
| **`ExpireFilter`** | `{anansi:<spider>:expire_dedup}:zset` | 基于滑动窗口 TTL 的周期性去重 ZSET |
| **`RateLimiter`（ADR-03）** | `{anansi:<spider>:rl}:{gcra,slots}:<scope>:<key>` | 单槽原子预检 `PeekPacing`/`ReservePacing` GCRA + TTL 租约并发槽 ZSET + 软封禁 AIMD 反馈（`Observe`） |
| **`ProxyPool`（ADR-04）** | `{anansi:<spider>:proxy}:{pool,meta,host_cd,host_score}` | 本地原子快照缓存；按主机统计字段格式 `<len(proxyID)>:<proxyID>:<host>` |
| **`AccountPool`** | `{anansi:<spider>:accounts}:{data,config,state,host_cd,ids,seq}` | 单槽 Lua 令牌校验独占 TTL 租约、LRU `:ids`、每日配额、含夏令时的 `WorkHours`、冷却与无锁重登 |
| **`CooldownStore`** | `{anansi:<spider>:cooldown}:<sha256(host)>` | 原子单调 Lua 写入冷却截止时间与 `PEXPIRE`，跨节点共享 `HostBreaker` 域名冷却状态 |
| **`DistributedLock`** | `{anansi:<spider>:lock}:<key>` | `SET NX PX` + UUIDv7 令牌 Lua 续期与释放（过期返回 `ErrLeaseLost`）+ `StartWatchdog`（`ttl/3` 自动续租） |
| **`ResponseCache`** | `{anansi:<spider>:cache}:<key>` | 按 `anansi.ResponseCacheKey` 索引的 `WireEnvelope` STRING 缓存，内置认证/`Set-Cookie`/`BodyStream` 安全拦截 |
| **`FreshnessStore` / `RobotsStore`** | `{anansi:<spider>:freshness}:<sha256>`、`{anansi:<spider>:robots}:<sha256(origin)>` | 条件请求/增量新鲜度记录（`ETag`/`ContentHash`）与 RFC 9309 robots 规则缓存（`<= 512 KiB`） |
| **`StreamPipeline` / DLQ / Policy** | `{anansi:<spider>:items}:<tableName>`、`{anansi:<spider>:dlq}:stream`、`{anansi:<spider>:policy}:{rules,reload}` | 列式 `XADD`（`MAXLEN ~`）、`WireEnvelope` 死信流（字段 `w`）、基于 Pub/Sub 的策略热更新 `PolicyRegistry` |

## 4. SQL 与 MongoDB 持久化

- **PostgreSQL（`pgx/v5`）**：按结构体类型只编译一次的 `internal/schema` 提取器将列式 `ItemBatch` 经泛型 `encodePGNullableSlice` + `UNNEST($1::...)` 批量入库，内置批内唯一键去重与 `ON CONFLICT (...) DO UPDATE` / `DO NOTHING`（**不变量 5**）。
- **MySQL 与 `MySQLDistributedLock`**：按 `max_allowed_packet` 与 `65535` 占位符上限自动分块，执行多行 `ON DUPLICATE KEY UPDATE` / `INSERT IGNORE` 并内置死锁重试；零 Redis 的 `MySQLDistributedLock` 绑定独占 `*sql.Conn` 执行会话级 `GET_LOCK`，发现连接可能残留锁状态时通过 `driver.ErrBadConn` 主动驱逐，并在 `Renew` 取消时 fail-closed 返回 `ErrLeaseLost`。
- **SQL Frontier 与冷却存储**：`PostgresFrontier` / `MySQLFrontier`（`Ensure*FrontierSchema`）通过事务性 `FOR UPDATE SKIP LOCKED` 实现关系型 Mercator 队列，完整支持原子令牌防过期提交（**不变量 2**）、`NackDefer`（**不变量 3**）与分桶冷却；`PostgresCooldownStore` / `MySQLCooldownStore`（`Ensure*CooldownSchema`）经单调 `GREATEST` Upsert 持久化分布式 `HostBreaker` 冷却截止时间。
- **SQL 控制面存储**：`PostgresTaskStore` / `MySQLTaskStore`（支持 `lease_until` 宕机回收、`TaskLeaseExtender` 续租与 1:N `TaskChildTracker`）、`PostgresBatchStore` / `MySQLBatchStore`（基于 `batch_version` CAS 推进批次）及建表迁移助手（`migrations.go`）。
- **MongoDB（`ext/mongo`）**：MongoDB v2 分块 `BulkWrite` 列式 `MongoPipeline`，默认幂等 `ConflictUpsert` / `ConflictIgnore`，并对递归 `bson:",inline"` 指针嵌套做了环检测防护。

## 5. 控制面与两阶段优雅关停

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

- **宕机恢复与 1:N 扇出追踪**：`TaskCoordinator` 通过 `lease_until` 认领任务，借助 `ReclaimExpired` 自动回收超时未完成的租约、通过 `TaskLeaseExtender` 为长耗时任务续期，并由 `TaskChildTracker` 精确统计 1:N `SeedBuilder` 展开的所有子请求完成状态。
- **批次版本防冲突与门禁**：`BatchCoordinator` 结合 `DistributedLock`、CAS 原子推进 `AdvanceBatch(spider, prevVersion)`、可选前置 `DependencyChecker` 与滚动 `Progress()` / `ETA` 估算。
- **两阶段优雅关停（不变量 6）**：**阶段 1** 取消 `fetchCtx`（由 `SIGINT`/`SIGTERM`、`Engine.Stop` 或 `CrawlBudget` 触发），立刻停止出队、拉种与新下载；**阶段 2** 派生 `drainCtx := context.WithTimeout(context.WithoutCancel(ctx), ShutdownTimeout)`，在限定窗口内完成在途解析、`ItemBuffer` 落盘与 `CommitBarrier` 结算（`AckBatch` -> Ack 后 `Filter.AddBatch`），尚未启动的租约则经 `NackDefer` 安全归还队列。

## 6. 线协议、SSOT 与热路径预算

- **线协议与请求身份**：带版本号的 `WireEnvelope{Version: 1}` + 共享 `anansi.JSONMarshalOptions()`/`JSONUnmarshalOptions()`（`encoding/json/v2`）、`uuid.NewV7()`、`net/http.Header`、干净 URL 零分配 `fp1:` SHA-256 指纹（`fpCache`）、`ChromiumSecCHUA` GREASE 对齐，以及基于 `SessionIDMetaKey` 的会话隔离。
- **SSOT 安全与协议归属**：全部跨模块安全与协议原语统一收敛在零依赖根包 `anansi` 中（`RedactURL`、`DeriveProxyID`、`SanitizeURLError`、`SameOrigin`、`CanonicalOrigin`、`IsSensitiveAuthHeader`、`AccountHeaderKeys`、`StripSensitiveRedirectHeaders`、`CheckResponseContentType`、`CheckAllowedHost`、`ValidateHTTPURL`、`ResolveSafeDialer`、`IsCacheableRequest`/`IsCacheableResponse`/`ResponseCacheKey`、`StricterRateRule`/`EffectiveAdaptiveBounds` 以及共享预定义错误），彻底消除跨模块复制粘贴与逻辑漂移。
- **纵深防御与断点续爬**：防 DNS 重绑定（无 TOCTOU）的 `SafeDialer`（支持 Happy Eyeballs、拒绝非 IPv6 `%` 区域后缀、全链路覆盖重定向/代理/`TargetIP`/`Host` 校验）与原子磁盘断点落盘（先 `ExportPending` + `ExportBucketCooldowns`，再 `ExportCheckpoints`）。

| 热路径 | 设计选型 | 预算 / 目标 |
| --- | --- | --- |
| 响应体缓冲区 | 分级 `sync.Pool`（`4KB`/`32KB`/`256KB`，归还上限 `<= 512KB`） | 常规页面接近零 GC 抖动 |
| HTTP 传输层 | 调优 `http.Transport`、`io.LimitReader`、池化 drain-before-close | TCP/TLS 连接复用率 > 95% |
| 指纹计算 | 干净 URL 零分配快速路径 + 原子 `fpCache` | 重复干净 URL 零堆分配 |
| 结构体 -> 列式 | 按类型编译的 `sync.Map` schema（`internal/schema`） | 预热后每行 0 次反射查找 |
| 字符串与映射 | `unique.Make` 驻留 + 64 分片 `sync.RWMutex` 映射 | 极低堆常驻；多核线性扩展 |
| Redis 与 DB 写入 | `EVALSHA` 批处理 + 本地 `ProxyPool` 快照；PG `UNNEST` / MySQL / Mongo 分块 Upsert | < 1 RTT/批；单 Worker 10k+ rows/s |

## 7. 架构决策、系统不变量与 AST 守卫

### 12 条架构决策记录（ADRs）
- **ADR-01**：采用 `go.work` 多模块工作区；根模块 `anansi` 保持零重型外部依赖。
- **ADR-02**：Mercator 双层分桶 `Frontier`；Redis Cluster 按 Hash Tag `{anansi:<spider>:s<shard>}` 分片。
- **ADR-03**：两阶段限速：原子预检批量 GCRA（`PeekPacing`/`ReservePacing`）+ TTL 租约并发槽 ZSET + AIMD/`Retry-After` 反馈。
- **ADR-04**：`ProxyPool` 与 `RateLimiter` 零耦合，由 `EgressPlanner` 通过 Power-of-K 统一协同；DNS 解析经 `singleflight` + TTL/负缓存加速。
- **ADR-05**：禁止在结构体中嵌入 `context.Context`；显式传递 `ctx` + `*Scope`；全面使用 Go 1.27 泛型方法与 `iter.Seq2[*Request, error]`。
- **ADR-06**：通过引用计数 `CommitBarrier` 协调 M:N 延迟 Ack；不可逆的 `Filter.AddBatch` 仅在 Ack 成功后执行。
- **ADR-07**：采用列式 `ItemBatch` + `RawItems` + `TableName() string` 批量入库（禁用 `[]map[string]any`）。
- **ADR-08**：采用带版本号的 `WireEnvelope` + `encoding/json/v2` + 标准库 `uuid.NewV7()` + `http.Header` + `fp1:` canonical 指纹。
- **ADR-09**：控制面（`TaskCoordinator`/`BatchCoordinator`）与数据面（`Engine`）严格解耦。
- **ADR-10**：时间与并发敏感测试使用确定性的 `testing/synctest` + `-race`；外部服务集成测试统一置于 `//go:build integration` 之后。
- **ADR-11**：双模式 Redis BloomFilter（`BloomAuto` 首次探测锁定、`BloomNative` 64 MiB Lua、`BloomRedisStack` `BF.*`）；后端不匹配时立即报错，绝不静默降级。
- **ADR-12**：严格执行热路径性能规范（`sync.Pool`、`sync.Map` schema、`unique.Make`、64 分片映射、调优 HTTP、`EVALSHA`、PG `UNNEST`/MySQL 分块 Upsert、`-benchmem`）。

### 六大系统不变量
1. 并发槽（`AcquireSlot`）**仅包裹** `Downloader.Download`（绝不包裹 `Sleep`、解析或 `ItemBuffer`），且在 Redis 中自带 TTL 租约，节点宕机自动释放。
2. `AckBatch`、`NackBatch`、`ExtendBatch` 均在 Lua 中原子校验 `Lease.Token`，防止旧节点超时后误提交（令牌失效返回 `ErrLeaseLost`）。
3. 延迟重入队（`NackDefer`）绝不扣减重试次数（不递增 `Lease.Failures`）。
4. `Filter.AddBatch` 严格在 `Frontier.AckBatch` 成功后才执行，杜绝失败请求被永久误吞。
5. 内置数据库管线（`ext/sql`、`ext/mongo`）默认使用幂等 Upsert/Ignore，保障至少一次投递的数据安全。
6. 两阶段优雅关停先取消 `fetchCtx` 停抓新任务，再在受 `ShutdownTimeout` 约束的 `context.WithoutCancel` `drainCtx` 中排空在途请求与落盘任务。

### 8 条机械式 AST 架构守卫（`anansi/arch_guard_test.go`）
1. 根 `go.mod` 零第三方 `require` 指令（ADR-01）。
2. 严格单向 `ext/* -> root` 导入（仅豁免独立 `e2e/` 与 `benchmarks/`）。
3. 任意结构体中零 `context.Context` 字段（Go 禁令 #1，ADR-05）。
4. 零 `[]map[string]any` / `[]map[string]interface{}` 类型（Go 禁令 #2，ADR-07）。
5. 零 `reflect.MethodByName` 调用（Go 禁令 #3，ADR-12）。
6. 每个包级 `sync.Map` 必须附带显式 `// bounded:` 或 `// per-type:` 容量说明注释。
7. 根模块与全部 `ext/*` 生产 `.go` 文件严格 `<= 500` 行（日常保持 `<= 400` 行）。
8. 仓库根目录零 `.go` 文件（核心代码统一置于 `anansi/`）。

## 8. 深入专题指南

- [运行模式与拓扑选型](reference/execution-modes.md) — 四种运行模式、生命周期钩子、`Pause`/`Resume` 与控制面协调器。
- [限速与代理池](guide/rate-limit-egress.md) — `RateRule`、`EgressPlanner`、`ProxyPool`、`AccountPool` 与 `HostBreaker`。
- [去重与断点续爬](guide/dedup-checkpoint.md) — 活跃去重与历史去重、`BloomAuto`、磁盘断点续爬、深度限制、Robots 与 `CrawlBudget`。
- [反爬、会话与 TLS 指纹](guide/anti-bot-sessions.md) — `*SoftBlockError`、`SessionPool`、`IdentityMiddleware`、`SafeDialer` 与 `ext/tls`。
- [JS 沙箱与无头浏览器](guide/browser-rod.md) — 三层 JS 栈（`ext/js` `sobek` 沙箱、`WithLightweightCDP`、隐身 Chromium `RenderDownloader`、`RenderSpec`、XHR、`StorageState` 与 `ssrfGuardProxy`）。
- [页面解析与提取](guide/selector-parsing.md) — `ext/selector` CSS/XPath/JSON/正则、`JSONLD`、`MetaMap`、`Markdown` 与 Sitemap/RSS/Atom。
- [数据入库与文件下载](guide/pipelines-storage.md) — `ext/sql`、`ext/mongo`、`StreamPipeline`、`DeltaPipeline`、CSV/JSONL 轮转与大文件流式存储（`BlobStore`）。
- [运维、CLI 与混沌测试](reference/ops-testing.md) — `NewAdminHandler`、延迟直方图、`cmd/anansi`、`testkit` VCR、`e2e/` 与 `benchmarks/soak`。
- [模块与接口速查](recipes.md) — 全部 8 个模块、内置后端矩阵、预定义错误与工作区命令。
