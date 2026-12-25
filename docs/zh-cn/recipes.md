# 模块与 SPI 速查

**模块范围：** 根包 `anansi` + 7 个 `ext/*` 子模块 · **GoDoc：** [pkg.go.dev/github.com/ShellMonster/anansi-spider](https://pkg.go.dev/github.com/ShellMonster/anansi-spider)

本页汇总全部 8 个 Go 模块、SPI 契约与内置后端矩阵、哨兵错误处置策略以及工作区验证命令。可运行的端到端代码与专项详解请查阅 [示例与食谱](guide/examples.md) 及下方各主题指南。

## 全部 8 个模块与 GoDoc 索引

| 模块 | 导入路径与 GoDoc | 核心能力 |
| :--- | :--- | :--- |
| **根模块 `anansi`** | [`github.com/ShellMonster/anansi-spider/anansi`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi) | 零依赖 Go 1.27 SPI、`Engine`、`AirSpider`、`Client`、`SafeDialer`、`HTTPDownloader`、`FallbackDownloader`、`EgressPlanner`、`SessionPool`、`HostBreaker`、`AntiBotClassifierMiddleware`、`DeltaPipeline`、`FSBlobStore`、`CSVPipeline`、`JSONLPipeline`、`NewAdminHandler`、`RobotsGuard`、`ParseCURL`、`ParseSitemap`/`ParseFeed`、`testkit` |
| **`ext/redis`** | [`github.com/ShellMonster/anansi-spider/ext/redis`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/redis) | 分片 Mercator `Frontier`、双模式 `BloomFilter`（`BloomAuto`/`BloomNative`/`BloomRedisStack`）、`ExpireFilter`、GCRA + TTL 槽 `RateLimiter`、`ProxyPool`、`AccountPool`、`CooldownStore`、`DistributedLock`、`DeadLetterSink`、`ResponseCache`、`FreshnessStore`、`RobotsStore`、`StreamPipeline`、`RedisPolicyProvider` |
| **`ext/sql`** | [`github.com/ShellMonster/anansi-spider/ext/sql`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/sql) | PostgreSQL（`pgx/v5` `UNNEST` Upsert）与 MySQL 分块 Upsert `Pipeline`、关系型 `PostgresFrontier`/`MySQLFrontier`、`PostgresCooldownStore`/`MySQLCooldownStore`、控制面 `TaskStore`/`BatchStore` 及会话级 `MySQLDistributedLock` |
| **`ext/mongo`** | [`github.com/ShellMonster/anansi-spider/ext/mongo`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/mongo) | MongoDB v2 分块 `BulkWrite` 列式 `Pipeline`，默认幂等 Upsert/Ignore，支持 `WithAutoEnsureUniqueIndex` 与防循环 `bson:",inline"` 展开 |
| **`ext/tls`** | [`github.com/ShellMonster/anansi-spider/ext/tls`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/tls) | 单引擎 `bogdanfinn/tls-client` `Downloader`，内置 Chrome 144–154 / Firefox / Safari 画像、自定义 JA3 + Akamai HTTP/2 指纹、SSOT 请求头顺序、`SafeDialer` 对齐与 `SessionEvictor` |
| **`ext/rod`** | [`github.com/ShellMonster/anansi-spider/ext/rod`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/rod) | 池化无头 Chromium `RenderDownloader`、单次独立隐身 `BrowserContext`、本地 `SafeDialer` SSRF 防护代理、`RenderSpec`、`StorageState`、隔离世界隐身与 `WithLightweightCDP` |
| **`ext/selector`** | [`github.com/ShellMonster/anansi-spider/ext/selector`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/selector) | 惰性多字符集 HTML 解码（`utf-8`/`gbk`/`gb18030`/`big5`/`shift_jis`）、共享 DOM CSS/XPath、`gjson`、缓存正则、`JSONLD()`、`MetaMap()` 与有界 GFM `Markdown()` |
| **`ext/js`** | [`github.com/ShellMonster/anansi-spider/ext/js`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/js) | 纯 Go 零 CGO `grafana/sobek` JS `Sandbox`，每次调用全新隔离 VM，提供超时看门狗、栈深/脚本/输出上限、`ExtractGlobal[T]`、`EvalJSON[T]` 与 `Call` |

> [!NOTE]
> 根模块 `github.com/ShellMonster/anansi-spider` 严格保持**零外部依赖**（ADR-01）。全部 7 个 `ext/*` 均为独立 `go.mod` 子模块，按统一版本同步打标（如 `v0.1.0` 与 `ext/<name>/v0.1.0`），并单向依赖根包 `anansi`。

## SPI 契约与内置后端矩阵

| SPI 契约 | 内存 / 标准库实现（`anansi`） | 分布式 / 扩展模块后端 |
| :--- | :--- | :--- |
| **`Frontier`** | `MemoryFrontier`（支持 `WithCheckpointDir`） | `ext/redis.Frontier`（分片 Mercator）、`ext/sql.PostgresFrontier`、`ext/sql.MySQLFrontier` |
| **`Filter`** | `MemorySetFilter`、`MemoryBloomFilter` | `ext/redis.BloomFilter`（`BloomAuto`/`Native`/`RedisStack`）、`ext/redis.ExpireFilter` |
| **`RateLimiter`** | `MemoryRateLimiter`（GCRA + AIMD） | `ext/redis.RateLimiter`（Lua 批量 GCRA + ZSET TTL 槽 + AIMD） |
| **`ProxyPool`** | `MemoryProxyPool` | `ext/redis.ProxyPool`（本地原子快照缓存 + 可选 HTTP 刷新器） |
| **`AccountPool`** | `MemoryAccountPool` | `ext/redis.AccountPool`（Lua 围栏独占租约、日配额、工作时段） |
| **`CooldownStore`** | 进程内 `HostBreaker` 冷却表 | `ext/redis.CooldownStore`、`ext/sql.PostgresCooldownStore`、`ext/sql.MySQLCooldownStore` |
| **`DistributedLock`** | 单进程协调器 | `ext/redis.DistributedLock`、`ext/sql.MySQLDistributedLock` |
| **`Downloader`** | `HTTPDownloader`、`FallbackDownloader` | `ext/tls.Downloader`、`ext/rod.RenderDownloader` |
| **`Pipeline`** | `ConsolePipeline`、`CSVPipeline`、`JSONLPipeline`、`DeltaPipeline` | `ext/sql.PostgresPipeline`、`ext/sql.MySQLPipeline`、`ext/mongo.MongoPipeline`、`ext/redis.StreamPipeline` |
| **`BlobStore`** | `FSBlobStore`（O(1) 内存内容寻址） | 可自定义对象存储实现 `anansi.BlobStore` |

## 哨兵错误与引擎处置策略

| 哨兵 / 错误类型 | 触发条件 | Engine 与 Client 行为 |
| :--- | :--- | :--- |
| **`anansi.ErrDrop`** | Handler、`ModifyRequest` 或中间件主动丢弃请求 | 静默丢弃；不重试、不入 DLQ、不惩罚出口池 |
| **`anansi.Fatal(err)`** | 不可恢复的业务或校验错误 | 不可重试、不降级；直接转入 `DeadLetterSink` |
| **`anansi.Retry(err, ...)`** | 显式请求重试（可选 `WithRetryAfter(d)`） | 在重试预算内重试；优先遵循 `RetryAfter`，再走指数退避 |
| **`*anansi.SoftBlockError`** | `AntiBotClassifierMiddleware`、`ResponseClassifierMiddleware` 或 `Validator` | 解包为 `*RetryError`；联动 AIMD 降速、代理惩罚、会话淘汰；`Defer=true` 时走 `NackDefer`（不变量 3） |
| **`anansi.ErrHostCoolingDown`** | 本地 `BreakerMiddleware` 短路（无网络 I/O） | 不降级，`Client` 快速失败；`Engine` 走 `NackDefer` + `CooldownBucket`，绝不污染出口池 |
| **`anansi.ErrBlockedAddress`** | `SafeDialer` 拦截私网/回环/元数据 IP 或内网后缀 | 策略拒绝：不重试、不降级（`IsTLSHandshakeError` 返回 `false`）、不惩罚出口池 |
| **`anansi.ErrHostNotAllowed`** | `AllowedHostsMiddleware` / `CheckAllowedHost` 域名不匹配 | 策略拒绝：不重试、不降级、不惩罚出口池 |
| **`anansi.ErrDisallowedContentType`** | `CheckResponseContentType` 拒绝非允许 MIME 类型 | 策略拒绝：不重试、不降级、不惩罚出口池 |
| **`anansi.ErrRobotsDisallowed`** | 按需开启的 `RobotsGuard` 禁止访问（或 fail-closed 拉取失败） | 策略拒绝：不重试、不降级、不惩罚出口池 |
| **`anansi.ErrLeaseLost`** | `AckBatch`/`NackBatch`/`ExtendBatch` 围栏 Token 过期（不变量 2） | 不可重试；Worker 安全中止过期租约结算 |
| **已关闭哨兵**（`Err*Closed`，如 `ErrEngineClosed`、`ErrDownloaderClosed`、`ErrClientClosed`、`ErrPipelineClosed`、`ErrDeadLetterSinkClosed`、`ErrFrontierClosed`、`ErrFilterClosed`、`ErrRateLimiterClosed`、`ErrProxyPoolClosed`、`ErrAccountPoolClosed`） | 组件调用 `Close()` 后继续发起操作 | 不重试、不降级；快速失败且不污染出口池 |

## 工作区、发布与集成测试命令

在根模块与全部 7 个 `ext/*` 子模块上同时运行 `go vet` 与 `go test -race`（覆盖 `go.work` 与独立 `GOWORK=off` 两种模式），以及发布校验与混沌压测：

```bash
# 1. 根模块（含 AST 架构守卫、CLI 与核心示例构建）
go vet ./... && go test -race -count=1 ./...
go build ./cmd/anansi ./examples/...

# 2. 全部 7 个 ext/* 子模块（workspace 模式 + 独立 GOWORK=off 模式）
for mod in ext/redis ext/sql ext/rod ext/tls ext/selector ext/mongo ext/js; do
  (cd "$mod" && go vet ./... && go test -race -count=1 ./...)
  (cd "$mod" && GOWORK=off go vet ./... && GOWORK=off go test -race -count=1 ./...)
done

# 3. 发布门禁（ADR-01 零依赖根模块、ext/* 版本同步、GOWORK=off 测试）
./scripts/verify_release_tags.sh --check-current

# 4. 混沌长稳压测（429/WAF/慢速响应/连接重置/重定向/gzip + 资源上限）
(cd benchmarks && GOWORK=off go run ./soak -duration 10s -concurrency 8)
```

> [!TIP]
> 修改任意 `ext/*` 子模块时，除 `go.work` 模式外务必额外执行 `GOWORK=off` 校验，确保独立安装该子模块的下游用户不会遇到 `go.mod` 依赖缺失或意外跨模块引用。

### 集成测试套件（`//go:build integration`）

| 模块 | 前置条件 / 环境变量 | 运行命令 |
| :--- | :--- | :--- |
| **`ext/redis`** | `PATH` 中的本地 `redis-server` 或 `ANANSI_TEST_REDIS_ADDR` | `(cd ext/redis && go test -race -tags=integration -count=1 -v ./...)` |
| **`ext/sql`** | `ANANSI_TEST_PG_DSN` 与/或 `ANANSI_TEST_MYSQL_DSN` | `(cd ext/sql && go test -race -tags=integration -count=1 -v ./...)` |
| **`ext/mongo`** | `ANANSI_TEST_MONGO_URI` | `(cd ext/mongo && go test -race -tags=integration -count=1 -v ./...)` |
| **`ext/rod`** | 本机已安装 Chrome / Chromium 可执行文件 | `(cd ext/rod && go test -race -tags=integration -count=1 -v ./...)` |
| **`ext/tls`** | 可出网的实时 TLS 连接环境 | `(cd ext/tls && go test -race -tags=integration -count=1 -v ./...)` |

## 指南总索引

- **快速开始**：[快速上手](guide/quickstart.md) · [示例与食谱](guide/examples.md)
- **核心抓取**：[爬虫与运行模式](guide/spiders.md) · [请求与路由](guide/request-response.md) · [独立客户端](guide/client.md) · [去重与检查点](guide/dedup-checkpoint.md)
- **流控、反爬与 JS**：[限速与出口调度](guide/rate-limit-egress.md) · [反爬、会话与 TLS](guide/anti-bot-sessions.md) · [JS 与无头浏览器](guide/browser-rod.md)
- **解析与存储**：[选择器与 Feed](guide/selector-parsing.md) · [管线、增量与 Blob](guide/pipelines-storage.md) · [常用工具](guide/utilities.md)
- **运维与参考**：[运维、CLI 与测试](guide/ops-testing.md) · [架构设计 v5](architecture.md) · [常见问题](guide/faq.md)
