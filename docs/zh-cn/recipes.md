# 模块与接口速查

**模块范围：** 根包 `anansi` + 7 个 `ext/*` 子模块 · **GoDoc：** [pkg.go.dev/github.com/ShellMonster/anansi-spider](https://pkg.go.dev/github.com/ShellMonster/anansi-spider)

本页汇总全部 8 个 Go 模块、核心扩展接口（SPI）与内置后端矩阵、预定义错误与重试策略（Sentinel Errors），以及工作区校验命令。完整可运行代码与分主题实战请查阅 [实战示例](guide/examples.md) 及下方各专题指南。

## 全部 8 个模块与 GoDoc 索引

| 模块 | 导入路径与 GoDoc | 核心能力 |
| :--- | :--- | :--- |
| **根模块 `anansi`** | [`github.com/ShellMonster/anansi-spider/anansi`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi) | 零依赖 Go 1.27 核心接口、`Engine`、`AirSpider`、`Client`、`SafeDialer`、`HTTPDownloader`、`FallbackDownloader`、`EgressPlanner`、`SessionPool`、`HostBreaker`、`AntiBotClassifierMiddleware`、`DeltaPipeline`、`FSBlobStore`、`CSVPipeline`、`JSONLPipeline`、`NewAdminHandler`、`RobotsGuard`、`ParseCURL`、`ParseSitemap`/`ParseFeed`、`testkit` |
| **`ext/redis`** | [`github.com/ShellMonster/anansi-spider/ext/redis`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/redis) | 分片 Mercator `Frontier`、双模式 `BloomFilter`（`BloomAuto`/`BloomNative`/`BloomRedisStack`）、`ExpireFilter`、GCRA + TTL 槽 `RateLimiter`、`ProxyPool`、`AccountPool`、`CooldownStore`、`DistributedLock`、`DeadLetterSink`、`ResponseCache`、`FreshnessStore`、`RobotsStore`、`StreamPipeline`、`RedisPolicyProvider` |
| **`ext/sql`** | [`github.com/ShellMonster/anansi-spider/ext/sql`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/sql) | PostgreSQL（`pgx/v5` `UNNEST` Upsert）与 MySQL 分块 Upsert 列式管线、关系型 `PostgresFrontier`/`MySQLFrontier`、`PostgresCooldownStore`/`MySQLCooldownStore`、控制面 `TaskStore`/`BatchStore` 及会话级 `MySQLDistributedLock` |
| **`ext/mongo`** | [`github.com/ShellMonster/anansi-spider/ext/mongo`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/mongo) | MongoDB v2 分块 `BulkWrite` 列式批量入库管线，默认幂等 Upsert/Ignore，支持 `WithAutoEnsureUniqueIndex` 与防循环 `bson:",inline"` 展开 |
| **`ext/tls`** | [`github.com/ShellMonster/anansi-spider/ext/tls`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/tls) | 单引擎 `bogdanfinn/tls-client` `Downloader`，内置 Chrome 144–154 / Firefox / Safari 浏览器画像、自定义 JA3 + Akamai HTTP/2 指纹、SSOT 请求头排序、`SafeDialer` 对齐与 `SessionEvictor` |
| **`ext/rod`** | [`github.com/ShellMonster/anansi-spider/ext/rod`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/rod) | 池化无头 Chromium `RenderDownloader`、单次独立隐身 `BrowserContext`、本地 `SafeDialer` SSRF 防护代理、`RenderSpec`、`StorageState`、隔离世界隐身与 `WithLightweightCDP` |
| **`ext/selector`** | [`github.com/ShellMonster/anansi-spider/ext/selector`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/selector) | 惰性多字符集 HTML 解码（`utf-8`/`gbk`/`gb18030`/`big5`/`shift_jis`）、共享 DOM CSS/XPath、`gjson`、缓存正则、`JSONLD()`、`MetaMap()` 与长度可控的 GFM `Markdown()` |
| **`ext/js`** | [`github.com/ShellMonster/anansi-spider/ext/js`](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/js) | 纯 Go 零 CGO `grafana/sobek` JS `Sandbox`，每次执行独立隔离 VM，提供超时看门狗、栈深/脚本/输出上限、`ExtractGlobal[T]`、`EvalJSON[T]` 与 `Call` |

> [!NOTE]
> 根模块 `github.com/ShellMonster/anansi-spider` 严格保持**零外部依赖**（ADR-01）。全部 7 个 `ext/*` 均为独立 `go.mod` 子模块，按统一版本同步发布（如 `v0.1.0` 与 `ext/<name>/v0.1.0`），并单向依赖根包 `anansi`。

## 核心扩展接口（SPI）与内置后端矩阵

| 接口契约 | 内存 / 标准库实现（`anansi`） | 分布式 / 扩展模块后端 |
| :--- | :--- | :--- |
| **`Frontier`** | `MemoryFrontier`（支持 `WithCheckpointDir` 断点续爬） | `ext/redis.Frontier`（分片 Mercator）、`ext/sql.PostgresFrontier`、`ext/sql.MySQLFrontier` |
| **`Filter`** | `MemorySetFilter`、`MemoryBloomFilter` | `ext/redis.BloomFilter`（`BloomAuto`/`Native`/`RedisStack`）、`ext/redis.ExpireFilter` |
| **`RateLimiter`** | `MemoryRateLimiter`（GCRA + AIMD） | `ext/redis.RateLimiter`（Lua 批量 GCRA + ZSET TTL 槽 + AIMD） |
| **`ProxyPool`** | `MemoryProxyPool` | `ext/redis.ProxyPool`（本地原子快照缓存 + 可选 HTTP 定时刷新） |
| **`AccountPool`** | `MemoryAccountPool` | `ext/redis.AccountPool`（Lua 令牌校验独占租约、日配额、工作时段） |
| **`CooldownStore`** | 进程内 `HostBreaker` 冷却表 | `ext/redis.CooldownStore`、`ext/sql.PostgresCooldownStore`、`ext/sql.MySQLCooldownStore` |
| **`DistributedLock`** | 单进程协调器 | `ext/redis.DistributedLock`、`ext/sql.MySQLDistributedLock` |
| **`Downloader`** | `HTTPDownloader`、`FallbackDownloader` | `ext/tls.Downloader`、`ext/rod.RenderDownloader` |
| **`Pipeline`** | `ConsolePipeline`、`CSVPipeline`、`JSONLPipeline`、`DeltaPipeline` | `ext/sql.PostgresPipeline`、`ext/sql.MySQLPipeline`、`ext/mongo.MongoPipeline`、`ext/redis.StreamPipeline` |
| **`BlobStore`** | `FSBlobStore`（O(1) 内存内容寻址） | 可自定义对象存储实现 `anansi.BlobStore` |

## 预定义错误与重试策略

| 预定义错误 / 类型 | 触发场景 | Engine 与 Client 处置方式 |
| :--- | :--- | :--- |
| **`anansi.ErrDrop`** | Handler、`ModifyRequest` 或中间件主动放弃当前请求 | 静默丢弃；不重试、不入死信队列、不扣代理或账号评分 |
| **`anansi.Fatal(err)`** | 不可恢复的业务或参数校验错误 | 不重试、不降级；直接转入 `DeadLetterSink` |
| **`anansi.Retry(err, ...)`** | 业务代码显式要求重试（可选 `WithRetryAfter(d)`） | 在重试次数上限内重试；优先遵守 `RetryAfter`，否则走指数退避 |
| **`*anansi.SoftBlockError`** | `AntiBotClassifierMiddleware`、`ResponseClassifierMiddleware` 或 `Validator` 检出软封禁 | 转为 `*RetryError`；联动 AIMD 降速、惩罚代理并淘汰受损会话；`Defer=true` 时走 `NackDefer` 软封禁自动退避（不扣重试次数，不变量 3） |
| **`anansi.ErrHostCoolingDown`** | 本地 `BreakerMiddleware` 直接短路（未发出网络请求） | 不触发降级，`Client` 快速失败；`Engine` 走 `NackDefer` + `CooldownBucket`，绝不误伤代理池或账号池 |
| **`anansi.ErrBlockedAddress`** | `SafeDialer` 拦截私网、回环、云元数据 IP 或内网后缀 | 策略拒绝：不重试、不降级（`IsTLSHandshakeError` 返回 `false`）、不扣出口评分 |
| **`anansi.ErrHostNotAllowed`** | `AllowedHostsMiddleware` / `CheckAllowedHost` 域名不在白名单内 | 策略拒绝：不重试、不降级、不扣出口评分 |
| **`anansi.ErrDisallowedContentType`** | `CheckResponseContentType` 拦截非允许的响应 MIME 类型 | 策略拒绝：不重试、不降级、不扣出口评分 |
| **`anansi.ErrRobotsDisallowed`** | 显式开启的 `RobotsGuard` 禁止抓取（或严格模式下规则拉取失败） | 策略拒绝：不重试、不降级、不扣出口评分 |
| **`anansi.ErrLeaseLost`** | `AckBatch`/`NackBatch`/`ExtendBatch` 校验租约令牌过期（防止旧节点超时后误提交，不变量 2） | 不重试；Worker 安全中止该过期租约的后续结算 |
| **组件已关闭错误**（`Err*Closed`，如 `ErrEngineClosed`、`ErrDownloaderClosed`、`ErrClientClosed`、`ErrPipelineClosed`、`ErrDeadLetterSinkClosed`、`ErrFrontierClosed`、`ErrFilterClosed`、`ErrRateLimiterClosed`、`ErrProxyPoolClosed`、`ErrAccountPoolClosed`） | 组件调用 `Close()` 后仍继续发起操作 | 不重试、不降级；快速失败且不污染代理池与账号池 |

## 工作区、发布与集成测试命令

在根模块与全部 7 个 `ext/*` 子模块上分别以 `go.work` 工作区模式和独立 `GOWORK=off` 模式执行 `go vet` 与 `go test -race`，同时运行发布门禁与混沌压测：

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
> 修改任意 `ext/*` 子模块时，除了默认 `go.work` 测试外，务必补跑 `GOWORK=off` 验证，避免下游用户单独引入该子模块时出现 `go.mod` 依赖缺失或意外跨模块引用。

### 集成测试套件（`//go:build integration`）

| 模块 | 前置条件 / 环境变量 | 运行命令 |
| :--- | :--- | :--- |
| **`ext/redis`** | `PATH` 中的本地 `redis-server` 或 `ANANSI_TEST_REDIS_ADDR` | `(cd ext/redis && go test -race -tags=integration -count=1 -v ./...)` |
| **`ext/sql`** | `ANANSI_TEST_PG_DSN` 与/或 `ANANSI_TEST_MYSQL_DSN` | `(cd ext/sql && go test -race -tags=integration -count=1 -v ./...)` |
| **`ext/mongo`** | `ANANSI_TEST_MONGO_URI` | `(cd ext/mongo && go test -race -tags=integration -count=1 -v ./...)` |
| **`ext/rod`** | 本机已安装 Chrome / Chromium 可执行文件 | `(cd ext/rod && go test -race -tags=integration -count=1 -v ./...)` |
| **`ext/tls`** | 可直连公网的实时 TLS 测试环境 | `(cd ext/tls && go test -race -tags=integration -count=1 -v ./...)` |

## 指南总索引

- **快速开始**：[快速上手](guide/quickstart.md) · [实战示例](guide/examples.md)
- **核心抓取**：[轻量爬虫 AirSpider](guide/air-spider.md) · [分布式爬虫 Engine](guide/distributed-spider.md) · [任务爬虫 TaskCoordinator](guide/task-spider.md) · [批次爬虫 BatchCoordinator](guide/batch-spider.md) · [请求、表单与路由](guide/request-response.md) · [独立 HTTP 客户端](guide/client.md) · [去重与断点续爬](guide/dedup-checkpoint.md)
- **流控、反爬与 JS**：[限速与代理池](guide/rate-limit-egress.md) · [反爬、会话与 TLS 指纹](guide/anti-bot-sessions.md) · [JS 沙箱与无头浏览器](guide/browser-rod.md)
- **解析与存储**：[页面解析与提取](guide/selector-parsing.md) · [数据入库与文件下载](guide/pipelines-storage.md) · [常用开发工具](guide/utilities.md)
- **运维与参考**：[运行模式与拓扑选型](reference/execution-modes.md) · [运维、CLI 与混沌测试](reference/ops-testing.md) · [架构设计 v5](architecture.md) · [常见问题](guide/faq.md)
