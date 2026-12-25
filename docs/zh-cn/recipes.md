# 生产级实践、CLI 与开发测试指南

[English](../recipes.md) | 简体中文 · [返回 README](https://github.com/ShellMonster/anansi-spider/blob/main/README.zh-CN.md)

本文档汇总覆盖根模块 `anansi` 与全部 `ext/*` 扩展模块的 7 组可编译生产级实践、`cmd/anansi` 命令行工具参考，以及全量单元测试、发布校验与集成测试命令。

---

## 生产级实践示例

### 1. 独立 `anansi.Client`（浏览器 TLS 模拟 + 降级 + SSRF 防护）

无需启动完整爬虫引擎，即可将 `anansi.Client` 作为生产级浏览器 HTTP 客户端使用（也可通过 `client.HTTPClient()` 或 `client.RoundTripper()` 适配标准库生态）：

```go
safeDialer := anansi.NewSafeDialer(
	anansi.WithBlockPrivateHostSuffixes(true),
)

tlsDL := exttls.NewDownloader(
	exttls.WithSafeDialer(safeDialer),
	exttls.WithCookies(true),
)
defer tlsDL.Close()

httpDL := anansi.NewHTTPDownloader(
	anansi.WithSafeDialer(safeDialer),
	anansi.WithCookies(true),
)
defer httpDL.Close()

// 仅在确认为 TLS 握手错误时降级至标准库 HTTPDownloader
// （IsTLSHandshakeError 对 ErrBlockedAddress 返回 false，避免绕过 SSRF 防护）。
downloader, err := anansi.NewFallbackDownloader(
	[]anansi.Downloader{tlsDL, httpDL},
	anansi.WithFallbackWhen(func(_ *anansi.Request, _ *anansi.Response, err error) bool {
		return exttls.IsTLSHandshakeError(err)
	}),
)
if err != nil {
	panic(err)
}

breaker := anansi.NewHostBreaker(
	anansi.WithBreakerBase(5*time.Minute),
	anansi.WithBreakerMax(2*time.Hour),
)
picker := anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome))

client, err := anansi.NewClient(
	anansi.WithClientDownloader(downloader),
	anansi.WithClientMiddlewares(
		anansi.BreakerMiddleware(breaker),
		anansi.IdentityMiddleware(picker),
		anansi.BeforeRequest(func(_ context.Context, req *anansi.Request) error {
			if req.Headers == nil {
				req.Headers = make(http.Header)
			}
			req.Headers.Set("X-App-Trace", "anansi-client")
			return nil
		}),
	),
	anansi.WithClientTimeout(15*time.Second),
	anansi.WithClientMaxRetries(2),
)
if err != nil {
	panic(err)
}
defer client.Close()

resp, err := client.Get(ctx, "https://example.com")
if err != nil {
	panic(err)
}
defer resp.Close()
```

### 2. 反爬软封禁与粘性会话

使用 `ResponseClassifierMiddleware` 将 HTTP 200 WAF 挑战页或验证码拦截识别为可重试的 `*anansi.SoftBlockError`，并通过 `SessionPool` 联动 `SessionEvictor`（`ext/tls.Downloader.EvictSession`、`HTTPDownloader`、`ProfilePicker`）自动淘汰受损会话并轮换代理、Cookie 与 TLS 连接池：

```go
sessionPool := anansi.NewSessionPool(
	anansi.WithSessionMaxErrors(2),
	anansi.WithSessionPoolTTL(15*time.Minute),
	anansi.WithSessionEvictors(tlsDL, picker), // tlsDL 通过 EvictSession(id) 实现 SessionEvictor
)
defer sessionPool.Close()

classifyWAF := anansi.ResponseClassifierMiddleware(func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
	if strings.Contains(string(resp.Body), "Access Denied") {
		return anansi.SoftBlock(
			"waf interstitial",
			anansi.WithSoftBlockStatus(resp.StatusCode),
			anansi.WithSoftBlockCooldown(5*time.Second),
		)
	}
	return nil
})

// 挂载到 anansi.NewClient(..., anansi.WithClientSessionPool(sessionPool), anansi.WithClientMiddlewares(classifyWAF))
// 或 anansi.NewEngine(..., anansi.WithSessionPool(sessionPool), anansi.WithMiddleware(classifyWAF))
// 也可直接在 exttls.Downloader 上按会话 ID 手动驱逐：
tlsDL.EvictSession("sess-burned-1")
```

### 3. 交互式无头 Chromium 渲染（`ext/rod`）

为单条请求附加可经 `WireEnvelope` 序列化的 `RenderSpec`（DOM 等待、点击/输入/滚动、有界 XHR 捕获、截图）以及单次隐身隔离的临时 `StorageState`，同时借助进程内本地防护代理强制执行 `SafeDialer` SSRF 规则：

```go
renderDL := extrod.NewRenderDownloader(
	extrod.WithSafeDialer(anansi.NewSafeDialer()),
	extrod.WithPoolSize(4),
	extrod.WithDisableImages(true),
)
defer renderDL.Close()

req := anansi.NewRequest(
	"https://example.com/app",
	extrod.WithRenderSpec(extrod.RenderSpec{
		WaitSelector:        "#product-list",
		WaitSelectorTimeout: 10 * time.Second,
		Actions: []extrod.RenderAction{
			{Type: extrod.ActionScroll, ScrollY: 1200},
			{Type: extrod.ActionClick, Selector: "button.load-more"},
		},
		CaptureXHRPatterns:  []string{"/api/v1/items"},
		MaxXHRCaptures:      8,
		CaptureStorageState: true,
	}),
	extrod.WithStorageState(extrod.StorageState{
		Origin:       "https://example.com",
		LocalStorage: map[string]string{"locale": "en-US"},
	}),
)

resp, err := renderDL.Download(ctx, &anansi.Attempt{Request: req})
if err != nil {
	panic(err)
}
defer resp.Close()

xhrs := extrod.CapturedXHRs(resp)
exportedState, _ := extrod.ExportedStorageState(resp)
```

### 4. 多字符集解析、JSON-LD 与 LLM 友好 Markdown（`ext/selector`）

`ext/selector` 对每个文档仅执行一次惰性字符集探测与解码（支持 `gbk`/`gb18030`/`big5`/`shift_jis`/`utf-8`），统一提供 CSS、XPath、JSONPath（`gjson`）、正则、结构化元数据及有界 GFM Markdown 提取：

```go
doc := selector.New(resp, selector.WithMakeAbsoluteLinks(true))
title := doc.CSS("h1.title").First()
links := doc.CSS("article a").Links()
authors, err := doc.XPath("//meta[@name='author']/@content")
price := doc.JSONString("data.items.0.price")
emails, err := doc.Re(`[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}`)
jsonLD := doc.JSONLD()
meta := doc.MetaMap()
markdown := doc.Markdown(selector.WithMarkdownMainContentOnly(true))
```

### 5. 断点续爬、抓取预算与增量变更检测

组合原子 `WireEnvelope` 磁盘检查点、阶段一抓取预算（不变量 6）、深度控制及条件请求/增量过滤管线：

> **`robots.txt` 策略说明**：`RobotsGuard` **默认严格关闭**。仅在需要遵守目标站点 RFC 9309 规则时，通过 `anansi.WithRobotsGuard(...)` 显式开启。

```go
freshness := anansi.NewMemoryFreshnessStore() // 分布式环境可替换为 extredis.NewFreshnessStore(...)
defer freshness.Close()

basePipe := anansi.NewJSONLPipeline("./out")
defer basePipe.Close()

deltaPipe := anansi.NewDeltaPipeline(basePipe, freshness, anansi.WithDeltaTTL(7*24*time.Hour))
defer deltaPipe.Close()

eng, err := anansi.NewAirSpider(
	MySpider{},
	anansi.WithCheckpointDir("./checkpoints"),
	anansi.WithCheckpointInterval(30*time.Second),
	anansi.WithCrawlBudget(anansi.CrawlBudget{
		MaxRequests: 10_000,
		MaxItems:    5_000,
		MaxDuration: 30 * time.Minute,
	}),
	anansi.WithMaxDepth(3),
	anansi.WithDepthPriority(-10),
	anansi.WithMiddleware(anansi.ConditionalFetchMiddleware(freshness)),
	anansi.WithPipeline(deltaPipe),
	// 默认严格关闭，按需显式启用：
	// anansi.WithRobotsGuard(anansi.NewRobotsGuard(anansi.WithRobotsUserAgent("AnansiBot/1.0"))),
)
```

### 6. 分布式后端与自定义指纹（`ext/redis`、`ext/sql`、`ext/mongo`、`ext/tls`）

```go
// Redis Lua 围栏账号池（支持工作时段、日配额、独占租约与自动重登）
acctPool, err := extredis.NewAccountPool(extredis.AccountPoolConfig{
	Client:              rdb,
	Spider:              "articles",
	DefaultExclusiveTTL: 30 * time.Second,
})
defer acctPool.Close()

// Redis Streams 列式 ItemBatch 管线
streamPipe, err := extredis.NewStreamPipeline(extredis.StreamPipelineConfig{
	Client: rdb,
	Spider: "articles",
	MaxLen: 100_000,
})
defer streamPipe.Close()

// PostgreSQL UNNEST Upsert 与 MySQL 分块 Upsert 管线（遵循不变量 5 默认幂等）
pgPipe, err := extsql.NewPostgresPipeline(pgPool, extsql.PostgresPipelineConfig{
	ConflictPolicy: extsql.ConflictUpsert,
})
mysqlPipe, err := extsql.NewMySQLPipeline(mysqlDB, extsql.MySQLPipelineConfig{
	ConflictPolicy: extsql.ConflictUpsert,
})

// MongoDB v2 分块 BulkWrite Upsert 管线
mongoPipe, err := extmongo.NewMongoPipeline(
	mongoClient.Database("crawl"),
	extmongo.WithConflictPolicy(extmongo.ConflictUpsert),
	extmongo.WithAutoEnsureUniqueIndex(true),
	extmongo.WithMaxModelsPerBulk(1000),
)

// ext/tls 自定义 JA3 + Akamai HTTP/2 指纹
customTLS := exttls.NewDownloader(
	exttls.WithCustomFingerprint(exttls.CustomFingerprint{
		Name:                 "chrome-custom",
		JA3:                  "771,4865-4866-4867-49195-49199,0-23-65281-10-11-35-16-5-13-18-51-45-43-27-17513,29-23-24,0",
		AkamaiH2:             "1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p",
		GREASE:               true,
		PermuteExtensions:    true,
		CertCompressionAlgos: []string{"brotli"},
	}),
	exttls.WithBlockPrivateIPs(true),
)
if err := customTLS.Err(); err != nil {
	panic(err)
}
defer customTLS.Close()
```

### 7. 运维与测试工具：暂停恢复、管理端点、分片压缩输出、流式 Blob 与 VCR

```go
// 运行时流控（暂停拉取新租约，同时让在途解析与刷盘安全完成）
eng.Pause()
eng.Resume()

// 只读运维观测 HTTP 端点：/healthz、/stats、/batch、/metrics
admin := anansi.NewAdminHandler(
	anansi.WithAdminEngine(eng),
	anansi.WithAdminBearerToken(os.Getenv("ANANSI_ADMIN_TOKEN")),
)
_ = http.ListenAndServe("127.0.0.1:9090", admin)

// 按大小自动切分并开启 Gzip 压缩的 CSV 与 JSONL 管线
csvPipe := anansi.NewCSVPipeline("./out", anansi.WithCSVMaxFileBytes(64<<20), anansi.WithCSVGzip(true))
jsonlPipe := anansi.NewJSONLPipeline("./out", anansi.WithJSONLMaxFileBytes(64<<20), anansi.WithJSONLGzip(true))

// O(1) 内存内容寻址流式 Blob 存储（搭配 anansi.WithBodyMode(anansi.BodyStream) 使用）
blobs, err := anansi.NewFSBlobStore("./blobs", anansi.WithBlobMaxBytes(50<<20))
defer blobs.Close()
meta, err := blobs.PutStream(ctx, "report.pdf", resp.BodyStream)

// 基于 WireEnvelope 且经过 SSOT 脱敏的确定性 VCR 离线测试磁带
cassette, err := testkit.OpenCassette("testdata/catalog.vcr.jsonl", testkit.VCRRecordMissing)
defer cassette.Close()
recordedDL := cassette.Downloader(anansi.NewHTTPDownloader())
```

---

## 命令行工具（`cmd/anansi`）

```sh
# 打印 CLI 版本与 Go 运行时信息
go run ./cmd/anansi version

# 校验并去重 JSONL 死信（DLQ）或请求文件
go run ./cmd/anansi replay -input deadletters.jsonl -validate-only

# 规范化并去重输出新的重放文件（添加 -wire 可封装为 WireEnvelope JSON）
go run ./cmd/anansi replay -input deadletters.jsonl -output replay.jsonl

# 直接通过 AirSpider 重放已校验请求并将结果写入 JSONL 目录
go run ./cmd/anansi replay -input deadletters.jsonl -execute -out-dir ./replay-out -concurrency 4

# 检查 DLQ、磁盘检查点或 testkit VCR 磁带文件（输出 URL 脱敏后的摘要与样本）
go run ./cmd/anansi inspect -file ./checkpoints/checkpoint.json -kind auto -limit 10
```

---

## 开发、测试与集成测试套件

### 启用 Git Hooks（每次克隆执行一次）

```sh
git config core.hooksPath .githooks
```

### 全量单元测试、静态检查与发布校验（全部 8 个模块）

```sh
# 根模块（包含 AST 架构守卫、CLI 与示例构建）
go vet ./...
go test -race -count=1 ./...
go build ./cmd/anansi ./examples/...

# 全部 7 个扩展子模块（workspace 模式）
for mod in ext/redis ext/sql ext/rod ext/tls ext/selector ext/mongo ext/js; do
  (cd "$mod" && go vet ./... && go test -race -count=1 ./...)
done

# 独立 GOWORK=off 校验（根模块及所有 ext/* 子模块）
GOWORK=off go vet ./... && GOWORK=off go test -race -count=1 ./...
for mod in ext/redis ext/sql ext/rod ext/tls ext/selector ext/mongo ext/js; do
  (cd "$mod" && GOWORK=off go vet ./... && GOWORK=off go test -race -count=1 ./...)
done

# 校验 ADR-01 零依赖根模块、ext/* 版本对齐及 GOWORK=off 测试
./scripts/verify_release_tags.sh --check-current

# 运行混沌长稳压测（覆盖 429/WAF/慢速响应/连接重置/重定向/gzip 及 Goroutine/堆内存/FD 上限）
(cd benchmarks && GOWORK=off go run ./soak -duration 10s -concurrency 8)
```

### 集成测试套件（`//go:build integration`）

- **Redis（`ext/redis`）**：若 `PATH` 中存在 `redis-server` 会自动拉起临时实例，也可通过 `ANANSI_TEST_REDIS_ADDR` 指定外部地址：
  ```sh
  (cd ext/redis && go vet -tags=integration ./... && go test -race -tags=integration -count=1 -v ./...)
  ```
- **SQL（`ext/sql`）**：配置 `ANANSI_TEST_PG_DSN` 和/或 `ANANSI_TEST_MYSQL_DSN`：
  ```sh
  (cd ext/sql && go vet -tags=integration ./... && go test -race -tags=integration -count=1 -v ./...)
  ```
- **无头浏览器（`ext/rod`）**：使用本机安装的 Chromium/Chrome：
  ```sh
  (cd ext/rod && go vet -tags=integration ./... && go test -race -tags=integration -count=1 -v ./...)
  ```
- **TLS 指纹模拟（`ext/tls`）**：实网 TLS 指纹验证：
  ```sh
  (cd ext/tls && go vet -tags=integration ./... && go test -race -tags=integration -count=1 -v ./...)
  ```
- **MongoDB（`ext/mongo`）**：配置 `ANANSI_TEST_MONGO_URI`：
  ```sh
  (cd ext/mongo && go vet -tags=integration ./... && go test -race -tags=integration -count=1 -v ./...)
  ```

---

## 相关文档

- [README](https://github.com/ShellMonster/anansi-spider/blob/main/README.zh-CN.md) — 概览、安装、快速开始与核心基准测试摘要。
- [架构设计 v5](architecture.md) — SPI 契约、Redis 键/Lua 布局与六大系统不变量。
- [性能基准报告](https://github.com/ShellMonster/anansi-spider/blob/main/benchmarks/RESULTS.md) — 完整多规模与微基准测试报告。
- [工程规范手册](https://github.com/ShellMonster/anansi-spider/blob/main/AGENTS.md) — ADR-01..ADR-12、Go 禁令、SSOT 原则与 PR 流程。
