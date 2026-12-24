# 实战示例总览

Anansi Spider 内置 **12 个可直接运行的实战示例**，完整覆盖单机 `AirSpider`、独立 `anansi.Client`、控制面 `BatchCoordinator`、泛型多级翻页、断点续爬检查点、增量站点地图、反爬与可观测性，以及全部 6 个扩展子模块（`ext/selector`、`ext/tls`、`ext/rod`、`ext/redis`、`ext/sql`、`ext/mongo`）。

## 核心零依赖示例（`examples/*`，无需外部服务）

所有核心示例**仅依赖 Go 1.27 标准库**，并在进程内自动拉起本地 `127.0.0.1` HTTP 测试服务，克隆仓库后即可离线直接运行：

| # | 示例名称 | 场景与核心 API | 运行命令 | 源码链接 |
| :--- | :--- | :--- | :--- | :--- |
| 1 | **`air_spider`** | 最小单机 `AirSpider`、`SeedURLs`、`ExtractLinks`、`Response.JSON[T]`、`WithMemoryDedup`、`RateRule`、`JSONLPipeline` | `go run ./examples/air_spider` | [`examples/air_spider/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/air_spider/main.go) |
| 2 | **`standalone_client`** | Requests 风格 `anansi.Client`、`SafeDialer`、`IdentityMiddleware`、`BreakerMiddleware`、`SoftBlock` WAF 分类与 `SessionPool` 淘汰 | `go run ./examples/standalone_client` | [`examples/standalone_client/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/standalone_client/main.go) |
| 3 | **`control_plane_pipeline`** | 控制面 `BatchCoordinator` + `TaskCoordinator` 泵送 `SeedTask` 至数据面 `Engine`，双写 `CSVPipeline` + `JSONLPipeline` | `go run ./examples/control_plane_pipeline` | [`examples/control_plane_pipeline/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/control_plane_pipeline/main.go) |
| 4 | **`pagination_meta`** | 分类 → 分页列表 → 详情多级抓取，演示强类型 `MetaKey[T]`（`SetMeta[T]`/`Meta[T]`）、`BodyStream` + `FSBlobStore` 与 `ExceptionHandler`/`FailedHandler` | `go run ./examples/pagination_meta` | [`examples/pagination_meta/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/pagination_meta/main.go) |
| 5 | **`resumable_checkpoint`** | 两轮断点续爬：集成 `WithCheckpointDir`、`WithMemoryBloomDedup`、`WithMaxDepth`、`WithDepthPriority`、`WithCrawlBudget` 与按需 `WithRobotsGuard` | `go run ./examples/resumable_checkpoint` | [`examples/resumable_checkpoint/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/resumable_checkpoint/main.go) |
| 6 | **`delta_sitemap`** | 增量抓取：组合 `SeedSitemap`/`SeedRSS`、`ConditionalFetchMiddleware`（`ETag`/`Last-Modified` → `304`）、`DeltaPipeline` 与 `MemoryFreshnessStore` | `go run ./examples/delta_sitemap` | [`examples/delta_sitemap/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/delta_sitemap/main.go) |
| 7 | **`softblock_ops`** | 反爬与 Day-2 运维：`SoftBlock` + `SessionPool` + `HostBreaker`、`HealthMonitor` + `RateLimitedNotifier`、动态 `Engine.Pause`/`Resume` 与只读 `NewAdminHandler`（`/metrics`） | `go run ./examples/softblock_ops` | [`examples/softblock_ops/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/softblock_ops/main.go) |

## 扩展子模块示例（`examples/ext/*`）

扩展模块示例位于独立的 Go 模块（`examples/ext/go.mod`，不纳入根目录 `go.work`），以严格保持根模块 `go.mod` 的零外部依赖约束（ADR-01）。请在 `examples/ext` 目录内配合 `GOWORK=off` 运行（或使用 `GOWORK=off go -C examples/ext run ./<name>`）：

| # | 示例名称 | 扩展模块与核心能力 | 前置条件 | 运行命令 | 源码链接 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 8 | **`ext/selector_markdown`** | `ext/selector`：多字符集（GBK/UTF-8）CSS、XPath、JSONPath、正则、JSON-LD、`MetaMap` 与面向 LLM 的 GFM `Markdown` 提取 | 无（内置本地服务） | `(cd examples/ext && GOWORK=off go run ./selector_markdown)` | [`examples/ext/selector_markdown/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/selector_markdown/main.go) |
| 9 | **`ext/tls_fingerprint`** | `ext/tls`：Chrome/Firefox/Safari TLS 与 HTTP/2 指纹模拟、`FallbackDownloader`（`IsTLSHandshakeError`）、`SafeDialer` 与 `SessionEvictor` | 无（内置本地 TLS 服务） | `(cd examples/ext && GOWORK=off go run ./tls_fingerprint)` | [`examples/ext/tls_fingerprint/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/tls_fingerprint/main.go) |
| 10 | **`ext/rod_spa`** | `ext/rod`：池化无头 Chromium、`RenderSpec` 滚动/点击动作、`StorageState` 登录态复用、XHR 捕获、PNG 截图与本地 `SafeDialer` SSRF 防护代理 | 本机已安装 Chromium / Chrome | `(cd examples/ext && GOWORK=off go run ./rod_spa)` | [`examples/ext/rod_spa/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/rod_spa/main.go) |
| 11 | **`ext/distributed_redis`** | `ext/redis`：分片 Mercator `Frontier`、双模式 `BloomFilter`（`BloomAuto`）、GCRA + TTL 槽 `RateLimiter`、`ProxyPool`、`AccountPool` 与 `StreamPipeline` | Redis（`-redis`，默认 `127.0.0.1:6379`） | `(cd examples/ext && GOWORK=off go run ./distributed_redis -redis 127.0.0.1:6379)` | [`examples/ext/distributed_redis/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/distributed_redis/main.go) |
| 12 | **`ext/sql_mongo_pipelines`** | `ext/sql` 与 `ext/mongo`：PostgreSQL `UNNEST` Upsert、MySQL 分块 Upsert 与 MongoDB v2 `BulkWrite` Upsert 管线（不变量 5） | Postgres / MySQL / MongoDB（`-backend` 与 `-dsn`） | `(cd examples/ext && GOWORK=off go run ./sql_mongo_pipelines -backend postgres -dsn "...")` | [`examples/ext/sql_mongo_pipelines/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/sql_mongo_pipelines/main.go) |

> `examples/ext` 刻意不纳入根目录 `go.work`，以确保根模块始终保持零依赖。运行扩展示例时请始终在 `examples/ext` 目录内附加 `GOWORK=off`（或执行 `GOWORK=off go -C examples/ext run ./<name>`）；为 `sql_mongo_pipelines` 传入 `-help` 可查看 `postgres` / `mysql` / `mongo` 参数用法。

## 按场景速查指南

根据你的业务目标，直达对应的实战示例与深度指南：

| 业务需求 | 对应示例 | 深度指南 |
| :--- | :--- | :--- |
| 首个爬虫、POST JSON/表单提交、自定义请求头 | `air_spider`、`standalone_client` | [快速上手](quickstart.md) · [独立 HTTP 客户端](client.md) |
| 多级翻页、`MetaKey[T]`、`BodyStream` 流式读取、错误钩子 | `pagination_meta` | [Request、Response 与路由](request-response.md) |
| 断点续爬检查点、Bloom/Expire 去重、抓取预算、按需 `robots.txt` | `resumable_checkpoint` | [去重、检查点与抓取预算](dedup-checkpoint.md) |
| 软封禁检测、会话池、代理池、账号池、TLS 指纹模拟 | `standalone_client`、`softblock_ops`、`ext/tls_fingerprint` | [软封禁、会话与 TLS 指纹](anti-bot-sessions.md) · [限速、代理池与账号池](rate-limit-egress.md) |
| 无头 Chromium SPA 登录复用、XHR 捕获、截图与 SSRF 防护 | `ext/rod_spa` | [无头浏览器（`ext/rod`）](browser-rod.md) |
| CSS/XPath/JSON-LD/Markdown 解析、Sitemap 与 `DeltaPipeline` 增量 | `delta_sitemap`、`ext/selector_markdown` | [解析、Selector 与订阅源](selector-parsing.md) · [管线、增量与 Blob 存储](pipelines-storage.md) |
| 分布式 Redis 集群、SQL/Mongo 管线与控制面调度 | `control_plane_pipeline`、`ext/distributed_redis`、`ext/sql_mongo_pipelines` | [AirSpider、Engine 与协调器](spiders.md) · [生产级实践示例](../recipes.md) |
| 暂停/恢复、`/metrics` 运维端点、VCR 离线单测与 CLI 重放 | `softblock_ops` | [运维、CLI 与测试](ops-testing.md) |

## 可直接复制运行的自包含模板

想把单文件保存为 `main.go` 后直接 `go run main.go` 体验？下面这个自包含示例会在进程内启动本地 HTTP 服务，使用 Ack 后去重与限速抓取 JSON 接口，并打印写入的 JSONL 结果：

```go
package main

import (
	"context"
	"fmt"
	"iter"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type Book struct {
	ID    int64  `anansi:"id,unique" json:"id"`
	Title string `anansi:"title,update" json:"title"`
	URL   string `anansi:"url" json:"url"`
}

func (Book) TableName() string { return "books" }

type bookAPI struct {
	ID    int64  `json:"id"`
	Title string `json:"title"`
}

type starterSpider struct {
	baseURL string
}

func (starterSpider) Name() string { return "starter-books" }

func (s starterSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs(
		[]string{s.baseURL + "/books/1", s.baseURL + "/books/2", s.baseURL + "/books/1"},
		anansi.WithHandler("book"),
	)
}

func (starterSpider) Register(r *anansi.Router) {
	r.Handle("book", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		payload, err := resp.JSON[bookAPI]()
		if err != nil {
			return err
		}
		return scope.EmitItem[Book](Book{
			ID:    payload.ID,
			Title: payload.Title,
			URL:   resp.URL,
		})
	})
}

func main() {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/books/", func(w http.ResponseWriter, r *http.Request) {
		id, _ := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/books/"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":%d,"title":"Anansi Handbook Vol. %d"}`, id, id)
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	outDir, err := os.MkdirTemp("", "anansi-starter-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(outDir)

	pipe := anansi.NewJSONLPipeline(outDir)
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		starterSpider{baseURL: "http://" + ln.Addr().String()},
		anansi.WithConcurrency(4),
		anansi.WithMemoryDedup(),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           20,
			Burst:          5,
			MaxConcurrency: 4,
		})),
		anansi.WithPipeline(pipe),
		anansi.WithPollInterval(20*time.Millisecond),
	)
	if err != nil {
		panic(err)
	}
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := eng.Start(ctx); err != nil {
		panic(err)
	}
	_ = pipe.Close()

	data, err := os.ReadFile(filepath.Join(outDir, "books.jsonl"))
	if err != nil {
		panic(err)
	}
	fmt.Print(string(data))
}
```

## 下一步

- 了解安装、POST JSON/表单提交与自定义请求头：[快速上手](quickstart.md)
- 查看生产级多模块配置与 CLI 命令：[生产级实践示例](../recipes.md)
- 深入 SPI 契约与六大系统不变量：[架构设计 v5](../architecture.md)
