# 实战示例总览

**模块：** `anansi`、`examples/*`（零依赖）与 `examples/ext/*` · **参考：** [模块、SPI 与错误速查](/zh-cn/reference/modules-spi.md)

Anansi Spider 提供**按场景分类的实战代码手册**与 **12 个可直接运行的完整示例**，覆盖单机 `AirSpider`、独立 `anansi.Client`、SQL/Mongo/文件数据入库、反爬指纹与动态页渲染以及多机分布式集群。

## 按场景直达

根据你的实际采集需求选择对应实战页——页面内所有 Go 代码片段均已通过 Go 1.27 真实编译校验：

| 场景分类 | 涵盖能力 | 实战页面 |
| :--- | :--- | :--- |
| **爬虫采集实战** | 最小单机 `AirSpider`、`MetaKey[T]` 翻页传参、GCRA 限速、POST 表单/JSON 与 `ParseCURL`、Sitemap/RSS 流式发现 | [爬虫采集实战](examples-crawling.md) |
| **数据入库实战** | MySQL 与 PostgreSQL 批量 Upsert、MongoDB `BulkWrite`、CSV/JSONL/Redis Streams、`DeltaPipeline`、O(1) 内存流式下载 | [数据入库实战](examples-storage.md) |
| **反爬与动态页实战** | 代理池/账号池/会话池协同、Chrome 150 TLS/HTTP2 与软封禁退避、纯 Go `ext/js` 沙箱、无头 Chromium 隐身渲染与 XHR 抓包 | [反爬与动态页实战](examples-antibot-js.md) |
| **分布式与续爬实战** | 磁盘断点续爬与抓取预算、纯 MySQL 零 Redis 分布式爬虫、Redis 多机集群爬虫、`BatchCoordinator` 定时批次与进度统计 | [分布式与续爬实战](examples-distributed.md) |

## 核心零依赖示例（`examples/*`）

所有核心示例**仅依赖 Go 1.27 标准库**，并在进程内自动启动本地 `127.0.0.1` HTTP 服务，克隆仓库后即可离线运行：

| 示例 | 场景与核心 API | 运行命令 |
| :--- | :--- | :--- |
| [**`air_spider` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/air_spider/main.go) | 最小单机 `AirSpider`、`SeedURLs`、`ExtractLinks`、`Response.JSON[T]`、`WithMemoryDedup`、`RateRule`、`JSONLPipeline` | `go run ./examples/air_spider` |
| [**`standalone_client` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/standalone_client/main.go) | Requests 风格 `anansi.Client`、`SafeDialer`、`IdentityMiddleware`、`BreakerMiddleware`、`SoftBlock` 识别与 `SessionPool` 淘汰 | `go run ./examples/standalone_client` |
| [**`control_plane_pipeline` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/control_plane_pipeline/main.go) | 控制面 `BatchCoordinator` + `TaskCoordinator` 泵送 `SeedTask` 至数据面 `Engine`，双写 `CSVPipeline` + `JSONLPipeline` | `go run ./examples/control_plane_pipeline` |
| [**`pagination_meta` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/pagination_meta/main.go) | 分类 → 分页列表 → 详情多级采集，演示强类型 `MetaKey[T]`、`BodyStream` + `FSBlobStore` 与 `ExceptionHandler`/`FailedHandler` | `go run ./examples/pagination_meta` |
| [**`resumable_checkpoint` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/resumable_checkpoint/main.go) | 两轮断点续爬：集成 `WithCheckpointDir`、`WithMemoryBloomDedup`、`WithMaxDepth`、`WithDepthPriority`、`WithCrawlBudget` 与按需 `WithRobotsGuard` | `go run ./examples/resumable_checkpoint` |
| [**`delta_sitemap` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/delta_sitemap/main.go) | 增量采集：组合 `ParseSitemap`/`ParseFeed`、`ConditionalFetchMiddleware`（`ETag`/`Last-Modified` → `304`）、`DeltaPipeline` 与 `MemoryFreshnessStore` | `go run ./examples/delta_sitemap` |
| [**`softblock_ops` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/softblock_ops/main.go) | 反爬与线上运维：`SoftBlock` + `SessionPool` + `HostBreaker`、`HealthMonitor` + `RateLimitedNotifier`、`Engine.Pause`/`Resume` 与只读 `NewAdminHandler` | `go run ./examples/softblock_ops` |

## 扩展子模块示例（`examples/ext/*`）

扩展模块示例位于独立模块（`examples/ext/go.mod`，不纳入根目录 `go.work`），严格保持根模块零外部依赖（ADR-01）：

| 示例 | 核心能力 | 前置条件 | 运行命令 |
| :--- | :--- | :--- | :--- |
| [**`selector_markdown` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/selector_markdown/main.go) | `ext/selector`：多字符集（GBK/UTF-8）CSS、XPath、JSONPath、正则、JSON-LD、`MetaMap` 与 GFM `Markdown` | 无（内置本地服务） | `(cd examples/ext && GOWORK=off go run ./selector_markdown)` |
| [**`tls_fingerprint` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/tls_fingerprint/main.go) | `ext/tls`：Chrome/Firefox/Safari TLS 与 HTTP/2 指纹、`FallbackDownloader`、`SafeDialer`、`SessionEvictor` | 无（内置本地 TLS 服务） | `(cd examples/ext && GOWORK=off go run ./tls_fingerprint)` |
| [**`rod_spa` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/rod_spa/main.go) | `ext/rod`：池化无头 Chromium、`RenderSpec` 交互、`StorageState` 登录态复用、XHR 抓包、PNG 截图与 SSRF 代理 | 本机已安装 Chromium / Chrome | `(cd examples/ext && GOWORK=off go run ./rod_spa)` |
| [**`distributed_redis` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/distributed_redis/main.go) | `ext/redis`：分片 Mercator `Frontier`、`BloomAuto`、GCRA + TTL 槽 `RateLimiter`、`ProxyPool`、`AccountPool`、`StreamPipeline` | Redis（`-redis`，默认 `127.0.0.1:6379`） | `(cd examples/ext && GOWORK=off go run ./distributed_redis -redis 127.0.0.1:6379)` |
| [**`sql_mongo_pipelines` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/sql_mongo_pipelines/main.go) | `ext/sql` 与 `ext/mongo`：Postgres `UNNEST` Upsert、MySQL 分块 Upsert、MongoDB v2 `BulkWrite` Upsert（不变量 5） | Postgres / MySQL / Mongo（`-backend`、`-dsn`） | `(cd examples/ext && GOWORK=off go run ./sql_mongo_pipelines -backend postgres -dsn "...")` |

> [!TIP]
> 运行 `examples/ext/*` 时请在 `examples/ext` 目录内附加 `GOWORK=off`（或执行 `GOWORK=off go -C examples/ext run ./<name>`）。传入 `-help` 可查看 `sql_mongo_pipelines` 的 `postgres` / `mysql` / `mongo` 参数。

## 场景与指南速查

| 业务需求 | 对应示例 | 深度指南 |
| :--- | :--- | :--- |
| 首个爬虫、POST JSON/表单提交、自定义请求头 | `air_spider`、`standalone_client` | [快速上手](quickstart.md) · [独立 HTTP 客户端](client.md) |
| 多级翻页、`MetaKey[T]`、`BodyStream` 流式读取、异常钩子 | `pagination_meta` | [请求、表单与路由](request-response.md) |
| 断点续爬检查点、Bloom/Expire 去重、抓取预算、按需 `robots.txt` | `resumable_checkpoint` | [去重与断点续爬](dedup-checkpoint.md) |
| 软封禁识别、会话池、代理池、账号池、TLS 指纹模拟 | `standalone_client`、`softblock_ops`、`tls_fingerprint` | [反爬、会话与 TLS 指纹](anti-bot-sessions.md) · [限速与代理池](rate-limit-egress.md) |
| 纯 Go JS 沙箱与无头 Chromium SPA 渲染 | `rod_spa` | [JS 沙箱与无头浏览器](browser-rod.md) |
| CSS/XPath/JSON-LD/Markdown、Sitemap 与增量 `DeltaPipeline` | `delta_sitemap`、`selector_markdown` | [页面解析与提取](selector-parsing.md) · [数据入库与文件下载](pipelines-storage.md) |
| 分布式 Redis 集群、SQL/Mongo 入库与控制面批次调度 | `control_plane_pipeline`、`distributed_redis`、`sql_mongo_pipelines` | [分布式爬虫 Engine](distributed-spider.md) · [运行模式与拓扑选型](/zh-cn/reference/execution-modes.md) · [模块、SPI 与错误速查](/zh-cn/reference/modules-spi.md) |
| 暂停/恢复、`/metrics` 运维端点、VCR 离线单测与 CLI 重放 | `softblock_ops` | [运维、CLI 与混沌测试](/zh-cn/reference/ops-testing.md) |

## 自包含单文件模板（`main.go`）

将下方单文件保存为 `main.go` 并执行 `go run main.go`，它会在进程内启动本地 HTTP 服务，使用 Ack 后去重与 GCRA 限速抓取 JSON 接口，并打印写入的 JSONL 记录：

<details class="anansi-fold">
<summary>展开完整自包含模板（<code>main.go</code>，111 行）</summary>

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

</details>

## 下一步

- [爬虫采集实战](examples-crawling.md) — 单机爬虫、翻页传参、POST 接口与 Sitemap/RSS 发现
- [数据入库实战](examples-storage.md) — MySQL、PostgreSQL、MongoDB、Redis Streams 与大文件流式下载
- [反爬与动态页实战](examples-antibot-js.md) — 代理/账号池、Chrome 150 TLS/HTTP2、纯 Go JS 沙箱与无头 Chromium
- [分布式与续爬实战](examples-distributed.md) — 断点续爬、纯 MySQL 集群、Redis 集群与定时批次调度
