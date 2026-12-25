# 请求与路由

**模块：** `github.com/ShellMonster/anansi-spider/anansi` · **GoDoc：** [pkg.go.dev](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

Anansi Spider 采用 Go 1.27 泛型方法、拉取式 `iter.Seq2` 种子迭代器、标准 `net/http.Header`，以及显式传入 `ctx` 与 `*anansi.Scope` 参数（严禁在结构体中保存 `context.Context`——ADR-05）。

## 构造请求与选项

`anansi.NewRequest` 分配按时间有序的 RFC 9562 `uuid.NewV7()` ID，并通过函数式 `RequestOption` 配置请求：

| 选项 | 默认值 | 行为说明 |
| :--- | :--- | :--- |
| `WithMethod(m)` | `"GET"` | 设置 HTTP 请求方法（`GET`、`POST`、`HEAD` 等） |
| `WithHandler(id)` | `""` | 指定响应分发的目标 `*anansi.Router` 处理器名称 |
| `WithPriority(p)` | `0` | 调度优先级——数值越小越先执行（`-10` 优先于 `0`） |
| `WithBucketKey(k)` | 派生主机名 | 覆盖 Mercator `Frontier` 与限速器的分桶键 |
| `WithHeader` / `WithHeaders` | `nil` | 设置单个请求头，或使用防御性克隆替换整个 `http.Header` |
| `WithBody(b)` | `nil` | 附加不可变请求体字节切片 |
| `WithBodyMode(mode)` | `BodyBuffered` | 选择整包内存缓冲 `resp.Body` 或 O(1) 内存流式 `anansi.BodyStream` |
| `WithFilterRepeat(bool)` | `true` | 控制该请求是否参与活跃队列与历史 `Filter` 去重 |
| `WithMaxRetries(n)` | 引擎默认 | 覆盖单条请求的最大重试次数 |
| `WithTimeout(d)` | 引擎默认 | 覆盖单次下载尝试的超时时间 |
| `WithRender` / `WithRenderWait` | `false` / `0` | 路由至 `RenderDownloader` 渲染，可选配置导航后等待时长 |
| `WithID` / `WithRootTaskID` | UUIDv7 / `""` | 指定确定性请求 ID，或关联控制面 `SeedTask` |

```go
package main

import (
	"context"
	"iter"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

var pageMetaKey = anansi.NewMetaKey[int]("page_num")

func buildSeedRequests(_ context.Context) iter.Seq2[*anansi.Request, error] {
	req := anansi.NewRequest(
		"https://example.com/api/items?page=1",
		anansi.WithHandler("api"),
		anansi.WithPriority(-5),
		anansi.WithTimeout(15*time.Second),
		anansi.WithFilterRepeat(true),
	)
	_ = req.SetMeta[int](pageMetaKey, 1)

	return anansi.SeedRequests(req)
}
```

如果只是普通 URL 列表，直接使用 `anansi.SeedURLs(urls, anansi.WithHandler("list"))` 即可。

## 多级翻页与 `MetaKey[T]`

强类型 `anansi.NewMetaKey[T]` 可经由 `WireEnvelope` JSON 编解码无损往返于本地检查点与 Redis `Frontier`，让你在 `category -> list -> detail` 多级路由间安全传递分类上下文与翻页游标。

<details class="anansi-fold">
<summary>展开完整多级翻页爬虫示例（121 行）</summary>

```go
package main

import (
	"context"
	"fmt"
	"iter"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type PageCursor struct {
	Category string `json:"category"`
	Page     int    `json:"page"`
	MaxPages int    `json:"max_pages"`
}

type DetailContext struct {
	Category string `json:"category"`
	ListPage int    `json:"list_page"`
}

var (
	cursorKey    = anansi.NewMetaKey[PageCursor]("page_cursor")
	detailCtxKey = anansi.NewMetaKey[DetailContext]("detail_ctx")
)

type CatalogItem struct {
	ID       int64  `anansi:"id,unique"`
	Category string `anansi:"category"`
	Title    string `anansi:"title,update"`
	ListPage int    `anansi:"list_page"`
}

func (CatalogItem) TableName() string { return "catalog_items" }

type listPagePayload struct {
	Items []struct {
		DetailURL string `json:"detail_url"`
	} `json:"items"`
	NextURL string `json:"next_url"`
}

type detailPayload struct {
	ID    int64  `json:"id"`
	Title string `json:"title"`
}

type PaginatedSpider struct{}

func (PaginatedSpider) Name() string { return "paginated-catalog" }

func (PaginatedSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	categories := []string{"electronics", "books"}
	reqs := make([]*anansi.Request, 0, len(categories))
	for _, cat := range categories {
		req := anansi.NewRequest(
			fmt.Sprintf("https://api.example.com/v1/%s?page=1", cat),
			anansi.WithHandler("list"),
			anansi.WithPriority(0),
		)
		_ = req.SetMeta[PageCursor](cursorKey, PageCursor{
			Category: cat,
			Page:     1,
			MaxPages: 5,
		})
		reqs = append(reqs, req)
	}
	return anansi.SeedRequests(reqs...)
}

func (PaginatedSpider) Register(r *anansi.Router) {
	r.Handle("list", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		cur, _ := resp.Request.Meta[PageCursor](cursorKey)
		pageData, err := resp.JSON[listPagePayload]()
		if err != nil {
			return err
		}

		// 以更高优先级扇出详情请求（-10 优先于 0 的列表页执行）
		for _, item := range pageData.Items {
			detailReq := anansi.NewRequest(
				item.DetailURL,
				anansi.WithHandler("detail"),
				anansi.WithPriority(-10),
			)
			_ = detailReq.SetMeta[DetailContext](detailCtxKey, DetailContext{
				Category: cur.Category,
				ListPage: cur.Page,
			})
			if err := scope.EmitRequest(detailReq); err != nil {
				return err
			}
		}

		// 未达 MaxPages 上限时继续调度下一页
		if pageData.NextURL != "" && cur.Page < cur.MaxPages {
			nextReq := anansi.NewRequest(pageData.NextURL, anansi.WithHandler("list"))
			_ = nextReq.SetMeta[PageCursor](cursorKey, PageCursor{
				Category: cur.Category,
				Page:     cur.Page + 1,
				MaxPages: cur.MaxPages,
			})
			return scope.EmitRequest(nextReq)
		}
		return nil
	})

	r.Handle("detail", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		meta, _ := resp.Request.Meta[DetailContext](detailCtxKey)
		detail, err := resp.JSON[detailPayload]()
		if err != nil {
			return err
		}
		return scope.EmitItem[CatalogItem](CatalogItem{
			ID:       detail.ID,
			Category: meta.Category,
			Title:    detail.Title,
			ListPage: meta.ListPage,
		})
	})
}
```

</details>

## 指纹（`fp1:`）与分桶控制

> [!NOTE]
> `Request.Fingerprint()` 基于 `Method + canonicalURL + sha256(Body)` 确定性计算 `"fp1:"` SHA-256 指纹（小写化协议/主机、剥离默认端口与 `#fragment`、排序 Query 参数），对干净 HTTP(S) URL 走零分配快路径。

```go
package main

import (
	"fmt"
	"net/http"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func buildCustomIdentityRequests() ([]*anansi.Request, error) {
	a := anansi.NewRequest("https://Example.COM:443/items?b=2&a=1#top")
	b := anansi.NewRequest("https://example.com/items?a=1&b=2")
	fpA, err := a.Fingerprint()
	if err != nil {
		return nil, err
	}
	fpB, err := b.Fingerprint()
	if err != nil {
		return nil, err
	}
	fmt.Printf("canonical match=%v fp=%s\n", fpA == fpB, fpA)

	// 为实时轮询接口关闭去重，并隔离到独立限速桶
	pollReq := anansi.NewRequest(
		"https://api.example.com/v1/ticker",
		anansi.WithMethod(http.MethodGet),
		anansi.WithID("ticker-live-slot"),
		anansi.WithBucketKey("api.example.com:ticker"),
		anansi.WithFilterRepeat(false),
		anansi.WithHandler("ticker"),
	)
	return []*anansi.Request{a, pollReq}, nil
}
```

## `Response` 与流式 `BodyStream`

`Response` 携带 `StatusCode`、`URL`（重定向后的最终地址）、`Headers`、`Body`、`BodyStream`、`Elapsed`、`EgressIP`、`TargetIP` 与 `FromCache`。

- **缓冲 JSON 解码**：`resp.JSON[T]()` 使用 Go 1.27 `encoding/json/v2`（`anansi.JSONUnmarshalOptions()`）解码；可通过 `resp.SetMaxJSONBytes(limit)` 限制最大 JSON 字节数（默认 `16 MiB`）。
- **流式响应体**：抓取大文件/PDF 时传入 `anansi.WithBodyMode(anansi.BodyStream)`，以 O(1) 内存读取 `resp.BodyStream`（务必 `defer resp.Close()`）。
- **零依赖辅助方法**：`resp.Text()`、`resp.Bytes()`、`anansi.ExtractLinks(resp)`、`anansi.ExtractAttrValues(resp, "img", "src")`、`anansi.ResolveURL(resp, href)`、`anansi.RegexFindFirst/All/Submatch`。

```go
package main

import (
	"context"
	"errors"
	"path"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type DownloadedAsset struct {
	SHA256    string `anansi:"sha256,unique"`
	SourceURL string `anansi:"source_url"`
	SizeBytes int64  `anansi:"size_bytes,update"`
	LocalPath string `anansi:"local_path,update"`
}

func (DownloadedAsset) TableName() string { return "assets" }

func registerStreamDownload(r *anansi.Router, blobs *anansi.FSBlobStore) {
	r.Handle("pdf_stream", func(ctx context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		defer resp.Close()
		if resp.BodyStream == nil {
			return errors.New("expected BodyStream; request must set anansi.WithBodyMode(anansi.BodyStream)")
		}
		meta, err := blobs.PutStream(ctx, path.Base(resp.URL), resp.BodyStream)
		if err != nil {
			return err
		}
		return scope.EmitItem[DownloadedAsset](DownloadedAsset{
			SHA256:    meta.SHA256,
			SourceURL: resp.URL,
			SizeBytes: meta.Size,
			LocalPath: meta.Path,
		})
	})
}
```

## `Router`、`Scope` 与提交语义

通过 `r.Handle("detail", fn)` 注册命名处理器。在 `HandlerFunc(ctx, scope, resp)` 中，`*anansi.Scope` 依托 `CommitBarrier` 协调 M:N 延迟 Ack（ADR-06）：

| 方法 | 行为说明 |
| :--- | :--- |
| `scope.EmitRequest(req)` | 发送子请求（自动继承 `parentDepth + 1`）；父请求 Ack 会等待子请求成功入队 |
| `scope.EmitItem[T](item)` | 缓冲强类型列式记录（`OpSave`）；父请求 Ack 会等待 `Pipeline.WriteBatch` 提交成功 |
| `scope.EmitUpdateItem[T](item, cols...)` | 发射局部更新记录（`OpUpdate`），仅更新 `cols`（或标记 `update` 的字段） |
| `scope.Fetch(ctx, req)` | 不经 `Frontier` 直接同步发起子请求（仍严格执行 `RobotsGuard` 与并发槽隔离） |
| `scope.AfterItems(fn)` / `scope.AfterRequests(fn)` | 注册仅在数据或子请求持久化提交后触发的回调 |

```go
package main

import (
	"context"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type Product struct {
	ID    int64   `anansi:"id,unique"`
	Price float64 `anansi:"price,update"`
}

func (Product) TableName() string { return "products" }

type apiResp struct {
	ID    int64   `json:"id"`
	Price float64 `json:"price"`
	Next  string  `json:"next"`
}

func registerRoutes(r *anansi.Router) {
	pageKey := anansi.NewMetaKey[int]("page_num")

	r.Handle("api", func(_ context.Context, s *anansi.Scope, resp *anansi.Response) error {
		resp.SetMaxJSONBytes(4 << 20)
		data, err := resp.JSON[apiResp]()
		if err != nil {
			return err
		}
		if page, ok := resp.Request.Meta[int](pageKey); ok && page < 10 && data.Next != "" {
			nextReq := anansi.NewRequest(data.Next, anansi.WithHandler("api"))
			_ = nextReq.SetMeta[int](pageKey, page+1)
			if err := s.EmitRequest(nextReq); err != nil {
				return err
			}
		}
		return s.EmitUpdateItem[Product](Product{ID: data.ID, Price: data.Price}, "price")
	})
}
```

## Spider 钩子与内置中间件

按需在 `Spider` 结构体上实现可选接口（`LifecycleHooks`、`RequestModifier`、`Validator`、`ExceptionHandler`、`FailedHandler`），或通过 `anansi.WithMiddleware(...)` / `anansi.WithClientMiddlewares(...)` 挂载内置中间件（均作用于 `Request.CloneForAttempt()` 副本）：

| 中间件 | 分类 | 行为说明 |
| :--- | :--- | :--- |
| `AllowedHostsMiddleware(hosts...)` | 安全 | 校验精确/通配主机白名单；不匹配时返回 `ErrHostNotAllowed` |
| `BreakerMiddleware(breaker, opts...)` | 韧性 | 触发主机指数退避冷却（本地 `ErrHostCoolingDown` 短路） |
| `IdentityMiddleware(picker, opts...)` | 反爬 | 注入一致性浏览器头（`ModeDocument`/`ModeFetch`/`ModeTransportOnly`）并按状态码轮换画像 |
| `AntiBotClassifierMiddleware(opts...)` | 反爬 | 默认 JSON 安全的软封禁分类器，针对 `429`/`403`/WAF 挑战返回 `*SoftBlockError` |
| `ResponseClassifierMiddleware(fn)` | 反爬 | 自定义响应分类钩子，识别业务或站点专属风控响应 |
| `ConditionalFetchMiddleware(store, opts...)` | 增量 | 自动附加 `If-None-Match`/`If-Modified-Since`，可选丢弃 `304 Not Modified` |
| `MemoryResponseCacheMiddleware(ttl, opts...)` | 缓存 | 内存响应缓存，内置 SSOT 认证/`Set-Cookie`/`BodyStream` 隔离守卫 |
| `BeforeRequest` / `DefaultHeadersMiddleware` / `SetHeadersMiddleware` / `HeaderFuncMiddleware` | 请求头 | 修改本次尝试请求副本或注入静态/动态 HTTP 请求头 |

```go
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type HookHandlers struct {
	logger *slog.Logger
}

func (h HookHandlers) OnException(
	_ context.Context,
	req *anansi.Request,
	resp *anansi.Response,
	err error,
) (*anansi.Request, error) {
	if errors.Is(err, anansi.ErrBlockedAddress) {
		return nil, anansi.Fatal(err)
	}
	if resp != nil && resp.StatusCode == http.StatusGone {
		return nil, anansi.ErrDrop
	}
	retryReq := req.CloneForAttempt()
	if retryReq.Headers == nil {
		retryReq.Headers = make(http.Header)
	}
	retryReq.Headers.Set("X-Retry-Fallback", "1")
	h.logger.Warn("scheduling retry", slog.String("id", req.ID), slog.String("url", anansi.RedactURL(req.URL)))
	return retryReq, anansi.Retry(err, anansi.WithRetryAfter(2*time.Second))
}
```

## 错误处置原语

| 返回值 | Engine 动作 |
| :--- | :--- |
| `anansi.ErrDrop` | 静默丢弃，不重试也不进入死信队列 |
| `anansi.Fatal(err)` | 不重试，立即转入死信队列 |
| `anansi.Retry(err, anansi.WithRetryAfter(d))` | 按显式退避延迟 `d` 重试 |
| `anansi.SoftBlock(reason, opts...)` | 触发重试，并联动 AIMD 降速、代理惩罚与会话淘汰 |

## 下一步

- [独立客户端](client.md) — 在爬虫循环之外复用下载器与中间件栈
- [去重与检查点](dedup-checkpoint.md) — 配置 Ack 后去重、磁盘检查点与深度/抓取预算
- [模块与 SPI 速查](../recipes.md) — 查看全部哨兵错误在 `Engine` 与 `Client` 中的处置策略
