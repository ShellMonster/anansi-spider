# Request、Response 与路由

Anansi Spider 采用 Go 1.27 泛型方法、拉取式 `iter.Seq2` 种子迭代器、标准 `net/http.Header`，以及显式传入 `ctx` 与 `*anansi.Scope` 参数（严禁在结构体中保存 `context.Context`——ADR-05）。

## 构造请求与类型安全元数据

`anansi.NewRequest` 会为每条请求分配按时间有序的 RFC 9562 `uuid.NewV7()` ID，并支持函数式选项（`WithID`、`WithMethod`、`WithHandler`、`WithPriority`、`WithBucketKey`、`WithHeader`、`WithHeaders`、`WithBody`、`WithBodyMode`、`WithFilterRepeat`、`WithMaxRetries`、`WithTimeout`、`WithRender`）。

- **优先级（Priority）**：数值越小越优先执行（例如 `0` 优先于 `10`）。
- **类型安全 `MetaKey[T]`**：经由 `WireEnvelope` JSON 编解码往返于本地检查点与 Redis `Frontier`，全程保持强类型安全。
- **规范化指纹（`fp1:`）**：`req.Fingerprint()` 计算 `"fp1:" + sha256(method + canonicalURL + sha256(body))`（规范化小写协议与主机名、剥离默认端口与 Fragment、排序 Query 参数），对干净的 HTTP(S) URL 走零分配快路径。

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

## 使用强类型 `SetMeta[T]` / `Meta[T]` 实现多级翻页

结合结构体类型与 `anansi.NewMetaKey[T]`，可在 `category -> list -> detail` 多级处理器之间无损传递分类上下文、翻页游标与父级元数据，并经由 `WireEnvelope` 安全往返于 Redis 与磁盘检查点：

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

## 规范化 `fp1:` 指纹、去重与分桶控制

`Request.Fingerprint()` 始终基于 `Method + canonicalURL + sha256(Body)` 确定性计算 `"fp1:"` SHA-256 指纹（排序 Query 参数、小写化协议与主机名、剥离默认端口与 Fragment），确保等价 URL 在多节点间一致去重。如需按请求细粒度控制去重、调度桶或请求标识：

- **`anansi.WithFilterRepeat(false)`**：让单条请求跳过活跃队列与历史 `Filter` 去重（例如实时轮询接口或显式重抓触发器）。
- **`anansi.WithBucketKey(key)`**：覆盖默认按主机名派生的 Mercator `Frontier` 与限速分桶键，为不同接口或租户提供独立调度与限速桶。
- **`anansi.WithID(id)`**：指定确定性请求 ID，替代自动生成的 UUIDv7。
- **VCR 键覆盖**：离线测试使用 VCR 磁带时，可通过 `testkit.WithVCRKeyFunc(...)` 自定义检索键而不影响生产 `fp1:` 指纹。

```go
package main

import (
	"fmt"
	"net/http"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func buildCustomIdentityRequests() ([]*anansi.Request, error) {
	// 规范化会把 Query 顺序差异与 Fragment 折叠为同一个 fp1: 指纹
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

## 处理 `Response` 与 `BodyStream` 大文件流式读取

`Response` 携带 `StatusCode`、`URL`（重定向后的最终地址）、`Headers`、`Body`、`BodyStream`、`Elapsed`、`EgressIP`、`TargetIP` 与 `FromCache`。

- **缓冲 JSON 解码**：`resp.JSON[T]()` 使用 Go 1.27 `encoding/json/v2` 与共享 `anansi.JSONUnmarshalOptions()` 解码。可通过 `resp.SetMaxJSONBytes(limit)` 限制单响应最大 JSON 字节数（默认 `16 MiB`）。
- **流式响应体（`BodyStream`）**：抓取大文件或媒体资源时传入 `anansi.WithBodyMode(anansi.BodyStream)`，下载器将跳过内存整包缓冲并暴露 `resp.BodyStream`（务必 `defer resp.Close()`），可直接对接 `FSBlobStore.PutStream`。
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

		// O(1) 内存流式落盘至内容寻址路径 <dir>/<sha256[:2]>/<sha256>.pdf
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

func newPDFStreamRequest(rawURL string) *anansi.Request {
	return anansi.NewRequest(
		rawURL,
		anansi.WithHandler("pdf_stream"),
		anansi.WithBodyMode(anansi.BodyStream),
	)
}
```

## `Router`、`Scope` 与延迟提交语义

通过 `r.Handle("detail", fn)` 在 `*anansi.Router` 上注册命名处理器。在 `HandlerFunc(ctx, scope, resp)` 中，`*anansi.Scope` 依托 `CommitBarrier` 协调 M:N 延迟 Ack（ADR-06）：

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

	r.Handle("api", func(ctx context.Context, s *anansi.Scope, resp *anansi.Response) error {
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

## 可选 Spider 钩子与 `ExceptionHandler` / `FailedHandler`

按需在 `Spider` 结构体上实现以下可选接口：

- **`LifecycleHooks`**：`OnStart(ctx)` 在播种和启动 Worker 前执行；`OnEnd(ctx)` 在阶段二排空完成后执行。
- **`RequestModifier`**：`ModifyRequest(ctx, req)` 在并发槽**之外**修改本次尝试克隆出的请求副本（不变量 1）。返回错误时按正常错误处理路径流转（`ErrDrop`、`Fatal`、重试）。
- **`Validator`**：`Validate(ctx, req, resp)` 在释放下载并发槽之后、调用 `EgressPlanner.ObserveOutcome` **之前**执行，因此返回 `anansi.SoftBlock(...)` 能及时惩罚受损代理与限速桶。
- **`ExceptionHandler` / `FailedHandler`**：分别观测可重试异常与最终死信失败（不可变的请求 ID 与指纹会在回调前先做快照）。
- **中间件（`anansi.WithMiddleware(...)`）**：按注册顺序包裹 `Downloader.Download`，作用于 `Request.CloneForAttempt()` 副本（内置 `AllowedHostsMiddleware`、`BreakerMiddleware`、`IdentityMiddleware`、`ConditionalFetchMiddleware`、`ResponseClassifierMiddleware`、`BeforeRequest`、`DefaultHeadersMiddleware`、`SetHeadersMiddleware`、`HeaderFuncMiddleware`、`MemoryResponseCacheMiddleware`）。

```go
package main

import (
	"context"
	"errors"
	"iter"
	"log/slog"
	"net/http"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type ResilientSpider struct {
	logger *slog.Logger
}

func (ResilientSpider) Name() string { return "resilient-spider" }

func (ResilientSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs([]string{"https://api.example.com/v1/feed"}, anansi.WithHandler("feed"))
}

func (ResilientSpider) Register(r *anansi.Router) {
	r.Handle("feed", func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
		return nil
	})
}

// OnException 在 NackRetry 调度前执行：可检查错误、修改或替换下一次重试请求，
// 或返回 ErrDrop / Fatal / Retry 覆盖默认重试策略。
func (s ResilientSpider) OnException(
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

	// 切换备用请求头，并显式指定 2 秒退避后重试
	retryReq := req.CloneForAttempt()
	if retryReq.Headers == nil {
		retryReq.Headers = make(http.Header)
	}
	retryReq.Headers.Set("X-Retry-Fallback", "1")
	s.logger.Warn("scheduling retry", slog.String("id", req.ID), slog.String("url", anansi.RedactURL(req.URL)), slog.Any("err", err))
	return retryReq, anansi.Retry(err, anansi.WithRetryAfter(2*time.Second))
}

// OnFailed 在重试耗尽或遇到 Fatal 错误、持久化写入 DeadLetterSink 之前触发。
func (s ResilientSpider) OnFailed(
	_ context.Context,
	req *anansi.Request,
	resp *anansi.Response,
	err error,
) error {
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	s.logger.Error(
		"request moved to dead-letter queue",
		slog.String("id", req.ID),
		slog.String("url", anansi.RedactURL(req.URL)),
		slog.Int("status", status),
		slog.Any("err", err),
	)
	return nil
}
```

## 错误处置原语

| 返回值 | Engine 动作 |
| :--- | :--- |
| `anansi.ErrDrop` | 静默丢弃，不重试也不进入死信队列 |
| `anansi.Fatal(err)` | 不重试，立即转入死信队列 |
| `anansi.Retry(err, anansi.WithRetryAfter(d))` | 按显式退避延迟 `d` 重试 |
| `anansi.SoftBlock(reason, opts...)` | 触发重试，并联动 AIMD 降速、代理惩罚与会话淘汰 |
