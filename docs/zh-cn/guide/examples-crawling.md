# 爬虫采集实战

**模块：** `anansi`（零外部依赖） · **可运行示例：** [`air_spider` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/air_spider/main.go) · [`pagination_meta` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/pagination_meta/main.go) · [`delta_sitemap` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/delta_sitemap/main.go)

本页整理了日常 HTTP 采集最常用的四个零依赖实战方案：最小单机 `AirSpider`、列表页到详情页的翻页与强类型传参、`POST` 表单/JSON 接口与 `ParseCURL` 导入，以及 O(1) 内存流式解析 Sitemap 和 RSS/Atom 订阅源。

## 1. 最小单机爬虫与 JSONL 输出

需要快速跑起一个轻量单机爬虫时，直接使用 `anansi.NewAirSpider`，配合内存 Ack 后去重（`WithMemoryDedup`）与分片 JSONL 文件写入即可：

```go
package main

import (
	"context"
	"iter"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type Article struct {
	URL   string `anansi:"url,unique" json:"url"`
	Title string `anansi:"title,update" json:"title"`
}

func (Article) TableName() string { return "articles" }

type quickSpider struct{ urls []string }

func (quickSpider) Name() string { return "quick-articles" }

func (s quickSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs(s.urls, anansi.WithHandler("article"))
}

func (quickSpider) Register(r *anansi.Router) {
	r.Handle("article", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		return scope.EmitItem[Article](Article{
			URL:   resp.URL,
			Title: anansi.CleanText(string(resp.Body)),
		})
	})
}

func runQuickSpider(ctx context.Context, seeds []string) error {
	pipe := anansi.NewJSONLPipeline("./out", anansi.WithJSONLMaxFileBytes(32<<20))
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		quickSpider{urls: seeds},
		anansi.WithConcurrency(8),
		anansi.WithMemoryDedup(),
		anansi.WithPipeline(pipe),
		anansi.WithPollInterval(25*time.Millisecond),
	)
	if err != nil {
		return err
	}
	defer eng.Close()
	return eng.Start(ctx)
}
```

## 2. 列表页翻页、强类型传参与 GCRA 限速

列表页向详情页和下一页传递分类、页码等上下文时，使用 Go 1.27 泛型方法 `Request.SetMeta[T]` / `Request.Meta[T]` 保证类型安全与序列化兼容，同时用 GCRA `RateRule` 精确控制单域速率与抖动：

```go
package main

import (
	"context"
	"fmt"
	"iter"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type ListMeta struct {
	Category string `json:"category"`
	Page     int    `json:"page"`
}

var listMetaKey = anansi.NewMetaKey[ListMeta]("list_meta")

type listPage struct {
	Items   []string `json:"items"`
	HasNext bool     `json:"has_next"`
}

type detailRecord struct {
	ID       string `anansi:"id,unique" json:"id"`
	Category string `anansi:"category,update" json:"category"`
	Title    string `anansi:"title,update" json:"title"`
}

func (detailRecord) TableName() string { return "catalog_items" }

type catalogSpider struct{ baseURL string }

func (catalogSpider) Name() string { return "catalog-pager" }

func (s catalogSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	req := anansi.NewRequest(s.baseURL+"/api/books?page=1", anansi.WithHandler("list"))
	_ = req.SetMeta(listMetaKey, ListMeta{Category: "books", Page: 1})
	return func(yield func(*anansi.Request, error) bool) { yield(req, nil) }
}

func (s catalogSpider) Register(r *anansi.Router) {
	r.Handle("list", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		meta, _ := resp.Request.Meta(listMetaKey)
		page, err := resp.JSON[listPage]()
		if err != nil {
			return err
		}
		for _, itemID := range page.Items {
			child := anansi.NewRequest(s.baseURL+"/api/items/"+itemID, anansi.WithHandler("detail"))
			if err := child.SetMeta(listMetaKey, meta); err != nil {
				return err
			}
			if err := scope.EmitRequest(child); err != nil {
				return err
			}
		}
		if page.HasNext {
			nextURL := fmt.Sprintf("%s/api/%s?page=%d", s.baseURL, meta.Category, meta.Page+1)
			nextReq := anansi.NewRequest(nextURL, anansi.WithHandler("list"))
			_ = nextReq.SetMeta(listMetaKey, ListMeta{Category: meta.Category, Page: meta.Page + 1})
			return scope.EmitRequest(nextReq)
		}
		return nil
	})
	r.Handle("detail", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		meta, _ := resp.Request.Meta(listMetaKey)
		item, err := resp.JSON[detailRecord]()
		if err != nil {
			return err
		}
		item.Category = meta.Category
		return scope.EmitItem[detailRecord](item)
	})
}

func newRateLimitedCatalogEngine(baseURL string) (*anansi.Engine, error) {
	return anansi.NewAirSpider(
		catalogSpider{baseURL: baseURL},
		anansi.WithConcurrency(6),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           5,
			Burst:          2,
			MaxConcurrency: 3,
			Jitter:         100 * time.Millisecond,
		})),
	)
}
```

## 3. POST 表单、JSON 接口与 cURL 导入

直接调用外部接口时可使用独立 `anansi.Client`（`PostForm`、`PostJSON` 与泛型 `resp.JSON[T]()`）；在爬虫中则可通过 `WithMethod` + `WithBody` 构造 POST 请求，或直接用 `anansi.ParseCURL` 导入浏览器 DevTools 复制的 cURL 命令：

```go
package main

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/url"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type SearchQuery struct {
	Keyword string `json:"keyword"`
	Page    int    `json:"page"`
}

type SearchResult struct {
	Total int      `json:"total"`
	IDs   []string `json:"ids"`
}

func fetchFormAndJSON(ctx context.Context) (SearchResult, *anansi.Request, error) {
	client, err := anansi.NewClient(anansi.WithClientTimeout(10 * time.Second))
	if err != nil {
		return SearchResult{}, nil, err
	}
	defer client.Close()

	// 1. 独立客户端提交 application/x-www-form-urlencoded 表单。
	formResp, err := client.PostForm(ctx, "https://api.example.com/login", url.Values{
		"grant_type": {"client_credentials"},
		"scope":      {"catalog:read"},
	})
	if err != nil {
		return SearchResult{}, nil, err
	}
	_ = formResp.StatusCode

	// 2. 独立客户端提交 JSON 并用泛型 Response.JSON[T]() 直接反序列化。
	jsonResp, err := client.PostJSON(ctx, "https://api.example.com/v1/search", SearchQuery{
		Keyword: "golang",
		Page:    1,
	})
	if err != nil {
		return SearchResult{}, nil, err
	}
	res, err := jsonResp.JSON[SearchResult]()
	if err != nil {
		return SearchResult{}, nil, err
	}

	// 3. 构造爬虫 POST JSON 请求，或直接解析浏览器 DevTools 复制的 cURL。
	body, err := json.Marshal(SearchQuery{Keyword: "crawler", Page: 2}, anansi.JSONMarshalOptions())
	if err != nil {
		return SearchResult{}, nil, err
	}
	_ = anansi.NewRequest(
		"https://api.example.com/v1/search",
		anansi.WithMethod(http.MethodPost),
		anansi.WithHeader("Content-Type", "application/json"),
		anansi.WithBody(body),
		anansi.WithHandler("search"),
	)
	curlReq, err := anansi.ParseCURL(
		`curl -X POST 'https://api.example.com/v1/search' -H 'Content-Type: application/json' -d '{"keyword":"anansi","page":1}'`,
		anansi.WithHandler("search"),
	)
	return res, curlReq, err
}
```

> [!TIP]
> `anansi.ParseCURL` 会自动校验目标 URL、HTTP 方法与请求头格式，并在解析完成后叠加你传入的 `RequestOption`（如 `WithHandler`、`WithTimeout`）。

## 4. Sitemap 与 RSS/Atom 增量发现

配合 `anansi.BodyStream` 使用 `anansi.ParseSitemap` 和 `anansi.ParseFeed`，可在 O(1) 恒定内存下流式遍历大型 `.xml` / `.xml.gz` 站点地图与 RSS/Atom 订阅源，只将更新时间满足条件的链接派发给详情页处理函数：

```go
package main

import (
	"context"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func registerDiscoveryHandlers(r *anansi.Router, since time.Time) {
	// 路由至 "sitemap" / "feed" 的种子请求必须附带 anansi.WithBodyMode(anansi.BodyStream)。
	// 流式解析 <urlset> 与 <sitemapindex>（自动识别 .xml.gz 压缩头）。
	r.Handle("sitemap", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		defer resp.BodyStream.Close()
		for entry, err := range anansi.ParseSitemap(resp.BodyStream, anansi.WithSitemapMaxEntries(50_000)) {
			if err != nil {
				return err
			}
			if entry.IsIndex {
				req := anansi.NewRequest(entry.Loc, anansi.WithHandler("sitemap"), anansi.WithBodyMode(anansi.BodyStream))
				if err := scope.EmitRequest(req); err != nil {
					return err
				}
				continue
			}
			if !entry.LastMod.IsZero() && entry.LastMod.Before(since) {
				continue
			}
			if err := scope.EmitRequest(anansi.NewRequest(entry.Loc, anansi.WithHandler("article"))); err != nil {
				return err
			}
		}
		return nil
	})

	// O(1) 内存流式解析 RSS 2.0 与 Atom 1.0 订阅源。
	r.Handle("feed", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		defer resp.BodyStream.Close()
		for entry, err := range anansi.ParseFeed(resp.BodyStream, anansi.WithFeedMaxBytes(10<<20)) {
			if err != nil {
				return err
			}
			if entry.Link == "" || (!entry.Published.IsZero() && entry.Published.Before(since)) {
				continue
			}
			if err := scope.EmitRequest(anansi.NewRequest(entry.Link, anansi.WithHandler("article"))); err != nil {
				return err
			}
		}
		return nil
	})
}
```

## 常用 API 速查

| 采集需求 | 核心 API | 说明 |
| :--- | :--- | :--- |
| 单机轻量爬虫 | `anansi.NewAirSpider` + `WithMemoryDedup` | 零外部依赖，严格遵守 Ack 后去重（不变量 4） |
| 父子页强类型传参 | `NewMetaKey[T]` + `SetMeta` / `Meta` | 基于 JSON v2 序列化，跨节点分布式同样安全 |
| 表单 / JSON / cURL | `Client.PostForm`、`Client.PostJSON`、`ParseCURL` | `resp.JSON[T]()` 直接解码为强类型结构体 |
| 增量链接发现 | `ParseSitemap`、`ParseFeed` + `BodyStream` | O(1) 内存流式解析，自动解压 `.xml.gz` |

## 下一步

- [数据入库实战](examples-storage.md) — 将采集结果写入 MySQL、PostgreSQL、MongoDB 或本地文件
- [请求、表单与路由](request-response.md) — 完整了解 `RequestOption`、`MetaKey[T]`、`BodyStream` 与异常钩子
- [页面解析与提取](selector-parsing.md) — 使用 `ext/selector` 进行多字符集 CSS/XPath/JSON-LD 提取
