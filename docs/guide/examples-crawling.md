# Crawling & Pagination

**Module:** `anansi` (zero external dependencies) · **Runnable Demos:** [`air_spider` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/air_spider/main.go) · [`pagination_meta` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/pagination_meta/main.go) · [`delta_sitemap` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/delta_sitemap/main.go)

This page provides four copy-paste-ready patterns for everyday HTTP crawling with zero third-party dependencies: a minimal single-node `AirSpider`, multi-page list-to-detail pagination with typed `MetaKey[T]` context, POST form/JSON APIs and DevTools `ParseCURL` imports, and O(1)-RAM Sitemap/RSS incremental discovery.

## 1. Minimal AirSpider with JSONL Output

Use `anansi.NewAirSpider` when you want a self-contained single-node crawler with in-memory scheduling, post-Ack deduplication (`WithMemoryDedup`), and rotated JSONL file output:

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

## 2. Pagination with Typed MetaKey & GCRA

Pass structured parent context (category, page number, cursor) across list → detail hops with Go 1.27 generic `Request.SetMeta[T]` / `Request.Meta[T]`, while keeping per-domain throughput bounded with GCRA `RateRule`:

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

## 3. POST Form, JSON APIs & cURL Import

Use `anansi.Client` (`PostForm`, `PostJSON`, `resp.JSON[T]`) for direct API calls, or import browser DevTools `"Copy as cURL"` commands into a Spider `Request` with `anansi.ParseCURL`:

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

	// 1. Standalone POST application/x-www-form-urlencoded.
	formResp, err := client.PostForm(ctx, "https://api.example.com/login", url.Values{
		"grant_type": {"client_credentials"},
		"scope":      {"catalog:read"},
	})
	if err != nil {
		return SearchResult{}, nil, err
	}
	_ = formResp.StatusCode

	// 2. Standalone POST JSON with Go 1.27 typed Response.JSON[T]().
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

	// 3. Build a Spider POST JSON Request or import directly from DevTools cURL.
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
> `anansi.ParseCURL` validates URL scheme/host, HTTP method tokens, and header names automatically, and applies caller `RequestOption` overrides (such as `WithHandler` or `WithTimeout`) after parsing.

## 4. Sitemap & RSS/Atom Feed Discovery

Stream large `.xml` or `.xml.gz` sitemaps and RSS/Atom feeds in O(1) memory with `anansi.ParseSitemap` and `anansi.ParseFeed` over `anansi.BodyStream`, emitting only fresh entries as child requests:

```go
package main

import (
	"context"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func registerDiscoveryHandlers(r *anansi.Router, since time.Time) {
	// Seed requests routed to "sitemap" / "feed" must be created with anansi.WithBodyMode(anansi.BodyStream).
	// Stream <urlset> / <sitemapindex> (auto-detects .xml.gz magic header).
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

	// Stream RSS 2.0 or Atom 1.0 syndication feeds in O(1) memory.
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

## Quick API Summary

| Goal | Primary API | Notes |
| :--- | :--- | :--- |
| Single-node crawler | `anansi.NewAirSpider` + `WithMemoryDedup` | Zero external deps; post-Ack dedup (Invariant 4) |
| Typed parent → child context | `NewMetaKey[T]` + `SetMeta` / `Meta` | WireEnvelope JSON v2 safe across distributed workers |
| Form / JSON / cURL requests | `Client.PostForm`, `Client.PostJSON`, `ParseCURL` | `resp.JSON[T]()` decodes directly into typed structs |
| Incremental URL discovery | `ParseSitemap`, `ParseFeed` + `BodyStream` | Auto-handles gzipped `.xml.gz` in O(1) memory |

## Next Steps

- [Database & File Storage](examples-storage.md) — Persist crawled items to MySQL, PostgreSQL, MongoDB, or disk
- [Requests & Routing](request-response.md) — Full `RequestOption`, `MetaKey[T]`, `BodyStream`, and error hook reference
- [Selectors & Parsing](selector-parsing.md) — Multi-charset HTML/CSS/XPath/JSON-LD extraction with `ext/selector`
