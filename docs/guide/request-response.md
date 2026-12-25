# Requests & Routing

**Module:** `github.com/ShellMonster/anansi-spider/anansi` · **GoDoc:** [pkg.go.dev](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

Anansi Spider uses Go 1.27 generic methods, pull-based `iter.Seq2` seeding, native `net/http.Header`, and explicit `ctx` + `*anansi.Scope` arguments (never storing `context.Context` in structs — ADR-05).

## Creating Requests & Options

`anansi.NewRequest` assigns a time-ordered RFC 9562 `uuid.NewV7()` ID and configures requests with functional `RequestOption`s:

| Option | Default | Behavior |
| :--- | :--- | :--- |
| `WithMethod(m)` | `"GET"` | Sets the HTTP method (`GET`, `POST`, `HEAD`, etc.) |
| `WithHandler(id)` | `""` | Routes the response to the named `*anansi.Router` handler |
| `WithPriority(p)` | `0` | Scheduling priority — lower values execute first (`-10` runs before `0`) |
| `WithBucketKey(k)` | derived host | Overrides the Mercator Frontier and rate-limiter bucket key |
| `WithHeader` / `WithHeaders` | `nil` | Sets a single header or replaces headers with a defensive `http.Header` clone |
| `WithBody(b)` | `nil` | Attaches immutable request body bytes |
| `WithBodyMode(mode)` | `BodyBuffered` | Selects buffered `resp.Body` or O(1)-RAM `anansi.BodyStream` |
| `WithFilterRepeat(bool)` | `true` | Controls participation in active Frontier and historical `Filter` deduplication |
| `WithMaxRetries(n)` | engine default | Overrides the per-request maximum retry count |
| `WithTimeout(d)` | engine default | Overrides the per-attempt download timeout |
| `WithRender` / `WithRenderWait` | `false` / `0` | Routes the attempt to `RenderDownloader` with an optional post-navigation wait |
| `WithID` / `WithRootTaskID` | UUIDv7 / `""` | Assigns a deterministic request ID or links to a Control Plane `SeedTask` |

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

For simple URL lists, use `anansi.SeedURLs(urls, anansi.WithHandler("list"))`.

## Multi-Level Pagination & `MetaKey[T]`

Typed `anansi.NewMetaKey[T]` entries survive `WireEnvelope` JSON serialization across local checkpoints and Redis Frontiers, letting you carry category context and pagination cursors cleanly across `category -> list -> detail` routes.

<details class="anansi-fold">
<summary>Expand full multi-level pagination spider (121 lines)</summary>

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

		// Fan out detail requests with higher priority (-10 runs before list pages at 0)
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

		// Schedule next page while under MaxPages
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

## Fingerprints (`fp1:`) & Bucket Control

> [!NOTE]
> `Request.Fingerprint()` computes a canonical `"fp1:"` SHA-256 over `Method + canonicalURL + sha256(Body)` (lowercased scheme/host, stripped default ports & `#fragment`, sorted query parameters) with a zero-alloc fast path for clean HTTP(S) URLs.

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

	// Bypass dedup for live polling and isolate it in its own rate-limit bucket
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

## `Response` & Streaming `BodyStream`

`Response` exposes `StatusCode`, `URL` (post-redirect), `Headers`, `Body`, `BodyStream`, `Elapsed`, `EgressIP`, `TargetIP`, and `FromCache`.

- **Buffered JSON decoding**: `resp.JSON[T]()` decodes via Go 1.27 `encoding/json/v2` (`anansi.JSONUnmarshalOptions()`); cap max JSON size with `resp.SetMaxJSONBytes(limit)` (`16 MiB` default).
- **Streaming bodies**: Pass `anansi.WithBodyMode(anansi.BodyStream)` for large media/PDFs so downloaders expose `resp.BodyStream` in O(1) RAM (always `defer resp.Close()`).
- **Zero-dep helpers**: `resp.Text()`, `resp.Bytes()`, `anansi.ExtractLinks(resp)`, `anansi.ExtractAttrValues(resp, "img", "src")`, `anansi.ResolveURL(resp, href)`, `anansi.RegexFindFirst/All/Submatch`.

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

## `Router`, `Scope` & Commit Semantics

Register named handlers via `r.Handle("detail", fn)`. Inside `HandlerFunc(ctx, scope, resp)`, `*anansi.Scope` coordinates M:N delayed acknowledgements via `CommitBarrier` (ADR-06):

| Method | Behavior |
| :--- | :--- |
| `scope.EmitRequest(req)` | Enqueues a child request (auto-propagating `parentDepth + 1`); parent Ack waits until pushed |
| `scope.EmitItem[T](item)` | Buffers a typed columnar record (`OpSave`); parent Ack waits until `Pipeline.WriteBatch` commits |
| `scope.EmitUpdateItem[T](item, cols...)` | Emits a partial update (`OpUpdate`) restricted to `cols` (or `update`-tagged fields) |
| `scope.Fetch(ctx, req)` | Performs a synchronous sub-fetch (enforcing `RobotsGuard` & slot scoping) without going through `Frontier` |
| `scope.AfterItems(fn)` / `scope.AfterRequests(fn)` | Registers callbacks invoked only after items or child requests durably commit |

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

## Spider Hooks & Built-In Middlewares

Implement optional interfaces on your `Spider` struct (`LifecycleHooks`, `RequestModifier`, `Validator`, `ExceptionHandler`, `FailedHandler`), or attach built-in middlewares via `anansi.WithMiddleware(...)` / `anansi.WithClientMiddlewares(...)` (operating on `Request.CloneForAttempt()`):

| Middleware | Category | Behavior |
| :--- | :--- | :--- |
| `AllowedHostsMiddleware(hosts...)` | Security | Enforces exact/wildcard host allowlist; rejects mismatches with `ErrHostNotAllowed` |
| `BreakerMiddleware(breaker, opts...)` | Resilience | Trips exponential host cooldowns (`ErrHostCoolingDown` local short-circuit) |
| `IdentityMiddleware(picker, opts...)` | Anti-Bot | Stamps coherent browser headers (`ModeDocument`/`ModeFetch`/`ModeTransportOnly`) & rotates on block codes |
| `AntiBotClassifierMiddleware(opts...)` | Anti-Bot | JSON-safe soft-block classifier returning `*SoftBlockError` on `429`/`403`/WAF challenges |
| `ResponseClassifierMiddleware(fn)` | Anti-Bot | Custom response classifier hook for domain-specific WAF or business errors |
| `ConditionalFetchMiddleware(store, opts...)` | Freshness | Injects `If-None-Match`/`If-Modified-Since` and optionally drops `304 Not Modified` |
| `MemoryResponseCacheMiddleware(ttl, opts...)` | Cache | In-memory response cache with SSOT auth/`Set-Cookie`/`BodyStream` isolation |
| `BeforeRequest` / `DefaultHeadersMiddleware` / `SetHeadersMiddleware` / `HeaderFuncMiddleware` | Headers | Mutates attempt-cloned requests or injects static/dynamic HTTP headers |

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

## Error Disposition Primitives

| Return Value | Engine Action |
| :--- | :--- |
| `anansi.ErrDrop` | Drop silently without retry or dead-letter |
| `anansi.Fatal(err)` | Dead-letter immediately without retrying |
| `anansi.Retry(err, anansi.WithRetryAfter(d))` | Retry with explicit backoff delay `d` |
| `anansi.SoftBlock(reason, opts...)` | Retry + trigger AIMD backoff, proxy penalty, and session retirement |

## Next Steps

- [Standalone Client](client.md) — Reuse the middleware & downloader stack outside a spider
- [Dedup & Checkpoints](dedup-checkpoint.md) — Configure Post-Ack filters, checkpoints, and depth/crawl budgets
- [Modules, SPI & Errors](/reference/modules-spi.md) — Full sentinel error disposition table across `Engine` & `Client`
