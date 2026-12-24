# Request, Response & Routing

Anansi Spider uses Go 1.27 generic methods, pull-based `iter.Seq2` seeding, native `net/http.Header`, and explicit `ctx` + `*anansi.Scope` arguments (never storing `context.Context` in structs — ADR-05).

## Creating Requests & Typed Metadata

`anansi.NewRequest` creates a request with a sortable RFC 9562 `uuid.NewV7()` ID and functional options (`WithID`, `WithMethod`, `WithHandler`, `WithPriority`, `WithBucketKey`, `WithHeader`, `WithHeaders`, `WithBody`, `WithBodyMode`, `WithFilterRepeat`, `WithMaxRetries`, `WithTimeout`, `WithRender`).

- **Priority**: Lower `Priority` values run first (e.g., `0` runs before `10`).
- **Typed `MetaKey[T]`**: Survives `WireEnvelope` JSON serialization across local checkpoints and Redis Frontiers without losing type safety.
- **Canonical Fingerprint (`fp1:`)**: `req.Fingerprint()` computes `"fp1:" + sha256(method + canonicalURL + sha256(body))` (lowercased scheme/host, stripped default ports & fragments, sorted query parameters) with a zero-alloc fast path for clean HTTP(S) URLs.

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

## Multi-Level Pagination with Typed `SetMeta[T]` / `Meta[T]`

Use typed structs with `anansi.NewMetaKey[T]` to pass category context, pagination cursors, and parent metadata cleanly across `category -> list -> detail` handlers — with full `WireEnvelope` round-trip safety across Redis and disk checkpoints:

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

## Canonical `fp1:` Fingerprints, Dedup & Bucket Control

`Request.Fingerprint()` always computes a deterministic `"fp1:"` SHA-256 fingerprint over `Method + canonicalURL + sha256(Body)` (sorted query parameters, lowercased scheme/host, stripped default ports and fragments) so equivalent URLs deduplicate consistently across workers. To control deduplication, scheduling buckets, or request identity on a per-request basis:

- **`anansi.WithFilterRepeat(false)`**: Opt an individual request out of active-queue and historical `Filter` deduplication (for example, live status endpoints or explicit re-crawl triggers).
- **`anansi.WithBucketKey(key)`**: Override the default host-derived Mercator Frontier and rate-limiter bucket key so distinct endpoints or tenants have independent pacing queues.
- **`anansi.WithID(id)`**: Assign a deterministic request ID instead of a generated UUIDv7.
- **VCR key override**: For offline cassette replay, `testkit.WithVCRKeyFunc(...)` lets you customize lookup keys without altering production `fp1:` fingerprints.

```go
package main

import (
	"fmt"
	"net/http"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func buildCustomIdentityRequests() ([]*anansi.Request, error) {
	// Canonicalization makes query parameter order and fragments collapse to the same fp1: key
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

	// Bypass dedup for a live polling endpoint and isolate it in its own rate-limit bucket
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

## Working with `Response` & `BodyStream`

`Response` carries `StatusCode`, `URL` (post-redirect), `Headers`, `Body`, `BodyStream`, `Elapsed`, `EgressIP`, `TargetIP`, and `FromCache`.

- **Buffered JSON decoding**: `resp.JSON[T]()` decodes via Go 1.27 `encoding/json/v2` using `anansi.JSONUnmarshalOptions()`. Cap max JSON payload size per response with `resp.SetMaxJSONBytes(limit)` (default `16 MiB`).
- **Streaming bodies (`BodyStream`)**: Pass `anansi.WithBodyMode(anansi.BodyStream)` on large files/media so downloaders skip buffering into RAM and expose `resp.BodyStream` (always `defer resp.Close()`). Pair directly with `FSBlobStore.PutStream`.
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

		// O(1)-RAM streaming write into content-addressed <dir>/<sha256[:2]>/<sha256>.pdf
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

## `Router`, `Scope` & Commit Semantics

Register named handlers on `*anansi.Router` via `r.Handle("detail", fn)`. Inside a `HandlerFunc(ctx, scope, resp)`, `*anansi.Scope` coordinates M:N delayed acknowledgements via `CommitBarrier` (ADR-06):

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

## Optional Spider Hooks & `ExceptionHandler` / `FailedHandler`

Implement optional interfaces on your `Spider` struct when needed:

- **`LifecycleHooks`**: `OnStart(ctx)` runs before seeding/workers start; `OnEnd(ctx)` runs after Phase 2 drain finishes.
- **`RequestModifier`**: `ModifyRequest(ctx, req)` mutates the attempt-cloned request **outside** the concurrency slot (Invariant 1). Returning an error routes through normal error disposition (`ErrDrop`, `Fatal`, retry).
- **`Validator`**: `Validate(ctx, req, resp)` runs after the download slot is released and **before** `EgressPlanner.ObserveOutcome`, so returning `anansi.SoftBlock(...)` penalizes burned proxies/rates.
- **`ExceptionHandler` / `FailedHandler`**: Observe retryable errors and terminal dead-letter failures (immutable IDs/fingerprints are snapshotted beforehand).
- **Middlewares (`anansi.WithMiddleware(...)`)**: Execute in registration order around `Downloader.Download` on a `Request.CloneForAttempt()` copy (`AllowedHostsMiddleware`, `BreakerMiddleware`, `IdentityMiddleware`, `ConditionalFetchMiddleware`, `ResponseClassifierMiddleware`, `BeforeRequest`, `DefaultHeadersMiddleware`, `SetHeadersMiddleware`, `HeaderFuncMiddleware`, `MemoryResponseCacheMiddleware`).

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

// OnException runs right before NackRetry: inspect errors, mutate/replace the
// request for the next retry, or override disposition with ErrDrop / Fatal / Retry.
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

	// Switch to a fallback header and ask Engine for an explicit 2s retry backoff
	retryReq := req.CloneForAttempt()
	if retryReq.Headers == nil {
		retryReq.Headers = make(http.Header)
	}
	retryReq.Headers.Set("X-Retry-Fallback", "1")
	s.logger.Warn("scheduling retry", slog.String("id", req.ID), slog.String("url", anansi.RedactURL(req.URL)), slog.Any("err", err))
	return retryReq, anansi.Retry(err, anansi.WithRetryAfter(2*time.Second))
}

// OnFailed runs right before DeadLetterSink persistence when retries are exhausted
// or a Fatal error occurs.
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

## Error Disposition Primitives

| Return Value | Engine Action |
| :--- | :--- |
| `anansi.ErrDrop` | Drop silently without retry or dead-letter |
| `anansi.Fatal(err)` | Dead-letter immediately without retrying |
| `anansi.Retry(err, anansi.WithRetryAfter(d))` | Retry with explicit backoff delay `d` |
| `anansi.SoftBlock(reason, opts...)` | Retry + trigger AIMD backoff, proxy penalty, and session retirement |
