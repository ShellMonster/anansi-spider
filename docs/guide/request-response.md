# Request, Response & Routing

Anansi Spider uses Go 1.27 generic methods, pull-based `iter.Seq2` seeding, native `net/http.Header`, and explicit `ctx` + `*anansi.Scope` arguments (never storing `context.Context` in structs — ADR-05).

## Creating Requests & Typed Metadata

`anansi.NewRequest` creates a request with a sortable RFC 9562 `uuid.NewV7()` ID and functional options (`WithMethod`, `WithHandler`, `WithPriority`, `WithBucketKey`, `WithHeaders`, `WithBody`, `WithBodyMode`, `WithFilterRepeat`, `WithMaxRetries`, `WithTimeout`, `WithRender`).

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

## Working with `Response`

`Response` carries `StatusCode`, `URL` (post-redirect), `Headers`, `Body`, `BodyStream`, `Elapsed`, `EgressIP`, `TargetIP`, and `FromCache`.

- **Buffered JSON decoding**: `resp.JSON[T]()` decodes via Go 1.27 `encoding/json/v2` using `anansi.JSONUnmarshalOptions()`. Cap max JSON payload size per response with `resp.SetMaxJSONBytes(limit)` (default `16 MiB`).
- **Streaming bodies (`BodyStream`)**: Pass `anansi.WithBodyMode(anansi.BodyStream)` on large files/media so downloaders skip buffering into RAM and expose `resp.BodyStream` (always `defer resp.Close()`). Pair directly with `FSBlobStore.PutStream`.
- **Zero-dep helpers**: `resp.Text()`, `resp.Bytes()`, `anansi.ExtractLinks(resp)`, `anansi.ExtractAttrValues(resp, "img", "src")`, `anansi.ResolveURL(resp, href)`, `anansi.RegexFindFirst/All/Submatch`.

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

## Optional Spider Hooks & Middleware Chain

Implement optional interfaces on your `Spider` struct when needed:

- **`LifecycleHooks`**: `OnStart(ctx)` runs before seeding/workers start; `OnEnd(ctx)` runs after Phase 2 drain finishes.
- **`RequestModifier`**: `ModifyRequest(ctx, req)` mutates the attempt-cloned request **outside** the concurrency slot (Invariant 1). Returning an error routes through normal error disposition (`ErrDrop`, `Fatal`, retry).
- **`Validator`**: `Validate(ctx, req, resp)` runs after the download slot is released and **before** `EgressPlanner.ObserveOutcome`, so returning `anansi.SoftBlock(...)` penalizes burned proxies/rates.
- **`ExceptionHandler` / `FailedHandler`**: Observe retryable errors and terminal dead-letter failures (immutable IDs/fingerprints are snapshotted beforehand).
- **Middlewares (`anansi.WithMiddleware(...)`)**: Execute in registration order around `Downloader.Download` on a `Request.CloneForAttempt()` copy (`AllowedHostsMiddleware`, `BreakerMiddleware`, `IdentityMiddleware`, `ConditionalFetchMiddleware`, `ResponseClassifierMiddleware`, `BeforeRequest`, `DefaultHeadersMiddleware`, `SetHeadersMiddleware`, `HeaderFuncMiddleware`, `MemoryResponseCacheMiddleware`).

## Error Disposition Primitives

| Return Value | Engine Action |
| :--- | :--- |
| `anansi.ErrDrop` | Drop silently without retry or dead-letter |
| `anansi.Fatal(err)` | Dead-letter immediately without retrying |
| `anansi.Retry(err, anansi.WithRetryAfter(d))` | Retry with explicit backoff delay `d` |
| `anansi.SoftBlock(reason, opts...)` | Retry + trigger AIMD backoff, proxy penalty, and session retirement |
