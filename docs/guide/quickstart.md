# Quickstart

**Module:** `github.com/ShellMonster/anansi-spider/anansi` · **GoDoc:** [pkg.go.dev](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

Get your first Anansi Spider crawler running in under two minutes with **Go 1.27+**.

> [!IMPORTANT]
> **Go 1.27+ required** (uses stdlib `encoding/json/v2`, `uuid.NewV7()`, and generic methods). **`robots.txt` is strictly OFF by default** — zero `/robots.txt` requests are sent unless you explicitly pass `anansi.WithRobotsGuard(...)`.

## Installation

Root `package anansi` has **zero external dependencies**. Install only the independent `ext/*` submodules your crawler needs:

```bash
# Core runtime (pure Go 1.27 stdlib)
go get github.com/ShellMonster/anansi-spider

# Distributed Frontier, Bloom, RateLimiter & Pools
go get github.com/ShellMonster/anansi-spider/ext/redis

# PostgreSQL (pgx/v5) & MySQL pipelines + Control Plane
go get github.com/ShellMonster/anansi-spider/ext/sql

# MongoDB v2 chunked BulkWrite pipeline
go get github.com/ShellMonster/anansi-spider/ext/mongo

# Browser TLS / HTTP/2 / HTTP/3 impersonation
go get github.com/ShellMonster/anansi-spider/ext/tls

# Pooled headless Chromium renderer
go get github.com/ShellMonster/anansi-spider/ext/rod

# Multi-charset CSS, XPath, JSON, Regex, JSON-LD, Markdown
go get github.com/ShellMonster/anansi-spider/ext/selector

# Pure-Go zero-CGO sandboxed JS evaluator (sobek)
go get github.com/ShellMonster/anansi-spider/ext/js
```

> [!NOTE]
> Every `ext/*` module is versioned independently in lockstep with root (e.g. `v0.1.0` & `ext/<name>/v0.1.0`). See [Modules, SPI & Errors](/reference/modules-spi.md) for the full module matrix.

## Minimal `AirSpider` Example

Implement `anansi.Spider` (`Name`, `Seed`, `Register`), define a typed item implementing `TableNamer`, and run it with `anansi.NewAirSpider`:

```go
package main

import (
	"context"
	"iter"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type Article struct {
	ID    int64  `anansi:"id,unique"`
	Title string `anansi:"title,update"`
	URL   string `anansi:"url"`
}

func (Article) TableName() string { return "articles" }

type ArticleSpider struct{}

func (ArticleSpider) Name() string { return "articles" }

func (ArticleSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs(
		[]string{"https://example.com/articles"},
		anansi.WithHandler("list"),
	)
}

func (ArticleSpider) Register(r *anansi.Router) {
	r.Handle("list", func(_ context.Context, s *anansi.Scope, resp *anansi.Response) error {
		for _, link := range anansi.ExtractLinks(resp) {
			if err := s.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("detail"))); err != nil {
				return err
			}
		}
		return nil
	})

	r.Handle("detail", func(_ context.Context, s *anansi.Scope, resp *anansi.Response) error {
		return s.EmitItem[Article](Article{
			ID:    1,
			Title: resp.Request.URL,
			URL:   resp.URL,
		})
	})
}

func main() {
	pipe := anansi.NewJSONLPipeline("./out")
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		ArticleSpider{},
		anansi.WithConcurrency(8),
		anansi.WithMemoryDedup(),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           10,
			Burst:          5,
			MaxConcurrency: 4,
		})),
		anansi.WithPipeline(pipe),
		anansi.WithShutdownTimeout(10*time.Second),
	)
	if err != nil {
		panic(err)
	}
	defer eng.Close()

	if err := eng.Start(context.Background()); err != nil {
		panic(err)
	}
}
```

### Key Defaults to Know

- **Post-Ack Deduplication**: Historical dedup is opt-in (`WithMemoryDedup()`, `WithMemoryBloomDedup(...)`, or `WithFilter(...)`) and writes strictly **after** `Frontier.AckBatch` succeeds (Invariant 4).
- **Two-Phase Shutdown**: Canceling `ctx` or calling `eng.Stop()` halts new downloads immediately while draining in-flight parses, item flushes, and acks under `ShutdownTimeout` (Invariant 6).

## POST JSON & `Response.JSON[T]`

Pass `WithMethod`, `WithHeader`, `WithBody`, and `WithTimeout` to `anansi.NewRequest`, then decode structured payloads with `resp.JSON[T]()` (or use `client.PostJSON` / `client.PostForm` for standalone calls):

```go
package main

import (
	"context"
	json "encoding/json/v2"
	"net/http"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type apiResp struct {
	OK    bool   `json:"ok"`
	Token string `json:"token"`
}

func newSearchPostRequest(apiToken string) (*anansi.Request, error) {
	body, err := json.Marshal(map[string]any{"query": "anansi", "page": 1}, anansi.JSONMarshalOptions())
	if err != nil {
		return nil, err
	}
	return anansi.NewRequest(
		"https://api.example.com/v1/search",
		anansi.WithMethod(http.MethodPost),
		anansi.WithHeader("Content-Type", "application/json"),
		anansi.WithHeader("Authorization", "Bearer "+apiToken),
		anansi.WithBody(body),
		anansi.WithTimeout(12*time.Second),
		anansi.WithHandler("search_json"),
	), nil
}

func decodeAPIResp(_ context.Context, resp *anansi.Response) (apiResp, error) {
	resp.SetMaxJSONBytes(4 << 20)
	return resp.JSON[apiResp]()
}
```

<details class="anansi-fold">
<summary>Expand standalone <code>anansi.Client</code> PostJSON &amp; PostForm example</summary>

```go
package main

import (
	"context"
	"fmt"
	"net/url"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type sessionResult struct {
	OK    bool   `json:"ok"`
	Token string `json:"token"`
}

func submitForms(ctx context.Context) error {
	client, err := anansi.NewClient(
		anansi.WithClientTimeout(10*time.Second),
		anansi.WithClientMaxRetries(2),
	)
	if err != nil {
		return err
	}
	defer client.Close()

	resp, err := client.PostJSON(
		ctx,
		"https://api.example.com/v1/session",
		map[string]any{"region": "us-east", "version": 2},
		anansi.CallHeader("X-Trace-ID", "quickstart-01"),
		anansi.CallTimeout(8*time.Second),
	)
	if err != nil {
		return err
	}
	res, err := resp.JSON[sessionResult]()
	_ = resp.Close()
	if err != nil {
		return err
	}

	form := url.Values{"token": []string{res.Token}, "action": []string{"refresh"}}
	formResp, err := client.PostForm(ctx, "https://api.example.com/v1/refresh", form)
	if err != nil {
		return err
	}
	defer formResp.Close()

	fmt.Printf("status=%d ok=%v\n", formResp.StatusCode, res.OK)
	return nil
}
```

</details>

See [Requests & Routing](request-response.md) for typed `MetaKey[T]` pagination and [Standalone Client](client.md) (plus [`examples/standalone_client`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/standalone_client/main.go)) for full client stacks.

## Run Built-In Examples

The repository ships **12 runnable examples** across zero-dep `examples/*` (7 self-contained local-server demos) and `examples/ext/*` (5 extension demos):

```bash
# Single-node AirSpider writing columnar JSONL output
go run ./examples/air_spider

# Standalone Client with SafeDialer, IdentityMiddleware & SoftBlock
go run ./examples/standalone_client

# Control Plane BatchCoordinator + Data Plane Engine
go run ./examples/control_plane_pipeline
```

## Next Steps

- [Examples & Cookbook](examples.md) — All 12 runnable core & extension demos plus a single-file starter
- [AirSpider (Single-Node)](air-spider.md) & [Distributed Engine](distributed-spider.md) — Step-by-step tutorials from `AirSpider` to distributed Redis `Engine` & SQL Coordinators
- [Requests & Routing](request-response.md) — Master typed `MetaKey[T]`, `BodyStream`, `Scope`, and error hooks
