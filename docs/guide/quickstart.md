# Quickstart

Get your first Anansi Spider crawler running in under two minutes with **Go 1.27+**.

## Installation

Root `package anansi` has **zero external dependencies**. Install only the independent `ext/*` submodules your crawler needs:

```bash
# Core runtime (pure Go 1.27 stdlib)
go get github.com/ShellMonster/anansi-spider

# Optional extension modules
go get github.com/ShellMonster/anansi-spider/ext/redis     # Distributed Frontier, Bloom, RateLimiter, Pools
go get github.com/ShellMonster/anansi-spider/ext/sql       # PostgreSQL (pgx/v5) & MySQL pipelines + Control Plane stores
go get github.com/ShellMonster/anansi-spider/ext/mongo     # MongoDB v2 chunked BulkWrite pipeline
go get github.com/ShellMonster/anansi-spider/ext/tls       # Browser TLS/HTTP2/HTTP3 fingerprint impersonation
go get github.com/ShellMonster/anansi-spider/ext/rod       # Pooled headless Chromium renderer
go get github.com/ShellMonster/anansi-spider/ext/selector  # Multi-charset CSS, XPath, JSON, Regex, JSON-LD, Markdown
go get github.com/ShellMonster/anansi-spider/ext/js        # Pure-Go zero-CGO sandboxed JS evaluator (sobek)
```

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

- **Post-Ack Deduplication**: Historical deduplication is opt-in (`WithMemoryDedup()`, `WithMemoryBloomDedup(...)`, or `WithFilter(...)`) and writes to the `Filter` strictly **after** `Frontier.AckBatch` succeeds (Invariant 4).
- **`robots.txt` is OFF by default**: Zero `/robots.txt` requests are sent unless you explicitly pass `anansi.WithRobotsGuard(...)`.
- **Two-phase shutdown**: Canceling `ctx` or calling `eng.Stop()` stops popping new work immediately while draining in-flight parses, item flushes, and acks under `ShutdownTimeout`.

## POST JSON / Form Submission & Typed `Response.JSON[T]`

Real-world APIs often require `POST` JSON payloads, URL-encoded HTML forms, custom headers, and per-request timeout/retry budgets. `anansi.NewRequest` accepts `WithMethod`, `WithBody`, `WithHeader`/`WithHeaders`, `WithTimeout`, and `WithMaxRetries`, while `resp.JSON[T]()` decodes structured responses via Go 1.27 `encoding/json/v2`:

```go
package main

import (
	"context"
	json "encoding/json/v2"
	"iter"
	"net/http"
	"net/url"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type SearchHit struct {
	SKU   string  `anansi:"sku,unique"`
	Title string  `anansi:"title,update"`
	Price float64 `anansi:"price,update"`
}

func (SearchHit) TableName() string { return "search_hits" }

type searchAPIResp struct {
	Items []struct {
		SKU   string  `json:"sku"`
		Title string  `json:"title"`
		Price float64 `json:"price"`
	} `json:"items"`
}

type SearchSpider struct {
	apiToken string
}

func (SearchSpider) Name() string { return "search-api" }

func (s SearchSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	jsonBody, err := json.Marshal(map[string]any{
		"query": "mechanical keyboard",
		"page":  1,
		"limit": 20,
	}, anansi.JSONMarshalOptions())
	if err != nil {
		return func(yield func(*anansi.Request, error) bool) {
			yield(nil, err)
		}
	}

	headers := http.Header{
		"Content-Type":    []string{"application/json"},
		"Accept":          []string{"application/json"},
		"X-Client-Locale": []string{"en-US"},
	}

	jsonReq := anansi.NewRequest(
		"https://api.example.com/v1/search",
		anansi.WithMethod(http.MethodPost),
		anansi.WithHeaders(headers),
		anansi.WithHeader("Authorization", "Bearer "+s.apiToken),
		anansi.WithBody(jsonBody),
		anansi.WithTimeout(12*time.Second),
		anansi.WithMaxRetries(3),
		anansi.WithHandler("search_json"),
	)

	form := url.Values{
		"category": []string{"accessories"},
		"sort":     []string{"newest"},
	}
	formReq := anansi.NewRequest(
		"https://api.example.com/v1/filter",
		anansi.WithMethod(http.MethodPost),
		anansi.WithHeader("Content-Type", "application/x-www-form-urlencoded"),
		anansi.WithBody([]byte(form.Encode())),
		anansi.WithTimeout(10*time.Second),
		anansi.WithMaxRetries(2),
		anansi.WithHandler("search_json"),
	)

	return anansi.SeedRequests(jsonReq, formReq)
}

func (SearchSpider) Register(r *anansi.Router) {
	r.Handle("search_json", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		resp.SetMaxJSONBytes(4 << 20)
		payload, err := resp.JSON[searchAPIResp]()
		if err != nil {
			return err
		}
		for _, item := range payload.Items {
			if err := scope.EmitItem[SearchHit](SearchHit{
				SKU:   item.SKU,
				Title: item.Title,
				Price: item.Price,
			}); err != nil {
				return err
			}
		}
		return nil
	})
}
```

### Quick POST JSON & Form Calls with `anansi.Client`

For one-off API calls outside a spider loop, `anansi.Client` offers convenience helpers (`PostJSON`, `PostForm`) with per-call `CallHeader` and `CallTimeout` options:

```go
package main

import (
	"context"
	"fmt"
	"net/url"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type apiResult struct {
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

	// 1. POST JSON payload with custom header and per-call timeout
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
	res, err := resp.JSON[apiResult]()
	_ = resp.Close()
	if err != nil {
		return err
	}

	// 2. POST application/x-www-form-urlencoded body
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

## Run the Built-In Self-Contained Examples

The repository ships **12 runnable examples** across core `examples/*` (7 zero-external-service demos with built-in local servers) and `examples/ext/*` (5 extension demos):

```bash
# Single-node AirSpider writing columnar JSONL output
go run ./examples/air_spider

# Standalone anansi.Client with SafeDialer, IdentityMiddleware, SoftBlock & SessionPool
go run ./examples/standalone_client

# Control Plane BatchCoordinator + Data Plane Engine writing CSV & JSONL
go run ./examples/control_plane_pipeline
```

Explore all 12 examples with run commands and source links in the [Examples Gallery](examples.md) or browse [`examples/`](https://github.com/ShellMonster/anansi-spider/tree/main/examples).

## Next Steps

- Browse all 12 runnable core & extension demos: [Examples Gallery](examples.md)
- Scale from single-node to distributed clusters: [AirSpider, Engine & Coordinators](spiders.md)
- Master typed metadata, streaming bodies, and `Scope`: [Request, Response & Routing](request-response.md)
- Use Anansi outside a spider loop: [Standalone HTTP Client](client.md)
