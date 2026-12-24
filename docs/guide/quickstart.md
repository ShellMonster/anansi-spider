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

## Run the Built-In Self-Contained Examples

The repository ships three zero-external-service demos (each spins up its own local HTTP server):

```bash
# Single-node AirSpider writing columnar JSONL output
go run ./examples/air_spider

# Standalone anansi.Client with SafeDialer, IdentityMiddleware, SoftBlock & SessionPool
go run ./examples/standalone_client

# Control Plane BatchCoordinator + Data Plane Engine writing CSV & JSONL
go run ./examples/control_plane_pipeline
```

Browse their full source in [`examples/`](https://github.com/ShellMonster/anansi-spider/tree/main/examples).

## Next Steps

- Scale from single-node to distributed clusters: [AirSpider, Engine & Coordinators](spiders.md)
- Master typed metadata, streaming bodies, and `Scope`: [Request, Response & Routing](request-response.md)
- Use Anansi outside a spider loop: [Standalone HTTP Client](client.md)
