# Examples Gallery

Anansi Spider ships **12 runnable examples** covering single-node `AirSpider`, standalone `anansi.Client`, Control Plane `BatchCoordinator`, typed pagination, crash-safe checkpoints, incremental delta feeds, anti-bot observability, and all 6 extension submodules (`ext/selector`, `ext/tls`, `ext/rod`, `ext/redis`, `ext/sql`, `ext/mongo`).

## Core Examples (`examples/*`, Zero External Services)

Every core example depends **only on the Go 1.27 standard library** and spins up its own local `127.0.0.1` HTTP server so you can run it offline right after cloning:

| # | Example | Scenario & Key APIs | Run Command | Source |
| :--- | :--- | :--- | :--- | :--- |
| 1 | **`air_spider`** | Minimal single-node `AirSpider`, `SeedURLs`, `ExtractLinks`, `Response.JSON[T]`, `WithMemoryDedup`, `RateRule`, `JSONLPipeline` | `go run ./examples/air_spider` | [`examples/air_spider/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/air_spider/main.go) |
| 2 | **`standalone_client`** | Requests-style `anansi.Client`, `SafeDialer`, `IdentityMiddleware`, `BreakerMiddleware`, `SoftBlock` WAF classification, `SessionPool` eviction | `go run ./examples/standalone_client` | [`examples/standalone_client/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/standalone_client/main.go) |
| 3 | **`control_plane_pipeline`** | Control Plane `BatchCoordinator` + `TaskCoordinator` pumping `SeedTask`s into Data Plane `Engine` writing dual `CSVPipeline` + `JSONLPipeline` | `go run ./examples/control_plane_pipeline` | [`examples/control_plane_pipeline/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/control_plane_pipeline/main.go) |
| 4 | **`pagination_meta`** | Multi-level category → paginated list → detail crawling with typed `MetaKey[T]` (`SetMeta[T]`/`Meta[T]`), `BodyStream` + `FSBlobStore`, `ExceptionHandler`/`FailedHandler` | `go run ./examples/pagination_meta` | [`examples/pagination_meta/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/pagination_meta/main.go) |
| 5 | **`resumable_checkpoint`** | Two-run crash-safe resume with `WithCheckpointDir`, `WithMemoryBloomDedup`, `WithMaxDepth`, `WithDepthPriority`, `WithCrawlBudget`, and opt-in `WithRobotsGuard` | `go run ./examples/resumable_checkpoint` | [`examples/resumable_checkpoint/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/resumable_checkpoint/main.go) |
| 6 | **`delta_sitemap`** | Incremental crawling with `SeedSitemap`/`SeedRSS`, `ConditionalFetchMiddleware` (`ETag`/`Last-Modified` → `304`), `DeltaPipeline`, and `MemoryFreshnessStore` | `go run ./examples/delta_sitemap` | [`examples/delta_sitemap/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/delta_sitemap/main.go) |
| 7 | **`softblock_ops`** | Anti-bot `SoftBlock` + `SessionPool` + `HostBreaker`, `HealthMonitor` + `RateLimitedNotifier`, live `Engine.Pause`/`Resume`, and read-only `NewAdminHandler` (`/metrics`) | `go run ./examples/softblock_ops` | [`examples/softblock_ops/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/softblock_ops/main.go) |

## Extension Submodule Examples (`examples/ext/*`)

Extension examples live in a standalone Go module (`examples/ext/go.mod`, outside root `go.work`) so root `go.mod` keeps its zero-dependency guarantee (ADR-01). Run them from inside `examples/ext` with `GOWORK=off` (or with `GOWORK=off go -C examples/ext run ./<name>`):

| # | Example | Extension & Capabilities | Prerequisites | Run Command | Source |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 8 | **`ext/selector_markdown`** | `ext/selector`: multi-charset (GBK/UTF-8) CSS, XPath, JSONPath, Regex, JSON-LD, `MetaMap`, and LLM-ready GFM `Markdown` | None (self-contained local server) | `(cd examples/ext && GOWORK=off go run ./selector_markdown)` | [`examples/ext/selector_markdown/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/selector_markdown/main.go) |
| 9 | **`ext/tls_fingerprint`** | `ext/tls`: Chrome/Firefox/Safari TLS & HTTP/2 fingerprint impersonation, `FallbackDownloader` (`IsTLSHandshakeError`), `SafeDialer`, `SessionEvictor` | None (self-contained local TLS server) | `(cd examples/ext && GOWORK=off go run ./tls_fingerprint)` | [`examples/ext/tls_fingerprint/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/tls_fingerprint/main.go) |
| 10 | **`ext/rod_spa`** | `ext/rod`: pooled headless Chromium, `RenderSpec` scroll/click actions, `StorageState` login reuse, XHR capture, PNG screenshot, localhost `SafeDialer` SSRF guard proxy | Local Chromium / Chrome binary | `(cd examples/ext && GOWORK=off go run ./rod_spa)` | [`examples/ext/rod_spa/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/rod_spa/main.go) |
| 11 | **`ext/distributed_redis`** | `ext/redis`: sharded Mercator `Frontier`, dual-mode `BloomFilter` (`BloomAuto`), GCRA + TTL-slot `RateLimiter`, `ProxyPool`, `AccountPool`, `StreamPipeline` | Redis (`-redis`, default `127.0.0.1:6379`) | `(cd examples/ext && GOWORK=off go run ./distributed_redis -redis 127.0.0.1:6379)` | [`examples/ext/distributed_redis/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/distributed_redis/main.go) |
| 12 | **`ext/sql_mongo_pipelines`** | `ext/sql` & `ext/mongo`: PostgreSQL `UNNEST` Upsert, MySQL chunked Upsert, and MongoDB v2 `BulkWrite` Upsert pipelines (Invariant 5) | Postgres / MySQL / MongoDB (`-backend` & `-dsn`) | `(cd examples/ext && GOWORK=off go run ./sql_mongo_pipelines -backend postgres -dsn "...")` | [`examples/ext/sql_mongo_pipelines/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/sql_mongo_pipelines/main.go) |

> `examples/ext` is intentionally kept out of root `go.work` so root builds stay zero-dependency. Always run extension examples with `GOWORK=off` inside `examples/ext` (or `GOWORK=off go -C examples/ext run ./<name>`); pass `-help` to `sql_mongo_pipelines` to view `postgres` / `mysql` / `mongo` flag usage.

## Scenario-to-Guide Index

Jump straight to the deep-dive guide and copy-paste snippets for your use case:

| What You Need | Matching Example(s) | Deep-Dive Guide |
| :--- | :--- | :--- |
| First crawler, POST JSON/Form, custom headers | `air_spider`, `standalone_client` | [Quickstart](quickstart.md) · [Standalone Client](client.md) |
| Multi-level pagination, `MetaKey[T]`, `BodyStream`, error hooks | `pagination_meta` | [Request, Response & Routing](request-response.md) |
| Resumable checkpoints, Bloom/Expire dedup, budgets, opt-in `robots.txt` | `resumable_checkpoint` | [Dedup, Checkpoints & Budgets](dedup-checkpoint.md) |
| Soft-block detection, sessions, proxies, accounts, TLS fingerprints | `standalone_client`, `softblock_ops`, `ext/tls_fingerprint` | [Soft-Block, Sessions & TLS](anti-bot-sessions.md) · [Rate Limiting & Egress](rate-limit-egress.md) |
| Headless Chromium SPA login, XHR capture, screenshots, SSRF guard | `ext/rod_spa` | [Headless Browser (`ext/rod`)](browser-rod.md) |
| CSS/XPath/JSON-LD/Markdown, Sitemaps, incremental `DeltaPipeline` | `delta_sitemap`, `ext/selector_markdown` | [Parsing, Selector & Feeds](selector-parsing.md) · [Pipelines, Delta & Blobs](pipelines-storage.md) |
| Distributed Redis clusters, SQL/Mongo pipelines, Control Plane | `control_plane_pipeline`, `ext/distributed_redis`, `ext/sql_mongo_pipelines` | [AirSpider, Engine & Coordinators](spiders.md) · [Production Recipes](../recipes.md) |
| Pause/Resume, `/metrics` Admin HTTP, VCR unit tests, CLI replay | `softblock_ops` | [Ops, CLI & Testing](ops-testing.md) |

## Self-Contained Copy-Paste Starter

Want a single file you can save as `main.go` and run immediately with `go run main.go`? This self-contained demo launches an in-process HTTP server, crawls JSON endpoints with post-Ack deduplication and rate limiting, and prints the written JSONL records:

```go
package main

import (
	"context"
	"fmt"
	"iter"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type Book struct {
	ID    int64  `anansi:"id,unique" json:"id"`
	Title string `anansi:"title,update" json:"title"`
	URL   string `anansi:"url" json:"url"`
}

func (Book) TableName() string { return "books" }

type bookAPI struct {
	ID    int64  `json:"id"`
	Title string `json:"title"`
}

type starterSpider struct {
	baseURL string
}

func (starterSpider) Name() string { return "starter-books" }

func (s starterSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs(
		[]string{s.baseURL + "/books/1", s.baseURL + "/books/2", s.baseURL + "/books/1"},
		anansi.WithHandler("book"),
	)
}

func (starterSpider) Register(r *anansi.Router) {
	r.Handle("book", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		payload, err := resp.JSON[bookAPI]()
		if err != nil {
			return err
		}
		return scope.EmitItem[Book](Book{
			ID:    payload.ID,
			Title: payload.Title,
			URL:   resp.URL,
		})
	})
}

func main() {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/books/", func(w http.ResponseWriter, r *http.Request) {
		id, _ := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/books/"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":%d,"title":"Anansi Handbook Vol. %d"}`, id, id)
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	outDir, err := os.MkdirTemp("", "anansi-starter-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(outDir)

	pipe := anansi.NewJSONLPipeline(outDir)
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		starterSpider{baseURL: "http://" + ln.Addr().String()},
		anansi.WithConcurrency(4),
		anansi.WithMemoryDedup(),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           20,
			Burst:          5,
			MaxConcurrency: 4,
		})),
		anansi.WithPipeline(pipe),
		anansi.WithPollInterval(20*time.Millisecond),
	)
	if err != nil {
		panic(err)
	}
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := eng.Start(ctx); err != nil {
		panic(err)
	}
	_ = pipe.Close()

	data, err := os.ReadFile(filepath.Join(outDir, "books.jsonl"))
	if err != nil {
		panic(err)
	}
	fmt.Print(string(data))
}
```

## Next Steps

- Walk through installation, POST JSON/Form, and headers: [Quickstart](quickstart.md)
- Explore production multi-module configs & CLI commands: [Production Recipes](../recipes.md)
- Read the SPI contracts and Six System Invariants: [Architecture v5](../architecture.md)
