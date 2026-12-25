# Practical Examples Overview

**Modules:** `anansi`, `examples/*` (zero-dep) & `examples/ext/*` · **Reference:** [Modules, SPI & Errors](/reference/modules-spi.md)

Anansi Spider ships both **copy-paste scenario cookbooks** and **12 runnable examples** covering single-node `AirSpider`, standalone `anansi.Client`, SQL/Mongo/file storage pipelines, anti-bot TLS/JS/browser automation, and multi-node distributed clusters.

## Scenarios by Use Case

Pick the scenario closest to what you are building — every Go snippet on these pages is compile-verified against Go 1.27:

| Scenario | Covered Capabilities | Cookbook Page |
| :--- | :--- | :--- |
| **Crawling & Pagination** | Minimal `AirSpider`, `MetaKey[T]` pagination, GCRA rate limits, POST Form/JSON & `ParseCURL`, Sitemap/RSS streaming | [Crawling & Pagination](examples-crawling.md) |
| **Database & File Storage** | MySQL & PostgreSQL batch Upsert, MongoDB `BulkWrite`, CSV/JSONL/Redis Streams, `DeltaPipeline`, O(1)-RAM file streaming | [Database & File Storage](examples-storage.md) |
| **Anti-Bot, TLS & Browser** | Proxy/account/session pools, Chrome 150 TLS/HTTP2 & soft-block deferral, pure-Go `ext/js`, stealth Chromium & XHR capture | [Anti-Bot, TLS & Browser](examples-antibot-js.md) |
| **Distributed & Resumable** | Disk checkpoints & `CrawlBudget`, zero-Redis MySQL cluster, multi-node Redis cluster, `BatchCoordinator` progress tracking | [Distributed & Resumable](examples-distributed.md) |

## Core Examples (`examples/*`)

Every core example depends **only on the Go 1.27 standard library** and spins up an in-process `127.0.0.1` HTTP server so you can run it offline immediately after cloning:

| Example | Scenario & Key APIs | Run Command |
| :--- | :--- | :--- |
| [**`air_spider` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/air_spider/main.go) | Minimal single-node `AirSpider`, `SeedURLs`, `ExtractLinks`, `Response.JSON[T]`, `WithMemoryDedup`, `RateRule`, `JSONLPipeline` | `go run ./examples/air_spider` |
| [**`standalone_client` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/standalone_client/main.go) | Requests-style `anansi.Client`, `SafeDialer`, `IdentityMiddleware`, `BreakerMiddleware`, `SoftBlock` WAF classification, `SessionPool` eviction | `go run ./examples/standalone_client` |
| [**`control_plane_pipeline` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/control_plane_pipeline/main.go) | Control Plane `BatchCoordinator` + `TaskCoordinator` pumping `SeedTask`s into Data Plane `Engine` writing dual `CSVPipeline` + `JSONLPipeline` | `go run ./examples/control_plane_pipeline` |
| [**`pagination_meta` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/pagination_meta/main.go) | Multi-level category → paginated list → detail crawling with typed `MetaKey[T]`, `BodyStream` + `FSBlobStore`, `ExceptionHandler`/`FailedHandler` | `go run ./examples/pagination_meta` |
| [**`resumable_checkpoint` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/resumable_checkpoint/main.go) | Two-run crash-safe resume with `WithCheckpointDir`, `WithMemoryBloomDedup`, `WithMaxDepth`, `WithDepthPriority`, `WithCrawlBudget`, opt-in `WithRobotsGuard` | `go run ./examples/resumable_checkpoint` |
| [**`delta_sitemap` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/delta_sitemap/main.go) | Incremental crawling with `ParseSitemap`/`ParseFeed`, `ConditionalFetchMiddleware` (`ETag`/`Last-Modified` → `304`), `DeltaPipeline`, `MemoryFreshnessStore` | `go run ./examples/delta_sitemap` |
| [**`softblock_ops` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/softblock_ops/main.go) | Anti-bot `SoftBlock` + `SessionPool` + `HostBreaker`, `HealthMonitor` + `RateLimitedNotifier`, live `Engine.Pause`/`Resume`, read-only `NewAdminHandler` | `go run ./examples/softblock_ops` |

## Extension Examples (`examples/ext/*`)

Extension demos live in a standalone module (`examples/ext/go.mod`, outside root `go.work`) so root `go.mod` preserves its zero-dependency guarantee (ADR-01):

| Example | Capabilities | Prerequisites | Run Command |
| :--- | :--- | :--- | :--- |
| [**`selector_markdown` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/selector_markdown/main.go) | `ext/selector`: multi-charset (GBK/UTF-8) CSS, XPath, JSONPath, Regex, JSON-LD, `MetaMap`, GFM `Markdown` | None (local server) | `(cd examples/ext && GOWORK=off go run ./selector_markdown)` |
| [**`tls_fingerprint` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/tls_fingerprint/main.go) | `ext/tls`: Chrome/Firefox/Safari TLS & HTTP/2 profiles, `FallbackDownloader`, `SafeDialer`, `SessionEvictor` | None (local TLS server) | `(cd examples/ext && GOWORK=off go run ./tls_fingerprint)` |
| [**`rod_spa` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/rod_spa/main.go) | `ext/rod`: pooled headless Chromium, `RenderSpec` actions, `StorageState` login reuse, XHR capture, PNG screenshot, SSRF proxy | Local Chromium / Chrome | `(cd examples/ext && GOWORK=off go run ./rod_spa)` |
| [**`distributed_redis` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/distributed_redis/main.go) | `ext/redis`: sharded Mercator `Frontier`, `BloomAuto`, GCRA + TTL-slot `RateLimiter`, `ProxyPool`, `AccountPool`, `StreamPipeline` | Redis (`-redis`, default `127.0.0.1:6379`) | `(cd examples/ext && GOWORK=off go run ./distributed_redis -redis 127.0.0.1:6379)` |
| [**`sql_mongo_pipelines` ↗**](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/sql_mongo_pipelines/main.go) | `ext/sql` & `ext/mongo`: Postgres `UNNEST` Upsert, MySQL chunked Upsert, MongoDB v2 `BulkWrite` Upsert (Invariant 5) | Postgres / MySQL / Mongo (`-backend`, `-dsn`) | `(cd examples/ext && GOWORK=off go run ./sql_mongo_pipelines -backend postgres -dsn "...")` |

> [!TIP]
> Always run `examples/ext/*` with `GOWORK=off` inside `examples/ext` (or `GOWORK=off go -C examples/ext run ./<name>`). Pass `-help` to `sql_mongo_pipelines` for `postgres` / `mysql` / `mongo` flags.

## Scenario-to-Guide Index

| What You Need | Matching Example(s) | Deep-Dive Guide |
| :--- | :--- | :--- |
| First crawler, POST JSON/Form, custom headers | `air_spider`, `standalone_client` | [Quickstart](quickstart.md) · [Standalone Client](client.md) |
| Multi-level pagination, `MetaKey[T]`, `BodyStream`, error hooks | `pagination_meta` | [Requests & Routing](request-response.md) |
| Resumable checkpoints, Bloom/Expire dedup, budgets, opt-in `robots.txt` | `resumable_checkpoint` | [Dedup & Checkpoints](dedup-checkpoint.md) |
| Soft-block detection, sessions, proxies, accounts, TLS fingerprints | `standalone_client`, `softblock_ops`, `tls_fingerprint` | [Anti-Bot, Sessions & TLS](anti-bot-sessions.md) · [Rate Limits & Proxies](rate-limit-egress.md) |
| Pure-Go JS sandbox & headless Chromium SPA rendering | `rod_spa` | [JS Sandbox & Browser](browser-rod.md) |
| CSS/XPath/JSON-LD/Markdown, Sitemaps, incremental `DeltaPipeline` | `delta_sitemap`, `selector_markdown` | [Selectors & Parsing](selector-parsing.md) · [Pipelines & File Blobs](pipelines-storage.md) |
| Distributed Redis clusters, SQL/Mongo pipelines, Control Plane | `control_plane_pipeline`, `distributed_redis`, `sql_mongo_pipelines` | [Distributed Engine](distributed-spider.md) · [Execution Modes](/reference/execution-modes.md) · [Modules, SPI & Errors](/reference/modules-spi.md) |
| Pause/Resume, `/metrics` Admin HTTP, VCR unit tests, CLI replay | `softblock_ops` | [Ops, CLI & Testing](/reference/ops-testing.md) |

## Copy-Paste Starter (`main.go`)

Save the single file below as `main.go` and run `go run main.go`. It spins up an in-process HTTP server, crawls JSON endpoints with post-Ack deduplication and GCRA rate limiting, and prints the written JSONL records:

<details class="anansi-fold">
<summary>Expand full self-contained starter (<code>main.go</code>, 111 lines)</summary>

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

</details>

## Next Steps

- [Crawling & Pagination](examples-crawling.md) — Copy-paste recipes for single-node crawling, pagination, POST APIs, and Sitemaps
- [Database & File Storage](examples-storage.md) — MySQL, PostgreSQL, MongoDB, Redis Streams, and streaming downloads
- [Anti-Bot, TLS & Browser](examples-antibot-js.md) — Proxy/account pools, Chrome 150 TLS/HTTP2, pure-Go JS sandbox, and stealth Chromium
- [Distributed & Resumable](examples-distributed.md) — Checkpoints, zero-Redis MySQL clusters, Redis clusters, and batch scheduling
