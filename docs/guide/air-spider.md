# AirSpider (Single-Node)

**Module:** `anansi` (zero external deps) · **Runnable Example:** [`examples/air_spider/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/air_spider/main.go)

`AirSpider` is the fastest way to write and run a single-process crawler in Go 1.27. `anansi.NewAirSpider` pre-wires an in-memory Mercator `MemoryFrontier`, tuned `HTTPDownloader`, compiled columnar `ItemBatchBuilder`, and `ConsolePipeline` (when no pipeline is passed), validates options upfront, and exits cleanly as soon as all queued work settles.

## When to Use `AirSpider`

- Local scripts, prototypes, and single-machine crawls up to millions of URLs (pair with `WithMemoryBloomDedup` for ~2.2 B/URL memory).
- Jobs that need zero Redis or SQL infrastructure — optionally enable `WithCheckpointDir` for crash-safe disk resumes.
- Whenever you want the exact same `Spider` code to scale up later to [Distributed Engine](distributed-spider.md), [Task Spider](task-spider.md), or [Batch Spider](batch-spider.md) with zero handler rewrites.

## Minimal Runnable Example

Implement `anansi.Spider` (`Name`, `Seed`, `Register`), define a typed item implementing `TableNamer`, emit follow-up requests via `scope.EmitRequest`, and emit records via `scope.EmitItem[T]`:

```go
package main

import (
	"context"
	"iter"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type Quote struct {
	ID   string `anansi:"id,unique" json:"id"`
	Text string `anansi:"text,update" json:"text"`
	URL  string `anansi:"url" json:"url"`
}

func (Quote) TableName() string { return "quotes" }

type QuoteSpider struct{}

func (QuoteSpider) Name() string { return "quotes" }

func (QuoteSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs(
		[]string{"https://example.com/quotes"},
		anansi.WithHandler("list"),
	)
}

func (QuoteSpider) Register(r *anansi.Router) {
	r.Handle("list", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		for _, link := range anansi.ExtractLinks(resp) {
			if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("detail"))); err != nil {
				return err
			}
		}
		return nil
	})

	r.Handle("detail", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		return scope.EmitItem[Quote](Quote{
			ID:   resp.Request.ID,
			Text: string(resp.Body),
			URL:  resp.URL,
		})
	})
}

func main() {
	pipe := anansi.NewJSONLPipeline("./out")
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		QuoteSpider{},
		anansi.WithConcurrency(8),
		anansi.WithMemoryDedup(),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           10,
			Burst:          5,
			MaxConcurrency: 4,
		})),
		anansi.WithPipeline(pipe),
		anansi.WithCheckpointDir("./checkpoints"),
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

> [!NOTE]
> Cross-Ack historical deduplication is **off by default** in `NewAirSpider`. Opt in explicitly with `anansi.WithMemoryDedup()` (exact 64-shard set) or `anansi.WithMemoryBloomDedup(expectedItems, fpRate)` (probabilistic Bloom).

## Common Options

| Option | Default | Purpose |
| :--- | :--- | :--- |
| `anansi.WithConcurrency(n)` | `16` | Number of concurrent worker goroutines popping from `Frontier` |
| `anansi.WithMemoryDedup()` | Off | Exact 64-shard in-memory Post-Ack URL deduplication (`MemorySetFilter`) |
| `anansi.WithMemoryBloomDedup(n, fp)` | Off | Compact in-memory Bloom filter (~2.2 B/URL at `0.001` FP rate) |
| `anansi.WithRateLimit(rules...)` | Unlimited | Declarative GCRA pacing + concurrency slot rules (`DefaultPolicyRule`, `DomainPolicyRule`) |
| `anansi.WithPipeline(ps...)` | `ConsolePipeline` | One or more columnar output pipelines (`JSONLPipeline`, `CSVPipeline`, `ext/sql`, `ext/mongo`) |
| `anansi.WithCheckpointDir(dir)` | Off | Atomic disk checkpointing (`<dir>/checkpoint.json`) + automatic resume on restart |
| `anansi.WithCheckpointInterval(d)` | `30s` | Periodic checkpoint flush interval while running |
| `anansi.WithMaxDepth(d)` | `0` (unlimited) | Drop child requests deeper than `d` before entering `Frontier` |
| `anansi.WithCrawlBudget(b)` | Unlimited | Stop cleanly at `MaxRequests`, `MaxItems`, or `MaxDuration` without losing queued URLs |
| `anansi.WithShutdownTimeout(d)` | `30s` | Phase 2 drain timeout for in-flight parses, flushes, and acks (Invariant 6) |
| `anansi.WithDebug(opts)` | Off | Single-worker local debugging (`Concurrency=1`, disables filter/proxy, console output) |

## Lifecycle Hooks & Live Controls

Any `Spider` can optionally implement one or more hook interfaces without changing its `NewAirSpider` wiring:

| Optional Interface | Method Signature | When It Runs |
| :--- | :--- | :--- |
| `anansi.LifecycleHooks` | `OnStart(ctx) error` / `OnEnd(ctx) error` | Before seeding starts / after Phase 2 drain finishes |
| `anansi.RequestModifier` | `ModifyRequest(ctx, req) error` | Right before middleware/download (outside concurrency slot) |
| `anansi.Validator` | `Validate(ctx, resp) error` | After download, before routing to a `HandlerFunc` |
| `anansi.ExceptionHandler` | `OnException(ctx, req, resp, err) (*Request, error)` | Before `NackRetry`; can replace request or override disposition |
| `anansi.FailedHandler` | `OnFailed(ctx, req, resp, err) error` | On terminal failure right before `DeadLetterSink` |

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type HookedSpider struct {
	anansi.Spider
}

func (HookedSpider) OnStart(_ context.Context) error { return nil }
func (HookedSpider) OnEnd(_ context.Context) error   { return nil }

func (HookedSpider) ModifyRequest(_ context.Context, req *anansi.Request) error {
	req.Headers.Set("X-Crawl-Mode", "air")
	return nil
}

func (HookedSpider) Validate(_ context.Context, resp *anansi.Response) error {
	if resp.StatusCode == 404 {
		return anansi.ErrDrop
	}
	return nil
}

func (HookedSpider) OnException(_ context.Context, req *anansi.Request, _ *anansi.Response, err error) (*anansi.Request, error) {
	if errors.Is(err, anansi.ErrBlockedAddress) {
		return nil, anansi.Fatal(err)
	}
	return req, nil
}

func pauseWindow(ctx context.Context, eng *anansi.Engine) {
	eng.Pause()
	defer eng.Resume()
	snap := eng.Stats()
	fmt.Printf("paused=%v saved=%d p95=%s\n", eng.Paused(), snap.ItemsSaved, snap.DownloadLatencyP95)
	select {
	case <-time.After(time.Second):
	case <-ctx.Done():
	}
}
```

> [!TIP]
> Calling `eng.Pause()` stops workers from popping new URLs while letting in-flight downloads, parses, and `ItemBuffer` flushes finish cleanly; calling `eng.Resume()` wakes them immediately.

## Next Steps

- [Distributed Engine](distributed-spider.md) — Scale the exact same `Spider` across multiple workers with Redis or SQL
- [Requests & Routing](request-response.md) — Pass typed pagination state via `MetaKey[T]` and register multi-stage routes
- [Dedup & Checkpoints](dedup-checkpoint.md) — Deep dive into disk checkpoint resumes, `CrawlBudget`, and Post-Ack dedup
