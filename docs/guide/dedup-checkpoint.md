# Dedup, Checkpoints & Budgets

Anansi Spider is designed for crash-safe, resumable, bounded crawling — pairing Post-Ack deduplication with atomic `WireEnvelope` checkpoints, depth controls, crawl budgets, and strictly opt-in `robots.txt` governance.

## Post-Ack Deduplication (Invariant 4)

Deduplication operates at two layers:

1. **Active Frontier dedup (`Request.FilterRepeat = true`)**: Prevents duplicate `fp1:` fingerprints from stacking in the active queue or in-flight set.
2. **Historical `Filter` dedup (explicit opt-in)**: Checks `Filter.ContainsBatch` before enqueuing and writes `Filter.AddBatch` **strictly after `Frontier.AckBatch` succeeds** (Invariant 4). If a worker crashes mid-parse or during pipeline flush, the URL is retried instead of being permanently suppressed.

| Implementation | Scope | Footprint / Behavior |
| :--- | :--- | :--- |
| `anansi.WithMemoryDedup()` / `MemorySetFilter` | Single node | Exact 64-shard `map[string]struct{}` |
| `anansi.WithMemoryBloomDedup(n, fp)` / `MemoryBloomFilter` | Single node | 64-shard Bloom (`2.09 MiB` / `2.2 B/URL` at 1M URLs, `fp=0.001`) |
| `ext/redis.BloomFilter` (`anansi.BloomAuto`) | Distributed | Detect-once & pin in `:dedup:meta` (`COMMAND INFO BF.MADD`), fail-fast on mismatch (ADR-11) |
| `ext/redis.BloomFilter` (`anansi.BloomNative`) | Distributed | 64 MiB-capped sharded `SETBIT` Lua bitmaps (standard Redis) |
| `ext/redis.BloomFilter` (`anansi.BloomRedisStack`) | Distributed | Native RedisBloom `BF.*` commands on isolated `:bf:stack` key |
| `ext/redis.ExpireFilter` | Distributed | Sliding-window TTL ZSET dedup for periodic re-crawls |

> **Database row-level deduplication (`ext/sql` & `ext/mongo`)**: Because Post-Ack Dedup guarantees at-least-once delivery under crashes or dense concurrent fan-in, all built-in SQL/Mongo pipelines default to idempotent Upsert/Ignore (Invariant 5) and perform intra-chunk unique-key deduplication (`ext/sql` prevents PostgreSQL `SQLSTATE 21000` / duplicate MySQL keys within a single batch). For content-change suppression across crawls, add [`DeltaPipeline`](pipelines-storage.md).

### Choosing a Custom `Filter` (Set, Bloom, Redis BloomAuto & ExpireFilter)

Pass any `anansi.Filter` via `anansi.WithFilter(...)` (last option wins over `WithMemoryDedup` / `WithMemoryBloomDedup`):

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

func selectDedupFilter(ctx context.Context, mode string, rdb goredis.UniversalClient) (anansi.Filter, error) {
	switch mode {
	case "memory-set":
		// Exact 64-shard in-memory set (ideal for <= 500k URLs)
		return anansi.NewMemorySetFilter(), nil

	case "memory-bloom":
		// Compact 64-shard pure-Go Bloom filter (~2.09 MiB for 1M URLs @ fp=0.001)
		return anansi.NewMemoryBloomFilter(1_000_000, 0.001)

	case "redis-bloom":
		// Distributed dual-mode Bloom: detects RedisBloom once and pins in :dedup:meta (ADR-11)
		return extredis.NewBloomFilter(ctx, extredis.BloomConfig{
			Client:        rdb,
			Spider:        "catalog",
			Mode:          anansi.BloomAuto,
			ExpectedItems: 5_000_000,
			FPRate:        0.001,
		})

	case "redis-expire":
		// Sliding-window TTL ZSET dedup so URLs automatically become eligible again after 24h
		return extredis.NewExpireFilter(extredis.ExpireFilterConfig{
			Client: rdb,
			Spider: "catalog",
			TTL:    24 * time.Hour,
		})

	default:
		return nil, fmt.Errorf("unknown dedup filter mode %q", mode)
	}
}
```

## Single-Node Resumable Checkpoints (`WithCheckpointDir`)

Persist `MemoryFrontier` pending URLs, active bucket cooldowns, and `MemorySetFilter` / `MemoryBloomFilter` state to `<dir>/checkpoint.json` as an atomic `WireEnvelope` file (`0700`/`0600` permissions, temp-file + `fsync` + rename):

- Captured periodically (`WithCheckpointInterval`, default `30s`) and automatically on graceful shutdown.
- Exports `CheckpointFrontier.ExportPending()` and optional `CheckpointCooldownFrontier.ExportBucketCooldowns(now)` (persisted in `CheckpointSnapshot.BucketCooldowns`) **before** `CheckpointFilter.ExportCheckpoints()` so concurrent `InFlight -> Ack -> Filter.AddBatch` transitions can never fall through the gap.
- On restart with the same `WithCheckpointDir`, `Engine` automatically restores pending requests, dedup state, and any unexpired `CheckpointSnapshot.BucketCooldowns` via `Frontier.CooldownBucket` so cooled-down domains are never hammered immediately after pause/resume.

For **distributed resume**, `ext/redis.Frontier` + `ext/redis.BloomFilter` and relational `ext/sql` frontiers (`PostgresFrontier` / `MySQLFrontier`) persist both queued URLs and bucket cooldowns durably; restarting workers reclaim expired leases automatically.

## Depth Bounds, Priority & `CrawlBudget`

- **`WithMaxDepth(n)`**: Rejects seeds and emitted child requests whose `RequestDepth(req) > n` at the emit boundary **before** `Frontier.PushBatch` or `Filter`.
- **`WithDepthPriority(delta)`**: Adjusts child `Priority` by `childDepth * delta` (positive `delta` = BFS, negative `delta` = DFS, since lower `Priority` runs first).
- **`WithCrawlBudget(CrawlBudget{MaxRequests, MaxItems, MaxDuration})`**: Enforces production stop limits at full concurrency. Once any positive threshold triggers, `Engine` initiates **Phase 1 graceful shutdown** (`Engine.Stop()`, Invariant 6) so in-flight work drains cleanly while unpopped URLs remain intact in `Frontier` for later resume.

### Complete Two-Run Resumable Crawl (`WithCheckpointDir` + `WithCrawlBudget` + `WithMaxDepth`)

In this two-run workflow, Run 1 stops cleanly when `CrawlBudget{MaxRequests: 2}` triggers — saving both the remaining pending URLs and the post-Ack Bloom dedup state into `<checkpointDir>/checkpoint.json`. Run 2 opens the same `WithCheckpointDir`, skips already-acked URLs, and finishes the rest of the crawl:

```go
package main

import (
	"context"
	"fmt"
	"iter"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type PageRecord struct {
	URL   string `anansi:"url,unique"`
	Depth int    `anansi:"depth"`
}

func (PageRecord) TableName() string { return "pages" }

type ResumableSpider struct {
	seeds []string
}

func (ResumableSpider) Name() string { return "resumable-docs" }

func (s ResumableSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs(s.seeds, anansi.WithHandler("page"))
}

func (ResumableSpider) Register(r *anansi.Router) {
	r.Handle("page", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		for _, link := range anansi.ExtractLinks(resp) {
			if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("page"))); err != nil {
				return err
			}
		}
		return scope.EmitItem[PageRecord](PageRecord{
			URL:   resp.URL,
			Depth: anansi.RequestDepth(resp.Request),
		})
	})
}

func runBoundedPhase(
	ctx context.Context,
	spider anansi.Spider,
	checkpointDir string,
	outDir string,
	maxRequests int64,
) (anansi.StatsSnapshot, error) {
	pipe := anansi.NewJSONLPipeline(outDir)
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(4),
		anansi.WithMemoryBloomDedup(100_000, 0.001),
		anansi.WithCheckpointDir(checkpointDir),
		anansi.WithCheckpointInterval(10*time.Second),
		anansi.WithMaxDepth(2),
		anansi.WithDepthPriority(10), // positive = BFS; negative = DFS
		anansi.WithCrawlBudget(anansi.CrawlBudget{
			MaxRequests: maxRequests,
			MaxDuration: 5 * time.Minute,
		}),
		anansi.WithPipeline(pipe),
	)
	if err != nil {
		return anansi.StatsSnapshot{}, err
	}
	defer eng.Close()

	if err := eng.Start(ctx); err != nil {
		return anansi.StatsSnapshot{}, err
	}
	return eng.Stats(), pipe.Close()
}

func runTwoPhaseResumableCrawl(ctx context.Context, checkpointDir, outDir string) error {
	spider := ResumableSpider{
		seeds: []string{
			"https://example.com/docs/1",
			"https://example.com/docs/2",
			"https://example.com/docs/3",
			"https://example.com/docs/4",
		},
	}

	// Run 1: stop cleanly after 2 requests and persist pending Frontier + Bloom state
	run1, err := runBoundedPhase(ctx, spider, checkpointDir, outDir, 2)
	if err != nil {
		return err
	}
	fmt.Printf("run 1: downloads=%d items=%d\n", run1.DownloadsTotal, run1.ItemsSaved)

	// Run 2: reopen the same checkpointDir; already-acked URLs are skipped and pending URLs finish
	run2, err := runBoundedPhase(ctx, spider, checkpointDir, outDir, 50)
	if err != nil {
		return err
	}
	fmt.Printf("run 2: downloads=%d items=%d\n", run2.DownloadsTotal, run2.ItemsSaved)
	return nil
}
```

## Opt-In `robots.txt` Governance (OFF by Default)

> **`RobotsGuard` is strictly OFF by default.** Anansi Spider sends **zero** `/robots.txt` requests unless you explicitly attach `anansi.WithRobotsGuard(...)`.

When opted in, `RobotsGuard` evaluates RFC 9309 rules **before** `AccountPool.Acquire`, `SessionPool.Acquire`, `EgressPlanner.Plan`, and `AcquireSlot`:

- Singleflight-coalesced `/robots.txt` fetches capped at `500 KiB` (RFC 9309 §2.5), cached in `MemoryRobotsStore` (default bounded 4,096 origins) or `ext/redis.RobotsStore`.
- Fails open on transient fetch errors by default (`WithRobotsFailOpen(true)`), while always failing closed on SSRF `ErrBlockedAddress`.
- Optional `WithRobotsRespectCrawlDelay(true)` enforces `Crawl-delay` pre-slot. Disallowed URLs return `ErrRobotsDisallowed` without burning retries or poisoning egress pools.

```go
package main

import (
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func buildSpiderWithOptInRobots(spider anansi.Spider, pipe anansi.Pipeline) (*anansi.Engine, error) {
	// RobotsGuard is strictly OFF by default; instantiate and pass WithRobotsGuard
	// only when you explicitly want RFC 9309 /robots.txt enforcement.
	robots := anansi.NewRobotsGuard(
		anansi.WithRobotsUserAgent("AnansiBot/1.0"),
		anansi.WithRobotsTTL(time.Hour),
		anansi.WithRobotsFailOpen(true),
		anansi.WithRobotsRespectCrawlDelay(true),
	)

	return anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(8),
		anansi.WithMemoryBloomDedup(1_000_000, 0.001),
		anansi.WithCheckpointDir("./checkpoints"),
		anansi.WithMaxDepth(3),
		anansi.WithCrawlBudget(anansi.CrawlBudget{
			MaxRequests: 10_000,
			MaxItems:    5_000,
			MaxDuration: 30 * time.Minute,
		}),
		anansi.WithRobotsGuard(robots),
		anansi.WithPipeline(pipe),
	)
}
```
