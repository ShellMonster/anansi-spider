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

## Single-Node Resumable Checkpoints (`WithCheckpointDir`)

Persist `MemoryFrontier` pending URLs and `MemorySetFilter` / `MemoryBloomFilter` state to `<dir>/checkpoint.json` as an atomic `WireEnvelope` file (`0700`/`0600` permissions, temp-file + `fsync` + rename):

- Captured periodically (`WithCheckpointInterval`, default `30s`) and automatically on graceful shutdown.
- Exports `CheckpointFrontier.ExportPending()` **before** `CheckpointFilter.ExportCheckpoints()` so concurrent `InFlight -> Ack -> Filter.AddBatch` transitions can never fall through the gap.
- On restart with the same `WithCheckpointDir`, `Engine` automatically restores pending requests and dedup state.

For **distributed resume**, `ext/redis.Frontier` and `ext/redis.BloomFilter` are already durable in Redis; restarting workers reclaims expired `:inflight` leases automatically.

## Depth Bounds, Priority & `CrawlBudget`

- **`WithMaxDepth(n)`**: Rejects seeds and emitted child requests whose `RequestDepth(req) > n` at the emit boundary **before** `Frontier.PushBatch` or `Filter`.
- **`WithDepthPriority(delta)`**: Adjusts child `Priority` by `childDepth * delta` (positive `delta` = BFS, negative `delta` = DFS, since lower `Priority` runs first).
- **`WithCrawlBudget(CrawlBudget{MaxRequests, MaxItems, MaxDuration})`**: Enforces production stop limits at full concurrency. Once any positive threshold triggers, `Engine` initiates **Phase 1 graceful shutdown** (`Engine.Stop()`, Invariant 6) so in-flight work drains cleanly while unpopped URLs remain intact in `Frontier` for later resume.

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

func buildBoundedResumableSpider(spider anansi.Spider, pipe anansi.Pipeline) (*anansi.Engine, error) {
	robots := anansi.NewRobotsGuard(
		anansi.WithRobotsUserAgent("AnansiBot/1.0"),
		anansi.WithRobotsTTL(time.Hour),
		anansi.WithRobotsRespectCrawlDelay(true),
	)

	return anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(8),
		anansi.WithMemoryBloomDedup(1_000_000, 0.001),
		anansi.WithCheckpointDir("./checkpoints"),
		anansi.WithCheckpointInterval(30*time.Second),
		anansi.WithMaxDepth(3),
		anansi.WithDepthPriority(-10), // negative = DFS; positive = BFS
		anansi.WithCrawlBudget(anansi.CrawlBudget{
			MaxRequests: 10_000,
			MaxItems:    5_000,
			MaxDuration: 30 * time.Minute,
		}),
		// Explicitly opt in to RFC 9309 robots.txt (OFF unless passed):
		anansi.WithRobotsGuard(robots),
		anansi.WithPipeline(pipe),
	)
}
```
