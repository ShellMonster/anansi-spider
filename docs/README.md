# Anansi Spider

High-performance distributed **Go 1.27** web crawler framework built on a zero-dependency core SPI (`package anansi`), Mercator two-level scheduling, two-phase GCRA + TTL-slot rate limiting, delayed M:N commit barriers, and columnar batch pipelines.

## Why Anansi Spider?

- **Zero-dependency Go 1.27 core**: Core package `github.com/ShellMonster/anansi-spider/anansi` (root module `github.com/ShellMonster/anansi-spider`) uses only the Go 1.27 standard library (`encoding/json/v2`, `uuid.NewV7()`, `iter.Seq2`, generic methods). Heavy backends live in 6 independent `ext/*` submodules (`ext/redis`, `ext/sql`, `ext/mongo`, `ext/tls`, `ext/rod`, `ext/selector`).
- **Six System Invariants**: Scoped concurrency slots, Lua-verified fencing tokens, failure-preserving deferrals (`NackDefer`), Post-Ack deduplication, idempotent Upsert defaults, and two-phase graceful shutdown.
- **Pragmatic defaults**: `robots.txt` enforcement is **strictly OFF by default** (opt in explicitly via `WithRobotsGuard`). `SafeDialer` blocks loopback, private CIDRs, and cloud metadata IPs out of the box when enabled.

## Four Execution Modes

Choose the lightest mode that fits your workload and upgrade without rewriting handlers:

| Mode | Entry Point | State Backend | Best For |
| :--- | :--- | :--- | :--- |
| **AirSpider** | `anansi.NewAirSpider` | In-memory (+ optional `WithCheckpointDir`) | Single-node crawls, prototypes, fast local jobs |
| **Distributed Engine** | `anansi.NewEngine` | `ext/redis` (`Frontier`, `BloomFilter`, `RateLimiter`, `ProxyPool`, `AccountPool`) | Multi-worker horizontal crawling with shared pacing & dedup |
| **TaskCoordinator** | `anansi.NewTaskCoordinator` | `ext/sql` (`PostgresTaskStore` / `MySQLTaskStore`) + `Frontier` | Durable seed task queues with `lease_until` crash recovery & 1:N fan-out tracking |
| **BatchCoordinator** | `anansi.NewBatchCoordinator` | `TaskStore` + `BatchStore` + `DistributedLock` | Scheduled recurring crawl cycles with `batch_version` fencing & ETA progress |

Need browser-grade outbound HTTP without a spider or frontier? Use the standalone [`anansi.Client`](guide/client.md).

## Verified Benchmark Highlights

Large-scale local E2E crawl (**`10,001`** unique pages, **`300k`** links, **`16`** workers, median of 3 runs) on Apple M5 Pro, `go1.27.3`, `colly v2.3.0`, `feapder 1.9.3`:

| Framework | Active Crawl Time | Unique Pages/s | Process Wall Time | Peak RSS (MiB) | CPU User + Sys | Raw Pages Fetched |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **`anansi-spider`** | **610.19 ms** | **16,390.0 QPS** | **618.46 ms** | **49.34 MiB** | **5.57 s** (4.55u + 1.02s) | 10,541 (17,212.0 raw QPS) |
| **`gocolly/colly/v2`** | 1,977.11 ms | 5,058.4 QPS | 2,017.22 ms | 3,817.52 MiB | 23.88 s (21.26u + 2.62s) | 24,658 (12,583.7 raw QPS) |
| **Python `feapder 1.9.3`** (active / full\*) | 10,613.72 ms / 11,050.57 ms | 942.3 / 905.0 QPS | 11,775.35 ms | 71.38 MiB | 13.06 s (11.34u + 1.72s) | 10,001 (942.3 raw QPS) |

- **Cold startup & idle RSS**: `6.29 ms` startup and `11.98 MiB` idle RSS (`MemoryBloomFilter` holds 1M URLs in `2.09 MiB` / `2.2 B/URL`).
- **Columnar pipeline hot path**: `BuildItemBatchAny` sustains `32.00M items/s` across `100k` records in a constant `8` allocations.
- **\*`feapder` completion polling**: `feapder.AirSpider` polls completion in a 1-second loop (`tools.delay_time(1)`), so both active crawl time and full `start()/join()` time are shown.
- Full multi-scale (`500` / `2k` / `10k`) and micro-benchmark methodology: [`benchmarks/RESULTS.md`](https://github.com/ShellMonster/anansi-spider/blob/main/benchmarks/RESULTS.md).

## Start Reading

1. [Quickstart](guide/quickstart.md) — Install Go 1.27+, build your first `AirSpider`, and run the built-in examples.
2. [AirSpider, Engine & Coordinators](guide/spiders.md) — Compare single-node, distributed Redis, and SQL Control Plane topologies.
3. [Architecture v5](architecture.md) — Data flow diagrams, Redis key/Lua layouts, ADRs, and the Six System Invariants.
4. [Production Recipes](recipes.md) — Copy-paste production setups for `Client`, anti-bot, `ext/rod`, `ext/selector`, SQL/Mongo/Redis, and Day-2 ops.

## Local Docs Preview & GitHub Pages

Preview this Docsify site locally with zero Node/npm build step:

```bash
python3 -m http.server -d docs 3000
# Open http://localhost:3000
```

To publish on **GitHub Pages**, go to **Settings → Pages → Build and deployment**, set **Source** to **Deploy from a branch**, and select **`main`** with folder **`/docs`**.

## Acknowledgments

Special thanks to **[feapder](https://github.com/Boris-code/feapder)**, whose `AirSpider` ergonomics, distributed task/batch layering, and structured item-to-pipeline flow inspired parts of Anansi Spider's design.

> Engineering rules and ADRs live in [`AGENTS.md`](https://github.com/ShellMonster/anansi-spider/blob/main/AGENTS.md); repository source lives on [GitHub](https://github.com/ShellMonster/anansi-spider).
