<div class="anansi-hero">
  <div class="anansi-badge">
    <span class="anansi-badge-dot" aria-hidden="true"></span>
    <span>Go 1.27 · Zero-Dep Core · MITNC-1.0</span>
  </div>
  <div class="anansi-hero-head">
    <img src="assets/logo.svg" alt="Anansi Spider" class="anansi-hero-logo" width="42" height="42">
    <h1 class="anansi-hero-title">Anansi Spider</h1>
  </div>
  <p class="anansi-hero-subtitle">
    High-performance distributed <strong>Go 1.27</strong> web crawler framework built on a zero-dependency core SPI (<code>package anansi</code>), Mercator two-level scheduling, two-phase GCRA + TTL-slot rate limiting, delayed M:N commit barriers, and columnar batch pipelines.
  </p>
  <div class="anansi-hero-actions">
    <a class="anansi-btn anansi-btn-primary" href="#/guide/quickstart">Get Started &rarr;</a>
    <a class="anansi-btn anansi-btn-secondary" href="#/reference/architecture">Architecture v5</a>
  </div>
</div>

<div class="anansi-stats">
  <div class="anansi-stat">
    <div class="anansi-stat-value">16,390.0 QPS</div>
    <div class="anansi-stat-label">Unique Pages/s</div>
    <div class="anansi-stat-note">10,001 pages · 16 workers</div>
  </div>
  <div class="anansi-stat">
    <div class="anansi-stat-value">49.34 MiB</div>
    <div class="anansi-stat-label">Peak RSS</div>
    <div class="anansi-stat-note">77.4x lower than Colly</div>
  </div>
  <div class="anansi-stat">
    <div class="anansi-stat-value">0 External Deps</div>
    <div class="anansi-stat-label">Core SPI Module</div>
    <div class="anansi-stat-note">Pure Go 1.27 stdlib</div>
  </div>
  <div class="anansi-stat">
    <div class="anansi-stat-value">6.29 ms</div>
    <div class="anansi-stat-label">Cold Start</div>
    <div class="anansi-stat-note">11.98 MiB idle RSS</div>
  </div>
</div>

<div class="anansi-cards">
  <a class="anansi-card" href="#/guide/quickstart">
    <div class="anansi-card-top">
      <span class="anansi-card-icon" aria-hidden="true">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polygon points="13 2 3 14 12 14 11 22 21 10 12 10 13 2"></polygon></svg>
      </span>
      <span class="anansi-card-arrow" aria-hidden="true">&rarr;</span>
    </div>
    <div class="anansi-card-title">Quickstart</div>
    <div class="anansi-card-desc">Install Go 1.27+, build your first <code>AirSpider</code>, emit typed items, and run self-contained examples.</div>
  </a>
  <a class="anansi-card" href="#/reference/execution-modes">
    <div class="anansi-card-top">
      <span class="anansi-card-icon" aria-hidden="true">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="3" width="7" height="7" rx="1"></rect><rect x="14" y="3" width="7" height="7" rx="1"></rect><rect x="14" y="14" width="7" height="7" rx="1"></rect><rect x="3" y="14" width="7" height="7" rx="1"></rect></svg>
      </span>
      <span class="anansi-card-arrow" aria-hidden="true">&rarr;</span>
    </div>
    <div class="anansi-card-title">Spider Modes &amp; Coordinators</div>
    <div class="anansi-card-desc">Scale from in-memory <code>AirSpider</code> to distributed Redis <code>Engine</code> and SQL Task/Batch Coordinators.</div>
  </a>
  <a class="anansi-card" href="#/guide/anti-bot-sessions">
    <div class="anansi-card-top">
      <span class="anansi-card-icon" aria-hidden="true">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z"></path></svg>
      </span>
      <span class="anansi-card-arrow" aria-hidden="true">&rarr;</span>
    </div>
    <div class="anansi-card-title">Anti-Bot &amp; Browsers</div>
    <div class="anansi-card-desc">Soft-block classifier, session &amp; proxy pools, TLS profiles (<code>ext/tls</code>), pure-Go JS (<code>ext/js</code>), and stealth Chromium (<code>ext/rod</code>).</div>
  </a>
  <a class="anansi-card" href="#/guide/pipelines-storage">
    <div class="anansi-card-top">
      <span class="anansi-card-icon" aria-hidden="true">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><ellipse cx="12" cy="5" rx="9" ry="3"></ellipse><path d="M21 12c0 1.66-4 3-9 3s-9-1.34-9-3"></path><path d="M3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5"></path></svg>
      </span>
      <span class="anansi-card-arrow" aria-hidden="true">&rarr;</span>
    </div>
    <div class="anansi-card-title">Pipelines &amp; Storage</div>
    <div class="anansi-card-desc">Columnar <code>ItemBatch</code> flushes with idempotent Upsert across PostgreSQL, MySQL, MongoDB, CSV, and JSONL.</div>
  </a>
</div>

## Why Anansi Spider?

- **Zero-dependency Go 1.27 core**: Core package `github.com/ShellMonster/anansi-spider/anansi` (root module `github.com/ShellMonster/anansi-spider`) uses only the Go 1.27 standard library (`encoding/json/v2`, `uuid.NewV7()`, `iter.Seq2`, generic methods). Heavy backends live in 7 independent `ext/*` submodules (`ext/redis`, `ext/sql`, `ext/mongo`, `ext/tls`, `ext/rod`, `ext/selector`, `ext/js`).
- **Six System Invariants**: Scoped concurrency slots, Lua-verified fencing tokens, failure-preserving deferrals (`NackDefer`), Post-Ack deduplication, idempotent Upsert defaults, and two-phase graceful shutdown.
- **Pragmatic defaults**: `robots.txt` enforcement is **strictly OFF by default** (opt in explicitly via `WithRobotsGuard`). `SafeDialer` blocks loopback, private CIDRs, and cloud metadata IPs out of the box when enabled.

## Four Execution Modes

Choose the lightest mode that fits your workload and upgrade without rewriting handlers:

| Mode | Entry Point | State Backend | Best For |
| :--- | :--- | :--- | :--- |
| [**AirSpider**](guide/air-spider.md) | `anansi.NewAirSpider` | In-memory (+ optional `WithCheckpointDir`) | Single-node crawls, prototypes, fast local jobs |
| [**Distributed Engine**](guide/distributed-spider.md) | `anansi.NewEngine` | `ext/redis` or `ext/sql` (`Frontier`, `CooldownStore`) + `BloomFilter`, `RateLimiter`, `ProxyPool`, `AccountPool` | Multi-worker horizontal crawling with shared pacing, cooldowns & dedup |
| [**TaskCoordinator**](guide/task-spider.md) | `anansi.NewTaskCoordinator` | `ext/sql` (`PostgresTaskStore` / `MySQLTaskStore`) + `Frontier` | Durable seed task queues with `lease_until` crash recovery & 1:N fan-out tracking |
| [**BatchCoordinator**](guide/batch-spider.md) | `anansi.NewBatchCoordinator` | `TaskStore` + `BatchStore` + `DistributedLock` | Scheduled recurring crawl cycles with `batch_version` fencing & ETA progress |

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
2. [AirSpider Tutorial](guide/air-spider.md) & [Execution Modes](/reference/execution-modes.md) — Step-by-step spider guides from single-node to Redis & SQL Control Plane topologies.
3. [Modules, SPI & Errors](/reference/modules-spi.md) — All 8 modules, SPI backend matrix, sentinel errors, and workspace commands.
4. [Architecture v5](/reference/architecture.md) — Data flow diagrams, Redis key/Lua layouts, ADRs, and the Six System Invariants.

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
