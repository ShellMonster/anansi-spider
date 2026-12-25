# Anansi Spider

English | [简体中文](README.zh-CN.md)

High-performance distributed **Go 1.27** web crawler framework built on a zero-dependency core SPI, Mercator two-level scheduling, two-phase GCRA + TTL-slot rate limiting, delayed M:N commit barriers, and columnar batch pipelines.

## Features

- **Zero-dependency Go 1.27 core**: Pure stdlib `package anansi` (`encoding/json/v2`, `uuid.NewV7()`, `iter.Seq2`, generic methods); heavy backends live in independent `ext/*` submodules.
- **High throughput & bounded memory**: `16,390.0 QPS` at `49.34 MiB` Peak RSS on 10k pages (`6.29 ms` cold start, `11.98 MiB` idle RSS).
- **Mercator scheduling & two-phase rate limiting**: Bucket-readiness + priority `Frontier`, atomic GCRA `ReservePacing`, TTL-leased `AcquireSlot`, and decoupled `EgressPlanner`.
- **Post-Ack dedup & columnar pipelines**: Ref-counted `CommitBarrier`, 64-shard Bloom dedup at `2.2 B/URL` running strictly post-Ack, and columnar `ItemBatch` at `32.00M items/s` (PostgreSQL, MySQL, MongoDB, Redis Streams, CSV, JSONL).
- **Anti-bot & 3-tier JS stack**: `ext/tls` (Chrome 144–150 profiles, JA3/Akamai H2), `AntiBotClassifierMiddleware` / `WithSoftBlockDefer` + `SessionPool`, `ext/js` pure-Go `sobek` sandbox, and `ext/rod` (stealth Chromium, `WithLightweightCDP`, `RenderSpec`, XHR capture, localhost SSRF proxy).
- **Multi-charset parsing & LLM Markdown**: `ext/selector` lazily decodes `gbk`/`gb18030`/`big5`/`shift_jis`/`utf-8` for CSS, XPath, JSON, Regex, zero-new-dep `JSONLD()`, `MetaMap()`, and bounded GFM `Markdown()`.
- **Resumable & incremental crawling**: Single-node checkpoints (`WithCheckpointDir` + bucket cooldowns) and distributed Redis/SQL backends (`PostgresFrontier`/`MySQLFrontier` + `CooldownStore`), `WithCrawlBudget`, `WithMaxDepth`, `304` conditional fetch, and `DeltaPipeline`.
- **Standalone client & Day-2 ops**: Standalone `anansi.Client`, `Engine.Pause`/`Resume`, read-only `/metrics` admin handler, streaming `FSBlobStore`, and SSOT-scrubbed `testkit` VCR cassettes.
- **Crawl governance**: **`robots.txt` is strictly OFF by default** (opt in explicitly via `WithRobotsGuard`).

## Modules

| Module | Import Path | Purpose |
| :--- | :--- | :--- |
| `.` ([`anansi/`](anansi/)) | `github.com/ShellMonster/anansi-spider/anansi` | Zero-dep core SPI, `Engine`, `AirSpider`, `Client`, `HTTPDownloader`, `SafeDialer`, `SessionPool`, checkpoints, CSV/JSONL, `FSBlobStore` |
| [`ext/redis`](ext/redis/) | `.../ext/redis` | Sharded Mercator `Frontier`, dual `BloomFilter`, GCRA/Slot `RateLimiter`, `ProxyPool`, `AccountPool`, `CooldownStore`, `Lock`, `Cache`, `StreamPipeline` |
| [`ext/sql`](ext/sql/) | `.../ext/sql` | PostgreSQL `UNNEST` & MySQL Upsert pipelines, `PostgresFrontier`/`MySQLFrontier`, `CooldownStore`, `TaskStore`/`BatchStore`, `MySQLDistributedLock` |
| [`ext/rod`](ext/rod/) | `.../ext/rod` | Pooled stealth headless Chromium `RenderDownloader`, `WithLightweightCDP`, incognito `BrowserContext`, `RenderSpec`, XHR capture, SSRF guard proxy |
| [`ext/tls`](ext/tls/) | `.../ext/tls` | Single-engine `bogdanfinn/tls-client` TLS/H2/H3 impersonation (Chrome 144–150, `ParseJA3` + `ParseAkamaiH2`), `SafeDialer` parity, `EvictSession` |
| [`ext/selector`](ext/selector/) | `.../ext/selector` | Multi-charset lazy CSS, XPath, JSON (`gjson`), Regex, `JSONLD()`, `MetaMap()`, bounded GFM `Markdown()` |
| [`ext/mongo`](ext/mongo/) | `.../ext/mongo` | Columnar `ItemBatch` to chunked MongoDB v2 `BulkWrite` Upsert/Ignore pipeline |
| [`ext/js`](ext/js/) | `.../ext/js` | Pure-Go zero-CGO sandboxed ECMAScript evaluator (`grafana/sobek`) for SSR state extraction & pure-JS token signers |

Also included: [`cmd/anansi`](cmd/anansi/) (CLI), [`testkit/`](testkit/) (SPI conformance & VCR), [`examples/`](examples/) (runnable demos), [`e2e/`](e2e/) (cross-module suite), and [`benchmarks/`](benchmarks/) (reproducible harness).

## Installation

Requires **Go 1.27+**.

```sh
# Core framework (zero external dependencies)
go get github.com/ShellMonster/anansi-spider/anansi

# Optional independent extension modules (install only what you need)
go get github.com/ShellMonster/anansi-spider/ext/redis
go get github.com/ShellMonster/anansi-spider/ext/sql
go get github.com/ShellMonster/anansi-spider/ext/mongo
go get github.com/ShellMonster/anansi-spider/ext/tls
go get github.com/ShellMonster/anansi-spider/ext/rod
go get github.com/ShellMonster/anansi-spider/ext/selector
go get github.com/ShellMonster/anansi-spider/ext/js
```

## Quickstart

```go
package main

import (
	"context"
	"iter"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type Article struct {
	ID    int64  `anansi:"id,unique"`
	Title string `anansi:"title,update"`
	URL   string `anansi:"url"`
}

func (Article) TableName() string { return "articles" }

type MySpider struct{}

func (MySpider) Name() string { return "articles" }
func (MySpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs([]string{"https://example.com/articles"}, anansi.WithHandler("list"))
}
func (MySpider) Register(r *anansi.Router) {
	r.Handle("list", func(_ context.Context, s *anansi.Scope, resp *anansi.Response) error {
		for _, link := range anansi.ExtractLinks(resp) {
			if err := s.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("detail"))); err != nil {
				return err
			}
		}
		return nil
	})
	r.Handle("detail", func(_ context.Context, s *anansi.Scope, resp *anansi.Response) error {
		return s.EmitItem[Article](Article{URL: resp.URL})
	})
}

func main() {
	pipe := anansi.NewJSONLPipeline("./out")
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		MySpider{},
		anansi.WithConcurrency(8),
		anansi.WithMemoryDedup(),
		anansi.WithPipeline(pipe),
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

Run any of the built-in self-contained examples:

```sh
go run ./examples/air_spider
go run ./examples/standalone_client
go run ./examples/control_plane_pipeline
```

## Benchmarks

Large-scale local E2E crawl (`10,001` unique pages, `300k` links, `16` workers, median of 3 runs) on Apple M5 Pro, `go1.27.3`, `colly v2.3.0`, `feapder 1.9.3`:

| Framework | Active Crawl Time | Unique Pages/s | Process Wall Time | Peak RSS (MiB) | CPU User + Sys | Raw Pages Fetched |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **`anansi-spider`** | **610.19 ms** | **16,390.0 QPS** | **618.46 ms** | **49.34 MiB** | **5.57 s** (4.55u + 1.02s) | 10,541 (17,212.0 raw QPS) |
| **`gocolly/colly/v2`** | 1,977.11 ms | 5,058.4 QPS | 2,017.22 ms | 3,817.52 MiB | 23.88 s (21.26u + 2.62s) | 24,658 (12,583.7 raw QPS) |
| **Python `feapder 1.9.3`** (active / full\*) | 10,613.72 ms / 11,050.57 ms | 942.3 / 905.0 QPS | 11,775.35 ms | 71.38 MiB | 13.06 s (11.34u + 1.72s) | 10,001 (942.3 raw QPS) |

- **Invariant 4 (Post-Ack Dedup)**: `Filter.AddBatch` runs strictly after `Frontier.AckBatch` succeeds (paired with Idempotent Upsert), producing `5.4%` at-least-once redelivery (`10,541` raw fetches) under 30x fan-in while staying **3.24x faster** and **77.4x lower Peak RSS** than `colly/v2`.
- **\*`feapder` completion polling**: `feapder.AirSpider` polls completion in a 1-second loop (`tools.delay_time(1)`), so both active crawl time (until the `10,000`-th item flushes) and full `start()/join()` time are reported.

Reproduce via `./benchmarks/run_all.sh` — see [`benchmarks/RESULTS.md`](benchmarks/RESULTS.md) for all scales (`500`/`2k`/`10k`) and micro-benchmarks.

## Anti-Bot & Stealth Verification

Live verification against public bot and fingerprint detectors (`v0.1.0` / `main @ ba8681f`, macOS arm64 / Chrome for Testing 156) covering **`ext/rod` Stealth Chromium** (both standalone `WithStealth(true)` and `WithStealth(true)` + `IdentityMiddleware(ProfileChrome150)`) and **`ext/tls`** (`ProfileChrome150` + `IdentityMiddleware`):

| Detector / Target | Module & Mode | Result | Key Signals Verified |
| :--- | :--- | :--- | :--- |
| **Rebrowser Bot Detector** (`bot-detector.rebrowser.net`) | `ext/rod` (`WithStealth(true)` ± `IdentityMiddleware`) | **All active checks pass** | `runtimeEnableLeak`, `navigatorWebdriver`, `ipcFloodingProtection`, `platformMismatch`, `headless` ("No signs of headless Chrome"), `workerConsistency`, `nativeTampering`, `useragent` all green; `mainWorldExecution` & `sourceUrlLeak` untriggered via `Page.createIsolatedWorld` |
| **DeviceAndBrowserInfo** (`are_you_a_bot`) | `ext/rod` (standalone & `ProfileChrome150`) | **You are human!** | `isBot: false` (`0/22` bot flags, `hasInconsistentWorkerValues: false`) |
| **BrowserScan** (`bot-detection`) | `ext/rod` (standalone & `ProfileChrome150`) | **Normal** | All 4 indicators (`Webdriver`, `User-Agent`, `CDP`, `Navigator`) clear |
| **Pixelscan** (`bot-check`) | `ext/rod` (standalone & `ProfileChrome150`) | **You're Definitely a Human** | `Navigator 73/73`, `Webdriver 37/37`, `CDP 2/2`, `User Agent` all clear |
| **CreepJS** | `ext/rod` (standalone & `ProfileChrome150`) | **0% headless · 0% stealth** | `webDriverIsOn: false`, `hasHeadlessUA: false`, `hasHeadlessWorkerUA: false`, `uaDataIsBlank: false` |
| **SannySoft & Intoli** | `ext/rod` (standalone & `ProfileChrome150`) | **100% pass** | Native `navigator.webdriver === false`, zero `HeadlessChrome/` UA leakage |
| **BrowserLeaks JS, WebGL & WebRTC** | `ext/rod` (standalone & `ProfileChrome150`) | **Clean desktop metrics · No WebRTC leak** | `1366×856` outer/screen geometry (no `800×600` letterboxing), valid `languages` & `userAgentData` (`Google Chrome` brand), `WebRTC ✔ No Leak` (`0` non-proxied UDP candidates via `Default/Preferences`) |
| **FingerprintJS BotD, Brotector & OverpoweredJS** | `ext/rod` (standalone & `ProfileChrome150`) | **Human · 0 score · All clear** | `You are not a bot.` / `avg-score: 0` / `Anomaly checks: all clear`; `TZP` `shared worker [✓ match]` & `en-US` `Intl` sync |
| **`tls.peet.ws` / `tls.browserleaks.com` / `tools.scrapfly.io` / `fp.impersonate.pro`** | `ext/tls` (`ProfileChrome150` + `IdentityMiddleware`) | **Chrome 150 H2/H3/JA4 exact** | JA4 `t13d1517h2_8daaf6152771_cb7bf5808d99`, Akamai H2 `52d84b11737d980aef856699f885ca86`, verified `HTTP/3` (`WithEnableHTTP3(true)` on `fp.impersonate.pro` & Cloudflare `http=http/3`), RFC 9218 `Priority` (`u=0, i` / `u=1, i`), `ModeFetch` `Accept: */*`, W3C `DeriveSecFetchSite` + `Origin`/`Content-Type` wire order, 100% SSOT `ChromeHeaderOrder()` match |

- **Environment note**: Live results were captured on macOS arm64 (real Metal GPU; GPU-less Linux containers expose SwiftShader WebGL), and public detector heuristics evolve over time. See [`docs/guide/anti-bot-sessions.md`](docs/guide/anti-bot-sessions.md) and [`docs/guide/browser-rod.md`](docs/guide/browser-rod.md) for TLS/session profiles and stealth browser configuration.

## Documentation

- **Documentation Site (Docsify)**: [English](https://shellmonster.github.io/anansi-spider/) | [简体中文](https://shellmonster.github.io/anansi-spider/#/zh-cn/) — Full guides & reference (local preview: `python3 -m http.server -d docs 3000`).
- [`docs/recipes.md`](docs/recipes.md) — Production recipes (`Client`, anti-bot/sessions, `ext/rod`, `ext/selector`, resumable/delta, distributed Redis/SQL/Mongo, Day-2 ops), CLI, and testing guide.
- [`docs/architecture.md`](docs/architecture.md) — Architecture v5, SPI contracts, Redis key/Lua layouts, and Six System Invariants.
- [`benchmarks/RESULTS.md`](benchmarks/RESULTS.md) — Full multi-scale & micro-benchmark report.
- [`AGENTS.md`](AGENTS.md) — Engineering rulebook, ADRs, and SSOT rules.

## Acknowledgments

Special thanks to **[feapder](https://github.com/Boris-code/feapder)**. Anansi Spider drew inspiration from parts of its design, including `AirSpider` ergonomics, distributed task/batch layering, and structured item-to-pipeline flow.

## License

Licensed under the [MIT + NO CLAUDE License (MITNC-1.0)](LICENSE) (`SPDX-License-Identifier: LicenseRef-MITNC-1.0`).
