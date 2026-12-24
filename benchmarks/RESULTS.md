# Anansi Spider Multi-Scale Benchmark Results (`anansi-spider` vs `gocolly/colly/v2` vs Python `feapder`)

Every number in this report is a **direct measurement** produced by [`./benchmarks/run_all.sh`](./run_all.sh) on a single idle machine (`main` @ `c4570b2`) against the exact same deterministic local HTTP fixture server (`127.0.0.1`, zero external network jitter). No numbers are estimated or extrapolated.

---

## 1. Test Environment & Exact Versions

| Component | Measured Value |
| :--- | :--- |
| **Hardware** | Apple M5 Pro (18 logical CPUs), 64 GiB RAM |
| **OS / Architecture** | macOS 27.2 (Build `26B123`), `Darwin/arm64` |
| **Go Toolchain** | `go1.27.3 darwin/arm64` |
| **Anansi Spider** | Local checkout (`main` @ `c4570b2`), `HTTPDownloader` + `MemoryFrontier` + `MemoryBloomFilter` + `ext/selector` + `ext/tls` |
| **Colly** | `github.com/gocolly/colly/v2 v2.3.0` (`github.com/PuerkitoBio/goquery v1.14.0`) |
| **JSON Codecs** | Go 1.27 stdlib `encoding/json/v2` vs `github.com/goccy/go-json v0.10.5` vs Go stdlib `encoding/json` (v1) |
| **Python / feapder** | CPython `3.12.16`, `feapder 1.9.3`, `lxml 6.2.1`, `parsel 1.12.1`, `requests 2.34.2`, `urllib3 2.8.1`, `bitarray 3.13.0` |
| **HTML Fixture (`/page/{id}`)** | Deterministic **26,266 bytes** (~25.65 KiB at `/page/42`) product article page with `<h1 class="title">`, `<span class="price">`, `<span class="sku">`, `<span class="category">`, 28 prose sections, 24-row spec table, and **30 `<a href>` links** (`15,000` / `60,000` / `300,000` link discoveries across `500` / `2,000` / `10,000` pages) |
| **JSON Fixture (`/api/item/{id}`)** | Deterministic **9,443 bytes** (~9.22 KiB at `/api/item/42`) nested product API payload (20 spec entries, description, 22 reviews, 20 links) |

### Reproduction Command

```sh
./benchmarks/run_all.sh
```

Standalone unit/parity tests (verifying identical HTML/JSON extraction across Go parsers, exact fixture connectivity, and multi-scale dedup memory reporting):

```sh
cd benchmarks && GOWORK=off go vet ./... && GOWORK=off go test -race -count=1 ./...
```

---

## 2. Cold Startup Time & Idle RSS

Each runner initializes its full framework stack (spider/collector + dedup filter + HTTP transport) and exits immediately (`-startup-only` / `--startup-only`). One warmup execution clears macOS first-run AMFI code-signing verification; reported values are medians of 3 fresh OS processes measured via `/usr/bin/time -l` (`ru_maxrss` converted from bytes to MiB on macOS).

| Framework | Median Startup (ms) | Run 1 / 2 / 3 (ms) | Median Idle RSS (MiB) | Relative Startup | Relative Idle RSS |
| :--- | ---: | :--- | ---: | ---: | ---: |
| **`anansi-spider`** (`AirSpider` + `MemoryBloomFilter(100k, 1e-5)`) | **6.29 ms** | 7.35 / 6.14 / 6.29 | **11.98 MiB** | **1.00x** | **1.00x** |
| **`gocolly/colly/v2`** (`Async` + `InMemoryStorage`) | 7.46 ms | 7.46 / 7.21 / 7.64 | 15.41 MiB | 1.19x slower | 1.29x |
| **Python `feapder 1.9.3`** (`AirSpider` + `MemoryFilter(100k, 1e-5)`) | 137.71 ms | 137.34 / 137.71 / 142.51 | 58.27 MiB | 21.9x slower | 4.86x |

> **Fairness note on `feapder` Idle RSS**: Out of the box, `feapder`'s `Dedup.MemoryFilter` defaults to `initial_capacity=100,000,000` (which allocates **343.23 MiB** at startup). To keep the comparison strictly apples-to-apples across all crawl scales (`500`..`10,000` pages) with zero resize bias, both `anansi-spider` and `feapder` were explicitly configured to `100,000` capacity / `1e-5` error rate.

---

## 3. Multi-Scale End-to-End Local Crawl (`500` / `2,000` / `10,000` Pages, `16` Workers)

All three frameworks crawl a fresh, identical `mockserver` instance at each scale (`http://127.0.0.1:<port>/index` -> `N` `/page/{0..N-1}` pages = **`N+1` unique pages**, **`30*N` discovered links**, **16 concurrent workers**, HTTP/1.1 Keep-Alive enabled on all three). Every run verifies exact `unique_items == N`, `links == 30*N`, and `id_sum == N*(N-1)/2` checksums (`124,750` / `1,999,000` / `49,995,000`).

### Summary Across All 3 Scales (Median of 3 Measured Runs After 1 Warmup per Scale)

| Scale | Framework | Active Crawl Time | Unique Pages/s | Process Wall Time | Peak RSS (MiB) | CPU User + Sys | Raw Pages Fetched |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Small** (`501` pages, `15k` links) | **`anansi-spider`** | **50.21 ms** | **9,978.2 QPS** | **57.94 ms** | **31.36 MiB** | **0.33 s** (0.25u + 0.08s) | 537 (10,695.2 raw QPS) |
| **Small** (`501` pages, `15k` links) | **`gocolly/colly/v2`** | 67.09 ms | 7,467.5 QPS | 75.96 ms | 53.92 MiB | 0.64 s (0.54u + 0.10s) | 501 (7,467.5 raw QPS) |
| **Small** (`501` pages, `15k` links) | **Python `feapder 1.9.3`** (active / full\*) | 575.93 ms / 1,006.37 ms | 869.9 / 497.8 QPS | 2,181.66 ms | 61.92 MiB | 0.67 s (0.62u + 0.05s) | 501 (869.9 raw QPS) |
| **Medium** (`2,001` pages, `60k` links) | **`anansi-spider`** | **170.55 ms** | **11,732.4 QPS** | **178.67 ms** | **35.25 MiB** | **1.25 s** (0.96u + 0.29s) | 2,134 (12,394.9 raw QPS) |
| **Medium** (`2,001` pages, `60k` links) | **`gocolly/colly/v2`** | 291.58 ms | 6,862.7 QPS | 305.84 ms | 634.47 MiB | 3.48 s (3.07u + 0.41s) | 3,598 (12,339.9 raw QPS) |
| **Medium** (`2,001` pages, `60k` links) | **Python `feapder 1.9.3`** (active / full\*) | 2,189.97 ms / 3,017.65 ms | 913.7 / 663.1 QPS | 3,322.08 ms | 66.83 MiB | 2.53 s (2.27u + 0.26s) | 2,001 (913.7 raw QPS) |
| **Large** (`10,001` pages, `300k` links) | **`anansi-spider`** | **610.19 ms** | **16,390.0 QPS** | **618.46 ms** | **49.34 MiB** | **5.57 s** (4.55u + 1.02s) | 10,541 (17,212.0 raw QPS) |
| **Large** (`10,001` pages, `300k` links) | **`gocolly/colly/v2`** | 1,977.11 ms | 5,058.4 QPS | 2,017.22 ms | 3,817.52 MiB | 23.88 s (21.26u + 2.62s) | 24,658 (12,583.7 raw QPS) |
| **Large** (`10,001` pages, `300k` links) | **Python `feapder 1.9.3`** (active / full\*) | 10,613.72 ms / 11,050.57 ms | 942.3 / 905.0 QPS | 11,775.35 ms | 71.38 MiB | 13.06 s (11.34u + 1.72s) | 10,001 (942.3 raw QPS) |

*\*`feapder.AirSpider` polls completion in a 1-second loop (`tools.delay_time(1)`); we report both **active crawl time** (start until the final `N`-th item flushes into `CountingPipeline`) and **full `AirSpider.start()/join()` time**.*

### Per-Run Raw Measurements

#### Small Scale (`N = 500`, `501` Unique Pages, `15,000` Links, `id_sum = 124,750`)

| Run | Framework | Crawl Time (ms) | Unique QPS | Raw Pages | Process Wall (ms) | Peak RSS (MiB) | CPU (u + s) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| 1 | `anansi-spider` | 55.15 | 9,083.78 | 593 | 62.89 | 31.36 | 0.36 s (0.27 + 0.09) |
| 2 | `anansi-spider` | 50.11 | 9,998.02 | 506 | 57.53 | 31.61 | 0.31 s (0.23 + 0.08) |
| 3 | `anansi-spider` | 50.21 | 9,978.18 | 537 | 57.94 | 30.95 | 0.33 s (0.25 + 0.08) |
| 1 | `colly/v2` | 67.09 | 7,467.49 | 501 | 75.96 | 53.92 | 0.64 s (0.54 + 0.10) |
| 2 | `colly/v2` | 65.86 | 7,607.57 | 501 | 74.44 | 49.86 | 0.63 s (0.54 + 0.09) |
| 3 | `colly/v2` | 68.81 | 7,280.53 | 503 | 77.79 | 54.53 | 0.64 s (0.54 + 0.10) |
| 1 | `feapder 1.9.3` | 575.93 (full 1,010.47) | 869.90 (full 495.81) | 501 | 2,182.98 | 62.19 | 0.68 s (0.63 + 0.05) |
| 2 | `feapder 1.9.3` | 599.66 (full 1,002.51) | 835.47 (full 499.75) | 501 | 2,175.03 | 61.88 | 0.67 s (0.62 + 0.05) |
| 3 | `feapder 1.9.3` | 574.89 (full 1,006.37) | 871.48 (full 497.83) | 501 | 2,181.66 | 61.92 | 0.67 s (0.62 + 0.05) |

#### Medium Scale (`N = 2,000`, `2,001` Unique Pages, `60,000` Links, `id_sum = 1,999,000`)

| Run | Framework | Crawl Time (ms) | Unique QPS | Raw Pages | Process Wall (ms) | Peak RSS (MiB) | CPU (u + s) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| 1 | `anansi-spider` | 170.55 | 11,732.37 | 2,114 | 178.67 | 34.75 | 1.23 s (0.95 + 0.28) |
| 2 | `anansi-spider` | 170.14 | 11,760.63 | 2,134 | 177.81 | 35.59 | 1.25 s (0.96 + 0.29) |
| 3 | `anansi-spider` | 175.21 | 11,420.86 | 2,160 | 182.61 | 35.25 | 1.26 s (0.98 + 0.28) |
| 1 | `colly/v2` | 291.58 | 6,862.73 | 3,598 | 305.84 | 682.47 | 3.48 s (3.07 + 0.41) |
| 2 | `colly/v2` | 365.23 | 5,478.73 | 4,681 | 378.26 | 634.47 | 4.52 s (4.03 + 0.49) |
| 3 | `colly/v2` | 240.40 | 8,323.46 | 2,046 | 249.37 | 90.05 | 2.65 s (2.37 + 0.28) |
| 1 | `feapder 1.9.3` | 2,194.03 (full 3,020.55) | 912.02 (full 662.46) | 2,001 | 3,322.08 | 66.64 | 2.53 s (2.27 + 0.26) |
| 2 | `feapder 1.9.3` | 2,189.97 (full 3,008.18) | 913.71 (full 665.19) | 2,001 | 3,331.96 | 67.27 | 2.54 s (2.28 + 0.26) |
| 3 | `feapder 1.9.3` | 2,131.64 (full 3,017.65) | 938.71 (full 663.10) | 2,001 | 3,311.83 | 66.83 | 2.52 s (2.26 + 0.26) |

#### Large Scale (`N = 10,000`, `10,001` Unique Pages, `300,000` Links, `id_sum = 49,995,000`)

| Run | Framework | Crawl Time (ms) | Unique QPS | Raw Pages | Process Wall (ms) | Peak RSS (MiB) | CPU (u + s) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| 1 | `anansi-spider` | 610.19 | 16,390.04 | 10,541 | 618.46 | 48.80 | 5.57 s (4.55 + 1.02) |
| 2 | `anansi-spider` | 640.30 | 15,619.15 | 10,604 | 648.34 | 50.70 | 5.68 s (4.67 + 1.01) |
| 3 | `anansi-spider` | 606.20 | 16,497.75 | 10,434 | 614.08 | 49.34 | 5.54 s (4.51 + 1.03) |
| 1 | `colly/v2` | 1,987.28 | 5,032.50 | 24,658 | 2,028.08 | 3,853.00 | 23.94 s (21.34 + 2.60) |
| 2 | `colly/v2` | 1,836.34 | 5,446.15 | 23,108 | 1,876.28 | 3,817.52 | 22.25 s (19.76 + 2.49) |
| 3 | `colly/v2` | 1,977.11 | 5,058.38 | 25,014 | 2,017.22 | 3,800.67 | 23.88 s (21.26 + 2.62) |
| 1 | `feapder 1.9.3` | 10,613.72 (full 11,058.99) | 942.27 (full 904.33) | 10,001 | 11,775.35 | 71.38 | 13.06 s (11.34 + 1.72) |
| 2 | `feapder 1.9.3` | 10,528.21 (full 11,050.57) | 949.92 (full 905.02) | 10,001 | 11,679.66 | 71.31 | 12.96 s (11.24 + 1.72) |
| 3 | `feapder 1.9.3` | 10,765.32 (full 11,043.14) | 929.00 (full 905.63) | 10,001 | 11,904.75 | 71.42 | 13.23 s (11.50 + 1.73) |

### Key Multi-Scale E2E Observations

1. **Positive Throughput Scaling vs Colly Degradation**: As crawl size grows 20x (`500` -> `2,000` -> `10,000` pages), `anansi-spider` scales **up** from **9,978 -> 11,732 -> 16,390 unique pages/s** as startup/drain overhead amortizes. Over the same 20x growth, `colly/v2` degrades from **7,468 -> 6,863 -> 5,058 unique pages/s**. At `10,000` pages, `anansi-spider` is **3.24x faster than Colly** (`1.34x` at `500`, `1.71x` at `2,000`) and **17.4x faster than Python `feapder`'s active crawl** (**18.1x faster end-to-end**; `11.5x` at `500`, `12.8x` at `2,000`).
2. **Bounded Memory (`< 50 MiB`) vs Colly 3.7 GiB Goroutine Explosion**: Under dense 30x fan-in (`300,000` overlapping links over `10,000` URLs), `colly.Async(true)` spawns an unbounded goroutine per `Request.Visit` before acquiring its `LimitRule` semaphore and checks `IsVisited` non-atomically, causing **2.31x–2.50x duplicate fetches** (`23,108`–`25,014` raw pages) and a **3,817.52 MiB (~3.73 GiB) Peak RSS explosion** (**77.4x higher** than `anansi-spider`'s `49.34 MiB`, and **4.29x more CPU**: `23.88 s` vs `5.57 s`). Across the full 20x crawl expansion (`500` -> `10,000` pages), `anansi-spider`'s bounded 16-worker pool + `MemoryFrontier` grows by only **17.98 MiB** (`31.36` -> `35.25` -> `49.34 MiB`) while using **2.34x less CPU than `feapder`** (`5.57 s` vs `13.06 s`).
3. **Honest Architectural Tradeoff (Invariant 4 Post-Ack Dedup)**: `anansi-spider` enforces **Post-Ack Dedup Only** (`Filter.AddBatch` executes strictly *after* `Frontier.AckBatch` succeeds so a worker crash can never permanently drop an un-acked URL), paired with **Idempotent Upsert** (Invariant 5). Concurrent link bursts across 16 workers under dense 30x fan-in produce ~5–7% at-least-once redelivery (`537` / `2,134` / `10,541` raw pages at `501` / `2,001` / `10,001` unique pages), which shrinks proportionally at larger scale (5.4% at `10,000` pages) while `anansi-spider` remains dramatically faster and leaner in both RSS and CPU.

---

## 4. Pure CPU & Memory Micro-Benchmarks

### 4.1 Multi-Scale URL Deduplication (`10k` / `100k` / `1M` URLs — Exact Live Heap & Speed)

Exact live heap memory measured via `runtime.ReadMemStats` (`HeapAlloc` delta after double `runtime.GC()` with freshly owned URL strings in Go; `tracemalloc` in Python). Speed measured via Go `-benchmem` (`add N + lookup N`) and uninstrumented Python `perf_counter` (measured separately from `tracemalloc` so Python incurs zero instrumentation overhead).

| Scale | Dedup Implementation | Live Heap | Bytes / URL | Add + Check Time | Bench Allocs / Op | vs `MemoryBloomFilter` RAM |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| **10k URLs** | **`anansi.MemoryBloomFilter`** (64-shard, `fp=0.001`) | **0.04 MiB** | **4.1 B** | **0.63 ms** | **52 KiB / 18 allocs** | **1.0x** |
| **10k URLs** | `colly/storage.InMemoryStorage` (`fnv64a` `map[uint64]bool`) | 0.28 MiB | 29.6 B | 1.34 ms | 578 KiB / 84 allocs | 7.0x larger |
| **10k URLs** | `anansi.MemorySetFilter` (64-shard exact `map[string]struct{}`) | 1.23 MiB | 129.4 B | 0.70 ms | 861 KiB / 833 allocs | 30.8x larger |
| **10k URLs** | Python `set` (0.50 MiB table + 1.15 MiB strings) | 1.65 MiB | 173.2 B | 0.52 ms (0.37 ins + 0.15 lkp) | — | 41.2x larger |
| **100k URLs** | **`anansi.MemoryBloomFilter`** (64-shard, `fp=0.001`) | **0.23 MiB** | **2.4 B** | **6.29 ms** | **333 KiB / 6 allocs** | **1.0x** |
| **100k URLs** | `colly/storage.InMemoryStorage` (`fnv64a` `map[uint64]bool`) | 2.26 MiB | 23.6 B | 13.60 ms | 4.51 MiB / 535 allocs | 9.8x larger |
| **100k URLs** | `anansi.MemorySetFilter` (64-shard exact `map[string]struct{}`) | 11.60 MiB | 121.7 B | 7.07 ms | 6.76 MiB / 1,410 allocs | 50.4x larger |
| **100k URLs** | Python `set` (4.00 MiB table + 11.51 MiB strings) | 15.51 MiB | 162.6 B | 5.78 ms (3.88 ins + 1.90 lkp) | — | 67.4x larger |
| **1M URLs** | **`anansi.MemoryBloomFilter`** (64-shard, `fp=0.001`) | **2.09 MiB** | **2.2 B** | **64.18 ms** | **3.05 MiB / 6 allocs** | **1.0x** |
| **1M URLs** | `colly/storage.InMemoryStorage` (`fnv64a` `map[uint64]bool`) | 36.01 MiB | 37.8 B | 202.86 ms | 72.02 MiB / 8,203 allocs | 17.2x larger |
| **1M URLs** | `anansi.MemorySetFilter` (64-shard exact `map[string]struct{}`) | 135.66 MiB | 142.2 B | 204.89 ms | 107.21 MiB / 9,315 allocs | 64.9x larger |
| **1M URLs** | Python `set` (32.00 MiB table + 115.11 MiB strings) | 147.11 MiB | 154.3 B | 97.43 ms (57.54 ins + 39.89 lkp) | — | 70.4x larger |

> At **1,000,000 URLs**, `anansi.MemoryBloomFilter` stays at **2.09 MiB** (`2.2 B/URL`) and **6 allocations total** — **17.2x smaller and 3.16x faster** than `colly/storage.InMemoryStorage`, **64.9x smaller and 3.19x faster** than `MemorySetFilter`, and **70.4x smaller and 1.52x faster** than Python's C `set` (whose 147 MiB footprint spills out of L2/L3 cache while the 2 MiB Bloom bitset stays cache-resident).

### 4.2 Multi-Scale Structured Item Pipeline (`1k` / `10k` / `100k` `ProductItem` Records)

| Scale | Pipeline Builder | Time / batch | Items / sec | Bytes / batch | Allocs / batch | Speedup vs Naive Go / Python |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| **1k items** | **`anansi.BuildItemBatchAny`** (`Engine` hot path) | **0.031 ms** | **31.94M/s** | **128.6 KiB** | **8** | **3.42x faster & 968x fewer allocs vs `[]map[string]any`; 28.8x faster vs `feapder`** |
| **1k items** | **`anansi.BuildItemBatch[T]`** (generic helper) | **0.044 ms** | **22.97M/s** | **222.4 KiB** | **1,008** | **2.46x faster & 7.7x fewer allocs vs `[]map[string]any`; 20.7x faster vs `feapder`** |
| **1k items** | Naive Go `[]map[string]any` builder | 0.107 ms | 9.33M/s | 420.1 KiB | 7,745 | 1.00x baseline |
| **1k items** | Python `feapder.Item` -> `List[Dict]` (`.to_dict`) | 0.903 ms | 1.11M/s | 0.51 MiB (peak traced) | — | 8.4x slower than naive Go |
| **10k items** | **`anansi.BuildItemBatchAny`** (`Engine` hot path) | **0.300 ms** | **33.39M/s** | **1.23 MiB** | **8** | **3.73x faster & 9,968x fewer allocs vs `[]map[string]any`; 31.9x faster vs `feapder`** |
| **10k items** | **`anansi.BuildItemBatch[T]`** (generic helper) | **0.427 ms** | **23.39M/s** | **2.14 MiB** | **10,008** | **2.61x faster & 8.0x fewer allocs vs `[]map[string]any`; 22.4x faster vs `feapder`** |
| **10k items** | Naive Go `[]map[string]any` builder | 1.116 ms | 8.96M/s | 4.12 MiB | 79,745 | 1.00x baseline |
| **10k items** | Python `feapder.Item` -> `List[Dict]` (`.to_dict`) | 9.555 ms | 1.05M/s | 5.23 MiB (peak traced) | — | 8.6x slower than naive Go |
| **100k items** | **`anansi.BuildItemBatchAny`** (`Engine` hot path) | **3.125 ms** | **32.00M/s** | **12.22 MiB** | **8** | **3.65x faster & 99,968x fewer allocs vs `[]map[string]any`; 30.7x faster vs `feapder`** |
| **100k items** | **`anansi.BuildItemBatch[T]`** (generic helper) | **4.395 ms** | **22.75M/s** | **21.37 MiB** | **100,008** | **2.59x faster & 8.0x fewer allocs vs `[]map[string]any`; 21.8x faster vs `feapder`** |
| **100k items** | Naive Go `[]map[string]any` builder | 11.395 ms | 8.78M/s | 41.20 MiB | 799,745 | 1.00x baseline |
| **100k items** | Python `feapder.Item` -> `List[Dict]` (`.to_dict`) | 95.814 ms | 1.04M/s | 52.51 MiB (peak traced) | — | 8.4x slower than naive Go |

> **Note**: Inside `anansi.Engine`, `ItemBuffer` buffers emitted items as `[]any` and calls `BuildItemBatchAny`, sustaining **~32–33M items/s** with a **constant `8` allocations** whether flushing `1k`, `10k`, or `100k` records (**99,968x fewer allocations** than `[]map[string]any` at `100k` items). Python timing is measured without `tracemalloc` active, then traced in a separate pass for peak memory.

### 4.3 HTML / CSS / XPath / JSON Parsing (Identical 26,266-Byte HTML & 9,443-Byte JSON)

| Parser / Operation | Time/op | Throughput | Ops/sec | Bytes/op | Allocs/op |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `anansi/ext/selector` CSS (title/price/sku/cat + 30 resolved `Links()`) | **166.19 µs** | 158.05 MB/s | 6,017 | 132,039 B | 2,805 |
| `anansi/ext/selector` XPath (same fields + 30 `href` attrs) | **169.02 µs** | 155.40 MB/s | 5,917 | 140,587 B | 3,001 |
| `colly` / raw `goquery` CSS (UTF-8 only, no charset decode or URL resolve) | 156.46 µs | 167.87 MB/s | 6,391 | 130,882 B | 2,805 |
| Python `feapder.Response` CSS (`parsel`/`lxml`) | 426.88 µs | 61.53 MB/s | 2,343 | — | — |
| Python `feapder.Response` XPath (`lxml`) | 434.36 µs | 60.47 MB/s | 2,302 | — | — |
| `anansi/ext/selector` `gjson` JSONPath (4 fields + 20 links) | **4.59 µs** | **2,055.83 MB/s** | **217,723** | 15,848 B | 11 |
| Python `json.loads` (C `_json` -> `dict`) | 10.70 µs | 882.31 MB/s | 93,435 | — | — |

> `anansi/ext/selector` is **2.57x faster (CSS)** and **2.57x faster (XPath)** than Python `feapder`/`lxml`, and **2.33x faster (`gjson`)** than Python's C `_json`. Its CSS path matches raw `goquery`'s allocation count (`2,805` allocs) with only **6.2% time overhead** while adding charset detection, control-character sanitization, and `Links()` resolution.

### 4.4 JSON Foundation Comparison: Go 1.27 `encoding/json/v2` vs `goccy/go-json` vs `encoding/json` (v1)

Payload: deterministic **9,443-byte** `fixture.APIItem` (nested `map[string]string` specs + 22 nested `APIReview` structs + 20 links).

| Codec | Direction | Time/op | Throughput | Bytes/op | Allocs/op | vs `json/v1` |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| `github.com/goccy/go-json v0.10.5` | Unmarshal | 6,108 ns | 1,545.98 MB/s | 17,108 B | 100 | 2.40x faster |
| **Go 1.27 `encoding/json/v2` (`Response.JSON[T]`)** | **Unmarshal** | **12,056 ns** | **783.25 MB/s** | **14,010 B** | **147** | **1.21x faster** |
| Go stdlib `encoding/json` (v1) | Unmarshal | 14,642 ns | 644.93 MB/s | 13,994 B | 147 | 1.00x |
| `github.com/goccy/go-json v0.10.5` | Marshal | 3,339 ns | 2,828.25 MB/s | 9,847 B | 3 | 2.20x faster |
| **Go 1.27 `encoding/json/v2`** | **Marshal** | **6,669 ns** | **1,415.93 MB/s** | **9,922 B** | **5** | **1.10x faster, 5x fewer allocs** |
| Go stdlib `encoding/json` (v1) | Marshal | 7,358 ns | 1,283.35 MB/s | 10,242 B | 25 | 1.00x |

> **Why `anansi-spider` standardizes on Go 1.27 `encoding/json/v2` (ADR-01 & ADR-08)**: `json/v2` delivers **+21% faster Unmarshal**, **+10% faster Marshal with 5x fewer allocations**, and **18.1% smaller Unmarshal heap footprint than `goccy/go-json`** while keeping root `go.mod` at **zero external dependencies** and avoiding `unsafe` reflection hacks across Go upgrades.

### 4.5 Rate Limiting (`anansi.MemoryRateLimiter` GCRA `ReservePacing`)

| Benchmark | Time/op | Throughput | Bytes/op | Allocs/op |
| :--- | ---: | ---: | ---: | ---: |
| `MemoryRateLimiter.ReservePacing` (single goroutine) | **105.5 ns/op** | **9.48M ops/s** | **0 B/op** | **0 allocs/op** |
| `MemoryRateLimiter.ReservePacing` (parallel, 18 cores / 64 hosts) | **39.09 ns/op** | **25.58M ops/s** | **0 B/op** | **0 allocs/op** |

### 4.6 Pooled Decompression Throughput (`ext/tls`: gzip / deflate / brotli / zstd)

| Encoding | Pure In-Memory Pooled Decoder (`ext/tls` `BenchmarkDecode*`) | Full `ext/tls.Downloader.Download` (26 KiB HTML over Loopback HTTP/1.1) |
| :--- | ---: | ---: |
| **zstd** (`klauspost/compress/zstd` pooled) | **2,190.81 MB/s** (`2.31 µs/op`, 6,142 B, 8 allocs) | **575.86 MB/s** (`45.61 µs/op`, 38,793 B, 110 allocs) |
| **gzip** (`compress/gzip` pooled) | **1,510.43 MB/s** (`3.35 µs/op`, 6,082 B, 8 allocs) | **478.01 MB/s** (`54.95 µs/op`, 39,023 B, 120 allocs) |
| **deflate** (`compress/zlib` pooled) | **1,303.08 MB/s** (`3.88 µs/op`, 6,071 B, 9 allocs) | — |
| **brotli** (`andybalholm/brotli` pooled) | **1,050.80 MB/s** (`4.81 µs/op`, 6,150 B, 11 allocs) | **492.14 MB/s** (`53.37 µs/op`, 38,766 B, 113 allocs) |

> Uncompressed known-length reads (`BenchmarkDecodePlainKnownLength`) reach **7,080.84 MB/s** (`0.71 µs/op`, 5,633 B, 6 allocs).

---

## 5. Methodology & Fairness Notes

- **Identical Transport & Dedup Capacity Parity**: Both `anansi-spider` (`HTTPDownloader`) and `colly/v2` used `MaxIdleConns: 1024`, `MaxIdleConnsPerHost: 128`, HTTP/1.1 keep-alive (preventing Go's default `MaxIdleConnsPerHost: 2` from artificially handicapping Colly). `feapder` ran with `USE_SESSION = True` (`RequestsSessionDownloader`), `SPIDER_SLEEP_TIME = 0`, `LOG_LEVEL = "ERROR"`, `ITEM_UPLOAD_BATCH_MAX_SIZE = 100`, `ITEM_UPLOAD_INTERVAL = 0.05`. Both `anansi-spider` and `feapder` used identical Bloom filter sizing (`100,000` capacity, `fp=1e-5`) across all three crawl scales (`500` / `2,000` / `10,000` pages) for zero resize bias.
- **Uninstrumented Python Timing**: In `bench_micro.py`, Python speed benchmarks (`set` dedup and `feapder.Item.to_dict`) execute **without** `tracemalloc` active; exact peak/live memory is measured in a separate `tracemalloc` pass so Python timing suffers zero instrumentation penalty.
- **Single-Host Loopback Scope**: Localhost benchmarks isolate framework scheduling, parsing, dedup, and serialization overhead without WAN RTT latency. Over real high-latency networks, I/O wait dominates raw QPS, while bounded memory (`49 MiB` vs `3,818 MiB` at `10k` pages), zero-alloc GCRA pacing, and `2.09 MiB` 1M-URL Bloom deduplication remain decisive for multi-domain long-running crawls.
- **No Root Module Pollution**: `benchmarks/` uses its own standalone `benchmarks/go.mod` (excluded from root `go.mod` and `go.work`), keeping `github.com/ShellMonster/anansi-spider` strictly zero-dependency (ADR-01).
