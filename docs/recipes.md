# Production Recipes, CLI & Development Guide

English | [简体中文](zh-cn/recipes.md) · [Back to README](https://github.com/ShellMonster/anansi-spider/blob/main/README.md)

This guide collects compile-verified production recipes across core `anansi` and all `ext/*` modules, the `cmd/anansi` CLI reference, and the full local development, testing, and integration suite commands.

---

## Production Recipes

### 1. Standalone `anansi.Client` (Browser TLS + Fallback + SSRF Guard)

Use `anansi.Client` outside a spider as a drop-in browser-grade HTTP client (or expose `client.HTTPClient()` / `client.RoundTripper()` to existing libraries):

```go
safeDialer := anansi.NewSafeDialer(
	anansi.WithBlockPrivateHostSuffixes(true),
)

tlsDL := exttls.NewDownloader(
	exttls.WithSafeDialer(safeDialer),
	exttls.WithCookies(true),
)
defer tlsDL.Close()

httpDL := anansi.NewHTTPDownloader(
	anansi.WithSafeDialer(safeDialer),
	anansi.WithCookies(true),
)
defer httpDL.Close()

// Fall back to stdlib HTTPDownloader only on verified TLS handshake errors
// (IsTLSHandshakeError returns false for ErrBlockedAddress, preventing SSRF bypass).
downloader, err := anansi.NewFallbackDownloader(
	[]anansi.Downloader{tlsDL, httpDL},
	anansi.WithFallbackWhen(func(_ *anansi.Request, _ *anansi.Response, err error) bool {
		return exttls.IsTLSHandshakeError(err)
	}),
)
if err != nil {
	panic(err)
}

breaker := anansi.NewHostBreaker(
	anansi.WithBreakerBase(5*time.Minute),
	anansi.WithBreakerMax(2*time.Hour),
)
picker := anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome))

client, err := anansi.NewClient(
	anansi.WithClientDownloader(downloader),
	anansi.WithClientMiddlewares(
		anansi.BreakerMiddleware(breaker),
		anansi.IdentityMiddleware(picker),
		anansi.BeforeRequest(func(_ context.Context, req *anansi.Request) error {
			if req.Headers == nil {
				req.Headers = make(http.Header)
			}
			req.Headers.Set("X-App-Trace", "anansi-client")
			return nil
		}),
	),
	anansi.WithClientTimeout(15*time.Second),
	anansi.WithClientMaxRetries(2),
)
if err != nil {
	panic(err)
}
defer client.Close()

resp, err := client.Get(ctx, "https://example.com")
if err != nil {
	panic(err)
}
defer resp.Close()
```

### 2. Anti-Bot Soft-Block & Sticky Sessions

Classify HTTP 200 WAF interstitials or CAPTCHA pages as retryable `*anansi.SoftBlockError`s and wire `SessionPool` with `SessionEvictor`s (`ext/tls.Downloader.EvictSession`, `HTTPDownloader`, `ProfilePicker`) so burned sessions rotate cleanly across proxy affinity, cookies, and TLS pools:

```go
sessionPool := anansi.NewSessionPool(
	anansi.WithSessionMaxErrors(2),
	anansi.WithSessionPoolTTL(15*time.Minute),
	anansi.WithSessionEvictors(tlsDL, picker), // tlsDL implements SessionEvictor via EvictSession(id)
)
defer sessionPool.Close()

classifyWAF := anansi.ResponseClassifierMiddleware(func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
	if strings.Contains(string(resp.Body), "Access Denied") {
		return anansi.SoftBlock(
			"waf interstitial",
			anansi.WithSoftBlockStatus(resp.StatusCode),
			anansi.WithSoftBlockCooldown(5*time.Second),
		)
	}
	return nil
})

// Attach to anansi.NewClient(..., anansi.WithClientSessionPool(sessionPool), anansi.WithClientMiddlewares(classifyWAF))
// or anansi.NewEngine(..., anansi.WithSessionPool(sessionPool), anansi.WithMiddleware(classifyWAF))
// Manual eviction is also available directly on exttls.Downloader:
tlsDL.EvictSession("sess-burned-1")
```

### 3. Interactive Headless Chromium (`ext/rod`)

Attach WireEnvelope-serializable `RenderSpec` instructions (DOM waits, clicks/fills/scrolls, bounded XHR capture, screenshots) and ephemeral per-attempt incognito `StorageState` to individual requests while enforcing `SafeDialer` through an in-process localhost guard proxy:

```go
renderDL := extrod.NewRenderDownloader(
	extrod.WithSafeDialer(anansi.NewSafeDialer()),
	extrod.WithPoolSize(4),
	extrod.WithDisableImages(true),
)
defer renderDL.Close()

req := anansi.NewRequest(
	"https://example.com/app",
	extrod.WithRenderSpec(extrod.RenderSpec{
		WaitSelector:        "#product-list",
		WaitSelectorTimeout: 10 * time.Second,
		Actions: []extrod.RenderAction{
			{Type: extrod.ActionScroll, ScrollY: 1200},
			{Type: extrod.ActionClick, Selector: "button.load-more"},
		},
		CaptureXHRPatterns:  []string{"/api/v1/items"},
		MaxXHRCaptures:      8,
		CaptureStorageState: true,
	}),
	extrod.WithStorageState(extrod.StorageState{
		Origin:       "https://example.com",
		LocalStorage: map[string]string{"locale": "en-US"},
	}),
)

resp, err := renderDL.Download(ctx, &anansi.Attempt{Request: req})
if err != nil {
	panic(err)
}
defer resp.Close()

xhrs := extrod.CapturedXHRs(resp)
exportedState, _ := extrod.ExportedStorageState(resp)
```

### 4. Multi-Charset Parsing, JSON-LD & LLM-Ready Markdown (`ext/selector`)

`ext/selector` lazily detects and decodes legacy encodings (`gbk`/`gb18030`/`big5`/`shift_jis`/`utf-8`) once per document and supports CSS, XPath, JSONPath (`gjson`), Regex, structured metadata, and bounded GFM Markdown extraction:

```go
doc := selector.New(resp, selector.WithMakeAbsoluteLinks(true))
title := doc.CSS("h1.title").First()
links := doc.CSS("article a").Links()
authors, err := doc.XPath("//meta[@name='author']/@content")
price := doc.JSONString("data.items.0.price")
emails, err := doc.Re(`[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}`)
jsonLD := doc.JSONLD()
meta := doc.MetaMap()
markdown := doc.Markdown(selector.WithMarkdownMainContentOnly(true))
```

### 5. Resumable Crawling, Crawl Budget & Incremental Delta

Combine atomic `WireEnvelope` disk checkpoints, Phase-1 crawl budgets (Invariant 6), depth bounds, and conditional/delta incremental crawling.

> **`robots.txt` Policy**: `RobotsGuard` is **strictly OFF by default**. Enable RFC 9309 enforcement only when desired via `anansi.WithRobotsGuard(...)`.

```go
freshness := anansi.NewMemoryFreshnessStore() // or extredis.NewFreshnessStore(...)
defer freshness.Close()

basePipe := anansi.NewJSONLPipeline("./out")
defer basePipe.Close()

deltaPipe := anansi.NewDeltaPipeline(basePipe, freshness, anansi.WithDeltaTTL(7*24*time.Hour))
defer deltaPipe.Close()

eng, err := anansi.NewAirSpider(
	MySpider{},
	anansi.WithCheckpointDir("./checkpoints"),
	anansi.WithCheckpointInterval(30*time.Second),
	anansi.WithCrawlBudget(anansi.CrawlBudget{
		MaxRequests: 10_000,
		MaxItems:    5_000,
		MaxDuration: 30 * time.Minute,
	}),
	anansi.WithMaxDepth(3),
	anansi.WithDepthPriority(-10),
	anansi.WithMiddleware(anansi.ConditionalFetchMiddleware(freshness)),
	anansi.WithPipeline(deltaPipe),
	// Strictly opt-in (OFF by default):
	// anansi.WithRobotsGuard(anansi.NewRobotsGuard(anansi.WithRobotsUserAgent("AnansiBot/1.0"))),
)
```

### 6. Distributed Backends (`ext/redis`, `ext/sql`, `ext/mongo`, `ext/tls`)

```go
// Redis Lua-fenced AccountPool (work hours, daily caps, exclusive leases)
acctPool, err := extredis.NewAccountPool(extredis.AccountPoolConfig{
	Client:              rdb,
	Spider:              "articles",
	DefaultExclusiveTTL: 30 * time.Second,
})
defer acctPool.Close()

// Redis Streams columnar ItemBatch Pipeline
streamPipe, err := extredis.NewStreamPipeline(extredis.StreamPipelineConfig{
	Client: rdb,
	Spider: "articles",
	MaxLen: 100_000,
})
defer streamPipe.Close()

// PostgreSQL UNNEST Upsert & MySQL chunked Upsert Pipelines (Invariant 5 default)
pgPipe, err := extsql.NewPostgresPipeline(pgPool, extsql.PostgresPipelineConfig{
	ConflictPolicy: extsql.ConflictUpsert,
})
mysqlPipe, err := extsql.NewMySQLPipeline(mysqlDB, extsql.MySQLPipelineConfig{
	ConflictPolicy: extsql.ConflictUpsert,
})

// MongoDB v2 chunked BulkWrite Upsert Pipeline
mongoPipe, err := extmongo.NewMongoPipeline(
	mongoClient.Database("crawl"),
	extmongo.WithConflictPolicy(extmongo.ConflictUpsert),
	extmongo.WithAutoEnsureUniqueIndex(true),
	extmongo.WithMaxModelsPerBulk(1000),
)

// Custom JA3 + Akamai HTTP/2 fingerprint in ext/tls
customTLS := exttls.NewDownloader(
	exttls.WithCustomFingerprint(exttls.CustomFingerprint{
		Name:                 "chrome-custom",
		JA3:                  "771,4865-4866-4867-49195-49199,0-23-65281-10-11-35-16-5-13-18-51-45-43-27-17513,29-23-24,0",
		AkamaiH2:             "1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p",
		GREASE:               true,
		PermuteExtensions:    true,
		CertCompressionAlgos: []string{"brotli"},
	}),
	exttls.WithBlockPrivateIPs(true),
)
if err := customTLS.Err(); err != nil {
	panic(err)
}
defer customTLS.Close()
```

### 7. Day-2 Ops: Pause/Resume, Admin HTTP, Rotated Files, Blobs & VCR

```go
// Runtime flow control (pauses Frontier popping while in-flight work drains cleanly)
eng.Pause()
eng.Resume()

// Read-only Admin HTTP endpoints: /healthz, /stats, /batch, /metrics
admin := anansi.NewAdminHandler(
	anansi.WithAdminEngine(eng),
	anansi.WithAdminBearerToken(os.Getenv("ANANSI_ADMIN_TOKEN")),
)
_ = http.ListenAndServe("127.0.0.1:9090", admin)

// Size-rotated, gzip-compressed CSV & JSONL pipelines
csvPipe := anansi.NewCSVPipeline("./out", anansi.WithCSVMaxFileBytes(64<<20), anansi.WithCSVGzip(true))
jsonlPipe := anansi.NewJSONLPipeline("./out", anansi.WithJSONLMaxFileBytes(64<<20), anansi.WithJSONLGzip(true))

// O(1)-RAM content-addressed streaming blob storage (pair with anansi.WithBodyMode(anansi.BodyStream))
blobs, err := anansi.NewFSBlobStore("./blobs", anansi.WithBlobMaxBytes(50<<20))
defer blobs.Close()
meta, err := blobs.PutStream(ctx, "report.pdf", resp.BodyStream)

// Deterministic, SSOT-scrubbed WireEnvelope VCR cassettes for offline tests
cassette, err := testkit.OpenCassette("testdata/catalog.vcr.jsonl", testkit.VCRRecordMissing)
defer cassette.Close()
recordedDL := cassette.Downloader(anansi.NewHTTPDownloader())
```

---

## CLI (`cmd/anansi`)

```sh
# Print CLI version and Go runtime
go run ./cmd/anansi version

# Validate and deduplicate a JSONL dead-letter or request file
go run ./cmd/anansi replay -input deadletters.jsonl -validate-only

# Normalize and deduplicate into a fresh replay file (add -wire for WireEnvelope JSON)
go run ./cmd/anansi replay -input deadletters.jsonl -output replay.jsonl

# Replay validated requests directly through AirSpider into JSONL output
go run ./cmd/anansi replay -input deadletters.jsonl -execute -out-dir ./replay-out -concurrency 4

# Inspect DLQ, disk checkpoint, or testkit VCR cassette files (URL-redacted summary & samples)
go run ./cmd/anansi inspect -file ./checkpoints/checkpoint.json -kind auto -limit 10
```

---

## Development, Testing & Integration Suites

### Git Hooks (Once per Clone)

```sh
git config core.hooksPath .githooks
```

### Unit Tests, Vet & Release Verification (All 8 Modules)

```sh
# Root module (including AST architecture guard, CLI, and examples build)
go vet ./...
go test -race -count=1 ./...
go build ./cmd/anansi ./examples/...

# All 7 extension submodules (workspace mode)
for mod in ext/redis ext/sql ext/rod ext/tls ext/selector ext/mongo ext/js; do
  (cd "$mod" && go vet ./... && go test -race -count=1 ./...)
done

# Independent GOWORK=off check across root and every ext/* module
GOWORK=off go vet ./... && GOWORK=off go test -race -count=1 ./...
for mod in ext/redis ext/sql ext/rod ext/tls ext/selector ext/mongo ext/js; do
  (cd "$mod" && GOWORK=off go vet ./... && GOWORK=off go test -race -count=1 ./...)
done

# Verify ADR-01 zero-dep root, synchronized ext/* module pins, and GOWORK=off tests
./scripts/verify_release_tags.sh --check-current

# Run the chaos soak harness (429/WAF/slow-drip/reset/redirect/gzip + goroutine/heap/FD bounds)
(cd benchmarks && GOWORK=off go run ./soak -duration 10s -concurrency 8)
```

### Integration Suites (`//go:build integration`)

- **Redis (`ext/redis`)**: Spawns an ephemeral local `redis-server` if available in `PATH`, or connects to `ANANSI_TEST_REDIS_ADDR`:
  ```sh
  (cd ext/redis && go vet -tags=integration ./... && go test -race -tags=integration -count=1 -v ./...)
  ```
- **SQL (`ext/sql`)**: Set `ANANSI_TEST_PG_DSN` and/or `ANANSI_TEST_MYSQL_DSN`:
  ```sh
  (cd ext/sql && go vet -tags=integration ./... && go test -race -tags=integration -count=1 -v ./...)
  ```
- **Headless Browser (`ext/rod`)**: Uses locally installed Chromium/Chrome:
  ```sh
  (cd ext/rod && go vet -tags=integration ./... && go test -race -tags=integration -count=1 -v ./...)
  ```
- **TLS Impersonation (`ext/tls`)**: Live TLS fingerprint verification:
  ```sh
  (cd ext/tls && go vet -tags=integration ./... && go test -race -tags=integration -count=1 -v ./...)
  ```
- **MongoDB (`ext/mongo`)**: Set `ANANSI_TEST_MONGO_URI`:
  ```sh
  (cd ext/mongo && go vet -tags=integration ./... && go test -race -tags=integration -count=1 -v ./...)
  ```

---

## Related Documentation

- [README](https://github.com/ShellMonster/anansi-spider/blob/main/README.md) — Overview, installation, quickstart, and benchmark summary.
- [Architecture v5](architecture.md) — SPI contracts, Redis key/Lua layouts, and Six System Invariants.
- [Benchmarks](https://github.com/ShellMonster/anansi-spider/blob/main/benchmarks/RESULTS.md) — Full multi-scale & micro-benchmark report.
- [Engineering Rules](https://github.com/ShellMonster/anansi-spider/blob/main/AGENTS.md) — ADR-01..ADR-12, Go bans, SSOT rules, and PR workflow.
