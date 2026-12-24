# FAQ & Troubleshooting

Quick answers to the most common design questions and runtime errors in Anansi Spider.

## Why is `robots.txt` OFF by default?

Like `feapder`, Anansi Spider treats `robots.txt` governance as **explicitly opt-in**. Many legitimate workloads crawl internal services, partner APIs, or authorized endpoints where an unexpected `/robots.txt` fetch adds latency or triggers WAF rules.

When you want RFC 9309 enforcement (including optional `Crawl-delay`), pass `anansi.WithRobotsGuard(anansi.NewRobotsGuard(...))` explicitly. See [Dedup, Checkpoints & Budgets](dedup-checkpoint.md).

## Why am I getting `ErrBlockedAddress` on `localhost` or private IPs?

`anansi.SafeDialer` blocks loopback (`127.0.0.0/8`, `::1`), RFC 1918 private networks (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), link-local / cloud metadata endpoints (`169.254.169.254`), unspecified, and multicast addresses by default to prevent SSRF — including across 3xx redirects, `TargetIP` overrides, and `ext/rod` Chromium subresources.

For local test servers or internal corporate hosts, explicitly narrow the exception instead of disabling SSRF protection globally:

```go
package main

import (
	"net/netip"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func localSafeDialer() *anansi.SafeDialer {
	return anansi.NewSafeDialer(
		anansi.WithAllowLoopback(true),
		// Or allow a specific internal CIDR:
		anansi.WithAllowedCIDRs(netip.MustParsePrefix("10.20.0.0/16")),
	)
}
```

## Why aren't my authenticated or `Set-Cookie` responses cached?

Both `MemoryResponseCacheMiddleware` and `ext/redis.ResponseCache` enforce shared SSOT cache guards (`anansi.IsCacheableRequest` / `anansi.IsCacheableResponse`):

- Requests carrying `Authorization`, `Cookie`, `Proxy-Authorization`, custom auth headers, or `AccountIDMetaKey` / `SessionIDMetaKey` are bypassed by default so private data never leaks across users or accounts.
- Responses containing `Set-Cookie` or `BodyStream` bodies are never cached.

If you intentionally want per-account / per-session isolated response caching, opt in explicitly:
- In-memory: `anansi.MemoryResponseCacheMiddleware(ttl, anansi.WithResponseCacheAuthenticated(true))`
- Redis: `extredis.ResponseCacheMiddleware(cfg, extredis.WithCacheAuthenticated(true))`

## Why does `Filter.AddBatch` run *after* `Frontier.AckBatch`?

That is **Invariant 4 (Post-Ack Dedup Only)**. If a BloomFilter were updated before a request was downloaded, parsed, and flushed to your database, any worker crash or transient pipeline failure would permanently mark that URL as "seen" and drop its data forever.

Updating `Filter` strictly after `Frontier.AckBatch` succeeds guarantees at-least-once safety. Pair it with **Invariant 5 (Idempotent Upsert/Ignore)** on `ext/sql` or `ext/mongo` so rare redeliveries under crashes or high concurrency never duplicate rows.

## How do I resume a stopped or budget-capped crawl?

- **Single-node (`AirSpider`)**: Enable `anansi.WithCheckpointDir("./checkpoints")`. When `Engine` stops gracefully (via `SIGINT`/`SIGTERM`, `eng.Stop()`, or `WithCrawlBudget`), pending frontier URLs and dedup filter state are persisted atomically to `./checkpoints/checkpoint.json`. Restarting with the same `WithCheckpointDir` resumes automatically.
- **Distributed (`ext/redis` / `ext/sql`)**: `ext/redis.Frontier`, `ext/redis.BloomFilter`, and `ext/sql` `TaskStore`/`BatchStore` are already durable. Restarting workers automatically reclaims expired `:inflight` and `lease_until` leases and continues from where the cluster left off.

## Why did a `403`/WAF page poison my proxy pool — or fail to trigger fallback?

- **HTTP 200 WAF interstitials**: Without classification, an HTTP 200 challenge page looks like a success to `EgressPlanner`. Classify it via `ResponseClassifierMiddleware` or a `Validator` returning `anansi.SoftBlock(...)` so `ObserveOutcome` penalizes the proxy, applies AIMD backoff, and retires the session via `SessionPool` (`SessionEvictor`).
- **Policy rejections (`ErrBlockedAddress`, `ErrHostNotAllowed`, `ErrDisallowedContentType`, `ErrRobotsDisallowed`)**: Intentionally non-fallback and non-retryable (`IsNonFallbackError`), so `FallbackDownloader` will not bypass security boundaries by falling back to another downloader.

## How do I preview these docs locally and deploy to GitHub Pages?

Run a zero-dependency local preview server from the repository root:

```bash
python3 -m http.server -d docs 3000
# Open http://localhost:3000
```

To publish on GitHub Pages with **zero GitHub Actions**:
1. Open your repository **Settings → Pages**.
2. Under **Build and deployment**, set **Source** to **Deploy from a branch**.
3. Choose branch **`main`** and folder **`/docs`**, then click **Save**.
4. `docs/.nojekyll` ensures GitHub Pages serves `_sidebar.md` and `_navbar.md` directly.
