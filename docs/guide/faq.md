# FAQ & Troubleshooting

**Reference:** [Modules, SPI & Errors](/reference/modules-spi.md) · [Architecture v5](/reference/architecture.md)

Quick answers to the most common design questions and runtime errors in Anansi Spider.

## Why is `robots.txt` OFF by default?

> [!IMPORTANT]
> `RobotsGuard` is **strictly OFF by default**. Zero `/robots.txt` requests are sent unless you explicitly attach `anansi.WithRobotsGuard(...)`.

Many legitimate workloads crawl internal services, partner APIs, or authorized endpoints where an unexpected `/robots.txt` fetch adds latency or triggers WAF rules. When you want RFC 9309 enforcement (including optional `Crawl-delay`), pass `anansi.WithRobotsGuard(anansi.NewRobotsGuard(...))` explicitly. See [Dedup & Checkpoints](dedup-checkpoint.md).

## Why `ErrBlockedAddress` on localhost?

`anansi.SafeDialer` blocks loopback (`127.0.0.0/8`, `::1`), RFC 1918 private networks (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), link-local / cloud metadata endpoints (`169.254.169.254`), unspecified, and multicast addresses by default to prevent SSRF — including across 3xx redirects, `TargetIP` overrides, and `ext/rod` Chromium subresources.

> [!WARNING]
> For local test servers or internal corporate hosts, explicitly narrow the exception instead of disabling SSRF protection globally.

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

## Why aren't auth responses cached?

Both `MemoryResponseCacheMiddleware` and `ext/redis.ResponseCache` enforce shared SSOT cache guards (`anansi.IsCacheableRequest` / `anansi.IsCacheableResponse`):

- Requests carrying `Authorization`, `Cookie`, `Proxy-Authorization`, custom auth headers, or `AccountIDMetaKey` / `SessionIDMetaKey` are bypassed by default so private data never leaks across users or accounts.
- Responses containing `Set-Cookie` or `BodyStream` bodies are never cached.

To opt in to per-account / per-session isolated response caching:
- In-memory: `anansi.MemoryResponseCacheMiddleware(ttl, anansi.WithResponseCacheAuthenticated(true))`
- Redis: `extredis.ResponseCacheMiddleware(cfg, extredis.WithCacheAuthenticated(true))`

## Why does `Filter` run after Ack?

That is **Invariant 4 (Post-Ack Dedup Only)**. If a BloomFilter were updated before a request was downloaded, parsed, and flushed to your database, any worker crash or transient pipeline failure would permanently mark that URL as "seen" and drop its data forever.

Updating `Filter` strictly after `Frontier.AckBatch` succeeds guarantees at-least-once safety. Pair it with **Invariant 5 (Idempotent Upsert/Ignore)** on `ext/sql` or `ext/mongo` so rare redeliveries never duplicate rows.

## How do I resume a stopped crawl?

- **Single-node (`AirSpider`)**: Enable `anansi.WithCheckpointDir("./checkpoints")`. When `Engine` stops gracefully (via `SIGINT`/`SIGTERM`, `eng.Stop()`, or `WithCrawlBudget`), pending frontier URLs, bucket cooldowns, and dedup state are saved atomically to `./checkpoints/checkpoint.json`. Restarting with the same `WithCheckpointDir` resumes automatically.
- **Distributed (`ext/redis` / `ext/sql`)**: `ext/redis.Frontier`, `ext/redis.BloomFilter`, and `ext/sql` `Frontier`/`TaskStore`/`BatchStore` are durable. Restarting workers automatically reclaims expired leases.

## Why did a WAF page poison proxies?

- **HTTP 200 WAF interstitials**: Without classification, an HTTP 200 challenge page looks like a success to `EgressPlanner`. Attach `anansi.AntiBotClassifierMiddleware(...)` or return `anansi.SoftBlock(...)` from `Validator` so `ObserveOutcome` penalizes the proxy, applies AIMD backoff, and retires the session via `SessionPool`.
- **Policy rejections (`ErrBlockedAddress`, `ErrHostNotAllowed`, `ErrDisallowedContentType`, `ErrRobotsDisallowed`)**: Intentionally non-fallback and non-retryable (`IsNonFallbackError`), so `FallbackDownloader` will not bypass security boundaries.

## Preview Docs & GitHub Pages

Run a zero-dependency local preview server from the repository root:

```bash
python3 -m http.server -d docs 3000
# Open http://localhost:3000
```

To publish on GitHub Pages with **zero GitHub Actions**:
1. Open **Settings → Pages**.
2. Under **Build and deployment**, set **Source** to **Deploy from a branch**.
3. Choose branch **`main`** and folder **`/docs`**, then click **Save**.
4. `docs/.nojekyll` ensures GitHub Pages serves `_sidebar.md` and `_navbar.md` directly.

## Next Steps

- [Quickstart](quickstart.md) — Get your first `AirSpider` running in under two minutes
- [Modules, SPI & Errors](/reference/modules-spi.md) — Full sentinel error disposition table and workspace test commands
- [Ops, CLI & Testing](/reference/ops-testing.md) — Debug DLQs, checkpoints, and VCR cassettes with `cmd/anansi`
