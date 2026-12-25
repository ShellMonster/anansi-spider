# Anti-Bot, Sessions & TLS

**Modules:** `anansi`, `ext/tls`, `ext/redis`, `ext/sql` · **GoDoc:** [ext/tls](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/tls)

Modern targets frequently return **HTTP 200** WAF interstitials, CAPTCHA challenges, or silent shadow-bans instead of clean `429`/`503` errors. Anansi Spider coordinates response classification, sticky session eviction, coherent browser headers, and JA3/Akamai HTTP/2 TLS impersonation end to end.

## Soft-Block & `Validator` Ordering

In `Engine`, the concurrency slot is released immediately after `Downloader.Download` (Invariant 1), and then **`Validator.Validate` runs BEFORE `EgressPlanner.ObserveOutcome`, `AccountPool.Report`, and `SessionPool.RecordOutcome`**.

Returning `*anansi.SoftBlockError` — from `AntiBotClassifierMiddleware`, `ResponseClassifierMiddleware`, or `Validator` — unwraps to `*RetryError`, sets `SoftBlock: true` for proxy EWMA/cooldown + AIMD rate backoff, and retires the active session (`WithSoftBlockRetireSession(true)`).

> [!TIP]
> Enable `WithSoftBlockDefer(true)` (the default in `AntiBotClassifierMiddleware`) so `Engine` defers throttled leases via `NackDefer` without burning `Lease.Failures` (Invariant 3), bounded by `anansi.WithMaxThrottleDefers(n)` (default `50`) before dead-lettering.

### `AntiBotClassifierMiddleware` Options

Attach `anansi.AntiBotClassifierMiddleware(opts...)` (wrapping `anansi.NewAntiBotClassifier(opts...)`) for JSON-safe, UTF-8-bounded soft-block classification (`429` classifies without reading body; `403` always classifies; `503` and non-skipped `200..399` classify on bounded sample matches):

| Option | Default | Behavior |
| :--- | :--- | :--- |
| `WithAntiBotCooldown(d)` | `30s` | Base cooldown attached to `*SoftBlockError` (overridden by any longer `Retry-After` header) |
| `WithAntiBotMaxSampleBytes(n)` | `8192` | Max `resp.Body` prefix bytes scanned (trimmed safely on UTF-8 rune boundaries; never drains `BodyStream`) |
| `WithAntiBotSkipJSON(bool)` | `true` | Skips body keyword scanning on `200..399` JSON/JS responses (`Content-Type` or trimmed `{`/`[` prefix) |
| `WithAntiBotDefer(bool)` | `true` | Sets `Defer=true` on `*SoftBlockError` so `Engine` uses `NackDefer` without incrementing `Lease.Failures` |
| `WithAntiBotRetireSession(bool)` | `true` | Sets `RetireSession=true` so `SessionPool` evicts and rotates the burned logical session |
| `WithAntiBotExtraRatePatterns(...)` | none | Appends custom `*regexp.Regexp` rate-limit markers matched against the bounded body sample |
| `WithAntiBotExtraBlockPatterns(...)` | none | Appends custom `*regexp.Regexp` WAF/CAPTCHA challenge markers matched against the bounded body sample |

## `SessionPool` & `IdentityMiddleware`

Logical sessions (`SessionIDMetaKey` / `CallSessionID`) bind cookie jars, sticky browser profiles (`ProfilePicker`), proxy affinity, and cache keys. When `SessionPool` retires a session — on `*SoftBlockError`, HTTP `401`/`403`, `MaxErrors` (`3`), `MaxUses`, or `TTL` (`30m`) — it broadcasts `SessionEvictor.EvictSession(id)` to `HTTPDownloader`, `FallbackDownloader`, `ProfilePicker`, and `ext/tls.Downloader`.

`IdentityMiddleware(picker, opts...)` stamps coherent desktop headers (including **Chrome 144 / 146 / 150** across Windows/macOS/Linux) using shared SSOT orders (`ChromeHeaderOrder`, `FirefoxHeaderOrder`, `SafariHeaderOrder`):

| Mode / Option | Default | Behavior |
| :--- | :--- | :--- |
| `anansi.ModeDocument` | default | Navigation headers: `Priority: u=0, i`, `Sec-Fetch-*`, `ChromiumSecCHUA`, and `Accept-Language` |
| `anansi.ModeFetch` | — | XHR/API headers: `Accept: */*`, `Priority: u=1, i`, `Sec-Fetch-Dest: empty`, `Sec-Fetch-Mode: cors`, `Sec-Fetch-Site` (`same-origin`/`none`); strips nav-only headers (`Upgrade-Insecure-Requests`, `Sec-Fetch-User`, `Cache-Control`) |
| `anansi.ModeTransportOnly` | — | Minimal `User-Agent` only when absent (ideal for signed APIs) |
| `WithIdentityMode(mode)` | `ModeDocument` | Selects the default `RequestMode` stamped onto non-crawler browser profiles |
| `WithOverwriteHeaders(bool)` | `false` | Preserves caller-supplied headers by default; set `true` to overwrite them with profile defaults |
| `WithRotateOnStatus(codes...)` | `[403]` | Rotates sticky `(proxyID, host)` profile automatically on matching status codes (pass none to disable) |
| `WithAcceptCHCache(cache)` | per-middleware | Shares an `AcceptCHCache` to replay HTTPS-only high-entropy Client Hints |

```go
package main

import (
	"regexp"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	exttls "github.com/ShellMonster/anansi-spider/ext/tls"
)

func buildAntiBotStack() (*anansi.Client, func(), error) {
	tlsDL := exttls.NewDownloader(
		exttls.WithSafeDialer(anansi.NewSafeDialer()),
		exttls.WithCookies(true),
		exttls.WithProfileName("chrome_150"),
	)
	picker := anansi.NewProfilePicker(
		anansi.WithBrowserCategories(anansi.CategoryChrome),
		anansi.WithSessionTTL(15*time.Minute),
	)
	sessions := anansi.NewSessionPool(
		anansi.WithSessionMaxErrors(2),
		anansi.WithSessionPoolTTL(15*time.Minute),
		anansi.WithSessionEvictors(tlsDL, picker),
	)

	antiBot := anansi.AntiBotClassifierMiddleware(
		anansi.WithAntiBotCooldown(15*time.Second),
		anansi.WithAntiBotSkipJSON(true),
		anansi.WithAntiBotDefer(true),
		anansi.WithAntiBotExtraBlockPatterns(regexp.MustCompile(`(?i)captcha-verify`)),
	)

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(tlsDL),
		anansi.WithClientSessionPool(sessions),
		anansi.WithClientMiddlewares(
			anansi.IdentityMiddleware(picker, anansi.WithRotateOnStatus(403, 429)),
			antiBot,
		),
		anansi.WithClientMaxRetries(2),
	)
	if err != nil {
		_ = sessions.Close()
		_ = tlsDL.Close()
		return nil, nil, err
	}

	return client, func() {
		_ = client.Close()
		_ = sessions.Close()
		_ = tlsDL.Close()
	}, nil
}
```

Manual eviction is also available directly via `tlsDL.EvictSession(sessionID)`.

## Distributed `CooldownStore`

Share exponential host cooldowns across worker replicas and restarts by wiring a distributed `anansi.CooldownStore` into `anansi.NewHostBreaker(anansi.WithBreakerCooldownStore(store))`:

| Backend | Constructor | Schema / Mechanics |
| :--- | :--- | :--- |
| **Redis** (`ext/redis`) | `extredis.NewCooldownStore(rdb, spider, opts...)` | Cluster-safe `{anansi:<spider>:cooldown}:<sha256(host)>` with atomic monotonic Lua deadline & `PEXPIRE` |
| **PostgreSQL** (`ext/sql`) | `extsql.NewPostgresCooldownStore(pgPool, spider, opts...)` | `EnsurePostgresCooldownSchema` (`anansi_host_cooldowns`), monotonic `GREATEST` upsert |
| **MySQL 8+** (`ext/sql`) | `extsql.NewMySQLCooldownStore(mysqlDB, spider, opts...)` | `EnsureMySQLCooldownSchema` (`anansi_host_cooldowns`), monotonic `GREATEST` upsert + deadlock retry |

```go
package main

import (
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

func buildDistributedBreakerEngine(spider anansi.Spider, rdb goredis.UniversalClient) (*anansi.Engine, func(), error) {
	store, err := extredis.NewCooldownStore(rdb, spider.Name())
	if err != nil {
		return nil, nil, err
	}
	breaker := anansi.NewHostBreaker(
		anansi.WithBreakerBase(10*time.Second),
		anansi.WithBreakerMax(5*time.Minute),
		anansi.WithBreakerCooldownStore(store),
	)
	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithMaxThrottleDefers(20),
		anansi.WithMiddleware(
			anansi.BreakerMiddleware(breaker),
			anansi.AntiBotClassifierMiddleware(anansi.WithAntiBotCooldown(20*time.Second)),
		),
	)
	if err != nil {
		_ = store.Close()
		return nil, nil, err
	}
	return eng, func() {
		_ = eng.Close()
		_ = store.Close()
	}, nil
}
```

## Browser TLS Impersonation (`ext/tls`)

`ext/tls` wraps `bogdanfinn/tls-client` as a single-engine `anansi.Downloader` with verified desktop Chrome profiles (`ProfileChrome144`, `ProfileChrome146`, `ProfileChrome150`, `ProfileChrome152`, `ProfileChrome154`, plus `_PSK` variants; `"chrome"` defaults to `ProfileChrome150`), SSOT header ordering, pooled gzip/deflate/brotli/zstd decompression (with bounded zstd window/memory), redirect credential stripping, and `ChromiumSecCHUA` alignment.

> [!WARNING]
> Always pass `exttls.WithSafeDialer(...)` or `exttls.WithBlockPrivateIPs(true)` when fetching untrusted URLs. `exttls.IsTLSHandshakeError` intentionally returns `false` for `ErrBlockedAddress`, ensuring `FallbackDownloader` never bypasses SSRF boundaries.

For custom JA3 + Akamai HTTP/2 fingerprints, use `exttls.CustomFingerprint` (or override per request with `exttls.MetaTLSProfile`):

```go
package main

import (
	"fmt"

	exttls "github.com/ShellMonster/anansi-spider/ext/tls"
)

func buildCustomTLSDownloader() (*exttls.Downloader, error) {
	dl := exttls.NewDownloader(
		exttls.WithCustomFingerprint(exttls.CustomFingerprint{
			Name:                 "chrome-custom",
			JA3:                  "771,4865-4866-4867-49195-49199,0-23-65281-10-11-35-16-5-13-18-51-45-43-27-17513,29-23-24,0",
			AkamaiH2:             "1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p",
			GREASE:               true,
			PermuteExtensions:    true,
			CertCompressionAlgos: []string{"brotli"},
		}),
		exttls.WithBlockPrivateIPs(true),
		exttls.WithCookies(true),
	)
	if err := dl.Err(); err != nil {
		return nil, fmt.Errorf("invalid custom fingerprint: %w", err)
	}
	return dl, nil
}
```

## Next Steps

- [JS & Headless Browser](browser-rod.md) — Escalate from TLS impersonation to pure-Go JS (`ext/js`) or stealth Chromium (`ext/rod`)
- [Rate Limits & Egress](rate-limit-egress.md) — Pair `SoftBlockError` AIMD feedback with `ProxyPool` and `AccountPool`
- [Standalone Client](client.md) — Compose `ext/tls` + stdlib `FallbackDownloader` outside a spider loop
