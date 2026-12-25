# Soft-Block, Sessions & TLS

Modern targets frequently return **HTTP 200** WAF interstitials, CAPTCHA challenges, or silent shadow-bans instead of clean `429`/`503` errors. Anansi Spider coordinates response classification, sticky session eviction, coherent browser headers, and JA3/Akamai HTTP/2 TLS impersonation end to end.

## Soft-Block Classification & Post-`Validator` Observe Ordering

In `Engine`, the concurrency slot is released immediately after `Downloader.Download` (Invariant 1), and then **`Validator.Validate` runs BEFORE `EgressPlanner.ObserveOutcome`, `AccountPool.Report`, and `SessionPool.RecordOutcome`**.

Returning `*anansi.SoftBlockError` — either from `ResponseClassifierMiddleware` or a Spider's `Validator` — tells every downstream pool that the response was a soft-block:

- **Retryable & fallback-eligible**: `*SoftBlockError` unwraps to `*RetryError` (never treated as a local policy error).
- **Budget-preserving deferral (`WithSoftBlockDefer(true)`)**: When `Defer` is enabled on `*SoftBlockError`, `Engine` defers the lease via `NackDefer` (preserving `Lease.Failures`, Invariant 3) and cools down the bucket on direct requests, bounded by `anansi.WithMaxThrottleDefers(n)` (default `50`) before dead-lettering.
- **Proxy & AIMD penalties**: `ObserveOutcome` sets `SoftBlock: true`, penalizing proxy EWMA/cooldown and triggering AIMD multiplicative rate backoff + TAT pushback in both `MemoryRateLimiter` and `ext/redis.RateLimiter`.
- **Session retirement**: Retires the active logical session by default (`WithSoftBlockRetireSession(true)`).

### Built-In `AntiBotClassifierMiddleware` (JSON-Safe Default)

Instead of hand-coding WAF phrase matching, attach `anansi.AntiBotClassifierMiddleware(opts...)` (wrapping `anansi.NewAntiBotClassifier(opts...)` inside `ResponseClassifierMiddleware`):

- **JSON-safe by default**: `WithAntiBotSkipJSON(true)` skips body keyword scanning on `200..399` JSON/JavaScript responses (detected via `Content-Type` or BOM/whitespace-trimmed `{`/`[` body prefix) and never reads or drains `resp.BodyStream`.
- **Status & bounded UTF-8-safe sampling**: `429` unconditionally classifies as `"rate limited"` without reading or sampling `resp.Body`; `403` always classifies, sampling up to `WithAntiBotMaxSampleBytes` (`8192` bytes default, trimmed on UTF-8 rune boundaries) against rate patterns to choose `"rate limited"` vs. `"blocked"`; `503` and non-skipped `200..399` responses classify only when that bounded sample matches rate or block phrases/patterns (extensible via `WithAntiBotExtraRatePatterns` and `WithAntiBotExtraBlockPatterns`).
- **Deferral & cooldown defaults**: Defaults to `WithAntiBotCooldown(30*time.Second)` (overridden by any longer `Retry-After` header), `WithAntiBotDefer(true)` (`WithSoftBlockDefer(true)`), and `WithAntiBotRetireSession(true)`.

## `SessionPool`, `SessionEvictor` & `IdentityMiddleware`

Logical sessions (`SessionIDMetaKey` / `CallSessionID`) bind together cookie jars, sticky browser profiles (`ProfilePicker`), proxy affinity, and cache keys. When `SessionPool` retires a session — on `*SoftBlockError`, HTTP `401`/`403`, or reaching `MaxErrors` (default `3`), `MaxUses`, or `TTL` (default `30m`) — it invokes `SessionEvictor.EvictSession(sessionID)` across every registered evictor:

- `anansi.HTTPDownloader` (purges per-session cookie jar)
- `anansi.FallbackDownloader` (fans out `EvictSession` to underlying downloaders)
- `anansi.ProfilePicker` (drops sticky `BrowserProfile` binding)
- `ext/tls.Downloader` (purges pooled TLS client + session cookies)

`IdentityMiddleware(picker)` stamps coherent browser headers (`User-Agent`, `ChromiumSecCHUA` GREASE headers, `Sec-Fetch-*`, `Accept-Language`, and RFC 9218 `Priority`) across built-in pools including **Chrome 144 / 146 / 150** desktop profiles (`CategoryChrome` across Windows/macOS/Linux):

- **SSOT wire header ordering**: Root `BrowserProfile` and `ext/tls` share canonical orders via `anansi.ChromeHeaderOrder()`, `anansi.FirefoxHeaderOrder()`, and `anansi.SafariHeaderOrder()`.
- **`ModeDocument` vs. `ModeFetch` vs. `ModeTransportOnly`**: For non-crawler browser profiles (`profile.Kind != ProfileCrawler`), `ModeDocument` defaults `Priority: u=0, i` and navigation Fetch Metadata (`Sec-Fetch-*`), while `ModeFetch` defaults `Accept: */*`, `Priority: u=1, i`, `Sec-Fetch-Dest: empty`, `Sec-Fetch-Mode: cors`, and `Sec-Fetch-Site` (`same-origin` when `Referer` matches `CanonicalOrigin`, else `none`); both modes preserve caller-supplied headers unless `WithOverwriteHeaders(true)` is set, whereas `ModeFetch` unconditionally strips nav-only headers (`Upgrade-Insecure-Requests`, `Sec-Fetch-User`, `Cache-Control`). `ModeTransportOnly` sets minimal `User-Agent` only when absent for signed APIs.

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

## Distributed `CooldownStore` with `HostBreaker`

To share exponential host cooldowns across worker replicas and process restarts, wire a distributed `anansi.CooldownStore` into `anansi.NewHostBreaker(anansi.WithBreakerCooldownStore(store))`:

| Backend | Constructor | Schema / Mechanics |
| :--- | :--- | :--- |
| **Redis** (`ext/redis`) | `extredis.NewCooldownStore(rdb, spider, opts...)` | Cluster-safe `{anansi:<spider>:cooldown}:<sha256(host)>` with atomic monotonic Lua deadline & `PEXPIRE` |
| **PostgreSQL** (`ext/sql`) | `extsql.NewPostgresCooldownStore(pgPool, spider, opts...)` | `EnsurePostgresCooldownSchema` (`anansi_host_cooldowns`), monotonic `GREATEST` upsert |
| **MySQL 8+** (`ext/sql`) | `extsql.NewMySQLCooldownStore(mysqlDB, spider, opts...)` | `EnsureMySQLCooldownSchema` (`anansi_host_cooldowns`), monotonic `GREATEST` upsert + deadlock retry |

```go
package main

import (
	"context"
	stdsql "database/sql"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
	goredis "github.com/redis/go-redis/v9"
)

func buildEngineWithDistributedAntiBot(
	ctx context.Context,
	spider anansi.Spider,
	rdb goredis.UniversalClient,
	mysqlDB *stdsql.DB,
) (*anansi.Engine, func(), error) {
	var (
		store   anansi.CooldownStore
		cleanup func()
	)
	if rdb != nil {
		rs, err := extredis.NewCooldownStore(rdb, spider.Name())
		if err != nil {
			return nil, nil, err
		}
		store = rs
		cleanup = func() { _ = rs.Close() }
	} else {
		if err := extsql.EnsureMySQLCooldownSchema(ctx, mysqlDB); err != nil {
			return nil, nil, err
		}
		ms, err := extsql.NewMySQLCooldownStore(mysqlDB, spider.Name())
		if err != nil {
			return nil, nil, err
		}
		store = ms
		cleanup = func() { _ = ms.Close() }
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
			anansi.AntiBotClassifierMiddleware(
				anansi.WithAntiBotCooldown(20*time.Second),
				anansi.WithAntiBotDefer(true),
			),
		),
	)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return eng, func() {
		_ = eng.Close()
		cleanup()
	}, nil
}
```

## Browser TLS/HTTP2 Impersonation (`ext/tls`)

`ext/tls` wraps `bogdanfinn/tls-client` as a single-engine `anansi.Downloader` with verified desktop Chrome profiles (`ProfileChrome144`, `ProfileChrome146`, `ProfileChrome150`, `ProfileChrome152`, `ProfileChrome154`, plus `_PSK` variants; `"chrome"` defaults to `ProfileChrome150`), SSOT header ordering (`ChromeHeaderOrder`/`FirefoxHeaderOrder`/`SafariHeaderOrder`), full `SafeDialer` SSRF parity, pooled gzip/deflate/brotli/zstd decompression (with bounded zstd window/memory), redirect credential stripping, and `ChromiumSecCHUA` alignment.

For custom JA3 + Akamai HTTP/2 fingerprints (comparable to `curl_cffi`), use `exttls.CustomFingerprint`:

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

Use `exttls.MetaTLSProfile` to override the TLS profile per request, or compose `ext/tls` with stdlib `HTTPDownloader` via `anansi.NewFallbackDownloader` using `exttls.IsTLSHandshakeError` (see [Standalone HTTP Client](client.md)).
