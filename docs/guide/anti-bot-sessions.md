# Soft-Block, Sessions & TLS

Modern targets frequently return **HTTP 200** WAF interstitials, CAPTCHA challenges, or silent shadow-bans instead of clean `429`/`503` errors. Anansi Spider coordinates response classification, sticky session eviction, coherent browser headers, and JA3/Akamai HTTP/2 TLS impersonation end to end.

## Soft-Block Classification & Post-`Validator` Observe Ordering

In `Engine`, the concurrency slot is released immediately after `Downloader.Download` (Invariant 1), and then **`Validator.Validate` runs BEFORE `EgressPlanner.ObserveOutcome`, `AccountPool.Report`, and `SessionPool.RecordOutcome`**.

Returning `*anansi.SoftBlockError` — either from `ResponseClassifierMiddleware` or a Spider's `Validator` — tells every downstream pool that the response was a soft-block:

- **Retryable & fallback-eligible**: `*SoftBlockError` unwraps to `*RetryError` (never treated as a local policy error).
- **Proxy & AIMD penalties**: `ObserveOutcome` sets `SoftBlock: true`, penalizing proxy EWMA/cooldown and triggering AIMD multiplicative rate backoff + TAT pushback in both `MemoryRateLimiter` and `ext/redis.RateLimiter`.
- **Session retirement**: Retires the active logical session by default (`WithSoftBlockRetireSession(true)`).

## `SessionPool`, `SessionEvictor` & `IdentityMiddleware`

Logical sessions (`SessionIDMetaKey` / `CallSessionID`) bind together cookie jars, sticky browser profiles (`ProfilePicker`), proxy affinity, and cache keys. When `SessionPool` retires a session — on `*SoftBlockError`, HTTP `401`/`403`, or reaching `MaxErrors` (default `3`), `MaxUses`, or `TTL` (default `30m`) — it invokes `SessionEvictor.EvictSession(sessionID)` across every registered evictor:

- `anansi.HTTPDownloader` (purges per-session cookie jar)
- `anansi.FallbackDownloader` (fans out `EvictSession` to underlying downloaders)
- `anansi.ProfilePicker` (drops sticky `BrowserProfile` binding)
- `ext/tls.Downloader` (purges pooled TLS client + session cookies)

`IdentityMiddleware(picker)` stamps coherent browser headers (`User-Agent`, `ChromiumSecCHUA` GREASE headers, `Sec-Fetch-*`, `Accept-Language`) supporting `ModeDocument`, `ModeFetch`, and `ModeTransportOnly` (minimal `User-Agent` only for signed APIs).

```go
package main

import (
	"context"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	exttls "github.com/ShellMonster/anansi-spider/ext/tls"
)

func buildAntiBotStack() (*anansi.Client, func(), error) {
	tlsDL := exttls.NewDownloader(
		exttls.WithSafeDialer(anansi.NewSafeDialer()),
		exttls.WithCookies(true),
		exttls.WithProfileName("chrome_133"),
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

	classifyWAF := anansi.ResponseClassifierMiddleware(func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
		if resp.StatusCode == 200 && strings.Contains(resp.Text(), "cf-browser-verification") {
			return anansi.SoftBlock(
				"waf challenge",
				anansi.WithSoftBlockStatus(resp.StatusCode),
				anansi.WithSoftBlockCooldown(10*time.Second),
			)
		}
		return nil
	})

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(tlsDL),
		anansi.WithClientSessionPool(sessions),
		anansi.WithClientMiddlewares(
			anansi.IdentityMiddleware(picker, anansi.WithRotateOnStatus(403, 429)),
			classifyWAF,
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

## Browser TLS/HTTP2 Impersonation (`ext/tls`)

`ext/tls` wraps `bogdanfinn/tls-client` as a single-engine `anansi.Downloader` with full `SafeDialer` SSRF parity, pooled gzip/deflate/brotli/zstd decompression (with bounded zstd window/memory), redirect credential stripping, and `ChromiumSecCHUA` alignment.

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
