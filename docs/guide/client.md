# Standalone Client

**Modules:** `anansi`, `ext/tls` · **GoDoc:** [pkg.go.dev/anansi](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

`anansi.Client` brings Anansi Spider's browser TLS impersonation, SSRF protection, middleware stack, sticky `SessionPool`, and `EgressPlanner` to standalone services — without creating a `Spider`, `Frontier`, or `Engine`.

## Basic & Adapter Usage

`Client` provides requests-style helpers (`Get`, `Post`, `PostForm`, `PostJSON`, `Do`) plus `http.RoundTripper` and `*http.Client` adapters so any Go SDK or library can run over Anansi's downloader stack:

| Method | Behavior |
| :--- | :--- |
| `client.Get(ctx, rawURL, callOpts...)` | Executes a `GET` request with optional per-call overrides |
| `client.Post(ctx, rawURL, contentType, body, callOpts...)` | Sends a raw `POST` body with explicit `Content-Type` |
| `client.PostJSON(ctx, rawURL, payload, callOpts...)` | Marshals `payload` via Go 1.27 `encoding/json/v2` and sets `application/json` |
| `client.PostForm(ctx, rawURL, values, callOpts...)` | Encodes `url.Values` as `application/x-www-form-urlencoded` |
| `client.Do(ctx, req)` | Runs an `*anansi.Request` without mutating the caller's struct |
| `client.RoundTripper()` / `client.HTTPClient()` | Adapts `anansi.Client` to standard `net/http` libraries |

Per-call options (`CallHeader`, `CallHeaders`, `CallQuery`, `CallTimeout`, `CallProxy`, `CallSessionID`, `CallStreamBody`, `CallMeta`) override defaults for a single call.

## Production Stack & Fallback

Combine `ext/tls` with stdlib `HTTPDownloader` via `FallbackDownloader`, enforce SSRF boundaries with `SafeDialer`, guard target hosts with `AllowedHostsMiddleware`, isolate failing origins with `HostBreaker`, and inject trace headers with `BeforeRequest`:

```go
package main

import (
	"context"
	"net/http"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	exttls "github.com/ShellMonster/anansi-spider/ext/tls"
)

func buildClient() (*anansi.Client, func(), error) {
	safeDialer := anansi.NewSafeDialer(
		anansi.WithBlockPrivateHostSuffixes(true),
		anansi.WithHappyEyeballsDelay(250*time.Millisecond),
	)

	tlsDL := exttls.NewDownloader(
		exttls.WithSafeDialer(safeDialer),
		exttls.WithCookies(true),
	)
	httpDL := anansi.NewHTTPDownloader(
		anansi.WithSafeDialer(safeDialer),
		anansi.WithCookies(true),
	)

	// Fall back only on verified TLS handshake errors (never on ErrBlockedAddress).
	dl, err := anansi.NewFallbackDownloader(
		[]anansi.Downloader{tlsDL, httpDL},
		anansi.WithFallbackWhen(func(_ *anansi.Request, _ *anansi.Response, err error) bool {
			return exttls.IsTLSHandshakeError(err)
		}),
	)
	if err != nil {
		_ = tlsDL.Close()
		_ = httpDL.Close()
		return nil, nil, err
	}

	breaker := anansi.NewHostBreaker(
		anansi.WithBreakerBase(2*time.Minute),
		anansi.WithBreakerMax(30*time.Minute),
	)
	picker := anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome))

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(dl),
		anansi.WithClientMiddlewares(
			anansi.AllowedHostsMiddleware("example.com", "*.example.com"),
			anansi.BreakerMiddleware(breaker),
			anansi.IdentityMiddleware(picker),
			anansi.BeforeRequest(func(_ context.Context, req *anansi.Request) error {
				if req.Headers == nil {
					req.Headers = make(http.Header)
				}
				req.Headers.Set("X-Trace-Source", "anansi-client")
				return nil
			}),
		),
		anansi.WithClientTimeout(15*time.Second),
		anansi.WithClientMaxRetries(2),
	)
	if err != nil {
		_ = tlsDL.Close()
		_ = httpDL.Close()
		return nil, nil, err
	}

	cleanup := func() {
		_ = client.Close()
		_ = tlsDL.Close()
		_ = httpDL.Close()
	}
	return client, cleanup, nil
}
```

## Security & Isolation Guarantees

> [!WARNING]
> **`SafeDialer` SSRF Containment:** Blocks loopback, RFC 1918 private CIDRs, link-local / cloud metadata (`169.254.169.254`), unspecified, and multicast IPs by default. Performs TOCTOU-free IP-pinned dialing with RFC 8305 Happy Eyeballs, validates every 3xx redirect hop and `TargetIP` override, rejects `%`-zone suffixes on non-IPv6 hostnames, and optionally blocks internal DNS suffixes (`WithBlockPrivateHostSuffixes(true)`).

- **DNS negative caching**: For `ScopeTargetIP` rate limiting in `EgressPlanner`, the built-in cached DNS resolver coalesces lookups via `singleflight` and caches NXDOMAIN responses.
- **Policy & short-circuit error isolation**: Policy rejections (`ErrBlockedAddress`, `ErrHostNotAllowed`, `ErrDisallowedContentType`, `ErrRobotsDisallowed`), closed-component sentinels (`ErrDownloaderClosed`, `ErrClientClosed`), and local breaker short-circuits (`ErrHostCoolingDown`) **never** trigger `FallbackDownloader` cascades, retry loops, or egress failure penalties.
- **Drop-in `net/http` adapter**: Pass `client.HTTPClient()` to existing Go libraries expecting `*http.Client`:

```go
package main

import (
	"context"
	"net/http"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func useStdlibAdapter(ctx context.Context, client *anansi.Client) (*http.Response, error) {
	stdClient := client.HTTPClient()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.com/status", nil)
	if err != nil {
		return nil, err
	}
	return stdClient.Do(req)
}
```

See the full runnable demo in [`examples/standalone_client/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/standalone_client/main.go).

## Next Steps

- [Anti-Bot, Sessions & TLS](anti-bot-sessions.md) — Add `SoftBlock` classification, `SessionPool`, and custom JA3 profiles
- [Rate Limits & Egress](rate-limit-egress.md) — Wire `EgressPlanner`, `ProxyPool`, and `AccountPool`
- [Utilities & Helpers](utilities.md) — Replay browser DevTools cURL commands via `ParseCURL`
