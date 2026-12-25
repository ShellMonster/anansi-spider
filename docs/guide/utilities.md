# Utilities & Helpers

The zero-dependency root package `github.com/ShellMonster/anansi-spider/anansi` ships practical crawler helpers for converting DevTools cURL commands, parsing cookies, normalizing URLs and scraped text/timestamps, and running context-aware retries.

## cURL to Request (`ParseCURL`)

`anansi.ParseCURL` converts browser DevTools **Copy as cURL** commands into `*anansi.Request`. It supports POSIX `$'...'` ANSI-C quoting, line continuations (`\`), `-X`/`--request`, `-H`/`--header`, `-b`/`--cookie`, `-A`/`--user-agent`, `-e`/`--referer`, `-u`/`--user` (Basic Auth), `-d`/`--data*`/`--data-urlencode`, `-G`/`--get`, `-I`/`--head`, and `--url`. Caller `RequestOption`s apply last so you can override handler, headers, timeout, or metadata.

Security hardening is enforced by default: commands are capped at 1 MiB, CR/LF and control-character injection in headers, cookies, auth values, and `-G` query data is rejected, HTTP method tokens, header names, and `Host` syntax are validated, proxy/TLS/file flags (`-x`/`--proxy`, `-U`/`--proxy-user`, `--proxy-header`, `--socks*`, etc.) are safely ignored without leaking proxy credentials to origin headers, and both parsed and final URLs are validated with `ValidateHTTPURL`.

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func replayDevToolsCURL(ctx context.Context, client *anansi.Client, scope *anansi.Scope) error {
	cmd := `curl 'https://api.example.com/v1/search' -G \
		-H $'Accept: application/json' \
		-H 'X-Locale: en-US' \
		-b 'sid=abc123; theme=dark' \
		-u 'reader:token' \
		--data-urlencode 'q=go spider' \
		-x 'http://proxy-user:secret@127.0.0.1:8080'`

	req, err := anansi.ParseCURL(cmd, anansi.WithHandler("search_results"), anansi.WithTimeout(10*time.Second))
	if err != nil {
		return err
	}

	if scope != nil {
		return scope.EmitRequest(req)
	}
	resp, err := client.Do(ctx, req)
	if err != nil {
		return err
	}
	defer resp.Close()
	fmt.Printf("status=%d url=%s\n", resp.StatusCode, resp.URL)
	return nil
}
```

## Browser Cookie Header Parsing (`ParseCookieHeader`)

`anansi.ParseCookieHeader` parses a raw browser `Cookie` header string into `[]*http.Cookie`. An optional leading case-insensitive `Cookie:` prefix, leading/trailing semicolons, and empty segments are ignored; empty or whitespace-only inputs return `(nil, nil)`.

```go
package main

import (
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func parseBrowserCookies() error {
	cookies, err := anansi.ParseCookieHeader("Cookie: sid=abc123; ; locale=zh_CN;")
	if err != nil {
		return err
	}
	for _, c := range cookies {
		fmt.Printf("%s=%s\n", c.Name, c.Value)
	}
	return nil
}
```

## Tracking Parameter Stripping (`StripTrackingParams`)

`anansi.StripTrackingParams` removes common analytics and campaign query parameters (`utm_*`, `fbclid`, `gclid`, `dclid`, `gbraid`, `wbraid`, `msclkid`, `mc_cid`, `mc_eid`, `spm`, `scm`, `igshid`, `yclid`, `_ga`, `_gl`, `_hsenc`, `_hsmi`, `ref_src`, `ref_url`, `si`, `vero_id`, `mkt_tok`) plus optional caller-supplied exact names or trailing-`*` wildcards (case-insensitive, e.g. `"trk_*"`). Remaining parameter order, path, and `#fragment` are preserved, and URLs with nothing removed are returned unchanged.

```go
package main

import (
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func canonicalizeArticleURL() error {
	raw := "https://example.com/posts/42?id=42&utm_source=feed&fbclid=xyz&spm=a1&trk_ad=9&page=2#comments"
	clean, err := anansi.StripTrackingParams(raw, "trk_*")
	if err != nil {
		return err
	}
	// Output: https://example.com/posts/42?id=42&page=2#comments
	fmt.Println(clean)
	return nil
}
```

## Dirty Web Text Cleaning (`CleanText`)

`anansi.CleanText` strips invisible Unicode format and control runes — zero-width spaces and bidi marks (`\u200B`–`\u200F`, `\u202A`–`\u202E`, `\u2060`–`\u2064`, `\u2066`–`\u2069`), BOM (`\uFEFF`), soft hyphens (`\u00AD`), and non-whitespace ASCII control bytes — while collapsing NBSP (`\u00A0`), full-width spaces (`\u3000`), `\f`/`\v`, and repeated whitespace into single trimmed ASCII spaces.

```go
package main

import (
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func normalizeScrapedTitle() {
	dirty := "\uFEFF\u00A0Anansi\u200B\u00AD\u3000Spider\f\v  v5\t\n"
	// Output: "Anansi Spider v5"
	fmt.Println(anansi.CleanText(dirty))
}
```

## Web & Relative Date Parsing (`ParseWebTime`)

`anansi.ParseWebTime` runs `CleanText` first, then parses Unix 10-digit seconds and 13-digit milliseconds, standard timezone-aware layouts (`RFC3339Nano`, `RFC1123Z`/`RFC1123`, `RFC822Z`/`RFC822`), HTML5 local ISO-8601 (`2006-01-02T15:04[:05]`) and `-`/`/`/`.` local date formats, Chinese dates (`2026年12月24日 14:30`, `12月24日 14:30`), and Chinese/English relative times (`刚刚`, `3分钟前`, `昨天 14:20`, `just now`, `2 hours ago`, `yesterday`).

Pass `WithWebTimeNow` and `WithWebTimeLocation` for deterministic unit tests and reproducible timezone handling:

```go
package main

import (
	"fmt"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func parseArticleTimestamps() error {
	cst := time.FixedZone("CST", 8*3600)
	now := time.Date(2026, 12, 24, 15, 0, 0, 0, cst)
	opts := []anansi.WebTimeOption{anansi.WithWebTimeNow(now), anansi.WithWebTimeLocation(cst)}
	samples := []string{"2026-12-24T14:30", "1798093800000", "2026年12月24日 14:30", "昨天 14:20", "3分钟前", "2 hours ago"}
	for _, raw := range samples {
		ts, err := anansi.ParseWebTime(raw, opts...)
		if err != nil {
			return err
		}
		fmt.Printf("%s -> %s\n", raw, ts.Format(time.RFC3339))
	}
	return nil
}
```

## Generic Context-Aware Retry (`RetryDo[T]`)

`anansi.RetryDo[T]` retries arbitrary handler, API, or storage calls up to `attempts` times (minimum `1`) using the shared SSOT primitives `ExponentialBackoff`, `SleepContext`, and `RetryAfter`. When an error carries a positive `RetryAfter(err)` delay, that delay takes precedence over exponential backoff.

Non-retryable errors where `!anansi.IsRetryable(err)` — including `Fatal`, `ErrDrop`, `ErrBlockedAddress`, `ErrClientClosed`, `context.Canceled`, `ErrLeaseLost`, `ErrHandlerNotFound`, and policy rejections — fail fast without sleeping or consuming remaining attempts.

```go
package main

import (
	"context"
	"errors"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func fetchJSONWithRetry(ctx context.Context, client *anansi.Client, targetURL string) ([]byte, error) {
	return anansi.RetryDo[[]byte](ctx, 4, 200*time.Millisecond, 3*time.Second, func(ctx context.Context, _ int) ([]byte, error) {
		resp, err := client.Get(ctx, targetURL)
		if err != nil {
			return nil, err
		}
		defer resp.Close()

		switch {
		case resp.StatusCode == 429:
			return nil, anansi.Retry(errors.New("rate limited"), anansi.WithRetryAfter(time.Second))
		case resp.StatusCode == 404:
			return nil, anansi.Fatal(errors.New("resource not found"))
		case resp.StatusCode >= 500:
			return nil, errors.New("upstream server error")
		default:
			return append([]byte(nil), resp.Body...), nil
		}
	})
}
```

## Browser Header Orders & `Accept-Language` Parsing

Root `package anansi` exports canonical browser wire header orders and strict RFC 9110 `Accept-Language` tag parsing used across `IdentityMiddleware`, `ext/tls`, and `ext/rod`:

- **`anansi.ChromeHeaderOrder()` / `anansi.FirefoxHeaderOrder()` / `anansi.SafariHeaderOrder()`**: Return defensive clones of the canonical lowercase HTTP/2 wire header order for each browser family (including Client Hints, Fetch Metadata, `Referer`, `Cookie`, and RFC 9218 `Priority` slots).
- **`anansi.ParseAcceptLanguageTags(header string) []string`**: Parses an RFC 9110 `Accept-Language` header into an ordered, case-insensitively deduplicated slice of valid BCP-47 / RFC 4647 language tags, stripping `;q=` weights and rejecting `q=0`, malformed qvalues, wildcard `*`, and control characters.

```go
package main

import (
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func inspectBrowserHeaderHelpers() {
	tags := anansi.ParseAcceptLanguageTags("zh-CN, zh;q=0.9, en-US;q=0.8, fr;q=0, *")
	// Output: [zh-CN zh en-US]
	fmt.Println(tags)

	chromeOrder := anansi.ChromeHeaderOrder()
	fmt.Printf("chrome header slots=%d first=%s last=%s\n", len(chromeOrder), chromeOrder[0], chromeOrder[len(chromeOrder)-1])
}
```

## Built-in Utility Quick Reference

Other zero-dependency helpers available directly in `package anansi`:

| Helper | Purpose | Guide |
| --- | --- | --- |
| `ExtractLinks`, `ResolveURL` | Extract anchor links and resolve relative references against `resp.URL` | [Request, Response & Routing](request-response.md) |
| `RegexFindFirst`, `RegexFindAll`, `RegexFindSubmatch` | Cached regex extraction helpers on `*anansi.Response` | [Request, Response & Routing](request-response.md) |
| `ParseSitemap`, `ParseFeed` | Streaming XML Sitemap / Sitemap Index and RSS/Atom feed iterators | [Parsing, Selector & Feeds](selector-parsing.md) |
| `BuiltinUserAgents`, `ProfilePicker` | Curated browser User-Agent sets and coherent browser profile rotation | [Soft-Block, Sessions & TLS](anti-bot-sessions.md) |
| `ChromeHeaderOrder`, `FirefoxHeaderOrder`, `SafariHeaderOrder` | Defensive clones of canonical browser HTTP/2 wire header orders (SSOT for root & `ext/tls`) | [Soft-Block, Sessions & TLS](anti-bot-sessions.md) |
| `ParseAcceptLanguageTags` | Strict RFC 9110 `Accept-Language` BCP-47 tag extractor (strips `;q=`, drops `q=0` / `*` / malformed tags) | [JS Execution & Browser (ext/js, ext/rod)](browser-rod.md) |
| `RedactURL` | Redact URL userinfo credentials (`user:pass@` -> `REDACTED:REDACTED@`, leaving query parameters untouched) before logging or inspection | [Ops, CLI & Testing](ops-testing.md) |
| `ExponentialBackoff`, `SleepContext`, `WorkHoursWait` | Overflow-safe backoff, cancellable sleeps, and account work-hour waits | [Rate Limiting, Proxies & Accounts](rate-limit-egress.md) |
| `Notifier` (`Webhook*`, `Feishu*`, `DingTalk*`, `WeCom*`, `RateLimited*`) | Alert delivery and rate-limited health notifications | [Ops, CLI & Testing](ops-testing.md) |
| `FSBlobStore` (`NewFSBlobStore`) | O(1)-RAM content-addressed streaming blob storage on disk | [Pipelines, Delta & Blobs](pipelines-storage.md) |
