# Utilities & Helpers

**Module:** `github.com/ShellMonster/anansi-spider/anansi` · **GoDoc:** [pkg.go.dev](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

The zero-dependency root package `github.com/ShellMonster/anansi-spider/anansi` ships practical crawler helpers for converting DevTools cURL commands, parsing cookies, normalizing URLs and scraped text/timestamps, and running context-aware retries.

## cURL to Request (`ParseCURL`)

`anansi.ParseCURL` converts browser DevTools **Copy as cURL** commands into `*anansi.Request`. It supports POSIX `$'...'` ANSI-C quoting, line continuations (`\`), `-X`/`--request`, `-H`/`--header`, `-b`/`--cookie`, `-A`/`--user-agent`, `-e`/`--referer`, `-u`/`--user` (Basic Auth), `-d`/`--data*`/`--data-urlencode`, `-G`/`--get`, `-I`/`--head`, and `--url`. Caller `RequestOption`s apply last so you can override handler, headers, timeout, or metadata.

> [!NOTE]
> `ParseCURL` enforces strict input hardening: commands are capped at `1 MiB`, CR/LF and control-character injection is rejected, proxy/TLS/file flags (`-x`, `-U`, `--proxy-header`, `--socks*`) are ignored safely without leaking proxy credentials to origin headers, and URLs are validated with `ValidateHTTPURL`.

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

## Cookie Parsing (`ParseCookieHeader`)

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

## Tracking Params (`StripTrackingParams`)

`anansi.StripTrackingParams` removes common analytics and campaign query parameters (`utm_*`, `fbclid`, `gclid`, `dclid`, `gbraid`, `wbraid`, `msclkid`, `mc_cid`, `mc_eid`, `spm`, `scm`, `igshid`, `yclid`, `_ga`, `_gl`, `_hsenc`, `_hsmi`, `ref_src`, `ref_url`, `si`, `vero_id`, `mkt_tok`) plus optional caller-supplied exact names or trailing-`*` wildcards (case-insensitive, e.g. `"trk_*"`). Remaining parameter order, path, and `#fragment` are preserved.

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

## Text Cleaning (`CleanText`)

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

## Web Date Parsing (`ParseWebTime`)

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

## Context-Aware Retry (`RetryDo[T]`)

`anansi.RetryDo[T]` retries arbitrary handler, API, or storage calls up to `attempts` times (minimum `1`) using shared SSOT primitives `ExponentialBackoff`, `SleepContext`, and `RetryAfter`. Non-retryable errors (`!anansi.IsRetryable(err)` — `Fatal`, `ErrDrop`, `ErrBlockedAddress`, `ErrClientClosed`, `context.Canceled`, `ErrLeaseLost`, `ErrHandlerNotFound`, policy rejections) fail fast without sleeping.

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

## Header Orders & `Accept-Language`

Root `package anansi` exports canonical browser wire header orders and strict RFC 9110 `Accept-Language` tag parsing used across `IdentityMiddleware`, `ext/tls`, and `ext/rod`:

- **`anansi.ChromeHeaderOrder()` / `anansi.FirefoxHeaderOrder()` / `anansi.SafariHeaderOrder()`**: Defensive clones of canonical lowercase HTTP/2 wire header orders.
- **`anansi.ParseAcceptLanguageTags(header string) []string`**: Ordered, deduplicated slice of valid BCP-47 tags (strips `;q=`, drops `q=0`, `*`, and malformed entries).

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

## Utility Quick Reference

| Helper | Purpose | Guide |
| :--- | :--- | :--- |
| `ExtractLinks`, `ResolveURL` | Extract anchor links and resolve relative references against `resp.URL` | [Requests & Routing](request-response.md) |
| `RegexFindFirst`, `RegexFindAll`, `RegexFindSubmatch` | Cached regex extraction helpers on `*anansi.Response` | [Requests & Routing](request-response.md) |
| `ParseSitemap`, `ParseFeed` | Streaming XML Sitemap / Sitemap Index and RSS/Atom feed iterators | [Selectors & Feeds](selector-parsing.md) |
| `BuiltinUserAgents`, `ProfilePicker` | Curated browser User-Agent sets and coherent browser profile rotation | [Anti-Bot, Sessions & TLS](anti-bot-sessions.md) |
| `ChromeHeaderOrder`, `FirefoxHeaderOrder`, `SafariHeaderOrder` | Defensive clones of canonical browser HTTP/2 wire header orders (SSOT for root & `ext/tls`) | [Anti-Bot, Sessions & TLS](anti-bot-sessions.md) |
| `ParseAcceptLanguageTags` | Strict RFC 9110 `Accept-Language` BCP-47 tag extractor | [JS & Headless Browser](browser-rod.md) |
| `RedactURL` | Redact URL userinfo credentials (`user:pass@` -> `REDACTED:REDACTED@`) before logging | [Ops, CLI & Testing](/reference/ops-testing.md) |
| `ExponentialBackoff`, `SleepContext`, `WorkHoursWait` | Overflow-safe backoff, cancellable sleeps, and account work-hour waits | [Rate Limits & Egress](rate-limit-egress.md) |
| `Notifier` (`Webhook*`, `Feishu*`, `DingTalk*`, `WeCom*`, `RateLimited*`) | Alert delivery and rate-limited health notifications | [Ops, CLI & Testing](/reference/ops-testing.md) |
| `FSBlobStore` (`NewFSBlobStore`) | O(1)-RAM content-addressed streaming blob storage on disk | [Pipelines, Delta & Blobs](pipelines-storage.md) |

## Next Steps

- [Selectors & Feeds](selector-parsing.md) — Multi-charset HTML parsing, JSON-LD, and LLM-ready Markdown
- [Ops, CLI & Testing](/reference/ops-testing.md) — Live monitoring, `cmd/anansi` replay, and offline VCR testing
- [Modules, SPI & Errors](/reference/modules-spi.md) — Complete 8-module catalog and sentinel error reference
