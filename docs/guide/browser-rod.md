# JS & Headless Browser

**Modules:** `ext/js`, `ext/rod` · **GoDoc:** [ext/js](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/js) · [ext/rod](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/rod)

Anansi Spider uses a **3-tier JavaScript execution model** so you only pay the memory and latency cost a target actually requires — while keeping strict security, isolation, and distributed `WireEnvelope` guarantees across every tier.

| Tier | Module / Mode | Best For | Footprint & Tradeoffs |
| :--- | :--- | :--- | :--- |
| **Tier 1** | [`ext/js`](https://github.com/ShellMonster/anansi-spider/tree/main/ext/js) (pure-Go `grafana/sobek`) | SSR `window.__INITIAL_STATE__` / `__NUXT__`, inline scripts, pure-JS signers | Zero CGO, `< 10 MiB` RAM, sub-ms startup; no DOM/network/CSS layout |
| **Tier 2** | `ext/rod` + `WithControlURL` + `WithLightweightCDP(true)` | Lightweight CDP engines (e.g. Lightpanda CDP) for fast JS rendering | Fast remote CDP; optional Chromium-only domains degrade (`-32601`), security stays fail-closed |
| **Tier 3** | `ext/rod` Stealth Chromium & Sidecar Pattern | Full DOM/WebGL/SPA interaction, `RenderSpec`, XHR capture, screenshots | Full headless Chromium pool (`RenderDownloader`), native C++ stealth, isolated-world DOM queries |

## Tier 1: Pure-Go JS Sandbox (`ext/js`)

`github.com/ShellMonster/anansi-spider/ext/js` wraps `github.com/grafana/sobek` in a concurrency-safe `*js.Sandbox` with typed helpers (`js.EvalJSON[T]`, `js.ExtractGlobal[T]`, `js.ExtractFirstGlobal[T]`, `Sandbox.Call`).

> [!NOTE]
> `ext/js` is **pure Go with zero CGO** and spins up a brand-new `sobek.Runtime` per call — zero cross-page state or prototype-pollution leakage, and no OS, filesystem, network, or DOM APIs.

| Option | Default | Behavior |
| :--- | :--- | :--- |
| `js.WithTimeout(d)` | `500ms` | Hard wall-clock interrupt watchdog per call (also honors `ctx.Done()`) |
| `js.WithMaxCallStack(depth)` | `256` | Caps maximum JS call stack depth against infinite recursion |
| `js.WithMaxScriptBytes(n)` | `1 MiB` | Rejects oversized input scripts (`ErrScriptTooLarge`) |
| `js.WithMaxOutputBytes(n)` | `2 MiB` | Bounds exported/serialized return payloads (`ErrOutputTooLarge`) |
| `js.WithGlobals(map[string]any)` | `nil` | Injects defensively cloned read-only globals into every execution |
| `js.WithSafeBrowserStubs(bool)` | `true` | Exposes `window = self = globalThis` so SSR scripts assigning `window.__INITIAL_STATE__` run cleanly |

```go
package main

import (
	"context"
	"fmt"
	"time"

	extjs "github.com/ShellMonster/anansi-spider/ext/js"
)

type initialState struct {
	UserID string   `json:"user_id"`
	Items  []string `json:"items"`
}

func evaluatePureJS(ctx context.Context, inlineScript string) error {
	sb, err := extjs.New(
		extjs.WithTimeout(300*time.Millisecond),
		extjs.WithMaxCallStack(128),
		extjs.WithMaxScriptBytes(512<<10),
		extjs.WithMaxOutputBytes(1<<20),
	)
	if err != nil {
		return err
	}
	defer sb.Close()

	state, err := extjs.ExtractGlobal[initialState](ctx, sb, inlineScript, "window.__INITIAL_STATE__")
	if err != nil {
		return err
	}
	signerScript := `var signer = { sign(id, ts) { return id + ":" + (ts ^ 0x5a5a); } };`
	token, err := sb.Call(ctx, signerScript, "signer.sign", state.UserID, int64(1700000000))
	if err != nil {
		return err
	}
	meta, err := extjs.EvalJSON[map[string]int](ctx, sb, `({ ok: 1, count: 3 })`)
	if err != nil {
		return err
	}
	fmt.Printf("user=%s token=%v count=%d\n", state.UserID, token, meta["count"])
	return nil
}
```

## Tier 2: Lightweight CDP (`ext/rod`)

Connect `ext/rod` to lightweight CDP endpoints (such as Lightpanda CDP) via `extrod.WithControlURL(wsURL)` + `extrod.WithLightweightCDP(true)`. Optional Chromium-only domains degrade cleanly on `-32601`, and sibling-tab popup cleanup checks `OpenerID == s.targetID`.

> [!WARNING]
> **Fail-Closed Auth & SSRF Boundaries:** Under `WithLightweightCDP(true)`, `SafeDialer`, `AllowedHosts`, and `Fetch` interception never weaken. Falling back from `Target.createBrowserContext` to the shared default context is **refused (fail-closed)** whenever `SafeDialer`, `Proxy`, `Cookies`, `StorageState`, or `SameOriginHeaders` are active so credentials and cookies never leak across tabs.

```go
package main

import (
	"time"

	extrod "github.com/ShellMonster/anansi-spider/ext/rod"
)

func buildLightweightCDPDownloader() *extrod.RenderDownloader {
	return extrod.NewRenderDownloader(
		extrod.WithControlURL("ws://127.0.0.1:9222"),
		extrod.WithLightweightCDP(true),
		extrod.WithAllowedHosts("example.com", "*.example.com"),
		extrod.WithWaitUntil(extrod.WaitDOMContentLoaded),
		extrod.WithRequestTimeout(15*time.Second),
	)
}
```

## Tier 3: Stealth Chromium (`ext/rod`)

`ext/rod` manages a bounded headless Chromium pool (`RenderDownloader`) with native C++ `--disable-blink-features=AutomationControlled`, isolated-world stealth DOM queries (`Page.createIsolatedWorld`), split browser/page Worker stealth (`Target.setAutoAttach`), per-attempt incognito `BrowserContext` isolation, WebRTC non-proxied UDP blocking, download denial, and same-origin-only sensitive header injection.

> [!WARNING]
> **Localhost SSRF Guard Proxy:** When `WithSafeDialer(...)` or `WithBlockPrivateIPs(true)` is configured, every `BrowserContext` routes all traffic through an in-process localhost guard proxy (`ProxyBypassList: "<-loopback>"`) backed by `anansi.SafeDialer`, preventing popups, iframes, Workers, WebSockets, and DNS rebinding from bypassing SSRF rules.

| Option | Default | Behavior |
| :--- | :--- | :--- |
| `WithPoolSize(n)` | `4` | Max concurrent incognito `BrowserContext` render slots across the pool |
| `WithMaxBrowsers(n)` | `1` | Max Chromium OS processes managed concurrently (capped by `PoolSize`) |
| `WithMaxUsesPerBrowser(n)` | `500` | Recycles each Chromium process after `n` renders (`0` disables recycling) |
| `WithControlURL` / `WithLightweightCDP` | `""` / `false` | Connects to remote CDP or lightweight CDP endpoints (e.g. Lightpanda / sidecar) |
| `WithSafeDialer` / `WithBlockPrivateIPs` | `nil` / `false` | Routes all browser traffic through the in-process localhost SSRF guard proxy |
| `WithAllowedHosts(hosts...)` | none | Restricts browser navigations and subresources to exact/wildcard allowed hosts |
| `WithWaitUntil(w)` | `WaitLoad` | Lifecycle event awaited after navigation (`WaitDOMContentLoaded`, `WaitLoad`, `WaitNetworkIdle`) |
| `WithRequestTimeout(d)` | `30s` | Per-attempt render timeout; CDP crash/detach cancels immediately with `ErrPageCrashed` |
| `WithDisableImages(bool)` | `false` | Blocks image subresources to reduce bandwidth and speed up SPA renders |
| `WithStealth(bool)` | `false` | Enables native C++ stealth, isolated-world DOM queries, and Worker stealth |
| `WithLocale` / `WithTimezone` | system / UA | Overrides `Emulation.setLocaleOverride`, `--lang`/`--accept-lang`, and timezone |
| `WithExecutablePath(path)` | auto-discover | Overrides Chromium binary discovery (prefers official desktop Chrome ahead of `chromium`) |

## `RenderSpec` & Ephemeral `StorageState`

Attach `extrod.WithRenderSpec(...)` and `extrod.WithStorageState(...)` to any `*anansi.Request` — both serialize cleanly through `WireEnvelope` across local and Redis Frontiers:

| `RenderSpec` Feature | Supported Options & Limits |
| :--- | :--- |
| **Post-navigation wait** | `WaitSelector`, `WaitSelectorTimeout` |
| **Sequential actions** | Up to `DefaultMaxRenderActions` (`32`): `ActionClick`, `ActionFill`, `ActionScroll`, `ActionWait`, `ActionEval` |
| **Bounded XHR/Fetch capture** | `CaptureXHRPatterns` (default `32` captures / `1 MiB` per body; hard cap `256` / `16 MiB`); read via `extrod.CapturedXHRs(resp)` |
| **Screenshots** | `CaptureScreenshot`, `ScreenshotFormat` (`"png"`/`"jpeg"`), `ScreenshotQuality`, `ScreenshotFullPage`; read via `extrod.Screenshot(resp)` |
| **Ephemeral `StorageState`** | Up to `512` cookies & `1,024` exact same-origin `LocalStorage` entries (`ErrStorageStateOriginMismatch` on mismatch); set `CaptureStorageState` and export via `extrod.ExportedStorageState(resp)` |

> [!NOTE]
> Whenever `WithStorageState` carries cookies or `LocalStorage` without an explicit `SessionIDMetaKey`, `ext/rod` stamps a deterministic `"rod-storage:<sha256[:32]>"` session ID so response caches never leak authenticated browser output across callers.

## Standalone Interactive Rendering

```go
package main

import (
	"context"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extrod "github.com/ShellMonster/anansi-spider/ext/rod"
)

func renderInteractivePage(ctx context.Context) ([]extrod.CapturedXHR, []byte, *extrod.StorageState, error) {
	renderDL := extrod.NewRenderDownloader(
		extrod.WithSafeDialer(anansi.NewSafeDialer()),
		extrod.WithPoolSize(4),
		extrod.WithDisableImages(true),
		extrod.WithWaitUntil(extrod.WaitDOMContentLoaded),
		extrod.WithRequestTimeout(20*time.Second),
	)
	defer renderDL.Close()

	req := anansi.NewRequest(
		"https://example.com/app",
		anansi.WithRender(true),
		extrod.WithRenderSpec(extrod.RenderSpec{
			WaitSelector:        "#product-list",
			WaitSelectorTimeout: 10 * time.Second,
			Actions: []extrod.RenderAction{
				{Type: extrod.ActionFill, Selector: "input[name=q]", Value: "anansi"},
				{Type: extrod.ActionClick, Selector: "button[type=submit]"},
				{Type: extrod.ActionScroll, ScrollY: 1200},
			},
			CaptureXHRPatterns:  []string{"/api/v1/items"},
			MaxXHRCaptures:      8,
			CaptureScreenshot:   true,
			ScreenshotFormat:    "png",
			CaptureStorageState: true,
		}),
		extrod.WithStorageState(extrod.StorageState{
			Origin:       "https://example.com",
			LocalStorage: map[string]string{"locale": "en-US"},
		}),
	)

	resp, err := renderDL.Download(ctx, &anansi.Attempt{Request: req})
	if err != nil {
		return nil, nil, nil, err
	}
	defer resp.Close()
	state, _ := extrod.ExportedStorageState(resp)
	return extrod.CapturedXHRs(resp), extrod.Screenshot(resp), state, nil
}
```

## Complete SPA Walkthrough

Mount `RenderDownloader` via `anansi.WithRenderDownloader(renderDL)` and set `anansi.WithRender(true)` only on JS-heavy requests (static routes keep using your fast HTTP/TLS downloader). This end-to-end spider:

1. Enforces `SafeDialer` SSRF rules across all Chromium navigations, popups, Workers, and WebSockets.
2. Logs in once on `login` and exports ephemeral `StorageState` (cookies + same-origin `localStorage`).
3. Forwards `extrod.WithStorageState(*state)` to the `feed` route, scrolls an infinite list, captures XHR JSON via `extrod.CapturedXHRs(resp)`, saves a full-page PNG via `extrod.Screenshot(resp)`, and emits columnar items.

<details class="anansi-fold">
<summary>Expand full runnable SPA spider (158 lines)</summary>

```go
package main

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"iter"
	"os"
	"path/filepath"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extrod "github.com/ShellMonster/anansi-spider/ext/rod"
)

type FeedPost struct {
	ID    string `anansi:"id,unique"`
	Title string `anansi:"title,update"`
}

func (FeedPost) TableName() string { return "feed_posts" }

type feedXHRPayload struct {
	Posts []struct {
		ID    string `json:"id"`
		Title string `json:"title"`
	} `json:"posts"`
}

type SPASpider struct {
	username      string
	password      string
	screenshotDir string
}

func (SPASpider) Name() string { return "spa-feed" }

func (s SPASpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	loginReq := anansi.NewRequest(
		"https://app.example.com/login",
		anansi.WithHandler("login"),
		anansi.WithRender(true),
		extrod.WithRenderSpec(extrod.RenderSpec{
			WaitSelector:        "form#login-form",
			WaitSelectorTimeout: 10 * time.Second,
			Actions: []extrod.RenderAction{
				{Type: extrod.ActionFill, Selector: "input[name=username]", Value: s.username},
				{Type: extrod.ActionFill, Selector: "input[name=password]", Value: s.password},
				{Type: extrod.ActionClick, Selector: "button[type=submit]"},
				{Type: extrod.ActionWait, Delay: 500 * time.Millisecond},
			},
			CaptureStorageState: true,
		}),
	)
	return anansi.SeedRequests(loginReq)
}

func (s SPASpider) Register(r *anansi.Router) {
	// Step 1: Export ephemeral login StorageState and forward it to the authenticated SPA feed
	r.Handle("login", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		state, ok := extrod.ExportedStorageState(resp)
		if !ok || state == nil {
			return errors.New("login succeeded without exported StorageState")
		}

		feedReq := anansi.NewRequest(
			"https://app.example.com/feed",
			anansi.WithHandler("feed"),
			anansi.WithRender(true),
			extrod.WithStorageState(*state),
			extrod.WithRenderSpec(extrod.RenderSpec{
				WaitSelector:        "[data-testid='feed-list']",
				WaitSelectorTimeout: 10 * time.Second,
				Actions: []extrod.RenderAction{
					{Type: extrod.ActionScroll, ScrollY: 1600},
					{Type: extrod.ActionWait, Delay: 400 * time.Millisecond},
					{Type: extrod.ActionScroll, ScrollY: 3200},
					{Type: extrod.ActionWait, Delay: 400 * time.Millisecond},
				},
				CaptureXHRPatterns: []string{"/api/v1/feed"},
				MaxXHRCaptures:     16,
				CaptureScreenshot:  true,
				ScreenshotFormat:   "png",
				ScreenshotFullPage: true,
			}),
		)
		return scope.EmitRequest(feedReq)
	})

	// Step 2: Parse intercepted XHR JSON payloads and persist full-page screenshot
	r.Handle("feed", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		if png := extrod.Screenshot(resp); len(png) > 0 && s.screenshotDir != "" {
			if err := os.WriteFile(filepath.Join(s.screenshotDir, "feed.png"), png, 0o600); err != nil {
				return err
			}
		}

		for _, xhr := range extrod.CapturedXHRs(resp) {
			if xhr.StatusCode != 200 || len(xhr.Body) == 0 {
				continue
			}
			var page feedXHRPayload
			if err := json.Unmarshal(xhr.Body, &page, anansi.JSONUnmarshalOptions()); err != nil {
				return err
			}
			for _, post := range page.Posts {
				if err := scope.EmitItem[FeedPost](FeedPost{
					ID:    post.ID,
					Title: post.Title,
				}); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func runSPASpider(ctx context.Context, outDir, screenshotDir string) error {
	safeDialer := anansi.NewSafeDialer(
		anansi.WithBlockPrivateHostSuffixes(true),
	)

	// SSRF guard proxy routes all Chromium traffic through safeDialer
	renderDL := extrod.NewRenderDownloader(
		extrod.WithSafeDialer(safeDialer),
		extrod.WithPoolSize(2),
		extrod.WithDisableImages(true),
		extrod.WithWaitUntil(extrod.WaitDOMContentLoaded),
		extrod.WithRequestTimeout(25*time.Second),
	)
	defer renderDL.Close()

	pipe := anansi.NewJSONLPipeline(outDir)
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		SPASpider{
			username:      os.Getenv("SPA_USER"),
			password:      os.Getenv("SPA_PASS"),
			screenshotDir: screenshotDir,
		},
		anansi.WithRenderDownloader(renderDL),
		anansi.WithConcurrency(2),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           2,
			Burst:          2,
			MaxConcurrency: 2,
		})),
		anansi.WithPipeline(pipe),
	)
	if err != nil {
		return err
	}
	defer eng.Close()

	return eng.Start(ctx)
}
```

</details>

## Next Steps

- [Anti-Bot, Sessions & TLS](anti-bot-sessions.md) — Handle WAF soft-blocks, sessions, and JA3/HTTP2 TLS impersonation
- [Selectors & Feeds](selector-parsing.md) — Parse rendered HTML with multi-charset CSS, XPath, JSON-LD, and Markdown
- [Examples & Cookbook](examples.md) — Run `examples/ext/rod_spa` against a local Chromium/Chrome binary
