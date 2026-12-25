# JS Execution & Headless Browser (`ext/js`, `ext/rod`)

Anansi Spider uses a **3-tier JavaScript execution model** so you only pay the memory and latency cost a target actually requires — while keeping strict security, isolation, and distributed `WireEnvelope` guarantees across every tier.

| Tier | Module / Mode | Best For | Footprint & Tradeoffs |
| :--- | :--- | :--- | :--- |
| **Tier 1** | [`ext/js`](https://github.com/ShellMonster/anansi-spider/tree/main/ext/js) (pure-Go `grafana/sobek`) | SSR `window.__INITIAL_STATE__` / `__NUXT__` extraction, inline script decoding, pure-JS token/signature functions | Zero CGO, `< 10 MiB` RAM, sub-ms startup; no DOM/network/CSS layout |
| **Tier 2** | `ext/rod` + `WithControlURL` + `WithLightweightCDP(true)` | Lightweight CDP engines (e.g. Lightpanda CDP) for fast JS rendering without full Chromium weight | Fast remote CDP; optional Chromium-only domains degrade gracefully (`-32601`), security boundaries stay fail-closed |
| **Tier 3** | `ext/rod` Stealth Chromium & Sidecar Pattern | Full DOM/WebGL/SPA interaction, `RenderSpec` actions, XHR capture, screenshots, or external patched-browser sidecars | Full headless Chromium process pool (`RenderDownloader`), native C++ stealth, isolated-world DOM queries, split Worker stealth |

## Tier 1 — Pure-Go Sandboxed JS (`ext/js`)

`github.com/ShellMonster/anansi-spider/ext/js` wraps `github.com/grafana/sobek` in a pure-Go, zero-CGO sandbox (`*js.Sandbox`):

- **Fresh isolated VM per call**: Every `Eval`, `EvalJSONBytes`, `Call`, or `ExtractGlobalJSON` executes in a brand-new `sobek.Runtime` with zero cross-page state or prototype-pollution leakage and no OS, filesystem, network, or DOM APIs.
- **Hard resource & security bounds**: Configure via `js.New(opts...)`:
  - `js.WithTimeout(d)` — hard wall-clock interrupt watchdog (default `500ms`), also honoring `ctx.Done()`.
  - `js.WithMaxCallStack(depth)` — max JS call stack depth (default `256`).
  - `js.WithMaxScriptBytes(n)` — max input script length (default `1 MiB`).
  - `js.WithMaxOutputBytes(n)` — max exported/serialized output bytes (default `2 MiB`).
  - `js.WithGlobals(map[string]any)` — defensively cloned read-only globals injected per execution.
  - `js.WithSafeBrowserStubs(bool)` — exposes only `window = self = globalThis` (default `true`) so SSR scripts assigning `window.__INITIAL_STATE__` run without `ReferenceError`.
- **Typed helpers**: `js.EvalJSON[T]`, `js.ExtractGlobal[T]`, `js.ExtractFirstGlobal[T]` (scans inline `<script>` slices skipping unrelated scripts), `Sandbox.ExtractGlobalJSON`, `Sandbox.ExtractFirstGlobalJSON`, and `Sandbox.Call(ctx, script, fnName, args...)` (supports dotted paths like `"signer.sign"`).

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

	// 1. Extract SSR state (e.g. window.__INITIAL_STATE__) safely as JSON
	raw, err := sb.ExtractGlobalJSON(ctx, inlineScript, "window.__INITIAL_STATE__")
	if err != nil {
		return err
	}
	state, err := extjs.ExtractGlobal[initialState](ctx, sb, inlineScript, "window.__INITIAL_STATE__")
	if err != nil {
		return err
	}

	// 2. Evaluate a pure-JS token signer via Call and decode structured output via EvalJSON
	signerScript := `const signer = { sign(id, ts) { return id + ":" + (ts ^ 0x5a5a); } };`
	token, err := sb.Call(ctx, signerScript, "signer.sign", state.UserID, int64(1700000000))
	if err != nil {
		return err
	}
	meta, err := extjs.EvalJSON[map[string]int](ctx, sb, `({ ok: 1, count: 3 })`)
	if err != nil {
		return err
	}
	fmt.Printf("raw=%dB user=%s token=%v count=%d\n", len(raw), state.UserID, token, meta["count"])
	return nil
}
```

## Tier 2 — Lightweight CDP Endpoints (`ext/rod` `WithLightweightCDP`)

Connect `ext/rod` to lightweight CDP servers (such as Lightpanda CDP) via `extrod.WithControlURL(wsURL)` + `extrod.WithLightweightCDP(true)`:

- **Graceful `-32601` degradation**: Optional Chromium-only enhancement domains (`Browser.setDownloadBehavior`, `Inspector.enable`, `Emulation.*`, `Page.addScriptToEvaluateOnNewDocument`, `Page.setLifecycleEventsEnabled`, `Page.createIsolatedWorld`, `Target.setAutoAttach`) degrade cleanly when the backend returns method-not-found (`-32601`).
- **Sibling-tab safety**: If `Target.createBrowserContext` is unsupported and falls back to the shared default context (`contextID == ""`), unexpected-popup closure is strictly gated on `OpenerID == s.targetID` so concurrent sibling tabs never terminate one another.
- **Auth, cookie & security fail-closed semantics**: Core security boundaries (`SafeDialer`, `AllowedHosts`, `Fetch` interception) **never** weaken under `WithLightweightCDP(true)`. Moreover, falling back from `Target.createBrowserContext` to the shared default context is **refused (fail-closed)** whenever `SafeDialer`, `Proxy`, `Cookies`, `StorageState`, or `SameOriginHeaders` are active — ensuring credentials, cookies, and proxy settings never leak across tabs.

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

## Tier 3 — Stealth Chromium Architecture & Isolation (`ext/rod`)

When full Chromium rendering, DOM interaction, or anti-bot stealth is required, `ext/rod` provides a pooled headless Chromium `RenderDownloader`:

- **Bounded Chromium process pool & macOS discovery priority**: Reuses a bounded pool (`WithPoolSize`, `WithMaxBrowsers`, `WithMaxUsesPerBrowser`) and tears down the entire OS process group on `Close()`. Auto-discovery prefers official desktop Chrome (`google-chrome`, `google-chrome-stable`, `chrome`, and on macOS `/Applications/Google Chrome.app` and `~/Applications/Google Chrome.app`) ahead of stripped `chromium`/`chromium-browser` binaries for real-world codec/PDF/brand parity (override with `WithExecutablePath`).
- **Native C++ stealth & coherent `Emulation.setUserAgentOverride`**: Uses Chromium's `--disable-blink-features=AutomationControlled` flag (native `navigator.webdriver === false` with `[native code]` in Window and Workers, avoiding fragile JS prototype over-patching), strips `HeadlessChrome/` -> `Chrome/`, enriches reduced UA versions from `Browser.getVersion`, computes coherent `UserAgentMetadata` + `Platform`, and formats `AcceptLanguage` via `anansi.ParseAcceptLanguageTags` (bare comma-separated BCP-47 tags without `;q=` weights). Synchronizes `Emulation.setLocaleOverride` (from `WithLocale` or the first valid `Accept-Language` tag) plus process `--lang` / `--accept-lang` / `--user-agent` flags.
- **Isolated-world stealth DOM queries (`Page.createIsolatedWorld`)**: Internal DOM extraction (`HTML`, `WaitSelector`, and `ActionClick`/`ActionFill`/`ActionScroll` geometry lookups) runs inside a lazily cached isolated world (`"anansi_isolated"`) invisible to page-world monkey-patches; `ActionEval` runs in the page main world so user scripts can inspect application globals. Stealth clicks also apply small coordinate jitter and press-hold timing.
- **Split browser + page Worker stealth**: Enables `Target.setAutoAttach(WaitForDebuggerOnStart: true)` at the browser level for `shared_worker` / `service_worker` and at the page level for `worker` (`DedicatedWorker`) — applying `Emulation.setUserAgentOverride` and `Emulation.setLocaleOverride` before resuming via `Runtime.runIfWaitingForDebugger` without double-pausing.
- **Fresh per-attempt incognito `BrowserContext` & WebRTC UDP blocking**: Every `Download` creates and disposes a fresh incognito `BrowserContext` + `Page` (zero cross-request leakage) and automatically passes `--force-webrtc-ip-handling-policy=disable_non_proxied_udp` + `--enforce-webrtc-ip-permission-check` whenever `SafeDialer`, `BlockPrivateIPs`, `Stealth`, or `Proxy` is set.
- **Localhost SSRF guard proxy (`ProxyBypassList: "<-loopback>"`)**: When `WithSafeDialer(...)` or `WithBlockPrivateIPs(true)` is configured, each `BrowserContext` routes **all** browser traffic through an in-process localhost guard proxy backed by `anansi.SafeDialer` so popups, iframes, Workers, WebSockets, and DNS rebinding cannot bypass SSRF rules.
- **Same-origin sensitive header isolation, download denial & crash fast-fail**: Auth/session headers (including `Account.Headers` via `anansi.AccountHeaderKeys` + `anansi.IsSensitiveAuthHeader`) are injected strictly same-origin (`anansi.CanonicalOrigin`) and never via page-wide `Network.setExtraHTTPHeaders`. File downloads are denied (`Browser.setDownloadBehavior(deny)`), and CDP crash/detach events cancel navigation immediately with `extrod.ErrPageCrashed`.
- **Optional External Sidecar Pattern (Camoufox / Patched Browsers)**: Connect any remote CDP-compatible browser server via `extrod.WithControlURL("ws://...")`, or wrap a non-CDP patched browser (such as a Firefox/Camoufox HTTP service) in a small custom `anansi.Downloader` and mount it via `anansi.WithRenderDownloader(...)` or `anansi.NewFallbackDownloader(...)`.

## Declarative `RenderSpec` & Ephemeral `StorageState`

Attach `extrod.WithRenderSpec(...)` and `extrod.WithStorageState(...)` directly to any `*anansi.Request`. Both live in `Request.RawMeta` (`RenderSpecMetaKey` / `StorageStateMetaKey`) and serialize cleanly through `WireEnvelope` — working identically across local and distributed Redis Frontiers.

| `RenderSpec` Feature | Supported Options & Limits |
| :--- | :--- |
| **Post-navigation wait** | `WaitSelector`, `WaitSelectorTimeout` |
| **Sequential actions** | Up to `DefaultMaxRenderActions` (`32`): `ActionClick`, `ActionFill`, `ActionScroll`, `ActionWait`, `ActionEval` |
| **Bounded XHR/Fetch capture** | `CaptureXHRPatterns` (default `32` captures / `1 MiB` per body; hard cap `256` / `16 MiB`); read via `extrod.CapturedXHRs(resp)` |
| **Screenshots** | `CaptureScreenshot`, `ScreenshotFormat` (`"png"`/`"jpeg"`), `ScreenshotQuality`, `ScreenshotFullPage`; read via `extrod.Screenshot(resp)` |
| **Ephemeral `StorageState`** | Import up to `512` cookies & `1,024` exact same-origin `LocalStorage` entries (`ErrStorageStateOriginMismatch` on mismatch); export via `CaptureStorageState: true` + `extrod.ExportedStorageState(resp)` |

> **Automatic cache isolation**: Whenever `WithStorageState` carries cookies or `LocalStorage` and no explicit `SessionIDMetaKey` is set, it stamps a deterministic `"rod-storage:<sha256[:32]>"` session ID so response caches never serve authenticated browser output to other callers.

## Example: Standalone Interactive Rendering

Call `renderDL.Download` directly when you only need a single rendered page with actions, XHR capture, screenshots, and exported `StorageState`:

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
				{Type: extrod.ActionWait, Delay: 300 * time.Millisecond},
				{Type: extrod.ActionEval, Script: "window.__ready = true"},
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

	xhrs := extrod.CapturedXHRs(resp)
	png := extrod.Screenshot(resp)
	state, _ := extrod.ExportedStorageState(resp)
	return xhrs, png, state, nil
}
```

## Complete SPA Walkthrough: Login `StorageState` Reuse, Infinite Scroll, XHR Capture & SSRF Guard

In production `Engine` crawls, mount `RenderDownloader` with `anansi.WithRenderDownloader(renderDL)` and mark only JS-heavy requests with `anansi.WithRender(true)` (static HTML/JSON routes continue using your fast HTTP/TLS downloader). This end-to-end spider:

1. Protects every browser navigation, popup, WebSocket, and subresource via `anansi.NewSafeDialer(anansi.WithBlockPrivateHostSuffixes(true))` through `ext/rod`'s localhost SSRF guard proxy.
2. Logs in once on the `login` route and exports ephemeral `StorageState` (cookies + same-origin `localStorage`).
3. Emits an authenticated `feed` child request carrying `extrod.WithStorageState(*state)` (WireEnvelope-serializable across workers), scrolls an infinite feed, intercepts paginated XHR JSON via `extrod.CapturedXHRs(resp)`, saves a full-page PNG screenshot via `extrod.Screenshot(resp)`, and emits columnar items:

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

Concurrency slots (`RateLimiter.AcquireSlot`) wrap `RenderDownloader.Download` cleanly (Invariant 1). For static HTML/JSON pages, leave `Render: false` so `Engine` routes them to your fast HTTP/TLS downloader while reserving Chromium strictly for JS-heavy routes.
