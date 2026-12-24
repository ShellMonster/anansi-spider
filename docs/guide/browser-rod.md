# Headless Browser (`ext/rod`)

When JavaScript rendering, DOM interaction, or XHR interception is required, `ext/rod` provides a pooled headless Chromium `RenderDownloader` that preserves Anansi Spider's security, isolation, and distributed `WireEnvelope` guarantees.

## Architecture & Isolation Guarantees

- **Bounded Chromium process pool**: Reuses a bounded pool of headless Chromium processes (`WithPoolSize`, `WithMaxBrowsers`, `WithMaxUsesPerBrowser`) and tears down the entire OS process group on `Close()` so no orphan Chromium processes survive.
- **Fresh per-attempt incognito `BrowserContext`**: Every `Download` allocates a fresh incognito `BrowserContext` + `Page` and disposes it immediately afterward — zero cross-request cookie, localStorage, header, or proxy leakage.
- **Localhost SSRF guard proxy (`ProxyBypassList: "<-loopback>"`)**: When `WithSafeDialer(...)` or `WithBlockPrivateIPs(true)` is configured, each `BrowserContext` routes **all** browser traffic through an in-process localhost guard proxy backed by `anansi.SafeDialer` (disabling non-proxied WebRTC UDP and preserving popup blocking). Popups, iframes, Service Workers, WebSockets, and DNS rebinding cannot bypass SSRF rules.
- **Same-origin sensitive header isolation**: Auth/session headers (including custom `Account.Headers` identified via `anansi.AccountHeaderKeys` + `anansi.IsSensitiveAuthHeader`) are never sent page-wide via `Network.setExtraHTTPHeaders`; they are injected strictly on same-origin requests (`anansi.CanonicalOrigin`).
- **Download denial & tab-crash fast-fail**: File downloads are denied via CDP `Browser.setDownloadBehavior(deny)`. CDP crash/detach events (`Inspector.targetCrashed`, `Target.targetCrashed`, `Target.detachedFromTarget`) cancel in-flight navigation immediately and return `extrod.ErrPageCrashed` instead of hanging until timeout.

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

## Example: Rendering in `Engine` or Standalone

Wire `ext/rod` into `Engine` with `anansi.WithRenderDownloader(renderDL)` and mark individual requests with `anansi.WithRender(true)` (or call `renderDL.Download` directly):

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

Concurrency slots (`RateLimiter.AcquireSlot`) wrap `RenderDownloader.Download` cleanly (Invariant 1). For static HTML/JSON pages, leave `Render: false` so `Engine` routes them to your fast HTTP/TLS downloader while reserving Chromium strictly for JS-heavy routes.
