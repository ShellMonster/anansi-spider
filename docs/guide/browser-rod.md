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
