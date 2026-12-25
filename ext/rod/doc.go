// Package rod provides a production-grade headless Chromium anansi.Downloader
// powered by github.com/go-rod/rod.
//
// RenderDownloader reuses a bounded pool of managed Chromium processes while
// isolating every Download attempt in its own fresh incognito BrowserContext so
// cookies, storage, headers, and per-attempt proxies never leak across
// concurrent or sequential requests.
//
// Stealth mode relies on Chromium's native C++ AutomationControlled flag,
// realistic headless window geometry, coherent Emulation.setUserAgentOverride
// metadata, and Page.createIsolatedWorld for internal DOM extraction and
// polling rather than fragile JavaScript prototype over-patching.
//
// Remote lightweight CDP backends (such as Lightpanda) can be connected via
// WithControlURL and WithLightweightCDP(true), gracefully degrading optional
// Chromium-only CDP domains while keeping core navigation and strict security
// boundaries (SafeDialer, AllowedHosts) non-negotiable.
package rod
