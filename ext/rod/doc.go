// Package rod provides a production-grade headless Chromium anansi.Downloader
// powered by github.com/go-rod/rod.
//
// RenderDownloader reuses a bounded pool of managed Chromium processes while
// isolating every Download attempt in its own fresh incognito BrowserContext so
// cookies, storage, headers, and per-attempt proxies never leak across
// concurrent or sequential requests.
package rod
