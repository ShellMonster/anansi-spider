# Anti-Bot, TLS & Browser

**Modules:** `anansi`, `ext/tls`, `ext/js`, `ext/rod` · **Runnable Demos:** [`softblock_ops` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/softblock_ops/main.go) · [`tls_fingerprint` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/tls_fingerprint/main.go) · [`rod_spa` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/rod_spa/main.go)

Anansi Spider lets you escalate anti-bot countermeasures step by step — starting from decoupled proxy/account/session pools, moving to Chrome 150 TLS/HTTP2 impersonation and soft-block deferral, extracting SSR state or JS signatures in a zero-CGO pure-Go sandbox (`ext/js`), and reserving headless Chromium (`ext/rod`) strictly for full SPA rendering.

## 1. Proxy, Account & Session Pools

`ProxyPool` and `RateLimiter` stay strictly decoupled (ADR-04): `EgressPlanner` coordinates Power-of-K proxy selection with per-egress and per-account rate rules, while `AccountPool` manages exclusive credential leases and `SessionPool` isolates cookies and sticky browser identities:

```go
package main

import (
	"net/http"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func newEgressEngine() (*anansi.Engine, func()) {
	proxies := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
		{ID: "p1", URL: "http://user:pass@10.0.0.11:8080"},
		{ID: "p2", URL: "http://user:pass@10.0.0.12:8080"},
	})
	accounts := anansi.NewMemoryAccountPool([]anansi.Account{
		{
			ID:           "acct-1",
			Headers:      http.Header{"Authorization": {"Bearer token-1"}},
			MaxDailyUses: 2000,
			UseInterval:  500 * time.Millisecond,
		},
		{
			ID:           "acct-2",
			Headers:      http.Header{"Authorization": {"Bearer token-2"}},
			MaxDailyUses: 2000,
			UseInterval:  500 * time.Millisecond,
		},
	})
	policy := anansi.NewPolicyRegistry().
		DefaultRule(anansi.RateRule{Rate: 10, Burst: 3, MaxConcurrency: 4}).
		EgressDomainRule(anansi.RateRule{Rate: 2, Burst: 1, MaxConcurrency: 2}).
		AccountDomainRule(anansi.RateRule{Rate: 1, Burst: 1, MaxConcurrency: 1})

	limiter := anansi.NewMemoryRateLimiter()
	planner := anansi.NewEgressPlanner(
		policy,
		limiter,
		anansi.WithPlannerProxyPool(proxies),
		anansi.WithChoiceK(2),
	)
	sessions := anansi.NewSessionPool(
		anansi.WithSessionMaxUses(100),
		anansi.WithSessionMaxErrors(3),
	)

	eng := anansi.NewEngine(
		anansi.WithConcurrency(8),
		anansi.WithEgressPlanner(planner),
		anansi.WithAccountPool(accounts),
		anansi.WithSessionPool(sessions),
	)
	cleanup := func() {
		_ = eng.Close()
		_ = sessions.Close()
		_ = accounts.Close()
		_ = proxies.Close()
		_ = limiter.Close()
	}
	return eng, cleanup
}
```

## 2. Chrome 150 TLS/HTTP2 & Soft-Block

Combine `ext/tls` (`ProfileChrome150` + HTTP/2 + `SafeDialer`) with `IdentityMiddleware` and `AntiBotClassifierMiddleware`. Enabling `WithAntiBotDefer(true)` (or `WithSoftBlockDefer(true)` on custom `SoftBlock` errors) defers throttled leases via `NackDefer` so WAF challenges preserve your retry budget (Invariant 3):

```go
package main

import (
	"context"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	exttls "github.com/ShellMonster/anansi-spider/ext/tls"
)

func newStealthTLSEngine() (*anansi.Engine, func(), error) {
	sd := anansi.NewSafeDialer()
	// Note: exttls.WithEnableHTTP3(true) is mutually exclusive with WithSafeDialer /
	// WithBlockPrivateIPs because QUIC UDP dials bypass SafeDialer (ext/tls fails closed
	// with exttls.ErrInvalidConfig). Keep WithSafeDialer for SSRF-safe TLS/HTTP2.
	tlsDL := exttls.NewDownloader(
		exttls.WithProfile(exttls.ProfileChrome150),
		exttls.WithSafeDialer(sd),
		exttls.WithRequestTimeout(15*time.Second),
	)
	if err := tlsDL.Err(); err != nil {
		_ = tlsDL.Close()
		return nil, nil, err
	}
	sessions := anansi.NewSessionPool(anansi.WithSessionEvictors(tlsDL))
	picker := anansi.NewProfilePicker()

	eng := anansi.NewEngine(
		anansi.WithDownloader(tlsDL),
		anansi.WithSessionPool(sessions),
		anansi.WithMiddleware(
			anansi.IdentityMiddleware(picker),
			anansi.AntiBotClassifierMiddleware(
				anansi.WithAntiBotDefer(true),
				anansi.WithAntiBotCooldown(30*time.Second),
				anansi.WithAntiBotRetireSession(true),
			),
		),
	)
	cleanup := func() {
		_ = eng.Close()
		_ = sessions.Close()
		_ = tlsDL.Close()
	}
	return eng, cleanup, nil
}

// Custom handler-level soft-block signal preserving Lease.Failures (Invariant 3).
func classifyCustomCaptcha(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
	if strings.Contains(string(resp.Body), "verify-human-challenge") {
		return anansi.SoftBlock(
			"custom_captcha",
			anansi.WithSoftBlockDefer(true),
			anansi.WithSoftBlockCooldown(45*time.Second),
			anansi.WithSoftBlockRetireSession(true),
		)
	}
	return nil
}
```

## 3. Pure-Go JS Sandbox (`ext/js`)

Before launching Chromium, check whether the page embeds SSR JSON (`window.__INITIAL_STATE__`) or computes a pure-JS request signature. `ext/js` runs `grafana/sobek` in pure Go with zero CGO, `< 10 MiB` RAM, and a fresh isolated runtime per call:

```go
package main

import (
	"context"
	"fmt"
	"time"

	extjs "github.com/ShellMonster/anansi-spider/ext/js"
)

type pageState struct {
	ItemID string `json:"item_id"`
	Title  string `json:"title"`
	Price  int    `json:"price"`
}

func extractSSRAndSign(ctx context.Context, inlineScript string, ts int64) (pageState, string, error) {
	sb, err := extjs.New(
		extjs.WithTimeout(300*time.Millisecond),
		extjs.WithMaxCallStack(128),
		extjs.WithMaxScriptBytes(512<<10),
		extjs.WithMaxOutputBytes(1<<20),
	)
	if err != nil {
		return pageState{}, "", err
	}
	defer sb.Close()

	// 1. Extract SSR hydration state directly into a typed Go struct.
	state, err := extjs.ExtractGlobal[pageState](ctx, sb, inlineScript, "window.__INITIAL_STATE__")
	if err != nil {
		return pageState{}, "", err
	}

	// 2. Execute a pure-JS request signer inside the same bounded sandbox.
	signerJS := `var signer = { sign(id, ts) { return id + ":" + ((ts * 31) ^ 0x5a5a); } };`
	rawSig, err := sb.Call(ctx, signerJS, "signer.sign", state.ItemID, ts)
	if err != nil {
		return pageState{}, "", err
	}
	return state, fmt.Sprint(rawSig), nil
}
```

> [!TIP]
> `ext/js` enables `WithSafeBrowserStubs(true)` by default (`window = self = globalThis`), so inline `<script>` snippets assigning `window.__INITIAL_STATE__` or `window.__NUXT__` execute cleanly without DOM overhead.

## 4. Stealth Chromium & XHR Capture

When a SPA genuinely requires browser execution, attach `ext/rod.RenderDownloader` with `WithStealth(true)` and `WithSafeDialer(...)` (which routes every browser context through an in-process localhost SSRF guard proxy). Declare post-load interactions and XHR JSON capture patterns via `RenderSpec` so everything stays WireEnvelope-serializable across distributed workers:

```go
package main

import (
	"context"
	"encoding/json/v2"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extrod "github.com/ShellMonster/anansi-spider/ext/rod"
)

type spaFeed struct {
	Items []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"items"`
}

func newStealthRodRequest(targetURL string) (*extrod.RenderDownloader, *anansi.Request) {
	rd := extrod.NewRenderDownloader(
		extrod.WithStealth(true),
		extrod.WithSafeDialer(anansi.NewSafeDialer()),
		extrod.WithPoolSize(4),
		extrod.WithDisableImages(true),
		extrod.WithWaitUntil(extrod.WaitNetworkIdle),
		extrod.WithRequestTimeout(25*time.Second),
	)

	req := anansi.NewRequest(
		targetURL,
		anansi.WithHandler("spa"),
		extrod.WithRenderSpec(extrod.RenderSpec{
			WaitSelector: ".product-grid",
			Actions: []extrod.RenderAction{
				{Type: extrod.ActionScroll, ScrollY: 1200},
				{Type: extrod.ActionClick, Selector: "button.load-more"},
				{Type: extrod.ActionWait, Delay: 400 * time.Millisecond},
			},
			CaptureXHRPatterns: []string{"/api/v1/products"},
			MaxXHRCaptures:     10,
		}),
	)
	return rd, req
}

func parseCapturedXHR(_ context.Context, resp *anansi.Response) ([]spaFeed, error) {
	var feeds []spaFeed
	for _, xhr := range extrod.CapturedXHRs(resp) {
		if xhr.StatusCode != 200 {
			continue
		}
		var f spaFeed
		if err := json.Unmarshal(xhr.Body, &f, anansi.JSONUnmarshalOptions()); err != nil {
			return nil, err
		}
		feeds = append(feeds, f)
	}
	return feeds, nil
}
```

## Escalation Matrix

| Defense Layer | Module / API | Cost & Footprint | When to Enable |
| :--- | :--- | :--- | :--- |
| **Pools & Cooldowns** | `ProxyPool`, `AccountPool`, `SessionPool`, `HostBreaker` | Negligible (pure Go) | IP/account rate limits, login rotation, session stickiness |
| **TLS / HTTP2 & Soft-Block** | `ext/tls` (`ProfileChrome150`) + `AntiBotClassifierMiddleware` | Low (`~20 MiB`) | JA3/JA4/HTTP2 fingerprinting, WAF 403/429 challenges |
| **Pure-Go JS Sandbox** | `ext/js` (`ExtractGlobal`, `Call`) | Very low (`< 10 MiB`, zero CGO) | SSR hydration JSON, inline token/signature algorithms |
| **Stealth Chromium** | `ext/rod` (`WithStealth`, `RenderSpec`, `CapturedXHRs`) | High (Chromium process pool) | Full DOM/WebGL challenges, interactive SPA & XHR capture |

## Next Steps

- [Anti-Bot, Sessions & TLS](anti-bot-sessions.md) — Full profile list, custom TLS fingerprints, and `HostBreaker` tuning
- [JS Sandbox & Browser](browser-rod.md) — Deep dive into 3-tier JS execution, Lightpanda CDP, and `StorageState` reuse
- [Distributed & Resumable](examples-distributed.md) — Scale crawls across checkpoints, MySQL, and Redis clusters
