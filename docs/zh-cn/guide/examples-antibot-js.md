# 反爬与动态页实战

**模块：** `anansi`、`ext/tls`、`ext/js`、`ext/rod` · **可运行示例：** [`softblock_ops` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/softblock_ops/main.go) · [`tls_fingerprint` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/tls_fingerprint/main.go) · [`rod_spa` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/rod_spa/main.go)

Anansi Spider 提倡按目标站点防护强度**逐级升级反爬手段**：优先使用解耦的代理池/账号池/会话池，其次启用 Chrome 150 TLS/HTTP2 指纹与软封禁退避，遇到 SSR 内联状态或 JS 签名时优先使用零 CGO 的 `ext/js` 沙箱，仅在必须执行完整 DOM 交互时才动用无头 Chromium（`ext/rod`）。

## 1. 代理池、账号池与会话池协同

`ProxyPool` 与 `RateLimiter` 保持彻底解耦（ADR-04）：`EgressPlanner` 通过 Power-of-K 策略联合调度代理与限速规则，`AccountPool` 管理独占登录态租约，`SessionPool` 负责隔离 Cookie 与粘性浏览器画像：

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

## 2. Chrome 150 TLS/HTTP2 与软封禁退避

组合 `ext/tls`（`ProfileChrome150` + HTTP/2 + `SafeDialer`）、`IdentityMiddleware` 与 `AntiBotClassifierMiddleware`。开启 `WithAntiBotDefer(true)`（或在自定义 `SoftBlock` 中使用 `WithSoftBlockDefer(true)`）后，命中验证码或风控拦截的请求会通过 `NackDefer` 延迟重排而不消耗重试次数（不变量 3）：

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
	// 注意：exttls.WithEnableHTTP3(true) 与 WithSafeDialer / WithBlockPrivateIPs 互斥
	// （QUIC UDP 拨号会绕过 SafeDialer，因此 ext/tls 会 fail-closed 返回 exttls.ErrInvalidConfig）。
	// 生产默认保留 WithSafeDialer 以确保 SSRF 防护下的 TLS/HTTP2 指纹抓取。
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

// 在业务解析函数中手动标记软封禁，保留 Lease.Failures 失败预算（不变量 3）。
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

## 3. 纯 Go JS 沙箱提取状态与签名（`ext/js`）

在决定启动浏览器之前，先检查目标页面是否将首屏数据内联在 `window.__INITIAL_STATE__` 中，或仅需执行一段纯 JS 签名函数。`ext/js` 基于 `grafana/sobek` 实现纯 Go 零 CGO 沙箱，内存占用 `< 10 MiB`，每次调用均在独立新运行时中隔离执行：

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

	// 1. 直接将 SSR 内联状态提取为强类型 Go 结构体。
	state, err := extjs.ExtractGlobal[pageState](ctx, sb, inlineScript, "window.__INITIAL_STATE__")
	if err != nil {
		return pageState{}, "", err
	}

	// 2. 在同一有界沙箱中执行纯 JS 请求签名逻辑。
	signerJS := `var signer = { sign(id, ts) { return id + ":" + ((ts * 31) ^ 0x5a5a); } };`
	rawSig, err := sb.Call(ctx, signerJS, "signer.sign", state.ItemID, ts)
	if err != nil {
		return pageState{}, "", err
	}
	return state, fmt.Sprint(rawSig), nil
}
```

> [!TIP]
> `ext/js` 默认开启 `WithSafeBrowserStubs(true)`（内置 `window = self = globalThis`），因此常见给 `window.__INITIAL_STATE__` 或 `window.__NUXT__` 赋值的 SSR 脚本无需启动浏览器即可直接求值提取。

## 4. 无头 Chromium 隐身渲染与 XHR 抓包

对于必须完整渲染的 SPA 动态页面，挂载开启 `WithStealth(true)` 与 `WithSafeDialer(...)` 的 `ext/rod.RenderDownloader`（自动通过进程内 SSRF 守卫代理隔离全部流量），并通过可序列化的 `RenderSpec` 声明滚动、点击与 XHR JSON 抓包规则：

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

## 反爬能力分层选型

| 防护层级 | 模块与核心 API | 资源开销 | 适用场景 |
| :--- | :--- | :--- | :--- |
| **池化与冷却退避** | `ProxyPool`、`AccountPool`、`SessionPool`、`HostBreaker` | 极低（纯 Go） | IP/账号频控、多账号轮换与会话粘性隔离 |
| **TLS/HTTP2 与软封禁** | `ext/tls`（`ProfileChrome150`）+ `AntiBotClassifierMiddleware` | 低（`~20 MiB`） | JA3/JA4/HTTP2 指纹校验、WAF 403/429 拦截 |
| **纯 Go JS 沙箱** | `ext/js`（`ExtractGlobal`、`Call`） | 极低（`< 10 MiB`，零 CGO） | SSR 注水 JSON 提取、纯 JS 签名与参数加密 |
| **隐身无头 Chromium** | `ext/rod`（`WithStealth`、`RenderSpec`、`CapturedXHRs`） | 高（Chromium 进程池） | 完整 DOM/WebGL 校验、SPA 交互点击与 XHR 抓包 |

## 下一步

- [反爬、会话与 TLS 指纹](anti-bot-sessions.md) — 浏览全部内置浏览器画像、自定义 TLS 指纹与 `HostBreaker` 调优
- [JS 沙箱与无头浏览器](browser-rod.md) — 深入了解三层 JS 执行体系、轻量 CDP 与 `StorageState` 登录态复用
- [分布式与续爬实战](examples-distributed.md) — 将采集任务扩展至断点续爬、纯 MySQL 集群与 Redis 集群
