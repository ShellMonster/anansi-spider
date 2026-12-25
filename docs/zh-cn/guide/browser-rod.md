# JS 执行与无头浏览器（`ext/js`、`ext/rod`）

Anansi Spider 采用**三层 JavaScript 执行模型**，按目标站点复杂度选择最轻量的运行时，同时在每一层严格保持安全边界、隔离语义与分布式 `WireEnvelope` 序列化能力。

| 层级 | 模块 / 模式 | 适用场景 | 开销与权衡 |
| :--- | :--- | :--- | :--- |
| **第一层** | [`ext/js`](https://github.com/ShellMonster/anansi-spider/tree/main/ext/js)（纯 Go `grafana/sobek`） | SSR `window.__INITIAL_STATE__` / `__NUXT__` 提取、内联脚本解码、纯 JS 令牌/签名计算 | 零 CGO、`< 10 MiB` 内存、亚毫秒启动；不含 DOM/网络/CSS 布局 |
| **第二层** | `ext/rod` + `WithControlURL` + `WithLightweightCDP(true)` | 轻量级 CDP 引擎（如 Lightpanda CDP）快速 JS 渲染，避免完整 Chromium 进程开销 | 远程轻量 CDP；Chromium 专属可选域按 `-32601` 优雅降级，安全边界故障拒绝 |
| **第三层** | `ext/rod` 隐身 Chromium 与 Sidecar 模式 | 完整 DOM/WebGL/SPA 交互、`RenderSpec` 动作、XHR 捕获、截图或外部魔改浏览器 Sidecar | 完整无头 Chromium 进程池（`RenderDownloader`）、原生 C++ 隐身、隔离世界 DOM 查询、分层 Worker 隐身 |

## 第一层 —— 纯 Go 沙箱 JS（`ext/js`）

`github.com/ShellMonster/anansi-spider/ext/js` 基于 `github.com/grafana/sobek` 提供纯 Go、零 CGO 的有界沙箱（`*js.Sandbox`）：

- **每次调用全新隔离 VM**：每次 `Eval`、`EvalJSONBytes`、`Call` 或 `ExtractGlobalJSON` 都在全新 `sobek.Runtime` 中运行，彻底杜绝跨页面状态或原型链污染泄漏，且默认不暴露任何 OS、文件系统、网络或 DOM API。
- **严格资源与安全边界**：通过 `js.New(opts...)` 配置：
  - `js.WithTimeout(d)` — 硬性墙钟超时中断看门狗（默认 `500ms`），同时响应 `ctx.Done()`。
  - `js.WithMaxCallStack(depth)` — 最大 JS 调用栈深度（默认 `256`）。
  - `js.WithMaxScriptBytes(n)` — 最大输入脚本字节数（默认 `1 MiB`）。
  - `js.WithMaxOutputBytes(n)` — 最大导出/序列化输出字节数（默认 `2 MiB`）。
  - `js.WithGlobals(map[string]any)` — 每次执行注入防御性深拷贝的只读全局变量。
  - `js.WithSafeBrowserStubs(bool)` — 仅暴露无害别名 `window = self = globalThis`（默认 `true`），使赋值 `window.__INITIAL_STATE__` 的 SSR 脚本不报 `ReferenceError`。
- **强类型辅助方法**：`js.EvalJSON[T]`、`js.ExtractGlobal[T]`、`js.ExtractFirstGlobal[T]`（顺序扫描内联 `<script>` 切片并跳过无关脚本）、`Sandbox.ExtractGlobalJSON`、`Sandbox.ExtractFirstGlobalJSON` 以及 `Sandbox.Call(ctx, script, fnName, args...)`（支持 `"signer.sign"` 点分路径）。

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

	// 1. 安全提取 SSR 状态（如 window.__INITIAL_STATE__）为 JSON
	raw, err := sb.ExtractGlobalJSON(ctx, inlineScript, "window.__INITIAL_STATE__")
	if err != nil {
		return err
	}
	state, err := extjs.ExtractGlobal[initialState](ctx, sb, inlineScript, "window.__INITIAL_STATE__")
	if err != nil {
		return err
	}

	// 2. 通过 Call 调用纯 JS 签名函数，并通过 EvalJSON 解码结构化输出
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

## 第二层 —— 轻量级 CDP 端点（`ext/rod` `WithLightweightCDP`）

通过 `extrod.WithControlURL(wsURL)` + `extrod.WithLightweightCDP(true)` 连接轻量级 CDP 服务（如 Lightpanda CDP）：

- **优雅降级 `-32601`**：当远端对 Chromium 专属可选增强域（`Browser.setDownloadBehavior`、`Inspector.enable`、`Emulation.*`、`Page.addScriptToEvaluateOnNewDocument`、`Page.setLifecycleEventsEnabled`、`Page.createIsolatedWorld`、`Target.setAutoAttach`）返回 method-not-found（`-32601`）时优雅降级而非中断下载。
- **并发兄弟标签页安全**：若远端不支持 `Target.createBrowserContext` 而回退到默认共享上下文（`contextID == ""`），异常弹窗关闭会严格校验 `OpenerID == s.targetID`，确保并发的兄弟标签页互不误杀。
- **认证、Cookie 与安全边界故障拒绝（fail-closed）**：`WithLightweightCDP(true)` 下核心安全边界（`SafeDialer`、`AllowedHosts`、`Fetch` 拦截）**绝不弱化**；此外，只要请求启用了 `SafeDialer`、`Proxy`、`Cookies`、`StorageState` 或 `SameOriginHeaders`，回退到共享默认上下文会被**直接拒绝（fail-closed）**，防止凭证、Cookie 与代理配置在标签页间串扰。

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

## 第三层 —— 隐身 Chromium 架构与隔离保障（`ext/rod`）

当需要完整 Chromium 渲染、DOM 交互或深度反检测隐身时，`ext/rod` 提供池化的无头 Chromium `RenderDownloader`：

- **有界 Chromium 进程池与 macOS Chrome 发现优先级**：复用有界进程池（`WithPoolSize`、`WithMaxBrowsers`、`WithMaxUsesPerBrowser`），并在 `Close()` 时回收整个 OS 进程组。自动发现优先选用官方桌面 Chrome（`google-chrome`、`google-chrome-stable`、`chrome`，以及 macOS 下的 `/Applications/Google Chrome.app` 与 `~/Applications/Google Chrome.app`），优先于精简版 `chromium`/`chromium-browser`，以保留真实编解码器/PDF/品牌指纹（可用 `WithExecutablePath` 显式覆盖）。
- **原生 C++ 隐身与一致性 `Emulation.setUserAgentOverride`**：依赖 Chromium 原生 `--disable-blink-features=AutomationControlled` 参数（在主线程与 Worker 中原生返回 `navigator.webdriver === false` 且保留 `[native code]`，避免脆弱的 JS 原型链过度补丁）；自动剥离 `HeadlessChrome/` -> `Chrome/`，结合 `Browser.getVersion` 补全缩减版 UA 完整版本号，生成一致的 `UserAgentMetadata` 与 `Platform`，并经由 `anansi.ParseAcceptLanguageTags` 去除 `;q=` 权重生成纯逗号分隔 BCP-47 `AcceptLanguage`。同步下发 `Emulation.setLocaleOverride`（优先取 `WithLocale`，否则回退至 `Accept-Language` 首个合法标签）以及进程级 `--lang` / `--accept-lang` / `--user-agent` 参数。
- **隔离世界隐身 DOM 查询（`Page.createIsolatedWorld`）**：框架内部 DOM 提取（`HTML`、`WaitSelector` 及 `ActionClick`/`ActionFill`/`ActionScroll` 坐标查询）均在惰性缓存的隔离世界（`"anansi_isolated"`）中执行，对页面主世界的猴补丁不可见；用户脚本 `ActionEval` 则有意运行在页面主世界以读取应用全局变量。隐身点击同时附带小幅坐标抖动与按压保持时间。
- **浏览器 + 页面分层 Worker 隐身**：在浏览器级开启 `Target.setAutoAttach(WaitForDebuggerOnStart: true)` 接管 `shared_worker` / `service_worker`，在页面级开启 `Target.setAutoAttach(WaitForDebuggerOnStart: true)` 接管 `worker`（`DedicatedWorker`）——在执行 `Runtime.runIfWaitingForDebugger` 放行前完成 `Emulation.setUserAgentOverride` 与 `Emulation.setLocaleOverride` 注入，避免重复挂起。
- **单次独立隐身 `BrowserContext` 与 WebRTC UDP 泄漏阻断**：每次 `Download` 均分配并立即销毁全新隐身 `BrowserContext` + `Page`（零跨请求状态泄漏）；只要启用了 `SafeDialer`、`BlockPrivateIPs`、`Stealth` 或 `Proxy`，自动附加 `--force-webrtc-ip-handling-policy=disable_non_proxied_udp` 与 `--enforce-webrtc-ip-permission-check`。
- **本地 SSRF 防护代理（`ProxyBypassList: "<-loopback>"`）**：配置 `WithSafeDialer(...)` 或 `WithBlockPrivateIPs(true)` 时，每个 `BrowserContext` 将**全部**浏览器流量路由至基于 `anansi.SafeDialer` 的进程内本地防护代理，弹窗、iframe、Worker、WebSocket 与 DNS 重绑定均无法绕过 SSRF 校验。
- **同源敏感头隔离、禁止下载与崩溃快失败**：认证/会话头（含经 `anansi.AccountHeaderKeys` + `anansi.IsSensitiveAuthHeader` 识别的 `Account.Headers`）仅严格同源注入（`anansi.CanonicalOrigin`），绝不通过全局 `Network.setExtraHTTPHeaders` 下发。文件下载由 `Browser.setDownloadBehavior(deny)` 禁止；CDP 崩溃/分离事件立即中止导航并返回 `extrod.ErrPageCrashed`。
- **可选外部 Sidecar 模式（Camoufox / 魔改浏览器）**：支持通过 `extrod.WithControlURL("ws://...")` 对接远程 CDP 兼容浏览器服务；对于非 CDP 魔改浏览器（如 Firefox/Camoufox HTTP 服务），只需封装薄 HTTP Sidecar 实现 `anansi.Downloader`，再通过 `anansi.WithRenderDownloader(...)` 或 `anansi.NewFallbackDownloader(...)` 接入即可。

## 声明式 `RenderSpec` 与临时 `StorageState`

直接为任意 `*anansi.Request` 附加 `extrod.WithRenderSpec(...)` 与 `extrod.WithStorageState(...)`。两者均保存在 `Request.RawMeta`（`RenderSpecMetaKey` / `StorageStateMetaKey`）中，可经由 `WireEnvelope` 无损序列化——在单机与分布式 Redis `Frontier` 中行为完全一致。

| `RenderSpec` 能力 | 支持的选项与上限 |
| :--- | :--- |
| **导航后等待** | `WaitSelector`、`WaitSelectorTimeout` |
| **顺序交互动作** | 最多 `DefaultMaxRenderActions`（`32`）步：`ActionClick`、`ActionFill`、`ActionScroll`、`ActionWait`、`ActionEval` |
| **有界 XHR/Fetch 捕获** | `CaptureXHRPatterns`（默认上限 `32` 条 / 单响应体 `1 MiB`；硬上限 `256` 条 / `16 MiB`）；通过 `extrod.CapturedXHRs(resp)` 读取 |
| **页面截图** | `CaptureScreenshot`、`ScreenshotFormat`（`"png"`/`"jpeg"`）、`ScreenshotQuality`、`ScreenshotFullPage`；通过 `extrod.Screenshot(resp)` 读取 |
| **临时 `StorageState`** | 最多导入 `512` 条 Cookie 与 `1,024` 条严格同源 `LocalStorage`（源不匹配返回 `ErrStorageStateOriginMismatch`）；通过 `CaptureStorageState: true` 与 `extrod.ExportedStorageState(resp)` 导出 |

> **自动缓存隔离**：只要 `WithStorageState` 包含 Cookie 或 `LocalStorage` 且未显式指定 `SessionIDMetaKey`，框架会自动打上确定性的 `"rod-storage:<sha256[:32]>"` 会话 ID，防止响应缓存将带认证状态的渲染结果串给其他调用方。

## 示例：独立交互式渲染

如果只需渲染单个页面并执行交互、捕获 XHR、截图与导出 `StorageState`，可直接调用 `renderDL.Download`：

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

## 完整 SPA 实战：登录 `StorageState` 复用、无限滚动、XHR 捕获与 SSRF 防护

在生产 `Engine` 抓取中，通过 `anansi.WithRenderDownloader(renderDL)` 挂载渲染下载器，仅对重度 JS 页面标记 `anansi.WithRender(true)`（静态 HTML/JSON 路由继续走高速 HTTP/TLS 下载器）。下面这个端到端示例演示：

1. 使用 `anansi.NewSafeDialer(anansi.WithBlockPrivateHostSuffixes(true))` 经由 `ext/rod` 本地 SSRF 防护代理约束全部浏览器导航、弹窗、WebSocket 与子资源。
2. 在 `login` 路由完成表单登录并导出临时 `StorageState`（Cookie + 同源 `localStorage`）。
3. 将 `extrod.WithStorageState(*state)` 附加到已认证的 `feed` 子请求（支持跨节点 `WireEnvelope` 序列化），执行无限滚动，通过 `extrod.CapturedXHRs(resp)` 截获分页 XHR JSON，通过 `extrod.Screenshot(resp)` 保存整页 PNG 截图，并输出列式结构化数据：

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
	// 第一步：导出临时登录 StorageState 并传递给已认证的 SPA 信息流请求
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

	// 第二步：解析捕获的 XHR JSON 载荷并保存整页截图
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

	// SSRF 防护代理将全部 Chromium 流量经由 safeDialer 校验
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

并发槽（`RateLimiter.AcquireSlot`）同样精准包裹 `RenderDownloader.Download`（不变量 1）。对于静态 HTML/JSON 页面保持 `Render: false`，让 `Engine` 继续走高速 HTTP/TLS 下载器，仅将 Chromium 资源留给重度 JS 渲染路由。
