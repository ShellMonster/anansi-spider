# JS 沙箱与无头浏览器

**模块：** `ext/js`、`ext/rod` · **GoDoc：** [ext/js](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/js) · [ext/rod](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/rod)

Anansi Spider 采用**三层 JavaScript 执行模型**，按目标站点的渲染复杂度选择最轻量的运行时，同时在每一层严守安全隔离边界，并与分布式 `WireEnvelope` 序列化完全兼容。

| 层级 | 模块 / 模式 | 适用场景 | 开销与权衡 |
| :--- | :--- | :--- | :--- |
| **第一层** | [`ext/js`](https://github.com/ShellMonster/anansi-spider/tree/main/ext/js)（纯 Go `grafana/sobek`） | 提取 SSR `window.__INITIAL_STATE__` / `__NUXT__`、内联脚本与纯 JS 签名 | 零 CGO、`< 10 MiB` 内存、亚毫秒启动；不含 DOM、网络或 CSS 布局 |
| **第二层** | `ext/rod` + `WithControlURL` + `WithLightweightCDP(true)` | 接入轻量级 CDP 引擎（如 Lightpanda CDP）做快速 JS 渲染 | 远程轻量 CDP；Chromium 专属可选域遇到 `-32601` 自动降级，安全边界严格拒绝 |
| **第三层** | `ext/rod` 隐身 Chromium 与 Sidecar 模式 | 完整 DOM/WebGL/SPA 交互、`RenderSpec`、XHR 截获、页面截图 | 完整无头 Chromium 进程池（`RenderDownloader`）、原生 C++ 隐身与隔离世界 DOM 查询 |

## 第一层：纯 Go JS 沙箱（`ext/js`）

`github.com/ShellMonster/anansi-spider/ext/js` 基于 `github.com/grafana/sobek` 提供并发安全的 `*js.Sandbox` 以及强类型泛型助手（`js.EvalJSON[T]`、`js.ExtractGlobal[T]`、`js.ExtractFirstGlobal[T]`、`Sandbox.Call`）。

> [!NOTE]
> `ext/js` 是**纯 Go 零 CGO** 实现，每次调用都在全新 `sobek.Runtime` 中独立运行——绝无跨页面状态残留或原型链污染，且不向脚本暴露任何 OS、文件系统、网络或 DOM API。

| 选项 | 默认值 | 行为说明 |
| :--- | :--- | :--- |
| `js.WithTimeout(d)` | `500ms` | 单次执行的硬性墙钟超时看门狗（同时响应 `ctx.Done()`） |
| `js.WithMaxCallStack(depth)` | `256` | 限制最大 JS 调用栈深度，防止无限递归拖垮进程 |
| `js.WithMaxScriptBytes(n)` | `1 MiB` | 拒绝超长输入脚本（返回 `ErrScriptTooLarge`） |
| `js.WithMaxOutputBytes(n)` | `2 MiB` | 限制返回值序列化体积（返回 `ErrOutputTooLarge`） |
| `js.WithGlobals(map[string]any)` | `nil` | 每次执行注入深拷贝的只读全局变量，互不污染 |
| `js.WithSafeBrowserStubs(bool)` | `true` | 提供无害别名 `window = self = globalThis`，让给 `window.__INITIAL_STATE__` 赋值的 SSR 脚本直接跑通 |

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

## 第二层：轻量级 CDP（`ext/rod`）

通过 `extrod.WithControlURL(wsURL)` + `extrod.WithLightweightCDP(true)` 连接轻量级 CDP 引擎（如 Lightpanda CDP）。Chromium 专属可选域在返回 `-32601` 时自动优雅降级，清理意外弹窗时严格比对 `OpenerID == s.targetID`，不会误关并发兄弟标签页。

> [!WARNING]
> **认证与 SSRF 严格拒绝（fail-closed）：** 开启 `WithLightweightCDP(true)` 时，`SafeDialer`、`AllowedHosts` 与 `Fetch` 拦截绝不放水。一旦启用了 `SafeDialer`、`Proxy`、`Cookies`、`StorageState` 或 `SameOriginHeaders`，从 `Target.createBrowserContext` 回退到共享默认上下文会被**直接拒绝**，彻底杜绝凭证与 Cookie 跨标签页串读。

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

## 第三层：隐身 Chromium（`ext/rod`）

`ext/rod` 管理进程数可控的无头 Chromium 池（`RenderDownloader`），内置原生 C++ `--disable-blink-features=AutomationControlled`、隔离世界隐身 DOM 查询（`Page.createIsolatedWorld`）、浏览器/页面双层 Worker 隐身（`Target.setAutoAttach`）、每次请求独立隐身 `BrowserContext`、阻断 WebRTC 非代理 UDP、禁止静默下载文件，以及严格的同源敏感头注入。

> [!WARNING]
> **本地 SSRF 防护代理：** 配置 `WithSafeDialer(...)` 或 `WithBlockPrivateIPs(true)` 后，每个 `BrowserContext` 都会把全部浏览器流量导流至基于 `anansi.SafeDialer` 的进程内本地代理（`ProxyBypassList: "<-loopback>"`），弹窗、iframe、Worker、WebSocket 与 DNS 重绑定都无法绕过 SSRF 检查。

| 选项 | 默认值 | 行为说明 |
| :--- | :--- | :--- |
| `WithPoolSize(n)` | `4` | 池内最大并发隐身 `BrowserContext` 渲染槽数量 |
| `WithMaxBrowsers(n)` | `1` | 并发托管的 Chromium 进程上限（不超过 `PoolSize`） |
| `WithMaxUsesPerBrowser(n)` | `500` | 单进程累计渲染 `n` 次后自动回收重建（`0` 表示不按次轮换） |
| `WithControlURL` / `WithLightweightCDP` | `""` / `false` | 连接远程 CDP 或轻量级 CDP 引擎（如 Lightpanda / Sidecar） |
| `WithSafeDialer` / `WithBlockPrivateIPs` | `nil` / `false` | 将全部浏览器流量导入进程内本地 SSRF 防护代理统一校验 |
| `WithAllowedHosts(hosts...)` | 无 | 将页面导航与子资源限制在精确或通配域名白名单内 |
| `WithWaitUntil(w)` | `WaitLoad` | 导航后等待的页面生命周期事件（`WaitDOMContentLoaded`、`WaitLoad`、`WaitNetworkIdle`） |
| `WithRequestTimeout(d)` | `30s` | 单次渲染超时；CDP 崩溃或目标分离立即返回 `ErrPageCrashed` |
| `WithDisableImages(bool)` | `false` | 拦截图片子资源以省带宽并加快 SPA 渲染速度 |
| `WithStealth(bool)` | `false` | 启用原生 C++ 隐身、隔离世界 DOM 查询与 Worker 隐身 |
| `WithLocale` / `WithTimezone` | 系统 / UA | 同步对齐 `Emulation.setLocaleOverride`、`--lang`/`--accept-lang` 与时区 |
| `WithExecutablePath(path)` | 自动发现 | 指定浏览器可执行路径（自动发现优先选用官方桌面 Chrome 而非 `chromium`） |

## `RenderSpec` 与临时 `StorageState`

为任意 `*anansi.Request` 附加 `extrod.WithRenderSpec(...)` 与 `extrod.WithStorageState(...)` 后，两者都能通过 `WireEnvelope` 无损序列化，在单机与分布式 Redis `Frontier` 中表现完全一致：

| `RenderSpec` 能力 | 支持的选项与上限 |
| :--- | :--- |
| **导航后等待** | `WaitSelector`、`WaitSelectorTimeout` |
| **顺序交互动作** | 最多 `DefaultMaxRenderActions`（`32`）步：`ActionClick`、`ActionFill`、`ActionScroll`、`ActionWait`、`ActionEval` |
| **内存可控的 XHR/Fetch 截获** | `CaptureXHRPatterns`（默认上限 `32` 条 / 单响应体 `1 MiB`；硬上限 `256` 条 / `16 MiB`）；通过 `extrod.CapturedXHRs(resp)` 读取 |
| **页面截图** | `CaptureScreenshot`、`ScreenshotFormat`（`"png"`/`"jpeg"`）、`ScreenshotQuality`、`ScreenshotFullPage`；通过 `extrod.Screenshot(resp)` 读取 |
| **临时 `StorageState`** | 最多导入 `512` 条 Cookie 与 `1,024` 条严格同源 `LocalStorage`（源不匹配返回 `ErrStorageStateOriginMismatch`）；开启 `CaptureStorageState` 后通过 `extrod.ExportedStorageState(resp)` 导出 |

> [!NOTE]
> 只要 `WithStorageState` 带有 Cookie 或 `LocalStorage` 且未显式指定 `SessionIDMetaKey`，`ext/rod` 会自动打上确定性的 `"rod-storage:<sha256[:32]>"` 会话 ID，防止响应缓存把带登录态的渲染页面串给其他请求。

## 独立交互式渲染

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

## 完整 SPA 实战流程

通过 `anansi.WithRenderDownloader(renderDL)` 挂载渲染下载器，并仅对重度 JS 请求标记 `anansi.WithRender(true)`（静态路由继续走高速 HTTP/TLS 下载器）。该端到端示例演示：

1. 使用 `SafeDialer` SSRF 防护代理约束全部浏览器导航、弹窗、Worker 与 WebSocket。
2. 在 `login` 路由登录一次并导出临时 `StorageState`（Cookie + 同源 `localStorage`）。
3. 将 `extrod.WithStorageState(*state)` 传递给 `feed` 路由，执行无限滚动、经 `extrod.CapturedXHRs(resp)` 截获 XHR JSON、经 `extrod.Screenshot(resp)` 保存整页 PNG 并输出列式数据。

<details class="anansi-fold">
<summary>展开完整可运行 SPA 爬虫示例（158 行）</summary>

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

</details>

## 下一步

- [反爬、会话与 TLS 指纹](anti-bot-sessions.md) — 处理 WAF 软封禁、粘性会话与 JA3/HTTP2 TLS 指纹模拟
- [页面解析与提取](selector-parsing.md) — 对渲染后的 HTML 执行多字符集 CSS、XPath、JSON-LD 与 Markdown 提取
- [实战示例](examples.md) — 使用本机 Chromium/Chrome 运行 `examples/ext/rod_spa`
