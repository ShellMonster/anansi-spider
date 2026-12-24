# 无头浏览器（`ext/rod`）

当目标页面需要 JavaScript 渲染、DOM 交互或 XHR 拦截时，`ext/rod` 提供池化的无头 Chromium `RenderDownloader`，同时完整保留 Anansi Spider 的安全边界、隔离语义与分布式 `WireEnvelope` 序列化能力。

## 架构与隔离保障

- **有界 Chromium 进程池**：复用有界的无头 Chromium 进程池（`WithPoolSize`、`WithMaxBrowsers`、`WithMaxUsesPerBrowser`），在 `Close()` 时清理整个 OS 进程组，杜绝僵尸 Chromium 进程残留。
- **单次请求独立隐身 `BrowserContext`**：每次 `Download` 都分配全新的隐身 `BrowserContext` 与 `Page`，完成后立即销毁——确保不同请求之间零 Cookie、localStorage、请求头或代理状态泄漏。
- **本地 SSRF 防护代理（`ProxyBypassList: "<-loopback>"`）**：配置 `WithSafeDialer(...)` 或 `WithBlockPrivateIPs(true)` 时，每个 `BrowserContext` 会将**全部**浏览器流量经由进程内本地防护代理转发并由 `anansi.SafeDialer` 校验（同时禁用非代理 WebRTC UDP 并保持弹窗拦截）。弹窗、iframe、Service Worker、WebSocket 与 DNS 重绑定均无法绕过 SSRF 防护。
- **同源敏感头隔离**：认证/会话请求头（包含通过 `anansi.AccountHeaderKeys` 与 `anansi.IsSensitiveAuthHeader` 识别的自定义 `Account.Headers`）绝不通过 `Network.setExtraHTTPHeaders` 全局注入页面，仅严格附加到同源请求（`anansi.CanonicalOrigin`）。
- **禁止下载与标签页崩溃快失败**：通过 CDP `Browser.setDownloadBehavior(deny)` 禁止文件下载；监听 CDP 崩溃/分离事件（`Inspector.targetCrashed`、`Target.targetCrashed`、`Target.detachedFromTarget`），立即取消在途导航并返回 `extrod.ErrPageCrashed`，避免干等到超时。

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
