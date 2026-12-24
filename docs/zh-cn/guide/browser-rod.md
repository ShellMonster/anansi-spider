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

## 示例：在 `Engine` 或独立模式中渲染

在 `Engine` 中通过 `anansi.WithRenderDownloader(renderDL)` 挂载渲染下载器，并对需要渲染的请求标记 `anansi.WithRender(true)`（也可直接调用 `renderDL.Download`）：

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

并发槽（`RateLimiter.AcquireSlot`）同样精准包裹 `RenderDownloader.Download`（不变量 1）。对于静态 HTML/JSON 页面保持 `Render: false`，让 `Engine` 继续走高速 HTTP/TLS 下载器，仅将 Chromium 资源留给重度 JS 渲染路由。
