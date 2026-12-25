# 独立 HTTP 客户端

**模块：** `anansi`、`ext/tls` · **GoDoc：** [pkg.go.dev/anansi](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

`anansi.Client` 让你在普通 Go 业务服务中直接复用 Anansi Spider 的浏览器 TLS 指纹模拟、SSRF 防护、中间件链、粘性 `SessionPool` 与代理限速协同能力，无需搭建 `Spider`、`Frontier` 或 `Engine`。

## 基础调用与标准库适配器

`Client` 既提供类似 requests 风格的便捷方法（`Get`、`Post`、`PostForm`、`PostJSON`、`Do`），也提供标准 `http.RoundTripper` 与 `*http.Client` 适配器，方便任意第三方 Go SDK 无缝接入 Anansi 下载器栈：

| 方法 | 行为说明 |
| :--- | :--- |
| `client.Get(ctx, rawURL, callOpts...)` | 发起 `GET` 请求，支持按次覆盖调用选项 |
| `client.Post(ctx, rawURL, contentType, body, callOpts...)` | 发送原始 `POST` 请求体并指定 `Content-Type` |
| `client.PostJSON(ctx, rawURL, payload, callOpts...)` | 通过 Go 1.27 `encoding/json/v2` 序列化 JSON 并自动设置 `application/json` |
| `client.PostForm(ctx, rawURL, values, callOpts...)` | 将 `url.Values` 编码为 `application/x-www-form-urlencoded` 表单 |
| `client.Do(ctx, req)` | 执行 `*anansi.Request`，保证不原地篡改调用方结构体 |
| `client.RoundTripper()` / `client.HTTPClient()` | 将 `anansi.Client` 适配为标准 `net/http` 接口 |

按次调用选项（`CallHeader`、`CallHeaders`、`CallQuery`、`CallTimeout`、`CallProxy`、`CallSessionID`、`CallStreamBody`、`CallMeta`）可随时覆盖客户端默认配置。

## 生产栈与降级组合

借助 `FallbackDownloader` 串联 `ext/tls` 与标准库 `HTTPDownloader`，叠加 `SafeDialer` 防守 SSRF、`AllowedHostsMiddleware` 限制目标域名、`HostBreaker` 隔离故障源站，并通过 `BeforeRequest` 注入链路追踪头：

```go
package main

import (
	"context"
	"net/http"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	exttls "github.com/ShellMonster/anansi-spider/ext/tls"
)

func buildClient() (*anansi.Client, func(), error) {
	safeDialer := anansi.NewSafeDialer(
		anansi.WithBlockPrivateHostSuffixes(true),
		anansi.WithHappyEyeballsDelay(250*time.Millisecond),
	)

	tlsDL := exttls.NewDownloader(
		exttls.WithSafeDialer(safeDialer),
		exttls.WithCookies(true),
	)
	httpDL := anansi.NewHTTPDownloader(
		anansi.WithSafeDialer(safeDialer),
		anansi.WithCookies(true),
	)

	// 仅在确认为 TLS 握手错误时降级（绝不对 ErrBlockedAddress 降级）。
	dl, err := anansi.NewFallbackDownloader(
		[]anansi.Downloader{tlsDL, httpDL},
		anansi.WithFallbackWhen(func(_ *anansi.Request, _ *anansi.Response, err error) bool {
			return exttls.IsTLSHandshakeError(err)
		}),
	)
	if err != nil {
		_ = tlsDL.Close()
		_ = httpDL.Close()
		return nil, nil, err
	}

	breaker := anansi.NewHostBreaker(
		anansi.WithBreakerBase(2*time.Minute),
		anansi.WithBreakerMax(30*time.Minute),
	)
	picker := anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome))

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(dl),
		anansi.WithClientMiddlewares(
			anansi.AllowedHostsMiddleware("example.com", "*.example.com"),
			anansi.BreakerMiddleware(breaker),
			anansi.IdentityMiddleware(picker),
			anansi.BeforeRequest(func(_ context.Context, req *anansi.Request) error {
				if req.Headers == nil {
					req.Headers = make(http.Header)
				}
				req.Headers.Set("X-Trace-Source", "anansi-client")
				return nil
			}),
		),
		anansi.WithClientTimeout(15*time.Second),
		anansi.WithClientMaxRetries(2),
	)
	if err != nil {
		_ = tlsDL.Close()
		_ = httpDL.Close()
		return nil, nil, err
	}

	cleanup := func() {
		_ = client.Close()
		_ = tlsDL.Close()
		_ = httpDL.Close()
	}
	return client, cleanup, nil
}
```

## 安全与错误隔离保障

> [!WARNING]
> **`SafeDialer` SSRF 隔离：** 默认拦截本地回环、RFC 1918 私网段、链路本地与云元数据端点（`169.254.169.254`）、未指定地址及组播 IP；采用防 DNS 重绑定（无 TOCTOU）的 IP 绑定拨号与 RFC 8305 Happy Eyeballs，逐跳校验 3xx 重定向与 `TargetIP` 指定，拒绝非 IPv6 主机名中的 `%` Zone 后缀，并支持屏蔽内网域名后缀（`WithBlockPrivateHostSuffixes(true)`）。

- **DNS 负缓存**：当 `EgressPlanner` 启用 `ScopeTargetIP` 限速时，内置 TTL DNS 解析器会通过 `singleflight` 合并并发解析，并缓存 NXDOMAIN 负结果。
- **策略拒绝与本地短路隔离**：安全与合规拒绝错误（`ErrBlockedAddress`、`ErrHostNotAllowed`、`ErrDisallowedContentType`、`ErrRobotsDisallowed`）、组件已关闭错误（`ErrDownloaderClosed`、`ErrClientClosed`）以及本地熔断短路（`ErrHostCoolingDown`）**绝不会**触发 `FallbackDownloader` 级联降级、重试循环，也不会误伤代理池或账号池评分。
- **无缝 `net/http` 适配**：直接把 `client.HTTPClient()` 传给依赖 `*http.Client` 的现有 Go SDK：

```go
package main

import (
	"context"
	"net/http"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func useStdlibAdapter(ctx context.Context, client *anansi.Client) (*http.Response, error) {
	stdClient := client.HTTPClient()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.com/status", nil)
	if err != nil {
		return nil, err
	}
	return stdClient.Do(req)
}
```

完整可运行示例见 [`examples/standalone_client/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/standalone_client/main.go)。

## 下一步

- [反爬、会话与 TLS 指纹](anti-bot-sessions.md) — 集成软封禁识别、`SessionPool` 与自定义 JA3 画像
- [限速与代理池](rate-limit-egress.md) — 组合 `EgressPlanner`、`ProxyPool` 与 `AccountPool`
- [常用开发工具](utilities.md) — 使用 `ParseCURL` 一键重放浏览器 DevTools cURL 命令
