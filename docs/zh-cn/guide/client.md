# 独立客户端

**模块：** `anansi`、`ext/tls` · **GoDoc：** [pkg.go.dev/anansi](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

`anansi.Client` 将 Anansi Spider 的浏览器 TLS 指纹模拟、SSRF 防护、中间件栈、粘性 `SessionPool` 与 `EgressPlanner` 带入普通业务服务——无需构建 `Spider`、`Frontier` 或 `Engine`。

## 基础调用与标准库适配器

`Client` 提供类似 requests 风格的便捷方法（`Get`、`Post`、`PostForm`、`PostJSON`、`Do`），同时提供 `http.RoundTripper` 与 `*http.Client` 适配器，让任意 Go SDK 或第三方库直接复用 Anansi 下载器栈：

| 方法 | 行为说明 |
| :--- | :--- |
| `client.Get(ctx, rawURL, callOpts...)` | 发起 `GET` 请求，支持单次调用选项覆盖 |
| `client.Post(ctx, rawURL, contentType, body, callOpts...)` | 发送原始 `POST` 请求体并显式指定 `Content-Type` |
| `client.PostJSON(ctx, rawURL, payload, callOpts...)` | 通过 Go 1.27 `encoding/json/v2` 序列化并设置 `application/json` |
| `client.PostForm(ctx, rawURL, values, callOpts...)` | 将 `url.Values` 编码为 `application/x-www-form-urlencoded` |
| `client.Do(ctx, req)` | 执行 `*anansi.Request` 且永不原地修改调用方结构体 |
| `client.RoundTripper()` / `client.HTTPClient()` | 将 `anansi.Client` 无缝适配给标准 `net/http` 生态 |

单次调用选项（`CallHeader`、`CallHeaders`、`CallQuery`、`CallTimeout`、`CallProxy`、`CallSessionID`、`CallStreamBody`、`CallMeta`）可用于覆盖默认配置。

## 生产栈与降级组合

通过 `FallbackDownloader` 将 `ext/tls` 与标准库 `HTTPDownloader` 组合，使用 `SafeDialer` 守卫 SSRF 边界、使用 `AllowedHostsMiddleware` 限制目标域名、用 `HostBreaker` 隔离故障源站，并通过 `BeforeRequest` 注入追踪请求头：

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
> **`SafeDialer` SSRF 隔离：** 默认拦截回环地址、RFC 1918 内网网段、链路本地与云元数据端点（`169.254.169.254`）、未指定地址及组播 IP；执行防 TOCTOU 的 IP 绑定拨号与 RFC 8305 Happy Eyeballs，逐跳校验 3xx 重定向与 `TargetIP` 覆盖，拒绝非 IPv6 主机名中的 `%` Zone 后缀，并支持拦截内网域名后缀（`WithBlockPrivateHostSuffixes(true)`）。

- **DNS 负缓存**：在 `EgressPlanner` 使用 `ScopeTargetIP` 限速时，内置 TTL 缓存 DNS 解析器通过 `singleflight` 合并并发查询并缓存 NXDOMAIN 响应。
- **策略拒绝与本地短路隔离**：安全/合规拒绝错误（`ErrBlockedAddress`、`ErrHostNotAllowed`、`ErrDisallowedContentType`、`ErrRobotsDisallowed`）、组件已关闭错误（`ErrDownloaderClosed`、`ErrClientClosed`）以及本地熔断短路（`ErrHostCoolingDown`）**绝不会**触发 `FallbackDownloader` 级联降级、重试循环或出口池惩罚。
- **无缝 `net/http` 适配**：直接将 `client.HTTPClient()` 传给期望 `*http.Client` 的现有 Go 库：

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

- [反爬、会话与 TLS](anti-bot-sessions.md) — 集成 `SoftBlock` 分类、`SessionPool` 与自定义 JA3 画像
- [限速与出口调度](rate-limit-egress.md) — 组合 `EgressPlanner`、`ProxyPool` 与 `AccountPool`
- [常用工具](utilities.md) — 使用 `ParseCURL` 直接重放浏览器 DevTools cURL 命令
