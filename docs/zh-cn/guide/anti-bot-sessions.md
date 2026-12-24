# 软封禁、会话与 TLS 指纹

现代目标站点经常返回 **HTTP 200** 的 WAF 挑战页、验证码拦截或静默风控响应，而不是标准的 `429`/`503` 状态码。Anansi Spider 将响应分类、粘性会话淘汰、一致性浏览器请求头与 JA3/Akamai HTTP/2 TLS 指纹模拟端到端串联。

## 软封禁分类与 `Validator` 后置观测顺序

在 `Engine` 中，并发槽会在 `Downloader.Download` 结束后立即释放（不变量 1），随后 **`Validator.Validate` 严格在 `EgressPlanner.ObserveOutcome`、`AccountPool.Report` 与 `SessionPool.RecordOutcome` 之前执行**。

无论是在 `ResponseClassifierMiddleware` 还是 Spider 的 `Validator` 中返回 `*anansi.SoftBlockError`，都会通知所有下游池该响应属于软封禁：

- **可重试且允许降级**：`*SoftBlockError` 解包为 `*RetryError`（不会被误判为本地策略拒绝）。
- **代理与 AIMD 惩罚**：`ObserveOutcome` 标记 `SoftBlock: true`，降低代理 EWMA 评分并触发冷却，同时在 `MemoryRateLimiter` 与 `ext/redis.RateLimiter` 中执行 AIMD 乘性降速与 TAT 后推。
- **会话自动淘汰**：默认立即淘汰当前逻辑会话（`WithSoftBlockRetireSession(true)`）。

## `SessionPool`、`SessionEvictor` 与 `IdentityMiddleware`

逻辑会话（`SessionIDMetaKey` / `CallSessionID`）将 Cookie Jar、粘性浏览器画像（`ProfilePicker`）、代理亲和性与缓存键绑定在一起。当 `SessionPool` 因 `*SoftBlockError`、HTTP `401`/`403`，或达到 `MaxErrors`（默认 `3`）、`MaxUses`、`TTL`（默认 `30m`）淘汰会话时，会向所有已注册的 `SessionEvictor` 广播 `EvictSession(sessionID)`：

- `anansi.HTTPDownloader`（清理该会话对应的 Cookie Jar）
- `anansi.FallbackDownloader`（向底层各下载器扇出 `EvictSession`）
- `anansi.ProfilePicker`（解除粘性 `BrowserProfile` 绑定）
- `ext/tls.Downloader`（清除池化 TLS 客户端及其会话 Cookie）

`IdentityMiddleware(picker)` 会自动注入风格一致的浏览器请求头（`User-Agent`、`ChromiumSecCHUA` GREASE 请求头、`Sec-Fetch-*`、`Accept-Language`），支持 `ModeDocument`、`ModeFetch` 与 `ModeTransportOnly`（面向签名 API 的极简模式，仅注入 `User-Agent`）。

```go
package main

import (
	"context"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	exttls "github.com/ShellMonster/anansi-spider/ext/tls"
)

func buildAntiBotStack() (*anansi.Client, func(), error) {
	tlsDL := exttls.NewDownloader(
		exttls.WithSafeDialer(anansi.NewSafeDialer()),
		exttls.WithCookies(true),
		exttls.WithProfileName("chrome_133"),
	)
	picker := anansi.NewProfilePicker(
		anansi.WithBrowserCategories(anansi.CategoryChrome),
		anansi.WithSessionTTL(15*time.Minute),
	)
	sessions := anansi.NewSessionPool(
		anansi.WithSessionMaxErrors(2),
		anansi.WithSessionPoolTTL(15*time.Minute),
		anansi.WithSessionEvictors(tlsDL, picker),
	)

	classifyWAF := anansi.ResponseClassifierMiddleware(func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
		if resp.StatusCode == 200 && strings.Contains(resp.Text(), "cf-browser-verification") {
			return anansi.SoftBlock(
				"waf challenge",
				anansi.WithSoftBlockStatus(resp.StatusCode),
				anansi.WithSoftBlockCooldown(10*time.Second),
			)
		}
		return nil
	})

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(tlsDL),
		anansi.WithClientSessionPool(sessions),
		anansi.WithClientMiddlewares(
			anansi.IdentityMiddleware(picker, anansi.WithRotateOnStatus(403, 429)),
			classifyWAF,
		),
		anansi.WithClientMaxRetries(2),
	)
	if err != nil {
		_ = sessions.Close()
		_ = tlsDL.Close()
		return nil, nil, err
	}

	return client, func() {
		_ = client.Close()
		_ = sessions.Close()
		_ = tlsDL.Close()
	}, nil
}
```

也可以随时调用 `tlsDL.EvictSession(sessionID)` 手动驱逐指定会话。

## 浏览器 TLS/HTTP2 指纹模拟（`ext/tls`）

`ext/tls` 基于 `bogdanfinn/tls-client` 提供单引擎 `anansi.Downloader`，具备与标准下载器对齐的 `SafeDialer` SSRF 防护、池化 gzip/deflate/brotli/zstd 解压（对 zstd 限制解码窗口与内存）、重定向敏感头剥离以及 `ChromiumSecCHUA` 对齐能力。

如需类似 `curl_cffi` 的自定义 JA3 + Akamai HTTP/2 指纹，使用 `exttls.CustomFingerprint`：

```go
package main

import (
	"fmt"

	exttls "github.com/ShellMonster/anansi-spider/ext/tls"
)

func buildCustomTLSDownloader() (*exttls.Downloader, error) {
	dl := exttls.NewDownloader(
		exttls.WithCustomFingerprint(exttls.CustomFingerprint{
			Name:                 "chrome-custom",
			JA3:                  "771,4865-4866-4867-49195-49199,0-23-65281-10-11-35-16-5-13-18-51-45-43-27-17513,29-23-24,0",
			AkamaiH2:             "1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p",
			GREASE:               true,
			PermuteExtensions:    true,
			CertCompressionAlgos: []string{"brotli"},
		}),
		exttls.WithBlockPrivateIPs(true),
		exttls.WithCookies(true),
	)
	if err := dl.Err(); err != nil {
		return nil, fmt.Errorf("invalid custom fingerprint: %w", err)
	}
	return dl, nil
}
```

可通过 `exttls.MetaTLSProfile` 为单条请求覆盖 TLS 配置，或结合 `exttls.IsTLSHandshakeError` 与 `anansi.NewFallbackDownloader` 将 `ext/tls` 与标准库 `HTTPDownloader` 组合降级（参见 [独立 HTTP 客户端](client.md)）。
