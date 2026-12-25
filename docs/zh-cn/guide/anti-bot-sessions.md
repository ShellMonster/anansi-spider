# 反爬、会话与 TLS 指纹

**模块：** `anansi`、`ext/tls`、`ext/redis`、`ext/sql` · **GoDoc：** [ext/tls](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/tls)

现代反爬站点往往不直接返回 `429` 或 `503`，而是返回 **HTTP 200** 的 WAF 挑战页、验证码页面或静默风控内容。Anansi Spider 将软封禁识别、粘性会话淘汰、一致的浏览器请求头与 JA3/Akamai HTTP/2 TLS 指纹模拟串联成完整闭环。

## 软封禁识别与 `Validator` 执行顺序

在 `Engine` 中，并发槽会在 `Downloader.Download` 结束后立即释放（不变量 1），随后 **`Validator.Validate` 严格在 `EgressPlanner.ObserveOutcome`、`AccountPool.Report` 与 `SessionPool.RecordOutcome` 之前执行**。

无论由 `AntiBotClassifierMiddleware`、`ResponseClassifierMiddleware` 还是 `Validator` 返回 `*anansi.SoftBlockError`，框架都会将其转为 `*RetryError`，并打上 `SoftBlock: true` 标记，同步触发代理降权、AIMD 降速，并默认淘汰当前受损会话（`WithSoftBlockRetireSession(true)`）。

> [!TIP]
> 开启 `WithSoftBlockDefer(true)`（`AntiBotClassifierMiddleware` 默认开启）后，`Engine` 会走软封禁自动退避（不扣重试次数）：通过 `NackDefer` 延迟重排而不递增 `Lease.Failures`（不变量 3），连续延迟次数由 `anansi.WithMaxThrottleDefers(n)`（默认 `50`）兜底保护。

### `AntiBotClassifierMiddleware` 选项

挂载 `anansi.AntiBotClassifierMiddleware(opts...)`（封装 `anansi.NewAntiBotClassifier(opts...)`）即可启用默认 JSON 安全、按 UTF-8 字符边界采样截取的软封禁识别器（`429` 无需读正文直接归类；`403` 必然归类；`503` 及未跳过的 `200..399` 响应命中特征正则时归类）：

| 选项 | 默认值 | 行为说明 |
| :--- | :--- | :--- |
| `WithAntiBotCooldown(d)` | `30s` | 写入 `*SoftBlockError` 的基础冷却时长（若响应头 `Retry-After` 更长则自动取较大值） |
| `WithAntiBotMaxSampleBytes(n)` | `8192` | `resp.Body` 最大采样前缀字节数（按 UTF-8 字符边界安全截断；绝不读取或排空 `BodyStream`） |
| `WithAntiBotSkipJSON(bool)` | `true` | 对 `200..399` 的 JSON/JS 响应（按 `Content-Type` 或去空白后的 `{`/`[` 前缀识别）跳过正文关键词扫描 |
| `WithAntiBotDefer(bool)` | `true` | 在 `*SoftBlockError` 上设置 `Defer=true`，让 `Engine` 走 `NackDefer` 软封禁自动退避（不扣重试次数） |
| `WithAntiBotRetireSession(bool)` | `true` | 设置 `RetireSession=true`，通知 `SessionPool` 立即淘汰并轮换受损逻辑会话 |
| `WithAntiBotExtraRatePatterns(...)` | 无 | 追加针对采样正文的自定义限流正则 `*regexp.Regexp` |
| `WithAntiBotExtraBlockPatterns(...)` | 无 | 追加针对采样正文的自定义 WAF/验证码拦截正则 `*regexp.Regexp` |

## `SessionPool` 与 `IdentityMiddleware`

逻辑会话（`SessionIDMetaKey` / `CallSessionID`）将 Cookie Jar、粘性浏览器画像（`ProfilePicker`）、代理亲和性与缓存键绑定为一体。当 `SessionPool` 因 `*SoftBlockError`、HTTP `401`/`403`、累计错误达 `MaxErrors`（`3`）、使用次数达 `MaxUses` 或超过 `TTL`（`30m`）淘汰会话时，会向 `HTTPDownloader`、`FallbackDownloader`、`ProfilePicker` 与 `ext/tls.Downloader` 广播 `SessionEvictor.EvictSession(id)`，彻底清理旧指纹与旧 Cookie。

`IdentityMiddleware(picker, opts...)` 基于共享 SSOT 请求头顺序（`ChromeHeaderOrder`、`FirefoxHeaderOrder`、`SafariHeaderOrder`）自动注入高度一致的桌面浏览器头（内置 Windows/macOS/Linux 平台 **Chrome 144 / 146 / 150** 画像）：

| 模式 / 选项 | 默认值 | 行为说明 |
| :--- | :--- | :--- |
| `anansi.ModeDocument` | 默认模式 | 完整页面导航头：`Priority: u=0, i`、`Sec-Fetch-*`、`ChromiumSecCHUA` 与 `Accept-Language` |
| `anansi.ModeFetch` | — | XHR/API 请求头：`Accept: */*`、`Priority: u=1, i`、`Sec-Fetch-Dest: empty`、`Sec-Fetch-Mode: cors`、`Sec-Fetch-Site`（`same-origin`/`none`）；并无条件剔除仅限导航的头（`Upgrade-Insecure-Requests`、`Sec-Fetch-User`、`Cache-Control`） |
| `anansi.ModeTransportOnly` | — | 仅在缺省时补齐最小 `User-Agent`（适合严格校验签名的 API） |
| `WithIdentityMode(mode)` | `ModeDocument` | 指定默认 `RequestMode` |
| `WithOverwriteHeaders(bool)` | `false` | 默认保留调用方已显式设置的请求头；设为 `true` 时使用画像默认头覆盖 |
| `WithRotateOnStatus(codes...)` | `[403]` | 命中指定状态码时自动轮换 `(proxyID, host)` 粘性画像（传入空切片即可关闭） |
| `WithAcceptCHCache(cache)` | 每中间件独立 | 共享 `AcceptCHCache`，仅在 HTTPS 下安全重放高熵 Client Hints |

```go
package main

import (
	"regexp"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	exttls "github.com/ShellMonster/anansi-spider/ext/tls"
)

func buildAntiBotStack() (*anansi.Client, func(), error) {
	tlsDL := exttls.NewDownloader(
		exttls.WithSafeDialer(anansi.NewSafeDialer()),
		exttls.WithCookies(true),
		exttls.WithProfileName("chrome_150"),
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

	antiBot := anansi.AntiBotClassifierMiddleware(
		anansi.WithAntiBotCooldown(15*time.Second),
		anansi.WithAntiBotSkipJSON(true),
		anansi.WithAntiBotDefer(true),
		anansi.WithAntiBotExtraBlockPatterns(regexp.MustCompile(`(?i)captcha-verify`)),
	)

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(tlsDL),
		anansi.WithClientSessionPool(sessions),
		anansi.WithClientMiddlewares(
			anansi.IdentityMiddleware(picker, anansi.WithRotateOnStatus(403, 429)),
			antiBot,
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

也可随时调用 `tlsDL.EvictSession(sessionID)` 手动驱逐指定会话。

## 分布式 `CooldownStore`

将分布式 `anansi.CooldownStore` 注入 `anansi.NewHostBreaker(anansi.WithBreakerCooldownStore(store))`，即可在多 Worker 副本与重启之间共享主机指数退避冷却截止时间：

| 后端 | 构造函数 | 表结构 / 核心机制 |
| :--- | :--- | :--- |
| **Redis**（`ext/redis`） | `extredis.NewCooldownStore(rdb, spider, opts...)` | 集群安全键 `{anansi:<spider>:cooldown}:<sha256(host)>`，Lua 原子单调更新截止时间与 `PEXPIRE` |
| **PostgreSQL**（`ext/sql`） | `extsql.NewPostgresCooldownStore(pgPool, spider, opts...)` | `EnsurePostgresCooldownSchema`（`anansi_host_cooldowns`），单调 `GREATEST` Upsert |
| **MySQL 8+**（`ext/sql`） | `extsql.NewMySQLCooldownStore(mysqlDB, spider, opts...)` | `EnsureMySQLCooldownSchema`（`anansi_host_cooldowns`），单调 `GREATEST` Upsert + 死锁重试 |

```go
package main

import (
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

func buildDistributedBreakerEngine(spider anansi.Spider, rdb goredis.UniversalClient) (*anansi.Engine, func(), error) {
	store, err := extredis.NewCooldownStore(rdb, spider.Name())
	if err != nil {
		return nil, nil, err
	}
	breaker := anansi.NewHostBreaker(
		anansi.WithBreakerBase(10*time.Second),
		anansi.WithBreakerMax(5*time.Minute),
		anansi.WithBreakerCooldownStore(store),
	)
	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithMaxThrottleDefers(20),
		anansi.WithMiddleware(
			anansi.BreakerMiddleware(breaker),
			anansi.AntiBotClassifierMiddleware(anansi.WithAntiBotCooldown(20*time.Second)),
		),
	)
	if err != nil {
		_ = store.Close()
		return nil, nil, err
	}
	return eng, func() {
		_ = eng.Close()
		_ = store.Close()
	}, nil
}
```

## 浏览器 TLS 指纹模拟（`ext/tls`）

`ext/tls` 封装 `bogdanfinn/tls-client` 提供单引擎 `anansi.Downloader`，内置实测校验过的桌面 Chrome 画像（`ProfileChrome144`、`ProfileChrome146`、`ProfileChrome150`、`ProfileChrome152`、`ProfileChrome154` 及 `_PSK` 变体，`"chrome"` 默认映射为 `ProfileChrome150`），同时具备 SSOT 请求头排序、池化 gzip/deflate/brotli/zstd 解压（严格限制 zstd 解码窗口与内存）、跨域重定向敏感头剥离及 `ChromiumSecCHUA` 对齐能力。

> [!WARNING]
> 抓取不可信 URL 时务必配置 `exttls.WithSafeDialer(...)` 或 `exttls.WithBlockPrivateIPs(true)`。`exttls.IsTLSHandshakeError` 对 `ErrBlockedAddress` 固定返回 `false`，防止 `FallbackDownloader` 绕过 SSRF 安全边界。

如需自定义 JA3 + Akamai HTTP/2 指纹，使用 `exttls.CustomFingerprint`（单条请求可通过 `exttls.MetaTLSProfile` 覆盖）：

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

## 下一步

- [JS 沙箱与无头浏览器](browser-rod.md) — 按需升级至纯 Go 沙箱 JS（`ext/js`）或隐身 Chromium（`ext/rod`）
- [限速与代理池](rate-limit-egress.md) — 将软封禁的 AIMD 降速反馈与 `ProxyPool`、`AccountPool` 联动
- [独立 HTTP 客户端](client.md) — 在爬虫调度循环之外组合 `ext/tls` 与标准库 `FallbackDownloader`
