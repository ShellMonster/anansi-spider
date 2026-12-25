# 反爬、会话与 TLS

**模块：** `anansi`、`ext/tls`、`ext/redis`、`ext/sql` · **GoDoc：** [ext/tls](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/tls)

现代目标站点经常返回 **HTTP 200** WAF 挑战页、验证码拦截或静默风控响应，而不是标准的 `429`/`503`。Anansi Spider 将响应分类、粘性会话淘汰、一致性浏览器请求头与 JA3/Akamai HTTP/2 TLS 指纹模拟端到端串联。

## 软封禁与 `Validator` 后置顺序

在 `Engine` 中，并发槽会在 `Downloader.Download` 结束后立即释放（不变量 1），随后 **`Validator.Validate` 严格在 `EgressPlanner.ObserveOutcome`、`AccountPool.Report` 与 `SessionPool.RecordOutcome` 之前执行**。

无论由 `AntiBotClassifierMiddleware`、`ResponseClassifierMiddleware` 还是 `Validator` 返回 `*anansi.SoftBlockError`，它都会解包为 `*RetryError`，设置 `SoftBlock: true` 触发代理惩罚与 AIMD 降速，并默认淘汰当前会话（`WithSoftBlockRetireSession(true)`）。

> [!TIP]
> 开启 `WithSoftBlockDefer(true)`（`AntiBotClassifierMiddleware` 默认值）后，`Engine` 通过 `NackDefer` 延迟重排而不递增 `Lease.Failures`（不变量 3），连续延迟次数受 `anansi.WithMaxThrottleDefers(n)`（默认 `50`）上限约束。

### `AntiBotClassifierMiddleware` 选项

直接挂载 `anansi.AntiBotClassifierMiddleware(opts...)`（封装 `anansi.NewAntiBotClassifier(opts...)`）即可启用默认 JSON 安全、UTF-8 边界有界采样的软封禁分类（`429` 不读正文直接归类；`403` 必然归类；`503` 及未跳过的 `200..399` 命中采样模式时归类）：

| 选项 | 默认值 | 行为说明 |
| :--- | :--- | :--- |
| `WithAntiBotCooldown(d)` | `30s` | 附加在 `*SoftBlockError` 上的基础冷却时长（若响应头 `Retry-After` 更长则自动取较大值） |
| `WithAntiBotMaxSampleBytes(n)` | `8192` | `resp.Body` 最大采样前缀字节数（按 UTF-8 字符边界安全截断；绝不读取或排空 `BodyStream`） |
| `WithAntiBotSkipJSON(bool)` | `true` | 对 `200..399` JSON/JS 响应（按 `Content-Type` 或去空白后 `{`/`[` 前缀识别）跳过正文关键词扫描 |
| `WithAntiBotDefer(bool)` | `true` | 在 `*SoftBlockError` 上设置 `Defer=true`，使 `Engine` 走 `NackDefer` 且不消耗 `Lease.Failures` |
| `WithAntiBotRetireSession(bool)` | `true` | 设置 `RetireSession=true`，通知 `SessionPool` 立即驱逐并轮换受损逻辑会话 |
| `WithAntiBotExtraRatePatterns(...)` | 无 | 追加匹配有界响应体采样的自定义限流正则 `*regexp.Regexp` |
| `WithAntiBotExtraBlockPatterns(...)` | 无 | 追加匹配有界响应体采样的自定义 WAF/验证码封禁正则 `*regexp.Regexp` |

## `SessionPool` 与 `IdentityMiddleware`

逻辑会话（`SessionIDMetaKey` / `CallSessionID`）将 Cookie Jar、粘性浏览器画像（`ProfilePicker`）、代理亲和性与缓存键绑定在一起。当 `SessionPool` 因 `*SoftBlockError`、HTTP `401`/`403`、`MaxErrors`（`3`）、`MaxUses` 或 `TTL`（`30m`）淘汰会话时，会向 `HTTPDownloader`、`FallbackDownloader`、`ProfilePicker` 与 `ext/tls.Downloader` 广播 `SessionEvictor.EvictSession(id)`。

`IdentityMiddleware(picker, opts...)` 基于共享 SSOT 线序（`ChromeHeaderOrder`、`FirefoxHeaderOrder`、`SafariHeaderOrder`）自动注入一致性桌面浏览器请求头（内置 Windows/macOS/Linux **Chrome 144 / 146 / 150** 画像）：

| 模式 / 选项 | 默认值 | 行为说明 |
| :--- | :--- | :--- |
| `anansi.ModeDocument` | 默认模式 | 页面导航头：`Priority: u=0, i`、`Sec-Fetch-*`、`ChromiumSecCHUA` 与 `Accept-Language` |
| `anansi.ModeFetch` | — | XHR/API 头：`Accept: */*`、`Priority: u=1, i`、`Sec-Fetch-Dest: empty`、`Sec-Fetch-Mode: cors`、`Sec-Fetch-Site`（`same-origin`/`none`）；无条件剥离仅导航头（`Upgrade-Insecure-Requests`、`Sec-Fetch-User`、`Cache-Control`） |
| `anansi.ModeTransportOnly` | — | 仅在缺省时填充最小 `User-Agent`（适用于签名 API） |
| `WithIdentityMode(mode)` | `ModeDocument` | 设置应用于非爬虫浏览器画像的默认 `RequestMode` |
| `WithOverwriteHeaders(bool)` | `false` | 默认保留调用方已显式设置的请求头；设为 `true` 时以画像默认头覆盖 |
| `WithRotateOnStatus(codes...)` | `[403]` | 命中指定状态码时自动轮换 `(proxyID, host)` 粘性画像（传入空切片可关闭） |
| `WithAcceptCHCache(cache)` | 每中间件独立 | 共享 `AcceptCHCache`，仅在 HTTPS 下重放高熵 Client Hints |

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

`ext/tls` 基于 `bogdanfinn/tls-client` 提供单引擎 `anansi.Downloader`，内置经校验的桌面 Chrome 画像（`ProfileChrome144`、`ProfileChrome146`、`ProfileChrome150`、`ProfileChrome152`、`ProfileChrome154` 及 `_PSK` 变体，`"chrome"` 默认映射至 `ProfileChrome150`）、SSOT 请求头排序、池化 gzip/deflate/brotli/zstd 解压（限制 zstd 解码窗口与内存）、重定向敏感头剥离及 `ChromiumSecCHUA` 对齐。

> [!WARNING]
> 抓取非受信任 URL 时务必配置 `exttls.WithSafeDialer(...)` 或 `exttls.WithBlockPrivateIPs(true)`。`exttls.IsTLSHandshakeError` 对 `ErrBlockedAddress` 刻意返回 `false`，防止 `FallbackDownloader` 绕过 SSRF 边界。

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

- [JS 与无头浏览器](browser-rod.md) — 按需升级至纯 Go 沙箱 JS（`ext/js`）或隐身 Chromium（`ext/rod`）
- [限速与出口调度](rate-limit-egress.md) — 将 `SoftBlockError` 的 AIMD 反馈与 `ProxyPool`、`AccountPool` 联动
- [独立客户端](client.md) — 在爬虫循环之外组合 `ext/tls` 与标准库 `FallbackDownloader`
