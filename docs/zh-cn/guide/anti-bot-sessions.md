# 软封禁、会话与 TLS 指纹

现代目标站点经常返回 **HTTP 200** 的 WAF 挑战页、验证码拦截或静默风控响应，而不是标准的 `429`/`503` 状态码。Anansi Spider 将响应分类、粘性会话淘汰、一致性浏览器请求头与 JA3/Akamai HTTP/2 TLS 指纹模拟端到端串联。

## 软封禁分类与 `Validator` 后置观测顺序

在 `Engine` 中，并发槽会在 `Downloader.Download` 结束后立即释放（不变量 1），随后 **`Validator.Validate` 严格在 `EgressPlanner.ObserveOutcome`、`AccountPool.Report` 与 `SessionPool.RecordOutcome` 之前执行**。

无论是在 `ResponseClassifierMiddleware` 还是 Spider 的 `Validator` 中返回 `*anansi.SoftBlockError`，都会通知所有下游池该响应属于软封禁：

- **可重试且允许降级**：`*SoftBlockError` 解包为 `*RetryError`（不会被误判为本地策略拒绝）。
- **保留失败预算的延迟退避（`WithSoftBlockDefer(true)`）**：当 `*SoftBlockError` 开启 `Defer` 时，`Engine` 通过 `NackDefer` 延迟重排（不递增 `Lease.Failures`，不变量 3），并在直连请求时冷却对应分桶；单条请求的连续延迟次数受 `anansi.WithMaxThrottleDefers(n)`（默认 `50`）上限约束，超限后进入死信处理。
- **代理与 AIMD 惩罚**：`ObserveOutcome` 标记 `SoftBlock: true`，降低代理 EWMA 评分并触发冷却，同时在 `MemoryRateLimiter` 与 `ext/redis.RateLimiter` 中执行 AIMD 乘性降速与 TAT 后推。
- **会话自动淘汰**：默认立即淘汰当前逻辑会话（`WithSoftBlockRetireSession(true)`）。

### 内置 `AntiBotClassifierMiddleware`（默认 JSON 安全）

无需手写 WAF 关键词匹配，可直接挂载 `anansi.AntiBotClassifierMiddleware(opts...)`（在 `ResponseClassifierMiddleware` 内封装 `anansi.NewAntiBotClassifier(opts...)`）：

- **默认 JSON 安全**：`WithAntiBotSkipJSON(true)` 会跳过对 `200..399` JSON/JavaScript 响应（按 `Content-Type` 或去除 BOM/空白后的 `{`/`[` 前缀识别）的正文关键词扫描，且绝不读取或排空 `resp.BodyStream`。
- **状态码分类与有界 UTF-8 安全采样**：`429` 不读取或采样 `resp.Body`，直接归类为 `"rate limited"`；`403` 必然触发分类，最多采样前 `WithAntiBotMaxSampleBytes` 字节（默认 `8192`，按 UTF-8 字符边界安全截断）并匹配限流模式以区分 `"rate limited"` 或 `"blocked"`；`503` 及未被跳过的 `200..399` 响应仅在该有界采样命中限流或封禁短语/正则时才分类（可通过 `WithAntiBotExtraRatePatterns` 与 `WithAntiBotExtraBlockPatterns` 扩展）。
- **延迟退避与冷却默认值**：默认 `WithAntiBotCooldown(30*time.Second)`（若响应头 `Retry-After` 更长则自动取较大值）、`WithAntiBotDefer(true)`（设置 `WithSoftBlockDefer(true)`）及 `WithAntiBotRetireSession(true)`。

## `SessionPool`、`SessionEvictor` 与 `IdentityMiddleware`

逻辑会话（`SessionIDMetaKey` / `CallSessionID`）将 Cookie Jar、粘性浏览器画像（`ProfilePicker`）、代理亲和性与缓存键绑定在一起。当 `SessionPool` 因 `*SoftBlockError`、HTTP `401`/`403`，或达到 `MaxErrors`（默认 `3`）、`MaxUses`、`TTL`（默认 `30m`）淘汰会话时，会向所有已注册的 `SessionEvictor` 广播 `EvictSession(sessionID)`：

- `anansi.HTTPDownloader`（清理该会话对应的 Cookie Jar）
- `anansi.FallbackDownloader`（向底层各下载器扇出 `EvictSession`）
- `anansi.ProfilePicker`（解除粘性 `BrowserProfile` 绑定）
- `ext/tls.Downloader`（清除池化 TLS 客户端及其会话 Cookie）

`IdentityMiddleware(picker)` 会基于内置画像池（含 Windows/macOS/Linux 桌面端 **Chrome 144 / 146 / 150**，`CategoryChrome`）自动注入风格一致的浏览器请求头（`User-Agent`、`ChromiumSecCHUA` GREASE 请求头、`Sec-Fetch-*`、`Accept-Language` 与 RFC 9218 `Priority`）：

- **SSOT 线序请求头排序**：根包 `BrowserProfile` 与 `ext/tls` 共享权威排序函数 `anansi.ChromeHeaderOrder()`、`anansi.FirefoxHeaderOrder()` 与 `anansi.SafariHeaderOrder()`。
- **`ModeDocument`、`ModeFetch` 与 `ModeTransportOnly`**：对于非爬虫类浏览器画像（`profile.Kind != ProfileCrawler`），`ModeDocument` 默认写入 `Priority: u=0, i` 与页面导航 Fetch Metadata（`Sec-Fetch-*`），`ModeFetch` 默认写入 `Accept: */*`、`Priority: u=1, i`、`Sec-Fetch-Dest: empty`、`Sec-Fetch-Mode: cors` 与 `Sec-Fetch-Site`（当 `Referer` 与请求共享 `CanonicalOrigin` 时为 `same-origin`，否则为 `none`）；两种模式默认均保留调用方已设置的请求头，仅在启用 `WithOverwriteHeaders(true)` 时覆盖，而 `ModeFetch` 会无条件剥离仅导航头（`Upgrade-Insecure-Requests`、`Sec-Fetch-User`、`Cache-Control`）。`ModeTransportOnly` 面向签名 API 仅在缺省时设置最小 `User-Agent`。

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

也可以随时调用 `tlsDL.EvictSession(sessionID)` 手动驱逐指定会话。

## 分布式 `CooldownStore` 与 `HostBreaker` 联动

如需在多 Worker 副本与进程重启之间共享主机指数退避冷却状态，将分布式 `anansi.CooldownStore` 注入 `anansi.NewHostBreaker(anansi.WithBreakerCooldownStore(store))`：

| 后端 | 构造函数 | 表结构 / 核心机制 |
| :--- | :--- | :--- |
| **Redis**（`ext/redis`） | `extredis.NewCooldownStore(rdb, spider, opts...)` | 集群安全键 `{anansi:<spider>:cooldown}:<sha256(host)>`，Lua 原子单调更新截止时间与 `PEXPIRE` |
| **PostgreSQL**（`ext/sql`） | `extsql.NewPostgresCooldownStore(pgPool, spider, opts...)` | `EnsurePostgresCooldownSchema`（`anansi_host_cooldowns`），单调 `GREATEST` Upsert |
| **MySQL 8+**（`ext/sql`） | `extsql.NewMySQLCooldownStore(mysqlDB, spider, opts...)` | `EnsureMySQLCooldownSchema`（`anansi_host_cooldowns`），单调 `GREATEST` Upsert + 死锁重试 |

```go
package main

import (
	"context"
	stdsql "database/sql"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
	goredis "github.com/redis/go-redis/v9"
)

func buildEngineWithDistributedAntiBot(
	ctx context.Context,
	spider anansi.Spider,
	rdb goredis.UniversalClient,
	mysqlDB *stdsql.DB,
) (*anansi.Engine, func(), error) {
	var (
		store   anansi.CooldownStore
		cleanup func()
	)
	if rdb != nil {
		rs, err := extredis.NewCooldownStore(rdb, spider.Name())
		if err != nil {
			return nil, nil, err
		}
		store = rs
		cleanup = func() { _ = rs.Close() }
	} else {
		if err := extsql.EnsureMySQLCooldownSchema(ctx, mysqlDB); err != nil {
			return nil, nil, err
		}
		ms, err := extsql.NewMySQLCooldownStore(mysqlDB, spider.Name())
		if err != nil {
			return nil, nil, err
		}
		store = ms
		cleanup = func() { _ = ms.Close() }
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
			anansi.AntiBotClassifierMiddleware(
				anansi.WithAntiBotCooldown(20*time.Second),
				anansi.WithAntiBotDefer(true),
			),
		),
	)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return eng, func() {
		_ = eng.Close()
		cleanup()
	}, nil
}
```

## 浏览器 TLS/HTTP2 指纹模拟（`ext/tls`）

`ext/tls` 基于 `bogdanfinn/tls-client` 提供单引擎 `anansi.Downloader`，内置经校验的桌面 Chrome 画像（`ProfileChrome144`、`ProfileChrome146`、`ProfileChrome150`、`ProfileChrome152`、`ProfileChrome154` 及 `_PSK` 变体，`"chrome"` 默认映射至 `ProfileChrome150`）、SSOT 请求头排序（`ChromeHeaderOrder`/`FirefoxHeaderOrder`/`SafariHeaderOrder`）、与标准下载器对齐的 `SafeDialer` SSRF 防护、池化 gzip/deflate/brotli/zstd 解压（对 zstd 限制解码窗口与内存）、重定向敏感头剥离以及 `ChromiumSecCHUA` 对齐能力。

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
