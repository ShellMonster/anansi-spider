# 常用工具

**模块：** `github.com/ShellMonster/anansi-spider/anansi` · **GoDoc：** [pkg.go.dev](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

零依赖根包 `github.com/ShellMonster/anansi-spider/anansi` 内置了一组高频爬虫辅助工具，用于解析浏览器 DevTools 的 cURL 命令、解析 Cookie 头、清洗 URL 追踪参数与脏文本、解析网页及相对时间，以及执行可取消的泛型重试。

## cURL 转请求（`ParseCURL`）

`anansi.ParseCURL` 可将浏览器 DevTools 的 **Copy as cURL** 命令直接解析为 `*anansi.Request`，支持 POSIX `$'...'` ANSI-C 转义、反斜杠续行（`\`）、`-X`/`--request`、`-H`/`--header`、`-b`/`--cookie`、`-A`/`--user-agent`、`-e`/`--referer`、`-u`/`--user`（Basic Auth）、`-d`/`--data*`/`--data-urlencode`、`-G`/`--get`、`-I`/`--head` 与 `--url`。调用方传入的 `RequestOption` 会在最后生效，方便覆盖处理器、请求头、超时或元数据。

> [!NOTE]
> `ParseCURL` 默认内置多层安全加固：单条命令限制为 `1 MiB`，拒绝 CR/LF 与控制字符注入，安全忽略代理/TLS/文件类参数（`-x`、`-U`、`--proxy-header`、`--socks*`）以避免代理凭证泄露至源站请求头，并对 URL 执行 `ValidateHTTPURL` 校验。

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func replayDevToolsCURL(ctx context.Context, client *anansi.Client, scope *anansi.Scope) error {
	cmd := `curl 'https://api.example.com/v1/search' -G \
		-H $'Accept: application/json' \
		-H 'X-Locale: en-US' \
		-b 'sid=abc123; theme=dark' \
		-u 'reader:token' \
		--data-urlencode 'q=go spider' \
		-x 'http://proxy-user:secret@127.0.0.1:8080'`

	req, err := anansi.ParseCURL(cmd, anansi.WithHandler("search_results"), anansi.WithTimeout(10*time.Second))
	if err != nil {
		return err
	}

	if scope != nil {
		return scope.EmitRequest(req)
	}
	resp, err := client.Do(ctx, req)
	if err != nil {
		return err
	}
	defer resp.Close()
	fmt.Printf("status=%d url=%s\n", resp.StatusCode, resp.URL)
	return nil
}
```

## Cookie 头解析（`ParseCookieHeader`）

`anansi.ParseCookieHeader` 将原始浏览器 `Cookie` 请求头字符串解析为 `[]*http.Cookie`。支持可选且不区分大小写的 `Cookie:` 前缀，自动忽略首尾分号与空片段；空字符串或纯空白输入返回 `(nil, nil)`。

```go
package main

import (
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func parseBrowserCookies() error {
	cookies, err := anansi.ParseCookieHeader("Cookie: sid=abc123; ; locale=zh_CN;")
	if err != nil {
		return err
	}
	for _, c := range cookies {
		fmt.Printf("%s=%s\n", c.Name, c.Value)
	}
	return nil
}
```

## 追踪参数剥离（`StripTrackingParams`）

`anansi.StripTrackingParams` 自动剔除常见营销与统计查询参数（`utm_*`、`fbclid`、`gclid`、`dclid`、`gbraid`、`wbraid`、`msclkid`、`mc_cid`、`mc_eid`、`spm`、`scm`、`igshid`、`yclid`、`_ga`、`_gl`、`_hsenc`、`_hsmi`、`ref_src`、`ref_url`、`si`、`vero_id`、`mkt_tok`），并支持附加自定义精确名或后缀通配符（大小写不敏感，如 `"trk_*"`）。其余查询参数顺序、路径与 `#fragment` 保持原样。

```go
package main

import (
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func canonicalizeArticleURL() error {
	raw := "https://example.com/posts/42?id=42&utm_source=feed&fbclid=xyz&spm=a1&trk_ad=9&page=2#comments"
	clean, err := anansi.StripTrackingParams(raw, "trk_*")
	if err != nil {
		return err
	}
	// 输出：https://example.com/posts/42?id=42&page=2#comments
	fmt.Println(clean)
	return nil
}
```

## 脏文本清洗（`CleanText`）

`anansi.CleanText` 会剥离不可见 Unicode 格式字符与控制字符——包括零宽空格与双向控制符（`\u200B`–`\u200F`、`\u202A`–`\u202E`、`\u2060`–`\u2064`、`\u2066`–`\u2069`）、BOM（`\uFEFF`）、软连字符（`\u00AD`）以及非空白 ASCII 控制字节——同时将不换行空格 NBSP（`\u00A0`）、全角空格（`\u3000`）、`\f`/`\v` 与连续空白折叠为单个去除首尾空白的 ASCII 空格。

```go
package main

import (
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func normalizeScrapedTitle() {
	dirty := "\uFEFF\u00A0Anansi\u200B\u00AD\u3000Spider\f\v  v5\t\n"
	// 输出："Anansi Spider v5"
	fmt.Println(anansi.CleanText(dirty))
}
```

## 网页时间解析（`ParseWebTime`）

`anansi.ParseWebTime` 内部先调用 `CleanText`，随后按序解析 10 位秒级/13 位毫秒级 Unix 时间戳、标准带时区格式（`RFC3339Nano`、`RFC1123Z`/`RFC1123`、`RFC822Z`/`RFC822`）、HTML5 本地 ISO-8601（`2006-01-02T15:04[:05]`）及 `-`/`/`/`.` 本地日期格式、中文日期（`2026年12月24日 14:30`、`12月24日 14:30`），以及中英文相对时间（`刚刚`、`3分钟前`、`昨天 14:20`、`just now`、`2 hours ago`、`yesterday`）。

通过 `WithWebTimeNow` 与 `WithWebTimeLocation` 注入基准时间与时区，可确保单元测试完全确定：

```go
package main

import (
	"fmt"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func parseArticleTimestamps() error {
	cst := time.FixedZone("CST", 8*3600)
	now := time.Date(2026, 12, 24, 15, 0, 0, 0, cst)
	opts := []anansi.WebTimeOption{anansi.WithWebTimeNow(now), anansi.WithWebTimeLocation(cst)}
	samples := []string{"2026-12-24T14:30", "1798093800000", "2026年12月24日 14:30", "昨天 14:20", "3分钟前", "2 hours ago"}
	for _, raw := range samples {
		ts, err := anansi.ParseWebTime(raw, opts...)
		if err != nil {
			return err
		}
		fmt.Printf("%s -> %s\n", raw, ts.Format(time.RFC3339))
	}
	return nil
}
```

## 泛型重试（`RetryDo[T]`）

`anansi.RetryDo[T]` 基于共享 SSOT 原语 `ExponentialBackoff`、`SleepContext` 与 `RetryAfter`，对任意 Handler、API 或存储操作执行最多 `attempts` 次（最小为 `1`）可取消重试。不可重试错误（`!anansi.IsRetryable(err)`——如 `Fatal`、`ErrDrop`、`ErrBlockedAddress`、`ErrClientClosed`、`context.Canceled`、`ErrLeaseLost`、`ErrHandlerNotFound` 及策略拒绝）会直接快速失败。

```go
package main

import (
	"context"
	"errors"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func fetchJSONWithRetry(ctx context.Context, client *anansi.Client, targetURL string) ([]byte, error) {
	return anansi.RetryDo[[]byte](ctx, 4, 200*time.Millisecond, 3*time.Second, func(ctx context.Context, _ int) ([]byte, error) {
		resp, err := client.Get(ctx, targetURL)
		if err != nil {
			return nil, err
		}
		defer resp.Close()

		switch {
		case resp.StatusCode == 429:
			return nil, anansi.Retry(errors.New("rate limited"), anansi.WithRetryAfter(time.Second))
		case resp.StatusCode == 404:
			return nil, anansi.Fatal(errors.New("resource not found"))
		case resp.StatusCode >= 500:
			return nil, errors.New("upstream server error")
		default:
			return append([]byte(nil), resp.Body...), nil
		}
	})
}
```

## 请求头排序与 `Accept-Language`

根包 `package anansi` 导出了在 `IdentityMiddleware`、`ext/tls` 与 `ext/rod` 间共享的权威浏览器线序请求头顺序与严格 RFC 9110 `Accept-Language` 解析函数：

- **`anansi.ChromeHeaderOrder()` / `anansi.FirefoxHeaderOrder()` / `anansi.SafariHeaderOrder()`**：返回各浏览器家族权威小写 HTTP/2 请求头顺序的防御性副本。
- **`anansi.ParseAcceptLanguageTags(header string) []string`**：按 RFC 9110 严格解析 `Accept-Language`，返回有序去重的有效 BCP-47 语言标签（去 `;q=`，过滤 `q=0`、`*` 与非法项）。

```go
package main

import (
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func inspectBrowserHeaderHelpers() {
	tags := anansi.ParseAcceptLanguageTags("zh-CN, zh;q=0.9, en-US;q=0.8, fr;q=0, *")
	// 输出：[zh-CN zh en-US]
	fmt.Println(tags)

	chromeOrder := anansi.ChromeHeaderOrder()
	fmt.Printf("chrome header slots=%d first=%s last=%s\n", len(chromeOrder), chromeOrder[0], chromeOrder[len(chromeOrder)-1])
}
```

## 工具速查表

| 工具 | 用途 | 相关文档 |
| :--- | :--- | :--- |
| `ExtractLinks`、`ResolveURL` | 从 HTML 提取链接并基于 `resp.URL` 解析相对路径 | [请求与路由](request-response.md) |
| `RegexFindFirst`、`RegexFindAll`、`RegexFindSubmatch` | 基于 `*anansi.Response` 的缓存正则提取辅助函数 | [请求与路由](request-response.md) |
| `ParseSitemap`、`ParseFeed` | 流式 XML Sitemap / Sitemap Index 与 RSS/Atom 订阅源解析迭代器 | [选择器与 Feed](selector-parsing.md) |
| `BuiltinUserAgents`、`ProfilePicker` | 内置浏览器 User-Agent 集合与一致性浏览器指纹画像轮换 | [反爬、会话与 TLS](anti-bot-sessions.md) |
| `ChromeHeaderOrder`、`FirefoxHeaderOrder`、`SafariHeaderOrder` | 返回各浏览器权威 HTTP/2 线序请求头排序副本（根包与 `ext/tls` 单一事实来源） | [反爬、会话与 TLS](anti-bot-sessions.md) |
| `ParseAcceptLanguageTags` | 严格 RFC 9110 `Accept-Language` BCP-47 标签提取 | [JS 与无头浏览器](browser-rod.md) |
| `RedactURL` | 在日志输出与检查前自动脱敏 URL 中的 userinfo 凭证（`user:pass@` -> `REDACTED:REDACTED@`） | [运维、CLI 与测试](ops-testing.md) |
| `ExponentialBackoff`、`SleepContext`、`WorkHoursWait` | 防溢出指数退避、可取消休眠与账号工作时段等待 | [限速与出口调度](rate-limit-egress.md) |
| `Notifier`（`Webhook*`、`Feishu*`、`DingTalk*`、`WeCom*`、`RateLimited*`） | 告警通知投递与限频健康状态告警 | [运维、CLI 与测试](ops-testing.md) |
| `FSBlobStore`（`NewFSBlobStore`） | O(1) 内存内容寻址的本地流式 Blob 存储 | [管线、增量与 Blob](pipelines-storage.md) |

## 下一步

- [选择器与 Feed](selector-parsing.md) — 多字符集 HTML 解析、JSON-LD 与面向 LLM 的 Markdown
- [运维、CLI 与测试](ops-testing.md) — 运行时监控、`cmd/anansi` 重放与离线 VCR 单元测试
- [模块与 SPI 速查](../recipes.md) — 完整 8 模块目录与哨兵错误参考
