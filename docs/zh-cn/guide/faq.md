# 常见问题与排障

汇总 Anansi Spider 最常见的设计决策疑问与运行时错误排查方法。

## 为什么 `robots.txt` 默认关闭？

与 `feapder` 一致，Anansi Spider 将 `robots.txt` 治理设为**显式按需开启**。大量合法场景面向内部服务、合作方 API 或已授权端点，默认额外请求 `/robots.txt` 既会增加延迟，也可能意外触发目标 WAF 规则。

当需要遵循 RFC 9309 规范（含可选 `Crawl-delay`）时，显式传入 `anansi.WithRobotsGuard(anansi.NewRobotsGuard(...))` 即可。详见 [去重、检查点与抓取预算](dedup-checkpoint.md)。

## 为什么访问 `localhost` 或内网 IP 会返回 `ErrBlockedAddress`？

为防止 SSRF，`anansi.SafeDialer` 默认拦截回环地址（`127.0.0.0/8`、`::1`）、RFC 1918 私有网段（`10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`）、链路本地与云元数据端点（`169.254.169.254`）、未指定地址及组播地址——且覆盖 3xx 重定向跳转、`TargetIP` 覆盖与 `ext/rod` Chromium 子资源请求。

面向本地测试服务或受信任内网主机时，应精确放行所需网段，而不是全局关闭 SSRF 防护：

```go
package main

import (
	"net/netip"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func localSafeDialer() *anansi.SafeDialer {
	return anansi.NewSafeDialer(
		anansi.WithAllowLoopback(true),
		// 或仅放行指定内网网段：
		anansi.WithAllowedCIDRs(netip.MustParsePrefix("10.20.0.0/16")),
	)
}
```

## 为什么带认证头或 `Set-Cookie` 的响应没有被缓存？

`MemoryResponseCacheMiddleware` 与 `ext/redis.ResponseCache` 共用同一套 SSOT 缓存守卫（`anansi.IsCacheableRequest` / `anansi.IsCacheableResponse`）：

- 携带 `Authorization`、`Cookie`、`Proxy-Authorization`、自定义认证头，或设置了 `AccountIDMetaKey` / `SessionIDMetaKey` 的请求默认跳过缓存，避免私有数据在不同用户或账号间串用。
- 包含 `Set-Cookie` 响应头或 `BodyStream` 流式响应体的结果永不缓存。

如果业务确实需要按账号/会话隔离缓存，可显式开启：
- 内存缓存：`anansi.MemoryResponseCacheMiddleware(ttl, anansi.WithResponseCacheAuthenticated(true))`
- Redis 缓存：`extredis.ResponseCacheMiddleware(cfg, extredis.WithCacheAuthenticated(true))`

## 为什么 `Filter.AddBatch` 要在 `Frontier.AckBatch` *之后* 执行？

这是**不变量 4（仅在 Ack 后去重）**的要求。如果在请求下载、解析或写入数据库之前就提前写入 BloomFilter，一旦 Worker 崩溃或下游管线短暂抖动，该 URL 将被永久标记为“已抓取”从而丢失数据。

严格在 `Frontier.AckBatch` 成功后才更新 `Filter`，能够提供至少一次（at-least-once）的数据安全保证；配合 `ext/sql` 与 `ext/mongo` 的**不变量 5（默认幂等 Upsert/Ignore）**，即使在宕机重试或高并发扇入下出现极少量重复投递，也不会产生重复行。

## 如何从主动停止或触发抓取预算的任务断点续爬？

- **单机模式（`AirSpider`）**：配置 `anansi.WithCheckpointDir("./checkpoints")`。当 `Engine` 收到 `SIGINT`/`SIGTERM`、调用 `eng.Stop()` 或命中 `WithCrawlBudget` 进入优雅关停时，待抓队列与历史去重状态会原子落盘至 `./checkpoints/checkpoint.json`。以同一 `WithCheckpointDir` 重启即可自动续爬。
- **分布式模式（`ext/redis` / `ext/sql`）**：`ext/redis.Frontier`、`ext/redis.BloomFilter` 以及 `ext/sql` 的 `TaskStore`/`BatchStore` 本身已持久化。重启 Worker 后会自动回收过期的 `:inflight` 与 `lease_until` 租约，从断点继续推进。

## 为什么 `403`/WAF 页面污染了代理池，或者没有触发降级？

- **HTTP 200 WAF 挑战页**：若未做业务分类，HTTP 200 拦截页会被 `EgressPlanner` 视作正常成功。请通过 `ResponseClassifierMiddleware` 或 `Validator` 返回 `anansi.SoftBlock(...)`，使 `ObserveOutcome` 惩罚对应代理、触发 AIMD 降速，并经由 `SessionPool`（`SessionEvictor`）淘汰受损会话。
- **策略拒绝错误（`ErrBlockedAddress`、`ErrHostNotAllowed`、`ErrDisallowedContentType`、`ErrRobotsDisallowed`）**：有意归类为不可降级且不可重试（`IsNonFallbackError`），防止 `FallbackDownloader` 通过切换其他下载器绕过安全策略边界。

## 如何在本地预览文档并部署到 GitHub Pages？

在仓库根目录直接启动零依赖本地 HTTP 服务：

```bash
python3 -m http.server -d docs 3000
# 浏览器打开 http://localhost:3000
```

零 GitHub Actions 直接发布到 GitHub Pages：
1. 打开仓库 **Settings → Pages**。
2. 在 **Build and deployment** 中将 **Source** 设为 **Deploy from a branch**。
3. 分支选择 **`main`**、目录选择 **`/docs`**，点击 **Save**。
4. 仓库内置的 `docs/.nojekyll` 会确保 GitHub Pages 直接提供 `_sidebar.md` 与 `_navbar.md`。
