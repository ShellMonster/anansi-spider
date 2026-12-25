# 常见问题

**参考：** [模块、SPI 与错误速查](/zh-cn/reference/modules-spi.md) · [架构设计 v5](/zh-cn/reference/architecture.md)

汇总 Anansi Spider 最常见的设计取舍说明与线上排查指南。

## 为什么 `robots.txt` 默认关闭？

> [!IMPORTANT]
> `RobotsGuard` **默认严格关闭**。除非显式传入 `anansi.WithRobotsGuard(...)`，否则框架不会发起任何 `/robots.txt` 请求。

大量爬虫任务面向内网系统、合作方 API 或已获授权的站点，默认先请求 `/robots.txt` 不仅增加额外 RTT，还容易惊动目标 WAF。需要遵循 RFC 9309 协议（含可选 `Crawl-delay`）时，显式传入 `anansi.WithRobotsGuard(anansi.NewRobotsGuard(...))` 即可。详见 [去重与断点续爬](dedup-checkpoint.md)。

## 为什么访问本地服务会报 `ErrBlockedAddress`？

为防 SSRF 攻击，`anansi.SafeDialer` 默认拦截本地回环（`127.0.0.0/8`、`::1`）、RFC 1918 私网段（`10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`）、链路本地与云元数据端点（`169.254.169.254`）、未指定地址及组播地址——且同时约束 3xx 重定向跳转、`TargetIP` 指定与 `ext/rod` Chromium 的所有子资源请求。

> [!WARNING]
> 访问本地测试服务或受信任内网主机时，应精确放行所需网段，切勿全局关闭 SSRF 防护。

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

## 为什么带登录态的响应没有命中缓存？

`MemoryResponseCacheMiddleware` 与 `ext/redis.ResponseCache` 共用同一套 SSOT 缓存守卫（`anansi.IsCacheableRequest` / `anansi.IsCacheableResponse`）：

- 携带 `Authorization`、`Cookie`、`Proxy-Authorization`、自定义认证头，或附带 `AccountIDMetaKey` / `SessionIDMetaKey` 的请求默认跳过缓存，避免私有数据在不同账号间串读。
- 带有 `Set-Cookie` 响应头或 `BodyStream` 流式响应体的结果永不写入缓存。

若确需按账号或会话隔离缓存，可显式开启：
- 内存缓存：`anansi.MemoryResponseCacheMiddleware(ttl, anansi.WithResponseCacheAuthenticated(true))`
- Redis 缓存：`extredis.ResponseCacheMiddleware(cfg, extredis.WithCacheAuthenticated(true))`

## 为什么去重池在 Ack 后才写入？

这是**不变量 4（仅在 Ack 后去重）**的硬性约束。如果在请求下载、解析或入库完成前就提前写入 BloomFilter，一旦 Worker 崩溃或数据库短暂抖动，该 URL 就会被永久标记为“已抓过”导致静默丢数据。

严格在 `Frontier.AckBatch` 成功后才更新 `Filter`，可保证至少一次（at-least-once）投递；配合 `ext/sql` 与 `ext/mongo` 的**不变量 5（默认幂等 Upsert/Ignore）**，即使偶尔发生重放也不会写入重复数据。

## 如何从断点恢复已停止的任务？

- **单机模式（`AirSpider`）**：配置 `anansi.WithCheckpointDir("./checkpoints")`。收到 `SIGINT`/`SIGTERM`、调用 `eng.Stop()` 或命中 `WithCrawlBudget` 触发优雅关停时，待抓队列、分桶冷却与去重状态会原子落盘至 `./checkpoints/checkpoint.json`，以同一目录重启即可无缝续爬。
- **分布式模式（`ext/redis` / `ext/sql`）**：`ext/redis.Frontier`、`ext/redis.BloomFilter` 及 `ext/sql` 的 `Frontier`/`TaskStore`/`BatchStore` 均天然持久化，重启 Worker 后过期租约会自动回收重抓。

## 为什么 WAF 拦截页没有惩罚代理或触发降级？

- **HTTP 200 软封禁挑战页**：若未配置分类器，返回 200 的 WAF 挑战页会被 `EgressPlanner` 当作正常成功响应。挂载 `anansi.AntiBotClassifierMiddleware(...)` 或在 `Validator` 中返回 `anansi.SoftBlock(...)`，即可自动惩罚代理、触发 AIMD 降速，并通知 `SessionPool` 淘汰受损会话。
- **策略拒绝错误（`ErrBlockedAddress`、`ErrHostNotAllowed`、`ErrDisallowedContentType`、`ErrRobotsDisallowed`）**：刻意归类为不可降级、不可重试（`IsNonFallbackError`），防止 `FallbackDownloader` 绕过安全边界。

## 本地预览与 GitHub Pages 部署

在仓库根目录直接启动零依赖本地 HTTP 服务：

```bash
python3 -m http.server -d docs 3000
# 浏览器打开 http://localhost:3000
```

无需 GitHub Actions 即可发布到 GitHub Pages：
1. 打开仓库 **Settings → Pages**。
2. 在 **Build and deployment** 中将 **Source** 设为 **Deploy from a branch**。
3. 选择分支 **`main`** 与目录 **`/docs`**，点击 **Save**。
4. `docs/.nojekyll` 会确保 GitHub Pages 正常托管 `_sidebar.md` 与 `_navbar.md`。

## 下一步

- [快速上手](quickstart.md) — 两分钟内跑通你的第一个 `AirSpider`
- [模块、SPI 与错误速查](/zh-cn/reference/modules-spi.md) — 查阅完整预定义错误表与工作区测试命令
- [运维、CLI 与混沌测试](/zh-cn/reference/ops-testing.md) — 使用 `cmd/anansi` 排查死信、断点文件与 VCR 录制磁带
