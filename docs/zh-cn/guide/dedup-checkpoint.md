# 去重、检查点与抓取预算

Anansi Spider 面向崩溃安全、可断点续爬与有界抓取而设计——将 Ack 后去重与原子 `WireEnvelope` 检查点、深度控制、抓取预算以及严格按需开启的 `robots.txt` 治理组合在一起。

## Ack 后去重（不变量 4）

去重分为两个层次：

1. **活跃队列去重（`Request.FilterRepeat = true`）**：防止相同的 `fp1:` 指纹在待抓队列或 `InFlight` 集合中重复堆积。
2. **历史 `Filter` 去重（显式按需开启）**：入队前调用 `Filter.ContainsBatch` 过滤，且**严格在 `Frontier.AckBatch` 成功后**执行 `Filter.AddBatch`（不变量 4）。即使 Worker 在解析或管线刷盘中途崩溃，该 URL 仍会被重试而不会被永久吞掉。

| 实现 | 作用域 | 内存占用 / 行为 |
| :--- | :--- | :--- |
| `anansi.WithMemoryDedup()` / `MemorySetFilter` | 单机 | 64 分片精确 `map[string]struct{}` |
| `anansi.WithMemoryBloomDedup(n, fp)` / `MemoryBloomFilter` | 单机 | 64 分片 Bloom（100 万 URL 仅占 `2.09 MiB` / `2.2 B/URL`，`fp=0.001`） |
| `ext/redis.BloomFilter`（`anansi.BloomAuto`） | 分布式 | 首次探测并固化于 `:dedup:meta`（`COMMAND INFO BF.MADD`），后端不匹配时快速失败（ADR-11） |
| `ext/redis.BloomFilter`（`anansi.BloomNative`） | 分布式 | 单分片 64 MiB 上限的分片 `SETBIT` Lua 位图（兼容标准 Redis） |
| `ext/redis.BloomFilter`（`anansi.BloomRedisStack`） | 分布式 | 独立 `:bf:stack` 键上的原生 RedisBloom `BF.*` 指令 |
| `ext/redis.ExpireFilter` | 分布式 | 基于滑动窗口 TTL ZSET 的周期性重抓去重 |

> **数据库行级去重（`ext/sql` 与 `ext/mongo`）**：由于 Ack 后去重在故障恢复或高并发多路扇入下提供至少一次（at-least-once）投递保证，所有内置 SQL/Mongo 管线默认采用幂等 Upsert/Ignore（不变量 5），并在写入前执行批内唯一键去重（`ext/sql` 可避免 PostgreSQL `SQLSTATE 21000` 与 MySQL 单批重复键错误）。如需跨轮次内容变更去重，可叠加 [`DeltaPipeline`](pipelines-storage.md)。

## 单机断点续爬检查点（`WithCheckpointDir`）

将 `MemoryFrontier` 中的待抓 URL 与 `MemorySetFilter` / `MemoryBloomFilter` 状态以原子 `WireEnvelope` 文件持久化到 `<dir>/checkpoint.json`（`0700`/`0600` 权限，临时文件 + `fsync` + 原子重命名）：

- 按周期自动保存（`WithCheckpointInterval`，默认 `30s`），并在优雅关停时自动落盘一次。
- 严格**先导出** `CheckpointFrontier.ExportPending()` **再导出** `CheckpointFilter.ExportCheckpoints()`，避免并发的 `InFlight -> Ack -> Filter.AddBatch` 切换产生状态空洞。
- 使用同一 `WithCheckpointDir` 重启后，`Engine` 自动恢复待抓队列与历史去重状态。

在**分布式环境**下，`ext/redis.Frontier` 与 `ext/redis.BloomFilter` 本身即持久化在 Redis 中，重启 Worker 后会自动回收过期的 `:inflight` 租约继续抓取。

## 深度边界、优先级与 `CrawlBudget`

- **`WithMaxDepth(n)`**：在 `Frontier.PushBatch` 与 `Filter` **之前**的发射边界，拒绝 `RequestDepth(req) > n` 的种子与子请求。
- **`WithDepthPriority(delta)`**：按 `childDepth * delta` 调整子请求 `Priority`（由于较小 `Priority` 先执行，正 `delta` 为广度优先 BFS，负 `delta` 为深度优先 DFS）。
- **`WithCrawlBudget(CrawlBudget{MaxRequests, MaxItems, MaxDuration})`**：在高并发下实时执行生产级止损阈值。任一正阈值触发后，`Engine` 立即进入**阶段一优雅关停**（`Engine.Stop()`，不变量 6），在途任务安全排空，未弹出队列的 URL 完整保留在 `Frontier` 中以备续爬。

## 按需开启的 `robots.txt` 治理（默认关闭）

> **`RobotsGuard` 默认严格关闭。** 除非显式传入 `anansi.WithRobotsGuard(...)`，否则 Anansi Spider 不会发送任何 `/robots.txt` 请求。

显式开启后，`RobotsGuard` 会在 `AccountPool.Acquire`、`SessionPool.Acquire`、`EgressPlanner.Plan` 与 `AcquireSlot` **之前**执行 RFC 9309 规则评估：

- 通过 `singleflight` 合并 `/robots.txt` 拉取，响应体上限 `500 KiB`（RFC 9309 §2.5），缓存于 `MemoryRobotsStore`（默认上限 4,096 个 Origin）或 `ext/redis.RobotsStore`。
- 瞬时网络拉取错误默认放行（`WithRobotsFailOpen(true)`），而 SSRF `ErrBlockedAddress` 始终严格拦截（fail-closed）。
- 可通过 `WithRobotsRespectCrawlDelay(true)` 在获取并发槽前遵守 `Crawl-delay`。被规则禁止的 URL 直接返回 `ErrRobotsDisallowed`，不会消耗重试预算或污染出口池。

```go
package main

import (
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func buildBoundedResumableSpider(spider anansi.Spider, pipe anansi.Pipeline) (*anansi.Engine, error) {
	robots := anansi.NewRobotsGuard(
		anansi.WithRobotsUserAgent("AnansiBot/1.0"),
		anansi.WithRobotsTTL(time.Hour),
		anansi.WithRobotsRespectCrawlDelay(true),
	)

	return anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(8),
		anansi.WithMemoryBloomDedup(1_000_000, 0.001),
		anansi.WithCheckpointDir("./checkpoints"),
		anansi.WithCheckpointInterval(30*time.Second),
		anansi.WithMaxDepth(3),
		anansi.WithDepthPriority(-10), // 负值为 DFS；正值为 BFS
		anansi.WithCrawlBudget(anansi.CrawlBudget{
			MaxRequests: 10_000,
			MaxItems:    5_000,
			MaxDuration: 30 * time.Minute,
		}),
		// 显式开启 RFC 9309 robots.txt（不传入则默认关闭）：
		anansi.WithRobotsGuard(robots),
		anansi.WithPipeline(pipe),
	)
}
```
