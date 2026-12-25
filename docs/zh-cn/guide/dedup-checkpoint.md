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

### 选择自定义去重 `Filter`（Set、Bloom、Redis BloomAuto 与 ExpireFilter）

通过 `anansi.WithFilter(...)` 挂载任意 `anansi.Filter`（后传入选项覆盖前面的 `WithMemoryDedup` / `WithMemoryBloomDedup`）：

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

func selectDedupFilter(ctx context.Context, mode string, rdb goredis.UniversalClient) (anansi.Filter, error) {
	switch mode {
	case "memory-set":
		// 64 分片精确内存集合（适合 <= 50 万 URL）
		return anansi.NewMemorySetFilter(), nil

	case "memory-bloom":
		// 紧凑 64 分片纯 Go Bloom 过滤器（100 万 URL、fp=0.001 仅占约 2.09 MiB）
		return anansi.NewMemoryBloomFilter(1_000_000, 0.001)

	case "redis-bloom":
		// 分布式双模式 Bloom：首次探测 RedisBloom 并在 :dedup:meta 固化（ADR-11）
		return extredis.NewBloomFilter(ctx, extredis.BloomConfig{
			Client:        rdb,
			Spider:        "catalog",
			Mode:          anansi.BloomAuto,
			ExpectedItems: 5_000_000,
			FPRate:        0.001,
		})

	case "redis-expire":
		// 滑动窗口 TTL ZSET 去重，URL 在 24 小时后自动恢复可重抓状态
		return extredis.NewExpireFilter(extredis.ExpireFilterConfig{
			Client: rdb,
			Spider: "catalog",
			TTL:    24 * time.Hour,
		})

	default:
		return nil, fmt.Errorf("unknown dedup filter mode %q", mode)
	}
}
```

## 单机断点续爬检查点（`WithCheckpointDir`）

将 `MemoryFrontier` 中的待抓 URL、活跃分桶冷却截止时间与 `MemorySetFilter` / `MemoryBloomFilter` 状态以原子 `WireEnvelope` 文件持久化到 `<dir>/checkpoint.json`（`0700`/`0600` 权限，临时文件 + `fsync` + 原子重命名）：

- 按周期自动保存（`WithCheckpointInterval`，默认 `30s`），并在优雅关停时自动落盘一次。
- 严格**先导出** `CheckpointFrontier.ExportPending()` 与可选的 `CheckpointCooldownFrontier.ExportBucketCooldowns(now)`（持久化至 `CheckpointSnapshot.BucketCooldowns`），**再导出** `CheckpointFilter.ExportCheckpoints()`，避免并发的 `InFlight -> Ack -> Filter.AddBatch` 切换产生状态空洞。
- 使用同一 `WithCheckpointDir` 重启后，`Engine` 自动恢复待抓队列、历史去重状态以及尚未过期的 `CheckpointSnapshot.BucketCooldowns`（经 `Frontier.CooldownBucket` 写回），确保暂停/重启后不会立即重新冲击仍在冷却中的域名。

在**分布式环境**下，`ext/redis.Frontier` + `ext/redis.BloomFilter` 以及关系型 `ext/sql` 队列（`PostgresFrontier` / `MySQLFrontier`）本身即持久化待抓请求与分桶冷却状态，重启 Worker 后会自动回收过期租约继续抓取。

## 深度边界、优先级与 `CrawlBudget`

- **`WithMaxDepth(n)`**：在 `Frontier.PushBatch` 与 `Filter` **之前**的发射边界，拒绝 `RequestDepth(req) > n` 的种子与子请求。
- **`WithDepthPriority(delta)`**：按 `childDepth * delta` 调整子请求 `Priority`（由于较小 `Priority` 先执行，正 `delta` 为广度优先 BFS，负 `delta` 为深度优先 DFS）。
- **`WithCrawlBudget(CrawlBudget{MaxRequests, MaxItems, MaxDuration})`**：在高并发下实时执行生产级止损阈值。任一正阈值触发后，`Engine` 立即进入**阶段一优雅关停**（`Engine.Stop()`，不变量 6），在途任务安全排空，未弹出队列的 URL 完整保留在 `Frontier` 中以备续爬。

### 完整两轮断点续爬示例（`WithCheckpointDir` + `WithCrawlBudget` + `WithMaxDepth`）

在下面这个两轮运行流程中，第一轮触发 `CrawlBudget{MaxRequests: 2}` 后安全关停，将剩余待抓 URL 与 Ack 后 Bloom 去重状态原子落盘到 `<checkpointDir>/checkpoint.json`；第二轮打开同一 `WithCheckpointDir`，自动跳过已 Ack 的 URL 并续爬完成剩余任务：

```go
package main

import (
	"context"
	"fmt"
	"iter"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type PageRecord struct {
	URL   string `anansi:"url,unique"`
	Depth int    `anansi:"depth"`
}

func (PageRecord) TableName() string { return "pages" }

type ResumableSpider struct {
	seeds []string
}

func (ResumableSpider) Name() string { return "resumable-docs" }

func (s ResumableSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs(s.seeds, anansi.WithHandler("page"))
}

func (ResumableSpider) Register(r *anansi.Router) {
	r.Handle("page", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		for _, link := range anansi.ExtractLinks(resp) {
			if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("page"))); err != nil {
				return err
			}
		}
		return scope.EmitItem[PageRecord](PageRecord{
			URL:   resp.URL,
			Depth: anansi.RequestDepth(resp.Request),
		})
	})
}

func runBoundedPhase(
	ctx context.Context,
	spider anansi.Spider,
	checkpointDir string,
	outDir string,
	maxRequests int64,
) (anansi.StatsSnapshot, error) {
	pipe := anansi.NewJSONLPipeline(outDir)
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(4),
		anansi.WithMemoryBloomDedup(100_000, 0.001),
		anansi.WithCheckpointDir(checkpointDir),
		anansi.WithCheckpointInterval(10*time.Second),
		anansi.WithMaxDepth(2),
		anansi.WithDepthPriority(10), // 正值为 BFS；负值为 DFS
		anansi.WithCrawlBudget(anansi.CrawlBudget{
			MaxRequests: maxRequests,
			MaxDuration: 5 * time.Minute,
		}),
		anansi.WithPipeline(pipe),
	)
	if err != nil {
		return anansi.StatsSnapshot{}, err
	}
	defer eng.Close()

	if err := eng.Start(ctx); err != nil {
		return anansi.StatsSnapshot{}, err
	}
	return eng.Stats(), pipe.Close()
}

func runTwoPhaseResumableCrawl(ctx context.Context, checkpointDir, outDir string) error {
	spider := ResumableSpider{
		seeds: []string{
			"https://example.com/docs/1",
			"https://example.com/docs/2",
			"https://example.com/docs/3",
			"https://example.com/docs/4",
		},
	}

	// 第一轮：完成 2 个请求后安全停机，并持久化待抓 Frontier 与 Bloom 去重状态
	run1, err := runBoundedPhase(ctx, spider, checkpointDir, outDir, 2)
	if err != nil {
		return err
	}
	fmt.Printf("run 1: downloads=%d items=%d\n", run1.DownloadsTotal, run1.ItemsSaved)

	// 第二轮：复用同一 checkpointDir，跳过已 Ack URL 并继续抓完剩余队列
	run2, err := runBoundedPhase(ctx, spider, checkpointDir, outDir, 50)
	if err != nil {
		return err
	}
	fmt.Printf("run 2: downloads=%d items=%d\n", run2.DownloadsTotal, run2.ItemsSaved)
	return nil
}
```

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

func buildSpiderWithOptInRobots(spider anansi.Spider, pipe anansi.Pipeline) (*anansi.Engine, error) {
	// RobotsGuard 默认严格关闭；仅当需要启用 RFC 9309 /robots.txt 校验时，
	// 显式构造并传入 WithRobotsGuard。
	robots := anansi.NewRobotsGuard(
		anansi.WithRobotsUserAgent("AnansiBot/1.0"),
		anansi.WithRobotsTTL(time.Hour),
		anansi.WithRobotsFailOpen(true),
		anansi.WithRobotsRespectCrawlDelay(true),
	)

	return anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(8),
		anansi.WithMemoryBloomDedup(1_000_000, 0.001),
		anansi.WithCheckpointDir("./checkpoints"),
		anansi.WithMaxDepth(3),
		anansi.WithCrawlBudget(anansi.CrawlBudget{
			MaxRequests: 10_000,
			MaxItems:    5_000,
			MaxDuration: 30 * time.Minute,
		}),
		anansi.WithRobotsGuard(robots),
		anansi.WithPipeline(pipe),
	)
}
```
