# 去重与断点续爬

**模块：** `anansi`、`ext/redis`、`ext/sql` · **GoDoc：** [pkg.go.dev/anansi](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

Anansi Spider 从底层保障崩溃安全、断点续爬与抓取边界可控，将 Ack 后去重、原子 `WireEnvelope` 断点文件、深度限制、抓取预算以及按需开启的 `robots.txt` 校验有机结合。

## Ack 后去重（不变量 4）

去重分为两个层次：

1. **活跃队列去重（`Request.FilterRepeat = true`）**：防止相同 `fp1:` 指纹在待抓队列或 `InFlight` 在途集合中重复堆积。
2. **历史 `Filter` 去重（按需显式开启）**：入队前先经 `Filter.ContainsBatch` 过滤，且**严格在 `Frontier.AckBatch` 成功后**才写入 `Filter.AddBatch`（不变量 4）。即使 Worker 在解析或入库中途崩溃，该 URL 仍会被重试，绝不会静默丢失。

| 实现 | 作用域 | 内存占用 / 行为 |
| :--- | :--- | :--- |
| `anansi.WithMemoryDedup()` / `MemorySetFilter` | 单机 | 64 分片精确 `map[string]struct{}` |
| `anansi.WithMemoryBloomDedup(n, fp)` / `MemoryBloomFilter` | 单机 | 64 分片 Bloom（100 万 URL 仅占 `2.09 MiB`，约 `2.2 B/URL`，`fp=0.001`） |
| `ext/redis.BloomFilter`（`anansi.BloomAuto`） | 分布式 | 首次探测并固化于 `:dedup:meta`（`COMMAND INFO BF.MADD`），后端不匹配时立即报错（ADR-11） |
| `ext/redis.BloomFilter`（`anansi.BloomNative`） | 分布式 | 单分片上限 64 MiB 的分片 `SETBIT` Lua 位图（兼容任意标准 Redis） |
| `ext/redis.BloomFilter`（`anansi.BloomRedisStack`） | 分布式 | 独立 `:bf:stack` 键上的原生 RedisBloom `BF.*` 指令 |
| `ext/redis.ExpireFilter` | 分布式 | 基于滑动窗口 TTL ZSET 的周期性重抓去重 |

> [!NOTE]
> 由于 Ack 后去重在故障恢复或高并发汇聚场景下提供至少一次（at-least-once）投递保证，所有内置 `ext/sql` 与 `ext/mongo` 管线默认使用幂等 Upsert/Ignore（不变量 5），并自带批内唯一键去重。如需跨轮次比对内容变化，可叠加 [`DeltaPipeline`](pipelines-storage.md)。

### 选择自定义去重 `Filter`

通过 `anansi.WithFilter(...)` 挂载任意 `anansi.Filter` 实现（后传入的选项会覆盖前面的 `WithMemoryDedup` / `WithMemoryBloomDedup`）：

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
		return anansi.NewMemorySetFilter(), nil
	case "memory-bloom":
		return anansi.NewMemoryBloomFilter(1_000_000, 0.001)
	case "redis-bloom":
		return extredis.NewBloomFilter(ctx, extredis.BloomConfig{
			Client:        rdb,
			Spider:        "catalog",
			Mode:          anansi.BloomAuto,
			ExpectedItems: 5_000_000,
			FPRate:        0.001,
		})
	case "redis-expire":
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

## 断点续爬（Checkpoint）

`anansi.WithCheckpointDir(dir)` 会把 `MemoryFrontier` 待抓队列、活跃分桶冷却截止时间以及 `MemorySetFilter` / `MemoryBloomFilter` 状态原子落盘到 `<dir>/checkpoint.json`（`0700`/`0600` 权限，采用临时文件 + `fsync` + 原子重命名）：

- 按固定周期自动保存（`WithCheckpointInterval`，默认 `30s`），并在优雅关停时自动落盘。
- 严格**先导出** `CheckpointFrontier.ExportPending()` 与 `CheckpointCooldownFrontier.ExportBucketCooldowns(now)`，**再导出** `CheckpointFilter.ExportCheckpoints()`，杜绝并发 `InFlight -> Ack -> Filter.AddBatch` 切换期间出现状态空洞。
- 使用同一 `WithCheckpointDir` 重启后，`Engine` 会自动恢复待抓队列、历史去重集合以及尚未过期的 `BucketCooldowns`（通过 `Frontier.CooldownBucket` 写回）。

在**分布式部署**下，`ext/redis.Frontier` + `ext/redis.BloomFilter` 以及关系型 `ext/sql` 队列（`PostgresFrontier` / `MySQLFrontier`）本身就是持久化存储，重启 Worker 后过期租约会自动回收续抓。

## 深度边界与 `CrawlBudget`

- **`WithMaxDepth(n)`**：在进入 `Frontier.PushBatch` 与 `Filter` **之前**的发射边界，直接拦截 `RequestDepth(req) > n` 的种子与子请求。
- **`WithDepthPriority(delta)`**：按 `childDepth * delta` 动态调整子请求 `Priority`（正值为 BFS 广度优先，负值为 DFS 深度优先，因为 `Priority` 越小越先抓取）。
- **`WithCrawlBudget(CrawlBudget{MaxRequests, MaxItems, MaxDuration})`**：在高并发下实时管控抓取上限。任一正阈值命中后，`Engine` 立刻进入**阶段一优雅关停**（`Engine.Stop()`，不变量 6），在途任务安全收尾，尚未出队的 URL 完整保留在 `Frontier` 中供后续续爬。

<details class="anansi-fold">
<summary>展开完整两轮断点续爬示例（102 行）</summary>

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

</details>

## 按需开启 `robots.txt`（默认关闭）

> [!IMPORTANT]
> **`RobotsGuard` 默认严格关闭。** 除非显式传入 `anansi.WithRobotsGuard(...)`，否则 Anansi Spider 不会发起任何 `/robots.txt` 请求。

显式开启后，`RobotsGuard` 会在 `AccountPool.Acquire`、`SessionPool.Acquire`、`EgressPlanner.Plan` 与 `AcquireSlot` **之前**完成 RFC 9309 规则校验：

- 通过 `singleflight` 合并并发 `/robots.txt` 拉取，响应体上限 `500 KiB`（RFC 9309 §2.5），并缓存在 `MemoryRobotsStore`（默认上限 4,096 个 Origin）或 `ext/redis.RobotsStore` 中。
- 遇到临时网络拉取失败默认放行（`WithRobotsFailOpen(true)`），但 SSRF 拦截 `ErrBlockedAddress` 始终严格拒绝（fail-closed）。
- 可通过 `WithRobotsRespectCrawlDelay(true)` 在占用并发槽之前遵守 `Crawl-delay`。被规则禁止的 URL 会直接返回 `ErrRobotsDisallowed`，绝不消耗重试次数或误伤代理与账号池。

```go
package main

import (
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func buildSpiderWithOptInRobots(spider anansi.Spider, pipe anansi.Pipeline) (*anansi.Engine, error) {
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

## 下一步

- [数据入库与文件下载](pipelines-storage.md) — 搭配幂等 SQL/Mongo Upsert 与 `DeltaPipeline`
- [限速与代理池](rate-limit-egress.md) — 配置 GCRA 限速、代理池与登录态账号租约
- [运维、CLI 与混沌测试](/zh-cn/reference/ops-testing.md) — 使用 `cmd/anansi inspect` 检查断点文件并验证离线续爬
