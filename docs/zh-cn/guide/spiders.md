# 爬虫与运行模式

**模块：** `anansi`、`ext/redis`、`ext/sql` · **GoDoc：** [pkg.go.dev/anansi](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

Anansi Spider 在四种执行拓扑下保持完全一致的 `Spider` 编写方式——从单机脚本平滑演进到多节点 Redis + SQL 分布式集群（ADR-09）。

## 四种模式对比

| 模式 | 入口方式 | 状态、扩展与恢复 | 进度与批次 |
| :--- | :--- | :--- | :--- |
| **`AirSpider`** | `NewAirSpider(s, opts...)` | 单进程；内存 Frontier/Dedup + `WithCheckpointDir` 磁盘续爬 | `RuntimeStats` |
| **分布式 `Engine`** | `NewEngine(opts...)` + `Run(ctx, s)` | 多 Worker 集群；`ext/redis` 或 `ext/sql` Frontier + 租约过期回收 | `RuntimeStats` + `/metrics` |
| **`TaskCoordinator`** | `NewTaskCoordinator(...)` + `Engine` | 多 Worker + 选主锁；持久化 `TaskStore`（`lease_until` + `ReclaimExpired`） | `SeedTask` 状态（`TaskPending`/`TaskRunning`/`TaskDone`/`TaskFailed`） |
| **`BatchCoordinator`** | `NewBatchCoordinator(...)` + `Engine` | 同 `TaskCoordinator` + `BatchStore`（`batch_version` CAS 围栏） | `BatchProgress`（`ThroughputPerSec`、`ETA`） |

## 1. `AirSpider`（单机开箱封装）

`anansi.NewAirSpider` 为 `NewEngine` 预置纯内存默认组件（`MemoryFrontier`、`HTTPDownloader`），在构造期即完成配置校验，并提供 `eng.Start(ctx)`（内部调用 `eng.Run(ctx, spider)`）。配合 `WithCheckpointDir("./checkpoints")` 即可实现单机断点续爬。

## 2. 分布式 `Engine`（`ext/redis`）

替换为 `ext/redis` 提供的分布式 SPI 后，任意数量的 Worker 进程即可共享 Mercator `Frontier`、双模式 `BloomFilter`、两阶段 `RateLimiter`、`ProxyPool` 与 `AccountPool`：

```go
package main

import (
	"context"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

func buildDistributedEngine(ctx context.Context, rdb goredis.UniversalClient, pipe anansi.Pipeline) (*anansi.Engine, error) {
	frontier, err := extredis.NewFrontier(extredis.FrontierConfig{
		Client: rdb,
		Spider: "catalog",
		Shards: 16,
	})
	if err != nil {
		return nil, err
	}

	dedup, err := extredis.NewBloomFilter(ctx, extredis.BloomConfig{
		Client:        rdb,
		Spider:        "catalog",
		Mode:          anansi.BloomAuto,
		ExpectedItems: 10_000_000,
		FPRate:        0.001,
	})
	if err != nil {
		_ = frontier.Close()
		return nil, err
	}

	limiter, err := extredis.NewRateLimiter(extredis.RateLimiterConfig{
		Client:        rdb,
		Spider:        "catalog",
		MaxInlineWait: 2 * time.Second,
	})
	if err != nil {
		_ = dedup.Close()
		_ = frontier.Close()
		return nil, err
	}

	eng := anansi.NewEngine(
		anansi.WithFrontier(frontier),
		anansi.WithFilter(dedup),
		anansi.WithRateLimiter(limiter),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           5,
			Burst:          10,
			MaxConcurrency: 8,
		})),
		anansi.WithPipeline(pipe),
		anansi.WithConcurrency(32),
		anansi.WithKeepAlive(true),
	)
	return eng, nil
}
```

> [!TIP]
> 常驻分布式 Worker 应启用 `anansi.WithKeepAlive(true)`，避免 `Frontier` 暂时为空时 `Engine` 提前退出，而是持续等待新任务到达。

## 3. 控制面协调器

依据 ADR-09，**控制面（Control Plane）** 负责持久化种子任务与周期性批次调度，**数据面（Data Plane，`Engine`）** 则专注抓取、解析、入库，并通过 `anansi.WithEventListener(coord)` 回传 `TaskEvent`（`TaskCommitted` / `TaskDeadLettered`）。

- **`TaskCoordinator`**：通过 `ClaimBatch` 认领 `SeedTask` 记录（写入 `lease_owner` 与 `lease_until`），经由 `SeedBuilder` 将每条任务展开为 1:N 个 `*anansi.Request`，利用 `TaskChildTracker` 追踪 1:N 子请求完成度、通过 `TaskLeaseExtender` 续期在途任务租约，并借助 `ReclaimExpired` 自动回收宕机节点的过期任务。
- **`BatchCoordinator`**：在 `TaskCoordinator` 之上组合 `BatchStore` 与 `DistributedLock`（`ext/redis.DistributedLock` 或 `ext/sql.MySQLDistributedLock`）。通过带 CAS 围栏校验的 `AdvanceBatch(ctx, spider, prevVersion)` 推进 `batch_version`，支持 `WithDependencyChecker` 上游依赖门禁，并暴露 `coord.Progress()`（`DoneTasks`、`FailedTasks`、`RemainingTasks`、`ThroughputPerSec`、`ETA`）。

```go
package main

import (
	"context"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
)

func buildBatchCoordinator(
	ctx context.Context,
	pg extsql.PGQueryExecutor,
	frontier anansi.Frontier,
	lock anansi.DistributedLock,
) (*anansi.BatchCoordinator, error) {
	if err := extsql.EnsurePostgresSchema(ctx, pg); err != nil {
		return nil, err
	}
	taskStore, err := extsql.NewPostgresTaskStore(pg, extsql.TaskStoreConfig{})
	if err != nil {
		return nil, err
	}
	batchStore, err := extsql.NewPostgresBatchStore(pg, extsql.BatchStoreConfig{})
	if err != nil {
		_ = taskStore.Close()
		return nil, err
	}

	coord := anansi.NewBatchCoordinator(
		anansi.BatchCoordinatorConfig{
			TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{
				Spider:          "catalog",
				PollInterval:    500 * time.Millisecond,
				ReclaimInterval: 15 * time.Second,
				TaskLeaseTTL:    2 * time.Minute,
				LowWatermark:    200,
				ClaimBatchSize:  100,
			},
			BatchInterval: 6 * time.Hour,
		},
		taskStore,
		batchStore,
		frontier,
		lock,
		func(task anansi.SeedTask) ([]*anansi.Request, error) {
			return []*anansi.Request{
				anansi.NewRequest(string(task.Payload), anansi.WithHandler("detail")),
			}, nil
		},
	)
	return coord, nil
}
```

将 `anansi.WithEventListener(coord)` 传入 `anansi.NewEngine`，并行运行 `coord.Run(ctx)` 与 `eng.Run(ctx, spider)` 即可。完整可运行接线见 [`examples/control_plane_pipeline/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/control_plane_pipeline/main.go)。

## 下一步

- [请求与路由](request-response.md) — 配置优先级、`MetaKey[T]`、`Scope` 与 Spider 钩子
- [去重与检查点](dedup-checkpoint.md) — 添加 Ack 后 Bloom 过滤器、磁盘检查点与抓取预算
- [架构设计 v5](../architecture.md) — 控制面/数据面架构图与六大系统不变量
