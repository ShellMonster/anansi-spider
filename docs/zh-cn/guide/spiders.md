# 爬虫与运行模式

**模块：** `anansi`、`ext/redis`、`ext/sql` · **GoDoc：** [pkg.go.dev/anansi](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

无论从单机脚本起步，还是演进到多节点 Redis + SQL 分布式集群，Anansi Spider 的 `Spider` 业务代码写法始终保持一致，无需重写任何解析逻辑（ADR-09）。

## 四种模式对比

| 模式 | 入口方式 | 状态、扩展与恢复 | 进度与批次 |
| :--- | :--- | :--- | :--- |
| **`AirSpider`** | `NewAirSpider(s, opts...)` | 单进程运行；内存队列与去重 + `WithCheckpointDir` 磁盘断点续爬 | `RuntimeStats` |
| **分布式 `Engine`** | `NewEngine(opts...)` + `Run(ctx, s)` | 多 Worker 集群；`ext/redis` 或 `ext/sql` 队列 + 超时租约自动回收 | `RuntimeStats` + `/metrics` |
| **`TaskCoordinator`** | `NewTaskCoordinator(...)` + `Engine` | 多 Worker + 选主锁；持久化 `TaskStore`（`lease_until` + `ReclaimExpired`） | `SeedTask` 状态（`TaskPending`/`TaskRunning`/`TaskDone`/`TaskFailed`） |
| **`BatchCoordinator`** | `NewBatchCoordinator(...)` + `Engine` | 继承 `TaskCoordinator` + `BatchStore`（`batch_version` CAS 版本防冲突） | `BatchProgress`（`ThroughputPerSec`、`ETA`） |

## 1. `AirSpider`（单机开箱封装）

`anansi.NewAirSpider` 为 `NewEngine` 预置了纯内存默认组件（`MemoryFrontier`、`HTTPDownloader`），在初始化阶段即可校验配置合法性，并提供 `eng.Start(ctx)` 一键启动（内部调用 `eng.Run(ctx, spider)`）。加上 `WithCheckpointDir("./checkpoints")` 即可在单机模式下实现断点续爬。

## 2. 分布式 `Engine`（`ext/redis`）

换入 `ext/redis` 的分布式后端后，任意数量的 Worker 节点即可共享 Mercator `Frontier`、双模式 `BloomFilter`、两阶段 `RateLimiter`、`ProxyPool` 与 `AccountPool`：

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
> 常驻型分布式 Worker 建议开启 `anansi.WithKeepAlive(true)`，避免队列暂时为空时 `Engine` 提前退出，而是持续待命等待新任务下发。

## 3. 控制面协调器

按照 ADR-09 的控制面/数据面分离原则，**控制面（Control Plane）** 负责持久化种子任务与周期性批次推进，**数据面（Data Plane，`Engine`）** 则专心负责下载、解析与入库，并通过 `anansi.WithEventListener(coord)` 将 `TaskEvent`（`TaskCommitted` / `TaskDeadLettered`）回传给控制面。

- **`TaskCoordinator`**：通过 `ClaimBatch` 认领 `SeedTask`（写入 `lease_owner` 与 `lease_until`），经由 `SeedBuilder` 将单条任务展开为 1:N 个 `*anansi.Request`；内置 `TaskChildTracker` 追踪所有子请求的完成进度，`TaskLeaseExtender` 自动为长耗时任务续租，`ReclaimExpired` 则回收宕机节点的超时任务。
- **`BatchCoordinator`**：在 `TaskCoordinator` 之上组合 `BatchStore` 与 `DistributedLock`（支持 `ext/redis.DistributedLock` 或零 Redis 的 `ext/sql.MySQLDistributedLock`）。通过带 CAS 版本防冲突的 `AdvanceBatch(ctx, spider, prevVersion)` 推进 `batch_version`，支持 `WithDependencyChecker` 上游依赖检查，并暴露 `coord.Progress()`（`DoneTasks`、`FailedTasks`、`RemainingTasks`、`ThroughputPerSec`、`ETA`）。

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

将 `anansi.WithEventListener(coord)` 传入 `anansi.NewEngine`，并行启动 `coord.Run(ctx)` 与 `eng.Run(ctx, spider)` 即可。完整可运行代码见 [`examples/control_plane_pipeline/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/control_plane_pipeline/main.go)。

## 下一步

- [请求、表单与路由](request-response.md) — 请求选项、`MetaKey[T]`、`Scope` 与生命周期钩子
- [去重与断点续爬](dedup-checkpoint.md) — 配置 Ack 后 Bloom 去重、磁盘断点续爬与抓取预算
- [架构设计 v5](../architecture.md) — 查阅控制面/数据面架构图与六大系统不变量
