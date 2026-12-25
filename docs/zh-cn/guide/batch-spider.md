# 批次爬虫 BatchCoordinator

**模块：** `anansi`、`ext/sql`、`ext/redis` · **可运行示例：** [`examples/control_plane_pipeline/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/control_plane_pipeline/main.go)

`BatchCoordinator` 在 `TaskCoordinator` 之上增加了周期性批次调度能力（如每小时、每日或依赖上游完成后触发）。它通过带 CAS 版本防冲突的 `AdvanceBatch` 单主推进 `batch_version`，防止迟到节点污染新批次进度，并通过 `coord.Progress()` 实时计算滑动吞吐与预计剩余时间（ETA）。

## 适用场景

- 周期性全量或增量抓取（如每 6 小时刷新价格、每日同步商品目录），每次周期对应单调递增的 `batch_version`。
- 上下游联动的采集流水线，下游爬虫需等待上游批次完成后再推进（`anansi.WithDependencyChecker`）。
- 生产监控大盘需要实时展示 `DoneTasks`、`FailedTasks`、`RemainingTasks`、`ThroughputPerSec` 与 `ETA`（亦可通过 `NewAdminHandler` 的 `/batch` 端点直接暴露）。

## 最小可运行装配

组合 `TaskStore`、`BatchStore`、`Frontier` 与 `DistributedLock`（可选 `ext/redis.NewDistributedLock` 或零 Redis 的 `ext/sql.NewMySQLDistributedLock`），随后并行运行 `coord.Run(ctx)` 与 `eng.Run(ctx, spider)`：

```go
package main

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
	goredis "github.com/redis/go-redis/v9"
)

func buildLocks(rdb goredis.UniversalClient, mysqlDB *stdsql.DB) (anansi.DistributedLock, error) {
	if rdb != nil {
		return extredis.NewDistributedLock(extredis.LockConfig{
			Client: rdb,
			Spider: "catalog",
		})
	}
	// 零 Redis 方案：基于 MySQL 会话级 GET_LOCK / RELEASE_LOCK
	return extsql.NewMySQLDistributedLock(mysqlDB)
}

func runBatchSpider(
	ctx context.Context,
	pg extsql.PGQueryExecutor,
	frontier anansi.Frontier,
	lock anansi.DistributedLock,
	spider anansi.Spider,
	pipe anansi.Pipeline,
) error {
	if err := extsql.EnsurePostgresSchema(ctx, pg); err != nil {
		return err
	}
	taskStore, err := extsql.NewPostgresTaskStore(pg, extsql.TaskStoreConfig{})
	if err != nil {
		return err
	}
	defer taskStore.Close()

	batchStore, err := extsql.NewPostgresBatchStore(pg, extsql.BatchStoreConfig{})
	if err != nil {
		return err
	}
	defer batchStore.Close()

	coord := anansi.NewBatchCoordinator(
		anansi.BatchCoordinatorConfig{
			TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{
				Spider:          spider.Name(),
				PollInterval:    500 * time.Millisecond,
				ReclaimInterval: 15 * time.Second,
				TaskLeaseTTL:    2 * time.Minute,
				LowWatermark:    200,
				ClaimBatchSize:  100,
			},
			BatchInterval:    6 * time.Hour,
			ThroughputWindow: 1 * time.Minute,
			OnBatchAdvance: func(cbCtx context.Context, batch *anansi.BatchRecord) error {
				// 新批次推进成功后，写入带 batch.Version 标记的新一轮种子任务
				return taskStore.EnqueueBatch(cbCtx, []anansi.SeedTask{
					{
						ID:           fmt.Sprintf("v%d-home", batch.Version),
						Spider:       batch.Spider,
						BatchVersion: batch.Version,
						State:        anansi.TaskPending,
						Payload:      []byte("https://example.com/catalog"),
						MaxAttempts:  3,
					},
				})
			},
		},
		taskStore,
		batchStore,
		frontier,
		lock,
		func(task anansi.SeedTask) ([]*anansi.Request, error) {
			return []*anansi.Request{
				anansi.NewRequest(string(task.Payload), anansi.WithHandler("list")),
			}, nil
		},
		anansi.WithDependencyChecker(anansi.DependencyCheckerFunc(func(_ context.Context) (bool, error) {
			// 返回 false 可暂缓批次推进，等待上游任务完成
			return true, nil
		})),
	)

	eng := anansi.NewEngine(
		anansi.WithFrontier(frontier),
		anansi.WithPipeline(pipe),
		anansi.WithEventListener(coord),
		anansi.WithConcurrency(16),
		anansi.WithKeepAlive(true),
	)
	defer eng.Close()

	coordCtx, cancelCoord := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = coord.Run(coordCtx)
	})
	defer func() {
		cancelCoord()
		wg.Wait()
	}()

	return eng.Run(ctx, spider)
}
```

## `BatchCoordinatorConfig` 配置项

| 字段 / 选项 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `TaskCoordinatorConfig` | *（内嵌）* | 继承全部 `TaskCoordinator` 配置（`Spider`、`LockTTL`、`TaskLeaseTTL`、`LowWatermark`、`ClaimBatchSize`） |
| `BatchInterval` | `1h` | 距离当前批次 `StartedAt` 至少经过该间隔且任务全部完成后，才推进至 `version + 1` |
| `ThroughputWindow` | `1m` | 计算滑动吞吐 `ThroughputPerSec` 与 `ETA` 的时间窗口 |
| `DependencyChecker` | `nil` | `AdvanceBatch` 前执行的上游依赖检查（亦可通过 `anansi.WithDependencyChecker` 传入） |
| `OnBatchAdvance` | `nil` | 主节点成功推进批次后触发的回调——适合为新一轮批次注入 `SeedTask` |

## 进度查询、CAS 防冲突与运维集成

随时调用 `coord.Progress()` 获取实时进度快照，或将其直接挂载到只读 `anansi.NewAdminHandler`：

```go
package main

import (
	"fmt"
	"net/http"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func inspectAndExposeBatch(eng *anansi.Engine, coord *anansi.BatchCoordinator) http.Handler {
	p := coord.Progress()
	fmt.Printf("batch v%d: done=%d failed=%d remaining=%d rate=%.2f/s eta=%s\n",
		p.Version, p.DoneTasks, p.FailedTasks, p.RemainingTasks, p.ThroughputPerSec, p.ETA)

	return anansi.NewAdminHandler(
		anansi.WithAdminEngine(eng),
		anansi.WithAdminBatchCoordinator(coord),
	)
}
```

- **CAS `batch_version` 版本防冲突**：`BatchStore.AdvanceBatch(ctx, spider, prevVersion)` 仅在数据库中当前版本等于 `prevVersion` 时原子递增，并发或过期主节点会收到 `extsql.ErrBatchVersionConflict`。
- **从节点进度一致性**：`TaskCoordinator` 会将 `SeedTask.BatchVersion` 写入请求元数据，数据面回传的 `TaskEvent` 跨节点携带该版本号，确保任意非主 Worker 都能把进度精确累加到对应批次。
- **共享单主锁**：`BatchCoordinator` 在内嵌 `TaskCoordinator` 的主节点心跳循环内执行 `SyncAndMaybeAdvance`，无需额外争抢第二把分布式锁。
- **MySQL 锁连接卫生**：使用 `extsql.NewMySQLDistributedLock` 时，`Renew` 会在绑定连接上校验 `IS_USED_LOCK(?) = CONNECTION_ID()`，异常时通过 `driver.ErrBadConn` 立即驱逐连接，防止遗留会话锁。

> [!TIP]
> 在 `NewAdminHandler` 上传入 `anansi.WithAdminBatchCoordinator(coord)` 后，`GET /batch` 自动返回 JSON 格式的 `BatchProgress` 快照，`GET /metrics` 也会同步暴露 Prometheus 批次指标。

## 下一步

- [运维、CLI 与混沌测试](/zh-cn/reference/ops-testing.md) — 暴露 `/healthz`、`/stats`、`/batch`、`/metrics` 与死信重放 CLI
- [任务爬虫 TaskCoordinator](task-spider.md) — 深入了解 `SeedTask` 状态机、`TaskChildTracker` 与 `ReclaimExpired`
- [架构设计 v5](/zh-cn/reference/architecture.md) — 查阅完整控制面/数据面设计规范（ADR-09）与六大系统不变量
