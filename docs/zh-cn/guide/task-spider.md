# 任务爬虫 TaskCoordinator

**模块：** `anansi`、`ext/sql`、`ext/redis` · **可运行示例：** [`examples/control_plane_pipeline/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/control_plane_pipeline/main.go)

`TaskCoordinator` 将 PostgreSQL 或 MySQL 数据表（`anansi_seed_tasks`）转变为可持久化、支持宕机恢复的控制面种子队列（ADR-09）。每当 `Frontier` 就绪队列深度低于 `LowWatermark` 时，主节点批量认领待执行 `SeedTask`，通过 `SeedBuilder` 展开为 1:N 个 `*anansi.Request`，并在数据面回传 `TaskEvent` 后原子更新任务状态为 `TaskDone` 或 `TaskFailed`。

## 适用场景

- 种子任务由上游业务系统、定时任务或消息队列异步写入 PostgreSQL / MySQL。
- 需要在数据库中清晰审计每条种子的执行状态（`TaskPending`、`TaskRunning`、`TaskDone`、`TaskFailed`）、重试次数（`Attempts`）与错误原因（`LastError`）。
- 要求多节点部署下的租约超时自动回收（`lease_until` + `ReclaimExpired`）以及 1:N 子请求扇出的精确完成追踪（`TaskChildTracker`）。

## 最小可运行装配

初始化 SQL 表结构，创建 `PostgresTaskStore`（或 `MySQLTaskStore`），构建 `NewTaskCoordinator`，通过 `anansi.WithEventListener(coord)` 绑定到 `Engine`，再并行启动 `coord.Run(ctx)` 与 `eng.Run(ctx, spider)`：

```go
package main

import (
	"context"
	"sync"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
)

func runTaskSpider(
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

	// 幂等写入持久化种子任务（按任务 ID 去重）
	if err := taskStore.EnqueueBatch(ctx, []anansi.SeedTask{
		{
			ID:          "sku-1001",
			Spider:      spider.Name(),
			State:       anansi.TaskPending,
			Payload:     []byte("https://example.com/products/1001"),
			MaxAttempts: 3,
		},
	}); err != nil {
		return err
	}

	coord := anansi.NewTaskCoordinator(
		anansi.TaskCoordinatorConfig{
			Spider:          spider.Name(),
			PollInterval:    500 * time.Millisecond,
			ReclaimInterval: 15 * time.Second,
			TaskLeaseTTL:    2 * time.Minute,
			LowWatermark:    200,
			ClaimBatchSize:  50,
		},
		taskStore,
		frontier,
		lock, // 单实例模式下可直接传 nil
		func(task anansi.SeedTask) ([]*anansi.Request, error) {
			return []*anansi.Request{
				anansi.NewRequest(string(task.Payload), anansi.WithHandler("detail")),
			}, nil
		},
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

> [!NOTE]
> 使用 `TaskCoordinator` 时，应将 `Spider.Seed` 留空（`return func(func(*anansi.Request, error) bool) {}`），并在 `anansi.NewEngine` 上开启 `anansi.WithKeepAlive(true)`，让 Worker 持续等待协调器泵送任务。

## `TaskCoordinatorConfig` 配置项

| 字段 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `Spider` | *（必填）* | 爬虫命名空间，需与 `SeedTask.Spider` 和 `Engine` 保持一致 |
| `Owner` | 自动生成 UUIDv7 | 写入 `lease_owner` 的当前节点唯一标识 |
| `LockKey` | `"anansi:leader:" + Spider` | 在 `DistributedLock` 上争抢的选主锁键名 |
| `LockTTL` | `15s` | 选主锁租约时长（后台每 `LockTTL / 3` 自动续约） |
| `PollInterval` | `1s` | `PumpOnce` 轮询间隔（未抢到主锁时亦作退避间隔） |
| `ReclaimInterval` | `10s` | 调用 `ReclaimExpired` 扫描超时 `lease_until` 任务的间隔 |
| `TaskLeaseTTL` | `60s` | `ClaimBatch` 写入的初始 `lease_until` 时长（每 `TaskLeaseTTL / 3` 自动续租） |
| `LowWatermark` | `100` | 仅当 `Frontier.Stats().Ready < LowWatermark` 时才触发 `PumpOnce` 补水 |
| `ClaimBatchSize` | `50` | 单次 `ClaimBatch` 最多认领的 `SeedTask` 条数 |
| `Filter` | `nil` | 可选 `anansi.Filter`，在入队前预先跳过已抓取过的请求 |
| `PolicyProvider` | `nil` | 可选限速策略，用于在 `PumpOnce` 阶段解析 `Request.BucketKey` |
| `Logger` | `slog.Default()` | 输出锁续约、任务泵送与回收告警的结构化日志器 |

## `SeedTask` 生命周期与宕机恢复

| 状态 | 含义与流转规则 |
| :--- | :--- |
| `anansi.TaskPending` | 待执行；由 `ClaimBatch` 通过 `FOR UPDATE SKIP LOCKED` 原子认领 |
| `anansi.TaskRunning` | 执行中；写入 `LeaseOwner` 与 `LeaseUntil = now + TaskLeaseTTL`，同时递增 `Attempts` |
| `anansi.TaskDone` | 该任务展开的全部 1:N 请求均已提交（`TaskCommitted`），由 `MarkDone` 完结 |
| `anansi.TaskFailed` | 任一子请求进入死信（`TaskDeadLettered`）、`SeedBuilder` 返回错误或超时重试耗尽 `MaxAttempts` |

- **1:N `SeedBuilder` 扇出追踪**：一条 `SeedTask` 返回多个 `*anansi.Request` 时，协调器会自动打标 `RootTaskID = task.ID` 与扇出计数。只有全部 N 个子请求都提交成功才会标记 `TaskDone`；当 `TaskStore` 实现 `anansi.TaskChildTracker` 时，跨节点的 1:N 倒计时同样持久化不丢。
- **长任务自动续租**：在请求仍排队或执行期间，若 `TaskStore` 实现 `anansi.TaskLeaseExtender`，`TaskCoordinator` 每 `TaskLeaseTTL / 3` 自动调用 `ExtendClaimed` 延长租约。
- **宕机自动回收**：每隔 `ReclaimInterval`，`ReclaimExpired` 将 `lease_until <= now` 的过期 `TaskRunning` 行重置回 `TaskPending`（`Attempts < MaxAttempts`），若已达上限则置为 `TaskFailed`。
- **MySQL 零 Redis 方案**：将 `EnsurePostgresSchema` + `NewPostgresTaskStore` 替换为 `extsql.EnsureMySQLSchema(ctx, db)` + `extsql.NewMySQLTaskStore(db, extsql.TaskStoreConfig{})`，再搭配 `extsql.NewMySQLDistributedLock(db)` 即可完全不依赖 Redis。

## 下一步

- [批次爬虫 BatchCoordinator](batch-spider.md) — 增加周期性批次调度、`batch_version` CAS 版本防冲突与 ETA 进度统计
- [分布式爬虫 Engine](distributed-spider.md) — 组合共享 `ext/redis` 或 `ext/sql` `Frontier` 与 `RateLimiter`
- [运行模式与拓扑选型](/zh-cn/reference/execution-modes.md) — 查阅控制面与数据面分离架构（ADR-09）
