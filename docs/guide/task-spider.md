# Task Spider (`TaskCoordinator`)

**Modules:** `anansi`, `ext/sql`, `ext/redis` · **Runnable Example:** [`examples/control_plane_pipeline/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/control_plane_pipeline/main.go)

`TaskCoordinator` turns a PostgreSQL or MySQL table (`anansi_seed_tasks`) into a durable, crash-recoverable Control Plane seed queue (ADR-09). Whenever `Frontier` depth drops below `LowWatermark`, the leader claims pending `SeedTask` rows, expands each into 1:N `*anansi.Request`s via `SeedBuilder`, and settles each task to `TaskDone` or `TaskFailed` when Data Plane workers emit `TaskEvent`s.

## When to Use `TaskCoordinator`

- Seed tasks are inserted asynchronously by upstream services, cron jobs, or message consumers into PostgreSQL or MySQL.
- You need auditable per-task status (`TaskPending`, `TaskRunning`, `TaskDone`, `TaskFailed`), `Attempts` tracking, and `LastError` diagnostics in SQL.
- You need crash-safe lease recovery (`lease_until` + `ReclaimExpired`) and accurate 1:N fan-out completion tracking (`TaskChildTracker`) across multiple worker pods.

## Minimal Runnable Wiring

Initialize the SQL schema, construct `PostgresTaskStore` (or `MySQLTaskStore`), wire `NewTaskCoordinator`, attach `anansi.WithEventListener(coord)` to `Engine`, and run `coord.Run(ctx)` alongside `eng.Run(ctx, spider)`:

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

	// Seed durable tasks (idempotent by task ID)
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
		lock, // pass nil for single-instance leader mode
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
> When using `TaskCoordinator`, leave `Spider.Seed` empty (`return func(func(*anansi.Request, error) bool) {}`) and pass `anansi.WithKeepAlive(true)` to `anansi.NewEngine` so workers wait for the coordinator to pump tasks.

## `TaskCoordinatorConfig` Options

| Field | Default | Purpose |
| :--- | :--- | :--- |
| `Spider` | *(required)* | Namespace matching `SeedTask.Spider` and `Engine` spider name |
| `Owner` | Auto UUIDv7 | Unique leader/worker identifier stamped into `lease_owner` |
| `LockKey` | `"anansi:leader:" + Spider` | Key acquired on `DistributedLock` for single-leader control loop |
| `LockTTL` | `15s` | Leader lock lease TTL (renewed automatically every `LockTTL / 3`) |
| `PollInterval` | `1s` | Interval between `PumpOnce` checks (also backoff when awaiting leader lock) |
| `ReclaimInterval` | `10s` | Interval for `ReclaimExpired` sweeping expired `lease_until` rows |
| `TaskLeaseTTL` | `60s` | Initial `lease_until` duration set by `ClaimBatch` (extended every `TaskLeaseTTL / 3`) |
| `LowWatermark` | `100` | `PumpOnce` only claims tasks when `Frontier.Stats().Ready < LowWatermark` |
| `ClaimBatchSize` | `50` | Maximum `SeedTask` rows claimed per `ClaimBatch` call |
| `Filter` | `nil` | Optional `anansi.Filter` to skip already-crawled requests before pushing |
| `PolicyProvider` | `nil` | Optional policy used to resolve `Request.BucketKey` during `PumpOnce` |
| `Logger` | `slog.Default()` | Structured logger for lease, pump, and reclaim warnings |

## `SeedTask` Lifecycle & Crash Recovery

| State | Meaning & Transition |
| :--- | :--- |
| `anansi.TaskPending` | Ready to be claimed by `ClaimBatch` (`FOR UPDATE SKIP LOCKED` in PostgreSQL/MySQL) |
| `anansi.TaskRunning` | Claimed with `LeaseOwner` and `LeaseUntil = now + TaskLeaseTTL`; `Attempts` incremented |
| `anansi.TaskDone` | All 1:N requests built from the task committed (`TaskCommitted`) and settled via `MarkDone` |
| `anansi.TaskFailed` | A child request dead-lettered (`TaskDeadLettered`), `SeedBuilder` returned an error, or expired retries exhausted `MaxAttempts` |

- **1:N `SeedBuilder` fan-out**: Returning multiple `*anansi.Request`s for one `SeedTask` stamps `RootTaskID = task.ID` and internal fan-out metadata automatically. `TaskDone` is recorded only after all N child requests commit; if your `TaskStore` implements `anansi.TaskChildTracker`, multi-node fan-out countdowns stay durable across workers.
- **Long-running lease renewal**: While requests from a claimed task remain in flight, `TaskCoordinator` automatically calls `ExtendClaimed` every `TaskLeaseTTL / 3` when `TaskStore` implements `anansi.TaskLeaseExtender`.
- **Automatic crash recovery**: Every `ReclaimInterval`, `ReclaimExpired` resets expired `TaskRunning` rows (`lease_until <= now`) back to `TaskPending` if `Attempts < MaxAttempts`, or marks them `TaskFailed` once retries are exhausted.
- **MySQL swap-in**: Replace `EnsurePostgresSchema` + `NewPostgresTaskStore` with `extsql.EnsureMySQLSchema(ctx, db)` + `extsql.NewMySQLTaskStore(db, extsql.TaskStoreConfig{})`, and pair with `extsql.NewMySQLDistributedLock(db)` for a zero-Redis Control Plane.

## Next Steps

- [Batch Spider](batch-spider.md) — Add scheduled recurring crawl cycles, `batch_version` CAS fencing, and ETA progress
- [Distributed Engine](distributed-spider.md) — Configure shared `ext/redis` or `ext/sql` `Frontier` and `RateLimiter`
- [Execution Modes & Topology](/reference/execution-modes.md) — Review Control Plane vs. Data Plane architecture (ADR-09)
