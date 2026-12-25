# Batch Spider (`BatchCoordinator`)

**Modules:** `anansi`, `ext/sql`, `ext/redis` · **Runnable Example:** [`examples/control_plane_pipeline/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/control_plane_pipeline/main.go)

`BatchCoordinator` builds on `TaskCoordinator` to drive recurring scheduled crawl cycles (hourly, daily, or dependency-gated). It coordinates single-leader batch advancement via CAS-fenced `batch_version` increments (`AdvanceBatch`), prevents stale stragglers from corrupting newer batches, and computes live rolling throughput and ETA via `coord.Progress()`.

## When to Use `BatchCoordinator`

- Recurring full or incremental crawls (e.g. price refreshes every 6 hours, daily catalog syncs) where each run has a monotonic `batch_version`.
- Multi-stage pipelines where a downstream spider must wait for an upstream batch to finish (`anansi.WithDependencyChecker`).
- Production monitoring dashboards that need live `DoneTasks`, `FailedTasks`, `RemainingTasks`, `ThroughputPerSec`, and `ETA` (also exposed at `/batch` by `NewAdminHandler`).

## Minimal Runnable Wiring

Wire `TaskStore`, `BatchStore`, `Frontier`, and a `DistributedLock` (`ext/redis.NewDistributedLock` or zero-Redis `ext/sql.NewMySQLDistributedLock`), then start `coord.Run(ctx)` alongside `eng.Run(ctx, spider)`:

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
	// Zero-Redis alternative using MySQL session-scoped GET_LOCK / RELEASE_LOCK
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
				// Enqueue fresh SeedTasks tagged with batch.Version for the new cycle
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
			// Return false to hold batch advancement until upstream jobs finish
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

## `BatchCoordinatorConfig` Options

| Field / Option | Default | Purpose |
| :--- | :--- | :--- |
| `TaskCoordinatorConfig` | *(embedded)* | All `TaskCoordinator` settings (`Spider`, `LockTTL`, `TaskLeaseTTL`, `LowWatermark`, `ClaimBatchSize`) |
| `BatchInterval` | `1h` | Minimum elapsed time since `BatchRecord.StartedAt` before advancing to `version + 1` |
| `ThroughputWindow` | `1m` | Rolling window over which `ThroughputPerSec` and `ETA` are computed |
| `DependencyChecker` | `nil` | Optional gate checked before `AdvanceBatch` (also configurable via `anansi.WithDependencyChecker`) |
| `OnBatchAdvance` | `nil` | Callback invoked on the leader right after `AdvanceBatch` succeeds — ideal for seeding the new batch |

## Progress Tracking, CAS Fencing & Admin Integration

Query live progress at any time with `coord.Progress()` or mount it directly on `anansi.NewAdminHandler`:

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

- **CAS `batch_version` fencing**: `BatchStore.AdvanceBatch(ctx, spider, prevVersion)` updates the batch row atomically only when `version == prevVersion`, returning `extsql.ErrBatchVersionConflict` on concurrent or stale leaders.
- **Follower consistency**: `TaskCoordinator` stamps `SeedTask.BatchVersion` onto each built request's metadata so Data Plane `TaskEvent`s carry `BatchVersion` across nodes, allowing non-leader workers to update `BatchStore.UpdateProgress` against the exact batch version.
- **Single shared leader lock**: `BatchCoordinator` runs `SyncAndMaybeAdvance` inside the embedded `TaskCoordinator`'s leader tick — never acquiring a second lock.
- **MySQL lock hygiene**: When using `extsql.NewMySQLDistributedLock`, `Renew` verifies `IS_USED_LOCK(?) = CONNECTION_ID()` on the pinned session and evicts tainted connections via `driver.ErrBadConn` so MySQL drops orphaned session locks immediately.

> [!TIP]
> With `anansi.WithAdminBatchCoordinator(coord)` mounted on `NewAdminHandler`, `GET /batch` returns the JSON `BatchProgress` snapshot and `GET /metrics` exports Prometheus batch gauges automatically.

## Next Steps

- [Ops, CLI & Testing](/reference/ops-testing.md) — Expose `/healthz`, `/stats`, `/batch`, `/metrics`, and replay DLQ records
- [Task Spider](task-spider.md) — Deep dive into `SeedTask` states, `TaskChildTracker`, and `ReclaimExpired`
- [Architecture v5](/reference/architecture.md) — Full Control Plane / Data Plane specification (ADR-09) and Six System Invariants
