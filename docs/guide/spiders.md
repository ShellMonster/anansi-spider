# Spiders & Modes

**Modules:** `anansi`, `ext/redis`, `ext/sql` · **GoDoc:** [pkg.go.dev/anansi](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

Anansi Spider keeps your `Spider` handlers identical across four execution topologies — from an in-process script to a multi-node Redis + SQL cluster (ADR-09).

## Mode Comparison

| Mode | Entry Point | State, Scaling & Recovery | Progress & Cycles |
| :--- | :--- | :--- | :--- |
| **`AirSpider`** | `NewAirSpider(s, opts...)` | Single process; in-memory Frontier/Dedup + `WithCheckpointDir` disk resume | `RuntimeStats` |
| **Distributed `Engine`** | `NewEngine(opts...)` + `Run(ctx, s)` | Multi-worker cluster; `ext/redis` or `ext/sql` Frontier + lease expiry recovery | `RuntimeStats` + `/metrics` |
| **`TaskCoordinator`** | `NewTaskCoordinator(...)` + `Engine` | Multi-worker + leader lock; durable `TaskStore` (`lease_until` + `ReclaimExpired`) | `SeedTask` states (`TaskPending`/`TaskRunning`/`TaskDone`/`TaskFailed`) |
| **`BatchCoordinator`** | `NewBatchCoordinator(...)` + `Engine` | Same as `TaskCoordinator` + `BatchStore` (`batch_version` CAS fencing) | `BatchProgress` (`ThroughputPerSec`, `ETA`) |

## 1. `AirSpider` (Single-Node)

`anansi.NewAirSpider` pre-configures `NewEngine` with in-memory defaults (`MemoryFrontier`, `HTTPDownloader`), validates configuration upfront, and exposes `eng.Start(ctx)` (calling `eng.Run(ctx, spider)`). Pair with `WithCheckpointDir("./checkpoints")` for crash-safe single-node resumes.

## 2. Distributed `Engine` (`ext/redis`)

Swap in Redis-backed SPIs from `ext/redis` so any number of worker processes share the Mercator `Frontier`, dual `BloomFilter`, two-phase `RateLimiter`, `ProxyPool`, and `AccountPool`:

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
> Enable `anansi.WithKeepAlive(true)` on long-running distributed workers so the `Engine` stays alive waiting for new work instead of exiting when `Frontier` is temporarily empty.

## 3. Control Plane Coordinators

In ADR-09, the **Control Plane** manages durable seed tasks and recurring crawl batches while the **Data Plane** (`Engine`) only fetches, parses, persists, and emits `TaskEvent` (`TaskCommitted` / `TaskDeadLettered`) via `anansi.WithEventListener(coord)`.

- **`TaskCoordinator`**: Claims `SeedTask` rows (`ClaimBatch` sets `lease_owner` and `lease_until`), expands each task into 1:N `*anansi.Request`s via `SeedBuilder`, tracks 1:N child completion (`TaskChildTracker`), renews active task leases (`TaskLeaseExtender`), and reclaims crashed workers via `ReclaimExpired`.
- **`BatchCoordinator`**: Wraps `TaskCoordinator` with a `BatchStore` and `DistributedLock` (`ext/redis.DistributedLock` or `ext/sql.MySQLDistributedLock`). Uses CAS-fenced `AdvanceBatch(ctx, spider, prevVersion)` to increment `batch_version`, supports upstream gating via `WithDependencyChecker`, and exposes `coord.Progress()` (`DoneTasks`, `FailedTasks`, `RemainingTasks`, `ThroughputPerSec`, `ETA`).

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

Pass `anansi.WithEventListener(coord)` to `anansi.NewEngine` and run `coord.Run(ctx)` alongside `eng.Run(ctx, spider)`. See the full runnable wiring in [`examples/control_plane_pipeline/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/control_plane_pipeline/main.go).

## Next Steps

- [Requests & Routing](request-response.md) — Configure priorities, `MetaKey[T]`, `Scope`, and spider hooks
- [Dedup & Checkpoints](dedup-checkpoint.md) — Add Post-Ack Bloom filters, checkpoints, and crawl budgets
- [Architecture v5](../architecture.md) — Control Plane / Data Plane diagrams and Six System Invariants
