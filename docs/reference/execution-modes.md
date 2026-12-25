# Execution Modes & Topology

**Modules:** `anansi`, `ext/redis`, `ext/sql` · **GoDoc:** [pkg.go.dev/anansi](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

Anansi Spider keeps your `Spider` handlers (`Name`, `Register`) identical across all four execution topologies — from an in-process single-node crawl to a multi-node Control Plane / Data Plane cluster (ADR-09). Only `Seed` changes when moving to `TaskCoordinator` or `BatchCoordinator`, where `Seed` is left empty (`nil`) because the coordinator pumps seed tasks from `TaskStore`.

## Mode Selection Matrix

| Mode | Entry Point | State & Scaling | Crash Recovery & Progress | Step-by-Step Tutorial |
| :--- | :--- | :--- | :--- | :--- |
| **`AirSpider`** | `anansi.NewAirSpider(s, opts...)` | Single process; in-memory `Frontier` & `Filter` | Optional `WithCheckpointDir` disk resume; `RuntimeStats` | [AirSpider (Single-Node)](/guide/air-spider.md) |
| **Distributed `Engine`** | `anansi.NewEngine(opts...)` | Multi-worker cluster; `ext/redis` (`Frontier`, `BloomFilter`, `RateLimiter`) or `ext/sql` (`Frontier`, `CooldownStore`) | Fencing-token lease expiry recovery; `RuntimeStats` + `/metrics` | [Distributed Engine](/guide/distributed-spider.md) |
| **`TaskCoordinator`** | `anansi.NewTaskCoordinator(...)` + `Engine` | Multi-worker + leader `DistributedLock`; durable SQL `TaskStore` | `lease_until` + `ReclaimExpired` + 1:N `TaskChildTracker` | [Task Spider](/guide/task-spider.md) |
| **`BatchCoordinator`** | `anansi.NewBatchCoordinator(...)` + `Engine` | `TaskCoordinator` + SQL `BatchStore` + leader `DistributedLock` | `batch_version` CAS fencing; `BatchProgress` (`ThroughputPerSec`, `ETA`) | [Batch Spider](/guide/batch-spider.md) |

> [!TIP]
> Need browser-grade outbound HTTP (sessions, proxies, TLS profiles, soft-block retries) without a crawl loop or frontier? Use the standalone [Standalone HTTP Client](/guide/client.md) (`anansi.Client`).

## Decision Guide

1. **Single-machine jobs & quick scripts** → Start with [`AirSpider`](/guide/air-spider.md). Add `WithCheckpointDir` if the job runs for hours and needs crash-safe restart.
2. **Horizontal scale across multiple worker processes** → Upgrade to [Distributed `Engine`](/guide/distributed-spider.md) by injecting `ext/redis` (sharded Mercator `Frontier`, `BloomAuto`, GCRA `RateLimiter`) or zero-Redis `ext/sql` (`PostgresFrontier` / `MySQLFrontier`). Zero handler code changes required.
3. **Database-driven seed queues with auditability & per-task status** → Add [`TaskCoordinator`](/guide/task-spider.md) backed by `PostgresTaskStore` or `MySQLTaskStore` so every seed unit has durable `TaskPending`/`TaskRunning`/`TaskDone`/`TaskFailed` state and `lease_until` crash recovery.
4. **Recurring scheduled crawl cycles with progress & upstream dependencies** → Wrap `TaskCoordinator` in [`BatchCoordinator`](/guide/batch-spider.md) with `BatchStore`, `DistributedLock`, optional `WithDependencyChecker`, and live `coord.Progress()` ETA reporting.

## Control Plane vs. Data Plane (ADR-09)

```mermaid
flowchart LR
  subgraph CP["Control Plane (Leader-Elected)"]
    TS["SQL TaskStore<br/>(SeedTask + lease_until)"]
    BS["SQL BatchStore<br/>(batch_version CAS)"]
    LOCK["DistributedLock<br/>(Redis / MySQL GET_LOCK)"]
    COORD["TaskCoordinator /<br/>BatchCoordinator"]
    LOCK --> COORD
    TS <--> COORD
    BS <--> COORD
  end

  subgraph DP["Data Plane (N Stateless Workers)"]
    FRONT["Shared Frontier<br/>(ext/redis or ext/sql)"]
    ENG["Engine Workers<br/>(Download -> Parse -> Pipeline)"]
    FRONT <--> ENG
  end

  COORD -- "PumpOnce (when Ready < LowWatermark)" --> FRONT
  ENG -- "EventListener: TaskCommitted / TaskDeadLettered" --> COORD
```

- **Strict separation**: Data Plane `Engine` workers never query `TaskStore` or `BatchStore` directly. They only pop leases from `Frontier`, run your `Spider` handlers, flush columnar `ItemBatch`es, and emit `TaskEvent` (`TaskCommitted` / `TaskDeadLettered`) via `anansi.WithEventListener(coord)`.
- **Single-leader control loop**: `TaskCoordinator` and `BatchCoordinator` share one `DistributedLock` lease (renewed every `LockTTL / 3`) to run `PumpOnce`, `ExtendClaimed`, `ReclaimExpired`, and `SyncAndMaybeAdvance` without split-brain.
- **Zero-Redis option**: You can deploy a full multi-node Control Plane + Data Plane cluster using only MySQL or PostgreSQL (`ext/sql` `MySQLFrontier`/`PostgresFrontier`, `TaskStore`, `BatchStore`, and `CooldownStore`). Note that the built-in SQL `DistributedLock` (`NewMySQLDistributedLock`) is MySQL-specific; PostgreSQL-only clusters run a single-leader coordinator (`lock = nil`) or supply a custom `anansi.DistributedLock` (such as `pg_advisory_lock`).

## Upgrade Path: Same `Spider`, Different Wiring

Because `Spider` separates route handlers (`Register`) from infrastructure wiring, moving from local development to a distributed or coordinator-driven cluster keeps every handler intact (leaving `Seed` returning `nil` when `TaskCoordinator` / `BatchCoordinator` pumps tasks from `TaskStore`) and only changes `main()` wiring:

```go
package main

import (
	"context"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// buildEngine keeps the same Spider across local and distributed deployments.
func buildEngine(frontier anansi.Frontier, listener anansi.EventListener, pipe anansi.Pipeline) *anansi.Engine {
	opts := []anansi.Option{
		anansi.WithPipeline(pipe),
		anansi.WithConcurrency(16),
		anansi.WithShutdownTimeout(30 * time.Second),
	}
	if frontier != nil {
		opts = append(opts, anansi.WithFrontier(frontier), anansi.WithKeepAlive(true))
	}
	if listener != nil {
		opts = append(opts, anansi.WithEventListener(listener))
	}
	return anansi.NewEngine(opts...)
}

func runMode(ctx context.Context, eng *anansi.Engine, spider anansi.Spider) error {
	defer eng.Close()
	return eng.Run(ctx, spider)
}
```

## Next Steps

- [AirSpider (Single-Node)](/guide/air-spider.md) — Zero-config local crawling, hooks, checkpoints, and `Pause`/`Resume`
- [Distributed Engine](/guide/distributed-spider.md) — Multi-node `ext/redis` and zero-Redis `ext/sql` cluster setup
- [Task Spider](/guide/task-spider.md) — Durable SQL seed queues, `SeedBuilder`, and `lease_until` recovery
- [Batch Spider](/guide/batch-spider.md) — Recurring batch cycles, `batch_version` CAS fencing, and ETA tracking
- [Architecture v5](/reference/architecture.md) — Full data flow diagrams, ADRs, and the Six System Invariants
