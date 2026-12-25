# Distributed & Resumable

**Modules:** `anansi`, `ext/sql`, `ext/redis` · **Runnable Demos:** [`resumable_checkpoint` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/resumable_checkpoint/main.go) · [`distributed_redis` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/distributed_redis/main.go) · [`control_plane_pipeline` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/control_plane_pipeline/main.go)

Scale seamlessly from crash-safe single-node runs to multi-node production clusters using the exact same Spider code. Below are four copy-paste architectures: single-node disk checkpoints with crawl budgets, a **zero-Redis MySQL cluster**, a **multi-node Redis cluster**, and scheduled batch orchestration with live progress/ETA tracking.

## 1. Resumable Checkpoints & Budgets

Combine `WithCheckpointDir`, `WithMemoryBloomDedup`, and `WithCrawlBudget` for crash-safe single-node crawls. When any budget limit is reached (or SIGTERM arrives), Engine runs two-phase graceful shutdown (Invariant 6) and atomically writes the remaining frontier queue, active bucket cooldowns, and Bloom filter state to `<dir>/checkpoint.json`:

```go
package main

import (
	"context"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func runResumableCrawl(ctx context.Context, spider anansi.Spider) error {
	pipe := anansi.NewJSONLPipeline("./out")
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(8),
		anansi.WithCheckpointDir("./checkpoints/news"),
		anansi.WithCheckpointInterval(15*time.Second),
		anansi.WithMemoryBloomDedup(500_000, 0.001),
		anansi.WithMaxDepth(3),
		anansi.WithDepthPriority(1), // BFS: shallower pages first
		anansi.WithCrawlBudget(anansi.CrawlBudget{
			MaxRequests: 10_000,
			MaxItems:    5_000,
			MaxDuration: 15 * time.Minute,
		}),
		anansi.WithPipeline(pipe),
	)
	if err != nil {
		return err
	}
	defer eng.Close()
	// Re-running with the same checkpoint dir automatically resumes remaining URLs & cooldowns.
	return eng.Start(ctx)
}
```

## 2. Zero-Redis Durable MySQL Cluster

Need multi-worker durability without operating a Redis cluster? `ext/sql` ships a MySQL 8+ Mercator `Frontier` (`FOR UPDATE SKIP LOCKED`), a shared `MySQLCooldownStore` for cross-worker circuit breaking, and `MySQLPipeline` — all sharing a single `*sql.DB`:

```go
package main

import (
	"context"
	stdsql "database/sql"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
)

func newZeroRedisMySQLEngine(ctx context.Context, db *stdsql.DB, spiderName string) (*anansi.Engine, func(), error) {
	if err := extsql.EnsureMySQLFrontierSchema(ctx, db); err != nil {
		return nil, nil, err
	}
	if err := extsql.EnsureMySQLCooldownSchema(ctx, db); err != nil {
		return nil, nil, err
	}

	frontier, err := extsql.NewMySQLFrontier(db, spiderName, extsql.WithFrontierDefaultLeaseTTL(30*time.Second))
	if err != nil {
		return nil, nil, err
	}
	cooldowns, err := extsql.NewMySQLCooldownStore(db, spiderName)
	if err != nil {
		_ = frontier.Close()
		return nil, nil, err
	}
	pipe, err := extsql.NewMySQLPipeline(db, extsql.MySQLPipelineConfig{
		ConflictPolicy: extsql.ConflictUpsert,
	})
	if err != nil {
		_ = cooldowns.Close()
		_ = frontier.Close()
		return nil, nil, err
	}

	breaker := anansi.NewHostBreaker(
		anansi.WithBreakerCooldownStore(cooldowns),
		anansi.WithBreakerBase(10*time.Second),
	)
	eng := anansi.NewEngine(
		anansi.WithConcurrency(16),
		anansi.WithFrontier(frontier),
		anansi.WithMiddleware(anansi.BreakerMiddleware(breaker)),
		anansi.WithPipeline(pipe),
	)
	cleanup := func() {
		_ = eng.Close()
		_ = pipe.Close()
		_ = cooldowns.Close()
		_ = frontier.Close()
	}
	return eng, cleanup, nil
}
```

> [!TIP]
> PostgreSQL offers the exact same zero-Redis stack via `extsql.EnsurePostgresFrontierSchema`, `extsql.NewPostgresFrontier`, `extsql.NewPostgresCooldownStore`, and `extsql.NewPostgresPipeline`.

## 3. Multi-Node Redis Cluster Crawler

For high-throughput distributed clusters across dozens of workers, wire `ext/redis` sharded Mercator `Frontier` (ADR-02), `BloomAuto` dual-mode filter (ADR-11), two-phase GCRA + TTL-slot `RateLimiter` (ADR-03), and shared `CooldownStore`:

```go
package main

import (
	"context"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

func newRedisClusterEngine(ctx context.Context, rdb goredis.UniversalClient, spiderName string) (*anansi.Engine, func(), error) {
	frontier, err := extredis.NewFrontier(extredis.FrontierConfig{
		Client:          rdb,
		Spider:          spiderName,
		Shards:          8,
		DefaultLeaseTTL: 30 * time.Second,
	})
	if err != nil {
		return nil, nil, err
	}
	bloom, err := extredis.NewBloomFilter(ctx, extredis.BloomConfig{
		Client:        rdb,
		Spider:        spiderName,
		Mode:          anansi.BloomAuto,
		ExpectedItems: 5_000_000,
		FPRate:        0.001,
	})
	if err != nil {
		_ = frontier.Close()
		return nil, nil, err
	}
	limiter, err := extredis.NewRateLimiter(extredis.RateLimiterConfig{
		Client:         rdb,
		Spider:         spiderName,
		DefaultSlotTTL: 30 * time.Second,
	})
	if err != nil {
		_ = bloom.Close()
		_ = frontier.Close()
		return nil, nil, err
	}
	cooldowns, err := extredis.NewCooldownStore(rdb, spiderName)
	if err != nil {
		_ = limiter.Close()
		_ = bloom.Close()
		_ = frontier.Close()
		return nil, nil, err
	}
	breaker := anansi.NewHostBreaker(anansi.WithBreakerCooldownStore(cooldowns))

	eng := anansi.NewEngine(
		anansi.WithConcurrency(32),
		anansi.WithFrontier(frontier),
		anansi.WithFilter(bloom),
		anansi.WithRateLimiter(limiter),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{Rate: 20, Burst: 5, MaxConcurrency: 8})),
		anansi.WithMiddleware(anansi.BreakerMiddleware(breaker)),
	)
	cleanup := func() {
		_ = eng.Close()
		_ = cooldowns.Close()
		_ = limiter.Close()
		_ = bloom.Close()
		_ = frontier.Close()
	}
	return eng, cleanup, nil
}
```

## 4. Scheduled Batches & Progress

Separate Control Plane orchestration from Data Plane workers (ADR-09) using `anansi.BatchCoordinator`. It elects a leader with `MySQLDistributedLock`, claims `SeedTask` batches whenever Frontier depth drops below `LowWatermark`, advances `batch_version` via CAS, and computes rolling throughput and ETA via `BatchProgress`:

```go
package main

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
)

func buildBatchControlPlane(
	ctx context.Context,
	db *stdsql.DB,
	frontier anansi.Frontier,
) (*anansi.BatchCoordinator, *anansi.Engine, error) {
	if err := extsql.EnsureMySQLSchema(ctx, db); err != nil {
		return nil, nil, err
	}
	taskStore, err := extsql.NewMySQLTaskStore(db, extsql.TaskStoreConfig{})
	if err != nil {
		return nil, nil, err
	}
	batchStore, err := extsql.NewMySQLBatchStore(db, extsql.BatchStoreConfig{})
	if err != nil {
		return nil, nil, err
	}
	lock, err := extsql.NewMySQLDistributedLock(db)
	if err != nil {
		return nil, nil, err
	}

	builder := func(task anansi.SeedTask) ([]*anansi.Request, error) {
		req := anansi.NewRequest(string(task.Payload), anansi.WithHandler("detail"), anansi.WithRootTaskID(task.ID))
		return []*anansi.Request{req}, nil
	}
	coord := anansi.NewBatchCoordinator(
		anansi.BatchCoordinatorConfig{
			TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{
				Spider:         "daily-catalog",
				Owner:          "worker-1",
				LockKey:        "daily-catalog:leader",
				LockTTL:        30 * time.Second,
				LowWatermark:   100,
				ClaimBatchSize: 50,
			},
			BatchInterval:    time.Hour,
			ThroughputWindow: time.Minute,
		},
		taskStore,
		batchStore,
		frontier,
		lock,
		builder,
	)

	// Bridge Data Plane terminal commits back to Control Plane via EventListener.
	eng := anansi.NewEngine(
		anansi.WithFrontier(frontier),
		anansi.WithEventListener(coord),
	)
	prog := coord.Progress()
	fmt.Printf("batch=v%d done=%d remaining=%d rate=%.1f/s eta=%s\n",
		prog.Version, prog.DoneTasks, prog.RemainingTasks, prog.ThroughputPerSec, prog.ETA)
	return coord, eng, nil
}
```

## Deployment Topology Comparison

| Topology | Infra Required | Throughput & Scale | Best For |
| :--- | :--- | :--- | :--- |
| **Single-Node Checkpoint** | Local disk only | 1 node, `10k–1M` URLs | Scheduled jobs, laptop/VM crawls, bounded budget runs |
| **Zero-Redis SQL Cluster** | MySQL 8+ or PostgreSQL | Small/medium multi-worker clusters | Teams avoiding Redis ops who still need durable multi-node queues |
| **Redis Distributed Cluster** | Redis / Redis Cluster | High throughput, tens of workers | Large-scale crawls with sharded Mercator, BloomAuto, & GCRA slots |
| **Control + Data Plane** | SQL + Frontier (Redis or SQL) | Periodic multi-batch pipelines | Recurring catalog refreshes with SLA tracking, ETA, & lease recovery |

## Next Steps

- [Dedup & Checkpoints](dedup-checkpoint.md) — BloomAuto vs Native Lua, ExpireFilter, and atomic checkpoint format
- [Distributed Engine](distributed-spider.md) & [Batch Spider](batch-spider.md) — Step-by-step distributed `Engine` and Control Plane tutorials
- [Ops, CLI & Testing](/reference/ops-testing.md) — Live Pause/Resume, `/metrics` Admin HTTP, DLQ CLI replay, and `synctest`
