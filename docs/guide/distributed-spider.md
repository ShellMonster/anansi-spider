# Distributed Engine

**Modules:** `anansi`, `ext/redis`, `ext/sql` · **Runnable Example:** [`examples/ext/distributed_redis/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/distributed_redis/main.go)

When a single machine is no longer enough, Anansi Spider scales horizontally by swapping in shared SPI backends from `ext/redis` (or zero-Redis `ext/sql`) on `anansi.NewEngine`. Your `Spider` handlers, item structs, and middlewares remain **100% unchanged**.

## When to Use Distributed `Engine`

- You want N stateless worker containers sharing one Mercator `Frontier`, cluster-wide GCRA + TTL-slot rate limits, and Post-Ack deduplication.
- You need shared `ProxyPool`, `AccountPool`, or host cooldowns (`CooldownStore`) across worker pods.
- You already run Redis (or only want PostgreSQL/MySQL with zero Redis) and want workers to auto-recover crashed leases via fencing tokens (Invariant 2).

## Redis Cluster Wiring (`ext/redis`)

Inject `ext/redis` `Frontier`, `BloomFilter` (`anansi.BloomAuto`), and `RateLimiter` into `anansi.NewEngine`, and pass `anansi.WithKeepAlive(true)` so long-running workers wait for new work instead of exiting when the queue temporarily drains:

```go
package main

import (
	"context"
	"os/signal"
	"syscall"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

func runRedisWorker(spider anansi.Spider, pipe anansi.Pipeline, redisAddr string) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rdb := goredis.NewClient(&goredis.Options{Addr: redisAddr})
	defer rdb.Close()

	frontier, err := extredis.NewFrontier(extredis.FrontierConfig{
		Client:          rdb,
		Spider:          spider.Name(),
		Shards:          16,
		DefaultLeaseTTL: 30 * time.Second,
	})
	if err != nil {
		return err
	}
	defer frontier.Close()

	dedup, err := extredis.NewBloomFilter(ctx, extredis.BloomConfig{
		Client:        rdb,
		Spider:        spider.Name(),
		Mode:          anansi.BloomAuto,
		ExpectedItems: 10_000_000,
		FPRate:        0.001,
	})
	if err != nil {
		return err
	}
	defer dedup.Close()

	limiter, err := extredis.NewRateLimiter(extredis.RateLimiterConfig{
		Client:         rdb,
		Spider:         spider.Name(),
		MaxInlineWait:  2 * time.Second,
		DefaultSlotTTL: 30 * time.Second,
	})
	if err != nil {
		return err
	}
	defer limiter.Close()

	eng := anansi.NewEngine(
		anansi.WithFrontier(frontier),
		anansi.WithFilter(dedup),
		anansi.WithRateLimiter(limiter),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           10,
			Burst:          20,
			MaxConcurrency: 8,
		})),
		anansi.WithPipeline(pipe),
		anansi.WithConcurrency(32),
		anansi.WithLeaseTTL(30*time.Second),
		anansi.WithKeepAlive(true),
		anansi.WithShutdownTimeout(30*time.Second),
	)
	defer eng.Close()

	return eng.Run(ctx, spider)
}
```

> [!IMPORTANT]
> `anansi.BloomAuto` probes `COMMAND INFO BF.MADD` once and pins either `BloomRedisStack` (`BF.*`) or `BloomNative` (64 MiB-capped sharded `SETBIT` Lua) in `:dedup:meta` (ADR-11). It fails fast rather than silently downgrading if the pinned backend later becomes unavailable.

## Zero-Redis Alternative (`ext/sql` Frontier)

Prefer to run strictly on PostgreSQL or MySQL with zero Redis? `ext/sql` ships `PostgresFrontier` and `MySQLFrontier` (plus `PostgresCooldownStore` / `MySQLCooldownStore`) implementing the exact same `anansi.Frontier` contract with `FOR UPDATE SKIP LOCKED` lease claiming:

```go
package main

import (
	"context"
	stdsql "database/sql"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
)

func buildSQLFrontiers(ctx context.Context, pg extsql.PGQueryExecutor, mysqlDB *stdsql.DB) (anansi.Frontier, anansi.Frontier, error) {
	if err := extsql.EnsurePostgresFrontierSchema(ctx, pg); err != nil {
		return nil, nil, err
	}
	pgFrontier, err := extsql.NewPostgresFrontier(
		pg,
		"catalog",
		extsql.WithFrontierDefaultLeaseTTL(30*time.Second),
	)
	if err != nil {
		return nil, nil, err
	}

	if err := extsql.EnsureMySQLFrontierSchema(ctx, mysqlDB); err != nil {
		_ = pgFrontier.Close()
		return nil, nil, err
	}
	mysqlFrontier, err := extsql.NewMySQLFrontier(
		mysqlDB,
		"catalog",
		extsql.WithFrontierDefaultLeaseTTL(30*time.Second),
	)
	if err != nil {
		_ = pgFrontier.Close()
		return nil, nil, err
	}
	return pgFrontier, mysqlFrontier, nil
}
```

## Common Distributed Options

| Option / Config Field | Recommended Setting | Purpose |
| :--- | :--- | :--- |
| `extredis.FrontierConfig.Shards` | `8`–`32` | Distributes Mercator buckets across Redis Cluster hash tags `{anansi:<spider>:s<shard>}` |
| `extredis.BloomConfig.Mode` | `anansi.BloomAuto` | Auto-detects RedisBloom vs. native sharded Lua `SETBIT` and pins in `:dedup:meta` |
| `extredis.RateLimiterConfig.DefaultSlotTTL` | `>=` max request timeout | Auto-expires concurrency slots if a worker crashes mid-download (Invariant 1) |
| `anansi.WithKeepAlive(true)` | `true` for daemon workers | Keeps workers polling `Frontier` instead of exiting when queue hits zero |
| `anansi.WithLeaseTTL(30*time.Second)` | `30s`–`60s` | Lease window extended automatically every `LeaseTTL / 3` via `ExtendBatch` |
| `anansi.WithShutdownTimeout(30*time.Second)` | `30s`+ | Phase 2 graceful drain budget on `SIGTERM` before returning leases |

## Multi-Worker Deployment & Graceful Shutdown

- **Consistent `Spider` namespace**: Every worker sharing one crawl MUST pass the exact same `Spider` string to `Frontier`, `BloomFilter`, `RateLimiter`, `ProxyPool`, and `AccountPool`.
- **Two-phase shutdown (Invariant 6)**: Always bind `ctx` with `signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)`. On `SIGTERM`, `Engine` cancels Phase 1 fetching immediately, drains in-flight parses, flushes `ItemBuffer` batches, runs `AckBatch` + Post-Ack `Filter.AddBatch`, and returns unstarted leases within `ShutdownTimeout`.
- **Single-seeder pattern**: If you push seeds from `Spider.Seed`, either rely on Post-Ack dedup + idempotent `Frontier.PushBatch` or leave `Seed` empty on pure workers and feed durable seeds through [Task Spider](task-spider.md).

> [!TIP]
> Expose `anansi.NewAdminHandler(anansi.WithAdminEngine(eng))` on each worker pod for `/healthz` readiness probes and Prometheus `/metrics` scraping. See [Ops, CLI & Testing](/reference/ops-testing.md).

## Next Steps

- [Task Spider](task-spider.md) — Add a durable SQL `SeedTask` queue with `TaskCoordinator` and `lease_until` crash recovery
- [Batch Spider](batch-spider.md) — Schedule recurring crawl cycles with `BatchCoordinator` and live ETA tracking
- [Rate Limits & Proxies](rate-limit-egress.md) — Wire shared `ProxyPool`, `AccountPool`, and multi-scope GCRA rules
