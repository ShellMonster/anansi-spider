# 分布式与续爬实战

**模块：** `anansi`、`ext/sql`、`ext/redis` · **可运行示例：** [`resumable_checkpoint` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/resumable_checkpoint/main.go) · [`distributed_redis` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/distributed_redis/main.go) · [`control_plane_pipeline` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/control_plane_pipeline/main.go)

同一份业务 Spider 代码无需重写，即可从单机断点续爬平滑扩展到多机分布式集群。本页提供四套生产级部署方案：单机断点续爬与抓取预算、**纯 MySQL 零 Redis 持久化分布式爬虫**、**Redis 多机分布式集群爬虫**，以及基于 `BatchCoordinator` 的定时批次与进度管理。

## 1. 单机断点续爬与抓取预算

将 `WithCheckpointDir`、`WithMemoryBloomDedup` 与 `WithCrawlBudget` 组合即可实现崩溃安全的单机续爬。一旦触达任一预算上限（或收到退出信号），引擎执行两阶段优雅停机（不变量 6），并将未消费队列、分桶冷却状态与布隆过滤器原子落盘至 `<dir>/checkpoint.json`：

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
		anansi.WithDepthPriority(1), // 广度优先（BFS）：浅层页面优先调度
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
	// 下次以同一 checkpoint 目录启动时，自动恢复剩余队列与分桶冷却窗口。
	return eng.Start(ctx)
}
```

## 2. 纯 MySQL 零 Redis 持久化分布式爬虫

希望跑多节点持久化分布式爬虫、又不想额外维护一套 Redis 集群？`ext/sql` 内置了基于 MySQL 8+ `FOR UPDATE SKIP LOCKED` 的 Mercator `MySQLFrontier`、跨节点共享熔断冷却的 `MySQLCooldownStore` 与批量 Upsert 的 `MySQLPipeline`，共用同一个 `*sql.DB` 即可上线：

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
> PostgreSQL 同样提供完整的零 Redis 持久化全家桶：`extsql.EnsurePostgresFrontierSchema`、`extsql.NewPostgresFrontier`、`extsql.NewPostgresCooldownStore` 与 `extsql.NewPostgresPipeline`。

## 3. Redis 多机分布式集群爬虫

面向数十个 Worker 节点的高吞吐集群，组合 `ext/redis` 分片 Mercator 调度队列（ADR-02）、`BloomAuto` 双模布隆过滤器（ADR-11）、两阶段 GCRA + TTL 并发槽限速器（ADR-03）与共享 `CooldownStore`：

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

## 4. 定时批次与任务进度管理

按照控制面与数据面分离架构（ADR-09），使用 `anansi.BatchCoordinator` 配合 `MySQLDistributedLock` 选主，在队列深度低于 `LowWatermark` 时自动认领 `SeedTask` 泵入队列，通过 CAS 推进 `batch_version`，并借助 `BatchProgress` 实时查询已完成数、滑动速率与预计剩余时间（ETA）：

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

	// 通过 EventListener 将数据面终态提交事件实时回传给控制面。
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

## 部署架构选型对比

| 部署模式 | 依赖基础设施 | 吞吐与规模 | 适用场景 |
| :--- | :--- | :--- | :--- |
| **单机断点续爬** | 仅本地磁盘 | 单节点，`1 万–100 万` URL | 定时脚本、单机长周期任务、带预算限制的采集 |
| **纯 MySQL 集群** | MySQL 8+ 或 PostgreSQL | 中小规模多节点集群 | 不想维护 Redis、但需要多机持久化与崩溃恢复的团队 |
| **Redis 分布式集群** | Redis / Redis Cluster | 高吞吐、数十个 Worker 节点 | 大规模采集，结合分片 Mercator、BloomAuto 与 GCRA 并发槽 |
| **控制面 + 数据面** | SQL + 队列（Redis 或 SQL） | 周期性多批次持续任务 | 每日全量/增量巡检，需要进度统计、ETA 与租约超时回收 |

## 下一步

- [去重与断点续爬](dedup-checkpoint.md) — 了解 BloomAuto 与 Native Lua 双模、ExpireFilter 与检查点原子落盘
- [分布式爬虫 Engine](distributed-spider.md) 与 [批次爬虫 BatchCoordinator](batch-spider.md) — 分布式 `Engine` 与控制面专题教程
- [运维、CLI 与混沌测试](/zh-cn/reference/ops-testing.md) — 在线暂停/恢复、`/metrics` 运维接口、死信队列重放与 `synctest`
