# 分布式爬虫 Engine

**模块：** `anansi`、`ext/redis`、`ext/sql` · **可运行示例：** [`examples/ext/distributed_redis/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/distributed_redis/main.go)

当单机吞吐或内存达到上限时，只需在 `anansi.NewEngine` 上替换为 `ext/redis`（或零 Redis 的 `ext/sql`）共享后端即可水平扩展为多机集群，你的 `Spider` 解析函数、数据模型与中间件代码**无需任何改动**。

## 适用场景

- 部署 N 个无状态 Worker 容器，共享同一个 Mercator `Frontier`、集群级 GCRA + TTL 并发槽限速与 Ack 后去重。
- 需要在多台机器间共享 `ProxyPool`、`AccountPool` 与域名冷却状态（`CooldownStore`）。
- 已有 Redis 集群（或希望纯 PostgreSQL/MySQL 零 Redis 部署），并要求宕机节点的未完成租约能够通过令牌防冲突机制自动回收（不变量 2）。

## Redis 集群装配（`ext/redis`）

向 `anansi.NewEngine` 注入 `ext/redis` 的 `Frontier`、`BloomFilter`（`anansi.BloomAuto`）与 `RateLimiter`，并开启 `anansi.WithKeepAlive(true)`，让常驻 Worker 在队列暂时为空时持续待命而非提前退出：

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
> `anansi.BloomAuto` 仅在首次启动时探测 `COMMAND INFO BF.MADD`，并将选中的后端（`BloomRedisStack` 的 `BF.*` 或 `BloomNative` 的 64 MiB 分片 `SETBIT` Lua）锁定在 `:dedup:meta`（ADR-11）。若后续已锁定后端不可用，会直接快速失败而绝不静默降级。

## 零 Redis 方案（`ext/sql` Frontier）

如果架构希望仅依赖 PostgreSQL 或 MySQL、不引入 Redis，`ext/sql` 提供了完整实现 `anansi.Frontier` 契约的 `PostgresFrontier` 与 `MySQLFrontier`（以及 `PostgresCooldownStore` / `MySQLCooldownStore`），底层基于 `FOR UPDATE SKIP LOCKED` 原子领租：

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

## 常用分布式配置项

| 配置选项 / 字段 | 推荐设置 | 说明 |
| :--- | :--- | :--- |
| `extredis.FrontierConfig.Shards` | `8`–`32` | 将 Mercator 桶分散到多个 Redis Cluster Hash Tag `{anansi:<spider>:s<shard>}` |
| `extredis.BloomConfig.Mode` | `anansi.BloomAuto` | 自动探测 RedisBloom 与原生分片 Lua `SETBIT`，并锁定在 `:dedup:meta` |
| `extredis.RateLimiterConfig.DefaultSlotTTL` | `>=` 单请求超时 | Worker 崩溃时并发槽自动过期释放，防止死锁（不变量 1） |
| `anansi.WithKeepAlive(true)` | 常驻节点设为 `true` | 队列暂时为空时保持轮询待命，不提前结束进程 |
| `anansi.WithLeaseTTL(30*time.Second)` | `30s`–`60s` | 请求租约时长，后台每 `LeaseTTL / 3` 自动调用 `ExtendBatch` 心跳续租 |
| `anansi.WithShutdownTimeout(30*time.Second)` | `30s` 及以上 | 收到 `SIGTERM` 后的二阶段优雅排水时间窗口 |

## 多机部署与优雅关停要点

- **统一 `Spider` 命名空间**：同一集群内所有 Worker 必须向 `Frontier`、`BloomFilter`、`RateLimiter`、`ProxyPool` 与 `AccountPool` 传入完全一致的 `Spider` 名称。
- **两阶段优雅关停（不变量 6）**：务必使用 `signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)` 绑定根上下文。收到 `SIGTERM` 后，`Engine` 立即停止拉取新请求，并在 `ShutdownTimeout` 内安全完成在途解析、`ItemBuffer` 落盘、`AckBatch` 与 Ack 后 `Filter.AddBatch`。
- **种子下发模式**：若通过 `Spider.Seed` 注入种子，可依赖 Ack 后去重与幂等 `Frontier.PushBatch`；对于生产常驻 Worker，推荐将 `Seed` 留空，改由 [任务爬虫 TaskCoordinator](task-spider.md) 从数据库统一泵送种子任务。

> [!TIP]
> 建议在每个 Worker Pod 上挂载 `anansi.NewAdminHandler(anansi.WithAdminEngine(eng))`，直接提供 `/healthz` 探活与 Prometheus `/metrics` 指标采集。详见 [运维、CLI 与混沌测试](/zh-cn/reference/ops-testing.md)。

## 下一步

- [任务爬虫 TaskCoordinator](task-spider.md) — 接入持久化 SQL `SeedTask` 队列与 `lease_until` 宕机自动回收
- [批次爬虫 BatchCoordinator](batch-spider.md) — 编排周期性批次任务与实时进度 ETA 统计
- [限速与代理池](rate-limit-egress.md) — 配置共享 `ProxyPool`、`AccountPool` 与多维 GCRA 限速策略
