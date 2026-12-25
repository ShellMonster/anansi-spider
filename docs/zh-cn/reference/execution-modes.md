# 运行模式与拓扑选型

**模块：** `anansi`、`ext/redis`、`ext/sql` · **GoDoc：** [pkg.go.dev/anansi](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

无论从单机脚本起步，还是演进到多节点控制面/数据面集群，Anansi Spider 的 `Spider` 解析逻辑（`Name`、`Register`）在四种运行拓扑下始终保持完全一致，无需重写任何解析代码（ADR-09）；仅在接入 `TaskCoordinator` 或 `BatchCoordinator` 时将 `Seed` 留空（返回 `nil`），改由协调器从 `TaskStore` 持续泵入种子任务。

## 运行模式选型矩阵

| 模式 | 入口函数 | 状态与扩展 | 故障恢复与进度 | 专题使用教程 |
| :--- | :--- | :--- | :--- | :--- |
| **`AirSpider`** | `anansi.NewAirSpider(s, opts...)` | 单进程运行；纯内存 `Frontier` 与 `Filter` | 可选 `WithCheckpointDir` 磁盘续爬；`RuntimeStats` | [轻量爬虫 AirSpider](/zh-cn/guide/air-spider.md) |
| **分布式 `Engine`** | `anansi.NewEngine(opts...)` | 多 Worker 集群；`ext/redis`（`Frontier`、`BloomFilter`、`RateLimiter`）或 `ext/sql`（`Frontier`、`CooldownStore`） | 租约令牌防冲突 + 超时自动回收；`RuntimeStats` + `/metrics` | [分布式爬虫 Engine](/zh-cn/guide/distributed-spider.md) |
| **`TaskCoordinator`** | `anansi.NewTaskCoordinator(...)` + `Engine` | 多 Worker + 选主锁；持久化 SQL `TaskStore` | `lease_until` + `ReclaimExpired` + 1:N `TaskChildTracker` | [任务爬虫 TaskCoordinator](/zh-cn/guide/task-spider.md) |
| **`BatchCoordinator`** | `anansi.NewBatchCoordinator(...)` + `Engine` | `TaskCoordinator` + SQL `BatchStore` + 选主锁 | `batch_version` CAS 版本防冲突；`BatchProgress`（吞吐与 `ETA`） | [批次爬虫 BatchCoordinator](/zh-cn/guide/batch-spider.md) |

> [!TIP]
> 如果只需要浏览器级 HTTP 客户端能力（会话、代理、TLS 指纹、软封禁重试）而不需要调度队列，请直接使用 [独立 HTTP 客户端](/zh-cn/guide/client.md)（`anansi.Client`）。

## 选型决策路径

1. **单机脚本与快速验证** → 从 [`AirSpider`](/zh-cn/guide/air-spider.md) 起步；若任务运行时间较长需要断点恢复，直接加上 `WithCheckpointDir`。
2. **多节点水平扩展采集** → 升级至 [分布式爬虫 `Engine`](/zh-cn/guide/distributed-spider.md)，替换注入 `ext/redis`（分片 Mercator `Frontier`、`BloomAuto`、GCRA `RateLimiter`）或零 Redis 的 `ext/sql`（`PostgresFrontier` / `MySQLFrontier`），解析代码零改动。
3. **数据库驱动的持久化任务队列与状态审计** → 引入 [`TaskCoordinator`](/zh-cn/guide/task-spider.md) 配合 `PostgresTaskStore` 或 `MySQLTaskStore`，为每条种子记录维护 `TaskPending`/`TaskRunning`/`TaskDone`/`TaskFailed` 状态与 `lease_until` 宕机回收。
4. **周期性批次采集、上游依赖门控与进度 ETA** → 在 `TaskCoordinator` 外层组合 [`BatchCoordinator`](/zh-cn/guide/batch-spider.md)，接入 `BatchStore`、`DistributedLock`、可选 `WithDependencyChecker` 与 `coord.Progress()` 实时进度估算。

## 控制面与数据面分离拓扑（ADR-09）

```mermaid
flowchart LR
  subgraph CP["控制面（选主运行）"]
    TS["SQL TaskStore<br/>(SeedTask + lease_until)"]
    BS["SQL BatchStore<br/>(batch_version CAS)"]
    LOCK["DistributedLock<br/>(Redis / MySQL GET_LOCK)"]
    COORD["TaskCoordinator /<br/>BatchCoordinator"]
    LOCK --> COORD
    TS <--> COORD
    BS <--> COORD
  end

  subgraph DP["数据面（N 个无状态 Worker）"]
    FRONT["共享 Frontier<br/>(ext/redis 或 ext/sql)"]
    ENG["Engine Worker<br/>(下载 -> 解析 -> 入库)"]
    FRONT <--> ENG
  end

  COORD -- "PumpOnce（当 Ready < LowWatermark）" --> FRONT
  ENG -- "EventListener：TaskCommitted / TaskDeadLettered" --> COORD
```

- **严格职责边界**：数据面 `Engine` 节点从不直接查询 `TaskStore` 或 `BatchStore`，只负责从 `Frontier` 消费租约、执行 `Spider` 回调、刷新列式 `ItemBatch`，并通过 `anansi.WithEventListener(coord)` 回传 `TaskEvent`（`TaskCommitted` / `TaskDeadLettered`）。
- **单主控制循环**：`TaskCoordinator` 与 `BatchCoordinator` 共享同一把 `DistributedLock` 租约（每 `LockTTL / 3` 自动续约），统一执行 `PumpOnce`、`ExtendClaimed`、`ReclaimExpired` 与 `SyncAndMaybeAdvance`，杜绝脑裂。
- **零 Redis 轻量化部署**：仅依赖 MySQL 或 PostgreSQL 即可搭建完整的多机控制面 + 数据面集群（`ext/sql` 提供 `MySQLFrontier`/`PostgresFrontier`、`TaskStore`、`BatchStore` 与 `CooldownStore`）。内置的 SQL `DistributedLock`（`NewMySQLDistributedLock`）仅适用于 MySQL；纯 PostgreSQL 集群请以单主模式运行协调器（`lock = nil`），或提供自定义的 `anansi.DistributedLock` 实现（例如基于 `pg_advisory_lock`）。

## 平滑升级：业务代码不变，仅切换装配

由于 `Spider` 将解析路由（`Register`）与基础设施装配彻底解耦，从本地单机切换到分布式或协调器驱动集群时所有解析处理函数均无需改动（接入 `TaskCoordinator` / `BatchCoordinator` 时将 `Seed` 留空返回 `nil`，改由协调器从 `TaskStore` 泵入任务），仅需调整 `main()` 装配逻辑：

```go
package main

import (
	"context"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// buildEngine 在单机与分布式部署之间复用同一套 Spider 实现。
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

## 下一步

- [轻量爬虫 AirSpider](/zh-cn/guide/air-spider.md) — 单机零配置抓取、生命周期钩子、断点续爬与在线暂停恢复
- [分布式爬虫 Engine](/zh-cn/guide/distributed-spider.md) — `ext/redis` 与零 Redis `ext/sql` 多机集群部署实战
- [任务爬虫 TaskCoordinator](/zh-cn/guide/task-spider.md) — SQL 持久化种子队列、`SeedBuilder` 与 `lease_until` 宕机回收
- [批次爬虫 BatchCoordinator](/zh-cn/guide/batch-spider.md) — 周期性批次调度、`batch_version` CAS 推进与 ETA 进度估算
- [架构设计 v5](/zh-cn/reference/architecture.md) — 完整数据流图、架构决策与六大系统不变量
