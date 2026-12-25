# 管线、增量与 Blob

**模块：** `anansi`、`ext/sql`、`ext/mongo`、`ext/redis` · **GoDoc：** [ext/sql](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/sql) · [ext/mongo](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/mongo)

Anansi Spider 将发射的结构体缓冲为列式 `*anansi.ItemBatch` 切片以消除 `[]map[string]any` 分配（ADR-07），并让所有内置数据库管线默认遵循幂等 Upsert/Ignore 语义（不变量 5）。

> [!IMPORTANT]
> **不变量 5（默认幂等持久化）：** 由于 Ack 后去重（不变量 4）在宕机恢复时提供至少一次（at-least-once）投递保证，所有内置 SQL 与 Mongo 管线默认启用 `ConflictUpsert`（附带批内唯一键去重），确保重试投递绝不产生重复行。

## 列式 `ItemBatch` 与 `TableNamer`

为数据模型实现 `TableName() string`（`anansi.TableNamer`），并使用 `anansi:"<column>[,unique][,update][,-]"` 标注字段：

| 标签标记 | 作用说明 |
| :--- | :--- |
| `unique` | 唯一冲突键列，用于 Postgres `ON CONFLICT`、MySQL `ON DUPLICATE KEY`、Mongo 唯一索引及 `DeltaPipeline` 行身份键 |
| `update` | 冲突更新列，以及局部更新 `OpUpdate`（`EmitUpdateItem[T]`）允许更新的列 |
| `-` | 在按类型编译的 Schema 提取器中忽略该字段 |

基于 `sync.Map` 的编译式 Schema 提取器对每个具体结构体类型仅反射一次，在 `100k` 条记录规模下维持 `32.00M items/s` 吞吐且恒定 `8` 次分配。

```go
package main

type Product struct {
	ID       int64   `anansi:"id,unique"`
	Title    string  `anansi:"title,update"`
	Price    float64 `anansi:"price,update"`
	Internal string  `anansi:"-"`
}

func (Product) TableName() string { return "products" }
```

## 分片压缩文件管线

核心包 `package anansi` 内置 `ConsolePipeline`、`CSVPipeline` 与 `JSONLPipeline`，支持有界文件句柄池、按体积切分分片（每个 CSV 分片自动重写表头）及安全的 Gzip 收尾：

```go
package main

import "github.com/ShellMonster/anansi-spider/anansi"

func buildFilePipelines() (*anansi.CSVPipeline, *anansi.JSONLPipeline) {
	csvPipe := anansi.NewCSVPipeline(
		"./out",
		anansi.WithCSVMaxFileBytes(64<<20),
		anansi.WithCSVGzip(true),
		anansi.WithCSVEscapeFormulas(true),
	)
	jsonlPipe := anansi.NewJSONLPipeline(
		"./out",
		anansi.WithJSONLMaxFileBytes(64<<20),
		anansi.WithJSONLGzip(true),
	)
	return csvPipe, jsonlPipe
}
```

## 增量抓取（`304` 与 `DeltaPipeline`）

搭配单机 `MemoryFreshnessStore` 或分布式 `ext/redis.FreshnessStore`，组合 HTTP 条件校验与行级内容哈希去重：

1. **`ConditionalFetchMiddleware(freshness, opts...)`**：对符合条件的 `GET`/`HEAD` 自动注入 `If-None-Match` / `If-Modified-Since`，保存 `200 OK` 校验头（默认 `24h` TTL），支持自动丢弃 `304 Not Modified`（`WithConditionalDropNotModified(true)`），并执行 SSOT 认证/`Set-Cookie` 隔离（需 `WithConditionalAuthenticated` 显式开启）。
2. **`DeltaPipeline(downstream, freshness, opts...)`**：批内唯一键去重（last-write-wins），计算带类型标签的规范化内容哈希（`"save:<sha256>"` / `"update:<sha256>"`），仅将变更行转发至 `downstream`，并**严格在** `downstream.WriteBatch` 成功后才持久化新哈希（默认 `7d` TTL）。

## 数据库与消息流管线

| 模块 | 构造函数 | 写入路径与默认策略 |
| :--- | :--- | :--- |
| **`ext/sql`（PostgreSQL）** | `extsql.NewPostgresPipeline(pool, cfg)` | `pgx/v5` 类型数组 `UNNEST` Upsert（默认 `ConflictUpsert`，批内唯一键去重） |
| **`ext/sql`（MySQL）** | `extsql.NewMySQLPipeline(db, cfg)` | 分块多行 `ON DUPLICATE KEY UPDATE`（遵守 `65535` 占位符与 `max_allowed_packet`，支持 InnoDB 死锁重试） |
| **`ext/mongo`** | `extmongo.NewMongoPipeline(db, opts...)` | 分块 MongoDB v2 `BulkWrite` Upsert/Ignore（`WithAutoEnsureUniqueIndex`、防循环 `bson:",inline"`） |
| **`ext/redis`** | `extredis.NewStreamPipeline(cfg, opts...)` | Pipeline 分块 `XADD`，支持 `MAXLEN ~ 100,000` 裁剪（`WireEnvelope` 编码 `StreamRecord`） |

### PostgreSQL（`ext/sql` + `DeltaPipeline`）

```go
package main

import (
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
	goredis "github.com/redis/go-redis/v9"
)

func buildPostgresDeltaPipeline(rdb goredis.UniversalClient, pgPool extsql.PGExecutor) (anansi.Pipeline, func(), error) {
	freshness, err := extredis.NewFreshnessStore(extredis.FreshnessStoreConfig{Client: rdb, Spider: "catalog"})
	if err != nil {
		return nil, nil, err
	}
	pgPipe, err := extsql.NewPostgresPipeline(pgPool, extsql.PostgresPipelineConfig{
		ConflictPolicy: extsql.ConflictUpsert,
	})
	if err != nil {
		_ = freshness.Close()
		return nil, nil, err
	}
	deltaPipe := anansi.NewDeltaPipeline(pgPipe, freshness, anansi.WithDeltaTTL(7*24*time.Hour))
	return deltaPipe, func() {
		_ = deltaPipe.Close()
		_ = freshness.Close()
	}, nil
}
```

### MySQL（`ext/sql` 管线与 `MySQLDistributedLock`）

```go
package main

import (
	stdsql "database/sql"

	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
)

func buildMySQLStorage(mysqlDB *stdsql.DB) (*extsql.MySQLPipeline, *extsql.MySQLDistributedLock, error) {
	pipe, err := extsql.NewMySQLPipeline(mysqlDB, extsql.MySQLPipelineConfig{
		ConflictPolicy: extsql.ConflictUpsert,
	})
	if err != nil {
		return nil, nil, err
	}
	lock, err := extsql.NewMySQLDistributedLock(mysqlDB)
	if err != nil {
		_ = pipe.Close()
		return nil, nil, err
	}
	return pipe, lock, nil
}
```

### MongoDB v2（`ext/mongo`）

```go
package main

import (
	extmongo "github.com/ShellMonster/anansi-spider/ext/mongo"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
)

func buildMongoPipeline(mongoDB *mongodrv.Database) (*extmongo.MongoPipeline, error) {
	return extmongo.NewMongoPipeline(
		mongoDB,
		extmongo.WithConflictPolicy(extmongo.ConflictUpsert),
		extmongo.WithAutoEnsureUniqueIndex(true),
		extmongo.WithMaxModelsPerBulk(1000),
	)
}
```

### Redis Streams（`ext/redis`）

```go
package main

import (
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

func buildRedisStreamPipeline(rdb goredis.UniversalClient) (*extredis.StreamPipeline, error) {
	return extredis.NewStreamPipeline(extredis.StreamPipelineConfig{
		Client: rdb,
		Spider: "catalog",
		MaxLen: 100_000,
	})
}
```

## 关系型 Frontier 与冷却存储

面向无需 Redis 的 PostgreSQL 或 MySQL 8+ 分布式抓取，`ext/sql` 提供关系型 `anansi.Frontier`（兼实现 `anansi.CountingFrontier`）与 `anansi.CooldownStore`，采用事务性 `FOR UPDATE SKIP LOCKED`、原子围栏令牌（不变量 2）、保留失败预算的 `NackDefer`（不变量 3）与单调 `GREATEST` 冷却 Upsert：

| 后端 | 幂等建表函数 | 构造函数 |
| :--- | :--- | :--- |
| **PostgreSQL** | `EnsurePostgresFrontierSchema` / `EnsurePostgresCooldownSchema` | `NewPostgresFrontier`、`NewPostgresCooldownStore` |
| **MySQL 8+** | `EnsureMySQLFrontierSchema` / `EnsureMySQLCooldownSchema` | `NewMySQLFrontier`、`NewMySQLCooldownStore` |

```go
package main

import (
	"context"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

func buildPostgresFrontierAndCooldown(ctx context.Context, pgPool *pgxpool.Pool) (*extsql.PostgresFrontier, *anansi.HostBreaker, func(), error) {
	if err := extsql.EnsurePostgresFrontierSchema(ctx, pgPool); err != nil {
		return nil, nil, nil, err
	}
	if err := extsql.EnsurePostgresCooldownSchema(ctx, pgPool); err != nil {
		return nil, nil, nil, err
	}
	frontier, err := extsql.NewPostgresFrontier(pgPool, "catalog", extsql.WithFrontierDefaultLeaseTTL(45*time.Second))
	if err != nil {
		return nil, nil, nil, err
	}
	cooldowns, err := extsql.NewPostgresCooldownStore(pgPool, "catalog")
	if err != nil {
		_ = frontier.Close()
		return nil, nil, nil, err
	}
	breaker := anansi.NewHostBreaker(anansi.WithBreakerCooldownStore(cooldowns))
	return frontier, breaker, func() {
		_ = frontier.Close()
		_ = cooldowns.Close()
	}, nil
}
```

<details class="anansi-fold">
<summary>展开 MySQL 8+ 关系型 Frontier 与 CooldownStore 配置</summary>

```go
package main

import (
	"context"
	stdsql "database/sql"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
)

func buildMySQLFrontierAndCooldown(ctx context.Context, mysqlDB *stdsql.DB) (*extsql.MySQLFrontier, *anansi.HostBreaker, func(), error) {
	if err := extsql.EnsureMySQLFrontierSchema(ctx, mysqlDB); err != nil {
		return nil, nil, nil, err
	}
	if err := extsql.EnsureMySQLCooldownSchema(ctx, mysqlDB); err != nil {
		return nil, nil, nil, err
	}
	frontier, err := extsql.NewMySQLFrontier(mysqlDB, "catalog", extsql.WithFrontierDefaultLeaseTTL(45*time.Second))
	if err != nil {
		return nil, nil, nil, err
	}
	cooldowns, err := extsql.NewMySQLCooldownStore(mysqlDB, "catalog")
	if err != nil {
		_ = frontier.Close()
		return nil, nil, nil, err
	}
	breaker := anansi.NewHostBreaker(anansi.WithBreakerCooldownStore(cooldowns))
	return frontier, breaker, func() {
		_ = frontier.Close()
		_ = cooldowns.Close()
	}, nil
}
```

</details>

## 流式 Blob 存储（`FSBlobStore`）

> [!NOTE]
> 配合 `anansi.WithBodyMode(anansi.BodyStream)` 使用 `FSBlobStore`，以 **O(1) 内存**将 PDF、图片或归档文件流式写入 `<dir>/<sha256[0:2]>/<sha256><safeExt>`，并自动按内容哈希去重（`BlobMeta.Deduped`）。

```go
package main

import (
	"context"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func savePDFStream(ctx context.Context, resp *anansi.Response) (anansi.BlobMeta, error) {
	blobs, err := anansi.NewFSBlobStore("./blobs", anansi.WithBlobMaxBytes(50<<20))
	if err != nil {
		return anansi.BlobMeta{}, err
	}
	defer blobs.Close()

	return blobs.PutStream(ctx, "report.pdf", resp.BodyStream)
}
```

## 下一步

- [去重与检查点](dedup-checkpoint.md) — Ack 后去重、断点检查点与抓取预算
- [选择器与 Feed](selector-parsing.md) — 多字符集 CSS/XPath、JSON-LD、Markdown 与 XML 订阅源
- [模块与 SPI 速查](../recipes.md) — 完整 SPI 后端矩阵与集成测试命令
