# 管线、增量与 Blob 存储

Anansi Spider 通过将发射的结构体缓冲为列式 `*anansi.ItemBatch` 切片彻底消除 `[]map[string]any` 分配开销（ADR-07），并让所有内置数据库管线默认遵循幂等 Upsert/Ignore 语义（不变量 5）。

## 列式 `ItemBatch` 与 `TableNamer`

为数据模型实现 `TableName() string`（`anansi.TableNamer`），并通过 `anansi:"<column>[,unique][,update][,-]"` 标签标注字段：

- **`unique`**：唯一冲突键列，用于 PostgreSQL `ON CONFLICT (...)`、MySQL `ON DUPLICATE KEY` / MongoDB 唯一索引，以及 `DeltaPipeline` 的行身份键。
- **`update`**：发生冲突或执行局部更新 `OpUpdate`（`EmitUpdateItem[T]`）时需要更新的列。
- **`-`**：从列式提取中忽略该字段。

基于 `sync.Map` 的按类型编译式 Schema 提取器对每个具体结构体类型仅反射一次，在 `100k` 条记录规模下维持 `32.00M items/s` 吞吐且恒定 `8` 次分配。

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

## 内置文件管线（大小切分与 Gzip 压缩）

核心包 `package anansi` 内置 `ConsolePipeline`、`CSVPipeline` 与 `JSONLPipeline`。两种文件管线均具备有界文件句柄池、按体积切分分片（切分后的每个 CSV 分片都会自动重写表头）以及安全的 Gzip 刷盘收尾：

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

## 增量抓取（`304` 条件请求 + `DeltaPipeline`）

搭配单机 `MemoryFreshnessStore` 或分布式 `ext/redis.FreshnessStore`，组合 HTTP 条件校验与行级内容哈希去重：

1. **`ConditionalFetchMiddleware(freshness, opts...)`**：对符合条件的 `GET`/`HEAD` 请求自动附加 `If-None-Match` / `If-Modified-Since`，保存 `200 OK` 校验头（默认 `24h` TTL），支持自动丢弃 `304 Not Modified`（`WithConditionalDropNotModified(true)`），并严格执行 SSOT 认证/`Set-Cookie` 隔离（需通过 `WithConditionalAuthenticated` 显式开启）。
2. **`DeltaPipeline(downstream, freshness, opts...)`**：对批内唯一键去重（last-write-wins），计算带类型标签的规范化内容哈希（`"save:<sha256>"` / `"update:<sha256>"`），仅将真正发生变更的行转发给 `downstream`，并**严格在** `downstream.WriteBatch` 成功后才持久化新哈希（默认 `7d` TTL）。

## 数据库与消息流管线（`ext/sql`、`ext/mongo`、`ext/redis`）

| 模块 | 构造函数 | 写入路径与默认策略 |
| :--- | :--- | :--- |
| **`ext/sql`（PostgreSQL）** | `extsql.NewPostgresPipeline(pool, cfg)` | `pgx/v5` 类型数组 `UNNEST` Upsert（默认 `ConflictUpsert`，批内唯一键去重） |
| **`ext/sql`（MySQL）** | `extsql.NewMySQLPipeline(db, cfg)` | 分块多行 `ON DUPLICATE KEY UPDATE`（遵守 `65535` 占位符与 `max_allowed_packet` 上限，支持 InnoDB 死锁重试） |
| **`ext/sql`（分布式锁）** | `extsql.NewMySQLDistributedLock(db, opts...)` | 无 Redis 场景下基于固定 `*sql.Conn` 会话级 `GET_LOCK` 的分布式锁，异常时通过 `driver.ErrBadConn` 淘汰污染连接 |
| **`ext/mongo`** | `extmongo.NewMongoPipeline(db, opts...)` | 分块 MongoDB v2 `BulkWrite` Upsert/Ignore（`WithAutoEnsureUniqueIndex`、防循环引用 `bson:",inline"`） |
| **`ext/redis`** | `extredis.NewStreamPipeline(cfg, opts...)` | Pipeline 分块 `XADD`，支持 `MAXLEN ~ 100,000` 裁剪（`WireEnvelope` 编码 `StreamRecord`） |

```go
package main

import (
	stdsql "database/sql"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extmongo "github.com/ShellMonster/anansi-spider/ext/mongo"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
	goredis "github.com/redis/go-redis/v9"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
)

func buildStorageBackends(
	rdb goredis.UniversalClient,
	pgPool extsql.PGExecutor,
	mysqlDB *stdsql.DB,
	mongoDB *mongodrv.Database,
) error {
	freshness, err := extredis.NewFreshnessStore(extredis.FreshnessStoreConfig{Client: rdb, Spider: "catalog"})
	if err != nil {
		return err
	}
	defer freshness.Close()

	pgPipe, err := extsql.NewPostgresPipeline(pgPool, extsql.PostgresPipelineConfig{
		ConflictPolicy: extsql.ConflictUpsert,
	})
	if err != nil {
		return err
	}
	deltaPipe := anansi.NewDeltaPipeline(pgPipe, freshness, anansi.WithDeltaTTL(7*24*time.Hour))
	defer deltaPipe.Close()

	mysqlPipe, err := extsql.NewMySQLPipeline(mysqlDB, extsql.MySQLPipelineConfig{ConflictPolicy: extsql.ConflictUpsert})
	if err != nil {
		return err
	}
	defer mysqlPipe.Close()

	mysqlLock, err := extsql.NewMySQLDistributedLock(mysqlDB)
	if err != nil {
		return err
	}
	defer mysqlLock.Close()

	mongoPipe, err := extmongo.NewMongoPipeline(
		mongoDB,
		extmongo.WithConflictPolicy(extmongo.ConflictUpsert),
		extmongo.WithAutoEnsureUniqueIndex(true),
		extmongo.WithMaxModelsPerBulk(1000),
	)
	if err != nil {
		return err
	}
	defer mongoPipe.Close()

	streamPipe, err := extredis.NewStreamPipeline(extredis.StreamPipelineConfig{
		Client: rdb,
		Spider: "catalog",
		MaxLen: 100_000,
	})
	if err != nil {
		return err
	}
	return streamPipe.Close()
}
```

## 内容寻址流式 Blob 存储（`FSBlobStore`）

配合 `anansi.WithBodyMode(anansi.BodyStream)` 使用 `FSBlobStore`，以 **O(1) 内存**将 PDF、图片或归档文件流式写入 `<dir>/<sha256[0:2]>/<sha256><safeExt>`，并自动按内容哈希去重（`BlobMeta.Deduped`）：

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
