# 数据入库实战

**模块：** `anansi`、`ext/sql`、`ext/mongo`、`ext/redis` · **可运行示例：** [`sql_mongo_pipelines` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/sql_mongo_pipelines/main.go) · [`pagination_meta` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/pagination_meta/main.go)

Anansi Spider 采用列式 `*anansi.ItemBatch` 批量缓冲输出数据（ADR-07），且所有内置数据库写入器默认采用幂等 Upsert，确保节点异常重试时不会产生重复记录（不变量 5）。下文提供五套可直接复用的入库方案，涵盖 MySQL、PostgreSQL、MongoDB、文件与 Redis Streams 增量过滤以及 O(1) 内存流式文件下载。

## 1. 写入 MySQL（分块批量 Upsert）

在输出结构体上标注 `anansi:"<列名>[,unique][,update]"` 并实现 `TableName() string`。`extsql.NewMySQLPipeline` 会按 MySQL `65535` 绑定参数上限与 `max_allowed_packet` 自动分块，并在遇到 InnoDB 死锁（`1213`）或锁等待超时（`1205`）时自动退避重试：

```go
package main

import (
	stdsql "database/sql"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
)

type Product struct {
	SKU       string    `anansi:"sku,unique"`
	Title     string    `anansi:"title,update"`
	Price     float64   `anansi:"price,update"`
	UpdatedAt time.Time `anansi:"updated_at,update"`
}

func (Product) TableName() string { return "products" }

func newMySQLPipelineEngine(db *stdsql.DB) (*anansi.Engine, *extsql.MySQLPipeline, error) {
	pipe, err := extsql.NewMySQLPipeline(db, extsql.MySQLPipelineConfig{
		ConflictPolicy:     extsql.ConflictUpsert, // 默认 ON DUPLICATE KEY UPDATE
		MaxRowsPerChunk:    1000,
		MaxDeadlockRetries: 3,
		UseRowAlias:        true, // MySQL 8.0.19+ AS _anansi_new 语法
	})
	if err != nil {
		return nil, nil, err
	}
	eng := anansi.NewEngine(
		anansi.WithConcurrency(8),
		anansi.WithPipeline(pipe),
	)
	return eng, pipe, nil
}
```

> [!IMPORTANT]
> **系统不变量 5（默认幂等持久化）：** 由于框架在宕机恢复时保证至少一次投递，生产环境请保持默认的 `ConflictUpsert`（或 `ConflictIgnore`），并在数据库表中为 `anansi:"...,unique"` 对应的列建立 `UNIQUE` 或 `PRIMARY KEY` 索引。

## 2. 写入 PostgreSQL（UNNEST 批量 Upsert）

`extsql.NewPostgresPipeline` 将列式 `ItemBatch` 直接映射为 `pgx/v5` 强类型数组，每个分块仅发一条 `INSERT ... SELECT * FROM UNNEST(...) ON CONFLICT DO UPDATE` 语句，大幅降低往返开销：

```go
package main

import (
	"context"

	"github.com/ShellMonster/anansi-spider/anansi"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

func newPostgresPipeline(ctx context.Context, dsn string) (*anansi.Engine, func(), error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, nil, err
	}
	pipe, err := extsql.NewPostgresPipeline(pool, extsql.PostgresPipelineConfig{
		ConflictPolicy:  extsql.ConflictUpsert,
		MaxRowsPerChunk: 5000,
		ColumnTypes: map[string]string{
			"products.price": "numeric",
		},
	})
	if err != nil {
		pool.Close()
		return nil, nil, err
	}
	eng := anansi.NewEngine(anansi.WithPipeline(pipe))
	cleanup := func() {
		_ = eng.Close()
		_ = pipe.Close()
		pool.Close()
	}
	return eng, cleanup, nil
}
```

## 3. 写入 MongoDB（分块 BulkWrite Upsert）

`extmongo.NewMongoPipeline` 将列式批次转换为分块 MongoDB v2 `BulkWrite` Upsert，并支持按结构体 `unique` 标签自动创建唯一复合索引：

```go
package main

import (
	"context"

	"github.com/ShellMonster/anansi-spider/anansi"
	extmongo "github.com/ShellMonster/anansi-spider/ext/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func newMongoPipeline(ctx context.Context, uri, dbName string) (*anansi.Engine, func(context.Context), error) {
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return nil, nil, err
	}
	pipe, err := extmongo.NewMongoPipeline(
		client.Database(dbName),
		extmongo.WithConflictPolicy(extmongo.ConflictUpsert),
		extmongo.WithAutoEnsureUniqueIndex(true),
		extmongo.WithMaxModelsPerBulk(500),
		extmongo.WithOrdered(false),
	)
	if err != nil {
		_ = client.Disconnect(ctx)
		return nil, nil, err
	}
	eng := anansi.NewEngine(anansi.WithPipeline(pipe))
	cleanup := func(c context.Context) {
		_ = eng.Close()
		_ = pipe.Close()
		_ = client.Disconnect(c)
	}
	return eng, cleanup, nil
}
```

## 4. 写入 CSV、JSONL、Redis Streams 与增量过滤

你可以同时将采集结果分流至自动轮转/压缩的 CSV、JSONL 文件与 Redis Streams；在外层套一层 `anansi.NewDeltaPipeline`，即可自动跳过内容未变化的重复行，仅向下游推送新增或变更记录：

```go
package main

import (
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

func buildFileAndStreamPipelines(rdb goredis.UniversalClient) ([]anansi.Pipeline, func(), error) {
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
	streamPipe, err := extredis.NewStreamPipeline(extredis.StreamPipelineConfig{
		Client:    rdb,
		Spider:    "catalog",
		MaxLen:    100_000,
		ChunkSize: 256,
	})
	if err != nil {
		_ = csvPipe.Close()
		_ = jsonlPipe.Close()
		return nil, nil, err
	}

	// 仅在数据新增或字段变更时写入 Redis Streams，且哈希在 WriteBatch 成功后才落盘。
	freshness := anansi.NewMemoryFreshnessStore()
	deltaStream := anansi.NewDeltaPipeline(streamPipe, freshness, anansi.WithDeltaTTL(7*24*time.Hour))

	cleanup := func() {
		_ = deltaStream.Close()
		_ = freshness.Close()
		_ = jsonlPipe.Close()
		_ = csvPipe.Close()
	}
	return []anansi.Pipeline{csvPipe, jsonlPipe, deltaStream}, cleanup, nil
}
```

## 5. 图片与大文件流式下载

抓取图片、PDF 或大体积附件时，在请求上启用 `anansi.WithBodyMode(anansi.BodyStream)` 跳过整包内存缓冲，直接将 `resp.BodyStream` 流入按 SHA-256 内容寻址去重的 `anansi.FSBlobStore`，保持恒定 O(1) 内存占用：

```go
package main

import (
	"context"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type MediaAsset struct {
	URL    string `anansi:"url,unique"`
	SHA256 string `anansi:"sha256,update"`
	Path   string `anansi:"path,update"`
	Size   int64  `anansi:"size,update"`
}

func (MediaAsset) TableName() string { return "media_assets" }

func registerMediaHandler(r *anansi.Router, blobs *anansi.FSBlobStore) {
	// 发起媒体请求时附加 anansi.WithBodyMode(anansi.BodyStream)，避免整包读入内存。
	r.Handle("media", func(ctx context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		defer resp.BodyStream.Close()
		meta, err := blobs.PutStream(ctx, resp.URL, resp.BodyStream)
		if err != nil {
			return err
		}
		return scope.EmitItem[MediaAsset](MediaAsset{
			URL:    resp.URL,
			SHA256: meta.SHA256,
			Path:   meta.Path,
			Size:   meta.Size,
		})
	})
}

func openBlobStore(dir string) (*anansi.FSBlobStore, error) {
	return anansi.NewFSBlobStore(dir, anansi.WithBlobMaxBytes(100<<20))
}
```

## 存储后端选型对比

| 存储后端 | 构造方法 | 冲突与去重机制 | 适用场景 |
| :--- | :--- | :--- | :--- |
| **MySQL** | `extsql.NewMySQLPipeline` | `ON DUPLICATE KEY UPDATE` | 关系型业务表入库，内置 InnoDB 死锁重试与参数分块 |
| **PostgreSQL** | `extsql.NewPostgresPipeline` | `UNNEST` + `ON CONFLICT DO UPDATE` | 高吞吐关系型与分析型表写入（基于 `pgx/v5`） |
| **MongoDB** | `extmongo.NewMongoPipeline` | 无序 `BulkWrite` Upsert | 半结构化文档存储，支持按标签自动建唯一索引 |
| **文件 / 流 / 附件** | `CSVPipeline`、`JSONLPipeline`、`StreamPipeline`、`FSBlobStore` | `DeltaPipeline` 哈希过滤 / SHA-256 去重 | 离线导出、下游消息队列与 O(1) 内存大文件落盘 |

## 下一步

- [数据入库与文件下载](pipelines-storage.md) — 深入了解 `ItemBatch`、`DeltaPipeline` 及各数据库完整配置项
- [反爬与动态页实战](examples-antibot-js.md) — 应对反爬校验、TLS 指纹与 SPA 动态页面
- [分布式与续爬实战](examples-distributed.md) — 将数据库入库与分布式调度队列组合部署
