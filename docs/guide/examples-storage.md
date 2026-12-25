# Database & File Storage

**Modules:** `anansi`, `ext/sql`, `ext/mongo`, `ext/redis` · **Runnable Demo:** [`sql_mongo_pipelines` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/ext/sql_mongo_pipelines/main.go) · [`pagination_meta` ↗](https://github.com/ShellMonster/anansi-spider/blob/main/examples/pagination_meta/main.go)

Anansi Spider buffers emitted structs into columnar `*anansi.ItemBatch` slices (ADR-07) and defaults every database pipeline to idempotent Upsert so crash redeliveries never duplicate rows (Invariant 5). Below are five copy-paste recipes covering MySQL, PostgreSQL, MongoDB, files/Redis Streams with delta filtering, and O(1)-RAM media downloads.

## 1. MySQL Chunked Upsert Pipeline

Annotate your output struct with `anansi:"<col>[,unique][,update]"` and `TableName() string`. `extsql.NewMySQLPipeline` splits large batches within MySQL's `65535` bind-parameter limit and `max_allowed_packet`, automatically retrying InnoDB deadlocks (`1213`) and lock-wait timeouts (`1205`):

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
		ConflictPolicy:     extsql.ConflictUpsert, // ON DUPLICATE KEY UPDATE (default)
		MaxRowsPerChunk:    1000,
		MaxDeadlockRetries: 3,
		UseRowAlias:        true, // MySQL 8.0.19+ AS _anansi_new syntax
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
> **Invariant 5 (Idempotent Persistence Default):** Because Anansi Spider guarantees at-least-once delivery across worker restarts, keep `ConflictPolicy: ConflictUpsert` (or `ConflictIgnore`) and define matching `UNIQUE` / `PRIMARY KEY` indexes on your `anansi:"...,unique"` columns.

## 2. PostgreSQL UNNEST Batch Upsert

`extsql.NewPostgresPipeline` converts each columnar `ItemBatch` into typed `pgx/v5` arrays and executes a single `INSERT ... SELECT * FROM UNNEST(...) ON CONFLICT DO UPDATE` per chunk:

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

## 3. MongoDB Chunked BulkWrite Upsert

`extmongo.NewMongoPipeline` translates columnar batches into chunked MongoDB v2 `BulkWrite` upserts and can automatically create compound unique indexes matching your `unique` tag columns:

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

## 4. CSV, JSONL, Redis Streams & Delta

Fan out items to rotated/gzipped CSV or JSONL files and Redis Streams, or wrap any downstream pipeline with `anansi.NewDeltaPipeline` so unchanged rows are skipped before hitting the database or stream:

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

	// Only forward new or changed rows to Redis Streams; hashes persist after WriteBatch succeeds.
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

## 5. Streaming Images & Large Files

Download images, PDFs, or archives in O(1) memory by requesting `anansi.WithBodyMode(anansi.BodyStream)` and piping `resp.BodyStream` straight into content-addressed `anansi.FSBlobStore`:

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
	// Schedule media requests with anansi.WithBodyMode(anansi.BodyStream) to skip buffering.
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

## Storage Backend Comparison

| Backend | Constructor | Conflict Handling | Best For |
| :--- | :--- | :--- | :--- |
| **MySQL** | `extsql.NewMySQLPipeline` | `ON DUPLICATE KEY UPDATE` | Transactional relational tables, InnoDB deadlock-safe batching |
| **PostgreSQL** | `extsql.NewPostgresPipeline` | `UNNEST` + `ON CONFLICT DO UPDATE` | High-throughput analytical & relational tables (`pgx/v5`) |
| **MongoDB** | `extmongo.NewMongoPipeline` | Unordered `BulkWrite` Upsert | Semi-structured documents with auto-ensured unique indexes |
| **Files / Streams / Blobs** | `CSVPipeline`, `JSONLPipeline`, `StreamPipeline`, `FSBlobStore` | `DeltaPipeline` hash filter / SHA-256 dedup | Exports, event queues, and O(1)-RAM binary downloads |

## Next Steps

- [Pipelines & File Blobs](pipelines-storage.md) — Deep dive into `ItemBatch`, `DeltaPipeline`, and SQL/Mongo options
- [Anti-Bot, TLS & Browser](examples-antibot-js.md) — Handle protected targets with proxies, TLS profiles, and Chromium
- [Distributed & Resumable](examples-distributed.md) — Combine database pipelines with distributed frontiers
