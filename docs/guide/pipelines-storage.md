# Pipelines, Delta & Blobs

**Modules:** `anansi`, `ext/sql`, `ext/mongo`, `ext/redis` · **GoDoc:** [ext/sql](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/sql) · [ext/mongo](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/mongo)

Anansi Spider eliminates `[]map[string]any` allocations by buffering emitted structs into columnar `*anansi.ItemBatch` slices (ADR-07) and defaulting all database sinks to idempotent Upsert/Ignore (Invariant 5).

> [!IMPORTANT]
> **Invariant 5 (Idempotent Persistence Default):** Because Post-Ack Dedup (Invariant 4) guarantees at-least-once delivery across crashes, every built-in SQL and Mongo pipeline defaults to `ConflictUpsert` (with intra-chunk unique-key deduplication) so redeliveries never duplicate rows.

## Columnar `ItemBatch` & `TableNamer`

Implement `TableName() string` (`anansi.TableNamer`) and annotate fields with `anansi:"<column>[,unique][,update][,-]"`:

| Tag Flag | Meaning |
| :--- | :--- |
| `unique` | Conflict key columns for Postgres `ON CONFLICT`, MySQL `ON DUPLICATE KEY`, Mongo unique index, and `DeltaPipeline` identity |
| `update` | Columns updated on conflict or partial `OpUpdate` (`EmitUpdateItem[T]`) |
| `-` | Skips the field during compiled per-type schema extraction |

A compiled per-type `sync.Map` schema extractor inspects each struct type once, sustaining `32.00M items/s` across `100k` records in a constant `8` allocations.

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

## Rotated & Gzipped File Pipelines

Root `package anansi` ships `ConsolePipeline`, `CSVPipeline`, and `JSONLPipeline` with bounded open FD pools, size-based part rotation (rewriting CSV headers per part), and clean gzip finalization:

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

## Incremental Delta (`304` & `DeltaPipeline`)

Combine HTTP conditional validation with row-level content hashing using `MemoryFreshnessStore` (single-node) or `ext/redis.FreshnessStore` (distributed):

1. **`ConditionalFetchMiddleware(freshness, opts...)`**: Injects `If-None-Match` / `If-Modified-Since` on eligible `GET`/`HEAD` requests, saves `200 OK` validators (`24h` default TTL), optionally drops `304 Not Modified` (`WithConditionalDropNotModified(true)`), and enforces SSOT auth/`Set-Cookie` isolation (`WithConditionalAuthenticated` opt-in).
2. **`DeltaPipeline(downstream, freshness, opts...)`**: Deduplicates intra-batch unique keys (last-write-wins), computes canonical type-tagged hashes (`"save:<sha256>"` / `"update:<sha256>"`), forwards only changed rows, and saves updated hashes **strictly after** `downstream.WriteBatch` succeeds (`7d` default TTL).

## Database & Stream Pipelines

| Module | Constructor | Write Path & Defaults |
| :--- | :--- | :--- |
| **`ext/sql` (PostgreSQL)** | `extsql.NewPostgresPipeline(pool, cfg)` | `pgx/v5` typed-array `UNNEST` Upsert (`ConflictUpsert` default, intra-chunk key dedup) |
| **`ext/sql` (MySQL)** | `extsql.NewMySQLPipeline(db, cfg)` | Chunked multi-row `ON DUPLICATE KEY UPDATE` (`65535` binds & `max_allowed_packet` safe, InnoDB deadlock retry) |
| **`ext/mongo`** | `extmongo.NewMongoPipeline(db, opts...)` | Chunked MongoDB v2 `BulkWrite` Upsert/Ignore (`WithAutoEnsureUniqueIndex`, cycle-safe `bson:",inline"`) |
| **`ext/redis`** | `extredis.NewStreamPipeline(cfg, opts...)` | Pipelined chunked `XADD` with `MAXLEN ~ 100,000` trimming (`WireEnvelope`-encoded `StreamRecord`) |

### PostgreSQL (`ext/sql` + `DeltaPipeline`)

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

### MySQL (`ext/sql` Pipeline & `MySQLDistributedLock`)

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

### MongoDB v2 (`ext/mongo`)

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

### Redis Streams (`ext/redis`)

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

## Relational Frontiers & Cooldowns

For Redis-free distributed crawling on PostgreSQL or MySQL 8+, `ext/sql` provides relational `anansi.Frontier` (+ `anansi.CountingFrontier`) and `anansi.CooldownStore` backends using `FOR UPDATE SKIP LOCKED`, atomic fencing tokens (Invariant 2), failure-preserving `NackDefer` (Invariant 3), and monotonic `GREATEST` cooldown upserts:

| Backend | Schema Helper | Constructors |
| :--- | :--- | :--- |
| **PostgreSQL** | `EnsurePostgresFrontierSchema` / `EnsurePostgresCooldownSchema` | `NewPostgresFrontier`, `NewPostgresCooldownStore` |
| **MySQL 8+** | `EnsureMySQLFrontierSchema` / `EnsureMySQLCooldownSchema` | `NewMySQLFrontier`, `NewMySQLCooldownStore` |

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
<summary>Expand MySQL 8+ Frontier &amp; CooldownStore setup</summary>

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

## Streaming Blobs (`FSBlobStore`)

> [!NOTE]
> Pair `anansi.WithBodyMode(anansi.BodyStream)` with `FSBlobStore` to stream PDFs, images, or archives to disk in **O(1) RAM** at `<dir>/<sha256[0:2]>/<sha256><safeExt>` with content deduplication (`BlobMeta.Deduped`).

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

## Next Steps

- [Dedup & Checkpoints](dedup-checkpoint.md) — Post-Ack deduplication, checkpoints, and crawl budgets
- [Selectors & Feeds](selector-parsing.md) — Multi-charset CSS/XPath, JSON-LD, Markdown, and XML feeds
- [Modules, SPI & Errors](/reference/modules-spi.md) — Full SPI backend matrix and integration test commands
