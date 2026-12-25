# Pipelines, Delta & Blobs

Anansi Spider eliminates `[]map[string]any` allocations by buffering emitted structs into columnar `*anansi.ItemBatch` slices (ADR-07) and defaulting all database sinks to idempotent Upsert/Ignore (Invariant 5).

## Columnar `ItemBatch` & `TableNamer`

Implement `TableName() string` (`anansi.TableNamer`) and annotate fields with `anansi:"<column>[,unique][,update][,-]"`:

- **`unique`**: Conflict key columns used for `ON CONFLICT (...)` (Postgres), `ON DUPLICATE KEY` / unique index (MySQL/Mongo), and `DeltaPipeline` row identity.
- **`update`**: Columns updated on conflict or `OpUpdate` (`EmitUpdateItem[T]`).
- **`-`**: Skips the field from columnar extraction.

A compiled per-type `sync.Map` schema extractor inspects each concrete struct type once, sustaining `32.00M items/s` across `100k` records in a constant `8` allocations.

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

## Built-In File Pipelines (Rotated & Gzipped)

Root `package anansi` ships `ConsolePipeline`, `CSVPipeline`, and `JSONLPipeline`. Both file pipelines support bounded open FD pools, size-based part rotation (re-writing CSV headers per rotated part), and clean gzip finalization:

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

## Incremental Delta Crawling (`304` + `DeltaPipeline`)

Combine HTTP conditional validation with row-level content hashing using `MemoryFreshnessStore` (single-node) or `ext/redis.FreshnessStore` (distributed):

1. **`ConditionalFetchMiddleware(freshness, opts...)`**: Injects `If-None-Match` / `If-Modified-Since` on eligible `GET`/`HEAD` requests, saves `200 OK` validators (default `24h` TTL), optionally drops `304 Not Modified` responses (`WithConditionalDropNotModified(true)`), and enforces SSOT auth/`Set-Cookie` isolation (opt-in `WithConditionalAuthenticated`).
2. **`DeltaPipeline(downstream, freshness, opts...)`**: Deduplicates intra-batch unique keys (last-write-wins), computes canonical type-tagged content hashes (`"save:<sha256>"` / `"update:<sha256>"`), forwards only changed rows to `downstream`, and persists updated hashes **strictly after** `downstream.WriteBatch` succeeds (default `7d` TTL).

## Database & Stream Pipelines (`ext/sql`, `ext/mongo`, `ext/redis`)

| Module | Constructor | Write Path & Defaults |
| :--- | :--- | :--- |
| **`ext/sql` (PostgreSQL)** | `extsql.NewPostgresPipeline(pool, cfg)` | `pgx/v5` typed-array `UNNEST` Upsert (`ConflictUpsert` default, intra-chunk key dedup) |
| **`ext/sql` (MySQL)** | `extsql.NewMySQLPipeline(db, cfg)` | Chunked multi-row `ON DUPLICATE KEY UPDATE` (respects `65535` binds & `max_allowed_packet`, InnoDB deadlock retry) |
| **`ext/sql` (Frontier)** | `extsql.NewPostgresFrontier` / `NewMySQLFrontier` | Relational Mercator queue (`FOR UPDATE SKIP LOCKED`, fencing tokens, `NackDefer`, per-bucket cooldowns) |
| **`ext/sql` (Cooldown)** | `extsql.NewPostgresCooldownStore` / `NewMySQLCooldownStore` | Persistent distributed `HostBreaker` cooldowns (`GREATEST` monotonic upsert) |
| **`ext/sql` (Lock)** | `extsql.NewMySQLDistributedLock(db, opts...)` | Zero-Redis session-scoped `GET_LOCK` on pinned `*sql.Conn` with `driver.ErrBadConn` taint eviction |
| **`ext/mongo`** | `extmongo.NewMongoPipeline(db, opts...)` | Chunked MongoDB v2 `BulkWrite` Upsert/Ignore (`WithAutoEnsureUniqueIndex`, cycle-safe `bson:",inline"`) |
| **`ext/redis`** | `extredis.NewStreamPipeline(cfg, opts...)` | Pipelined chunked `XADD` with `MAXLEN ~ 100,000` trimming (`WireEnvelope`-encoded `StreamRecord`) |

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

## Relational Frontiers & Cooldown Stores (`ext/sql`)

For Redis-free distributed crawling on PostgreSQL or MySQL 8+, `ext/sql` provides relational `anansi.Frontier` (+ `anansi.CountingFrontier`) and `anansi.CooldownStore` backends:

- **Frontiers (`PostgresFrontier` / `MySQLFrontier`)**: Initialize tables (`anansi_frontier_requests`, `anansi_frontier_buckets`) idempotently via `extsql.EnsurePostgresFrontierSchema` / `extsql.EnsureMySQLFrontierSchema`. Uses transactional `FOR UPDATE SKIP LOCKED` claims, atomic fencing tokens (Invariant 2), failure-budget-preserving `NackDefer` (Invariant 3), per-bucket Mercator cooldowns, and PK-order sorting + InnoDB deadlock retries in MySQL.
- **Frontier options (`FrontierOption`)**: `WithFrontierTable`, `WithFrontierBucketsTable`, `WithFrontierPolicy`, `WithFrontierClock`, and `WithFrontierDefaultLeaseTTL` (default `30s`).
- **Cooldown stores (`PostgresCooldownStore` / `MySQLCooldownStore`)**: Initialize `anansi_host_cooldowns` via `extsql.EnsurePostgresCooldownSchema` / `extsql.EnsureMySQLCooldownSchema`; wire into `anansi.NewHostBreaker(anansi.WithBreakerCooldownStore(store))` (supports `WithCooldownTable`, `WithCooldownClock`).

```go
package main

import (
	"context"
	stdsql "database/sql"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

func buildSQLFrontiersAndCooldowns(
	ctx context.Context,
	pgPool *pgxpool.Pool,
	mysqlDB *stdsql.DB,
) error {
	// PostgreSQL relational Frontier + CooldownStore
	if err := extsql.EnsurePostgresFrontierSchema(ctx, pgPool); err != nil {
		return err
	}
	if err := extsql.EnsurePostgresCooldownSchema(ctx, pgPool); err != nil {
		return err
	}
	pgFrontier, err := extsql.NewPostgresFrontier(
		pgPool,
		"catalog",
		extsql.WithFrontierDefaultLeaseTTL(45*time.Second),
	)
	if err != nil {
		return err
	}
	defer pgFrontier.Close()

	pgCooldowns, err := extsql.NewPostgresCooldownStore(pgPool, "catalog")
	if err != nil {
		return err
	}
	defer pgCooldowns.Close()

	// MySQL 8+ relational Frontier + CooldownStore
	if err := extsql.EnsureMySQLFrontierSchema(ctx, mysqlDB); err != nil {
		return err
	}
	if err := extsql.EnsureMySQLCooldownSchema(ctx, mysqlDB); err != nil {
		return err
	}
	mysqlFrontier, err := extsql.NewMySQLFrontier(
		mysqlDB,
		"catalog",
		extsql.WithFrontierDefaultLeaseTTL(45*time.Second),
	)
	if err != nil {
		return err
	}
	defer mysqlFrontier.Close()

	mysqlCooldowns, err := extsql.NewMySQLCooldownStore(mysqlDB, "catalog")
	if err != nil {
		return err
	}
	defer mysqlCooldowns.Close()

	_ = anansi.NewHostBreaker(anansi.WithBreakerCooldownStore(pgCooldowns))
	return nil
}
```

## Content-Addressed Streaming Blobs (`FSBlobStore`)

Pair `anansi.WithBodyMode(anansi.BodyStream)` with `FSBlobStore` to stream PDFs, images, or archives to disk in **O(1) RAM** at `<dir>/<sha256[0:2]>/<sha256><safeExt>` with content deduplication (`BlobMeta.Deduped`):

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
