//go:build integration

package e2e_test

import (
	"context"
	stdsql "database/sql"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	amongo "github.com/ShellMonster/anansi-spider/ext/mongo"
	asql "github.com/ShellMonster/anansi-spider/ext/sql"
	"github.com/ShellMonster/anansi-spider/testkit"
	_ "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgxpool"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestE2EConformance_SQLAndMongoBackends(t *testing.T) {
	t.Run("PostgreSQL", func(t *testing.T) {
		dsn := strings.TrimSpace(os.Getenv("ANANSI_TEST_PG_DSN"))
		if dsn == "" {
			t.Skip("ANANSI_TEST_PG_DSN not set; skipping PostgreSQL SPI conformance")
		}
		baseline := testkit.BaselineGoroutines()

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			t.Fatalf("pgxpool.New: %v", err)
		}
		closed := false
		closePool := func() {
			if !closed {
				closed = true
				pool.Close()
			}
		}
		t.Cleanup(closePool)

		if err := asql.EnsurePostgresSchema(ctx, pool); err != nil {
			t.Fatalf("EnsurePostgresSchema: %v", err)
		}

		if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS "conformance_items" ("id" TEXT PRIMARY KEY, "title" TEXT NOT NULL, "score" BIGINT NOT NULL)`); err != nil {
			t.Fatalf("create conformance_items: %v", err)
		}
		t.Cleanup(func() {
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cleanCancel()
			_, _ = pool.Exec(cleanCtx, `DROP TABLE IF EXISTS "conformance_items"`)
			_, _ = pool.Exec(cleanCtx, `DELETE FROM "anansi_seed_tasks" WHERE "spider" LIKE 'conformance-%'`)
			_, _ = pool.Exec(cleanCtx, `DELETE FROM "anansi_batches" WHERE "spider" IN ('fresh-conformance-spider', 'cas-conformance-spider', 'race-batch-spider')`)
		})

		t.Run("Pipeline", func(t *testing.T) {
			testkit.RunPipelineConformance(t, func(t *testing.T) anansi.Pipeline {
				if _, err := pool.Exec(ctx, `TRUNCATE TABLE "conformance_items"`); err != nil {
					t.Fatalf("truncate conformance_items: %v", err)
				}
				p, err := asql.NewPostgresPipeline(pool, asql.PostgresPipelineConfig{MaxRowsPerChunk: 2})
				if err != nil {
					t.Fatalf("NewPostgresPipeline: %v", err)
				}
				return p
			})
		})

		t.Run("TaskStore", func(t *testing.T) {
			testkit.RunTaskStoreConformance(t, func(t *testing.T) anansi.TaskStore {
				if _, err := pool.Exec(ctx, `DELETE FROM "anansi_seed_tasks" WHERE "spider" LIKE 'conformance-%'`); err != nil {
					t.Fatalf("clean seed tasks: %v", err)
				}
				st, err := asql.NewPostgresTaskStore(pool, asql.TaskStoreConfig{})
				if err != nil {
					t.Fatalf("NewPostgresTaskStore: %v", err)
				}
				return st
			})
		})

		t.Run("BatchStore", func(t *testing.T) {
			testkit.RunBatchStoreConformance(t, func(t *testing.T) anansi.BatchStore {
				if _, err := pool.Exec(ctx, `DELETE FROM "anansi_batches" WHERE "spider" IN ('fresh-conformance-spider', 'cas-conformance-spider', 'race-batch-spider')`); err != nil {
					t.Fatalf("clean batches: %v", err)
				}
				st, err := asql.NewPostgresBatchStore(pool, asql.BatchStoreConfig{})
				if err != nil {
					t.Fatalf("NewPostgresBatchStore: %v", err)
				}
				return st
			})
		})

		closePool()
		testkit.AssertNoGoroutineLeak(t, baseline, 6, 3*time.Second)
	})

	t.Run("MySQL", func(t *testing.T) {
		dsn := strings.TrimSpace(os.Getenv("ANANSI_TEST_MYSQL_DSN"))
		if dsn == "" {
			t.Skip("ANANSI_TEST_MYSQL_DSN not set; skipping MySQL SPI conformance")
		}
		baseline := testkit.BaselineGoroutines()

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		db, err := stdsql.Open("mysql", dsn)
		if err != nil {
			t.Fatalf("sql.Open mysql: %v", err)
		}
		closed := false
		closeDB := func() {
			if !closed {
				closed = true
				_ = db.Close()
			}
		}
		t.Cleanup(closeDB)

		if err := asql.EnsureMySQLSchema(ctx, db); err != nil {
			t.Fatalf("EnsureMySQLSchema: %v", err)
		}
		if _, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS `conformance_items` (`id` VARCHAR(128) PRIMARY KEY, `title` VARCHAR(255) NOT NULL, `score` BIGINT NOT NULL)"); err != nil {
			t.Fatalf("create mysql conformance_items: %v", err)
		}
		t.Cleanup(func() {
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cleanCancel()
			_, _ = db.ExecContext(cleanCtx, "DROP TABLE IF EXISTS `conformance_items`")
			_, _ = db.ExecContext(cleanCtx, "DELETE FROM `anansi_seed_tasks` WHERE `spider` LIKE 'conformance-%'")
			_, _ = db.ExecContext(cleanCtx, "DELETE FROM `anansi_batches` WHERE `spider` IN ('fresh-conformance-spider', 'cas-conformance-spider', 'race-batch-spider')")
		})

		t.Run("Pipeline", func(t *testing.T) {
			testkit.RunPipelineConformance(t, func(t *testing.T) anansi.Pipeline {
				if _, err := db.ExecContext(ctx, "TRUNCATE TABLE `conformance_items`"); err != nil {
					t.Fatalf("truncate conformance_items: %v", err)
				}
				p, err := asql.NewMySQLPipeline(db, asql.MySQLPipelineConfig{MaxRowsPerChunk: 2})
				if err != nil {
					t.Fatalf("NewMySQLPipeline: %v", err)
				}
				return p
			})
		})

		t.Run("TaskStore", func(t *testing.T) {
			testkit.RunTaskStoreConformance(t, func(t *testing.T) anansi.TaskStore {
				if _, err := db.ExecContext(ctx, "DELETE FROM `anansi_seed_tasks` WHERE `spider` LIKE 'conformance-%'"); err != nil {
					t.Fatalf("clean seed tasks: %v", err)
				}
				st, err := asql.NewMySQLTaskStore(db, asql.TaskStoreConfig{})
				if err != nil {
					t.Fatalf("NewMySQLTaskStore: %v", err)
				}
				return st
			})
		})

		t.Run("BatchStore", func(t *testing.T) {
			testkit.RunBatchStoreConformance(t, func(t *testing.T) anansi.BatchStore {
				if _, err := db.ExecContext(ctx, "DELETE FROM `anansi_batches` WHERE `spider` IN ('fresh-conformance-spider', 'cas-conformance-spider', 'race-batch-spider')"); err != nil {
					t.Fatalf("clean batches: %v", err)
				}
				st, err := asql.NewMySQLBatchStore(db, asql.BatchStoreConfig{})
				if err != nil {
					t.Fatalf("NewMySQLBatchStore: %v", err)
				}
				return st
			})
		})

		closeDB()
		testkit.AssertNoGoroutineLeak(t, baseline, 6, 3*time.Second)
	})

	t.Run("MongoDB", func(t *testing.T) {
		uri := strings.TrimSpace(os.Getenv("ANANSI_TEST_MONGO_URI"))
		if uri == "" {
			t.Skip("ANANSI_TEST_MONGO_URI not set; skipping MongoDB SPI conformance")
		}
		baseline := testkit.BaselineGoroutines()

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		client, err := mongodrv.Connect(mongoopts.Client().ApplyURI(uri))
		if err != nil {
			t.Fatalf("mongo.Connect: %v", err)
		}
		closed := false
		closeClient := func() {
			if !closed {
				closed = true
				dCtx, dCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer dCancel()
				_ = client.Disconnect(dCtx)
			}
		}
		t.Cleanup(closeClient)

		if err := client.Ping(ctx, nil); err != nil {
			t.Fatalf("mongo Ping: %v", err)
		}

		dbName := strings.TrimSpace(os.Getenv("ANANSI_TEST_MONGO_DB"))
		if dbName == "" {
			dbName = "anansi_spider_conformance_test"
		}
		db := client.Database(dbName)
		t.Cleanup(func() {
			dCtx, dCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer dCancel()
			_ = db.Collection("conformance_items").Drop(dCtx)
		})

		t.Run("Pipeline", func(t *testing.T) {
			testkit.RunPipelineConformance(t, func(t *testing.T) anansi.Pipeline {
				_ = db.Collection("conformance_items").Drop(ctx)
				p, err := amongo.NewMongoPipeline(db,
					amongo.WithMaxModelsPerBulk(2),
					amongo.WithAutoEnsureUniqueIndex(true),
				)
				if err != nil {
					t.Fatalf("NewMongoPipeline: %v", err)
				}
				return p
			})
		})

		closeClient()
		testkit.AssertNoGoroutineLeak(t, baseline, 6, 3*time.Second)
	})
}
