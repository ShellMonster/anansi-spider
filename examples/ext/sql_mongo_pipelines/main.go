package main

import (
	"context"
	stdsql "database/sql"
	"flag"
	"fmt"
	"iter"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extmongo "github.com/ShellMonster/anansi-spider/ext/mongo"
	extsql "github.com/ShellMonster/anansi-spider/ext/sql"
	_ "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgxpool"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"
)

// CatalogRow is a columnar output record shared across PostgreSQL, MySQL, and MongoDB.
type CatalogRow struct {
	ID    int64   `anansi:"id,unique" bson:"id" json:"id"`
	Title string  `anansi:"title,update" bson:"title" json:"title"`
	Price float64 `anansi:"price,update" bson:"price" json:"price"`
}

func (CatalogRow) TableName() string { return "anansi_demo_catalog" }

type demoSpider struct {
	baseURL string
}

func (s *demoSpider) Name() string { return "sql-mongo-demo" }

func (s *demoSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	urls := make([]string, 0, 5)
	for i := 1; i <= 5; i++ {
		urls = append(urls, fmt.Sprintf("%s/catalog/%d", s.baseURL, i))
	}
	return anansi.SeedURLs(urls, anansi.WithHandler("row"))
}

func (s *demoSpider) Register(r *anansi.Router) {
	r.Handle("row", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		row, err := resp.JSON[CatalogRow]()
		if err != nil {
			return err
		}
		return scope.EmitItem[CatalogRow](row)
	})
}

func newCatalogServer() *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/catalog/", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/catalog/"))
		if err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = fmt.Fprintf(w, `{"id":%d,"title":"Columnar Product #%d","price":%.2f}`, id, id, 19.99+float64(id))
	})
	return httptest.NewServer(mux)
}

func runCrawl(ctx context.Context, baseURL string, pipe anansi.Pipeline, logger *slog.Logger) (anansi.StatsSnapshot, error) {
	eng, err := anansi.NewAirSpider(
		&demoSpider{baseURL: baseURL},
		anansi.WithConcurrency(4),
		anansi.WithPipeline(pipe),
		anansi.WithItemBatchSize(16),
		anansi.WithItemFlushInterval(30*time.Millisecond),
		anansi.WithPollInterval(15*time.Millisecond),
		anansi.WithLogger(logger),
	)
	if err != nil {
		return anansi.StatsSnapshot{}, err
	}
	defer eng.Close()
	if err := eng.Start(ctx); err != nil {
		return anansi.StatsSnapshot{}, err
	}
	return eng.Stats(), nil
}

func runPostgres(ctx context.Context, dsn, baseURL string, logger *slog.Logger) error {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("pgxpool.New: %w", err)
	}
	defer pool.Close()

	if err := extsql.EnsurePostgresSchema(ctx, pool); err != nil {
		return fmt.Errorf("EnsurePostgresSchema: %w", err)
	}
	const createDDL = `CREATE TABLE IF NOT EXISTS "anansi_demo_catalog" ("id" BIGINT PRIMARY KEY, "title" TEXT NOT NULL, "price" DOUBLE PRECISION NOT NULL)`
	if _, err := pool.Exec(ctx, createDDL); err != nil {
		return fmt.Errorf("create catalog table: %w", err)
	}

	// Control Plane stores (PostgreSQL FOR UPDATE SKIP LOCKED + monotonic batches).
	taskStore, err := extsql.NewPostgresTaskStore(pool, extsql.TaskStoreConfig{})
	if err != nil {
		return err
	}
	defer taskStore.Close()
	batchStore, err := extsql.NewPostgresBatchStore(pool, extsql.BatchStoreConfig{})
	if err != nil {
		return err
	}
	defer batchStore.Close()
	if _, err := batchStore.CurrentBatch(ctx, "sql-mongo-demo"); err != nil {
		return fmt.Errorf("CurrentBatch: %w", err)
	}

	// Columnar PostgreSQL UNNEST Upsert pipeline (Invariant 5).
	pipe, err := extsql.NewPostgresPipeline(pool, extsql.PostgresPipelineConfig{
		ConflictPolicy:  extsql.ConflictUpsert,
		MaxRowsPerChunk: 500,
	})
	if err != nil {
		return err
	}
	defer pipe.Close()

	stats, err := runCrawl(ctx, baseURL, pipe, logger)
	if err != nil {
		return err
	}
	fmt.Printf("PostgreSQL UNNEST Upsert complete: downloads=%d items_saved=%d\n", stats.DownloadsSuccess, stats.ItemsSaved)
	return nil
}

func runMySQL(ctx context.Context, dsn, baseURL string, logger *slog.Logger) error {
	db, err := stdsql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("sql.Open mysql: %w", err)
	}
	defer db.Close()

	if err := extsql.EnsureMySQLSchema(ctx, db); err != nil {
		return fmt.Errorf("EnsureMySQLSchema: %w", err)
	}
	const createDDL = "CREATE TABLE IF NOT EXISTS `anansi_demo_catalog` (`id` BIGINT PRIMARY KEY, `title` VARCHAR(255) NOT NULL, `price` DOUBLE NOT NULL)"
	if _, err := db.ExecContext(ctx, createDDL); err != nil {
		return fmt.Errorf("create catalog table: %w", err)
	}

	// Leader election via MySQL session-scoped GET_LOCK with safe bad-conn eviction.
	lock, err := extsql.NewMySQLDistributedLock(db, extsql.WithMySQLLockPrefix("anansi_demo:"))
	if err != nil {
		return err
	}
	defer lock.Close()
	lease, acquired, err := lock.Acquire(ctx, "leader", "example-worker", 15*time.Second)
	if err != nil {
		return fmt.Errorf("MySQLDistributedLock.Acquire: %w", err)
	}
	if acquired {
		defer func() { _ = lock.Release(context.Background(), lease) }()
	}

	// Control Plane stores (MySQL TaskStore + BatchStore).
	taskStore, err := extsql.NewMySQLTaskStore(db, extsql.TaskStoreConfig{})
	if err != nil {
		return err
	}
	defer taskStore.Close()
	batchStore, err := extsql.NewMySQLBatchStore(db, extsql.BatchStoreConfig{})
	if err != nil {
		return err
	}
	defer batchStore.Close()
	if _, err := batchStore.CurrentBatch(ctx, "sql-mongo-demo"); err != nil {
		return fmt.Errorf("CurrentBatch: %w", err)
	}

	// Chunked multi-row ON DUPLICATE KEY UPDATE pipeline.
	pipe, err := extsql.NewMySQLPipeline(db, extsql.MySQLPipelineConfig{
		ConflictPolicy:  extsql.ConflictUpsert,
		MaxRowsPerChunk: 500,
	})
	if err != nil {
		return err
	}
	defer pipe.Close()

	stats, err := runCrawl(ctx, baseURL, pipe, logger)
	if err != nil {
		return err
	}
	fmt.Printf("MySQL chunked Upsert complete (leader_lock=%v): downloads=%d items_saved=%d\n",
		acquired, stats.DownloadsSuccess, stats.ItemsSaved)
	return nil
}

func runMongo(ctx context.Context, uri, dbName, baseURL string, logger *slog.Logger) error {
	cli, err := mongodrv.Connect(mongoopts.Client().ApplyURI(uri))
	if err != nil {
		return fmt.Errorf("mongo.Connect: %w", err)
	}
	defer func() {
		dCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = cli.Disconnect(dCtx)
	}()
	if err := cli.Ping(ctx, nil); err != nil {
		return fmt.Errorf("mongo.Ping: %w", err)
	}

	pipe, err := extmongo.NewMongoPipeline(
		cli.Database(dbName),
		extmongo.WithConflictPolicy(extmongo.ConflictUpsert),
		extmongo.WithAutoEnsureUniqueIndex(true),
		extmongo.WithMaxModelsPerBulk(500),
	)
	if err != nil {
		return err
	}
	defer pipe.Close()

	stats, err := runCrawl(ctx, baseURL, pipe, logger)
	if err != nil {
		return err
	}
	fmt.Printf("MongoDB BulkWrite Upsert complete (db=%s): downloads=%d items_saved=%d\n",
		dbName, stats.DownloadsSuccess, stats.ItemsSaved)
	return nil
}

func main() {
	backend := flag.String("backend", "postgres", "target persistence backend: postgres | mysql | mongo")
	dsn := flag.String("dsn", "", "database DSN or MongoDB URI (e.g. postgres://..., user:pass@tcp(127.0.0.1:3306)/db?parseTime=true, mongodb://127.0.0.1:27017)")
	mongoDB := flag.String("mongo-db", "anansi_demo", "MongoDB database name when -backend=mongo")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage: go run ./sql_mongo_pipelines -backend=<postgres|mysql|mongo> -dsn=<connection-string>\n\n")
		flag.PrintDefaults()
	}
	flag.Parse()

	if *dsn == "" {
		fmt.Fprintf(os.Stderr, "error: -dsn is required for backend=%q\n\n", *backend)
		flag.Usage()
		os.Exit(2)
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))

	srv := newCatalogServer()
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var err error
	switch strings.ToLower(*backend) {
	case "postgres":
		err = runPostgres(ctx, *dsn, srv.URL, logger)
	case "mysql":
		err = runMySQL(ctx, *dsn, srv.URL, logger)
	case "mongo":
		err = runMongo(ctx, *dsn, *mongoDB, srv.URL, logger)
	default:
		err = fmt.Errorf("unsupported -backend %q (expected postgres, mysql, or mongo)", *backend)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s pipeline failed: %v\n", *backend, err)
		os.Exit(1)
	}
}
