//go:build integration

package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPostgresIntegration_PipelineAndControlPlaneStores(t *testing.T) {
	dsn := os.Getenv("ANANSI_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("ANANSI_TEST_PG_DSN not set; skipping PostgreSQL integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	if err := EnsurePostgresSchema(ctx, pool); err != nil {
		t.Fatalf("EnsurePostgresSchema: %v", err)
	}

	// 1. Test PostgresPipeline (OpSave Upsert, OpSave Ignore, OpUpdate).
	table := fmt.Sprintf("anansi_it_products_%d", time.Now().UnixNano())
	createDDL := fmt.Sprintf(`CREATE TABLE "%s" ("id" BIGINT PRIMARY KEY, "title" TEXT NOT NULL, "price" DOUBLE PRECISION NOT NULL)`, table)
	if _, err := pool.Exec(ctx, createDDL); err != nil {
		t.Fatalf("create test table: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), fmt.Sprintf(`DROP TABLE IF EXISTS "%s"`, table))
	}()

	pipe, err := NewPostgresPipeline(pool, PostgresPipelineConfig{MaxRowsPerChunk: 2})
	if err != nil {
		t.Fatalf("NewPostgresPipeline: %v", err)
	}
	defer pipe.Close()

	saveBatch := &anansi.ItemBatch{
		Table:      table,
		Op:         anansi.OpSave,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		RowCount:   3,
		Values: [][]any{
			{int64(1), int64(2), int64(3)},
			{"A", "B", "C"},
			{10.0, 20.0, 30.0},
		},
	}
	if err := pipe.WriteBatch(ctx, saveBatch); err != nil {
		t.Fatalf("initial OpSave: %v", err)
	}

	// Idempotent Upsert updates existing rows.
	upsertBatch := &anansi.ItemBatch{
		Table:      table,
		Op:         anansi.OpSave,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		RowCount:   2,
		Values: [][]any{
			{int64(1), int64(4)},
			{"A-v2", "D"},
			{15.5, 40.0},
		},
	}
	if err := pipe.WriteBatch(ctx, upsertBatch); err != nil {
		t.Fatalf("upsert OpSave: %v", err)
	}

	// OpUpdate updates only price for id=2.
	updBatch := &anansi.ItemBatch{
		Table:      table,
		Op:         anansi.OpUpdate,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		UpdateCols: []string{"price"},
		RowCount:   1,
		Values:     [][]any{{int64(2)}, {"Ignored"}, {99.5}},
	}
	if err := pipe.WriteBatch(ctx, updBatch); err != nil {
		t.Fatalf("OpUpdate: %v", err)
	}

	var gotTitle string
	var gotPrice float64
	if err := pool.QueryRow(ctx, fmt.Sprintf(`SELECT "title", "price" FROM "%s" WHERE "id" = 1`, table)).Scan(&gotTitle, &gotPrice); err != nil {
		t.Fatalf("query id=1: %v", err)
	}
	if gotTitle != "A-v2" || gotPrice != 15.5 {
		t.Fatalf("id=1 = (%q, %v), want (A-v2, 15.5)", gotTitle, gotPrice)
	}
	if err := pool.QueryRow(ctx, fmt.Sprintf(`SELECT "title", "price" FROM "%s" WHERE "id" = 2`, table)).Scan(&gotTitle, &gotPrice); err != nil {
		t.Fatalf("query id=2: %v", err)
	}
	if gotTitle != "B" || gotPrice != 99.5 {
		t.Fatalf("id=2 = (%q, %v), want (B, 99.5)", gotTitle, gotPrice)
	}

	// 2. Test PostgresTaskStore (concurrent SKIP LOCKED claiming + ReclaimExpired).
	spider := fmt.Sprintf("it_spider_%d", time.Now().UnixNano())
	taskStore, err := NewPostgresTaskStore(pool, TaskStoreConfig{})
	if err != nil {
		t.Fatalf("NewPostgresTaskStore: %v", err)
	}
	defer taskStore.Close()
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM "anansi_seed_tasks" WHERE "spider" = $1`, spider)
		_, _ = pool.Exec(context.Background(), `DELETE FROM "anansi_batches" WHERE "spider" = $1`, spider)
	}()

	seedTasks := make([]anansi.SeedTask, 10)
	for i := range seedTasks {
		seedTasks[i] = anansi.SeedTask{
			ID:          fmt.Sprintf("%s-task-%02d", spider, i),
			Spider:      spider,
			MaxAttempts: 2,
			Payload:     []byte(`{"url":"https://example.test"}`),
		}
	}
	if err := taskStore.EnqueueBatch(ctx, seedTasks); err != nil {
		t.Fatalf("EnqueueBatch: %v", err)
	}

	var (
		mu         sync.Mutex
		claimedIDs = make(map[string]int)
		wg         sync.WaitGroup
	)
	for w := range 4 {
		wg.Go(func() {
			owner := fmt.Sprintf("worker-%d", w)
			tasks, err := taskStore.ClaimBatch(ctx, spider, owner, 5, 50*time.Millisecond)
			if err != nil {
				t.Errorf("ClaimBatch %s: %v", owner, err)
				return
			}
			mu.Lock()
			for _, tk := range tasks {
				claimedIDs[tk.ID]++
			}
			mu.Unlock()
		})
	}
	wg.Wait()

	if len(claimedIDs) != 10 {
		t.Fatalf("total distinct claimed = %d, want 10", len(claimedIDs))
	}
	for id, count := range claimedIDs {
		if count != 1 {
			t.Fatalf("task %s claimed %d times (double-claim detected)", id, count)
		}
	}

	// Reclaim expired tasks back to pending.
	reclaimed, err := taskStore.ReclaimExpired(ctx, spider, time.Now().Add(time.Second))
	if err != nil {
		t.Fatalf("ReclaimExpired: %v", err)
	}
	if reclaimed != 10 {
		t.Fatalf("reclaimed = %d, want 10", reclaimed)
	}

	// 3. Test PostgresBatchStore CAS fencing under concurrency.
	batchStore, err := NewPostgresBatchStore(pool, BatchStoreConfig{})
	if err != nil {
		t.Fatalf("NewPostgresBatchStore: %v", err)
	}
	defer batchStore.Close()

	var (
		wins      int
		conflicts int
	)
	for range 4 {
		wg.Go(func() {
			_, err := batchStore.AdvanceBatch(ctx, spider, 0)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				wins++
			} else if errors.Is(err, ErrBatchVersionConflict) {
				conflicts++
			} else {
				t.Errorf("unexpected AdvanceBatch err: %v", err)
			}
		})
	}
	wg.Wait()
	if wins != 1 || conflicts != 3 {
		t.Fatalf("CAS results = (wins=%d conflicts=%d), want (1, 3)", wins, conflicts)
	}
	if err := batchStore.UpdateProgress(ctx, spider, 1, 7, 2); err != nil {
		t.Fatalf("UpdateProgress: %v", err)
	}
	cur, err := batchStore.CurrentBatch(ctx, spider)
	if err != nil {
		t.Fatalf("CurrentBatch: %v", err)
	}
	if cur.Version != 1 || cur.DoneTasks != 7 || cur.FailedTasks != 2 {
		t.Fatalf("CurrentBatch = %+v", cur)
	}
}

func TestMySQLIntegration_PipelineAndControlPlaneStores(t *testing.T) {
	dsn := os.Getenv("ANANSI_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("ANANSI_TEST_MYSQL_DSN not set; skipping MySQL integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, err := stdsql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("sql.Open mysql: %v", err)
	}
	defer db.Close()

	if err := EnsureMySQLSchema(ctx, db); err != nil {
		t.Fatalf("EnsureMySQLSchema: %v", err)
	}

	// 1. Test MySQLPipeline (OpSave Upsert & OpUpdate).
	table := fmt.Sprintf("anansi_it_products_%d", time.Now().UnixNano())
	createDDL := fmt.Sprintf("CREATE TABLE `%s` (`id` BIGINT PRIMARY KEY, `title` VARCHAR(255) NOT NULL, `price` DOUBLE NOT NULL)", table)
	if _, err := db.ExecContext(ctx, createDDL); err != nil {
		t.Fatalf("create mysql test table: %v", err)
	}
	defer func() {
		_, _ = db.ExecContext(context.Background(), fmt.Sprintf("DROP TABLE IF EXISTS `%s`", table))
	}()

	pipe, err := NewMySQLPipeline(db, MySQLPipelineConfig{MaxRowsPerChunk: 2})
	if err != nil {
		t.Fatalf("NewMySQLPipeline: %v", err)
	}
	defer pipe.Close()

	saveBatch := &anansi.ItemBatch{
		Table:      table,
		Op:         anansi.OpSave,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		RowCount:   3,
		Values: [][]any{
			{int64(1), int64(2), int64(3)},
			{"A", "B", "C"},
			{10.0, 20.0, 30.0},
		},
	}
	if err := pipe.WriteBatch(ctx, saveBatch); err != nil {
		t.Fatalf("mysql OpSave: %v", err)
	}

	updBatch := &anansi.ItemBatch{
		Table:      table,
		Op:         anansi.OpUpdate,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		UpdateCols: []string{"price"},
		RowCount:   2,
		Values:     [][]any{{int64(1), int64(2)}, {"X", "Y"}, {55.5, 66.5}},
	}
	if err := pipe.WriteBatch(ctx, updBatch); err != nil {
		t.Fatalf("mysql multi OpUpdate: %v", err)
	}

	// 2. Test MySQLTaskStore & MySQLBatchStore.
	spider := fmt.Sprintf("it_mysql_%d", time.Now().UnixNano())
	taskStore, err := NewMySQLTaskStore(db, TaskStoreConfig{})
	if err != nil {
		t.Fatalf("NewMySQLTaskStore: %v", err)
	}
	defer taskStore.Close()
	defer func() {
		_, _ = db.ExecContext(context.Background(), "DELETE FROM `anansi_seed_tasks` WHERE `spider` = ?", spider)
		_, _ = db.ExecContext(context.Background(), "DELETE FROM `anansi_batches` WHERE `spider` = ?", spider)
	}()

	tasks := make([]anansi.SeedTask, 6)
	for i := range tasks {
		tasks[i] = anansi.SeedTask{
			ID:          fmt.Sprintf("%s-t-%d", spider, i),
			Spider:      spider,
			MaxAttempts: 2,
		}
	}
	if err := taskStore.EnqueueBatch(ctx, tasks); err != nil {
		t.Fatalf("mysql EnqueueBatch: %v", err)
	}
	claimed, err := taskStore.ClaimBatch(ctx, spider, "w1", 3, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("mysql ClaimBatch: %v", err)
	}
	if len(claimed) != 3 {
		t.Fatalf("mysql claimed len = %d, want 3", len(claimed))
	}
	if err := taskStore.MarkDone(ctx, claimed[0].ID); err != nil {
		t.Fatalf("mysql MarkDone: %v", err)
	}
	if err := taskStore.MarkFailed(ctx, claimed[1].ID, "bad response"); err != nil {
		t.Fatalf("mysql MarkFailed: %v", err)
	}
	reclaimed, err := taskStore.ReclaimExpired(ctx, spider, time.Now().Add(time.Second))
	if err != nil {
		t.Fatalf("mysql ReclaimExpired: %v", err)
	}
	if reclaimed != 1 {
		t.Fatalf("mysql reclaimed = %d, want 1", reclaimed)
	}

	batchStore, err := NewMySQLBatchStore(db, BatchStoreConfig{})
	if err != nil {
		t.Fatalf("NewMySQLBatchStore: %v", err)
	}
	defer batchStore.Close()

	b1, err := batchStore.AdvanceBatch(ctx, spider, 0)
	if err != nil || b1.Version != 1 {
		t.Fatalf("mysql AdvanceBatch 0->1 = (%+v, %v)", b1, err)
	}
	if _, err := batchStore.AdvanceBatch(ctx, spider, 0); !errors.Is(err, ErrBatchVersionConflict) {
		t.Fatalf("mysql stale AdvanceBatch = %v, want ErrBatchVersionConflict", err)
	}
	if err := batchStore.UpdateProgress(ctx, spider, 1, 4, 1); err != nil {
		t.Fatalf("mysql UpdateProgress: %v", err)
	}
	cur, err := batchStore.CurrentBatch(ctx, spider)
	if err != nil || cur.DoneTasks != 4 || cur.FailedTasks != 1 {
		t.Fatalf("mysql CurrentBatch = (%+v, %v)", cur, err)
	}
}
