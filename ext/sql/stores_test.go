package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestEnsureSchemas(t *testing.T) {
	ctx := context.Background()

	pgExec := &fakePGExec{}
	if err := EnsurePostgresSchema(ctx, pgExec); err != nil {
		t.Fatalf("EnsurePostgresSchema: %v", err)
	}
	if len(pgExec.execs) != len(PostgresSchemaStatements) {
		t.Fatalf("pg DDL count = %d, want %d", len(pgExec.execs), len(PostgresSchemaStatements))
	}
	if !strings.Contains(pgExec.execs[1].SQL, `("spider", "state", "lease_until")`) {
		t.Errorf("pg tasks index missing (spider, state, lease_until): %s", pgExec.execs[1].SQL)
	}
	if !strings.Contains(pgExec.execs[3].SQL, `("spider", "version" DESC)`) {
		t.Errorf("pg batches index missing (spider, version): %s", pgExec.execs[3].SQL)
	}

	myExec := &fakeSQLExec{}
	if err := EnsureMySQLSchema(ctx, myExec); err != nil {
		t.Fatalf("EnsureMySQLSchema: %v", err)
	}
	if len(myExec.execs) != len(MySQLSchemaStatements) {
		t.Fatalf("mysql DDL count = %d, want %d", len(myExec.execs), len(MySQLSchemaStatements))
	}
	if !strings.Contains(myExec.execs[0].SQL, "(`spider`, `state`, `lease_until`)") {
		t.Errorf("mysql tasks index missing (spider, state, lease_until): %s", myExec.execs[0].SQL)
	}
	if !strings.Contains(myExec.execs[1].SQL, "(`spider`, `version`)") {
		t.Errorf("mysql batches index missing (spider, version): %s", myExec.execs[1].SQL)
	}
}

func TestPostgresTaskStore(t *testing.T) {
	ctx := context.Background()
	fixedNow := time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC)
	leaseTTL := 30 * time.Second
	wantLeaseUntil := fixedNow.Add(leaseTTL)

	// Reject malicious table name.
	if _, err := NewPostgresTaskStore(&fakePGExec{}, TaskStoreConfig{Table: "tasks; DROP TABLE x"}); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("malicious table err = %v, want ErrInvalidIdentifier", err)
	}

	pgExec := &fakePGExec{
		execTag: pgconn.NewCommandTag("UPDATE 3"),
		queryRows: &fakePGRows{
			rows: [][]any{
				{
					"task-1", "shop", int64(2), int16(anansi.TaskRunning), []byte(`{"url":"https://a.test"}`),
					stdsql.NullString{String: "worker-1", Valid: true},
					stdsql.NullTime{Time: wantLeaseUntil, Valid: true},
					1, 3,
					stdsql.NullString{String: "", Valid: true},
					fixedNow.Add(-time.Minute), fixedNow,
				},
			},
		},
	}

	store, err := NewPostgresTaskStore(pgExec, TaskStoreConfig{
		Now: func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewPostgresTaskStore: %v", err)
	}

	// ClaimBatch verifies atomic FOR UPDATE SKIP LOCKED CTE.
	tasks, err := store.ClaimBatch(ctx, "shop", "worker-1", 10, leaseTTL)
	if err != nil {
		t.Fatalf("ClaimBatch: %v", err)
	}
	if len(tasks) != 1 || tasks[0].ID != "task-1" || tasks[0].State != anansi.TaskRunning || tasks[0].Attempts != 1 {
		t.Fatalf("claimed tasks = %+v", tasks)
	}
	if len(pgExec.queries) != 1 || !strings.Contains(pgExec.queries[0].SQL, "FOR UPDATE SKIP LOCKED") {
		t.Fatalf("ClaimBatch SQL missing FOR UPDATE SKIP LOCKED: %v", pgExec.queries)
	}
	if !strings.Contains(pgExec.queries[0].SQL, `RETURNING`) {
		t.Fatalf("ClaimBatch SQL missing RETURNING: %s", pgExec.queries[0].SQL)
	}

	// MarkDone.
	if err := store.MarkDone(ctx, "task-1"); err != nil {
		t.Fatalf("MarkDone: %v", err)
	}
	last := pgExec.execs[len(pgExec.execs)-1]
	if !strings.Contains(last.SQL, `"lease_until" = NULL`) || last.Args[0] != int16(anansi.TaskDone) || last.Args[2] != "task-1" {
		t.Fatalf("MarkDone unexpected query/args: %s %#v", last.SQL, last.Args)
	}

	// MarkFailed with last_error.
	if err := store.MarkFailed(ctx, "task-2", "timeout 504"); err != nil {
		t.Fatalf("MarkFailed: %v", err)
	}
	last = pgExec.execs[len(pgExec.execs)-1]
	if !strings.Contains(last.SQL, `"last_error" = $2`) || last.Args[0] != int16(anansi.TaskFailed) || last.Args[1] != "timeout 504" || last.Args[3] != "task-2" {
		t.Fatalf("MarkFailed unexpected query/args: %s %#v", last.SQL, last.Args)
	}

	// ReclaimExpired checks attempts < max_attempts -> pending, else failed.
	reclaimed, err := store.ReclaimExpired(ctx, "shop", fixedNow.Add(time.Minute))
	if err != nil {
		t.Fatalf("ReclaimExpired: %v", err)
	}
	if reclaimed != 3 {
		t.Fatalf("reclaimed = %d, want 3", reclaimed)
	}
	last = pgExec.execs[len(pgExec.execs)-1]
	if !strings.Contains(last.SQL, `CASE WHEN "max_attempts" > 0 AND "attempts" >= "max_attempts" THEN $1 ELSE $2 END`) {
		t.Fatalf("ReclaimExpired missing retry/exhaustion CASE: %s", last.SQL)
	}
	if !strings.Contains(last.SQL, `"lease_until" <= $6`) {
		t.Fatalf("ReclaimExpired missing lease_until <= $6: %s", last.SQL)
	}
	if last.Args[0] != int16(anansi.TaskFailed) || last.Args[1] != int16(anansi.TaskPending) || last.Args[4] != int16(anansi.TaskRunning) {
		t.Fatalf("ReclaimExpired unexpected state args: %#v", last.Args)
	}

	// EnqueueBatch.
	if err := store.EnqueueBatch(ctx, []anansi.SeedTask{{ID: "t3", Spider: "shop", MaxAttempts: 5}}); err != nil {
		t.Fatalf("EnqueueBatch: %v", err)
	}
	last = pgExec.execs[len(pgExec.execs)-1]
	if !strings.Contains(last.SQL, `ON CONFLICT ("id") DO NOTHING`) {
		t.Fatalf("EnqueueBatch missing idempotent ON CONFLICT: %s", last.SQL)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := store.ClaimBatch(ctx, "shop", "w", 1, time.Second); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("ClaimBatch after Close = %v, want ErrStoreClosed", err)
	}
}

func TestMySQLTaskStore(t *testing.T) {
	ctx := context.Background()
	fixedNow := time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC)
	leaseTTL := 45 * time.Second

	if _, err := NewMySQLTaskStore(&fakeSQLExec{}, TaskStoreConfig{Table: "bad`table"}); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("malicious table err = %v, want ErrInvalidIdentifier", err)
	}

	myExec := &fakeSQLExec{
		affected: 2,
		queryRows: &fakeSQLRows{
			rows: [][]any{
				{
					"t1", "shop", int64(1), int16(anansi.TaskPending), []byte("p1"),
					stdsql.NullString{String: "", Valid: true},
					stdsql.NullTime{Valid: false},
					0, 3,
					stdsql.NullString{Valid: false},
					fixedNow.Add(-time.Minute), fixedNow.Add(-time.Minute),
				},
				{
					"t2", "shop", int64(1), int16(anansi.TaskPending), []byte("p2"),
					stdsql.NullString{String: "", Valid: true},
					stdsql.NullTime{Valid: false},
					1, 3,
					stdsql.NullString{Valid: false},
					fixedNow.Add(-time.Minute), fixedNow.Add(-time.Minute),
				},
			},
		},
	}

	store, err := NewMySQLTaskStore(myExec, TaskStoreConfig{
		Now: func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewMySQLTaskStore: %v", err)
	}

	claimed, err := store.ClaimBatch(ctx, "shop", "worker-a", 5, leaseTTL)
	if err != nil {
		t.Fatalf("ClaimBatch: %v", err)
	}
	if len(claimed) != 2 {
		t.Fatalf("claimed len = %d, want 2", len(claimed))
	}
	if claimed[0].State != anansi.TaskRunning || claimed[0].LeaseOwner != "worker-a" || claimed[0].Attempts != 1 || !claimed[0].LeaseUntil.Equal(fixedNow.Add(leaseTTL)) {
		t.Fatalf("claimed[0] = %+v", claimed[0])
	}
	if claimed[1].Attempts != 2 {
		t.Fatalf("claimed[1].Attempts = %d, want 2", claimed[1].Attempts)
	}
	if myExec.txCount != 1 || myExec.committed != 1 || myExec.rolledBack != 0 {
		t.Fatalf("tx stats = (begin=%d commit=%d rollback=%d), want (1, 1, 0)", myExec.txCount, myExec.committed, myExec.rolledBack)
	}
	if !strings.Contains(myExec.queries[0].SQL, "FOR UPDATE SKIP LOCKED") {
		t.Fatalf("SELECT missing FOR UPDATE SKIP LOCKED: %s", myExec.queries[0].SQL)
	}
	if !strings.Contains(myExec.execs[0].SQL, "WHERE `id` IN (?,?)") {
		t.Fatalf("UPDATE missing WHERE id IN (?,?): %s", myExec.execs[0].SQL)
	}

	// MarkDone, MarkFailed, ReclaimExpired.
	if err := store.MarkDone(ctx, "t1"); err != nil {
		t.Fatalf("MarkDone: %v", err)
	}
	if err := store.MarkFailed(ctx, "t2", "parse failure"); err != nil {
		t.Fatalf("MarkFailed: %v", err)
	}
	reclaimed, err := store.ReclaimExpired(ctx, "shop", fixedNow.Add(2*time.Minute))
	if err != nil {
		t.Fatalf("ReclaimExpired: %v", err)
	}
	if reclaimed != 2 {
		t.Fatalf("reclaimed = %d, want 2", reclaimed)
	}
	reclaimExec := myExec.execs[len(myExec.execs)-1]
	if !strings.Contains(reclaimExec.SQL, "`lease_until` <= ?") || !strings.Contains(reclaimExec.SQL, "CASE WHEN `max_attempts` > 0 AND `attempts` >= `max_attempts` THEN ? ELSE ? END") {
		t.Fatalf("mysql reclaim SQL unexpected: %s", reclaimExec.SQL)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := store.MarkDone(ctx, "t1"); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("MarkDone after Close = %v, want ErrStoreClosed", err)
	}
}

func TestPostgresBatchStore(t *testing.T) {
	ctx := context.Background()
	fixedNow := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	pgExec := &fakePGExec{}
	store, err := NewPostgresBatchStore(pgExec, BatchStoreConfig{
		Now: func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewPostgresBatchStore: %v", err)
	}

	// CurrentBatch when no row exists -> (nil, nil) for BatchCoordinator bootstrap.
	pgExec.queryRow = &fakePGRow{err: pgx.ErrNoRows}
	if rec, err := store.CurrentBatch(ctx, "shop"); err != nil || rec != nil {
		t.Fatalf("CurrentBatch empty = (%+v, %v), want (nil, nil)", rec, err)
	}

	// CurrentBatch found.
	pgExec.queryRow = &fakePGRow{
		vals: []any{"shop", int64(3), fixedNow, stdsql.NullTime{Valid: false}, int64(100), int64(40), int64(2)},
	}
	cur, err := store.CurrentBatch(ctx, "shop")
	if err != nil {
		t.Fatalf("CurrentBatch: %v", err)
	}
	if cur.Version != 3 || cur.DoneTasks != 40 || cur.FailedTasks != 2 {
		t.Fatalf("CurrentBatch = %+v", cur)
	}

	// AdvanceBatch CAS success.
	pgExec.queryRow = &fakePGRow{
		vals: []any{"shop", int64(4), fixedNow, stdsql.NullTime{Valid: false}, int64(0), int64(0), int64(0)},
	}
	next, err := store.AdvanceBatch(ctx, "shop", 3)
	if err != nil {
		t.Fatalf("AdvanceBatch: %v", err)
	}
	if next.Version != 4 {
		t.Fatalf("next.Version = %d, want 4", next.Version)
	}
	advQ := pgExec.rowQueries[len(pgExec.rowQueries)-1]
	if !strings.Contains(advQ.SQL, `ON CONFLICT ("spider", "version") DO NOTHING`) {
		t.Fatalf("AdvanceBatch missing ON CONFLICT CAS: %s", advQ.SQL)
	}

	// AdvanceBatch CAS conflict (0 rows returned -> pgx.ErrNoRows).
	pgExec.queryRow = &fakePGRow{err: pgx.ErrNoRows}
	if _, err := store.AdvanceBatch(ctx, "shop", 3); !errors.Is(err, ErrBatchVersionConflict) {
		t.Fatalf("AdvanceBatch stale err = %v, want ErrBatchVersionConflict", err)
	}

	// UpdateProgress fenced by version.
	pgExec.execTag = pgconn.NewCommandTag("UPDATE 1")
	if err := store.UpdateProgress(ctx, "shop", 4, 5, 1); err != nil {
		t.Fatalf("UpdateProgress: %v", err)
	}
	progExec := pgExec.execs[len(pgExec.execs)-1]
	if !strings.Contains(progExec.SQL, `"done_tasks" = "done_tasks" + $1`) || progExec.Args[3] != int64(4) {
		t.Fatalf("UpdateProgress SQL/args unexpected: %s %#v", progExec.SQL, progExec.Args)
	}

	// UpdateProgress with stale version (0 rows affected) -> ErrBatchVersionConflict.
	pgExec.execTag = pgconn.NewCommandTag("UPDATE 0")
	if err := store.UpdateProgress(ctx, "shop", 99, 1, 0); !errors.Is(err, ErrBatchVersionConflict) {
		t.Fatalf("UpdateProgress stale err = %v, want ErrBatchVersionConflict", err)
	}

	// Zero deltas is a clean no-op.
	if err := store.UpdateProgress(ctx, "shop", 4, 0, 0); err != nil {
		t.Fatalf("UpdateProgress zero delta: %v", err)
	}
}

func TestMySQLBatchStore(t *testing.T) {
	ctx := context.Background()
	fixedNow := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	myExec := &fakeSQLExec{}
	store, err := NewMySQLBatchStore(myExec, BatchStoreConfig{
		Now: func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewMySQLBatchStore: %v", err)
	}

	// CurrentBatch empty -> (nil, nil) for BatchCoordinator bootstrap.
	myExec.queryRow = &fakeSQLRow{err: stdsql.ErrNoRows}
	if rec, err := store.CurrentBatch(ctx, "shop"); err != nil || rec != nil {
		t.Fatalf("CurrentBatch empty = (%+v, %v), want (nil, nil)", rec, err)
	}

	// AdvanceBatch CAS success from v1 -> v2 (locks max version, inserts v2, seals v1).
	myExec.queryRow = &fakeSQLRow{vals: []any{int64(1)}}
	myExec.affected = 1
	rec, err := store.AdvanceBatch(ctx, "shop", 1)
	if err != nil {
		t.Fatalf("AdvanceBatch: %v", err)
	}
	if rec.Version != 2 || !rec.StartedAt.Equal(fixedNow) {
		t.Fatalf("AdvanceBatch rec = %+v", rec)
	}
	if myExec.committed != 1 || myExec.rolledBack != 0 {
		t.Fatalf("tx stats = (commit=%d rollback=%d), want (1, 0)", myExec.committed, myExec.rolledBack)
	}
	if len(myExec.execs) != 2 {
		t.Fatalf("expected 2 tx execs (INSERT IGNORE + UPDATE prev finished_at), got %d", len(myExec.execs))
	}
	if !strings.Contains(myExec.execs[0].SQL, "INSERT IGNORE INTO") {
		t.Fatalf("expected INSERT IGNORE, got: %s", myExec.execs[0].SQL)
	}
	if !strings.Contains(myExec.execs[1].SQL, "`finished_at` = COALESCE(`finished_at`, ?)") {
		t.Fatalf("expected prev batch finished_at update, got: %s", myExec.execs[1].SQL)
	}

	// AdvanceBatch CAS conflict when current version != prevVersion.
	myExec.queryRow = &fakeSQLRow{vals: []any{int64(2)}}
	if _, err := store.AdvanceBatch(ctx, "shop", 1); !errors.Is(err, ErrBatchVersionConflict) {
		t.Fatalf("AdvanceBatch stale err = %v, want ErrBatchVersionConflict", err)
	}
	if myExec.rolledBack != 1 {
		t.Fatalf("expected rollback on version conflict, got %d", myExec.rolledBack)
	}

	// AdvanceBatch CAS conflict when INSERT IGNORE hits unique key race (0 rows affected).
	myExec.queryRow = &fakeSQLRow{vals: []any{int64(2)}}
	myExec.affected = 0
	if _, err := store.AdvanceBatch(ctx, "shop", 2); !errors.Is(err, ErrBatchVersionConflict) {
		t.Fatalf("AdvanceBatch duplicate insert err = %v, want ErrBatchVersionConflict", err)
	}

	// UpdateProgress fenced by version.
	myExec.affected = 1
	if err := store.UpdateProgress(ctx, "shop", 2, 3, 1); err != nil {
		t.Fatalf("UpdateProgress: %v", err)
	}
	myExec.affected = 0
	if err := store.UpdateProgress(ctx, "shop", 99, 1, 0); !errors.Is(err, ErrBatchVersionConflict) {
		t.Fatalf("UpdateProgress stale err = %v, want ErrBatchVersionConflict", err)
	}
}

func TestMySQLBatchStore_AdvanceBatchPrevVersionZeroNoGapLock(t *testing.T) {
	ctx := context.Background()
	fixedNow := time.Date(2026, 12, 23, 10, 20, 30, 0, time.UTC)

	// 1. Success path: INSERT IGNORE version=1 followed by non-locking MAX(version)
	//    verification; MUST NOT execute SELECT ... FOR UPDATE on empty range.
	myExec := &fakeSQLExec{
		affected: 1,
		queryRow: &fakeSQLRow{vals: []any{int64(1)}},
	}
	store, err := NewMySQLBatchStore(myExec, BatchStoreConfig{
		Now: func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewMySQLBatchStore: %v", err)
	}

	rec, err := store.AdvanceBatch(ctx, "fresh_spider", 0)
	if err != nil {
		t.Fatalf("AdvanceBatch(0): %v", err)
	}
	if rec.Version != 1 || !rec.StartedAt.Equal(fixedNow) {
		t.Fatalf("AdvanceBatch(0) rec = %+v, want v1 at %v", rec, fixedNow)
	}
	if myExec.committed != 1 || myExec.rolledBack != 0 {
		t.Fatalf("tx stats = (commit=%d rollback=%d), want (1, 0)", myExec.committed, myExec.rolledBack)
	}
	if len(myExec.execs) != 1 || !strings.Contains(myExec.execs[0].SQL, "INSERT IGNORE INTO") {
		t.Fatalf("expected single INSERT IGNORE exec, got %#v", myExec.execs)
	}
	if myExec.execs[0].Args[1] != int64(1) {
		t.Fatalf("inserted version = %#v, want int64(1)", myExec.execs[0].Args[1])
	}
	for _, rq := range myExec.rowQueries {
		if strings.Contains(rq.SQL, "FOR UPDATE") {
			t.Fatalf("prevVersion=0 MUST NOT run FOR UPDATE (InnoDB gap-lock deadlock): %s", rq.SQL)
		}
	}

	// 2. Concurrent / duplicate conflict path: INSERT IGNORE affects 0 rows ->
	//    ErrBatchVersionConflict and transaction rollback, with zero row queries.
	dupExec := &fakeSQLExec{affected: 0}
	dupStore, _ := NewMySQLBatchStore(dupExec, BatchStoreConfig{Now: func() time.Time { return fixedNow }})
	if _, err := dupStore.AdvanceBatch(ctx, "fresh_spider", 0); !errors.Is(err, ErrBatchVersionConflict) {
		t.Fatalf("AdvanceBatch(0) duplicate err = %v, want ErrBatchVersionConflict", err)
	}
	if dupExec.committed != 0 || dupExec.rolledBack != 1 {
		t.Fatalf("dup tx stats = (commit=%d rollback=%d), want (0, 1)", dupExec.committed, dupExec.rolledBack)
	}
	if len(dupExec.rowQueries) != 0 {
		t.Fatalf("expected 0 row queries on INSERT IGNORE 0 rows affected, got %d", len(dupExec.rowQueries))
	}

	// 3. Higher version already exists (e.g., v1 deleted while v2 exists):
	//    post-check sees maxVersion == 2 != 1 -> rollback & ErrBatchVersionConflict.
	higherExec := &fakeSQLExec{
		affected: 1,
		queryRow: &fakeSQLRow{vals: []any{int64(2)}},
	}
	higherStore, _ := NewMySQLBatchStore(higherExec, BatchStoreConfig{Now: func() time.Time { return fixedNow }})
	if _, err := higherStore.AdvanceBatch(ctx, "fresh_spider", 0); !errors.Is(err, ErrBatchVersionConflict) {
		t.Fatalf("AdvanceBatch(0) higher version err = %v, want ErrBatchVersionConflict", err)
	}
	if higherExec.committed != 0 || higherExec.rolledBack != 1 {
		t.Fatalf("higher version tx stats = (commit=%d rollback=%d), want (0, 1)", higherExec.committed, higherExec.rolledBack)
	}
}

func TestMySQLStores_DateTimeScanWithoutParseTime(t *testing.T) {
	ctx := context.Background()
	wantTS := time.Date(2026, 12, 23, 10, 20, 30, 123456000, time.UTC)
	wantTS2 := time.Date(2026, 12, 23, 11, 22, 33, 0, time.UTC)
	fixedNow := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

	// 1. MySQLTaskStore.ClaimBatch scanning []byte DATETIME(6) values (parseTime=false).
	taskExec := &fakeSQLExec{
		affected: 1,
		queryRows: &fakeSQLRows{
			rows: [][]any{
				{
					"t-raw", "shop", int64(1), int16(anansi.TaskPending), []byte("payload"),
					stdsql.NullString{String: "", Valid: true},
					[]byte("2026-12-23 10:20:30.123456"), // lease_until as raw []byte
					0, 3,
					stdsql.NullString{Valid: false},
					[]byte("2026-12-23 10:20:30.123456"), // created_at as raw []byte
					[]byte("2026-12-23 11:22:33"),        // updated_at without fractional secs
				},
			},
		},
	}
	taskStore, err := NewMySQLTaskStore(taskExec, TaskStoreConfig{
		Now: func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewMySQLTaskStore: %v", err)
	}
	claimed, err := taskStore.ClaimBatch(ctx, "shop", "worker-raw", 5, time.Minute)
	if err != nil {
		t.Fatalf("ClaimBatch with []byte DATETIME(6): %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("claimed len = %d, want 1", len(claimed))
	}
	if !claimed[0].CreatedAt.Equal(wantTS) {
		t.Fatalf("CreatedAt = %v, want %v", claimed[0].CreatedAt, wantTS)
	}

	// 2. MySQLBatchStore.CurrentBatch scanning []byte DATETIME(6) started_at & finished_at.
	batchExec := &fakeSQLExec{
		queryRow: &fakeSQLRow{
			vals: []any{
				"shop",
				int64(5),
				[]byte("2026-12-23 10:20:30.123456"),
				[]byte("2026-12-23 11:22:33"),
				int64(10),
				int64(8),
				int64(2),
			},
		},
	}
	batchStore, err := NewMySQLBatchStore(batchExec, BatchStoreConfig{})
	if err != nil {
		t.Fatalf("NewMySQLBatchStore: %v", err)
	}
	rec, err := batchStore.CurrentBatch(ctx, "shop")
	if err != nil {
		t.Fatalf("CurrentBatch with []byte DATETIME(6): %v", err)
	}
	if !rec.StartedAt.Equal(wantTS) || !rec.FinishedAt.Equal(wantTS2) {
		t.Fatalf("BatchRecord timestamps = (start=%v, finish=%v), want (%v, %v)",
			rec.StartedAt, rec.FinishedAt, wantTS, wantTS2)
	}

	// 3. Nullable finished_at == nil and string RFC3339 format.
	batchExec.queryRow = &fakeSQLRow{
		vals: []any{
			"shop",
			int64(6),
			"2026-12-23T10:20:30.123456Z",
			nil,
			int64(10),
			int64(0),
			int64(0),
		},
	}
	rec2, err := batchStore.CurrentBatch(ctx, "shop")
	if err != nil {
		t.Fatalf("CurrentBatch with RFC3339 string and nil finished_at: %v", err)
	}
	if !rec2.StartedAt.Equal(wantTS) || !rec2.FinishedAt.IsZero() {
		t.Fatalf("BatchRecord2 timestamps = (start=%v, finish=%v), want (%v, zero)",
			rec2.StartedAt, rec2.FinishedAt, wantTS)
	}
}
