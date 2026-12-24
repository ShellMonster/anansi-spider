package sql

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-sql-driver/mysql"
)

// mockMySQLDriver is a lightweight database/sql/driver implementation used via
// stdsql.OpenDB to exercise *sql.DB, *sql.Tx, ExecContext, Commit, and Rollback
// with deterministic MySQL error injection (e.g., InnoDB Error 1213 / 1205).
type mockMySQLDriver struct {
	mu         sync.Mutex
	execs      []recordedQuery
	onExec     func(attempt int, query string, args []any, inTx bool) error
	txBegins   int
	txCommits  int
	txRollback int
}

func (d *mockMySQLDriver) openDB(t *testing.T) *stdsql.DB {
	t.Helper()
	db := stdsql.OpenDB(&mockMySQLConnector{drv: d})
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func (d *mockMySQLDriver) Open(string) (driver.Conn, error) {
	return &mockMySQLConn{drv: d}, nil
}

type mockMySQLConnector struct {
	drv *mockMySQLDriver
}

func (c *mockMySQLConnector) Connect(context.Context) (driver.Conn, error) {
	return &mockMySQLConn{drv: c.drv}, nil
}

func (c *mockMySQLConnector) Driver() driver.Driver { return c.drv }

type mockMySQLConn struct {
	drv  *mockMySQLDriver
	inTx bool
}

func (c *mockMySQLConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not implemented")
}
func (c *mockMySQLConn) Close() error { return nil }
func (c *mockMySQLConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *mockMySQLConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c.drv.mu.Lock()
	c.drv.txBegins++
	c.drv.mu.Unlock()
	c.inTx = true
	return &mockMySQLTx{conn: c}, nil
}

func (c *mockMySQLConn) ExecContext(_ context.Context, query string, named []driver.NamedValue) (driver.Result, error) {
	args := make([]any, len(named))
	for i, nv := range named {
		args[i] = nv.Value
	}
	c.drv.mu.Lock()
	c.drv.execs = append(c.drv.execs, recordedQuery{SQL: query, Args: args, InTx: c.inTx})
	attempt := len(c.drv.execs)
	onExec := c.drv.onExec
	c.drv.mu.Unlock()

	if onExec != nil {
		if err := onExec(attempt, query, args, c.inTx); err != nil {
			return nil, err
		}
	}
	return driver.RowsAffected(1), nil
}

type mockMySQLTx struct {
	conn *mockMySQLConn
}

func (tx *mockMySQLTx) Commit() error {
	tx.conn.inTx = false
	tx.conn.drv.mu.Lock()
	tx.conn.drv.txCommits++
	tx.conn.drv.mu.Unlock()
	return nil
}

func (tx *mockMySQLTx) Rollback() error {
	tx.conn.inTx = false
	tx.conn.drv.mu.Lock()
	tx.conn.drv.txRollback++
	tx.conn.drv.mu.Unlock()
	return nil
}

func newDeadlock1213() *mysql.MySQLError {
	return &mysql.MySQLError{
		Number:   1213,
		SQLState: [5]byte{'4', '0', '0', '0', '1'},
		Message:  "Deadlock found when trying to get lock; try restarting transaction",
	}
}

func TestMySQLPipeline_Wave9D_DeterministicUniqueKeySortAndDeadlock1213Retry(t *testing.T) {
	ctx := context.Background()

	t.Run("OpSave sorts by composite UniqueKeys and retries Error 1213 twice then succeeds", func(t *testing.T) {
		drv := &mockMySQLDriver{
			onExec: func(attempt int, _ string, _ []any, _ bool) error {
				if attempt <= 2 {
					return newDeadlock1213()
				}
				return nil
			},
		}
		db := drv.openDB(t)
		pipe, err := NewMySQLPipeline(db, MySQLPipelineConfig{
			DeadlockBaseBackoff: time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewMySQLPipeline: %v", err)
		}

		// Intentionally unsorted rows with mixed int/int64 widths, duplicate key
		// preserving relative order, and NULL key sorting last.
		batch := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpSave,
			Columns:    []string{"tenant_id", "sku", "price"},
			UniqueKeys: []string{"tenant_id", "sku"},
			RowCount:   6,
			Values: [][]any{
				{int64(2), nil, int(1), int64(2), int64(1), int64(1)},
				{"B", "Z", "C", "A", "A", "C"},
				{20.0, 99.0, 11.0, 21.0, 10.0, 12.0},
			},
		}

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch failed after transient deadlocks: %v", err)
		}
		if len(drv.execs) != 3 {
			t.Fatalf("exec attempts = %d, want 3 (2 deadlocks + 1 success)", len(drv.execs))
		}

		wantSortedArgs := []any{
			int64(1), "A", 10.0,
			int64(1), "C", 11.0,
			int64(1), "C", 12.0, // stable relative order preserved for duplicate (1, "C")
			int64(2), "A", 21.0,
			int64(2), "B", 20.0,
			nil, "Z", 99.0, // NULLS LAST
		}
		for i, ex := range drv.execs {
			if !reflect.DeepEqual(ex.Args, wantSortedArgs) {
				t.Fatalf("attempt %d args mismatch:\ngot:  %#v\nwant: %#v", i+1, ex.Args, wantSortedArgs)
			}
		}
	})

	t.Run("OpUpdate deduplicates last-write-wins then sorts by UniqueKeys and retries 1213", func(t *testing.T) {
		drv := &mockMySQLDriver{
			onExec: func(attempt int, _ string, _ []any, _ bool) error {
				if attempt <= 2 {
					return newDeadlock1213()
				}
				return nil
			},
		}
		db := drv.openDB(t)
		pipe, err := NewMySQLPipeline(db, MySQLPipelineConfig{
			DeadlockBaseBackoff: time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewMySQLPipeline: %v", err)
		}

		batch := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpUpdate,
			Columns:    []string{"sku", "price"},
			UniqueKeys: []string{"sku"},
			UpdateCols: []string{"price"},
			RowCount:   5,
			Values: [][]any{
				{"SKU-30", "SKU-10", "SKU-20", "SKU-10", "SKU-30"},
				{30.0, 10.0, 20.0, 15.0, 35.0},
			},
		}

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("OpUpdate WriteBatch: %v", err)
		}
		if len(drv.execs) != 3 {
			t.Fatalf("OpUpdate exec attempts = %d, want 3", len(drv.execs))
		}
		wantArgs := []any{
			"SKU-10", 15.0,
			"SKU-20", 20.0,
			"SKU-30", 35.0,
		}
		if !reflect.DeepEqual(drv.execs[2].Args, wantArgs) {
			t.Fatalf("OpUpdate sorted+deduped args:\ngot:  %#v\nwant: %#v", drv.execs[2].Args, wantArgs)
		}
	})

	t.Run("Multi-chunk transaction rolls back and retries cleanly on chunk 2 Error 1213", func(t *testing.T) {
		var txAttempt int
		drv := &mockMySQLDriver{
			onExec: func(attempt int, _ string, _ []any, inTx bool) error {
				if !inTx {
					t.Errorf("expected multi-chunk write inside transaction")
				}
				// Chunk 1 succeeds, chunk 2 deadlocks for the first two tx attempts.
				if attempt == 2 || attempt == 4 {
					txAttempt++
					return newDeadlock1213()
				}
				return nil
			},
		}
		db := drv.openDB(t)
		pipe, err := NewMySQLPipeline(db, MySQLPipelineConfig{
			MaxRowsPerChunk:     2,
			DeadlockBaseBackoff: time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewMySQLPipeline: %v", err)
		}

		batch := &anansi.ItemBatch{
			Table:      "items",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "name"},
			UniqueKeys: []string{"id"},
			RowCount:   4,
			Values: [][]any{
				{40, 10, 30, 20},
				{"d", "a", "c", "b"},
			},
		}

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("multi-chunk WriteBatch: %v", err)
		}
		if drv.txBegins != 3 || drv.txRollback != 2 || drv.txCommits != 1 {
			t.Fatalf("tx stats = (begins=%d rollbacks=%d commits=%d), want (3, 2, 1)",
				drv.txBegins, drv.txRollback, drv.txCommits)
		}
		// Final committed tx (execs[4] and execs[5]) has globally sorted chunks [10,20] then [30,40].
		wantChunk1 := []any{int64(10), "a", int64(20), "b"}
		wantChunk2 := []any{int64(30), "c", int64(40), "d"}
		if !reflect.DeepEqual(drv.execs[4].Args, wantChunk1) || !reflect.DeepEqual(drv.execs[5].Args, wantChunk2) {
			t.Fatalf("final chunk args = (%#v, %#v), want (%#v, %#v)",
				drv.execs[4].Args, drv.execs[5].Args, wantChunk1, wantChunk2)
		}
	})

	t.Run("Error 1205 lock-wait timeout and SQLSTATE 40001 retry and converge", func(t *testing.T) {
		drv := &mockMySQLDriver{
			onExec: func(attempt int, _ string, _ []any, _ bool) error {
				switch attempt {
				case 1:
					return &mysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded"}
				case 2:
					return &mysql.MySQLError{Number: 9999, SQLState: [5]byte{'4', '0', '0', '0', '1'}, Message: "Serialization failure"}
				default:
					return nil
				}
			},
		}
		db := drv.openDB(t)
		pipe, _ := NewMySQLPipeline(db, MySQLPipelineConfig{DeadlockBaseBackoff: time.Millisecond})
		batch := &anansi.ItemBatch{
			Table: "items", Op: anansi.OpSave, Columns: []string{"id"}, UniqueKeys: []string{"id"},
			RowCount: 1, Values: [][]any{{1}},
		}
		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("expected convergence on 1205 + SQLSTATE 40001, got: %v", err)
		}
		if len(drv.execs) != 3 {
			t.Fatalf("attempts = %d, want 3", len(drv.execs))
		}
	})

	t.Run("Exhausted deadlock retries returns wrapped MySQLError", func(t *testing.T) {
		drv := &mockMySQLDriver{
			onExec: func(int, string, []any, bool) error {
				return newDeadlock1213()
			},
		}
		db := drv.openDB(t)
		pipe, _ := NewMySQLPipeline(db, MySQLPipelineConfig{DeadlockBaseBackoff: time.Millisecond})
		batch := &anansi.ItemBatch{
			Table: "items", Op: anansi.OpSave, Columns: []string{"id"}, UniqueKeys: []string{"id"},
			RowCount: 1, Values: [][]any{{1}},
		}
		err := pipe.WriteBatch(ctx, batch)
		if err == nil {
			t.Fatal("expected error after exhausting retries")
		}
		var myErr *mysql.MySQLError
		if !errors.As(err, &myErr) || myErr.Number != 1213 {
			t.Fatalf("expected wrapped mysql.MySQLError 1213, got %v", err)
		}
		// Initial attempt + 3 default retries = 4 attempts.
		if len(drv.execs) != 1+DefaultMySQLMaxDeadlockRetries {
			t.Fatalf("attempts = %d, want %d", len(drv.execs), 1+DefaultMySQLMaxDeadlockRetries)
		}
	})

	t.Run("Non-deadlock error fails immediately without retry", func(t *testing.T) {
		drv := &mockMySQLDriver{
			onExec: func(int, string, []any, bool) error {
				return &mysql.MySQLError{Number: 1062, Message: "Duplicate entry"}
			},
		}
		db := drv.openDB(t)
		pipe, _ := NewMySQLPipeline(db, MySQLPipelineConfig{DeadlockBaseBackoff: time.Millisecond})
		batch := &anansi.ItemBatch{
			Table: "items", Op: anansi.OpSave, Columns: []string{"id"}, UniqueKeys: []string{"id"},
			RowCount: 1, Values: [][]any{{1}},
		}
		err := pipe.WriteBatch(ctx, batch)
		if err == nil {
			t.Fatal("expected immediate failure on Error 1062")
		}
		if len(drv.execs) != 1 {
			t.Fatalf("non-deadlock error retried: attempts = %d, want 1", len(drv.execs))
		}
	})

	t.Run("Negative MaxDeadlockRetries disables retry", func(t *testing.T) {
		drv := &mockMySQLDriver{
			onExec: func(int, string, []any, bool) error {
				return newDeadlock1213()
			},
		}
		db := drv.openDB(t)
		pipe, _ := NewMySQLPipeline(db, MySQLPipelineConfig{MaxDeadlockRetries: -1})
		batch := &anansi.ItemBatch{
			Table: "items", Op: anansi.OpSave, Columns: []string{"id"}, UniqueKeys: []string{"id"},
			RowCount: 1, Values: [][]any{{1}},
		}
		if err := pipe.WriteBatch(ctx, batch); err == nil {
			t.Fatal("expected error with retries disabled")
		}
		if len(drv.execs) != 1 {
			t.Fatalf("attempts with retries disabled = %d, want 1", len(drv.execs))
		}
	})
}

func TestMySQLPipeline_Wave9D_DeadlockRetryRespectsContextCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		exec := &fakeSQLExec{execErr: newDeadlock1213()}
		pipe, err := NewMySQLPipeline(exec, MySQLPipelineConfig{
			MaxDeadlockRetries:  3,
			DeadlockBaseBackoff: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewMySQLPipeline: %v", err)
		}

		batch := &anansi.ItemBatch{
			Table: "items", Op: anansi.OpSave, Columns: []string{"id"}, UniqueKeys: []string{"id"},
			RowCount: 1, Values: [][]any{{1}},
		}

		errCh := make(chan error, 1)
		go func() {
			errCh <- pipe.WriteBatch(ctx, batch)
		}()

		// Wait until attempt 1 has failed and WriteBatch is sleeping in the backoff timer.
		synctest.Wait()
		cancel()
		synctest.Wait()

		gotErr := <-errCh
		if !errors.Is(gotErr, context.Canceled) {
			t.Fatalf("WriteBatch after ctx cancel = %v, want context.Canceled", gotErr)
		}
		if len(exec.execs) != 1 {
			t.Fatalf("exec count after cancel during backoff = %d, want 1", len(exec.execs))
		}
	})
}
