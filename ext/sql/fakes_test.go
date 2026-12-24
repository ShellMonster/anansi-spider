package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"reflect"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Compile-time assertions that real database drivers satisfy our interfaces.
var (
	_ PGExecutor       = (*pgxpool.Pool)(nil)
	_ PGQueryExecutor  = (*pgxpool.Pool)(nil)
	_ PGTxBeginner     = (*pgxpool.Pool)(nil)
	_ PGExecutor       = (*pgx.Conn)(nil)
	_ PGQueryExecutor  = (*pgx.Conn)(nil)
	_ PGTxBeginner     = (*pgx.Conn)(nil)
	_ PGExecutor       = (pgx.Tx)(nil)
	_ PGQueryExecutor  = (pgx.Tx)(nil)
	_ SQLExecutor      = (*stdsql.DB)(nil)
	_ SQLQueryExecutor = (*stdsql.DB)(nil)
	_ stdSQLDBBeginner = (*stdsql.DB)(nil)
	_ SQLExecutor      = (*stdsql.Tx)(nil)
	_ SQLQueryExecutor = (*stdsql.Tx)(nil)
)

type recordedQuery struct {
	SQL  string
	Args []any
	InTx bool
}

// --- Fake PostgreSQL Executor / Transaction / Rows ---

type fakePGExec struct {
	mu           sync.Mutex
	execs        []recordedQuery
	queries      []recordedQuery
	rowQueries   []recordedQuery
	execErr      error
	execErrAt    int // 1-based call index to fail on if > 0
	execTag      pgconn.CommandTag
	queryRows    pgx.Rows
	queryErr     error
	queryRow     pgx.Row
	queryRowFn   func(sql string, args ...any) pgx.Row
	beginErr     error
	commitErr    error
	txCount      int
	committed    int
	rolledBack   int
	closed       bool
	disableTx    bool
}

func (f *fakePGExec) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return f.recordExec(sql, args, false)
}

func (f *fakePGExec) recordExec(sql string, args []any, inTx bool) (pgconn.CommandTag, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make([]any, len(args))
	copy(cp, args)
	f.execs = append(f.execs, recordedQuery{SQL: sql, Args: cp, InTx: inTx})
	callNum := len(f.execs)
	if f.execErr != nil && (f.execErrAt == 0 || f.execErrAt == callNum) {
		return pgconn.CommandTag{}, f.execErr
	}
	if f.execTag.String() != "" {
		return f.execTag, nil
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func (f *fakePGExec) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make([]any, len(args))
	copy(cp, args)
	f.queries = append(f.queries, recordedQuery{SQL: sql, Args: cp})
	if f.queryErr != nil {
		return nil, f.queryErr
	}
	if f.queryRows == nil {
		return &fakePGRows{}, nil
	}
	return f.queryRows, nil
}

func (f *fakePGExec) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	f.mu.Lock()
	cp := make([]any, len(args))
	copy(cp, args)
	f.rowQueries = append(f.rowQueries, recordedQuery{SQL: sql, Args: cp})
	fn := f.queryRowFn
	row := f.queryRow
	f.mu.Unlock()

	if fn != nil {
		return fn(sql, args...)
	}
	if row != nil {
		return row
	}
	return &fakePGRow{err: pgx.ErrNoRows}
}

func (f *fakePGExec) Begin(_ context.Context) (pgx.Tx, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.beginErr != nil {
		return nil, f.beginErr
	}
	f.txCount++
	return &fakePGTx{parent: f}, nil
}

func (f *fakePGExec) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
}

// fakePGExecNoTx wraps fakePGExec without implementing PGTxBeginner.
type fakePGExecNoTx struct {
	inner *fakePGExec
}

func (f *fakePGExecNoTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return f.inner.Exec(ctx, sql, args...)
}

type fakePGTx struct {
	parent *fakePGExec
}

func (t *fakePGTx) Begin(ctx context.Context) (pgx.Tx, error) { return t.parent.Begin(ctx) }
func (t *fakePGTx) Commit(_ context.Context) error {
	t.parent.mu.Lock()
	defer t.parent.mu.Unlock()
	if t.parent.commitErr != nil {
		return t.parent.commitErr
	}
	t.parent.committed++
	return nil
}
func (t *fakePGTx) Rollback(_ context.Context) error {
	t.parent.mu.Lock()
	defer t.parent.mu.Unlock()
	t.parent.rolledBack++
	return nil
}
func (t *fakePGTx) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, errors.New("not implemented")
}
func (t *fakePGTx) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults { return nil }
func (t *fakePGTx) LargeObjects() pgx.LargeObjects                         { return pgx.LargeObjects{} }
func (t *fakePGTx) Prepare(context.Context, string, string) (*pgconn.StatementDescription, error) {
	return nil, errors.New("not implemented")
}
func (t *fakePGTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return t.parent.recordExec(sql, args, true)
}
func (t *fakePGTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return t.parent.Query(ctx, sql, args...)
}
func (t *fakePGTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return t.parent.QueryRow(ctx, sql, args...)
}
func (t *fakePGTx) Conn() *pgx.Conn { return nil }

type fakePGRows struct {
	rows   [][]any
	idx    int
	err    error
	closed bool
}

func (r *fakePGRows) Close()                                       { r.closed = true }
func (r *fakePGRows) Err() error                                   { return r.err }
func (r *fakePGRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *fakePGRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakePGRows) RawValues() [][]byte                          { return nil }
func (r *fakePGRows) Conn() *pgx.Conn                              { return nil }
func (r *fakePGRows) TypeMap() *pgtype.Map                         { return nil }
func (r *fakePGRows) Values() ([]any, error) {
	if r.idx <= 0 || r.idx > len(r.rows) {
		return nil, errors.New("out of range")
	}
	return r.rows[r.idx-1], nil
}
func (r *fakePGRows) Next() bool {
	if r.idx >= len(r.rows) {
		return false
	}
	r.idx++
	return true
}
func (r *fakePGRows) Scan(dest ...any) error {
	if r.idx <= 0 || r.idx > len(r.rows) {
		return errors.New("scan without Next")
	}
	return scanRowValues(r.rows[r.idx-1], dest)
}

type fakePGRow struct {
	vals []any
	err  error
}

func (r *fakePGRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	return scanRowValues(r.vals, dest)
}

// --- Fake MySQL Executor / Transaction / Rows ---

type fakeSQLResult struct {
	affected int64
	err      error
}

func (r fakeSQLResult) LastInsertId() (int64, error) { return 0, nil }
func (r fakeSQLResult) RowsAffected() (int64, error) { return r.affected, r.err }

type fakeSQLExec struct {
	mu           sync.Mutex
	execs        []recordedQuery
	queries      []recordedQuery
	rowQueries   []recordedQuery
	execErr      error
	execErrAt    int
	affected     int64
	affectedFn   func(sql string, args ...any) int64
	queryRows    SQLRows
	queryErr     error
	queryRow     SQLRow
	queryRowFn   func(sql string, args ...any) SQLRow
	beginErr     error
	commitErr    error
	txCount      int
	committed    int
	rolledBack   int
	closed       bool
}

func (f *fakeSQLExec) ExecContext(_ context.Context, query string, args ...any) (stdsql.Result, error) {
	return f.recordExec(query, args, false)
}

func (f *fakeSQLExec) recordExec(query string, args []any, inTx bool) (stdsql.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make([]any, len(args))
	copy(cp, args)
	f.execs = append(f.execs, recordedQuery{SQL: query, Args: cp, InTx: inTx})
	callNum := len(f.execs)
	if f.execErr != nil && (f.execErrAt == 0 || f.execErrAt == callNum) {
		return nil, f.execErr
	}
	aff := f.affected
	if f.affectedFn != nil {
		aff = f.affectedFn(query, args...)
	}
	return fakeSQLResult{affected: aff}, nil
}

func (f *fakeSQLExec) QuerySingleRow(_ context.Context, query string, args ...any) SQLRow {
	f.mu.Lock()
	cp := make([]any, len(args))
	copy(cp, args)
	f.rowQueries = append(f.rowQueries, recordedQuery{SQL: query, Args: cp})
	fn := f.queryRowFn
	row := f.queryRow
	f.mu.Unlock()

	if fn != nil {
		return fn(query, args...)
	}
	if row != nil {
		return row
	}
	return &fakeSQLRow{err: stdsql.ErrNoRows}
}

func (f *fakeSQLExec) BeginSQLTx(_ context.Context) (SQLTx, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.beginErr != nil {
		return nil, f.beginErr
	}
	f.txCount++
	return &fakeSQLTx{parent: f}, nil
}

func (f *fakeSQLExec) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

type fakeSQLTx struct {
	parent *fakeSQLExec
}

func (t *fakeSQLTx) ExecContext(_ context.Context, query string, args ...any) (stdsql.Result, error) {
	return t.parent.recordExec(query, args, true)
}

func (t *fakeSQLTx) QueryRows(_ context.Context, query string, args ...any) (SQLRows, error) {
	t.parent.mu.Lock()
	defer t.parent.mu.Unlock()
	cp := make([]any, len(args))
	copy(cp, args)
	t.parent.queries = append(t.parent.queries, recordedQuery{SQL: query, Args: cp, InTx: true})
	if t.parent.queryErr != nil {
		return nil, t.parent.queryErr
	}
	if t.parent.queryRows == nil {
		return &fakeSQLRows{}, nil
	}
	return t.parent.queryRows, nil
}

func (t *fakeSQLTx) QuerySingleRow(ctx context.Context, query string, args ...any) SQLRow {
	return t.parent.QuerySingleRow(ctx, query, args...)
}

func (t *fakeSQLTx) Commit() error {
	t.parent.mu.Lock()
	defer t.parent.mu.Unlock()
	if t.parent.commitErr != nil {
		return t.parent.commitErr
	}
	t.parent.committed++
	return nil
}

func (t *fakeSQLTx) Rollback() error {
	t.parent.mu.Lock()
	defer t.parent.mu.Unlock()
	t.parent.rolledBack++
	return nil
}

type fakeSQLRows struct {
	rows   [][]any
	idx    int
	err    error
	closed bool
}

func (r *fakeSQLRows) Next() bool {
	if r.idx >= len(r.rows) {
		return false
	}
	r.idx++
	return true
}
func (r *fakeSQLRows) Scan(dest ...any) error {
	if r.idx <= 0 || r.idx > len(r.rows) {
		return errors.New("scan without Next")
	}
	return scanRowValues(r.rows[r.idx-1], dest)
}
func (r *fakeSQLRows) Err() error   { return r.err }
func (r *fakeSQLRows) Close() error { r.closed = true; return nil }

type fakeSQLRow struct {
	vals []any
	err  error
}

func (r *fakeSQLRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	return scanRowValues(r.vals, dest)
}

func scanRowValues(src []any, dest []any) error {
	if len(src) != len(dest) {
		return fmt.Errorf("scan column mismatch: got %d src, %d dest", len(src), len(dest))
	}
	for i := range src {
		dv := reflect.ValueOf(dest[i])
		if dv.Kind() != reflect.Pointer || dv.IsNil() {
			return fmt.Errorf("dest[%d] must be non-nil pointer", i)
		}
		if src[i] != nil {
			sv := reflect.ValueOf(src[i])
			if sv.Type().AssignableTo(dv.Elem().Type()) {
				dv.Elem().Set(sv)
				continue
			}
		}
		if scanner, ok := dest[i].(stdsql.Scanner); ok {
			if err := scanner.Scan(src[i]); err != nil {
				return fmt.Errorf("dest[%d] scan: %w", i, err)
			}
			continue
		}
		if src[i] == nil {
			dv.Elem().SetZero()
			continue
		}
		sv := reflect.ValueOf(src[i])
		if sv.Type().ConvertibleTo(dv.Elem().Type()) {
			dv.Elem().Set(sv.Convert(dv.Elem().Type()))
			continue
		}
		return fmt.Errorf("dest[%d]: cannot assign %T to %s", i, src[i], dv.Elem().Type())
	}
	return nil
}
