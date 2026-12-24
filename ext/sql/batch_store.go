package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/jackc/pgx/v5"
)

// BatchStoreConfig configures PostgresBatchStore and MySQLBatchStore.
type BatchStoreConfig struct {
	// Table overrides DefaultBatchesTable ("anansi_batches"). Validated against
	// SQL injection.
	Table string

	// Now provides the current time for batch timestamps. Defaults to time.Now.
	Now func() time.Time

	// CloseExecutor closes the underlying executor on Close() if supported.
	// Defaults to false.
	CloseExecutor bool
}

// PostgresBatchStore implements anansi.BatchStore backed by PostgreSQL with
// atomic batch_version CAS fencing (ADR-09).
type PostgresBatchStore struct {
	exec        PGQueryExecutor
	quotedTable string
	nowFn       func() time.Time
	closeExec   bool
	closed      atomic.Bool

	postgresBatchQueries
}

var _ anansi.BatchStore = (*PostgresBatchStore)(nil)

// NewPostgresBatchStore creates a PostgresBatchStore backed by exec.
func NewPostgresBatchStore(exec PGQueryExecutor, cfg BatchStoreConfig) (*PostgresBatchStore, error) {
	if exec == nil {
		return nil, fmt.Errorf("anansi/sql: nil PostgreSQL query executor")
	}
	quotedTable, nowFn, err := resolveStoreTableAndClock(DialectPostgres, cfg.Table, DefaultBatchesTable, cfg.Now)
	if err != nil {
		return nil, err
	}

	return &PostgresBatchStore{
		exec:                 exec,
		quotedTable:          quotedTable,
		nowFn:                nowFn,
		closeExec:            cfg.CloseExecutor,
		postgresBatchQueries: newPostgresBatchQueries(quotedTable),
	}, nil
}

// CurrentBatch returns the latest BatchRecord for spider, or (nil, nil) if no
// batch exists yet (matching anansi.BatchStore contract).
func (s *PostgresBatchStore) CurrentBatch(ctx context.Context, spider string) (*anansi.BatchRecord, error) {
	var err error
	if ctx, err = checkStoreContext(ctx, &s.closed); err != nil {
		return nil, err
	}
	if spider == "" {
		return nil, fmt.Errorf("anansi/sql: CurrentBatch requires non-empty spider")
	}

	row := s.exec.QueryRow(ctx, s.currentSQL, spider)
	rec, err := scanBatchRecord(row.Scan)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, stdsql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("anansi/sql: postgres current batch %q: %w", spider, err)
	}
	return rec, nil
}

// AdvanceBatch atomically advances spider from prevVersion to prevVersion+1
// using CAS fencing. Concurrent or stale callers receive ErrBatchVersionConflict.
func (s *PostgresBatchStore) AdvanceBatch(ctx context.Context, spider string, prevVersion int64) (*anansi.BatchRecord, error) {
	var err error
	if ctx, err = checkStoreContext(ctx, &s.closed); err != nil {
		return nil, err
	}
	if err := validateAdvanceBatchArgs(spider, prevVersion); err != nil {
		return nil, err
	}

	now := s.nowFn().UTC()
	row := s.exec.QueryRow(ctx, s.advanceSQL, spider, prevVersion, now)
	rec, err := scanBatchRecord(row.Scan)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, stdsql.ErrNoRows) {
			return nil, ErrBatchVersionConflict
		}
		return nil, fmt.Errorf("anansi/sql: postgres advance batch %q from %d: %w", spider, prevVersion, err)
	}
	return rec, nil
}

// UpdateProgress atomically increments done_tasks and failed_tasks fenced by
// version. Returns ErrBatchVersionConflict if no matching batch version exists.
func (s *PostgresBatchStore) UpdateProgress(ctx context.Context, spider string, version int64, doneDelta, failedDelta int64) error {
	var err error
	if ctx, err = checkStoreContext(ctx, &s.closed); err != nil {
		return err
	}
	if err := validateUpdateProgressArgs(spider, version); err != nil {
		return err
	}
	if doneDelta == 0 && failedDelta == 0 {
		return nil
	}

	tag, err := s.exec.Exec(ctx, s.progressSQL, doneDelta, failedDelta, spider, version)
	if err != nil {
		return fmt.Errorf("anansi/sql: postgres update progress %q v%d: %w", spider, version, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrBatchVersionConflict
	}
	return nil
}

// Close marks the store closed and optionally closes the underlying executor.
func (s *PostgresBatchStore) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	if !s.closeExec {
		return nil
	}
	return closeExecutor(s.exec)
}
