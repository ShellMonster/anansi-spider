package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// MySQLBatchStore implements anansi.BatchStore backed by MySQL 8+ with
// transactional CAS fencing on (spider, version) (ADR-09).
type MySQLBatchStore struct {
	exec        SQLExecutor
	quotedTable string
	nowFn       func() time.Time
	closeExec   bool
	closed      atomic.Bool

	mysqlBatchQueries
}

var _ anansi.BatchStore = (*MySQLBatchStore)(nil)

// SQLSingleRowQuerier is optionally implemented by fake MySQL executors in
// tests to serve QuerySingleRow without a real *sql.DB.
type SQLSingleRowQuerier interface {
	QuerySingleRow(ctx context.Context, query string, args ...any) SQLRow
}

// NewMySQLBatchStore creates a MySQLBatchStore backed by exec (such as *sql.DB
// or a test double implementing SQLTxStarter + SQLSingleRowQuerier).
func NewMySQLBatchStore(exec SQLExecutor, cfg BatchStoreConfig) (*MySQLBatchStore, error) {
	if exec == nil {
		return nil, fmt.Errorf("anansi/sql: nil MySQL executor")
	}
	quotedTable, nowFn, err := resolveStoreTableAndClock(DialectMySQL, cfg.Table, DefaultBatchesTable, cfg.Now)
	if err != nil {
		return nil, err
	}

	return &MySQLBatchStore{
		exec:              exec,
		quotedTable:       quotedTable,
		nowFn:             nowFn,
		closeExec:         cfg.CloseExecutor,
		mysqlBatchQueries: newMySQLBatchQueries(quotedTable),
	}, nil
}

// CurrentBatch returns the latest BatchRecord for spider, or (nil, nil) if no
// batch exists yet (matching anansi.BatchStore contract).
func (s *MySQLBatchStore) CurrentBatch(ctx context.Context, spider string) (*anansi.BatchRecord, error) {
	var err error
	if ctx, err = checkStoreContext(ctx, &s.closed); err != nil {
		return nil, err
	}
	if spider == "" {
		return nil, fmt.Errorf("anansi/sql: CurrentBatch requires non-empty spider")
	}

	var row SQLRow
	switch q := s.exec.(type) {
	case SQLSingleRowQuerier:
		row = q.QuerySingleRow(ctx, s.currentSQL, spider)
	case SQLQueryExecutor:
		row = q.QueryRowContext(ctx, s.currentSQL, spider)
	default:
		return nil, fmt.Errorf("anansi/sql: mysql batch store executor does not support queries")
	}

	rec, err := scanBatchRecord(row.Scan)
	if err != nil {
		if errors.Is(err, stdsql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("anansi/sql: mysql current batch %q: %w", spider, err)
	}
	return rec, nil
}

// AdvanceBatch atomically advances spider from prevVersion to prevVersion+1 in
// a MySQL transaction protected by FOR UPDATE + PRIMARY KEY (spider, version)
// CAS fencing.
func (s *MySQLBatchStore) AdvanceBatch(ctx context.Context, spider string, prevVersion int64) (*anansi.BatchRecord, error) {
	var err error
	if ctx, err = checkStoreContext(ctx, &s.closed); err != nil {
		return nil, err
	}
	if err := validateAdvanceBatchArgs(spider, prevVersion); err != nil {
		return nil, err
	}

	tx, supported, err := beginSQLTx(ctx, s.exec)
	if err != nil {
		return nil, fmt.Errorf("anansi/sql: mysql begin advance tx: %w", err)
	}
	if !supported {
		return nil, fmt.Errorf("anansi/sql: mysql batch store executor does not support transactions")
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	now := s.nowFn().UTC()
	nextVersion := prevVersion + 1

	if prevVersion == 0 {
		// Serialize initial batch creation on PRIMARY KEY (spider, version=1)
		// without running SELECT ... FOR UPDATE on an empty range, avoiding
		// InnoDB gap-lock Error 1213 deadlocks under concurrent callers.
		res, err := tx.ExecContext(ctx, s.insertBatchSQL, spider, nextVersion, now)
		if err != nil {
			return nil, fmt.Errorf("anansi/sql: mysql insert initial batch: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("anansi/sql: mysql insert initial batch rows affected: %w", err)
		}
		if affected == 0 {
			return nil, ErrBatchVersionConflict
		}
		// Non-locking post-check verifies no higher batch version already exists
		// (e.g., if version 1 was removed while version >= 2 remained).
		var maxVersion int64
		if err := tx.QuerySingleRow(ctx, s.maxVersionReadSQL, spider).Scan(&maxVersion); err != nil {
			return nil, fmt.Errorf("anansi/sql: mysql verify initial batch version: %w", err)
		}
		if maxVersion != nextVersion {
			return nil, ErrBatchVersionConflict
		}
	} else {
		var currentVersion int64
		if err := tx.QuerySingleRow(ctx, s.maxVersionSQL, spider).Scan(&currentVersion); err != nil {
			return nil, fmt.Errorf("anansi/sql: mysql query max batch version: %w", err)
		}
		if currentVersion != prevVersion {
			return nil, ErrBatchVersionConflict
		}

		res, err := tx.ExecContext(ctx, s.insertBatchSQL, spider, nextVersion, now)
		if err != nil {
			return nil, fmt.Errorf("anansi/sql: mysql insert next batch: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("anansi/sql: mysql insert batch rows affected: %w", err)
		}
		if affected == 0 {
			return nil, ErrBatchVersionConflict
		}

		if _, err := tx.ExecContext(ctx, s.closePrevSQL, now, spider, prevVersion); err != nil {
			return nil, fmt.Errorf("anansi/sql: mysql seal previous batch: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("anansi/sql: mysql commit advance tx: %w", err)
	}
	committed = true

	return &anansi.BatchRecord{
		Spider:    spider,
		Version:   nextVersion,
		StartedAt: now,
	}, nil
}

// UpdateProgress atomically increments done_tasks and failed_tasks fenced by
// version. Returns ErrBatchVersionConflict if no matching batch version exists.
func (s *MySQLBatchStore) UpdateProgress(ctx context.Context, spider string, version int64, doneDelta, failedDelta int64) error {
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

	res, err := s.exec.ExecContext(ctx, s.progressSQL, doneDelta, failedDelta, spider, version)
	if err != nil {
		return fmt.Errorf("anansi/sql: mysql update progress %q v%d: %w", spider, version, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("anansi/sql: mysql update progress rows affected: %w", err)
	}
	if affected == 0 {
		return ErrBatchVersionConflict
	}
	return nil
}

// Close marks the store closed and optionally closes the underlying executor.
func (s *MySQLBatchStore) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	if !s.closeExec {
		return nil
	}
	return closeExecutor(s.exec)
}
