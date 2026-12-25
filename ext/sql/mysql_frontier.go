package sql

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// MySQLFrontier implements anansi.Frontier and anansi.CountingFrontier backed
// by MySQL 8+ using transactional FOR UPDATE SKIP LOCKED claims, atomic lease
// fencing tokens (Invariant 2), failure-budget-preserving deferrals
// (Invariant 3), and per-bucket Mercator cooldowns.
type MySQLFrontier struct {
	exec            SQLExecutor
	spider          string
	policy          anansi.PolicyProvider
	nowFn           func() time.Time
	defaultLeaseTTL time.Duration
	closed          atomic.Bool

	mysqlFrontierQueries
}

var (
	_ anansi.Frontier         = (*MySQLFrontier)(nil)
	_ anansi.CountingFrontier = (*MySQLFrontier)(nil)
)

// NewMySQLFrontier creates a MySQL 8+-backed Mercator Frontier scoped to
// spider. It does not take ownership of exec.
func NewMySQLFrontier(exec SQLExecutor, spider string, opts ...FrontierOption) (*MySQLFrontier, error) {
	if exec == nil {
		return nil, fmt.Errorf("anansi/sql: nil MySQL executor")
	}
	if !supportsSQLTx(exec) {
		return nil, fmt.Errorf("anansi/sql: mysql frontier executor does not support transactions")
	}
	if !supportsMySQLSingleRowQuery(exec) {
		return nil, fmt.Errorf("anansi/sql: mysql frontier executor does not support queries")
	}
	cfg, err := resolveFrontierConfig(DialectMySQL, spider, opts...)
	if err != nil {
		return nil, err
	}

	return &MySQLFrontier{
		exec:                 exec,
		spider:               cfg.spider,
		policy:               cfg.policy,
		nowFn:                cfg.nowFn,
		defaultLeaseTTL:      cfg.defaultLeaseTTL,
		mysqlFrontierQueries: newMySQLFrontierQueries(cfg.quotedRequests, cfg.quotedBuckets),
	}, nil
}

// PushBatch enqueues a batch of requests, silently ignoring duplicate
// (spider, req_id) rows and active FilterRepeat fingerprints.
func (f *MySQLFrontier) PushBatch(ctx context.Context, reqs []*anansi.Request) error {
	_, err := f.PushBatchWithCount(ctx, reqs)
	return err
}

// PushBatchWithCount implements anansi.CountingFrontier, returning the exact
// count of newly inserted rows. Multi-row chunks are sorted by req_id to
// prevent cross-worker InnoDB lock-order inversions, and transient deadlocks
// (Error 1213/1205) are retried automatically.
func (f *MySQLFrontier) PushBatchWithCount(ctx context.Context, reqs []*anansi.Request) (int, error) {
	var err error
	if ctx, err = checkClosedContext(ctx, &f.closed, anansi.ErrFrontierClosed); err != nil {
		return 0, err
	}
	if len(reqs) == 0 {
		return 0, nil
	}

	prepared, err := prepareFrontierPushBatch(reqs, f.policy)
	if err != nil {
		return 0, err
	}
	if len(prepared) == 0 {
		return 0, nil
	}

	// Sort deterministically by req_id (PK order) to prevent cross-worker
	// InnoDB index/gap lock-order inversions.
	slices.SortFunc(prepared, func(a, b preparedFrontierReq) int {
		return cmp.Compare(a.id, b.id)
	})

	fps := make([]string, 0, len(prepared))
	for _, it := range prepared {
		if it.fingerprint != "" {
			fps = append(fps, it.fingerprint)
		}
	}
	now := f.nowFn().UTC()

	if len(fps) == 0 {
		return f.insertPushChunksWithRetry(ctx, prepared, now)
	}
	slices.Sort(fps)

	var inserted int
	err = retryDefaultMySQLDeadlock(ctx, func() error {
		tx, supported, txErr := beginSQLTx(ctx, f.exec)
		if txErr != nil {
			return fmt.Errorf("anansi/sql: mysql frontier begin push tx: %w", txErr)
		}
		if !supported {
			return fmt.Errorf("anansi/sql: mysql frontier executor does not support transactions")
		}
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()

		existing, qErr := f.queryActiveFingerprints(ctx, tx, fps)
		if qErr != nil {
			return qErr
		}
		toInsert := prepared
		if len(existing) > 0 {
			toInsert = make([]preparedFrontierReq, 0, len(prepared))
			for _, it := range prepared {
				if it.fingerprint != "" {
					if _, dup := existing[it.fingerprint]; dup {
						continue
					}
				}
				toInsert = append(toInsert, it)
			}
		}

		attemptInserted := 0
		if len(toInsert) > 0 {
			attemptInserted, qErr = f.insertPushChunks(ctx, tx, toInsert, now)
			if qErr != nil {
				return qErr
			}
		}
		if cErr := tx.Commit(); cErr != nil {
			return fmt.Errorf("anansi/sql: mysql frontier commit push tx: %w", cErr)
		}
		committed = true
		inserted = attemptInserted
		return nil
	})
	return inserted, err
}

// PopBatch atomically claims up to params.Limit eligible ready or lease-expired
// requests outside cooled buckets inside a FOR UPDATE SKIP LOCKED transaction.
func (f *MySQLFrontier) PopBatch(ctx context.Context, params anansi.PopParams) ([]anansi.Lease, error) {
	var err error
	if ctx, err = checkClosedContext(ctx, &f.closed, anansi.ErrFrontierClosed); err != nil {
		return nil, err
	}
	if params.Limit <= 0 {
		return nil, nil
	}

	now, leaseUntil := resolvePopTiming(params, f.nowFn, f.defaultLeaseTTL)

	var leases []anansi.Lease
	err = retryDefaultMySQLDeadlock(ctx, func() error {
		leases = nil
		tx, supported, txErr := beginSQLTx(ctx, f.exec)
		if txErr != nil {
			return fmt.Errorf("anansi/sql: mysql frontier begin pop tx: %w", txErr)
		}
		if !supported {
			return fmt.Errorf("anansi/sql: mysql frontier executor does not support transactions")
		}
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()

		rows, qErr := tx.QueryRows(ctx, f.popSelectSQL, f.spider, now, now, now, params.Limit)
		if qErr != nil {
			return fmt.Errorf("anansi/sql: mysql frontier select pop: %w", qErr)
		}
		var picked []pickedFrontierRow
		for rows.Next() {
			row, scanErr := scanPickedFrontierRow(rows.Scan)
			if scanErr != nil {
				_ = rows.Close()
				return fmt.Errorf("anansi/sql: mysql frontier scan pop row: %w", scanErr)
			}
			picked = append(picked, row)
		}
		if rErr := rows.Err(); rErr != nil {
			_ = rows.Close()
			return fmt.Errorf("anansi/sql: mysql frontier pop rows: %w", rErr)
		}
		if closeErr := rows.Close(); closeErr != nil {
			return fmt.Errorf("anansi/sql: mysql frontier close pop rows: %w", closeErr)
		}

		if len(picked) == 0 {
			if cErr := tx.Commit(); cErr != nil {
				return fmt.Errorf("anansi/sql: mysql frontier commit empty pop tx: %w", cErr)
			}
			committed = true
			return nil
		}

		claimed := make([]anansi.Lease, len(picked))
		for i, row := range picked {
			token := uuid.NewV7().String()
			lease, decErr := decodePickedFrontierLease(row, token)
			if decErr != nil {
				return decErr
			}
			if _, uErr := tx.ExecContext(ctx, f.popUpdateSQL, token, leaseUntil, now, f.spider, row.reqID); uErr != nil {
				return fmt.Errorf("anansi/sql: mysql frontier claim update %q: %w", row.reqID, uErr)
			}
			claimed[i] = lease
		}

		if cErr := tx.Commit(); cErr != nil {
			return fmt.Errorf("anansi/sql: mysql frontier commit pop tx: %w", cErr)
		}
		committed = true
		leases = claimed
		return nil
	})
	if err != nil {
		return nil, err
	}
	return leases, nil
}

// Close marks the Frontier closed. It is idempotent and does not close the
// caller-owned MySQL executor.
func (f *MySQLFrontier) Close() error {
	f.closed.Store(true)
	return nil
}
