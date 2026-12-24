package sql

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// TaskStoreConfig configures PostgresTaskStore and MySQLTaskStore.
type TaskStoreConfig struct {
	// Table overrides DefaultTasksTable ("anansi_seed_tasks"). Validated
	// against SQL injection.
	Table string

	// Now provides the current time for lease calculation and timestamps.
	// Defaults to time.Now.
	Now func() time.Time

	// MaxPacketBytes guards estimated SQL + payload bytes per multi-row
	// EnqueueBatch statement in MySQLTaskStore. Defaults to
	// DefaultMySQLMaxPacketBytes (4 MiB).
	MaxPacketBytes int

	// CloseExecutor closes the underlying executor on Close() if supported.
	// Defaults to false.
	CloseExecutor bool
}

// PostgresTaskStore implements anansi.TaskStore backed by PostgreSQL using
// atomic FOR UPDATE SKIP LOCKED claim CTEs and lease_until crash recovery.
type PostgresTaskStore struct {
	exec        PGQueryExecutor
	quotedTable string
	nowFn       func() time.Time
	closeExec   bool
	closed      atomic.Bool

	postgresTaskQueries
}

var _ anansi.TaskStore = (*PostgresTaskStore)(nil)

// NewPostgresTaskStore creates a PostgresTaskStore backed by exec.
func NewPostgresTaskStore(exec PGQueryExecutor, cfg TaskStoreConfig) (*PostgresTaskStore, error) {
	if exec == nil {
		return nil, fmt.Errorf("anansi/sql: nil PostgreSQL query executor")
	}
	quotedTable, nowFn, err := resolveStoreTableAndClock(DialectPostgres, cfg.Table, DefaultTasksTable, cfg.Now)
	if err != nil {
		return nil, err
	}

	return &PostgresTaskStore{
		exec:                exec,
		quotedTable:         quotedTable,
		nowFn:               nowFn,
		closeExec:           cfg.CloseExecutor,
		postgresTaskQueries: newPostgresTaskQueries(quotedTable),
	}, nil
}

// EnqueueBatch idempotently inserts seed tasks into PostgreSQL (ignoring
// duplicate task IDs).
func (s *PostgresTaskStore) EnqueueBatch(ctx context.Context, tasks []anansi.SeedTask) error {
	var err error
	if ctx, err = checkStoreContext(ctx, &s.closed); err != nil {
		return err
	}
	if len(tasks) == 0 {
		return nil
	}

	now := s.nowFn().UTC()
	n := len(tasks)
	ids := make([]string, n)
	spiders := make([]string, n)
	versions := make([]int64, n)
	states := make([]int16, n)
	payloads := make([][]byte, n)
	owners := make([]string, n)
	untils := make([]*time.Time, n)
	attempts := make([]int32, n)
	maxAttempts := make([]int32, n)
	lastErrors := make([]string, n)
	createdAts := make([]time.Time, n)
	updatedAts := make([]time.Time, n)

	for i, t := range tasks {
		ma, ca, ua, lu := normalizeSeedTaskDefaults(t, now)
		ids[i] = t.ID
		spiders[i] = t.Spider
		versions[i] = t.BatchVersion
		states[i] = int16(t.State)
		payloads[i] = t.Payload
		owners[i] = t.LeaseOwner
		untils[i] = lu
		attempts[i] = int32(t.Attempts)
		maxAttempts[i] = int32(ma)
		lastErrors[i] = t.LastError
		createdAts[i] = ca
		updatedAts[i] = ua
	}

	if _, err := s.exec.Exec(ctx, s.insertSQL,
		ids, spiders, versions, states, payloads, owners, untils,
		attempts, maxAttempts, lastErrors, createdAts, updatedAts,
	); err != nil {
		return fmt.Errorf("anansi/sql: postgres enqueue tasks: %w", err)
	}
	return nil
}

// ClaimBatch atomically claims up to limit pending tasks for spider using
// PostgreSQL FOR UPDATE SKIP LOCKED.
func (s *PostgresTaskStore) ClaimBatch(
	ctx context.Context,
	spider, owner string,
	limit int,
	leaseTTL time.Duration,
) ([]anansi.SeedTask, error) {
	var err error
	if ctx, err = checkStoreContext(ctx, &s.closed); err != nil {
		return nil, err
	}
	if err := validateClaimBatchArgs(spider, owner, leaseTTL); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, nil
	}

	now := s.nowFn().UTC()
	leaseUntil := now.Add(leaseTTL)

	rows, err := s.exec.Query(ctx, s.claimSQL,
		spider,
		int16(anansi.TaskPending),
		limit,
		int16(anansi.TaskRunning),
		owner,
		leaseUntil,
		now,
	)
	if err != nil {
		return nil, fmt.Errorf("anansi/sql: postgres claim batch: %w", err)
	}
	defer rows.Close()

	var claimed []anansi.SeedTask
	for rows.Next() {
		task, err := scanSeedTask(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("anansi/sql: postgres scan claimed task: %w", err)
		}
		claimed = append(claimed, task)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("anansi/sql: postgres claim rows: %w", err)
	}
	return claimed, nil
}

// MarkDone atomically transitions a running task with an active lease to
// TaskDone and clears its lease. Returns ErrTaskNotRunning (wrapping
// anansi.ErrLeaseLost) if the task is no longer running or its lease expired.
func (s *PostgresTaskStore) MarkDone(ctx context.Context, taskID string) error {
	var err error
	if ctx, err = checkStoreContext(ctx, &s.closed); err != nil {
		return err
	}
	if taskID == "" {
		return fmt.Errorf("anansi/sql: MarkDone requires non-empty taskID")
	}
	now := s.nowFn().UTC()
	tag, err := s.exec.Exec(ctx, s.doneSQL, int16(anansi.TaskDone), now, taskID, int16(anansi.TaskRunning))
	if err != nil {
		return fmt.Errorf("anansi/sql: postgres mark done %q: %w", taskID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("anansi/sql: postgres mark done %q: %w: %w", taskID, ErrTaskNotRunning, anansi.ErrLeaseLost)
	}
	return nil
}

// MarkFailed atomically transitions a running task with an active lease to
// TaskFailed with reason and clears its lease. Returns ErrTaskNotRunning
// (wrapping anansi.ErrLeaseLost) if the task is no longer running or its lease
// expired.
func (s *PostgresTaskStore) MarkFailed(ctx context.Context, taskID string, reason string) error {
	var err error
	if ctx, err = checkStoreContext(ctx, &s.closed); err != nil {
		return err
	}
	if taskID == "" {
		return fmt.Errorf("anansi/sql: MarkFailed requires non-empty taskID")
	}
	now := s.nowFn().UTC()
	tag, err := s.exec.Exec(ctx, s.failedSQL, int16(anansi.TaskFailed), reason, now, taskID, int16(anansi.TaskRunning))
	if err != nil {
		return fmt.Errorf("anansi/sql: postgres mark failed %q: %w", taskID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("anansi/sql: postgres mark failed %q: %w: %w", taskID, ErrTaskNotRunning, anansi.ErrLeaseLost)
	}
	return nil
}

// ReclaimExpired resets running tasks whose lease_until <= now back to
// TaskPending when attempts < max_attempts, or TaskFailed once attempts are
// exhausted.
func (s *PostgresTaskStore) ReclaimExpired(ctx context.Context, spider string, now time.Time) (int64, error) {
	var err error
	if ctx, err = checkStoreContext(ctx, &s.closed); err != nil {
		return 0, err
	}
	if spider == "" {
		return 0, fmt.Errorf("anansi/sql: ReclaimExpired requires non-empty spider")
	}
	if now.IsZero() {
		now = s.nowFn()
	}
	now = now.UTC()

	tag, err := s.exec.Exec(ctx, s.reclaimSQL,
		int16(anansi.TaskFailed),
		int16(anansi.TaskPending),
		now,
		spider,
		int16(anansi.TaskRunning),
		now,
	)
	if err != nil {
		return 0, fmt.Errorf("anansi/sql: postgres reclaim expired: %w", err)
	}
	return tag.RowsAffected(), nil
}

// Close marks the store closed and optionally closes the underlying executor.
func (s *PostgresTaskStore) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	if !s.closeExec {
		return nil
	}
	return closeExecutor(s.exec)
}
