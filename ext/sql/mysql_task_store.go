package sql

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// MySQLTaskStore implements anansi.TaskStore backed by MySQL 8+ using
// transactional SELECT ... FOR UPDATE SKIP LOCKED + UPDATE claiming.
type MySQLTaskStore struct {
	exec           SQLExecutor
	quotedTable    string
	nowFn          func() time.Time
	maxPacketBytes int
	closeExec      bool
	closed         atomic.Bool

	mysqlTaskQueries
}

var _ anansi.TaskStore = (*MySQLTaskStore)(nil)

// NewMySQLTaskStore creates a MySQLTaskStore backed by exec (such as *sql.DB
// or a SQLTxStarter test double).
func NewMySQLTaskStore(exec SQLExecutor, cfg TaskStoreConfig) (*MySQLTaskStore, error) {
	if exec == nil {
		return nil, fmt.Errorf("anansi/sql: nil MySQL executor")
	}
	quotedTable, nowFn, err := resolveStoreTableAndClock(DialectMySQL, cfg.Table, DefaultTasksTable, cfg.Now)
	if err != nil {
		return nil, err
	}
	maxPacketBytes := cfg.MaxPacketBytes
	if maxPacketBytes <= 0 {
		maxPacketBytes = DefaultMySQLMaxPacketBytes
	}

	return &MySQLTaskStore{
		exec:             exec,
		quotedTable:      quotedTable,
		nowFn:            nowFn,
		maxPacketBytes:   maxPacketBytes,
		closeExec:        cfg.CloseExecutor,
		mysqlTaskQueries: newMySQLTaskQueries(quotedTable),
	}, nil
}

// EnqueueBatch idempotently inserts seed tasks into MySQL (ignoring duplicate
// task IDs).
func (s *MySQLTaskStore) EnqueueBatch(ctx context.Context, tasks []anansi.SeedTask) error {
	var err error
	if ctx, err = checkStoreContext(ctx, &s.closed); err != nil {
		return err
	}
	if len(tasks) == 0 {
		return nil
	}

	now := s.nowFn().UTC()
	const colsPerRow = 12
	const rowTuple = "(?,?,?,?,?,?,?,?,?,?,?,?)"
	maxRows := min(DefaultMySQLMaxRowsPerChunk, MySQLMaxBindParams/colsPerRow)
	maxPacket := s.maxPacketBytes

	for start := 0; start < len(tasks); {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := start
		estBytes := len(s.insertPfx)
		for end < len(tasks) && (end-start) < maxRows {
			rowBytes := len(rowTuple) + 1 + estimateSeedTaskArgBytes(tasks[end])
			if end > start && estBytes+rowBytes > maxPacket {
				break
			}
			estBytes += rowBytes
			end++
		}
		chunk := tasks[start:end]

		b := getSQLBuilder(len(s.insertPfx) + len(chunk)*(len(rowTuple)+1))
		b.WriteString(s.insertPfx)
		args := make([]any, 0, len(chunk)*colsPerRow)
		for i, t := range chunk {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(rowTuple)
			ma, ca, ua, lu := normalizeSeedTaskDefaults(t, now)
			var leaseUntil any
			if lu != nil {
				leaseUntil = *lu
			}
			args = append(args,
				t.ID, t.Spider, t.BatchVersion, int16(t.State), t.Payload,
				t.LeaseOwner, leaseUntil, t.Attempts, ma, t.LastError,
				ca, ua,
			)
		}
		query := b.String()
		putSQLBuilder(b)

		if _, err := s.exec.ExecContext(ctx, query, args...); err != nil {
			return fmt.Errorf("anansi/sql: mysql enqueue tasks: %w", err)
		}
		start = end
	}
	return nil
}

func estimateSeedTaskArgBytes(t anansi.SeedTask) int {
	// Fixed scalar & datetime columns: batch_version(16) + state(4) +
	// lease_until(32) + attempts(16) + max_attempts(16) + created_at(32) +
	// updated_at(32) + 5 variable-length headers (5*4 = 20) = 168.
	return 168 + len(t.ID) + len(t.Spider) + len(t.Payload) + len(t.LeaseOwner) + len(t.LastError)
}

// ClaimBatch atomically claims up to limit pending tasks in a MySQL transaction
// using SELECT ... FOR UPDATE SKIP LOCKED followed by UPDATE.
func (s *MySQLTaskStore) ClaimBatch(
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

	tx, supported, err := beginSQLTx(ctx, s.exec)
	if err != nil {
		return nil, fmt.Errorf("anansi/sql: mysql begin claim tx: %w", err)
	}
	if !supported {
		return nil, fmt.Errorf("anansi/sql: mysql task store executor does not support transactions")
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	rows, err := tx.QueryRows(ctx, s.selectClaimSQL, spider, int16(anansi.TaskPending), limit)
	if err != nil {
		return nil, fmt.Errorf("anansi/sql: mysql select claim batch: %w", err)
	}

	var claimed []anansi.SeedTask
	for rows.Next() {
		task, err := scanSeedTask(rows.Scan)
		if err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("anansi/sql: mysql scan claimed task: %w", err)
		}
		claimed = append(claimed, task)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("anansi/sql: mysql claim rows: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("anansi/sql: mysql close claim rows: %w", err)
	}

	if len(claimed) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("anansi/sql: mysql commit empty claim tx: %w", err)
		}
		committed = true
		return nil, nil
	}

	now := s.nowFn().UTC()
	leaseUntil := now.Add(leaseTTL)

	// Chunk UPDATE IN (...) to stay well below MySQLMaxBindParams.
	const maxIDsPerUpdate = 1000
	for start := 0; start < len(claimed); start += maxIDsPerUpdate {
		end := min(start+maxIDsPerUpdate, len(claimed))
		sliceLen := end - start

		b := getSQLBuilder(len(s.updateClaimPfx) + sliceLen*2 + 2)
		b.WriteString(s.updateClaimPfx)
		args := make([]any, 0, 4+sliceLen)
		args = append(args, int16(anansi.TaskRunning), owner, leaseUntil, now)
		for i := start; i < end; i++ {
			if i > start {
				b.WriteByte(',')
			}
			b.WriteByte('?')
			args = append(args, claimed[i].ID)
		}
		b.WriteByte(')')
		updateQuery := b.String()
		putSQLBuilder(b)

		if _, err := tx.ExecContext(ctx, updateQuery, args...); err != nil {
			return nil, fmt.Errorf("anansi/sql: mysql update claimed tasks: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("anansi/sql: mysql commit claim tx: %w", err)
	}
	committed = true

	for i := range claimed {
		claimed[i].State = anansi.TaskRunning
		claimed[i].LeaseOwner = owner
		claimed[i].LeaseUntil = leaseUntil
		claimed[i].Attempts++
		claimed[i].UpdatedAt = now
	}
	return claimed, nil
}

// MarkDone atomically transitions a running task with an active lease to
// TaskDone and clears its lease. Returns ErrTaskNotRunning (wrapping
// anansi.ErrLeaseLost) if the task is no longer running or its lease expired.
func (s *MySQLTaskStore) MarkDone(ctx context.Context, taskID string) error {
	var err error
	if ctx, err = checkStoreContext(ctx, &s.closed); err != nil {
		return err
	}
	if taskID == "" {
		return fmt.Errorf("anansi/sql: MarkDone requires non-empty taskID")
	}
	now := s.nowFn().UTC()
	res, err := s.exec.ExecContext(ctx, s.doneSQL, int16(anansi.TaskDone), now, taskID, int16(anansi.TaskRunning), now)
	if err != nil {
		return fmt.Errorf("anansi/sql: mysql mark done %q: %w", taskID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("anansi/sql: mysql mark done rows affected %q: %w", taskID, err)
	}
	if affected == 0 {
		return fmt.Errorf("anansi/sql: mysql mark done %q: %w: %w", taskID, ErrTaskNotRunning, anansi.ErrLeaseLost)
	}
	return nil
}

// MarkFailed atomically transitions a running task with an active lease to
// TaskFailed with reason and clears its lease. Returns ErrTaskNotRunning
// (wrapping anansi.ErrLeaseLost) if the task is no longer running or its lease
// expired.
func (s *MySQLTaskStore) MarkFailed(ctx context.Context, taskID string, reason string) error {
	var err error
	if ctx, err = checkStoreContext(ctx, &s.closed); err != nil {
		return err
	}
	if taskID == "" {
		return fmt.Errorf("anansi/sql: MarkFailed requires non-empty taskID")
	}
	now := s.nowFn().UTC()
	res, err := s.exec.ExecContext(ctx, s.failedSQL, int16(anansi.TaskFailed), reason, now, taskID, int16(anansi.TaskRunning), now)
	if err != nil {
		return fmt.Errorf("anansi/sql: mysql mark failed %q: %w", taskID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("anansi/sql: mysql mark failed rows affected %q: %w", taskID, err)
	}
	if affected == 0 {
		return fmt.Errorf("anansi/sql: mysql mark failed %q: %w: %w", taskID, ErrTaskNotRunning, anansi.ErrLeaseLost)
	}
	return nil
}

// ReclaimExpired resets running tasks whose lease_until <= now back to
// TaskPending when attempts < max_attempts, or TaskFailed once attempts are
// exhausted.
func (s *MySQLTaskStore) ReclaimExpired(ctx context.Context, spider string, now time.Time) (int64, error) {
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

	res, err := s.exec.ExecContext(ctx, s.reclaimSQL,
		int16(anansi.TaskFailed),
		int16(anansi.TaskPending),
		now,
		spider,
		int16(anansi.TaskRunning),
		now,
	)
	if err != nil {
		return 0, fmt.Errorf("anansi/sql: mysql reclaim expired: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("anansi/sql: mysql reclaim rows affected: %w", err)
	}
	return affected, nil
}

// Close marks the store closed and optionally closes the underlying executor.
func (s *MySQLTaskStore) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	if !s.closeExec {
		return nil
	}
	return closeExecutor(s.exec)
}
