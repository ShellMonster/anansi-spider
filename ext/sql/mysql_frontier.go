package sql

import (
	"context"
	"fmt"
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

// PushBatch enqueues a batch of requests, silently ignoring duplicate (spider, req_id) rows.
func (f *MySQLFrontier) PushBatch(ctx context.Context, reqs []*anansi.Request) error {
	_, err := f.PushBatchWithCount(ctx, reqs)
	return err
}

// PushBatchWithCount implements anansi.CountingFrontier, returning the exact
// count of newly inserted rows.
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

	now := f.nowFn().UTC()
	const paramsPerRow = 8
	const rowTuple = "(?,?,?,?,0,?,'',NULL,0,0,?,?,?)"
	maxRows := min(DefaultMySQLMaxRowsPerChunk, MySQLMaxBindParams/paramsPerRow)
	maxPacket := DefaultMySQLMaxPacketBytes
	inserted := 0

	for start := 0; start < len(prepared); {
		if err := ctx.Err(); err != nil {
			return inserted, err
		}
		end := start
		estBytes := len(f.pushPfx)
		for end < len(prepared) && (end-start) < maxRows {
			it := prepared[end]
			rowBytes := len(rowTuple) + 1 + 144 + len(f.spider) + len(it.id) + len(it.bucketKey) + len(it.payload)
			if end > start && estBytes+rowBytes > maxPacket {
				break
			}
			estBytes += rowBytes
			end++
		}
		chunk := prepared[start:end]

		b := getSQLBuilder(len(f.pushPfx) + len(chunk)*(len(rowTuple)+1))
		b.WriteString(f.pushPfx)
		args := make([]any, 0, len(chunk)*paramsPerRow)
		for i, item := range chunk {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(rowTuple)
			args = append(args, f.spider, item.id, item.bucketKey, item.priority, now, item.payload, now, now)
		}
		query := b.String()
		putSQLBuilder(b)

		res, err := f.exec.ExecContext(ctx, query, args...)
		if err != nil {
			return inserted, fmt.Errorf("anansi/sql: mysql frontier push: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return inserted, fmt.Errorf("anansi/sql: mysql frontier push rows affected: %w", err)
		}
		inserted += int(affected)
		start = end
	}
	return inserted, nil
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

	tx, supported, err := beginSQLTx(ctx, f.exec)
	if err != nil {
		return nil, fmt.Errorf("anansi/sql: mysql frontier begin pop tx: %w", err)
	}
	if !supported {
		return nil, fmt.Errorf("anansi/sql: mysql frontier executor does not support transactions")
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	rows, err := tx.QueryRows(ctx, f.popSelectSQL, f.spider, now, now, now, params.Limit)
	if err != nil {
		return nil, fmt.Errorf("anansi/sql: mysql frontier select pop: %w", err)
	}
	var picked []pickedFrontierRow
	for rows.Next() {
		row, err := scanPickedFrontierRow(rows.Scan)
		if err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("anansi/sql: mysql frontier scan pop row: %w", err)
		}
		picked = append(picked, row)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("anansi/sql: mysql frontier pop rows: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("anansi/sql: mysql frontier close pop rows: %w", err)
	}

	if len(picked) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("anansi/sql: mysql frontier commit empty pop tx: %w", err)
		}
		committed = true
		return nil, nil
	}

	leases := make([]anansi.Lease, len(picked))
	for i, row := range picked {
		token := uuid.NewV7().String()
		lease, err := decodePickedFrontierLease(row, token)
		if err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, f.popUpdateSQL, token, leaseUntil, now, f.spider, row.reqID); err != nil {
			return nil, fmt.Errorf("anansi/sql: mysql frontier claim update %q: %w", row.reqID, err)
		}
		leases[i] = lease
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("anansi/sql: mysql frontier commit pop tx: %w", err)
	}
	committed = true
	return leases, nil
}

func (f *MySQLFrontier) execAffected(ctx context.Context, op, reqID, query string, args ...any) (int64, error) {
	res, err := f.exec.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("anansi/sql: mysql frontier %s %q: %w", op, reqID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("anansi/sql: mysql frontier %s rows affected %q: %w", op, reqID, err)
	}
	return affected, nil
}

// ExtendBatch extends lease deadlines for active leases matching their fencing
// tokens (Invariant 2). Missing or stale tokens return anansi.ErrLeaseLost.
func (f *MySQLFrontier) ExtendBatch(ctx context.Context, leases []anansi.Lease, ttl time.Duration) error {
	var err error
	if ctx, err = checkClosedContext(ctx, &f.closed, anansi.ErrFrontierClosed); err != nil {
		return err
	}
	if len(leases) == 0 {
		return nil
	}
	if ttl <= 0 {
		ttl = f.defaultLeaseTTL
	}
	now := f.nowFn().UTC()
	leaseUntil := now.Add(ttl)

	var firstErr error
	for _, lease := range leases {
		if err := ctx.Err(); err != nil {
			return err
		}
		if lease.ID == "" || lease.Token == "" {
			if firstErr == nil {
				firstErr = anansi.ErrLeaseLost
			}
			continue
		}
		affected, err := f.execAffected(ctx, "extend", lease.ID, f.extendSQL, leaseUntil, now, f.spider, lease.ID, lease.Token)
		if err != nil {
			return err
		}
		if affected == 0 && firstErr == nil {
			firstErr = anansi.ErrLeaseLost
		}
	}
	return firstErr
}

// AckBatch permanently removes active leases matching their fencing tokens
// (Invariant 2). Missing or stale tokens return anansi.ErrLeaseLost.
func (f *MySQLFrontier) AckBatch(ctx context.Context, leases []anansi.Lease) error {
	var err error
	if ctx, err = checkClosedContext(ctx, &f.closed, anansi.ErrFrontierClosed); err != nil {
		return err
	}
	if len(leases) == 0 {
		return nil
	}

	var firstErr error
	for _, lease := range leases {
		if err := ctx.Err(); err != nil {
			return err
		}
		if lease.ID == "" || lease.Token == "" {
			if firstErr == nil {
				firstErr = anansi.ErrLeaseLost
			}
			continue
		}
		affected, err := f.execAffected(ctx, "ack", lease.ID, f.ackSQL, f.spider, lease.ID, lease.Token)
		if err != nil {
			return err
		}
		if affected == 0 && firstErr == nil {
			firstErr = anansi.ErrLeaseLost
		}
	}
	return firstErr
}

// NackBatch dispositions active leases after verifying fencing tokens
// (Invariant 2). NackDefer never increments failures (Invariant 3).
func (f *MySQLFrontier) NackBatch(ctx context.Context, decisions []anansi.NackDecision) error {
	var err error
	if ctx, err = checkClosedContext(ctx, &f.closed, anansi.ErrFrontierClosed); err != nil {
		return err
	}
	if len(decisions) == 0 {
		return nil
	}
	now := f.nowFn().UTC()

	var firstErr error
	for _, d := range decisions {
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.Lease.ID == "" || d.Lease.Token == "" {
			if firstErr == nil {
				firstErr = anansi.ErrLeaseLost
			}
			continue
		}
		readyAt := now
		if d.Delay > 0 {
			readyAt = now.Add(d.Delay)
		}

		affected, err := f.execNackDecision(ctx, d, readyAt, now)
		if err != nil {
			return err
		}
		if affected == 0 && firstErr == nil {
			firstErr = anansi.ErrLeaseLost
		}
	}
	return firstErr
}

func (f *MySQLFrontier) execNackDecision(ctx context.Context, d anansi.NackDecision, readyAt, now time.Time) (int64, error) {
	switch d.Action {
	case anansi.NackDeadLetter:
		return f.execAffected(ctx, "nack", d.Lease.ID, f.nackDeadLetterSQL, f.spider, d.Lease.ID, d.Lease.Token)
	case anansi.NackRetry:
		bk, prio, wire, hasReq, err := prepareNackRetryUpdate(d, f.policy)
		if err != nil {
			return 0, err
		}
		if hasReq {
			return f.execAffected(ctx, "nack", d.Lease.ID, f.nackRetryReqSQL, readyAt, bk, prio, wire, now, f.spider, d.Lease.ID, d.Lease.Token)
		}
		return f.execAffected(ctx, "nack", d.Lease.ID, f.nackRetrySQL, readyAt, now, f.spider, d.Lease.ID, d.Lease.Token)
	default: // anansi.NackDefer — Invariant 3: MUST NOT increment failures.
		return f.execAffected(ctx, "nack", d.Lease.ID, f.nackDeferSQL, readyAt, now, f.spider, d.Lease.ID, d.Lease.Token)
	}
}

// CooldownBucket monotonically extends the Mercator cooldown deadline for
// bucketKey. Empty bucket keys and non-future deadlines are safe no-ops.
func (f *MySQLFrontier) CooldownBucket(ctx context.Context, bucketKey string, until time.Time) error {
	var err error
	if ctx, err = checkClosedContext(ctx, &f.closed, anansi.ErrFrontierClosed); err != nil {
		return err
	}
	if bucketKey == "" {
		return nil
	}
	now := f.nowFn().UTC()
	until = until.UTC()
	if !until.After(now) {
		return nil
	}
	if _, err := f.exec.ExecContext(ctx, f.cooldownSQL, f.spider, bucketKey, until, now); err != nil {
		return fmt.Errorf("anansi/sql: mysql frontier cooldown bucket %q: %w", bucketKey, err)
	}
	return nil
}

// Stats returns point-in-time queue depth metrics for this spider.
func (f *MySQLFrontier) Stats(ctx context.Context) (anansi.FrontierStats, error) {
	var err error
	if ctx, err = checkClosedContext(ctx, &f.closed, anansi.ErrFrontierClosed); err != nil {
		return anansi.FrontierStats{}, err
	}
	now := f.nowFn().UTC()
	row, err := queryMySQLSingleRow(ctx, f.exec, f.statsSQL, now, now, f.spider)
	if err != nil {
		return anansi.FrontierStats{}, err
	}
	var st anansi.FrontierStats
	if err := row.Scan(&st.Ready, &st.InFlight, &st.Buckets); err != nil {
		return anansi.FrontierStats{}, fmt.Errorf("anansi/sql: mysql frontier stats: %w", err)
	}
	return st, nil
}

// Close marks the Frontier closed. It is idempotent and does not close the
// caller-owned MySQL executor.
func (f *MySQLFrontier) Close() error {
	f.closed.Store(true)
	return nil
}
