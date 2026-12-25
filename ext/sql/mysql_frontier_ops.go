package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func (f *MySQLFrontier) queryActiveFingerprints(ctx context.Context, tx SQLTx, fps []string) (map[string]struct{}, error) {
	var existing map[string]struct{}
	for start := 0; start < len(fps); start += DefaultMySQLMaxRowsPerChunk {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(start+DefaultMySQLMaxRowsPerChunk, len(fps))
		chunk := fps[start:end]

		b := getSQLBuilder(len(f.selectActiveFPPfx) + len(chunk)*2 + 24)
		b.WriteString(f.selectActiveFPPfx)
		for i := range chunk {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteByte('?')
		}
		b.WriteString(") LOCK IN SHARE MODE")
		query := b.String()
		putSQLBuilder(b)

		args := make([]any, 0, 1+len(chunk))
		args = append(args, f.spider)
		for _, fp := range chunk {
			args = append(args, fp)
		}

		rows, err := tx.QueryRows(ctx, query, args...)
		if err != nil {
			return nil, fmt.Errorf("anansi/sql: mysql frontier check fingerprints: %w", err)
		}
		for rows.Next() {
			var fp string
			if err := rows.Scan(&fp); err != nil {
				_ = rows.Close()
				return nil, fmt.Errorf("anansi/sql: mysql frontier scan fingerprint: %w", err)
			}
			if existing == nil {
				existing = make(map[string]struct{}, len(chunk))
			}
			existing[fp] = struct{}{}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("anansi/sql: mysql frontier fingerprint rows: %w", err)
		}
		if err := rows.Close(); err != nil {
			return nil, fmt.Errorf("anansi/sql: mysql frontier close fingerprint rows: %w", err)
		}
	}
	return existing, nil
}

func (f *MySQLFrontier) buildPushChunkQuery(chunk []preparedFrontierReq, now time.Time) (string, []any) {
	const paramsPerRow = 9
	const rowTuple = "(?,?,?,?,?,0,?,'',NULL,0,0,?,?,?)"

	b := getSQLBuilder(len(f.pushPfx) + len(chunk)*(len(rowTuple)+1))
	b.WriteString(f.pushPfx)
	args := make([]any, 0, len(chunk)*paramsPerRow)
	for i, item := range chunk {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(rowTuple)
		args = append(args,
			f.spider, item.id, item.bucketKey, item.fingerprint, item.priority,
			immediateReadyAt, item.payload, now, now,
		)
	}
	query := b.String()
	putSQLBuilder(b)
	return query, args
}

func (f *MySQLFrontier) nextPushChunkEnd(items []preparedFrontierReq, start int) int {
	const paramsPerRow = 9
	const rowTupleLen = len("(?,?,?,?,?,0,?,'',NULL,0,0,?,?,?)")
	maxRows := min(DefaultMySQLMaxRowsPerChunk, MySQLMaxBindParams/paramsPerRow)
	maxPacket := DefaultMySQLMaxPacketBytes

	end := start
	estBytes := len(f.pushPfx)
	for end < len(items) && (end-start) < maxRows {
		it := items[end]
		rowBytes := rowTupleLen + 1 + 144 + len(f.spider) + len(it.id) + len(it.bucketKey) + len(it.fingerprint) + len(it.payload)
		if end > start && estBytes+rowBytes > maxPacket {
			break
		}
		estBytes += rowBytes
		end++
	}
	return end
}

func (f *MySQLFrontier) insertPushChunks(ctx context.Context, exec SQLExecutor, items []preparedFrontierReq, now time.Time) (int, error) {
	inserted := 0
	for start := 0; start < len(items); {
		if err := ctx.Err(); err != nil {
			return inserted, err
		}
		end := f.nextPushChunkEnd(items, start)
		query, args := f.buildPushChunkQuery(items[start:end], now)
		res, err := exec.ExecContext(ctx, query, args...)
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

func (f *MySQLFrontier) insertPushChunksWithRetry(ctx context.Context, items []preparedFrontierReq, now time.Time) (int, error) {
	inserted := 0
	for start := 0; start < len(items); {
		if err := ctx.Err(); err != nil {
			return inserted, err
		}
		end := f.nextPushChunkEnd(items, start)
		query, args := f.buildPushChunkQuery(items[start:end], now)
		var chunkAffected int64
		if err := retryDefaultMySQLDeadlock(ctx, func() error {
			res, execErr := f.exec.ExecContext(ctx, query, args...)
			if execErr != nil {
				return fmt.Errorf("anansi/sql: mysql frontier push: %w", execErr)
			}
			n, raErr := res.RowsAffected()
			if raErr != nil {
				return fmt.Errorf("anansi/sql: mysql frontier push rows affected: %w", raErr)
			}
			chunkAffected = n
			return nil
		}); err != nil {
			return inserted, err
		}
		inserted += int(chunkAffected)
		start = end
	}
	return inserted, nil
}

func (f *MySQLFrontier) execAffected(ctx context.Context, op, reqID, query string, args ...any) (int64, error) {
	var affected int64
	err := retryDefaultMySQLDeadlock(ctx, func() error {
		res, execErr := f.exec.ExecContext(ctx, query, args...)
		if execErr != nil {
			return fmt.Errorf("anansi/sql: mysql frontier %s %q: %w", op, reqID, execErr)
		}
		n, raErr := res.RowsAffected()
		if raErr != nil {
			return fmt.Errorf("anansi/sql: mysql frontier %s rows affected %q: %w", op, reqID, raErr)
		}
		affected = n
		return nil
	})
	return affected, err
}

func (f *MySQLFrontier) hasActiveLease(ctx context.Context, reqID, token string) (bool, error) {
	row, err := queryMySQLSingleRow(ctx, f.exec, f.extendCheckSQL, f.spider, reqID, token)
	if err != nil {
		return false, err
	}
	var marker int
	if err := row.Scan(&marker); err != nil {
		if errors.Is(err, stdsql.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("anansi/sql: mysql frontier extend verify %q: %w", reqID, err)
	}
	return true, nil
}

func (f *MySQLFrontier) loadStoredRequestURL(ctx context.Context, reqID, token string) (string, bool) {
	row, err := queryMySQLSingleRow(ctx, f.exec, f.loadPayloadSQL, f.spider, reqID, token)
	if err != nil {
		return "", false
	}
	var payload []byte
	if err := row.Scan(&payload); err != nil {
		return "", false
	}
	return extractRequestURLFromWire(payload)
}

// ExtendBatch extends lease deadlines monotonically for active leases matching
// their fencing tokens (Invariant 2). Missing or stale tokens return
// anansi.ErrLeaseLost.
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
	leaseUntil := ceilToMicrosecond(now.Add(ttl))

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
		affected, err := f.execAffected(ctx, "extend", lease.ID, f.extendSQL, leaseUntil, leaseUntil, now, f.spider, lease.ID, lease.Token)
		if err != nil {
			return err
		}
		if affected == 0 {
			// With default MySQL clientFoundRows=false, RowsAffected() is 0 when
			// lease_until and updated_at are unchanged. Verify lease existence
			// before reporting ErrLeaseLost.
			active, checkErr := f.hasActiveLease(ctx, lease.ID, lease.Token)
			if checkErr != nil {
				return checkErr
			}
			if !active && firstErr == nil {
				firstErr = anansi.ErrLeaseLost
			}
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
		readyAt := resolveNackReadyAt(now, d.Delay)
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
		bk, fp, prio, wire, hasReq, err := prepareNackRetryUpdate(d, f.policy, func() (string, bool) {
			return f.loadStoredRequestURL(ctx, d.Lease.ID, d.Lease.Token)
		})
		if err != nil {
			return 0, err
		}
		if hasReq {
			return f.execAffected(ctx, "nack", d.Lease.ID, f.nackRetryReqSQL, readyAt, bk, fp, prio, wire, now, f.spider, d.Lease.ID, d.Lease.Token)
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
	until = ceilToMicrosecond(until)
	if err := retryDefaultMySQLDeadlock(ctx, func() error {
		_, execErr := f.exec.ExecContext(ctx, f.cooldownSQL, f.spider, bucketKey, until, now, until, now, until)
		return execErr
	}); err != nil {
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
	row, err := queryMySQLSingleRow(ctx, f.exec, f.statsSQL, now, now, now, f.spider)
	if err != nil {
		return anansi.FrontierStats{}, err
	}
	var st anansi.FrontierStats
	if err := row.Scan(&st.Ready, &st.InFlight, &st.Buckets); err != nil {
		return anansi.FrontierStats{}, fmt.Errorf("anansi/sql: mysql frontier stats: %w", err)
	}
	return st, nil
}
