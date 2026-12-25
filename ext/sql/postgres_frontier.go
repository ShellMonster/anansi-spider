package sql

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// PostgresFrontier implements anansi.Frontier and anansi.CountingFrontier
// backed by PostgreSQL using transactional FOR UPDATE SKIP LOCKED claims,
// atomic lease fencing tokens (Invariant 2), failure-budget-preserving
// deferrals (Invariant 3), and per-bucket Mercator cooldowns.
type PostgresFrontier struct {
	exec            PGQueryExecutor
	txBeginner      PGTxBeginner
	spider          string
	policy          anansi.PolicyProvider
	nowFn           func() time.Time
	defaultLeaseTTL time.Duration
	closed          atomic.Bool

	postgresFrontierQueries
}

var (
	_ anansi.Frontier         = (*PostgresFrontier)(nil)
	_ anansi.CountingFrontier = (*PostgresFrontier)(nil)
)

// NewPostgresFrontier creates a PostgreSQL-backed Mercator Frontier scoped to
// spider. It does not take ownership of exec.
func NewPostgresFrontier(exec PGQueryExecutor, spider string, opts ...FrontierOption) (*PostgresFrontier, error) {
	if exec == nil {
		return nil, fmt.Errorf("anansi/sql: nil PostgreSQL query executor")
	}
	beginner, ok := exec.(PGTxBeginner)
	if !ok {
		return nil, fmt.Errorf("anansi/sql: postgres frontier executor does not support transactions")
	}
	cfg, err := resolveFrontierConfig(DialectPostgres, spider, opts...)
	if err != nil {
		return nil, err
	}

	return &PostgresFrontier{
		exec:                    exec,
		txBeginner:              beginner,
		spider:                  cfg.spider,
		policy:                  cfg.policy,
		nowFn:                   cfg.nowFn,
		defaultLeaseTTL:         cfg.defaultLeaseTTL,
		postgresFrontierQueries: newPostgresFrontierQueries(cfg.quotedRequests, cfg.quotedBuckets),
	}, nil
}

// PushBatch enqueues a batch of requests, silently ignoring duplicate (spider, req_id) rows.
func (f *PostgresFrontier) PushBatch(ctx context.Context, reqs []*anansi.Request) error {
	_, err := f.PushBatchWithCount(ctx, reqs)
	return err
}

// PushBatchWithCount implements anansi.CountingFrontier, returning the exact
// count of newly inserted rows.
func (f *PostgresFrontier) PushBatchWithCount(ctx context.Context, reqs []*anansi.Request) (int, error) {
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
	inserted := 0
	for start := 0; start < len(prepared); start += DefaultPostgresMaxRowsPerChunk {
		if err := ctx.Err(); err != nil {
			return inserted, err
		}
		end := min(start+DefaultPostgresMaxRowsPerChunk, len(prepared))
		chunk := prepared[start:end]
		n := len(chunk)

		ids := make([]string, n)
		buckets := make([]string, n)
		fps := make([]string, n)
		prios := make([]int64, n)
		payloads := make([][]byte, n)
		for i, item := range chunk {
			ids[i] = item.id
			buckets[i] = item.bucketKey
			fps[i] = item.fingerprint
			prios[i] = item.priority
			payloads[i] = item.payload
		}

		tag, err := f.exec.Exec(ctx, f.pushSQL, f.spider, immediateReadyAt, now, ids, buckets, fps, prios, payloads)
		if err != nil {
			return inserted, fmt.Errorf("anansi/sql: postgres frontier push: %w", err)
		}
		inserted += int(tag.RowsAffected())
	}
	return inserted, nil
}

// PopBatch atomically claims up to params.Limit eligible ready or lease-expired
// requests outside cooled buckets inside a FOR UPDATE SKIP LOCKED transaction.
func (f *PostgresFrontier) PopBatch(ctx context.Context, params anansi.PopParams) ([]anansi.Lease, error) {
	var err error
	if ctx, err = checkClosedContext(ctx, &f.closed, anansi.ErrFrontierClosed); err != nil {
		return nil, err
	}
	if params.Limit <= 0 {
		return nil, nil
	}

	now, leaseUntil := resolvePopTiming(params, f.nowFn, f.defaultLeaseTTL)

	tx, err := f.txBeginner.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("anansi/sql: postgres frontier begin pop tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()

	rows, err := tx.Query(ctx, f.popSelectSQL, f.spider, now, params.Limit)
	if err != nil {
		return nil, fmt.Errorf("anansi/sql: postgres frontier select pop: %w", err)
	}
	var picked []pickedFrontierRow
	for rows.Next() {
		row, err := scanPickedFrontierRow(rows.Scan)
		if err != nil {
			rows.Close()
			return nil, fmt.Errorf("anansi/sql: postgres frontier scan pop row: %w", err)
		}
		picked = append(picked, row)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("anansi/sql: postgres frontier pop rows: %w", err)
	}
	rows.Close()

	if len(picked) == 0 {
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("anansi/sql: postgres frontier commit empty pop tx: %w", err)
		}
		committed = true
		return nil, nil
	}

	reqIDs := make([]string, len(picked))
	tokens := make([]string, len(picked))
	leases := make([]anansi.Lease, len(picked))
	for i, row := range picked {
		token := uuid.NewV7().String()
		lease, err := decodePickedFrontierLease(row, token)
		if err != nil {
			return nil, err
		}
		reqIDs[i] = row.reqID
		tokens[i] = token
		leases[i] = lease
	}

	if _, err := tx.Exec(ctx, f.popUpdateSQL, leaseUntil, now, reqIDs, tokens, f.spider); err != nil {
		return nil, fmt.Errorf("anansi/sql: postgres frontier claim update: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("anansi/sql: postgres frontier commit pop tx: %w", err)
	}
	committed = true
	return leases, nil
}

// ExtendBatch extends lease deadlines for active leases matching their fencing
// tokens (Invariant 2). Missing or stale tokens return anansi.ErrLeaseLost.
func (f *PostgresFrontier) ExtendBatch(ctx context.Context, leases []anansi.Lease, ttl time.Duration) error {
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
		tag, err := f.exec.Exec(ctx, f.extendSQL, leaseUntil, now, f.spider, lease.ID, lease.Token)
		if err != nil {
			return fmt.Errorf("anansi/sql: postgres frontier extend %q: %w", lease.ID, err)
		}
		if tag.RowsAffected() == 0 && firstErr == nil {
			firstErr = anansi.ErrLeaseLost
		}
	}
	return firstErr
}

// AckBatch permanently removes active leases matching their fencing tokens
// (Invariant 2). Missing or stale tokens return anansi.ErrLeaseLost.
func (f *PostgresFrontier) AckBatch(ctx context.Context, leases []anansi.Lease) error {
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
		tag, err := f.exec.Exec(ctx, f.ackSQL, f.spider, lease.ID, lease.Token)
		if err != nil {
			return fmt.Errorf("anansi/sql: postgres frontier ack %q: %w", lease.ID, err)
		}
		if tag.RowsAffected() == 0 && firstErr == nil {
			firstErr = anansi.ErrLeaseLost
		}
	}
	return firstErr
}

// NackBatch dispositions active leases after verifying fencing tokens
// (Invariant 2). NackDefer never increments failures (Invariant 3).
func (f *PostgresFrontier) NackBatch(ctx context.Context, decisions []anansi.NackDecision) error {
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

		var affected int64
		switch d.Action {
		case anansi.NackDeadLetter:
			tag, err := f.exec.Exec(ctx, f.nackDeadLetterSQL, f.spider, d.Lease.ID, d.Lease.Token)
			if err != nil {
				return fmt.Errorf("anansi/sql: postgres frontier nack deadletter %q: %w", d.Lease.ID, err)
			}
			affected = tag.RowsAffected()
		case anansi.NackRetry:
			bk, fp, prio, wire, hasReq, err := prepareNackRetryUpdate(d, f.policy, func() (string, bool) {
				return f.loadStoredRequestURL(ctx, d.Lease.ID, d.Lease.Token)
			})
			if err != nil {
				return err
			}
			if hasReq {
				tag, err := f.exec.Exec(ctx, f.nackRetryReqSQL, readyAt, bk, fp, prio, wire, now, f.spider, d.Lease.ID, d.Lease.Token)
				if err != nil {
					return fmt.Errorf("anansi/sql: postgres frontier nack retry %q: %w", d.Lease.ID, err)
				}
				affected = tag.RowsAffected()
			} else {
				tag, err := f.exec.Exec(ctx, f.nackRetrySQL, readyAt, now, f.spider, d.Lease.ID, d.Lease.Token)
				if err != nil {
					return fmt.Errorf("anansi/sql: postgres frontier nack retry %q: %w", d.Lease.ID, err)
				}
				affected = tag.RowsAffected()
			}
		default: // anansi.NackDefer — Invariant 3: MUST NOT increment failures.
			tag, err := f.exec.Exec(ctx, f.nackDeferSQL, readyAt, now, f.spider, d.Lease.ID, d.Lease.Token)
			if err != nil {
				return fmt.Errorf("anansi/sql: postgres frontier nack defer %q: %w", d.Lease.ID, err)
			}
			affected = tag.RowsAffected()
		}
		if affected == 0 && firstErr == nil {
			firstErr = anansi.ErrLeaseLost
		}
	}
	return firstErr
}

func (f *PostgresFrontier) loadStoredRequestURL(ctx context.Context, reqID, token string) (string, bool) {
	var payload []byte
	if err := f.exec.QueryRow(ctx, f.loadPayloadSQL, f.spider, reqID, token).Scan(&payload); err != nil {
		return "", false
	}
	return extractRequestURLFromWire(payload)
}

// CooldownBucket monotonically extends the Mercator cooldown deadline for
// bucketKey. Empty bucket keys and non-future deadlines are safe no-ops.
func (f *PostgresFrontier) CooldownBucket(ctx context.Context, bucketKey string, until time.Time) error {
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
	if _, err := f.exec.Exec(ctx, f.cooldownSQL, f.spider, bucketKey, until, now); err != nil {
		return fmt.Errorf("anansi/sql: postgres frontier cooldown bucket %q: %w", bucketKey, err)
	}
	return nil
}

// Stats returns point-in-time queue depth metrics for this spider.
func (f *PostgresFrontier) Stats(ctx context.Context) (anansi.FrontierStats, error) {
	var err error
	if ctx, err = checkClosedContext(ctx, &f.closed, anansi.ErrFrontierClosed); err != nil {
		return anansi.FrontierStats{}, err
	}
	now := f.nowFn().UTC()
	var st anansi.FrontierStats
	if err := f.exec.QueryRow(ctx, f.statsSQL, f.spider, now).Scan(&st.Ready, &st.InFlight, &st.Buckets); err != nil {
		return anansi.FrontierStats{}, fmt.Errorf("anansi/sql: postgres frontier stats: %w", err)
	}
	return st, nil
}

// Close marks the Frontier closed. It is idempotent and does not close the
// caller-owned PostgreSQL executor.
func (f *PostgresFrontier) Close() error {
	f.closed.Store(true)
	return nil
}
