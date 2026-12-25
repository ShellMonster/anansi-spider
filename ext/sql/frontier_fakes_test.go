package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type frontierReqKey struct {
	spider string
	reqID  string
}

type frontierBucketKey struct {
	spider    string
	bucketKey string
}

type memFrontierRow struct {
	spider     string
	reqID      string
	bucketKey  string
	priority   int64
	seq        int64
	state      int16
	readyAt    time.Time
	leaseToken string
	leaseUntil *time.Time
	deliveries int
	failures   int
	payload    []byte
	createdAt  time.Time
	updatedAt  time.Time
}

func (r memFrontierRow) clone() memFrontierRow {
	cp := r
	if r.leaseUntil != nil {
		t := *r.leaseUntil
		cp.leaseUntil = &t
	}
	if r.payload != nil {
		cp.payload = append([]byte(nil), r.payload...)
	}
	return cp
}

type memFrontierBucket struct {
	cooldownUntil time.Time
	updatedAt     time.Time
}

// memFrontierDB is a thread-safe, transactional, row-locking in-memory SQL
// simulator backing unit tests for both PostgresFrontier and MySQLFrontier.
type memFrontierDB struct {
	mu      sync.Mutex
	nextSeq int64
	nextTx  int64
	rows    map[frontierReqKey]*memFrontierRow
	buckets map[frontierBucketKey]memFrontierBucket
	locks   map[frontierReqKey]int64 // locked by txID for FOR UPDATE SKIP LOCKED
	closed  bool

	onSelectLocked func(txID int64, pickedIDs []string)
}

func newMemFrontierDB() *memFrontierDB {
	return &memFrontierDB{
		rows:    make(map[frontierReqKey]*memFrontierRow),
		buckets: make(map[frontierBucketKey]memFrontierBucket),
		locks:   make(map[frontierReqKey]int64),
	}
}

func (db *memFrontierDB) insertIgnore(spider, reqID, bucketKey string, priority int64, now time.Time, payload []byte) int64 {
	k := frontierReqKey{spider: spider, reqID: reqID}
	if _, exists := db.rows[k]; exists {
		return 0
	}
	db.nextSeq++
	db.rows[k] = &memFrontierRow{
		spider:    spider,
		reqID:     reqID,
		bucketKey: bucketKey,
		priority:  priority,
		seq:       db.nextSeq,
		state:     frontierStateReady,
		readyAt:   now.UTC(),
		payload:   append([]byte(nil), payload...),
		createdAt: now.UTC(),
		updatedAt: now.UTC(),
	}
	return 1
}

func (db *memFrontierDB) selectForUpdateSkipLocked(txID int64, spider string, now time.Time, limit int) []memFrontierRow {
	db.mu.Lock()
	now = now.UTC()
	var candidates []memFrontierRow
	for k, r := range db.rows {
		if r.spider != spider {
			continue
		}
		if owner, locked := db.locks[k]; locked && owner != txID {
			continue
		}
		eligible := (r.state == frontierStateReady && !r.readyAt.After(now)) ||
			(r.state == frontierStateInFlight && r.leaseUntil != nil && !r.leaseUntil.After(now))
		if !eligible {
			continue
		}
		if b, ok := db.buckets[frontierBucketKey{spider: spider, bucketKey: r.bucketKey}]; ok && b.cooldownUntil.After(now) {
			continue
		}
		candidates = append(candidates, r.clone())
	}
	slices.SortFunc(candidates, func(a, b memFrontierRow) int {
		if a.priority != b.priority {
			if a.priority < b.priority {
				return -1
			}
			return 1
		}
		if !a.readyAt.Equal(b.readyAt) {
			if a.readyAt.Before(b.readyAt) {
				return -1
			}
			return 1
		}
		if a.seq < b.seq {
			return -1
		}
		if a.seq > b.seq {
			return 1
		}
		return 0
	})
	if len(candidates) > limit {
		candidates = candidates[:limit]
	}
	pickedIDs := make([]string, len(candidates))
	for i, c := range candidates {
		db.locks[frontierReqKey{spider: spider, reqID: c.reqID}] = txID
		pickedIDs[i] = c.reqID
	}
	hook := db.onSelectLocked
	db.mu.Unlock()

	if hook != nil {
		hook(txID, pickedIDs)
	}
	return candidates
}

type pendingClaim struct {
	spider     string
	reqID      string
	token      string
	leaseUntil time.Time
	now        time.Time
}

func (db *memFrontierDB) commitTx(txID int64, claims []pendingClaim) {
	db.mu.Lock()
	defer db.mu.Unlock()
	for _, c := range claims {
		k := frontierReqKey{spider: c.spider, reqID: c.reqID}
		r, ok := db.rows[k]
		if !ok {
			continue
		}
		if r.state == frontierStateInFlight {
			r.failures++
		}
		r.state = frontierStateInFlight
		r.leaseToken = c.token
		lu := c.leaseUntil.UTC()
		r.leaseUntil = &lu
		r.deliveries++
		r.updatedAt = c.now.UTC()
	}
	for k, owner := range db.locks {
		if owner == txID {
			delete(db.locks, k)
		}
	}
}

func (db *memFrontierDB) rollbackTx(txID int64) {
	db.mu.Lock()
	defer db.mu.Unlock()
	for k, owner := range db.locks {
		if owner == txID {
			delete(db.locks, k)
		}
	}
}

func (db *memFrontierDB) extend(spider, reqID, token string, leaseUntil, now time.Time) int64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	r, ok := db.rows[frontierReqKey{spider: spider, reqID: reqID}]
	if !ok || r.state != frontierStateInFlight || r.leaseToken != token {
		return 0
	}
	lu := leaseUntil.UTC()
	r.leaseUntil = &lu
	r.updatedAt = now.UTC()
	return 1
}

func (db *memFrontierDB) deleteFenced(spider, reqID, token string) int64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	k := frontierReqKey{spider: spider, reqID: reqID}
	r, ok := db.rows[k]
	if !ok || r.state != frontierStateInFlight || r.leaseToken != token {
		return 0
	}
	delete(db.rows, k)
	return 1
}

func (db *memFrontierDB) nackDefer(spider, reqID, token string, readyAt, now time.Time) int64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	r, ok := db.rows[frontierReqKey{spider: spider, reqID: reqID}]
	if !ok || r.state != frontierStateInFlight || r.leaseToken != token {
		return 0
	}
	r.state = frontierStateReady
	r.readyAt = readyAt.UTC()
	r.leaseToken = ""
	r.leaseUntil = nil
	r.updatedAt = now.UTC()
	return 1
}

func (db *memFrontierDB) nackRetry(spider, reqID, token string, readyAt, now time.Time, hasReq bool, bucketKey string, priority int64, payload []byte) int64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	r, ok := db.rows[frontierReqKey{spider: spider, reqID: reqID}]
	if !ok || r.state != frontierStateInFlight || r.leaseToken != token {
		return 0
	}
	r.state = frontierStateReady
	r.readyAt = readyAt.UTC()
	r.failures++
	r.leaseToken = ""
	r.leaseUntil = nil
	if hasReq {
		r.bucketKey = bucketKey
		r.priority = priority
		r.payload = append([]byte(nil), payload...)
	}
	r.updatedAt = now.UTC()
	return 1
}

func (db *memFrontierDB) cooldownBucket(spider, bucketKey string, until, now time.Time) {
	db.mu.Lock()
	defer db.mu.Unlock()
	k := frontierBucketKey{spider: spider, bucketKey: bucketKey}
	cur, ok := db.buckets[k]
	if !ok {
		db.buckets[k] = memFrontierBucket{cooldownUntil: until.UTC(), updatedAt: now.UTC()}
		return
	}
	if until.After(cur.cooldownUntil) {
		cur.cooldownUntil = until.UTC()
		cur.updatedAt = now.UTC()
	}
	db.buckets[k] = cur
}

func (db *memFrontierDB) stats(spider string, now time.Time) (ready, inflight, buckets int64) {
	db.mu.Lock()
	defer db.mu.Unlock()
	now = now.UTC()
	seen := make(map[string]struct{})
	for _, r := range db.rows {
		if r.spider != spider {
			continue
		}
		seen[r.bucketKey] = struct{}{}
		if r.state == frontierStateInFlight && r.leaseUntil != nil && r.leaseUntil.After(now) {
			inflight++
		} else {
			ready++
		}
	}
	return ready, inflight, int64(len(seen))
}

// --- Stateful PostgreSQL Frontier Executor ---

type statefulPGFrontierExec struct {
	db *memFrontierDB
}

func (e *statefulPGFrontierExec) Exec(_ context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	switch {
	case strings.Contains(query, `ON CONFLICT ("spider", "req_id") DO NOTHING`):
		spider := args[0].(string)
		now := args[1].(time.Time)
		ids := args[2].([]string)
		buckets := args[3].([]string)
		prios := args[4].([]int64)
		payloads := args[5].([][]byte)
		e.db.mu.Lock()
		var inserted int64
		for i := range ids {
			inserted += e.db.insertIgnore(spider, ids[i], buckets[i], prios[i], now, payloads[i])
		}
		e.db.mu.Unlock()
		return pgconn.NewCommandTag(fmt.Sprintf("INSERT 0 %d", inserted)), nil

	case strings.Contains(query, `ON CONFLICT ("spider", "bucket_key") DO UPDATE`):
		e.db.cooldownBucket(args[0].(string), args[1].(string), args[2].(time.Time), args[3].(time.Time))
		return pgconn.NewCommandTag("INSERT 0 1"), nil

	case strings.HasPrefix(query, "DELETE FROM "):
		n := e.db.deleteFenced(args[0].(string), args[1].(string), args[2].(string))
		return pgconn.NewCommandTag(fmt.Sprintf("DELETE %d", n)), nil

	case strings.Contains(query, `SET "lease_until" = $1`):
		n := e.db.extend(args[2].(string), args[3].(string), args[4].(string), args[0].(time.Time), args[1].(time.Time))
		return pgconn.NewCommandTag(fmt.Sprintf("UPDATE %d", n)), nil

	case strings.Contains(query, `"bucket_key" = $2, "priority" = $3`):
		n := e.db.nackRetry(
			args[5].(string), args[6].(string), args[7].(string),
			args[0].(time.Time), args[4].(time.Time),
			true, args[1].(string), args[2].(int64), args[3].([]byte),
		)
		return pgconn.NewCommandTag(fmt.Sprintf("UPDATE %d", n)), nil

	case strings.Contains(query, `"failures" = "failures" + 1`):
		n := e.db.nackRetry(
			args[2].(string), args[3].(string), args[4].(string),
			args[0].(time.Time), args[1].(time.Time),
			false, "", 0, nil,
		)
		return pgconn.NewCommandTag(fmt.Sprintf("UPDATE %d", n)), nil

	case strings.Contains(query, `SET "state" = 0, "ready_at" = $1`):
		n := e.db.nackDefer(args[2].(string), args[3].(string), args[4].(string), args[0].(time.Time), args[1].(time.Time))
		return pgconn.NewCommandTag(fmt.Sprintf("UPDATE %d", n)), nil

	default:
		return pgconn.CommandTag{}, fmt.Errorf("unexpected PG frontier Exec SQL: %s", query)
	}
}

func (e *statefulPGFrontierExec) Query(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
	return nil, errors.New("PG frontier Query must run inside transaction")
}

func (e *statefulPGFrontierExec) QueryRow(_ context.Context, query string, args ...any) pgx.Row {
	if strings.Contains(query, `COUNT(DISTINCT "bucket_key")`) {
		r, inf, b := e.db.stats(args[0].(string), args[1].(time.Time))
		return &fakePGRow{vals: []any{r, inf, b}}
	}
	return &fakePGRow{err: fmt.Errorf("unexpected PG frontier QueryRow SQL: %s", query)}
}

func (e *statefulPGFrontierExec) Begin(_ context.Context) (pgx.Tx, error) {
	e.db.mu.Lock()
	e.db.nextTx++
	id := e.db.nextTx
	e.db.mu.Unlock()
	return &statefulPGFrontierTx{db: e.db, txID: id}, nil
}

func (e *statefulPGFrontierExec) Close() {
	e.db.mu.Lock()
	e.db.closed = true
	e.db.mu.Unlock()
}

type statefulPGFrontierTx struct {
	db     *memFrontierDB
	txID   int64
	claims []pendingClaim
}

func (t *statefulPGFrontierTx) Begin(context.Context) (pgx.Tx, error) { return nil, errors.New("nested tx") }
func (t *statefulPGFrontierTx) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, errors.New("not implemented")
}
func (t *statefulPGFrontierTx) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults { return nil }
func (t *statefulPGFrontierTx) LargeObjects() pgx.LargeObjects                         { return pgx.LargeObjects{} }
func (t *statefulPGFrontierTx) Prepare(context.Context, string, string) (*pgconn.StatementDescription, error) {
	return nil, errors.New("not implemented")
}
func (t *statefulPGFrontierTx) Conn() *pgx.Conn                                { return nil }
func (t *statefulPGFrontierTx) QueryRow(context.Context, string, ...any) pgx.Row { return &fakePGRow{err: pgx.ErrNoRows} }

func (t *statefulPGFrontierTx) Query(_ context.Context, query string, args ...any) (pgx.Rows, error) {
	if !strings.Contains(query, "FOR UPDATE SKIP LOCKED") {
		return nil, fmt.Errorf("PG PopBatch SELECT missing FOR UPDATE SKIP LOCKED: %s", query)
	}
	picked := t.db.selectForUpdateSkipLocked(t.txID, args[0].(string), args[1].(time.Time), args[2].(int))
	rows := make([][]any, len(picked))
	for i, r := range picked {
		rows[i] = []any{r.reqID, r.bucketKey, r.state, r.deliveries, r.failures, r.payload}
	}
	return &fakePGRows{rows: rows}, nil
}

func (t *statefulPGFrontierTx) Exec(_ context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	if !strings.Contains(query, `SET "state" = 1`) {
		return pgconn.CommandTag{}, fmt.Errorf("unexpected PG tx Exec SQL: %s", query)
	}
	leaseUntil := args[0].(time.Time)
	now := args[1].(time.Time)
	reqIDs := args[2].([]string)
	tokens := args[3].([]string)
	spider := args[4].(string)
	for i := range reqIDs {
		t.claims = append(t.claims, pendingClaim{
			spider: spider, reqID: reqIDs[i], token: tokens[i], leaseUntil: leaseUntil, now: now,
		})
	}
	return pgconn.NewCommandTag(fmt.Sprintf("UPDATE %d", len(reqIDs))), nil
}

func (t *statefulPGFrontierTx) Commit(_ context.Context) error {
	t.db.commitTx(t.txID, t.claims)
	return nil
}

func (t *statefulPGFrontierTx) Rollback(_ context.Context) error {
	t.db.rollbackTx(t.txID)
	return nil
}

// --- Stateful MySQL Frontier Executor ---

type statefulMySQLFrontierExec struct {
	db *memFrontierDB
}

func (e *statefulMySQLFrontierExec) ExecContext(_ context.Context, query string, args ...any) (stdsql.Result, error) {
	switch {
	case strings.HasPrefix(query, "INSERT IGNORE INTO "):
		const paramsPerRow = 8
		if len(args)%paramsPerRow != 0 {
			return nil, fmt.Errorf("unexpected MySQL push args len %d", len(args))
		}
		e.db.mu.Lock()
		var inserted int64
		for i := 0; i < len(args); i += paramsPerRow {
			inserted += e.db.insertIgnore(
				args[i].(string), args[i+1].(string), args[i+2].(string),
				args[i+3].(int64), args[i+4].(time.Time), args[i+5].([]byte),
			)
		}
		e.db.mu.Unlock()
		return fakeSQLResult{affected: inserted}, nil

	case strings.Contains(query, "AS incoming ON DUPLICATE KEY UPDATE"):
		e.db.cooldownBucket(args[0].(string), args[1].(string), args[2].(time.Time), args[3].(time.Time))
		return fakeSQLResult{affected: 1}, nil

	case strings.HasPrefix(query, "DELETE FROM "):
		n := e.db.deleteFenced(args[0].(string), args[1].(string), args[2].(string))
		return fakeSQLResult{affected: n}, nil

	case strings.Contains(query, "SET `lease_until` = ?"):
		n := e.db.extend(args[2].(string), args[3].(string), args[4].(string), args[0].(time.Time), args[1].(time.Time))
		return fakeSQLResult{affected: n}, nil

	case strings.Contains(query, "`bucket_key` = ?, `priority` = ?"):
		n := e.db.nackRetry(
			args[5].(string), args[6].(string), args[7].(string),
			args[0].(time.Time), args[4].(time.Time),
			true, args[1].(string), args[2].(int64), args[3].([]byte),
		)
		return fakeSQLResult{affected: n}, nil

	case strings.Contains(query, "`failures` = `failures` + 1"):
		n := e.db.nackRetry(
			args[2].(string), args[3].(string), args[4].(string),
			args[0].(time.Time), args[1].(time.Time),
			false, "", 0, nil,
		)
		return fakeSQLResult{affected: n}, nil

	case strings.Contains(query, "SET `state` = 0, `ready_at` = ?"):
		n := e.db.nackDefer(args[2].(string), args[3].(string), args[4].(string), args[0].(time.Time), args[1].(time.Time))
		return fakeSQLResult{affected: n}, nil

	default:
		return nil, fmt.Errorf("unexpected MySQL frontier Exec SQL: %s", query)
	}
}

func (e *statefulMySQLFrontierExec) QuerySingleRow(_ context.Context, query string, args ...any) SQLRow {
	if strings.Contains(query, "COUNT(DISTINCT `bucket_key`)") {
		r, inf, b := e.db.stats(args[2].(string), args[0].(time.Time))
		return &fakeSQLRow{vals: []any{r, inf, b}}
	}
	return &fakeSQLRow{err: fmt.Errorf("unexpected MySQL frontier QuerySingleRow SQL: %s", query)}
}

func (e *statefulMySQLFrontierExec) BeginSQLTx(_ context.Context) (SQLTx, error) {
	e.db.mu.Lock()
	e.db.nextTx++
	id := e.db.nextTx
	e.db.mu.Unlock()
	return &statefulMySQLFrontierTx{db: e.db, txID: id}, nil
}

func (e *statefulMySQLFrontierExec) Close() error {
	e.db.mu.Lock()
	e.db.closed = true
	e.db.mu.Unlock()
	return nil
}

type statefulMySQLFrontierTx struct {
	db     *memFrontierDB
	txID   int64
	claims []pendingClaim
}

func (t *statefulMySQLFrontierTx) QueryRows(_ context.Context, query string, args ...any) (SQLRows, error) {
	if !strings.Contains(query, "FOR UPDATE SKIP LOCKED") {
		return nil, fmt.Errorf("MySQL PopBatch SELECT missing FOR UPDATE SKIP LOCKED: %s", query)
	}
	picked := t.db.selectForUpdateSkipLocked(t.txID, args[0].(string), args[1].(time.Time), args[4].(int))
	rows := make([][]any, len(picked))
	for i, r := range picked {
		rows[i] = []any{r.reqID, r.bucketKey, r.state, r.deliveries, r.failures, r.payload}
	}
	return &fakeSQLRows{rows: rows}, nil
}

func (t *statefulMySQLFrontierTx) QuerySingleRow(context.Context, string, ...any) SQLRow {
	return &fakeSQLRow{err: stdsql.ErrNoRows}
}

func (t *statefulMySQLFrontierTx) ExecContext(_ context.Context, query string, args ...any) (stdsql.Result, error) {
	if !strings.Contains(query, "`state` = 1") {
		return nil, fmt.Errorf("unexpected MySQL tx Exec SQL: %s", query)
	}
	t.claims = append(t.claims, pendingClaim{
		token:      args[0].(string),
		leaseUntil: args[1].(time.Time),
		now:        args[2].(time.Time),
		spider:     args[3].(string),
		reqID:      args[4].(string),
	})
	return fakeSQLResult{affected: 1}, nil
}

func (t *statefulMySQLFrontierTx) Commit() error {
	t.db.commitTx(t.txID, t.claims)
	return nil
}

func (t *statefulMySQLFrontierTx) Rollback() error {
	t.db.rollbackTx(t.txID)
	return nil
}
