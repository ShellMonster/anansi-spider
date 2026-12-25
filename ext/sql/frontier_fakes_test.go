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
	spider      string
	reqID       string
	bucketKey   string
	fingerprint string
	priority    int64
	seq         int64
	state       int16
	readyAt     time.Time
	leaseToken  string
	leaseUntil  *time.Time
	deliveries  int
	failures    int
	payload     []byte
	createdAt   time.Time
	updatedAt   time.Time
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
// All persisted timestamps are truncated to microseconds to match PostgreSQL
// TIMESTAMPTZ and MySQL DATETIME(6).
type memFrontierDB struct {
	mu      sync.Mutex
	nextSeq int64
	nextTx  int64
	rows    map[frontierReqKey]*memFrontierRow
	buckets map[frontierBucketKey]memFrontierBucket
	locks   map[frontierReqKey]int64 // locked by txID for FOR UPDATE SKIP LOCKED
	closed  bool

	lastPushIDs    []string
	extendChecks   int
	onSelectLocked func(txID int64, pickedIDs []string)
}

func newMemFrontierDB() *memFrontierDB {
	return &memFrontierDB{
		rows:    make(map[frontierReqKey]*memFrontierRow),
		buckets: make(map[frontierBucketKey]memFrontierBucket),
		locks:   make(map[frontierReqKey]int64),
	}
}

func (db *memFrontierDB) hasFingerprintLocked(spider, fp string) bool {
	if fp == "" {
		return false
	}
	for _, r := range db.rows {
		if r.spider == spider && r.fingerprint == fp {
			return true
		}
	}
	return false
}

func (db *memFrontierDB) insertIgnoreLocked(
	spider, reqID, bucketKey, fingerprint string,
	priority int64,
	readyAt, now time.Time,
	payload []byte,
	checkFP bool,
) int64 {
	k := frontierReqKey{spider: spider, reqID: reqID}
	if _, exists := db.rows[k]; exists {
		return 0
	}
	if checkFP && db.hasFingerprintLocked(spider, fingerprint) {
		return 0
	}
	db.nextSeq++
	nowMicro := sqlMicroTime(now)
	db.rows[k] = &memFrontierRow{
		spider:      spider,
		reqID:       reqID,
		bucketKey:   bucketKey,
		fingerprint: fingerprint,
		priority:    priority,
		seq:         db.nextSeq,
		state:       frontierStateReady,
		readyAt:     sqlMicroTime(readyAt),
		payload:     append([]byte(nil), payload...),
		createdAt:   nowMicro,
		updatedAt:   nowMicro,
	}
	return 1
}

func (db *memFrontierDB) activeFingerprints(spider string, fps []string) []string {
	db.mu.Lock()
	defer db.mu.Unlock()
	wanted := make(map[string]struct{}, len(fps))
	for _, fp := range fps {
		wanted[fp] = struct{}{}
	}
	seen := make(map[string]struct{})
	var out []string
	for _, r := range db.rows {
		if r.spider != spider || r.fingerprint == "" {
			continue
		}
		if _, ok := wanted[r.fingerprint]; !ok {
			continue
		}
		if _, dup := seen[r.fingerprint]; dup {
			continue
		}
		seen[r.fingerprint] = struct{}{}
		out = append(out, r.fingerprint)
	}
	return out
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

type pendingPushRow struct {
	spider      string
	reqID       string
	bucketKey   string
	fingerprint string
	priority    int64
	readyAt     time.Time
	payload     []byte
	now         time.Time
}

func (db *memFrontierDB) commitTx(txID int64, claims []pendingClaim, pushes []pendingPushRow) {
	db.mu.Lock()
	defer db.mu.Unlock()
	for _, p := range pushes {
		db.insertIgnoreLocked(p.spider, p.reqID, p.bucketKey, p.fingerprint, p.priority, p.readyAt, p.now, p.payload, false)
	}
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
		lu := sqlMicroTime(c.leaseUntil)
		r.leaseUntil = &lu
		r.deliveries++
		r.updatedAt = sqlMicroTime(c.now)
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

func (db *memFrontierDB) extend(spider, reqID, token string, leaseUntil, now time.Time, clientFoundRowsFalse bool) int64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	r, ok := db.rows[frontierReqKey{spider: spider, reqID: reqID}]
	if !ok || r.state != frontierStateInFlight || r.leaseToken != token {
		return 0
	}
	newLU := sqlMicroTime(leaseUntil)
	if r.leaseUntil != nil && r.leaseUntil.After(newLU) {
		newLU = *r.leaseUntil
	}
	newUpdated := sqlMicroTime(now)
	unchanged := r.leaseUntil != nil && r.leaseUntil.Equal(newLU) && r.updatedAt.Equal(newUpdated)
	r.leaseUntil = &newLU
	r.updatedAt = newUpdated
	if clientFoundRowsFalse && unchanged {
		return 0
	}
	return 1
}

func (db *memFrontierDB) hasActiveLease(spider, reqID, token string) bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.extendChecks++
	r, ok := db.rows[frontierReqKey{spider: spider, reqID: reqID}]
	return ok && r.state == frontierStateInFlight && r.leaseToken == token
}

func (db *memFrontierDB) loadPayload(spider, reqID, token string) ([]byte, bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	r, ok := db.rows[frontierReqKey{spider: spider, reqID: reqID}]
	if !ok || r.state != frontierStateInFlight || r.leaseToken != token {
		return nil, false
	}
	return append([]byte(nil), r.payload...), true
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
	r.readyAt = sqlMicroTime(readyAt)
	r.leaseToken = ""
	r.leaseUntil = nil
	r.updatedAt = sqlMicroTime(now)
	return 1
}

func (db *memFrontierDB) nackRetry(
	spider, reqID, token string,
	readyAt, now time.Time,
	hasReq bool,
	bucketKey, fingerprint string,
	priority int64,
	payload []byte,
) int64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	r, ok := db.rows[frontierReqKey{spider: spider, reqID: reqID}]
	if !ok || r.state != frontierStateInFlight || r.leaseToken != token {
		return 0
	}
	r.state = frontierStateReady
	r.readyAt = sqlMicroTime(readyAt)
	r.failures++
	r.leaseToken = ""
	r.leaseUntil = nil
	if hasReq {
		r.bucketKey = bucketKey
		r.fingerprint = fingerprint
		r.priority = priority
		r.payload = append([]byte(nil), payload...)
	}
	r.updatedAt = sqlMicroTime(now)
	return 1
}

func (db *memFrontierDB) cooldownBucket(spider, bucketKey string, until, now time.Time) {
	db.mu.Lock()
	defer db.mu.Unlock()
	until = sqlMicroTime(until)
	now = sqlMicroTime(now)
	k := frontierBucketKey{spider: spider, bucketKey: bucketKey}
	cur, ok := db.buckets[k]
	if !ok {
		db.buckets[k] = memFrontierBucket{cooldownUntil: until, updatedAt: now}
		return
	}
	if until.After(cur.cooldownUntil) {
		cur.cooldownUntil = until
		cur.updatedAt = now
	}
	db.buckets[k] = cur
}

func (db *memFrontierDB) bucketRow(spider, bucketKey string) (memFrontierBucket, bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	b, ok := db.buckets[frontierBucketKey{spider: spider, bucketKey: bucketKey}]
	return b, ok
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
		if r.state == frontierStateInFlight && r.leaseUntil != nil && r.leaseUntil.After(now) {
			inflight++
		} else {
			ready++
			seen[r.bucketKey] = struct{}{}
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
		readyAt := args[1].(time.Time)
		now := args[2].(time.Time)
		ids := args[3].([]string)
		buckets := args[4].([]string)
		fps := args[5].([]string)
		prios := args[6].([]int64)
		payloads := args[7].([][]byte)
		e.db.mu.Lock()
		var inserted int64
		for i := range ids {
			inserted += e.db.insertIgnoreLocked(spider, ids[i], buckets[i], fps[i], prios[i], readyAt, now, payloads[i], true)
		}
		e.db.mu.Unlock()
		return pgconn.NewCommandTag(fmt.Sprintf("INSERT 0 %d", inserted)), nil

	case strings.Contains(query, `ON CONFLICT ("spider", "bucket_key") DO UPDATE`):
		e.db.cooldownBucket(args[0].(string), args[1].(string), args[2].(time.Time), args[3].(time.Time))
		return pgconn.NewCommandTag("INSERT 0 1"), nil

	case strings.HasPrefix(query, "DELETE FROM "):
		n := e.db.deleteFenced(args[0].(string), args[1].(string), args[2].(string))
		return pgconn.NewCommandTag(fmt.Sprintf("DELETE %d", n)), nil

	case strings.Contains(query, `SET "lease_until" = GREATEST`):
		n := e.db.extend(args[2].(string), args[3].(string), args[4].(string), args[0].(time.Time), args[1].(time.Time), false)
		return pgconn.NewCommandTag(fmt.Sprintf("UPDATE %d", n)), nil

	case strings.Contains(query, `"bucket_key" = $2, "fingerprint" = $3`):
		n := e.db.nackRetry(
			args[6].(string), args[7].(string), args[8].(string),
			args[0].(time.Time), args[5].(time.Time),
			true, args[1].(string), args[2].(string), args[3].(int64), args[4].([]byte),
		)
		return pgconn.NewCommandTag(fmt.Sprintf("UPDATE %d", n)), nil

	case strings.Contains(query, `"failures" = "failures" + 1`):
		n := e.db.nackRetry(
			args[2].(string), args[3].(string), args[4].(string),
			args[0].(time.Time), args[1].(time.Time),
			false, "", "", 0, nil,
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
	switch {
	case strings.Contains(query, `COUNT(DISTINCT CASE`):
		r, inf, b := e.db.stats(args[0].(string), args[1].(time.Time))
		return &fakePGRow{vals: []any{r, inf, b}}
	case strings.HasPrefix(query, `SELECT "payload" FROM `):
		payload, ok := e.db.loadPayload(args[0].(string), args[1].(string), args[2].(string))
		if !ok {
			return &fakePGRow{err: pgx.ErrNoRows}
		}
		return &fakePGRow{vals: []any{payload}}
	default:
		return &fakePGRow{err: fmt.Errorf("unexpected PG frontier QueryRow SQL: %s", query)}
	}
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
	t.db.commitTx(t.txID, t.claims, nil)
	return nil
}

func (t *statefulPGFrontierTx) Rollback(_ context.Context) error {
	t.db.rollbackTx(t.txID)
	return nil
}

// --- Stateful MySQL Frontier Executor ---

type statefulMySQLFrontierExec struct {
	db                   *memFrontierDB
	clientFoundRowsFalse bool
	failMu               sync.Mutex
	failErr              []error
}

func (e *statefulMySQLFrontierExec) popFailErr() error {
	e.failMu.Lock()
	defer e.failMu.Unlock()
	if len(e.failErr) == 0 {
		return nil
	}
	err := e.failErr[0]
	e.failErr = e.failErr[1:]
	return err
}

func (e *statefulMySQLFrontierExec) ExecContext(_ context.Context, query string, args ...any) (stdsql.Result, error) {
	if err := e.popFailErr(); err != nil {
		return nil, err
	}

	switch {
	case strings.HasPrefix(query, "INSERT IGNORE INTO "):
		const paramsPerRow = 9
		if len(args)%paramsPerRow != 0 {
			return nil, fmt.Errorf("unexpected MySQL push args len %d", len(args))
		}
		e.db.mu.Lock()
		var inserted int64
		ids := make([]string, 0, len(args)/paramsPerRow)
		for i := 0; i < len(args); i += paramsPerRow {
			id := args[i+1].(string)
			ids = append(ids, id)
			inserted += e.db.insertIgnoreLocked(
				args[i].(string), id, args[i+2].(string), args[i+3].(string),
				args[i+4].(int64), args[i+5].(time.Time), args[i+7].(time.Time),
				args[i+6].([]byte), false,
			)
		}
		e.db.lastPushIDs = ids
		e.db.mu.Unlock()
		return fakeSQLResult{affected: inserted}, nil

	case strings.Contains(query, "ON DUPLICATE KEY UPDATE"):
		if len(args) != 7 {
			return nil, fmt.Errorf("unexpected MySQL cooldown args len %d, want 7", len(args))
		}
		e.db.cooldownBucket(args[0].(string), args[1].(string), args[2].(time.Time), args[3].(time.Time))
		return fakeSQLResult{affected: 1}, nil

	case strings.HasPrefix(query, "DELETE FROM "):
		n := e.db.deleteFenced(args[0].(string), args[1].(string), args[2].(string))
		return fakeSQLResult{affected: n}, nil

	case strings.Contains(query, "SET `lease_until` = GREATEST"):
		n := e.db.extend(args[3].(string), args[4].(string), args[5].(string), args[0].(time.Time), args[2].(time.Time), e.clientFoundRowsFalse)
		return fakeSQLResult{affected: n}, nil

	case strings.Contains(query, "`bucket_key` = ?, `fingerprint` = ?"):
		n := e.db.nackRetry(
			args[6].(string), args[7].(string), args[8].(string),
			args[0].(time.Time), args[5].(time.Time),
			true, args[1].(string), args[2].(string), args[3].(int64), args[4].([]byte),
		)
		return fakeSQLResult{affected: n}, nil

	case strings.Contains(query, "`failures` = `failures` + 1"):
		n := e.db.nackRetry(
			args[2].(string), args[3].(string), args[4].(string),
			args[0].(time.Time), args[1].(time.Time),
			false, "", "", 0, nil,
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
	switch {
	case strings.Contains(query, "COUNT(DISTINCT CASE"):
		r, inf, b := e.db.stats(args[3].(string), args[0].(time.Time))
		return &fakeSQLRow{vals: []any{r, inf, b}}
	case strings.HasPrefix(query, "SELECT 1 FROM "):
		if !e.db.hasActiveLease(args[0].(string), args[1].(string), args[2].(string)) {
			return &fakeSQLRow{err: stdsql.ErrNoRows}
		}
		return &fakeSQLRow{vals: []any{1}}
	case strings.HasPrefix(query, "SELECT `payload` FROM "):
		payload, ok := e.db.loadPayload(args[0].(string), args[1].(string), args[2].(string))
		if !ok {
			return &fakeSQLRow{err: stdsql.ErrNoRows}
		}
		return &fakeSQLRow{vals: []any{payload}}
	default:
		return &fakeSQLRow{err: fmt.Errorf("unexpected MySQL frontier QuerySingleRow SQL: %s", query)}
	}
}

func (e *statefulMySQLFrontierExec) BeginSQLTx(_ context.Context) (SQLTx, error) {
	e.db.mu.Lock()
	e.db.nextTx++
	id := e.db.nextTx
	e.db.mu.Unlock()
	return &statefulMySQLFrontierTx{exec: e, db: e.db, txID: id}, nil
}

func (e *statefulMySQLFrontierExec) Close() error {
	e.db.mu.Lock()
	e.db.closed = true
	e.db.mu.Unlock()
	return nil
}

type statefulMySQLFrontierTx struct {
	exec   *statefulMySQLFrontierExec
	db     *memFrontierDB
	txID   int64
	claims []pendingClaim
	pushes []pendingPushRow
}

func (t *statefulMySQLFrontierTx) QueryRows(_ context.Context, query string, args ...any) (SQLRows, error) {
	if err := t.exec.popFailErr(); err != nil {
		return nil, err
	}
	switch {
	case strings.Contains(query, "FOR UPDATE SKIP LOCKED"):
		picked := t.db.selectForUpdateSkipLocked(t.txID, args[0].(string), args[1].(time.Time), args[4].(int))
		rows := make([][]any, len(picked))
		for i, r := range picked {
			rows[i] = []any{r.reqID, r.bucketKey, r.state, r.deliveries, r.failures, r.payload}
		}
		return &fakeSQLRows{rows: rows}, nil
	case strings.HasPrefix(query, "SELECT `fingerprint` FROM "):
		spider := args[0].(string)
		fps := make([]string, 0, len(args)-1)
		for _, a := range args[1:] {
			fps = append(fps, a.(string))
		}
		found := t.db.activeFingerprints(spider, fps)
		rows := make([][]any, len(found))
		for i, fp := range found {
			rows[i] = []any{fp}
		}
		return &fakeSQLRows{rows: rows}, nil
	default:
		return nil, fmt.Errorf("unexpected MySQL tx QueryRows SQL: %s", query)
	}
}

func (t *statefulMySQLFrontierTx) QuerySingleRow(context.Context, string, ...any) SQLRow {
	return &fakeSQLRow{err: stdsql.ErrNoRows}
}

func (t *statefulMySQLFrontierTx) ExecContext(_ context.Context, query string, args ...any) (stdsql.Result, error) {
	if err := t.exec.popFailErr(); err != nil {
		return nil, err
	}
	switch {
	case strings.Contains(query, "`state` = 1"):
		t.claims = append(t.claims, pendingClaim{
			token:      args[0].(string),
			leaseUntil: args[1].(time.Time),
			now:        args[2].(time.Time),
			spider:     args[3].(string),
			reqID:      args[4].(string),
		})
		return fakeSQLResult{affected: 1}, nil
	case strings.HasPrefix(query, "INSERT IGNORE INTO "):
		const paramsPerRow = 9
		if len(args)%paramsPerRow != 0 {
			return nil, fmt.Errorf("unexpected MySQL tx push args len %d", len(args))
		}
		t.db.mu.Lock()
		var inserted int64
		ids := make([]string, 0, len(args)/paramsPerRow)
		seenInTx := make(map[frontierReqKey]struct{}, len(t.pushes))
		for _, prev := range t.pushes {
			seenInTx[frontierReqKey{spider: prev.spider, reqID: prev.reqID}] = struct{}{}
		}
		for i := 0; i < len(args); i += paramsPerRow {
			spider := args[i].(string)
			reqID := args[i+1].(string)
			ids = append(ids, reqID)
			k := frontierReqKey{spider: spider, reqID: reqID}
			if _, exists := t.db.rows[k]; exists {
				continue
			}
			if _, dup := seenInTx[k]; dup {
				continue
			}
			seenInTx[k] = struct{}{}
			t.pushes = append(t.pushes, pendingPushRow{
				spider:      spider,
				reqID:       reqID,
				bucketKey:   args[i+2].(string),
				fingerprint: args[i+3].(string),
				priority:    args[i+4].(int64),
				readyAt:     args[i+5].(time.Time),
				payload:     args[i+6].([]byte),
				now:         args[i+7].(time.Time),
			})
			inserted++
		}
		t.db.lastPushIDs = ids
		t.db.mu.Unlock()
		return fakeSQLResult{affected: inserted}, nil
	default:
		return nil, fmt.Errorf("unexpected MySQL tx Exec SQL: %s", query)
	}
}

func (t *statefulMySQLFrontierTx) Commit() error {
	t.db.commitTx(t.txID, t.claims, t.pushes)
	return nil
}

func (t *statefulMySQLFrontierTx) Rollback() error {
	t.db.rollbackTx(t.txID)
	return nil
}
