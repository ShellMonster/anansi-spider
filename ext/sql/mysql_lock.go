package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"sync"
	"time"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// MySQLDistributedLock implements anansi.DistributedLock via MySQL
// session-scoped GET_LOCK / RELEASE_LOCK on a pinned *sql.Conn per held lease.
// Close releases all held locks and returns their connections to the pool
// without closing the caller-owned *sql.DB.
type MySQLDistributedLock struct {
	db             *stdsql.DB
	prefix         string
	clock          func() time.Time
	releaseTimeout time.Duration

	mu     sync.Mutex
	closed bool
	held   map[string]*mysqlHeldLock
	wg     sync.WaitGroup
}

var _ anansi.DistributedLock = (*MySQLDistributedLock)(nil)

// NewMySQLDistributedLock constructs a MySQLDistributedLock backed by db.
func NewMySQLDistributedLock(db *stdsql.DB, opts ...MySQLLockOption) (*MySQLDistributedLock, error) {
	if db == nil {
		return nil, errors.New("anansi/sql: nil MySQL *sql.DB")
	}
	cfg := mysqlLockConfig{
		prefix:         defaultMySQLLockPrefix,
		clock:          time.Now,
		releaseTimeout: defaultMySQLLockReleaseTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.clock == nil {
		cfg.clock = time.Now
	}
	if cfg.releaseTimeout <= 0 {
		cfg.releaseTimeout = defaultMySQLLockReleaseTimeout
	}
	return &MySQLDistributedLock{
		db:             db,
		prefix:         cfg.prefix,
		clock:          cfg.clock,
		releaseTimeout: cfg.releaseTimeout,
		held:           make(map[string]*mysqlHeldLock),
	}, nil
}

// Acquire borrows a dedicated *sql.Conn and executes non-blocking
// SELECT GET_LOCK(?, 0). Returns (LockLease{}, false, nil) if contended.
func (l *MySQLDistributedLock) Acquire(ctx context.Context, key, owner string, ttl time.Duration) (anansi.LockLease, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return anansi.LockLease{}, false, err
	}
	if key == "" {
		return anansi.LockLease{}, false, errors.New("anansi/sql: lock key must not be empty")
	}
	if ttl <= 0 {
		ttl = defaultMySQLLockTTL
	}

	l.mu.Lock()
	closed := l.closed
	l.mu.Unlock()
	if closed {
		return anansi.LockLease{}, false, ErrStoreClosed
	}

	lockName := formatMySQLLockName(l.prefix, key)
	conn, err := l.db.Conn(ctx)
	if err != nil {
		return anansi.LockLease{}, false, fmt.Errorf("anansi/sql: borrow mysql lock conn for %q: %w", key, err)
	}

	var got stdsql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, 0)", lockName).Scan(&got); err != nil {
		discardConn(conn)
		return anansi.LockLease{}, false, fmt.Errorf("anansi/sql: acquire mysql lock %q: %w", key, err)
	}
	if !got.Valid {
		discardConn(conn)
		return anansi.LockLease{}, false, fmt.Errorf("anansi/sql: acquire mysql lock %q: GET_LOCK returned NULL", key)
	}
	if got.Int64 != 1 {
		if got.Int64 == 0 {
			_ = conn.Close()
		} else {
			discardConn(conn)
		}
		return anansi.LockLease{}, false, nil
	}

	token := uuid.NewV7().String()
	if owner != "" {
		token = owner + ":" + token
	}
	expiresAt := l.clock().Add(ttl)
	entry := &mysqlHeldLock{
		lockName:  lockName,
		key:       key,
		owner:     owner,
		token:     token,
		conn:      conn,
		expiresAt: expiresAt,
		resetCh:   make(chan struct{}, 1),
		stopCh:    make(chan struct{}),
	}

	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		_ = l.releaseConn(conn, lockName)
		return anansi.LockLease{}, false, ErrStoreClosed
	}
	l.held[token] = entry
	l.wg.Add(1)
	go l.watchExpiry(entry)
	l.mu.Unlock()

	return anansi.LockLease{Key: key, Owner: owner, Token: token, ExpiresAt: expiresAt}, true, nil
}

// Renew verifies the fencing token, confirms the pinned MySQL session still
// holds the lock via SELECT IS_USED_LOCK(?) = CONNECTION_ID(), and extends TTL.
func (l *MySQLDistributedLock) Renew(ctx context.Context, lease anansi.LockLease, ttl time.Duration) (anansi.LockLease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return anansi.LockLease{}, err
	}
	if lease.Key == "" || lease.Token == "" {
		return anansi.LockLease{}, anansi.ErrLeaseLost
	}
	if ttl <= 0 {
		ttl = defaultMySQLLockTTL
	}

	entry := l.lookupHeld(lease)
	if entry == nil {
		return anansi.LockLease{}, anansi.ErrLeaseLost
	}

	entry.mu.Lock()
	if entry.released || entry.conn == nil {
		entry.mu.Unlock()
		return anansi.LockLease{}, anansi.ErrLeaseLost
	}
	if !l.clock().Before(entry.expiresAt) {
		conn := entry.detachLocked()
		entry.mu.Unlock()
		l.removeHeld(entry)
		_ = l.releaseConn(conn, entry.lockName)
		return anansi.LockLease{}, anansi.ErrLeaseLost
	}
	if err := ctx.Err(); err != nil {
		entry.mu.Unlock()
		return anansi.LockLease{}, err
	}

	var held stdsql.NullInt64
	err := entry.conn.QueryRowContext(ctx, "SELECT IS_USED_LOCK(?) = CONNECTION_ID()", entry.lockName).Scan(&held)
	if err != nil {
		conn := entry.detachLocked()
		entry.mu.Unlock()
		l.removeHeld(entry)
		discardConn(conn)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return anansi.LockLease{}, fmt.Errorf("anansi/sql: mysql lock renew failed (lease invalidated): %w: %w", anansi.ErrLeaseLost, ctxErr)
		}
		return anansi.LockLease{}, fmt.Errorf("anansi/sql: mysql lock renew failed: %w: %w", anansi.ErrLeaseLost, err)
	}
	if !held.Valid || held.Int64 != 1 {
		conn := entry.detachLocked()
		entry.mu.Unlock()
		l.removeHeld(entry)
		discardConn(conn)
		return anansi.LockLease{}, anansi.ErrLeaseLost
	}

	newExpiresAt := l.clock().Add(ttl)
	entry.expiresAt = newExpiresAt
	entry.signalResetLocked()
	entry.mu.Unlock()

	lease.ExpiresAt = newExpiresAt
	return lease, nil
}

// Release verifies the fencing token, stops the expiry watchdog, executes
// SELECT RELEASE_LOCK(?) on the pinned connection, and returns it to the pool.
func (l *MySQLDistributedLock) Release(ctx context.Context, lease anansi.LockLease) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if lease.Key == "" || lease.Token == "" {
		return anansi.ErrLeaseLost
	}

	entry := l.lookupHeld(lease)
	if entry == nil {
		return anansi.ErrLeaseLost
	}

	entry.mu.Lock()
	if entry.released || entry.conn == nil {
		entry.mu.Unlock()
		return anansi.ErrLeaseLost
	}
	expired := !l.clock().Before(entry.expiresAt)
	conn := entry.detachLocked()
	entry.mu.Unlock()
	l.removeHeld(entry)

	if expired {
		_ = l.releaseConn(conn, entry.lockName)
		return anansi.ErrLeaseLost
	}

	var released stdsql.NullInt64
	err := conn.QueryRowContext(ctx, "SELECT RELEASE_LOCK(?)", entry.lockName).Scan(&released)
	if err != nil {
		discardConn(conn)
		return fmt.Errorf("anansi/sql: release mysql lock %q: %w", lease.Key, err)
	}
	if !released.Valid || released.Int64 != 1 {
		discardConn(conn)
		return anansi.ErrLeaseLost
	}
	return conn.Close()
}

// Close releases all held locks, returns pinned connections, and waits for all
// expiry watchdogs to exit cleanly. Does not close the caller-owned *sql.DB.
func (l *MySQLDistributedLock) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		l.wg.Wait()
		return nil
	}
	l.closed = true
	entries := make([]*mysqlHeldLock, 0, len(l.held))
	for token, entry := range l.held {
		entries = append(entries, entry)
		delete(l.held, token)
	}
	l.mu.Unlock()

	var firstErr error
	for _, entry := range entries {
		entry.mu.Lock()
		if entry.released || entry.conn == nil {
			entry.mu.Unlock()
			continue
		}
		conn := entry.detachLocked()
		entry.mu.Unlock()
		if err := l.releaseConn(conn, entry.lockName); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	l.wg.Wait()
	return firstErr
}
