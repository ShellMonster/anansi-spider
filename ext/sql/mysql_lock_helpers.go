package sql

import (
	"context"
	"crypto/sha256"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/hex"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/ShellMonster/anansi-spider/anansi"
)

const (
	defaultMySQLLockPrefix         = "anansi:lock"
	defaultMySQLLockTTL            = 15 * time.Second
	defaultMySQLLockReleaseTimeout = 5 * time.Second
	mysqlMaxLockNameBytes          = 64
	mysqlMinLockHashHexLen         = 32
)

// MySQLLockOption configures a MySQLDistributedLock.
type MySQLLockOption func(*mysqlLockConfig)

type mysqlLockConfig struct {
	prefix         string
	clock          func() time.Time
	releaseTimeout time.Duration
}

// WithMySQLLockPrefix sets an optional namespace prefix prepended to lock keys
// as "<prefix>:<key>". Names exceeding MySQL's 64-byte GET_LOCK limit are
// deterministically hashed as "<prefix>:<sha256-hex>" <= 64 bytes.
// Passing an empty string disables the default "anansi:lock" prefix.
func WithMySQLLockPrefix(prefix string) MySQLLockOption {
	return func(c *mysqlLockConfig) { c.prefix = strings.TrimSpace(prefix) }
}

// WithMySQLLockClock overrides the clock used for lease expiration tracking.
func WithMySQLLockClock(clock func() time.Time) MySQLLockOption {
	return func(c *mysqlLockConfig) { c.clock = clock }
}

// WithMySQLLockReleaseTimeout overrides the timeout for TTL expiry and Close cleanup.
func WithMySQLLockReleaseTimeout(timeout time.Duration) MySQLLockOption {
	return func(c *mysqlLockConfig) { c.releaseTimeout = timeout }
}

type mysqlHeldLock struct {
	mu        sync.Mutex
	lockName  string
	key       string
	owner     string
	token     string
	conn      *stdsql.Conn
	expiresAt time.Time
	resetCh   chan struct{}
	stopCh    chan struct{}
	released  bool
}

// formatMySQLLockName maps (prefix, key) to a deterministic MySQL GET_LOCK name
// guaranteed to fit within MySQL's 64-byte limit.
func formatMySQLLockName(prefix, key string) string {
	full := key
	if prefix != "" {
		full = prefix + ":" + key
	}
	if len(full) <= mysqlMaxLockNameBytes {
		return full
	}
	sum := sha256.Sum256([]byte(full))
	digest := hex.EncodeToString(sum[:])
	if prefix == "" {
		return digest[:mysqlMaxLockNameBytes]
	}
	maxPrefix := mysqlMaxLockNameBytes - 1 - mysqlMinLockHashHexLen // 31 bytes
	trimmed := truncateUTF8Bytes(prefix, maxPrefix)
	if trimmed == "" {
		return digest[:mysqlMaxLockNameBytes]
	}
	return trimmed + ":" + digest[:mysqlMaxLockNameBytes-len(trimmed)-1]
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	n := 0
	for i := range s {
		_, size := utf8.DecodeRuneInString(s[i:])
		if i+size > maxBytes {
			break
		}
		n = i + size
	}
	return s[:n]
}

func (l *MySQLDistributedLock) lookupHeld(lease anansi.LockLease) *mysqlHeldLock {
	l.mu.Lock()
	entry := l.held[lease.Token]
	l.mu.Unlock()
	if entry == nil || entry.key != lease.Key {
		return nil
	}
	return entry
}

func (l *MySQLDistributedLock) removeHeld(entry *mysqlHeldLock) {
	l.mu.Lock()
	if l.held[entry.token] == entry {
		delete(l.held, entry.token)
	}
	l.mu.Unlock()
}

func (e *mysqlHeldLock) detachLocked() *stdsql.Conn {
	e.released = true
	close(e.stopCh)
	conn := e.conn
	e.conn = nil
	return conn
}

func (e *mysqlHeldLock) signalResetLocked() {
	select {
	case e.resetCh <- struct{}{}:
	default:
	}
}

// discardConn evicts a potentially lock-tainted *sql.Conn from its *sql.DB pool
// by signaling driver.ErrBadConn so the physical MySQL session is closed and
// MySQL unconditionally releases any session-scoped GET_LOCK it may hold.
func discardConn(conn *stdsql.Conn) {
	if conn == nil {
		return
	}
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}

func (l *MySQLDistributedLock) watchExpiry(entry *mysqlHeldLock) {
	defer l.wg.Done()

	entry.mu.Lock()
	if entry.released || entry.conn == nil {
		entry.mu.Unlock()
		return
	}
	initial := max(entry.expiresAt.Sub(l.clock()), 0)
	entry.mu.Unlock()

	timer := time.NewTimer(initial)
	defer timer.Stop()

	for {
		select {
		case <-entry.stopCh:
			return
		case <-entry.resetCh:
			entry.mu.Lock()
			if entry.released || entry.conn == nil {
				entry.mu.Unlock()
				return
			}
			remaining := max(entry.expiresAt.Sub(l.clock()), 0)
			entry.mu.Unlock()

			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(remaining)
		case <-timer.C:
			entry.mu.Lock()
			if entry.released || entry.conn == nil {
				entry.mu.Unlock()
				return
			}
			if now := l.clock(); now.Before(entry.expiresAt) {
				remaining := entry.expiresAt.Sub(now)
				entry.mu.Unlock()
				timer.Reset(remaining)
				continue
			}
			entry.released = true
			conn := entry.conn
			entry.conn = nil
			entry.mu.Unlock()

			l.removeHeld(entry)
			_ = l.releaseConn(conn, entry.lockName)
			return
		}
	}
}

func (l *MySQLDistributedLock) releaseConn(conn *stdsql.Conn, lockName string) error {
	if conn == nil {
		return nil
	}
	relCtx, cancel := context.WithTimeout(context.Background(), l.releaseTimeout)
	defer cancel()

	var released stdsql.NullInt64
	err := conn.QueryRowContext(relCtx, "SELECT RELEASE_LOCK(?)", lockName).Scan(&released)
	if err != nil {
		discardConn(conn)
		return err
	}
	if !released.Valid || released.Int64 != 1 {
		discardConn(conn)
		return nil
	}
	return conn.Close()
}
