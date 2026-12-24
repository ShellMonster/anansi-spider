package sql

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// fakeMySQLLockServer simulates MySQL session-scoped GET_LOCK / RELEASE_LOCK /
// IS_USED_LOCK(?) = CONNECTION_ID() semantics via database/sql/driver.Connector.
type fakeMySQLLockServer struct {
	mu           sync.Mutex
	nextConnID   int64
	locks        map[string]int64 // lockName -> holder connID
	droppedConns map[int64]bool   // connID -> killed server-side (returns ErrBadConn)
	stolenLocks  map[string]bool  // lockName -> simulate server lost lock (IS_USED_LOCK returns NULL)
	getLockNull  bool
	seenNames    []string
	onQuery      func(ctx context.Context, connID int64, query, name string) (bool, driver.Rows, error)
	createdConns atomic.Int64
	closedConns  atomic.Int64
	openConns    atomic.Int64
}

func newFakeMySQLLockServer() *fakeMySQLLockServer {
	return &fakeMySQLLockServer{
		locks:        make(map[string]int64),
		droppedConns: make(map[int64]bool),
		stolenLocks:  make(map[string]bool),
	}
}

func (s *fakeMySQLLockServer) openDB(t *testing.T) *stdsql.DB {
	t.Helper()
	db := stdsql.OpenDB(s)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func (s *fakeMySQLLockServer) Connect(context.Context) (driver.Conn, error) {
	s.mu.Lock()
	s.nextConnID++
	id := s.nextConnID
	s.mu.Unlock()
	s.createdConns.Add(1)
	s.openConns.Add(1)
	return &fakeMySQLLockConn{srv: s, id: id}, nil
}

func (s *fakeMySQLLockServer) setOnQuery(fn func(ctx context.Context, connID int64, query, name string) (bool, driver.Rows, error)) {
	s.mu.Lock()
	s.onQuery = fn
	s.mu.Unlock()
}

func (s *fakeMySQLLockServer) forceAcquireLock(lockName string, connID int64) {
	s.mu.Lock()
	s.locks[lockName] = connID
	delete(s.stolenLocks, lockName)
	s.mu.Unlock()
}

func (s *fakeMySQLLockServer) Driver() driver.Driver {
	return fakeMySQLLockDriver{srv: s}
}

func (s *fakeMySQLLockServer) dropAllActiveSessions() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, cid := range s.locks {
		s.droppedConns[cid] = true
		delete(s.locks, name)
	}
}

func (s *fakeMySQLLockServer) stealLock(lockName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.locks, lockName)
	s.stolenLocks[lockName] = true
}

func (s *fakeMySQLLockServer) heldCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.locks)
}

func (s *fakeMySQLLockServer) lastSeenName() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.seenNames) == 0 {
		return ""
	}
	return s.seenNames[len(s.seenNames)-1]
}

type fakeMySQLLockDriver struct {
	srv *fakeMySQLLockServer
}

func (d fakeMySQLLockDriver) Open(string) (driver.Conn, error) {
	return d.srv.Connect(context.Background())
}

type fakeMySQLLockConn struct {
	srv    *fakeMySQLLockServer
	id     int64
	closed atomic.Bool
}

func (c *fakeMySQLLockConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not implemented")
}

func (c *fakeMySQLLockConn) Begin() (driver.Tx, error) {
	return nil, errors.New("not implemented")
}

func (c *fakeMySQLLockConn) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	c.srv.closedConns.Add(1)
	c.srv.openConns.Add(-1)
	c.srv.mu.Lock()
	for name, holder := range c.srv.locks {
		if holder == c.id {
			delete(c.srv.locks, name)
		}
	}
	c.srv.mu.Unlock()
	return nil
}

func (c *fakeMySQLLockConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("expected 1 arg for %q, got %d", query, len(args))
	}
	name, ok := args[0].Value.(string)
	if !ok {
		return nil, fmt.Errorf("expected string lock name, got %T", args[0].Value)
	}
	trimmed := strings.TrimSpace(query)

	c.srv.mu.Lock()
	hook := c.srv.onQuery
	c.srv.mu.Unlock()
	if hook != nil {
		if handled, rows, err := hook(ctx, c.id, trimmed, name); handled {
			return rows, err
		}
	}

	c.srv.mu.Lock()
	defer c.srv.mu.Unlock()

	if c.srv.droppedConns[c.id] {
		return nil, driver.ErrBadConn
	}
	if len(name) > mysqlMaxLockNameBytes {
		return nil, fmt.Errorf("Error 3057 (42000): Incorrect user-level lock name %q (len=%d > 64)", name, len(name))
	}

	switch trimmed {
	case "SELECT GET_LOCK(?, 0)":
		c.srv.seenNames = append(c.srv.seenNames, name)
		if c.srv.getLockNull {
			return &singleValRows{val: nil}, nil
		}
		if holder, exists := c.srv.locks[name]; exists && holder != c.id {
			return &singleValRows{val: int64(0)}, nil
		}
		c.srv.locks[name] = c.id
		delete(c.srv.stolenLocks, name)
		return &singleValRows{val: int64(1)}, nil

	case "SELECT IS_USED_LOCK(?) = CONNECTION_ID()":
		if c.srv.stolenLocks[name] {
			return &singleValRows{val: nil}, nil
		}
		holder, exists := c.srv.locks[name]
		if !exists {
			return &singleValRows{val: nil}, nil
		}
		if holder == c.id {
			return &singleValRows{val: int64(1)}, nil
		}
		return &singleValRows{val: int64(0)}, nil

	case "SELECT RELEASE_LOCK(?)":
		holder, exists := c.srv.locks[name]
		if !exists {
			return &singleValRows{val: nil}, nil
		}
		if holder != c.id {
			return &singleValRows{val: int64(0)}, nil
		}
		delete(c.srv.locks, name)
		return &singleValRows{val: int64(1)}, nil

	default:
		return nil, fmt.Errorf("unexpected query: %s", query)
	}
}

type singleValRows struct {
	val  any
	done bool
}

func (r *singleValRows) Columns() []string { return []string{"result"} }
func (r *singleValRows) Close() error      { return nil }
func (r *singleValRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.val
	return nil
}

func TestMySQLDistributedLock_AcquireContentionAndRelease(t *testing.T) {
	srv := newFakeMySQLLockServer()
	db := srv.openDB(t)

	lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("appstore"))
	if err != nil {
		t.Fatalf("NewMySQLDistributedLock: %v", err)
	}
	defer func() { _ = lock.Close() }()

	ctx := context.Background()

	// Nil DB rejected.
	if _, err := NewMySQLDistributedLock(nil); err == nil {
		t.Fatal("expected error for nil *sql.DB")
	}

	// Empty key rejected.
	if _, _, err := lock.Acquire(ctx, "", "w1", time.Second); err == nil {
		t.Fatal("expected error for empty lock key")
	}

	// Worker A acquires.
	leaseA, ok, err := lock.Acquire(ctx, "crawl-leader", "worker-a", time.Second)
	if err != nil || !ok || leaseA.Token == "" {
		t.Fatalf("Acquire A = (%+v, %v, %v)", leaseA, ok, err)
	}
	if leaseA.Key != "crawl-leader" || leaseA.Owner != "worker-a" {
		t.Fatalf("unexpected lease metadata: %+v", leaseA)
	}
	if got := srv.lastSeenName(); got != "appstore:crawl-leader" {
		t.Fatalf("lock name = %q, want %q", got, "appstore:crawl-leader")
	}
	if srv.heldCount() != 1 {
		t.Fatalf("heldCount = %d, want 1", srv.heldCount())
	}

	// Worker B cannot acquire while A holds it (must return ok=false, err=nil).
	leaseB, okB, err := lock.Acquire(ctx, "crawl-leader", "worker-b", time.Second)
	if err != nil || okB || leaseB.Token != "" {
		t.Fatalf("Acquire B while contended = (%+v, %v, %v), want (zero, false, nil)", leaseB, okB, err)
	}

	// Release A frees lock; second Release returns ErrLeaseLost.
	if err := lock.Release(ctx, leaseA); err != nil {
		t.Fatalf("Release A: %v", err)
	}
	if srv.heldCount() != 0 {
		t.Fatalf("heldCount after release = %d, want 0", srv.heldCount())
	}
	if err := lock.Release(ctx, leaseA); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("second Release A = %v, want ErrLeaseLost", err)
	}

	// Worker B can now acquire.
	leaseB, okB, err = lock.Acquire(ctx, "crawl-leader", "worker-b", time.Second)
	if err != nil || !okB || leaseB.Token == "" {
		t.Fatalf("Acquire B after release = (%+v, %v, %v)", leaseB, okB, err)
	}
	if err := lock.Release(ctx, leaseB); err != nil {
		t.Fatalf("Release B: %v", err)
	}
}

func TestMySQLDistributedLock_LongKeyHashing(t *testing.T) {
	srv := newFakeMySQLLockServer()
	db := srv.openDB(t)
	ctx := context.Background()

	cases := []struct {
		name   string
		prefix string
		key    string
	}{
		{
			name:   "default_prefix_long_key",
			prefix: "anansi:lock",
			key:    strings.Repeat("very-long-crawler-task-key-", 5),
		},
		{
			name:   "long_prefix_and_long_key",
			prefix: strings.Repeat("namespace-prefix-", 4),
			key:    strings.Repeat("k", 80),
		},
		{
			name:   "empty_prefix_long_key",
			prefix: "",
			key:    strings.Repeat("no-prefix-key-", 8),
		},
		{
			name:   "utf8_long_prefix",
			prefix: strings.Repeat("爬虫锁前缀", 6),
			key:    strings.Repeat("long-key-", 10),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n1 := formatMySQLLockName(tc.prefix, tc.key)
			n2 := formatMySQLLockName(tc.prefix, tc.key)
			if n1 != n2 {
				t.Fatalf("non-deterministic lock name: %q != %q", n1, n2)
			}
			if len(n1) > mysqlMaxLockNameBytes {
				t.Fatalf("lock name %q len=%d exceeds %d bytes", n1, len(n1), mysqlMaxLockNameBytes)
			}
			if !utf8.ValidString(n1) {
				t.Fatalf("lock name %q is not valid UTF-8", n1)
			}
			// Different suffix produces a distinct hashed lock name.
			nOther := formatMySQLLockName(tc.prefix, tc.key+"-other")
			if n1 == nOther {
				t.Fatalf("expected distinct lock names for distinct keys, both %q", n1)
			}

			// Verify fake server (which enforces <= 64 bytes like real MySQL) accepts it.
			lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix(tc.prefix))
			if err != nil {
				t.Fatalf("NewMySQLDistributedLock: %v", err)
			}
			defer func() { _ = lock.Close() }()

			lease, ok, err := lock.Acquire(ctx, tc.key, "w1", time.Second)
			if err != nil || !ok {
				t.Fatalf("Acquire long key = (%+v, %v, %v)", lease, ok, err)
			}
			if _, err := lock.Renew(ctx, lease, time.Second); err != nil {
				t.Fatalf("Renew long key: %v", err)
			}
			if err := lock.Release(ctx, lease); err != nil {
				t.Fatalf("Release long key: %v", err)
			}
		})
	}
}

func TestMySQLDistributedLock_FencingAndDroppedSession(t *testing.T) {
	srv := newFakeMySQLLockServer()
	db := srv.openDB(t)

	lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("fence"))
	if err != nil {
		t.Fatalf("NewMySQLDistributedLock: %v", err)
	}
	defer func() { _ = lock.Close() }()

	ctx := context.Background()
	lease, ok, err := lock.Acquire(ctx, "job-1", "worker-1", time.Second)
	if err != nil || !ok {
		t.Fatalf("Acquire: ok=%v err=%v", ok, err)
	}

	// Wrong token rejected on Renew and Release without affecting active lock.
	badToken := lease
	badToken.Token = "stale-token"
	if _, err := lock.Renew(ctx, badToken, time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("Renew stale token = %v, want ErrLeaseLost", err)
	}
	if err := lock.Release(ctx, badToken); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("Release stale token = %v, want ErrLeaseLost", err)
	}

	// Wrong key with valid token rejected.
	badKey := lease
	badKey.Key = "other-job"
	if _, err := lock.Renew(ctx, badKey, time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("Renew wrong key = %v, want ErrLeaseLost", err)
	}
	if err := lock.Release(ctx, badKey); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("Release wrong key = %v, want ErrLeaseLost", err)
	}

	// Valid Renew succeeds.
	renewed, err := lock.Renew(ctx, lease, 2*time.Second)
	if err != nil {
		t.Fatalf("Renew valid: %v", err)
	}
	if !renewed.ExpiresAt.After(lease.ExpiresAt) {
		t.Fatalf("expected renewed ExpiresAt %v > %v", renewed.ExpiresAt, lease.ExpiresAt)
	}

	// Case 1: Server-side lock lost (IS_USED_LOCK returns NULL).
	srv.stealLock("fence:job-1")
	if _, err := lock.Renew(ctx, renewed, time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("Renew after server steal = %v, want ErrLeaseLost", err)
	}
	if err := lock.Release(ctx, renewed); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("Release after lost renew = %v, want ErrLeaseLost", err)
	}

	// Case 2: Dropped MySQL session (driver.ErrBadConn on Renew).
	lease2, ok, err := lock.Acquire(ctx, "job-2", "worker-2", time.Second)
	if err != nil || !ok {
		t.Fatalf("Acquire job-2: ok=%v err=%v", ok, err)
	}
	srv.dropAllActiveSessions()
	if _, err := lock.Renew(ctx, lease2, time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("Renew after dropped session = %v, want ErrLeaseLost", err)
	}
	// After dropped session cleanup, another worker can acquire job-2 cleanly.
	lease3, ok, err := lock.Acquire(ctx, "job-2", "worker-3", time.Second)
	if err != nil || !ok {
		t.Fatalf("Re-acquire job-2 after drop: ok=%v err=%v", ok, err)
	}
	if err := lock.Release(ctx, lease3); err != nil {
		t.Fatalf("Release job-2: %v", err)
	}
}

func TestMySQLDistributedLock_TTLExpiryAutoRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeMySQLLockServer()
		db := stdsql.OpenDB(srv)
		defer func() { _ = db.Close() }()

		lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("ttl"))
		if err != nil {
			t.Fatalf("NewMySQLDistributedLock: %v", err)
		}
		defer func() { _ = lock.Close() }()

		ctx := context.Background()
		lease, ok, err := lock.Acquire(ctx, "ephemeral", "w1", 200*time.Millisecond)
		if err != nil || !ok {
			t.Fatalf("Acquire: ok=%v err=%v", ok, err)
		}
		if srv.heldCount() != 1 {
			t.Fatalf("heldCount = %d, want 1", srv.heldCount())
		}

		// Renew at 150ms extends lease past original 200ms expiry.
		time.Sleep(150 * time.Millisecond)
		lease, err = lock.Renew(ctx, lease, 300*time.Millisecond)
		if err != nil {
			t.Fatalf("Renew at 150ms: %v", err)
		}

		// At +150ms (total 300ms > original 200ms), lock MUST still be held.
		time.Sleep(150 * time.Millisecond)
		synctest.Wait()
		if srv.heldCount() != 1 {
			t.Fatalf("lock expired prematurely after Renew: heldCount=%d", srv.heldCount())
		}

		// Advance past renewed 300ms TTL; watchdog MUST auto-release lock and conn.
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		if srv.heldCount() != 0 {
			t.Fatalf("lock not auto-released after TTL expiry: heldCount=%d", srv.heldCount())
		}

		// Stale lease cannot be renewed or released after expiry.
		if _, err := lock.Renew(ctx, lease, time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("Renew expired = %v, want ErrLeaseLost", err)
		}
		if err := lock.Release(ctx, lease); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("Release expired = %v, want ErrLeaseLost", err)
		}

		// Another worker can now acquire the expired lock immediately.
		lease2, ok, err := lock.Acquire(ctx, "ephemeral", "w2", time.Second)
		if err != nil || !ok {
			t.Fatalf("Acquire after expiry: ok=%v err=%v", ok, err)
		}
		if err := lock.Release(ctx, lease2); err != nil {
			t.Fatalf("Release lease2: %v", err)
		}
	})
}

func TestMySQLDistributedLock_CloseCleanupAndConcurrency(t *testing.T) {
	srv := newFakeMySQLLockServer()
	db := srv.openDB(t)

	lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("stress"))
	if err != nil {
		t.Fatalf("NewMySQLDistributedLock: %v", err)
	}

	ctx := context.Background()
	baseGoroutines := runtime.NumGoroutine()

	// Concurrent Acquire / Renew / Release stress across 12 workers and 3 keys.
	var (
		wg            sync.WaitGroup
		totalAcquires atomic.Int64
	)
	for w := range 12 {
		wg.Go(func() {
			owner := fmt.Sprintf("worker-%d", w)
			for iter := range 15 {
				key := fmt.Sprintf("key-%d", iter%3)
				lease, ok, err := lock.Acquire(ctx, key, owner, 50*time.Millisecond)
				if err != nil {
					t.Errorf("Acquire %s: %v", key, err)
					return
				}
				if !ok {
					continue
				}
				totalAcquires.Add(1)
				if iter%2 == 0 {
					if next, err := lock.Renew(ctx, lease, 80*time.Millisecond); err == nil {
						lease = next
					}
				}
				_ = lock.Release(ctx, lease)
			}
		})
	}
	wg.Wait()

	if totalAcquires.Load() == 0 {
		t.Fatal("expected at least one successful acquisition under contention")
	}

	// Acquire several leases and leave them open to verify Close() cleans up all of them.
	for i := range 5 {
		key := fmt.Sprintf("held-on-close-%d", i)
		if _, ok, err := lock.Acquire(ctx, key, "holder", 10*time.Second); err != nil || !ok {
			t.Fatalf("Acquire %s before Close: ok=%v err=%v", key, ok, err)
		}
	}
	if srv.heldCount() != 5 {
		t.Fatalf("heldCount before Close = %d, want 5", srv.heldCount())
	}

	if err := lock.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Close is idempotent.
	if err := lock.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if srv.heldCount() != 0 {
		t.Fatalf("heldCount after Close = %d, want 0", srv.heldCount())
	}

	// Acquire after Close returns ErrStoreClosed.
	if _, _, err := lock.Acquire(ctx, "after-close", "w", time.Second); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("Acquire after Close = %v, want ErrStoreClosed", err)
	}

	// Verify watchdog goroutines exited cleanly (allow small runtime slack).
	runtime.Gosched()
	afterGoroutines := runtime.NumGoroutine()
	if afterGoroutines > baseGoroutines+4 {
		t.Fatalf("potential goroutine leak: before=%d after=%d", baseGoroutines, afterGoroutines)
	}
}

func TestMySQLDistributedLock_DiscardTaintedConn(t *testing.T) {
	ctx := context.Background()

	t.Run("acquire_query_error_evicts_conn", func(t *testing.T) {
		srv := newFakeMySQLLockServer()
		db := srv.openDB(t)
		db.SetMaxIdleConns(4)

		lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("evict"))
		if err != nil {
			t.Fatalf("NewMySQLDistributedLock: %v", err)
		}
		defer func() { _ = lock.Close() }()

		// Simulate server executing GET_LOCK before a non-ErrBadConn client read error.
		srv.setOnQuery(func(_ context.Context, connID int64, query, name string) (bool, driver.Rows, error) {
			if query == "SELECT GET_LOCK(?, 0)" {
				srv.forceAcquireLock(name, connID)
				return true, nil, errors.New("read timeout after GET_LOCK")
			}
			return false, nil, nil
		})

		if _, ok, err := lock.Acquire(ctx, "k1", "w1", time.Second); err == nil || ok {
			t.Fatalf("Acquire expected error, got ok=%v err=%v", ok, err)
		}
		if srv.closedConns.Load() != 1 {
			t.Fatalf("closedConns = %d, want 1 (physical conn must be evicted)", srv.closedConns.Load())
		}
		if db.Stats().Idle != 0 {
			t.Fatalf("db.Stats().Idle = %d, want 0 (tainted conn must not return to pool)", db.Stats().Idle)
		}
		if srv.heldCount() != 0 {
			t.Fatalf("heldCount = %d, want 0 (physical session close must release lock)", srv.heldCount())
		}

		// Clear fault: a fresh worker acquires cleanly.
		srv.setOnQuery(nil)
		lease, ok, err := lock.Acquire(ctx, "k1", "w2", time.Second)
		if err != nil || !ok {
			t.Fatalf("Acquire after eviction = (%+v, %v, %v)", lease, ok, err)
		}
		if err := lock.Release(ctx, lease); err != nil {
			t.Fatalf("Release: %v", err)
		}
		// Clean Release returns the unlocked conn to the idle pool without closing it.
		if srv.closedConns.Load() != 1 {
			t.Fatalf("closedConns after clean Release = %d, want 1 (reused)", srv.closedConns.Load())
		}
		if db.Stats().Idle == 0 {
			t.Fatal("expected clean Release to return conn to idle pool")
		}
	})

	t.Run("acquire_cancel_in_flight_evicts_conn", func(t *testing.T) {
		srv := newFakeMySQLLockServer()
		db := srv.openDB(t)
		db.SetMaxIdleConns(4)

		lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("evict"))
		if err != nil {
			t.Fatalf("NewMySQLDistributedLock: %v", err)
		}
		defer func() { _ = lock.Close() }()

		acqCtx, cancel := context.WithCancel(ctx)
		srv.setOnQuery(func(qctx context.Context, connID int64, query, name string) (bool, driver.Rows, error) {
			if query == "SELECT GET_LOCK(?, 0)" {
				srv.forceAcquireLock(name, connID)
				cancel()
				return true, nil, qctx.Err()
			}
			return false, nil, nil
		})

		if _, ok, err := lock.Acquire(acqCtx, "k-cancel", "w1", time.Second); !errors.Is(err, context.Canceled) || ok {
			t.Fatalf("Acquire canceled = (ok=%v, err=%v), want context.Canceled", ok, err)
		}
		if srv.closedConns.Load() != 1 || db.Stats().Idle != 0 || srv.heldCount() != 0 {
			t.Fatalf("after canceled Acquire: closed=%d idle=%d held=%d, want 1/0/0",
				srv.closedConns.Load(), db.Stats().Idle, srv.heldCount())
		}
	})

	t.Run("acquire_null_evicts_and_zero_reuses_conn", func(t *testing.T) {
		srv := newFakeMySQLLockServer()
		db := srv.openDB(t)
		db.SetMaxIdleConns(4)

		lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("evict"))
		if err != nil {
			t.Fatalf("NewMySQLDistributedLock: %v", err)
		}
		defer func() { _ = lock.Close() }()

		// GET_LOCK returning NULL must evict the conn.
		srv.getLockNull = true
		if _, ok, err := lock.Acquire(ctx, "k-null", "w1", time.Second); err == nil || ok {
			t.Fatalf("Acquire NULL = (ok=%v, err=%v), want error", ok, err)
		}
		if srv.closedConns.Load() != 1 || db.Stats().Idle != 0 {
			t.Fatalf("after NULL Acquire: closed=%d idle=%d, want 1/0", srv.closedConns.Load(), db.Stats().Idle)
		}

		// Clean contention (GET_LOCK returning 0) must return the clean conn to pool.
		srv.getLockNull = false
		leaseA, ok, err := lock.Acquire(ctx, "k-busy", "w1", time.Second)
		if err != nil || !ok {
			t.Fatalf("Acquire A: ok=%v err=%v", ok, err)
		}
		if _, okB, err := lock.Acquire(ctx, "k-busy", "w2", time.Second); err != nil || okB {
			t.Fatalf("Acquire B contended = (ok=%v, err=%v), want (false, nil)", okB, err)
		}
		if srv.closedConns.Load() != 1 {
			t.Fatalf("clean contention closed conn: closed=%d, want 1", srv.closedConns.Load())
		}
		if db.Stats().Idle < 1 {
			t.Fatalf("clean contention did not return conn to pool: idle=%d", db.Stats().Idle)
		}
		if err := lock.Release(ctx, leaseA); err != nil {
			t.Fatalf("Release A: %v", err)
		}
	})

	t.Run("renew_query_error_and_not_held_evict_conn", func(t *testing.T) {
		srv := newFakeMySQLLockServer()
		db := srv.openDB(t)
		db.SetMaxIdleConns(4)

		lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("evict"))
		if err != nil {
			t.Fatalf("NewMySQLDistributedLock: %v", err)
		}
		defer func() { _ = lock.Close() }()

		lease1, ok, err := lock.Acquire(ctx, "k-renew-err", "w1", time.Second)
		if err != nil || !ok {
			t.Fatalf("Acquire lease1: ok=%v err=%v", ok, err)
		}
		srv.setOnQuery(func(_ context.Context, _ int64, query, _ string) (bool, driver.Rows, error) {
			if query == "SELECT IS_USED_LOCK(?) = CONNECTION_ID()" {
				return true, nil, errors.New("server packet error")
			}
			return false, nil, nil
		})
		if _, err := lock.Renew(ctx, lease1, time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("Renew query error = %v, want ErrLeaseLost", err)
		}
		if srv.closedConns.Load() != 1 || db.Stats().Idle != 0 || srv.heldCount() != 0 {
			t.Fatalf("after Renew error: closed=%d idle=%d held=%d, want 1/0/0",
				srv.closedConns.Load(), db.Stats().Idle, srv.heldCount())
		}

		// IS_USED_LOCK returning 0 (!held) must also evict the conn.
		srv.setOnQuery(nil)
		lease2, ok, err := lock.Acquire(ctx, "k-renew-false", "w1", time.Second)
		if err != nil || !ok {
			t.Fatalf("Acquire lease2: ok=%v err=%v", ok, err)
		}
		srv.setOnQuery(func(_ context.Context, _ int64, query, _ string) (bool, driver.Rows, error) {
			if query == "SELECT IS_USED_LOCK(?) = CONNECTION_ID()" {
				return true, &singleValRows{val: int64(0)}, nil
			}
			return false, nil, nil
		})
		if _, err := lock.Renew(ctx, lease2, time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("Renew not held = %v, want ErrLeaseLost", err)
		}
		if srv.closedConns.Load() != 2 || db.Stats().Idle != 0 || srv.heldCount() != 0 {
			t.Fatalf("after Renew !held: closed=%d idle=%d held=%d, want 2/0/0",
				srv.closedConns.Load(), db.Stats().Idle, srv.heldCount())
		}
	})

	t.Run("release_and_close_query_error_evict_conn", func(t *testing.T) {
		srv := newFakeMySQLLockServer()
		db := srv.openDB(t)
		db.SetMaxIdleConns(4)

		lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("evict"))
		if err != nil {
			t.Fatalf("NewMySQLDistributedLock: %v", err)
		}

		lease1, ok, err := lock.Acquire(ctx, "k-rel-err", "w1", time.Second)
		if err != nil || !ok {
			t.Fatalf("Acquire lease1: ok=%v err=%v", ok, err)
		}
		srv.setOnQuery(func(_ context.Context, _ int64, query, _ string) (bool, driver.Rows, error) {
			if query == "SELECT RELEASE_LOCK(?)" {
				return true, nil, errors.New("release query failed")
			}
			return false, nil, nil
		})
		if err := lock.Release(ctx, lease1); err == nil {
			t.Fatal("Release expected error on query failure")
		}
		if srv.closedConns.Load() != 1 || db.Stats().Idle != 0 || srv.heldCount() != 0 {
			t.Fatalf("after Release error: closed=%d idle=%d held=%d, want 1/0/0",
				srv.closedConns.Load(), db.Stats().Idle, srv.heldCount())
		}

		// Close() path (releaseConn) also evicts conn on RELEASE_LOCK error.
		srv.setOnQuery(nil)
		if _, ok, err := lock.Acquire(ctx, "k-close-err", "w1", time.Second); err != nil || !ok {
			t.Fatalf("Acquire k-close-err: ok=%v err=%v", ok, err)
		}
		srv.setOnQuery(func(_ context.Context, _ int64, query, _ string) (bool, driver.Rows, error) {
			if query == "SELECT RELEASE_LOCK(?)" {
				return true, nil, errors.New("close release failed")
			}
			return false, nil, nil
		})
		if err := lock.Close(); err == nil {
			t.Fatal("Close expected error when RELEASE_LOCK fails")
		}
		if srv.closedConns.Load() != 2 || db.Stats().Idle != 0 || srv.heldCount() != 0 {
			t.Fatalf("after Close error: closed=%d idle=%d held=%d, want 2/0/0",
				srv.closedConns.Load(), db.Stats().Idle, srv.heldCount())
		}
	})
}

func TestMySQLDistributedLock_RenewInFlightCancelInvalidatesLease(t *testing.T) {
	srv := newFakeMySQLLockServer()
	db := srv.openDB(t)
	db.SetMaxIdleConns(4)

	lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("cancel"))
	if err != nil {
		t.Fatalf("NewMySQLDistributedLock: %v", err)
	}
	defer func() { _ = lock.Close() }()

	ctx := context.Background()
	lease, ok, err := lock.Acquire(ctx, "job-cancel", "w1", time.Second)
	if err != nil || !ok {
		t.Fatalf("Acquire: ok=%v err=%v", ok, err)
	}

	// Pre-flight canceled ctx MUST return ctx.Err() without touching conn or invalidating lease.
	preCtx, preCancel := context.WithCancel(ctx)
	preCancel()
	if _, err := lock.Renew(preCtx, lease, time.Second); !errors.Is(err, context.Canceled) || errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("pre-flight canceled Renew = %v, want pure context.Canceled", err)
	}
	if srv.closedConns.Load() != 0 || srv.heldCount() != 1 {
		t.Fatalf("pre-flight cancel disturbed lease: closed=%d held=%d", srv.closedConns.Load(), srv.heldCount())
	}
	if lease, err = lock.Renew(ctx, lease, time.Second); err != nil {
		t.Fatalf("Renew after pre-flight cancel should still succeed: %v", err)
	}

	// In-flight ctx cancellation during IS_USED_LOCK MUST fail closed, invalidate lease, and evict conn.
	inFlightCtx, inFlightCancel := context.WithCancel(ctx)
	srv.setOnQuery(func(qctx context.Context, _ int64, query, _ string) (bool, driver.Rows, error) {
		if query == "SELECT IS_USED_LOCK(?) = CONNECTION_ID()" {
			inFlightCancel()
			return true, nil, qctx.Err()
		}
		return false, nil, nil
	})

	_, err = lock.Renew(inFlightCtx, lease, time.Second)
	if !errors.Is(err, anansi.ErrLeaseLost) || !errors.Is(err, context.Canceled) {
		t.Fatalf("in-flight canceled Renew = %v, want BOTH ErrLeaseLost and context.Canceled", err)
	}
	if srv.closedConns.Load() != 1 || db.Stats().Idle != 0 || srv.heldCount() != 0 {
		t.Fatalf("after in-flight cancel: closed=%d idle=%d held=%d, want 1/0/0",
			srv.closedConns.Load(), db.Stats().Idle, srv.heldCount())
	}

	// Subsequent Renew and Release on the invalidated lease must fail with ErrLeaseLost.
	srv.setOnQuery(nil)
	if _, err := lock.Renew(ctx, lease, time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("Renew after invalidation = %v, want ErrLeaseLost", err)
	}
	if err := lock.Release(ctx, lease); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("Release after invalidation = %v, want ErrLeaseLost", err)
	}

	// Another worker can acquire immediately without split-brain.
	lease2, ok, err := lock.Acquire(ctx, "job-cancel", "w2", time.Second)
	if err != nil || !ok {
		t.Fatalf("Acquire after invalidation = (%+v, %v, %v)", lease2, ok, err)
	}
	if err := lock.Release(ctx, lease2); err != nil {
		t.Fatalf("Release lease2: %v", err)
	}
}

func TestMySQLDistributedLock_WatchdogAbsoluteDeadline(t *testing.T) {
	t.Run("delayed_wakeup_after_renew", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv := newFakeMySQLLockServer()
			db := stdsql.OpenDB(srv)
			defer func() { _ = db.Close() }()

			var (
				armed           atomic.Bool
				clockCalls      atomic.Int32
				watchdogStalled = make(chan struct{})
				allowWake       = make(chan struct{})
			)
			clock := func() time.Time {
				if armed.Load() {
					// Renew calls clock twice (expiry check + newExpiresAt);
					// the 3rd call is watchExpiry handling <-entry.resetCh.
					if clockCalls.Add(1) == 3 {
						close(watchdogStalled)
						<-allowWake
					}
				}
				return time.Now()
			}

			lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("wd"), WithMySQLLockClock(clock))
			if err != nil {
				t.Fatalf("NewMySQLDistributedLock: %v", err)
			}
			defer func() { _ = lock.Close() }()

			ctx := context.Background()
			lease, ok, err := lock.Acquire(ctx, "abs-deadline", "w1", 500*time.Millisecond)
			if err != nil || !ok {
				t.Fatalf("Acquire: ok=%v err=%v", ok, err)
			}
			synctest.Wait() // watchExpiry has completed initial clock read and is blocked in select

			// At T0+100ms, renew for 300ms -> absolute ExpiresAt = T0+400ms.
			time.Sleep(100 * time.Millisecond)
			armed.Store(true)
			renewed, err := lock.Renew(ctx, lease, 300*time.Millisecond)
			if err != nil {
				t.Fatalf("Renew: %v", err)
			}
			<-watchdogStalled
			synctest.Wait()

			// Simulate 150ms scheduler lag before watchExpiry computes remaining time (now T0+250ms).
			time.Sleep(150 * time.Millisecond)
			close(allowWake)
			synctest.Wait()

			// At T0+390ms (10ms before renewed.ExpiresAt), lock must still be held.
			time.Sleep(140 * time.Millisecond)
			synctest.Wait()
			if srv.heldCount() != 1 {
				t.Fatalf("lock expired prematurely at %v < %v", time.Now(), renewed.ExpiresAt)
			}

			// At T0+400ms (exact renewed.ExpiresAt), watchdog MUST auto-release (not drift to T0+550ms).
			time.Sleep(10 * time.Millisecond)
			synctest.Wait()
			if srv.heldCount() != 0 {
				t.Fatalf("watchdog drifted past ExpiresAt %v: heldCount=%d at %v",
					renewed.ExpiresAt, srv.heldCount(), time.Now())
			}
		})
	})

	t.Run("delayed_wakeup_past_deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv := newFakeMySQLLockServer()
			db := stdsql.OpenDB(srv)
			defer func() { _ = db.Close() }()

			var (
				armed           atomic.Bool
				clockCalls      atomic.Int32
				watchdogStalled = make(chan struct{})
				allowWake       = make(chan struct{})
			)
			clock := func() time.Time {
				if armed.Load() && clockCalls.Add(1) == 3 {
					close(watchdogStalled)
					<-allowWake
				}
				return time.Now()
			}

			lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("wd"), WithMySQLLockClock(clock))
			if err != nil {
				t.Fatalf("NewMySQLDistributedLock: %v", err)
			}
			defer func() { _ = lock.Close() }()

			ctx := context.Background()
			lease, ok, err := lock.Acquire(ctx, "past-deadline", "w1", 500*time.Millisecond)
			if err != nil || !ok {
				t.Fatalf("Acquire: ok=%v err=%v", ok, err)
			}
			synctest.Wait()

			armed.Store(true)
			if _, err := lock.Renew(ctx, lease, 200*time.Millisecond); err != nil {
				t.Fatalf("Renew: %v", err)
			}
			<-watchdogStalled
			synctest.Wait()

			// Stall past the 200ms renewed deadline (250ms elapsed).
			time.Sleep(250 * time.Millisecond)
			close(allowWake)
			synctest.Wait()

			if srv.heldCount() != 0 {
				t.Fatalf("expected immediate release when wakeup is past deadline: heldCount=%d", srv.heldCount())
			}
		})
	})

	t.Run("concurrent_renew_races_timer_fire", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv := newFakeMySQLLockServer()
			db := stdsql.OpenDB(srv)
			defer func() { _ = db.Close() }()

			lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("wd"))
			if err != nil {
				t.Fatalf("NewMySQLDistributedLock: %v", err)
			}
			defer func() { _ = lock.Close() }()

			ctx := context.Background()
			lease, ok, err := lock.Acquire(ctx, "race-timer", "w1", 100*time.Millisecond)
			if err != nil || !ok {
				t.Fatalf("Acquire: ok=%v err=%v", ok, err)
			}
			synctest.Wait()

			// Pause Renew inside IS_USED_LOCK while holding entry.mu.
			renewEntered := make(chan struct{})
			renewRelease := make(chan struct{})
			srv.setOnQuery(func(_ context.Context, _ int64, query, _ string) (bool, driver.Rows, error) {
				if query == "SELECT IS_USED_LOCK(?) = CONNECTION_ID()" {
					close(renewEntered)
					<-renewRelease
					return false, nil, nil
				}
				return false, nil, nil
			})

			time.Sleep(90 * time.Millisecond)
			renewDone := make(chan anansi.LockLease, 1)
			renewErr := make(chan error, 1)
			go func() {
				next, rerr := lock.Renew(ctx, lease, 300*time.Millisecond)
				if rerr != nil {
					renewErr <- rerr
					return
				}
				renewDone <- next
			}()
			<-renewEntered
			synctest.Wait()

			// Advance virtual time to exact initial 100ms expiry -> timer.C fires
			// and watchExpiry blocks on entry.mu (held by Renew). Do not call
			// synctest.Wait() while watchExpiry is blocked on sync.Mutex.Lock,
			// since mutex locks are not durably blocking in synctest.
			time.Sleep(10 * time.Millisecond)
			for range 16 {
				runtime.Gosched()
			}

			// Let Renew finish extending expiresAt to now+300ms (T0+400ms).
			close(renewRelease)
			select {
			case rerr := <-renewErr:
				t.Fatalf("Renew failed: %v", rerr)
			case lease = <-renewDone:
			}
			synctest.Wait()

			// Watchdog must NOT drop the freshly renewed lease.
			if srv.heldCount() != 1 {
				t.Fatalf("watchdog prematurely dropped renewed lease: heldCount=%d", srv.heldCount())
			}

			// Still held 10ms before new ExpiresAt.
			time.Sleep(290 * time.Millisecond)
			synctest.Wait()
			if srv.heldCount() != 1 {
				t.Fatalf("renewed lease expired early at %v < %v", time.Now(), lease.ExpiresAt)
			}

			// Auto-released accurately at new ExpiresAt.
			time.Sleep(10 * time.Millisecond)
			synctest.Wait()
			if srv.heldCount() != 0 {
				t.Fatalf("renewed lease not released at %v (now=%v): heldCount=%d",
					lease.ExpiresAt, time.Now(), srv.heldCount())
			}
		})
	})
}
