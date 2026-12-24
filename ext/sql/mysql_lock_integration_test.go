//go:build integration

package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestMySQLIntegration_DistributedLock(t *testing.T) {
	dsn := os.Getenv("ANANSI_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("ANANSI_TEST_MYSQL_DSN not set; skipping MySQL DistributedLock integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, err := stdsql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("sql.Open mysql: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(8)

	lock, err := NewMySQLDistributedLock(db, WithMySQLLockPrefix("anansi_it_lock"))
	if err != nil {
		t.Fatalf("NewMySQLDistributedLock: %v", err)
	}
	defer func() { _ = lock.Close() }()

	// Include a >64-char key to verify MySQL 8 accepts the hashed lock name.
	key := fmt.Sprintf("leader-%d-%s", time.Now().UnixNano(), strings.Repeat("x", 64))

	leaseA, ok, err := lock.Acquire(ctx, key, "node-a", 500*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("Acquire A: ok=%v err=%v", ok, err)
	}

	// Second session cannot acquire while held.
	if _, okB, err := lock.Acquire(ctx, key, "node-b", 500*time.Millisecond); err != nil || okB {
		t.Fatalf("Acquire B while held = (%v, %v), want (false, nil)", okB, err)
	}

	// Renew succeeds and keeps lock alive.
	leaseA, err = lock.Renew(ctx, leaseA, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("Renew A: %v", err)
	}

	// Stale token rejected.
	stale := leaseA
	stale.Token = "wrong"
	if _, err := lock.Renew(ctx, stale, 500*time.Millisecond); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("Renew stale = %v, want ErrLeaseLost", err)
	}

	// Release frees lock for node-b.
	if err := lock.Release(ctx, leaseA); err != nil {
		t.Fatalf("Release A: %v", err)
	}

	leaseB, okB, err := lock.Acquire(ctx, key, "node-b", 200*time.Millisecond)
	if err != nil || !okB {
		t.Fatalf("Acquire B after release: ok=%v err=%v", okB, err)
	}

	// Wait for TTL auto-expiry and verify node-c can acquire.
	time.Sleep(350 * time.Millisecond)
	if _, err := lock.Renew(ctx, leaseB, time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("Renew expired B = %v, want ErrLeaseLost", err)
	}
	leaseC, okC, err := lock.Acquire(ctx, key, "node-c", time.Second)
	if err != nil || !okC {
		t.Fatalf("Acquire C after TTL expiry: ok=%v err=%v", okC, err)
	}
	if err := lock.Release(ctx, leaseC); err != nil {
		t.Fatalf("Release C: %v", err)
	}
}
