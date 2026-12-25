package sql

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/testkit"
	"github.com/go-sql-driver/mysql"
)

type staticBucketPolicy struct {
	bucket string
}

func (p staticBucketPolicy) ResolveBucket(*anansi.Request) string { return p.bucket }
func (p staticBucketPolicy) ResolveConstraints(*anansi.Request, *anansi.ProxyEndpoint, string) []anansi.RateConstraint {
	return nil
}

type sqlFrontierUnderTest interface {
	anansi.Frontier
	anansi.CountingFrontier
}

func TestEnsureFrontierSchemas(t *testing.T) {
	ctx := context.Background()

	pgExec := &fakePGExec{}
	if err := EnsurePostgresFrontierSchema(ctx, pgExec); err != nil {
		t.Fatalf("EnsurePostgresFrontierSchema: %v", err)
	}
	if len(pgExec.execs) != len(PostgresFrontierSchemaStatements) {
		t.Fatalf("pg frontier DDL count = %d, want %d", len(pgExec.execs), len(PostgresFrontierSchemaStatements))
	}
	joinedPG := strings.Builder{}
	for _, e := range pgExec.execs {
		joinedPG.WriteString(e.SQL)
		joinedPG.WriteByte('\n')
	}
	for _, want := range []string{
		`PRIMARY KEY ("spider", "req_id")`,
		`"fingerprint" TEXT        NOT NULL DEFAULT ''`,
		`("spider", "priority", "ready_at", "seq")`,
		`("spider", "state", "lease_until")`,
		`("spider", "fingerprint")`,
		`("spider", "bucket_key")`,
		`PRIMARY KEY ("spider", "bucket_key")`,
	} {
		if !strings.Contains(joinedPG.String(), want) {
			t.Fatalf("PG frontier DDL missing %s", want)
		}
	}
	if strings.Contains(joinedPG.String(), `("spider", "state", "ready_at", "priority", "seq")`) {
		t.Fatalf("PG frontier DDL must not retain filesort-inducing ready index")
	}
	if err := EnsurePostgresFrontierSchema(ctx, nil); err == nil {
		t.Fatal("expected error for nil PG executor")
	}

	myExec := &fakeSQLExec{}
	if err := EnsureMySQLFrontierSchema(ctx, myExec); err != nil {
		t.Fatalf("EnsureMySQLFrontierSchema: %v", err)
	}
	if len(myExec.execs) != len(MySQLFrontierSchemaStatements) {
		t.Fatalf("mysql frontier DDL count = %d, want %d", len(myExec.execs), len(MySQLFrontierSchemaStatements))
	}
	for _, want := range []string{
		"PRIMARY KEY (`spider`, `req_id`)",
		"`fingerprint` VARCHAR(128)     NOT NULL DEFAULT ''",
		"(`spider`, `priority`, `ready_at`, `seq`)",
		"(`spider`, `state`, `lease_until`)",
		"(`spider`, `fingerprint`)",
		"(`spider`, `bucket_key`)",
	} {
		if !strings.Contains(myExec.execs[0].SQL, want) {
			t.Fatalf("MySQL frontier requests DDL missing %s", want)
		}
	}
	if strings.Contains(myExec.execs[0].SQL, "(`spider`, `state`, `ready_at`, `priority`, `seq`)") {
		t.Fatalf("MySQL frontier DDL must not retain filesort-inducing ready index")
	}
	if !strings.Contains(myExec.execs[1].SQL, "PRIMARY KEY (`spider`, `bucket_key`)") {
		t.Fatalf("MySQL frontier buckets DDL missing PK: %s", myExec.execs[1].SQL)
	}
	if err := EnsureMySQLFrontierSchema(ctx, nil); err == nil {
		t.Fatal("expected error for nil MySQL executor")
	}
}

func TestFrontier_ConstructorValidation(t *testing.T) {
	if _, err := NewPostgresFrontier(nil, "shop"); err == nil {
		t.Fatal("expected error for nil PG executor")
	}
	if _, err := NewPostgresFrontier(&fakePGExec{}, "shop", WithFrontierTable("bad;table")); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("PG bad table err = %v, want ErrInvalidIdentifier", err)
	}
	if _, err := NewPostgresFrontier(&fakePGExec{}, "shop", WithFrontierBucketsTable("bad;buckets")); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("PG bad buckets table err = %v, want ErrInvalidIdentifier", err)
	}

	if _, err := NewMySQLFrontier(nil, "shop"); err == nil {
		t.Fatal("expected error for nil MySQL executor")
	}
	if _, err := NewMySQLFrontier(&voidCloseSQLExec{}, "shop"); err == nil {
		t.Fatal("expected error for non-tx MySQL executor")
	}
	if _, err := NewMySQLFrontier(&fakeSQLExec{}, "shop", WithFrontierTable("bad`table")); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("MySQL bad table err = %v, want ErrInvalidIdentifier", err)
	}
	if _, err := NewMySQLFrontier(&fakeSQLExec{}, "shop", WithFrontierBucketsTable("bad`buckets")); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("MySQL bad buckets table err = %v, want ErrInvalidIdentifier", err)
	}

	pgF, err := NewPostgresFrontier(&fakePGExec{}, "shop",
		WithFrontierTable("crawl.reqs"),
		WithFrontierBucketsTable("crawl.bkts"),
	)
	if err != nil {
		t.Fatalf("NewPostgresFrontier custom tables: %v", err)
	}
	if !strings.Contains(pgF.cooldownSQL, `WHERE EXCLUDED."cooldown_until" > b."cooldown_until"`) {
		t.Fatalf("PG cooldownSQL missing conditional WHERE guard: %s", pgF.cooldownSQL)
	}
	if !strings.Contains(pgF.extendSQL, `GREATEST(COALESCE("lease_until", $1), $1)`) {
		t.Fatalf("PG extendSQL missing monotonic GREATEST: %s", pgF.extendSQL)
	}

	// Verify MySQL popUpdateSQL evaluates failures BEFORE setting state = 1,
	// cooldownSQL uses CAST(? AS DATETIME(6)), and extendSQL is monotonic.
	myF, err := NewMySQLFrontier(&fakeSQLExec{}, "shop",
		WithFrontierTable("crawl.reqs"),
		WithFrontierBucketsTable("crawl.bkts"),
		WithFrontierDefaultLeaseTTL(45*time.Second),
	)
	if err != nil {
		t.Fatalf("NewMySQLFrontier custom tables: %v", err)
	}
	if strings.Index(myF.popUpdateSQL, "`failures` = CASE") > strings.Index(myF.popUpdateSQL, "`state` = 1,") {
		t.Fatalf("MySQL popUpdateSQL must assign failures before state=1: %s", myF.popUpdateSQL)
	}
	if !strings.Contains(myF.popSelectSQL, "`crawl`.`reqs`") || !strings.Contains(myF.popSelectSQL, "`crawl`.`bkts`") {
		t.Fatalf("MySQL custom table names not quoted properly: %s", myF.popSelectSQL)
	}
	if strings.Contains(myF.cooldownSQL, "AS incoming") || strings.Contains(myF.cooldownSQL, "VALUES(") {
		t.Fatalf("MySQL cooldownSQL must avoid AS incoming and VALUES(): %s", myF.cooldownSQL)
	}
	if !strings.Contains(myF.cooldownSQL, "CAST(? AS DATETIME(6))") {
		t.Fatalf("MySQL cooldownSQL missing CAST(? AS DATETIME(6)): %s", myF.cooldownSQL)
	}
	if !strings.Contains(myF.extendSQL, "GREATEST(COALESCE(`lease_until`, CAST(? AS DATETIME(6))), CAST(? AS DATETIME(6)))") {
		t.Fatalf("MySQL extendSQL missing monotonic GREATEST: %s", myF.extendSQL)
	}
}

func TestFrontier_TestkitConformance(t *testing.T) {
	t.Run("Postgres", func(t *testing.T) {
		testkit.RunFrontierConformance(t, func(t *testing.T) anansi.Frontier {
			t.Helper()
			db := newMemFrontierDB()
			f, err := NewPostgresFrontier(&statefulPGFrontierExec{db: db}, "conformance")
			if err != nil {
				t.Fatalf("NewPostgresFrontier: %v", err)
			}
			return f
		})
	})
	t.Run("MySQL", func(t *testing.T) {
		testkit.RunFrontierConformance(t, func(t *testing.T) anansi.Frontier {
			t.Helper()
			db := newMemFrontierDB()
			f, err := NewMySQLFrontier(&statefulMySQLFrontierExec{db: db, clientFoundRowsFalse: true}, "conformance")
			if err != nil {
				t.Fatalf("NewMySQLFrontier: %v", err)
			}
			return f
		})
	})
}

func TestFrontier_Conformance(t *testing.T) {
	backends := []struct {
		name  string
		build func(t *testing.T, db *memFrontierDB, spider string, opts ...FrontierOption) sqlFrontierUnderTest
	}{
		{
			name: "Postgres",
			build: func(t *testing.T, db *memFrontierDB, spider string, opts ...FrontierOption) sqlFrontierUnderTest {
				t.Helper()
				f, err := NewPostgresFrontier(&statefulPGFrontierExec{db: db}, spider, opts...)
				if err != nil {
					t.Fatalf("NewPostgresFrontier: %v", err)
				}
				return f
			},
		},
		{
			name: "MySQL",
			build: func(t *testing.T, db *memFrontierDB, spider string, opts ...FrontierOption) sqlFrontierUnderTest {
				t.Helper()
				f, err := NewMySQLFrontier(&statefulMySQLFrontierExec{db: db, clientFoundRowsFalse: true}, spider, opts...)
				if err != nil {
					t.Fatalf("NewMySQLFrontier: %v", err)
				}
				return f
			},
		},
	}

	for _, b := range backends {
		t.Run(b.name, func(t *testing.T) {
			t.Run("PriorityAndFIFO", func(t *testing.T) {
				ctx := context.Background()
				db := newMemFrontierDB()
				now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
				f := b.build(t, db, "shop", WithFrontierClock(func() time.Time { return now }))

				prios := []int{math.MaxInt, 10, 0, -100, math.MinInt}
				reqs := make([]*anansi.Request, 0, len(prios))
				for i, p := range prios {
					reqs = append(reqs, anansi.NewRequest(
						fmt.Sprintf("https://prio.example.com/%d", i),
						anansi.WithBucketKey("prio"),
						anansi.WithPriority(p),
					))
				}
				n, err := f.PushBatchWithCount(ctx, reqs)
				if err != nil || n != len(prios) {
					t.Fatalf("PushBatchWithCount = (%d, %v), want (%d, nil)", n, err, len(prios))
				}

				leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: len(prios), LeaseTTL: 5 * time.Second})
				if err != nil || len(leases) != len(prios) {
					t.Fatalf("PopBatch = (%d, %v)", len(leases), err)
				}
				wantOrder := []int{math.MinInt, -100, 0, 10, math.MaxInt}
				for i, want := range wantOrder {
					if leases[i].Request.Priority != want {
						t.Fatalf("lease[%d].Priority = %d, want %d", i, leases[i].Request.Priority, want)
					}
					if leases[i].Deliveries != 1 || leases[i].Failures != 0 {
						t.Fatalf("lease[%d] counters = (del=%d fail=%d), want (1, 0)", i, leases[i].Deliveries, leases[i].Failures)
					}
				}
				if err := f.AckBatch(ctx, leases); err != nil {
					t.Fatalf("AckBatch: %v", err)
				}

				// Strict FIFO via seq within equal priority.
				const fifoN = 6
				for i := range fifoN {
					if err := f.PushBatch(ctx, []*anansi.Request{
						anansi.NewRequest(fmt.Sprintf("https://fifo.example.com/%d", i), anansi.WithBucketKey("fifo")),
					}); err != nil {
						t.Fatalf("PushBatch(fifo %d): %v", i, err)
					}
				}
				fifoLeases, err := f.PopBatch(ctx, anansi.PopParams{Limit: fifoN, LeaseTTL: 5 * time.Second})
				if err != nil || len(fifoLeases) != fifoN {
					t.Fatalf("PopBatch(fifo) = (%d, %v)", len(fifoLeases), err)
				}
				for i := range fifoN {
					wantURL := fmt.Sprintf("https://fifo.example.com/%d", i)
					if fifoLeases[i].Request.URL != wantURL {
						t.Fatalf("fifo[%d].URL = %q, want %q", i, fifoLeases[i].Request.URL, wantURL)
					}
				}
			})

			t.Run("PushBatchWithCount_DedupAndPolicy", func(t *testing.T) {
				ctx := context.Background()
				db := newMemFrontierDB()
				f := b.build(t, db, "shop", WithFrontierPolicy(staticBucketPolicy{bucket: "policy-bucket"}))

				r1 := anansi.NewRequest("https://a.example.com/1")
				r1.ID = "req-1"
				r1Dup := anansi.NewRequest("https://a.example.com/1-dup")
				r1Dup.ID = "req-1"
				r2 := anansi.NewRequest("https://a.example.com/2") // empty ID -> UUIDv7 auto-assigned

				n, err := f.PushBatchWithCount(ctx, []*anansi.Request{nil, r1, r1Dup, r2})
				if err != nil || n != 2 {
					t.Fatalf("first PushBatchWithCount = (%d, %v), want (2, nil)", n, err)
				}
				// Re-pushing existing req-1 + one new req-3 -> only 1 inserted.
				r3 := anansi.NewRequest("https://a.example.com/3")
				r3.ID = "req-3"
				n, err = f.PushBatchWithCount(ctx, []*anansi.Request{r1, r3})
				if err != nil || n != 1 {
					t.Fatalf("second PushBatchWithCount = (%d, %v), want (1, nil)", n, err)
				}

				leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 10})
				if err != nil || len(leases) != 3 {
					t.Fatalf("PopBatch = (%d, %v), want 3", len(leases), err)
				}
				for _, l := range leases {
					if l.ID == "" || l.Request.ID != l.ID {
						t.Fatalf("expected non-empty matching ID: lease=%q req=%q", l.ID, l.Request.ID)
					}
					if l.BucketKey != "policy-bucket" || l.Request.BucketKey != "policy-bucket" {
						t.Fatalf("expected policy-bucket, got lease=%q req=%q", l.BucketKey, l.Request.BucketKey)
					}
				}
			})

			t.Run("PopBatch_SkipLockedConcurrency", func(t *testing.T) {
				ctx := context.Background()
				db := newMemFrontierDB()
				f := b.build(t, db, "shop")

				r1 := anansi.NewRequest("https://lock.example.com/1", anansi.WithPriority(1))
				r1.ID = "lock-1"
				r2 := anansi.NewRequest("https://lock.example.com/2", anansi.WithPriority(2))
				r2.ID = "lock-2"
				if _, err := f.PushBatchWithCount(ctx, []*anansi.Request{r1, r2}); err != nil {
					t.Fatalf("PushBatchWithCount: %v", err)
				}

				// Hold tx1 right after SELECT ... FOR UPDATE SKIP LOCKED while tx2 pops.
				lockedCh := make(chan struct{})
				releaseCh := make(chan struct{})
				var firstHook atomic.Bool
				db.onSelectLocked = func(_ int64, pickedIDs []string) {
					if len(pickedIDs) == 1 && firstHook.CompareAndSwap(false, true) {
						close(lockedCh)
						<-releaseCh
					}
				}

				var (
					wg       sync.WaitGroup
					leases1  []anansi.Lease
					err1     error
					leases2  []anansi.Lease
					err2     error
				)
				wg.Go(func() {
					leases1, err1 = f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second})
				})
				<-lockedCh
				leases2, err2 = f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second})
				close(releaseCh)
				wg.Wait()

				if err1 != nil || len(leases1) != 1 || leases1[0].ID != "lock-1" {
					t.Fatalf("tx1 pop = (%+v, %v), want lock-1", leases1, err1)
				}
				if err2 != nil || len(leases2) != 1 || leases2[0].ID != "lock-2" {
					t.Fatalf("tx2 SKIP LOCKED pop = (%+v, %v), want lock-2", leases2, err2)
				}
			})

			t.Run("FencingTokensAndExpiredLeaseReclaim", func(t *testing.T) {
				ctx := context.Background()
				db := newMemFrontierDB()
				now := time.Date(2026, 12, 25, 11, 0, 0, 0, time.UTC)
				f := b.build(t, db, "shop", WithFrontierClock(func() time.Time { return now }))

				req := anansi.NewRequest("https://fence.example.com/1", anansi.WithBucketKey("fence"))
				req.ID = "fence-1"
				if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
					t.Fatalf("PushBatch: %v", err)
				}

				first, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second})
				if err != nil || len(first) != 1 {
					t.Fatalf("PopBatch(1) = (%d, %v)", len(first), err)
				}
				stale := first[0]
				if stale.Deliveries != 1 || stale.Failures != 0 {
					t.Fatalf("first lease = %+v", stale)
				}

				// Extend before expiry keeps lease alive past original deadline.
				now = now.Add(8 * time.Second)
				if err := f.ExtendBatch(ctx, []anansi.Lease{stale}, 20*time.Second); err != nil {
					t.Fatalf("ExtendBatch(active): %v", err)
				}
				now = now.Add(5 * time.Second) // t+13s, still within extended t+28s
				if none, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1}); err != nil || len(none) != 0 {
					t.Fatalf("expected 0 leases before extended expiry, got (%d, %v)", len(none), err)
				}

				// Advance past extended lease deadline -> reclaim!
				now = now.Add(20 * time.Second)
				reclaimed, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 30 * time.Second})
				if err != nil || len(reclaimed) != 1 {
					t.Fatalf("PopBatch(reclaim) = (%d, %v)", len(reclaimed), err)
				}
				active := reclaimed[0]
				if active.Token == stale.Token {
					t.Fatalf("reclaimed lease reused stale token %q", stale.Token)
				}
				if active.Deliveries != 2 || active.Failures != 1 {
					t.Fatalf("reclaimed counters = (del=%d fail=%d), want (2, 1)", active.Deliveries, active.Failures)
				}

				// Invariant 2: stale token MUST fail with ErrLeaseLost on Extend, Ack, Nack.
				if err := f.ExtendBatch(ctx, []anansi.Lease{stale}, time.Minute); !errors.Is(err, anansi.ErrLeaseLost) {
					t.Fatalf("ExtendBatch(stale) = %v, want ErrLeaseLost", err)
				}
				if err := f.AckBatch(ctx, []anansi.Lease{stale}); !errors.Is(err, anansi.ErrLeaseLost) {
					t.Fatalf("AckBatch(stale) = %v, want ErrLeaseLost", err)
				}
				for _, action := range []anansi.NackAction{anansi.NackDefer, anansi.NackRetry, anansi.NackDeadLetter} {
					if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: stale, Action: action}}); !errors.Is(err, anansi.ErrLeaseLost) {
						t.Fatalf("NackBatch(stale, action=%d) = %v, want ErrLeaseLost", action, err)
					}
				}
				// Empty token also rejected.
				if err := f.AckBatch(ctx, []anansi.Lease{{ID: active.ID, Token: ""}}); !errors.Is(err, anansi.ErrLeaseLost) {
					t.Fatalf("AckBatch(empty token) = %v, want ErrLeaseLost", err)
				}

				// Active lease MUST remain untouched and succeed even when paired with stale lease in same AckBatch.
				if err := f.AckBatch(ctx, []anansi.Lease{stale, active}); !errors.Is(err, anansi.ErrLeaseLost) {
					t.Fatalf("AckBatch(mixed stale+active) = %v, want ErrLeaseLost", err)
				}
				// Active lease was acked, so second Ack returns ErrLeaseLost and queue is drained.
				if err := f.AckBatch(ctx, []anansi.Lease{active}); !errors.Is(err, anansi.ErrLeaseLost) {
					t.Fatalf("AckBatch(double) = %v, want ErrLeaseLost", err)
				}
				if st, err := f.Stats(ctx); err != nil || st.Ready != 0 || st.InFlight != 0 {
					t.Fatalf("Stats after mixed Ack = (%+v, %v), want drained", st, err)
				}
			})

			t.Run("NackDefer_NackRetry_NackDeadLetter", func(t *testing.T) {
				ctx := context.Background()
				db := newMemFrontierDB()
				now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
				f := b.build(t, db, "shop", WithFrontierClock(func() time.Time { return now }))

				req := anansi.NewRequest("https://nack.example.com/1", anansi.WithBucketKey("b1"), anansi.WithPriority(10))
				req.ID = "nack-1"
				if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
					t.Fatalf("PushBatch: %v", err)
				}

				// Invariant 3: 3 consecutive NackDefers preserve Failures == 0.
				for attempt := 1; attempt <= 3; attempt++ {
					leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second})
					if err != nil || len(leases) != 1 {
						t.Fatalf("defer attempt %d PopBatch = (%d, %v)", attempt, len(leases), err)
					}
					if leases[0].Failures != 0 || leases[0].Deliveries != attempt {
						t.Fatalf("attempt %d counters = (fail=%d del=%d), want (0, %d)", attempt, leases[0].Failures, leases[0].Deliveries, attempt)
					}
					delay := time.Duration(0)
					if attempt == 2 {
						delay = 5 * time.Second
					}
					if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: leases[0], Action: anansi.NackDefer, Delay: delay}}); err != nil {
						t.Fatalf("NackDefer: %v", err)
					}
					if delay > 0 {
						if early, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1}); err != nil || len(early) != 0 {
							t.Fatalf("delayed defer popped early: (%d, %v)", len(early), err)
						}
						now = now.Add(delay)
					}
				}

				// NackRetry with mutated request increments Failures and updates payload/bucket/priority.
				leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second})
				if err != nil || len(leases) != 1 {
					t.Fatalf("PopBatch before retry: (%d, %v)", len(leases), err)
				}
				mut := leases[0].Request.CloneForAttempt()
				mut.URL = "https://retry.example.com/v2"
				mut.BucketKey = "b2"
				mut.Priority = -5
				leases[0].Request = mut
				if err := f.NackBatch(ctx, []anansi.NackDecision{{
					Lease:  leases[0],
					Action: anansi.NackRetry,
					Delay:  3 * time.Second,
				}}); err != nil {
					t.Fatalf("NackRetry: %v", err)
				}
				now = now.Add(3 * time.Second)
				retried, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second})
				if err != nil || len(retried) != 1 {
					t.Fatalf("PopBatch after retry: (%d, %v)", len(retried), err)
				}
				if retried[0].Failures != 1 || retried[0].BucketKey != "b2" || retried[0].Request.URL != "https://retry.example.com/v2" || retried[0].Request.Priority != -5 {
					t.Fatalf("retried lease mismatch: %+v req=%+v", retried[0], retried[0].Request)
				}

				// NackRetry with nil Lease.Request preserves existing payload and increments Failures again.
				retried[0].Request = nil
				if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: retried[0], Action: anansi.NackRetry}}); err != nil {
					t.Fatalf("NackRetry(nil req): %v", err)
				}
				retried2, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second})
				if err != nil || len(retried2) != 1 || retried2[0].Failures != 2 || retried2[0].Request.URL != "https://retry.example.com/v2" {
					t.Fatalf("retried2 mismatch: %+v err=%v", retried2, err)
				}

				// NackDeadLetter removes row permanently.
				if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: retried2[0], Action: anansi.NackDeadLetter}}); err != nil {
					t.Fatalf("NackDeadLetter: %v", err)
				}
				st, err := f.Stats(ctx)
				if err != nil || st.Ready != 0 || st.InFlight != 0 || st.Buckets != 0 {
					t.Fatalf("Stats after NackDeadLetter = (%+v, %v), want all zeros", st, err)
				}
			})

			t.Run("CooldownBucket_And_Stats_And_Isolation", func(t *testing.T) {
				ctx := context.Background()
				db := newMemFrontierDB()
				now := time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC)
				f := b.build(t, db, "shop", WithFrontierClock(func() time.Time { return now }))
				other := b.build(t, db, "news", WithFrontierClock(func() time.Time { return now }))

				if err := f.PushBatch(ctx, []*anansi.Request{
					anansi.NewRequest("https://slow.example.com/1", anansi.WithBucketKey("slow")),
					anansi.NewRequest("https://fast.example.com/1", anansi.WithBucketKey("fast")),
					anansi.NewRequest("https://fast.example.com/2", anansi.WithBucketKey("fast")),
				}); err != nil {
					t.Fatalf("PushBatch(shop): %v", err)
				}
				if err := other.PushBatch(ctx, []*anansi.Request{
					anansi.NewRequest("https://other.example.com/1", anansi.WithBucketKey("other")),
				}); err != nil {
					t.Fatalf("PushBatch(news): %v", err)
				}

				// Stats before pop: 3 ready, 0 inflight, 2 buckets (spider-isolated).
				st, err := f.Stats(ctx)
				if err != nil || st.Ready != 3 || st.InFlight != 0 || st.Buckets != 2 {
					t.Fatalf("Stats(initial) = (%+v, %v), want Ready=3 InFlight=0 Buckets=2", st, err)
				}

				// Cooldown "slow" for 30s; shorter 5s cooldown must NOT shorten it or overwrite updated_at; past cooldown is no-op.
				cooldownEnd := now.Add(30 * time.Second)
				if err := f.CooldownBucket(ctx, "slow", cooldownEnd); err != nil {
					t.Fatalf("CooldownBucket(30s): %v", err)
				}
				now = now.Add(2 * time.Second)
				if err := f.CooldownBucket(ctx, "slow", now.Add(5*time.Second)); err != nil {
					t.Fatalf("CooldownBucket(shorter): %v", err)
				}
				bRow, ok := db.bucketRow("shop", "slow")
				if !ok || !bRow.cooldownUntil.Equal(cooldownEnd) || bRow.updatedAt.Equal(now) {
					t.Fatalf("shorter CooldownBucket altered row: %+v", bRow)
				}
				if err := f.CooldownBucket(ctx, "fast", now.Add(-time.Second)); err != nil {
					t.Fatalf("CooldownBucket(past): %v", err)
				}

				// Pop during cooldown: only "fast" rows pop.
				leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 10, LeaseTTL: 10 * time.Second})
				if err != nil || len(leases) != 2 {
					t.Fatalf("PopBatch(during cooldown) = (%d, %v), want 2", len(leases), err)
				}
				for _, l := range leases {
					if l.BucketKey != "fast" {
						t.Fatalf("unexpected cooled bucket popped: %q", l.BucketKey)
					}
				}

				// Stats while fast is exclusively in-flight: Ready=1, InFlight=2, Buckets=1 (only slow has ready rows).
				st, err = f.Stats(ctx)
				if err != nil || st.Ready != 1 || st.InFlight != 2 || st.Buckets != 1 {
					t.Fatalf("Stats(inflight) = (%+v, %v), want Ready=1 InFlight=2 Buckets=1", st, err)
				}

				// Advance 15s: fast leases expire -> Stats counts expired state=1 as Ready!
				now = now.Add(15 * time.Second)
				st, err = f.Stats(ctx)
				if err != nil || st.Ready != 3 || st.InFlight != 0 || st.Buckets != 2 {
					t.Fatalf("Stats(expired) = (%+v, %v), want Ready=3 InFlight=0 Buckets=2", st, err)
				}

				// Slow bucket still cooled at t+15s (< t+30s).
				repop, err := f.PopBatch(ctx, anansi.PopParams{Limit: 10, LeaseTTL: 10 * time.Second})
				if err != nil || len(repop) != 2 {
					t.Fatalf("PopBatch(t+15s) = (%d, %v), want 2 fast rows", len(repop), err)
				}
				if err := f.AckBatch(ctx, repop); err != nil {
					t.Fatalf("AckBatch(fast): %v", err)
				}

				// Advance to t+30s: slow bucket cooldown elapsed and pops.
				now = cooldownEnd
				slowLeases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 5, LeaseTTL: 10 * time.Second})
				if err != nil || len(slowLeases) != 1 || slowLeases[0].BucketKey != "slow" {
					t.Fatalf("PopBatch(after cooldown) = (%+v, %v), want 1 slow lease", slowLeases, err)
				}
				if err := f.AckBatch(ctx, slowLeases); err != nil {
					t.Fatalf("AckBatch(slow): %v", err)
				}

				// Other spider still has its 1 untouched request.
				otherSt, err := other.Stats(ctx)
				if err != nil || otherSt.Ready != 1 {
					t.Fatalf("other spider Stats = (%+v, %v), want Ready=1", otherSt, err)
				}
			})

			t.Run("CloseNonOwningAndFailClosed", func(t *testing.T) {
				ctx := context.Background()
				db := newMemFrontierDB()
				f := b.build(t, db, "shop")

				if err := f.Close(); err != nil {
					t.Fatalf("Close(1): %v", err)
				}
				if err := f.Close(); err != nil {
					t.Fatalf("Close(2): %v", err)
				}
				if db.closed {
					t.Fatal("Frontier.Close() must NOT close caller-owned DB executor")
				}
				if _, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest("https://a.test")}); !errors.Is(err, anansi.ErrFrontierClosed) {
					t.Fatalf("PushBatchWithCount after Close = %v, want ErrFrontierClosed", err)
				}
				if _, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1}); !errors.Is(err, anansi.ErrFrontierClosed) {
					t.Fatalf("PopBatch after Close = %v, want ErrFrontierClosed", err)
				}
				if err := f.ExtendBatch(ctx, []anansi.Lease{{ID: "1", Token: "t"}}, time.Second); !errors.Is(err, anansi.ErrFrontierClosed) {
					t.Fatalf("ExtendBatch after Close = %v, want ErrFrontierClosed", err)
				}
				if err := f.AckBatch(ctx, []anansi.Lease{{ID: "1", Token: "t"}}); !errors.Is(err, anansi.ErrFrontierClosed) {
					t.Fatalf("AckBatch after Close = %v, want ErrFrontierClosed", err)
				}
				if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: anansi.Lease{ID: "1", Token: "t"}}}); !errors.Is(err, anansi.ErrFrontierClosed) {
					t.Fatalf("NackBatch after Close = %v, want ErrFrontierClosed", err)
				}
				if err := f.CooldownBucket(ctx, "b", time.Now().Add(time.Minute)); !errors.Is(err, anansi.ErrFrontierClosed) {
					t.Fatalf("CooldownBucket after Close = %v, want ErrFrontierClosed", err)
				}
				if _, err := f.Stats(ctx); !errors.Is(err, anansi.ErrFrontierClosed) {
					t.Fatalf("Stats after Close = %v, want ErrFrontierClosed", err)
				}
			})

			t.Run("ConcurrentStress", func(t *testing.T) {
				ctx := context.Background()
				db := newMemFrontierDB()
				f := b.build(t, db, "stress")

				const totalReqs = 80
				var acked atomic.Int64
				var wg sync.WaitGroup

				// Producers.
				for p := range 4 {
					wg.Go(func() {
						batch := make([]*anansi.Request, 0, totalReqs/4)
						for i := range totalReqs / 4 {
							r := anansi.NewRequest(
								fmt.Sprintf("https://stress.example.com/%d/%d", p, i),
								anansi.WithBucketKey(fmt.Sprintf("b%d", i%4)),
								anansi.WithPriority(i%5),
							)
							r.ID = fmt.Sprintf("req-%d-%d", p, i)
							batch = append(batch, r)
						}
						if _, err := f.PushBatchWithCount(ctx, batch); err != nil {
							t.Errorf("producer %d PushBatchWithCount: %v", p, err)
						}
					})
				}

				// Consumers racing to pop, extend, defer once, and ack.
				for w := range 6 {
					wg.Go(func() {
						for range 120 {
							if acked.Load() >= totalReqs {
								return
							}
							leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 3, LeaseTTL: 5 * time.Second})
							if err != nil {
								t.Errorf("worker %d PopBatch: %v", w, err)
								return
							}
							if len(leases) == 0 {
								_, _ = f.Stats(ctx)
								time.Sleep(time.Millisecond)
								continue
							}
							for _, l := range leases {
								if l.Deliveries == 1 && (w%2 == 0) {
									if err := f.ExtendBatch(ctx, []anansi.Lease{l}, 10*time.Second); err != nil {
										t.Errorf("ExtendBatch: %v", err)
									}
									if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: l, Action: anansi.NackDefer}}); err != nil {
										t.Errorf("NackDefer: %v", err)
									}
									continue
								}
								if l.Failures != 0 {
									t.Errorf("Invariant 3 violated under concurrency: Failures=%d", l.Failures)
								}
								if err := f.AckBatch(ctx, []anansi.Lease{l}); err != nil {
									t.Errorf("AckBatch: %v", err)
									continue
								}
								acked.Add(1)
							}
						}
					})
				}
				wg.Wait()

				if acked.Load() != totalReqs {
					t.Fatalf("acked = %d, want %d", acked.Load(), totalReqs)
				}
				st, err := f.Stats(ctx)
				if err != nil || st.Ready != 0 || st.InFlight != 0 {
					t.Fatalf("final Stats = (%+v, %v), want drained", st, err)
				}
			})

			t.Run("SubMicrosecondDeadlinesAndMonotonicExtend", func(t *testing.T) {
				ctx := context.Background()
				db := newMemFrontierDB()
				now := time.Date(2026, 12, 25, 14, 0, 0, 0, time.UTC)
				f := b.build(t, db, "micro", WithFrontierClock(func() time.Time { return now }))

				req := anansi.NewRequest("https://micro.example.com/1", anansi.WithBucketKey("micro-bkt"))
				if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
					t.Fatalf("PushBatch: %v", err)
				}

				// 1. Sub-microsecond LeaseTTL (500ns) must ceiling to +1us and stay in-flight at now.
				leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 500 * time.Nanosecond})
				if err != nil || len(leases) != 1 {
					t.Fatalf("PopBatch(500ns): (%d, %v)", len(leases), err)
				}
				if again, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1}); err != nil || len(again) != 0 {
					t.Fatalf("500ns lease expired prematurely: (%d, %v)", len(again), err)
				}

				// 2. Extend to 30s, then attempt shorter 500ns extend at the same instant:
				//    monotonic GREATEST must preserve the 30s lease AND not falsely return ErrLeaseLost!
				if err := f.ExtendBatch(ctx, leases, 30*time.Second); err != nil {
					t.Fatalf("ExtendBatch(30s): %v", err)
				}
				if err := f.ExtendBatch(ctx, leases, 500*time.Nanosecond); err != nil {
					t.Fatalf("ExtendBatch(shorter 500ns) = %v, want nil", err)
				}
				now = now.Add(20 * time.Second)
				if again, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1}); err != nil || len(again) != 0 {
					t.Fatalf("shorter ExtendBatch shortened 30s lease: (%d, %v)", len(again), err)
				}

				// 3. Sub-microsecond NackDefer Delay (500ns) must not become eligible at now.
				if err := f.NackBatch(ctx, []anansi.NackDecision{{
					Lease:  leases[0],
					Action: anansi.NackDefer,
					Delay:  500 * time.Nanosecond,
				}}); err != nil {
					t.Fatalf("NackDefer(500ns): %v", err)
				}
				if early, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1}); err != nil || len(early) != 0 {
					t.Fatalf("500ns NackDefer popped prematurely: (%d, %v)", len(early), err)
				}
				now = now.Add(time.Microsecond)

				// 4. Sub-microsecond CooldownBucket (500ns) must block PopBatch at now.
				if err := f.CooldownBucket(ctx, "micro-bkt", now.Add(500*time.Nanosecond)); err != nil {
					t.Fatalf("CooldownBucket(500ns): %v", err)
				}
				if cooled, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1}); err != nil || len(cooled) != 0 {
					t.Fatalf("500ns CooldownBucket expired prematurely: (%d, %v)", len(cooled), err)
				}
				now = now.Add(time.Microsecond)
				ready, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: time.Second})
				if err != nil || len(ready) != 1 {
					t.Fatalf("PopBatch after 1us cooldown: (%d, %v)", len(ready), err)
				}
				if err := f.AckBatch(ctx, ready); err != nil {
					t.Fatalf("AckBatch: %v", err)
				}
			})

			t.Run("FilterRepeatToggle_CustomBucketPreservation_AndFingerprintErrors", func(t *testing.T) {
				ctx := context.Background()
				db := newMemFrontierDB()
				f := b.build(t, db, "fp")

				// Invalid URL with FilterRepeat=true propagates Fingerprint() error.
				badReq := anansi.NewRequest("://bad url")
				if _, err := f.PushBatchWithCount(ctx, []*anansi.Request{badReq}); err == nil {
					t.Fatal("expected Fingerprint() error for invalid URL")
				}

				// FilterRepeat=false allows duplicate URLs with distinct req_ids.
				r1 := anansi.NewRequest("https://repeat.example.com/same", anansi.WithFilterRepeat(false), anansi.WithBucketKey("custom-bkt"))
				r2 := anansi.NewRequest("https://repeat.example.com/same", anansi.WithFilterRepeat(false), anansi.WithBucketKey("custom-bkt"))
				n, err := f.PushBatchWithCount(ctx, []*anansi.Request{r1, r2})
				if err != nil || n != 2 {
					t.Fatalf("PushBatchWithCount(FilterRepeat=false) = (%d, %v), want (2, nil)", n, err)
				}

				// NackRetry with unchanged URL must preserve explicit custom BucketKey.
				leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second})
				if err != nil || len(leases) != 1 {
					t.Fatalf("PopBatch: (%d, %v)", len(leases), err)
				}
				mutSameURL := leases[0].Request.CloneForAttempt()
				mutSameURL.Priority = -10
				leases[0].Request = mutSameURL
				if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: leases[0], Action: anansi.NackRetry}}); err != nil {
					t.Fatalf("NackRetry(same URL): %v", err)
				}
				repop, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second})
				if err != nil || len(repop) != 1 || repop[0].BucketKey != "custom-bkt" {
					t.Fatalf("custom BucketKey clobbered on same-URL NackRetry: %+v err=%v", repop, err)
				}
				if err := f.AckBatch(ctx, repop); err != nil {
					t.Fatalf("AckBatch: %v", err)
				}
			})
		})
	}
}

func TestMySQLFrontier_ClientFoundRowsFalse_PushSort_AndDeadlockRetry(t *testing.T) {
	ctx := context.Background()
	db := newMemFrontierDB()
	exec := &statefulMySQLFrontierExec{db: db, clientFoundRowsFalse: true}
	now := time.Date(2026, 12, 25, 15, 0, 0, 0, time.UTC)
	f, err := NewMySQLFrontier(exec, "my-extra", WithFrontierClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewMySQLFrontier: %v", err)
	}

	// 1. Multi-row push sorts rows by req_id ascending to prevent lock-order inversions.
	rZ := anansi.NewRequest("https://sort.example.com/z", anansi.WithID("z-3"))
	rA := anansi.NewRequest("https://sort.example.com/a", anansi.WithID("a-1"))
	rM := anansi.NewRequest("https://sort.example.com/m", anansi.WithID("m-2"))
	n, err := f.PushBatchWithCount(ctx, []*anansi.Request{rZ, rA, rM})
	if err != nil || n != 3 {
		t.Fatalf("PushBatchWithCount = (%d, %v), want (3, nil)", n, err)
	}
	wantOrder := []string{"a-1", "m-2", "z-3"}
	if len(db.lastPushIDs) != 3 || db.lastPushIDs[0] != wantOrder[0] || db.lastPushIDs[1] != wantOrder[1] || db.lastPushIDs[2] != wantOrder[2] {
		t.Fatalf("MySQL push req_id order = %v, want %v", db.lastPushIDs, wantOrder)
	}

	// 2. clientFoundRows=false: unchanged lease_until + updated_at returns 0 affected rows,
	//    triggers extendCheckSQL, and succeeds while stale token still returns ErrLeaseLost.
	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 30 * time.Second})
	if err != nil || len(leases) != 1 {
		t.Fatalf("PopBatch: (%d, %v)", len(leases), err)
	}
	beforeChecks := db.extendChecks
	if err := f.ExtendBatch(ctx, leases, 10*time.Second); err != nil {
		t.Fatalf("ExtendBatch(unchanged under clientFoundRows=false) = %v, want nil", err)
	}
	if db.extendChecks != beforeChecks+1 {
		t.Fatalf("expected extendCheckSQL verification call, got delta=%d", db.extendChecks-beforeChecks)
	}
	stale := leases[0]
	stale.Token = "wrong-token"
	if err := f.ExtendBatch(ctx, []anansi.Lease{stale}, 10*time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("ExtendBatch(stale under clientFoundRows=false) = %v, want ErrLeaseLost", err)
	}

	// 3. Transient InnoDB deadlock (1213) / lock-wait timeout (1205) retries succeed across all write/tx ops.
	deadlockErr := &mysql.MySQLError{Number: mysqlErrLockDeadlock, Message: "Deadlock found"}
	lockWaitErr := &mysql.MySQLError{Number: mysqlErrLockWaitTimeout, Message: "Lock wait timeout"}

	// PushBatchWithCount (with FilterRepeat=true tx path)
	exec.failErr = []error{deadlockErr}
	if n, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest("https://retry.example.com/fp")}); err != nil || n != 1 {
		t.Fatalf("PushBatchWithCount(fp) after 1213 = (%d, %v), want (1, nil)", n, err)
	}
	// PushBatchWithCount (with FilterRepeat=false non-tx path)
	exec.failErr = []error{lockWaitErr}
	if n, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest("https://retry.example.com/nofp", anansi.WithFilterRepeat(false))}); err != nil || n != 1 {
		t.Fatalf("PushBatchWithCount(nofp) after 1205 = (%d, %v), want (1, nil)", n, err)
	}
	// PopBatch
	exec.failErr = []error{deadlockErr}
	popped, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second})
	if err != nil || len(popped) != 1 {
		t.Fatalf("PopBatch after 1213 = (%d, %v), want (1, nil)", len(popped), err)
	}
	// ExtendBatch
	exec.failErr = []error{lockWaitErr}
	if err := f.ExtendBatch(ctx, popped, 10*time.Second); err != nil {
		t.Fatalf("ExtendBatch after 1205: %v", err)
	}
	// NackBatch
	exec.failErr = []error{deadlockErr}
	if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: popped[0], Action: anansi.NackDefer}}); err != nil {
		t.Fatalf("NackBatch after 1213: %v", err)
	}
	// AckBatch
	exec.failErr = []error{lockWaitErr}
	if err := f.AckBatch(ctx, leases); err != nil {
		t.Fatalf("AckBatch after 1205: %v", err)
	}
	// CooldownBucket
	exec.failErr = []error{deadlockErr}
	if err := f.CooldownBucket(ctx, "retry-bkt", now.Add(time.Minute)); err != nil {
		t.Fatalf("CooldownBucket after 1213: %v", err)
	}
}
