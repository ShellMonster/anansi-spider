package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func sqlMicroTime(t time.Time) time.Time {
	return t.UTC().Truncate(time.Microsecond)
}

type cooldownKey struct {
	spider string
	host   string
}

type cooldownRow struct {
	until     time.Time
	updatedAt time.Time
}

type memCooldownDB struct {
	mu      sync.Mutex
	rows    map[cooldownKey]cooldownRow
	queries []string
	closed  bool
	rawTime bool // for MySQL parseTime=false simulation
}

func newMemCooldownDB() *memCooldownDB {
	return &memCooldownDB{rows: make(map[cooldownKey]cooldownRow)}
}

func (db *memCooldownDB) get(spider, host string) (cooldownRow, bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	r, ok := db.rows[cooldownKey{spider: spider, host: host}]
	return r, ok
}

func (db *memCooldownDB) upsert(spider, host string, until, updatedAt time.Time) {
	db.mu.Lock()
	defer db.mu.Unlock()
	until = sqlMicroTime(until)
	updatedAt = sqlMicroTime(updatedAt)
	k := cooldownKey{spider: spider, host: host}
	cur, exists := db.rows[k]
	if !exists {
		db.rows[k] = cooldownRow{until: until, updatedAt: updatedAt}
		return
	}
	if until.After(cur.until) {
		cur.until = until
		cur.updatedAt = updatedAt
	}
	db.rows[k] = cur
}

func (db *memCooldownDB) del(spider, host string) int64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	k := cooldownKey{spider: spider, host: host}
	if _, ok := db.rows[k]; !ok {
		return 0
	}
	delete(db.rows, k)
	return 1
}

type statefulPGCooldownExec struct {
	db *memCooldownDB
}

func (e *statefulPGCooldownExec) Exec(_ context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	e.db.mu.Lock()
	e.db.queries = append(e.db.queries, query)
	e.db.mu.Unlock()

	switch {
	case strings.HasPrefix(query, "INSERT INTO "):
		e.db.upsert(args[0].(string), args[1].(string), args[2].(time.Time), args[3].(time.Time))
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	case strings.HasPrefix(query, "DELETE FROM "):
		n := e.db.del(args[0].(string), args[1].(string))
		return pgconn.NewCommandTag(fmt.Sprintf("DELETE %d", n)), nil
	default:
		return pgconn.CommandTag{}, fmt.Errorf("unexpected PG cooldown Exec SQL: %s", query)
	}
}

func (e *statefulPGCooldownExec) Query(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
	return &fakePGRows{}, nil
}

func (e *statefulPGCooldownExec) QueryRow(_ context.Context, query string, args ...any) pgx.Row {
	e.db.mu.Lock()
	e.db.queries = append(e.db.queries, query)
	e.db.mu.Unlock()

	row, ok := e.db.get(args[0].(string), args[1].(string))
	if !ok {
		return &fakePGRow{err: pgx.ErrNoRows}
	}
	return &fakePGRow{vals: []any{row.until}}
}

func (e *statefulPGCooldownExec) Close() {
	e.db.mu.Lock()
	e.db.closed = true
	e.db.mu.Unlock()
}

type statefulMySQLCooldownExec struct {
	db      *memCooldownDB
	failMu  sync.Mutex
	failErr []error
}

func (e *statefulMySQLCooldownExec) popFailErr() error {
	e.failMu.Lock()
	defer e.failMu.Unlock()
	if len(e.failErr) == 0 {
		return nil
	}
	err := e.failErr[0]
	e.failErr = e.failErr[1:]
	return err
}

func (e *statefulMySQLCooldownExec) ExecContext(_ context.Context, query string, args ...any) (stdsql.Result, error) {
	e.db.mu.Lock()
	e.db.queries = append(e.db.queries, query)
	e.db.mu.Unlock()

	if err := e.popFailErr(); err != nil {
		return nil, err
	}

	switch {
	case strings.HasPrefix(query, "INSERT INTO "):
		if len(args) != 7 {
			return nil, fmt.Errorf("unexpected MySQL cooldown INSERT args len %d, want 7", len(args))
		}
		e.db.upsert(args[0].(string), args[1].(string), args[2].(time.Time), args[3].(time.Time))
		return fakeSQLResult{affected: 1}, nil
	case strings.HasPrefix(query, "DELETE FROM "):
		n := e.db.del(args[0].(string), args[1].(string))
		return fakeSQLResult{affected: n}, nil
	default:
		return nil, fmt.Errorf("unexpected MySQL cooldown Exec SQL: %s", query)
	}
}

func (e *statefulMySQLCooldownExec) QuerySingleRow(_ context.Context, query string, args ...any) SQLRow {
	e.db.mu.Lock()
	e.db.queries = append(e.db.queries, query)
	rawTime := e.db.rawTime
	e.db.mu.Unlock()

	row, ok := e.db.get(args[0].(string), args[1].(string))
	if !ok {
		return &fakeSQLRow{err: stdsql.ErrNoRows}
	}
	if rawTime {
		return &fakeSQLRow{vals: []any{[]byte(row.until.UTC().Format("2006-01-02 15:04:05.000000"))}}
	}
	return &fakeSQLRow{vals: []any{row.until}}
}

func (e *statefulMySQLCooldownExec) Close() error {
	e.db.mu.Lock()
	e.db.closed = true
	e.db.mu.Unlock()
	return nil
}

func TestEnsureCooldownSchemas(t *testing.T) {
	ctx := context.Background()

	pgExec := &fakePGExec{}
	if err := EnsurePostgresCooldownSchema(ctx, pgExec); err != nil {
		t.Fatalf("EnsurePostgresCooldownSchema: %v", err)
	}
	if len(pgExec.execs) != len(PostgresCooldownSchemaStatements) {
		t.Fatalf("pg cooldown DDL count = %d, want %d", len(pgExec.execs), len(PostgresCooldownSchemaStatements))
	}
	if !strings.Contains(pgExec.execs[0].SQL, `PRIMARY KEY ("spider", "host")`) {
		t.Fatalf("pg cooldown DDL missing PK: %s", pgExec.execs[0].SQL)
	}
	if err := EnsurePostgresCooldownSchema(ctx, nil); err == nil {
		t.Fatal("expected error for nil PG executor")
	}

	myExec := &fakeSQLExec{}
	if err := EnsureMySQLCooldownSchema(ctx, myExec); err != nil {
		t.Fatalf("EnsureMySQLCooldownSchema: %v", err)
	}
	if len(myExec.execs) != len(MySQLCooldownSchemaStatements) {
		t.Fatalf("mysql cooldown DDL count = %d, want %d", len(myExec.execs), len(MySQLCooldownSchemaStatements))
	}
	if !strings.Contains(myExec.execs[0].SQL, "PRIMARY KEY (`spider`, `host`)") {
		t.Fatalf("mysql cooldown DDL missing PK: %s", myExec.execs[0].SQL)
	}
	if err := EnsureMySQLCooldownSchema(ctx, nil); err == nil {
		t.Fatal("expected error for nil MySQL executor")
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := EnsurePostgresCooldownSchema(canceledCtx, pgExec); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled PG schema err = %v, want context.Canceled", err)
	}
	if err := EnsureMySQLCooldownSchema(canceledCtx, myExec); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled MySQL schema err = %v, want context.Canceled", err)
	}
}

func TestCooldownStore_ConstructorValidation(t *testing.T) {
	if _, err := NewPostgresCooldownStore(nil, "shop"); err == nil {
		t.Fatal("expected error for nil PG executor")
	}
	if _, err := NewPostgresCooldownStore(&fakePGExec{}, "shop", WithCooldownTable("bad; DROP TABLE x")); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("PG malicious table err = %v, want ErrInvalidIdentifier", err)
	}
	if _, err := NewMySQLCooldownStore(nil, "shop"); err == nil {
		t.Fatal("expected error for nil MySQL executor")
	}
	if _, err := NewMySQLCooldownStore(&voidCloseSQLExec{}, "shop"); err == nil {
		t.Fatal("expected error for non-query MySQL executor")
	}
	if _, err := NewMySQLCooldownStore(&fakeSQLExec{}, "shop", WithCooldownTable("bad`table")); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("MySQL malicious table err = %v, want ErrInvalidIdentifier", err)
	}

	pgStore, err := NewPostgresCooldownStore(&fakePGExec{}, " ", WithCooldownTable("crawler.custom_cooldowns"))
	if err != nil {
		t.Fatalf("NewPostgresCooldownStore schema.table: %v", err)
	}
	if pgStore.spider != "default" || !strings.Contains(pgStore.setSQL, `"crawler"."custom_cooldowns"`) {
		t.Fatalf("unexpected PG store spider=%q sql=%s", pgStore.spider, pgStore.setSQL)
	}
	if !strings.Contains(pgStore.setSQL, `GREATEST(t."cooldown_until", EXCLUDED."cooldown_until")`) ||
		!strings.Contains(pgStore.setSQL, `WHERE EXCLUDED."cooldown_until" > t."cooldown_until"`) {
		t.Fatalf("PG setSQL missing monotonic GREATEST/WHERE guard: %s", pgStore.setSQL)
	}

	myStore, err := NewMySQLCooldownStore(&fakeSQLExec{}, "", WithCooldownTable("crawler.custom_cooldowns"))
	if err != nil {
		t.Fatalf("NewMySQLCooldownStore schema.table: %v", err)
	}
	if myStore.spider != "default" || !strings.Contains(myStore.setSQL, "`crawler`.`custom_cooldowns`") {
		t.Fatalf("unexpected MySQL store spider=%q sql=%s", myStore.spider, myStore.setSQL)
	}
	if strings.Contains(myStore.setSQL, "AS incoming") || strings.Contains(myStore.setSQL, "VALUES(") {
		t.Fatalf("MySQL setSQL must avoid AS incoming and VALUES(): %s", myStore.setSQL)
	}
	if !strings.Contains(myStore.setSQL, "CAST(? AS DATETIME(6))") ||
		!strings.Contains(myStore.setSQL, "GREATEST(`cooldown_until`, CAST(? AS DATETIME(6)))") {
		t.Fatalf("MySQL setSQL missing CAST(? AS DATETIME(6)) monotonic upsert: %s", myStore.setSQL)
	}
	// Verify updated_at is evaluated BEFORE cooldown_until (MySQL left-to-right SET rule).
	if strings.Index(myStore.setSQL, "`updated_at` = IF(") > strings.Index(myStore.setSQL, "`cooldown_until` = GREATEST(") {
		t.Fatalf("MySQL setSQL must assign updated_at before cooldown_until: %s", myStore.setSQL)
	}
}

type cooldownStoreCloser interface {
	anansi.CooldownStore
	Close() error
}

func TestCooldownStore_BehaviorAndHostBreakerIntegration(t *testing.T) {
	backends := []struct {
		name  string
		build func(t *testing.T, db *memCooldownDB, spider string, clock func() time.Time) cooldownStoreCloser
		mysql bool
	}{
		{
			name: "Postgres",
			build: func(t *testing.T, db *memCooldownDB, spider string, clock func() time.Time) cooldownStoreCloser {
				t.Helper()
				s, err := NewPostgresCooldownStore(&statefulPGCooldownExec{db: db}, spider, WithCooldownClock(clock))
				if err != nil {
					t.Fatalf("NewPostgresCooldownStore: %v", err)
				}
				return s
			},
		},
		{
			name:  "MySQL",
			mysql: true,
			build: func(t *testing.T, db *memCooldownDB, spider string, clock func() time.Time) cooldownStoreCloser {
				t.Helper()
				s, err := NewMySQLCooldownStore(&statefulMySQLCooldownExec{db: db}, spider, WithCooldownClock(clock))
				if err != nil {
					t.Fatalf("NewMySQLCooldownStore: %v", err)
				}
				return s
			},
		},
	}

	for _, b := range backends {
		t.Run(b.name, func(t *testing.T) {
			ctx := context.Background()
			db := newMemCooldownDB()
			now := time.Date(2026, 12, 25, 9, 0, 0, 0, time.UTC)
			var clockMu sync.Mutex
			clock := func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return now
			}
			advance := func(d time.Duration) {
				clockMu.Lock()
				now = now.Add(d)
				clockMu.Unlock()
			}

			store := b.build(t, db, "shop", clock)
			otherSpider := b.build(t, db, "news", clock)

			// 1. Absent, empty, & dot-only host no-ops (SSOT anansi.CanonicalHost).
			if u, ok, err := store.GetCooldown(ctx, "example.com"); err != nil || ok || !u.IsZero() {
				t.Fatalf("absent GetCooldown = (%v, %v, %v), want (zero, false, nil)", u, ok, err)
			}
			for _, emptyHost := range []string{"", "   ", " \t ", ".", "..."} {
				if err := store.SetCooldown(ctx, emptyHost, now.Add(time.Minute)); err != nil {
					t.Fatalf("empty/dot host %q SetCooldown: %v", emptyHost, err)
				}
				if u, ok, err := store.GetCooldown(ctx, emptyHost); err != nil || ok || !u.IsZero() {
					t.Fatalf("empty/dot host %q GetCooldown = (%v, %v, %v)", emptyHost, u, ok, err)
				}
				if err := store.ClearCooldown(ctx, emptyHost); err != nil {
					t.Fatalf("empty/dot host %q ClearCooldown: %v", emptyHost, err)
				}
			}

			// 2. Non-future deadline is a safe no-op.
			if err := store.SetCooldown(ctx, "example.com", now); err != nil {
				t.Fatalf("SetCooldown(now): %v", err)
			}
			if err := store.SetCooldown(ctx, "example.com", now.Add(-time.Second)); err != nil {
				t.Fatalf("SetCooldown(past): %v", err)
			}
			if _, ok, err := store.GetCooldown(ctx, "example.com"); err != nil || ok {
				t.Fatalf("non-future deadline should not persist: ok=%v err=%v", ok, err)
			}

			// 3. Normalization (including FQDN trailing dots) + Monotonic deadline extension.
			t1 := now.Add(5 * time.Minute)
			if err := store.SetCooldown(ctx, "  API.Example.COM. ", t1); err != nil {
				t.Fatalf("SetCooldown(t1): %v", err)
			}
			for _, lookup := range []string{"api.example.com", "api.example.com.", "API.EXAMPLE.COM..."} {
				got, ok, err := store.GetCooldown(ctx, lookup)
				if err != nil || !ok || !got.Equal(t1) {
					t.Fatalf("GetCooldown(%q) = (%v, %v, %v), want (%v, true, nil)", lookup, got, ok, err, t1)
				}
			}

			// Spider isolation.
			if _, ok, err := otherSpider.GetCooldown(ctx, "api.example.com"); err != nil || ok {
				t.Fatalf("spider isolation violated: ok=%v err=%v", ok, err)
			}

			// Shorter future deadline MUST NOT shorten existing deadline or overwrite updated_at.
			advance(10 * time.Second)
			shorter := now.Add(1 * time.Minute)
			if err := store.SetCooldown(ctx, "api.example.com.", shorter); err != nil {
				t.Fatalf("SetCooldown(shorter): %v", err)
			}
			got, ok, err := store.GetCooldown(ctx, "API.EXAMPLE.COM")
			if err != nil || !ok || !got.Equal(t1) {
				t.Fatalf("monotonicity violated: got (%v, %v, %v), want %v", got, ok, err, t1)
			}
			row, _ := db.get("shop", "api.example.com")
			if row.updatedAt.Equal(clock()) {
				t.Fatalf("%s updated_at should not advance when cooldown was not extended", b.name)
			}

			// Longer future deadline extends.
			t2 := now.Add(15 * time.Minute)
			if err := store.SetCooldown(ctx, "api.example.com", t2); err != nil {
				t.Fatalf("SetCooldown(t2): %v", err)
			}
			got, ok, err = store.GetCooldown(ctx, "api.example.com")
			if err != nil || !ok || !got.Equal(t2) {
				t.Fatalf("extended GetCooldown = (%v, %v, %v), want %v", got, ok, err, t2)
			}

			// 4. Expiry: at exact deadline (!until.After(now)) -> not cooling.
			advance(15 * time.Minute)
			if u, ok, err := store.GetCooldown(ctx, "api.example.com"); err != nil || ok || !u.IsZero() {
				t.Fatalf("expired GetCooldown = (%v, %v, %v), want (zero, false, nil)", u, ok, err)
			}

			// 5. ClearCooldown removes active cooldown.
			if err := store.SetCooldown(ctx, "clear.test", clock().Add(time.Minute)); err != nil {
				t.Fatalf("SetCooldown(clear.test): %v", err)
			}
			if err := store.ClearCooldown(ctx, " CLEAR.TEST "); err != nil {
				t.Fatalf("ClearCooldown: %v", err)
			}
			if _, ok, err := store.GetCooldown(ctx, "clear.test"); err != nil || ok {
				t.Fatalf("GetCooldown after ClearCooldown: ok=%v err=%v", ok, err)
			}

			// 6. HostBreaker + BreakerMiddleware integration across two replicas.
			breaker1 := anansi.NewHostBreaker(
				anansi.WithBreakerBase(2*time.Minute),
				anansi.WithBreakerClock(clock),
				anansi.WithBreakerCooldownStore(store),
			)
			breaker2 := anansi.NewHostBreaker(
				anansi.WithBreakerBase(2*time.Minute),
				anansi.WithBreakerClock(clock),
				anansi.WithBreakerCooldownStore(store),
			)

			mw1 := anansi.BreakerMiddleware(breaker1)(func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{StatusCode: http.StatusTooManyRequests}, nil
			})
			req := anansi.NewRequest("https://waf.example.com/item/1")
			if _, err := mw1(ctx, &anansi.Attempt{Request: req}); err != nil {
				t.Fatalf("initial mw1 call: %v", err)
			}

			// Replica 2 sees persisted cooldown immediately and short-circuits.
			hitNetwork := false
			mw2 := anansi.BreakerMiddleware(breaker2)(func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
				hitNetwork = true
				return &anansi.Response{StatusCode: http.StatusOK}, nil
			})
			_, err = mw2(ctx, &anansi.Attempt{Request: req})
			if !errors.Is(err, anansi.ErrHostCoolingDown) {
				t.Fatalf("replica 2 err = %v, want ErrHostCoolingDown", err)
			}
			if hitNetwork {
				t.Fatal("replica 2 hit network while host was cooling down")
			}
			breaker1.RecordSuccessContext(ctx, "waf.example.com")
			if !breaker2.AllowContext(ctx, "waf.example.com") {
				t.Fatal("replica 2 should allow host after ClearCooldown")
			}

			// 7. Concurrent -race stress.
			var wg sync.WaitGroup
			for g := range 8 {
				wg.Go(func() {
					host := fmt.Sprintf("host-%d.example.com", g%3)
					for i := range 25 {
						_ = store.SetCooldown(ctx, host, clock().Add(time.Duration(i+1)*time.Second))
						_, _, _ = store.GetCooldown(ctx, host)
						if i%7 == 0 {
							_ = store.ClearCooldown(ctx, host)
						}
					}
				})
			}
			wg.Wait()

			// 8. Close is idempotent, non-owning, and fails closed.
			if err := store.Close(); err != nil {
				t.Fatalf("Close(1): %v", err)
			}
			if err := store.Close(); err != nil {
				t.Fatalf("Close(2): %v", err)
			}
			if db.closed {
				t.Fatal("Close() must NOT close caller-owned DB executor")
			}
			if _, _, err := store.GetCooldown(ctx, "example.com"); !errors.Is(err, ErrCooldownStoreClosed) {
				t.Fatalf("GetCooldown after Close = %v, want ErrCooldownStoreClosed", err)
			}
			if err := store.SetCooldown(ctx, "example.com", clock().Add(time.Minute)); !errors.Is(err, ErrCooldownStoreClosed) {
				t.Fatalf("SetCooldown after Close = %v, want ErrCooldownStoreClosed", err)
			}
			if err := store.ClearCooldown(ctx, "example.com"); !errors.Is(err, ErrCooldownStoreClosed) {
				t.Fatalf("ClearCooldown after Close = %v, want ErrCooldownStoreClosed", err)
			}
		})
	}
}

func TestMySQLCooldownStore_DateTimeWithoutParseTime(t *testing.T) {
	ctx := context.Background()
	db := newMemCooldownDB()
	db.rawTime = true
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	wantUntil := now.Add(3*time.Minute + 123456*time.Microsecond)

	store, err := NewMySQLCooldownStore(&statefulMySQLCooldownExec{db: db}, "shop", WithCooldownClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewMySQLCooldownStore: %v", err)
	}
	if err := store.SetCooldown(ctx, "raw.example.com", wantUntil); err != nil {
		t.Fatalf("SetCooldown: %v", err)
	}
	got, ok, err := store.GetCooldown(ctx, "raw.example.com")
	if err != nil || !ok || !got.Equal(wantUntil) {
		t.Fatalf("GetCooldown raw []byte DATETIME(6) = (%v, %v, %v), want (%v, true, nil)", got, ok, err, wantUntil)
	}
}

func TestCooldownStore_SubMicrosecondCeilingAndHostBreaker(t *testing.T) {
	exact := time.Date(2026, 12, 25, 10, 0, 0, 123_000, time.UTC)
	if got := ceilToMicrosecond(exact); !got.Equal(exact) {
		t.Fatalf("ceilToMicrosecond(exact) = %v, want %v", got, exact)
	}
	sub := time.Date(2026, 12, 25, 10, 0, 0, 123_500, time.UTC)
	wantCeil := time.Date(2026, 12, 25, 10, 0, 0, 124_000, time.UTC)
	if got := ceilToMicrosecond(sub); !got.Equal(wantCeil) {
		t.Fatalf("ceilToMicrosecond(sub) = %v, want %v", got, wantCeil)
	}

	backends := []struct {
		name  string
		build func(t *testing.T, db *memCooldownDB, clock func() time.Time) cooldownStoreCloser
	}{
		{
			name: "Postgres",
			build: func(t *testing.T, db *memCooldownDB, clock func() time.Time) cooldownStoreCloser {
				s, err := NewPostgresCooldownStore(&statefulPGCooldownExec{db: db}, "shop", WithCooldownClock(clock))
				if err != nil {
					t.Fatalf("NewPostgresCooldownStore: %v", err)
				}
				return s
			},
		},
		{
			name: "MySQL",
			build: func(t *testing.T, db *memCooldownDB, clock func() time.Time) cooldownStoreCloser {
				s, err := NewMySQLCooldownStore(&statefulMySQLCooldownExec{db: db}, "shop", WithCooldownClock(clock))
				if err != nil {
					t.Fatalf("NewMySQLCooldownStore: %v", err)
				}
				return s
			},
		},
	}

	for _, b := range backends {
		t.Run(b.name, func(t *testing.T) {
			ctx := context.Background()
			db := newMemCooldownDB()
			now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
			clock := func() time.Time { return now }
			store := b.build(t, db, clock)

			// Direct sub-microsecond deadline must survive SQL microsecond truncation.
			if err := store.SetCooldown(ctx, "sub.example.com.", now.Add(500*time.Nanosecond)); err != nil {
				t.Fatalf("SetCooldown(500ns): %v", err)
			}
			got, ok, err := store.GetCooldown(ctx, "sub.example.com")
			if err != nil || !ok || !got.Equal(now.Add(time.Microsecond)) {
				t.Fatalf("GetCooldown(500ns) = (%v, %v, %v), want (%v, true, nil)", got, ok, err, now.Add(time.Microsecond))
			}

			// HostBreaker with sub-microsecond base must NOT have local cooldown wiped on read-back.
			breaker := anansi.NewHostBreaker(
				anansi.WithBreakerBase(500*time.Nanosecond),
				anansi.WithBreakerClock(clock),
				anansi.WithBreakerCooldownStore(store),
			)
			breaker.TripContext(ctx, "micro.example.com.")
			if rem, cooling := breaker.CooldownContext(ctx, "micro.example.com"); !cooling || rem <= 0 {
				t.Fatalf("HostBreaker CooldownContext = (%v, %v), want active cooldown", rem, cooling)
			}
			if breaker.AllowContext(ctx, "micro.example.com") {
				t.Fatal("HostBreaker AllowContext = true immediately after 500ns TripContext")
			}
		})
	}
}

func TestMySQLCooldownStore_DeadlockRetry(t *testing.T) {
	ctx := context.Background()
	db := newMemCooldownDB()
	exec := &statefulMySQLCooldownExec{
		db: db,
		failErr: []error{
			&mysql.MySQLError{Number: mysqlErrLockDeadlock, Message: "deadlock"},
			&mysql.MySQLError{Number: mysqlErrLockWaitTimeout, Message: "lock wait"},
		},
	}
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	store, err := NewMySQLCooldownStore(exec, "shop", WithCooldownClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewMySQLCooldownStore: %v", err)
	}

	want := now.Add(2 * time.Minute)
	if err := store.SetCooldown(ctx, "retry.example.com", want); err != nil {
		t.Fatalf("SetCooldown after transient 1213/1205: %v", err)
	}
	got, ok, err := store.GetCooldown(ctx, "retry.example.com")
	if err != nil || !ok || !got.Equal(want) {
		t.Fatalf("GetCooldown = (%v, %v, %v), want (%v, true, nil)", got, ok, err, want)
	}

	exec.failErr = []error{&mysql.MySQLError{Number: mysqlErrLockDeadlock, Message: "deadlock"}}
	if err := store.ClearCooldown(ctx, "retry.example.com"); err != nil {
		t.Fatalf("ClearCooldown after transient 1213: %v", err)
	}
	if _, ok, err := store.GetCooldown(ctx, "retry.example.com"); err != nil || ok {
		t.Fatalf("GetCooldown after ClearCooldown = (ok=%v, err=%v), want false", ok, err)
	}
}
