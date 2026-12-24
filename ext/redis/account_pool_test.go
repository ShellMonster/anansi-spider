package redis_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func TestAccountPoolExclusiveTTLAndFencingRelease(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 5, 10, 10, 0, 0, 0, time.UTC))
	ctx := context.Background()

	if _, err := aredis.NewAccountPool(aredis.AccountPoolConfig{}); !errors.Is(err, aredis.ErrNilClient) {
		t.Fatalf("expected ErrNilClient, got %v", err)
	}

	pool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client:              client,
		Spider:              "acct-ttl",
		Clock:               clk.Now,
		DefaultExclusiveTTL: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer pool.Close()

	// Empty pool returns permanent ErrNoAvailableAccount (not EgressSaturatedError).
	if _, err := pool.Acquire(ctx, "example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("empty pool Acquire = %v, want ErrNoAvailableAccount", err)
	} else {
		var sat *anansi.EgressSaturatedError
		if errors.As(err, &sat) {
			t.Fatalf("empty pool must not wrap *EgressSaturatedError: %v", err)
		}
	}

	if err := pool.Add(ctx, anansi.Account{
		ID:           "acct-1",
		Username:     "alice",
		Cookies:      []*http.Cookie{{Name: "sid", Value: "v1"}},
		Headers:      http.Header{"X-Auth": []string{"tok1"}},
		ExclusiveTTL: 5 * time.Second,
	}); err != nil {
		t.Fatalf("Add: %v", err)
	}

	lease1, err := pool.Acquire(ctx, "example.com")
	if err != nil {
		t.Fatalf("Acquire 1: %v", err)
	}
	if lease1.Account.ID != "acct-1" || lease1.Token == "" || lease1.Account.Username != "alice" {
		t.Fatalf("unexpected lease1: %+v", lease1)
	}
	if !lease1.ExpiresAt.Equal(clk.Now().Add(5 * time.Second)) {
		t.Fatalf("lease1.ExpiresAt = %v, want %v", lease1.ExpiresAt, clk.Now().Add(5*time.Second))
	}

	// Concurrent acquire while leased fails with ErrNoAvailableAccount + *EgressSaturatedError.
	_, err = pool.Acquire(ctx, "example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected ErrNoAvailableAccount while leased, got %v", err)
	}
	var sat *anansi.EgressSaturatedError
	if !errors.As(err, &sat) || sat.RetryAfter != 5*time.Second {
		t.Fatalf("expected *EgressSaturatedError(5s), got %v", err)
	}

	// Stale/wrong fencing token on Release MUST NOT free the active lease.
	stale := lease1
	stale.Token = "999999"
	if err := pool.Release(ctx, stale); err != nil {
		t.Fatalf("stale Release returned error: %v", err)
	}
	if _, err := pool.Acquire(ctx, "example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("stale Release must not free active lease")
	}

	// Advance past ExclusiveTTL -> expired lease auto-reclaims with a strictly higher fencing token.
	clk.Advance(6 * time.Second)
	lease2, err := pool.Acquire(ctx, "example.com")
	if err != nil {
		t.Fatalf("Acquire after expiry: %v", err)
	}
	if lease2.Token == lease1.Token {
		t.Fatalf("expected fresh monotonic fencing token, got same %q", lease2.Token)
	}

	// Old lease1 token must NOT release lease2!
	if err := pool.Release(ctx, lease1); err != nil {
		t.Fatalf("old lease1 Release returned error: %v", err)
	}
	if _, err := pool.Acquire(ctx, "example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("old lease1 token must not release lease2")
	}

	// Valid Release immediately frees the account.
	if err := pool.Release(ctx, lease2); err != nil {
		t.Fatalf("valid Release: %v", err)
	}
	lease3, err := pool.Acquire(ctx, "example.com")
	if err != nil {
		t.Fatalf("Acquire after valid Release: %v", err)
	}
	_ = pool.Release(ctx, lease3)

	// Close is idempotent and blocks subsequent calls with ErrAccountPoolClosed.
	if err := pool.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}
	if err := pool.Close(); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
	if _, err := pool.Acquire(ctx, "example.com"); !errors.Is(err, anansi.ErrAccountPoolClosed) {
		t.Fatalf("Acquire after Close = %v, want ErrAccountPoolClosed", err)
	}
	if err := pool.Release(ctx, lease3); !errors.Is(err, anansi.ErrAccountPoolClosed) {
		t.Fatalf("Release after Close = %v, want ErrAccountPoolClosed", err)
	}
	if err := pool.Report(ctx, anansi.AccountOutcome{AccountID: "acct-1"}); !errors.Is(err, anansi.ErrAccountPoolClosed) {
		t.Fatalf("Report after Close = %v, want ErrAccountPoolClosed", err)
	}
}

func TestAccountPoolLRURoundRobinFairness(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC))
	ctx := context.Background()

	pool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client: client,
		Spider: "acct-lru",
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer pool.Close()

	if err := pool.Add(ctx,
		anansi.Account{ID: "a1"},
		anansi.Account{ID: "a2"},
		anansi.Account{ID: "a3"},
	); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// Even with a frozen clock (identical nowMs), monotonic :seq scores guarantee
	// strict LRU/round-robin cycling across all 3 accounts.
	var got []string
	for range 6 {
		l, err := pool.Acquire(ctx, "example.com")
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		got = append(got, l.Account.ID)
		if err := pool.Release(ctx, l); err != nil {
			t.Fatalf("Release: %v", err)
		}
	}
	if fmt.Sprint(got) != "[a1 a2 a3 a1 a2 a3]" {
		t.Fatalf("LRU order = %v, want [a1 a2 a3 a1 a2 a3]", got)
	}
}

func TestAccountPoolDailyLimitAndDateRollover(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 5, 10, 23, 59, 0, 0, time.UTC))
	ctx := context.Background()

	pool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client:   client,
		Spider:   "acct-daily",
		Clock:    clk.Now,
		Location: time.UTC,
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer pool.Close()

	if err := pool.Add(ctx, anansi.Account{
		ID:           "daily-1",
		MaxDailyUses: 2,
		ExclusiveTTL: time.Second,
	}); err != nil {
		t.Fatalf("Add: %v", err)
	}

	for i := range 2 {
		l, err := pool.Acquire(ctx, "example.com")
		if err != nil {
			t.Fatalf("use %d failed: %v", i, err)
		}
		if err := pool.Release(ctx, l); err != nil {
			t.Fatalf("Release %d: %v", i, err)
		}
	}

	// 3rd use on the same UTC day must be rejected with RetryAfter = 1m (until midnight).
	_, err = pool.Acquire(ctx, "example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected daily limit rejection, got %v", err)
	}
	if wait, ok := anansi.RetryAfter(err); !ok || wait != time.Minute {
		t.Fatalf("expected RetryAfter=1m until midnight, got (%v, %v)", wait, ok)
	}

	// Roll over to next UTC day -> quota resets!
	clk.Advance(2 * time.Minute)
	l, err := pool.Acquire(ctx, "example.com")
	if err != nil {
		t.Fatalf("expected daily quota reset after rollover, got %v", err)
	}
	_ = pool.Release(ctx, l)
}

func TestAccountPoolIntervalJitterAndWorkHours(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 5, 10, 8, 30, 0, 0, time.UTC))
	ctx := context.Background()

	pool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client:     client,
		Spider:     "acct-wh",
		Clock:      clk.Now,
		Location:   time.UTC,
		JitterFunc: func(d time.Duration) time.Duration { return d / 2 },
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer pool.Close()

	if err := pool.Add(ctx, anansi.Account{
		ID:           "work-1",
		UseInterval:  10 * time.Second,
		UseJitter:    5 * time.Second,
		WorkHours:    [2]int{9, 17},
		ExclusiveTTL: 5 * time.Second,
	}); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// At 08:30 (outside [9, 17)) -> blocked with RetryAfter = 30m.
	_, err = pool.Acquire(ctx, "example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected WorkHours rejection at 08:30, got %v", err)
	}
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 30*time.Minute {
		t.Fatalf("expected 30m until 09:00, got (%v, %v)", wait, ok)
	}

	// Move to 09:00 -> eligible.
	clk.Advance(30 * time.Minute)
	l, err := pool.Acquire(ctx, "example.com")
	if err != nil {
		t.Fatalf("expected eligible at 09:00, got %v", err)
	}
	_ = pool.Release(ctx, l)

	// Immediately after release, UseInterval (10s) + Jitter (2.5s) = 12.5s enforces pacing.
	_, err = pool.Acquire(ctx, "example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected UseInterval+Jitter pacing block, got %v", err)
	}
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 12500*time.Millisecond {
		t.Fatalf("expected 12.5s RetryAfter, got (%v, %v)", wait, ok)
	}

	clk.Advance(13 * time.Second)
	if _, err := pool.Acquire(ctx, "example.com"); err != nil {
		t.Fatalf("expected eligible after UseInterval+Jitter, got %v", err)
	}

	// Overnight wrap-around window [22, 6).
	nightClk := newFakeClock(time.Date(2026, 5, 10, 23, 0, 0, 0, time.UTC))
	nightPool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client:   client,
		Spider:   "acct-night",
		Clock:    nightClk.Now,
		Location: time.UTC,
	})
	if err != nil {
		t.Fatalf("NewAccountPool night: %v", err)
	}
	defer nightPool.Close()

	if err := nightPool.Add(ctx, anansi.Account{ID: "night-1", WorkHours: [2]int{22, 6}}); err != nil {
		t.Fatalf("Add night: %v", err)
	}
	if nl, err := nightPool.Acquire(ctx, "example.com"); err != nil {
		t.Fatalf("expected night account active at 23:00, got %v", err)
	} else {
		_ = nightPool.Release(ctx, nl)
	}

	// At 05:30 next day -> still active!
	nightClk.Advance(6*time.Hour + 30*time.Minute)
	if nl, err := nightPool.Acquire(ctx, "example.com"); err != nil {
		t.Fatalf("expected night account active at 05:30, got %v", err)
	} else {
		_ = nightPool.Release(ctx, nl)
	}

	// At 12:00 -> blocked with RetryAfter = 10h (until 22:00).
	nightClk.Advance(6*time.Hour + 30*time.Minute)
	_, err = nightPool.Acquire(ctx, "example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected night account blocked at 12:00, got %v", err)
	}
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 10*time.Hour {
		t.Fatalf("expected 10h RetryAfter at 12:00, got (%v, %v)", wait, ok)
	}
}

func TestAccountPoolCooldownBanReloginAndMonotonicCooldown(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 5, 10, 14, 0, 0, 0, time.UTC))
	ctx := context.Background()

	var reloginCalls atomic.Int32
	pool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client: client,
		Spider: "acct-cb",
		Clock:  clk.Now,
		ReloginFunc: func(_ context.Context, acct anansi.Account) (anansi.Account, error) {
			reloginCalls.Add(1)
			acct.Cookies = []*http.Cookie{{Name: "sid", Value: "fresh-token"}}
			acct.Headers = http.Header{"Authorization": []string{"Bearer fresh"}}
			return acct, nil
		},
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer pool.Close()

	if err := pool.Add(ctx,
		anansi.Account{
			ID:      "a1",
			Cookies: []*http.Cookie{{Name: "sid", Value: "old-token"}},
		},
		anansi.Account{ID: "a2"},
	); err != nil {
		t.Fatalf("Add: %v", err)
	}

	l1, err := pool.Acquire(ctx, "shop.example.com")
	if err != nil {
		t.Fatalf("Acquire a1: %v", err)
	}
	// Apply 30s per-host cooldown, then a shorter 5s cooldown -> monotonic rule MUST NOT shorten 30s!
	if err := pool.Report(ctx, anansi.AccountOutcome{
		AccountID: l1.Account.ID,
		Host:      "shop.example.com",
		Cooldown:  30 * time.Second,
	}); err != nil {
		t.Fatalf("Report 30s cooldown: %v", err)
	}
	if err := pool.Report(ctx, anansi.AccountOutcome{
		AccountID: l1.Account.ID,
		Host:      "shop.example.com",
		Cooldown:  5 * time.Second,
	}); err != nil {
		t.Fatalf("Report 5s cooldown: %v", err)
	}
	_ = pool.Release(ctx, l1)

	// Next acquire on shop.example.com must pick a2 (a1 is cooled down).
	l2, err := pool.Acquire(ctx, "shop.example.com")
	if err != nil || l2.Account.ID != "a2" {
		t.Fatalf("expected a2 while a1 cooled, got %+v err=%v", l2, err)
	}

	// Meanwhile a1 is still eligible on a DIFFERENT host!
	l1Other, err := pool.Acquire(ctx, "other.example.com")
	if err != nil || l1Other.Account.ID != "a1" {
		t.Fatalf("expected a1 available on other.example.com, got %+v err=%v", l1Other, err)
	}
	_ = pool.Release(ctx, l1Other)

	// Ban a2 permanently.
	if err := pool.Report(ctx, anansi.AccountOutcome{AccountID: "a2", Ban: true}); err != nil {
		t.Fatalf("Report ban a2: %v", err)
	}

	// Verify a1 still has ~30s cooldown on shop.example.com (not shortened to 5s).
	_, err = pool.Acquire(ctx, "shop.example.com")
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 30*time.Second {
		t.Fatalf("monotonic cooldown violated: got wait=%v ok=%v err=%v, want 30s", wait, ok, err)
	}

	// Trigger NeedRelogin on a1 -> ReloginFunc runs outside Redis, persists refreshed
	// cookies/headers, and clears cooldown so a1 is immediately acquirable!
	if err := pool.Report(ctx, anansi.AccountOutcome{
		AccountID:   "a1",
		Host:        "shop.example.com",
		StatusCode:  http.StatusUnauthorized,
		NeedRelogin: true,
	}); err != nil {
		t.Fatalf("Report relogin: %v", err)
	}
	if reloginCalls.Load() != 1 {
		t.Fatalf("expected 1 relogin call, got %d", reloginCalls.Load())
	}

	l3, err := pool.Acquire(ctx, "shop.example.com")
	if err != nil {
		t.Fatalf("Acquire after relogin: %v", err)
	}
	if len(l3.Account.Cookies) != 1 || l3.Account.Cookies[0].Value != "fresh-token" {
		t.Fatalf("expected refreshed cookie, got %+v", l3.Account.Cookies)
	}
	if l3.Account.Headers.Get("Authorization") != "Bearer fresh" {
		t.Fatalf("expected refreshed Authorization header, got %q", l3.Account.Headers.Get("Authorization"))
	}

	// Ban remaining account a1 -> permanent ErrNoAvailableAccount (NOT EgressSaturatedError).
	if err := pool.Report(ctx, anansi.AccountOutcome{AccountID: "a1", Ban: true}); err != nil {
		t.Fatalf("Report ban a1: %v", err)
	}
	_, err = pool.Acquire(ctx, "shop.example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected ErrNoAvailableAccount when all banned, got %v", err)
	}
	var sat *anansi.EgressSaturatedError
	if errors.As(err, &sat) {
		t.Fatalf("all-banned pool must not wrap *EgressSaturatedError: %v", err)
	}
}

func TestAccountPoolAddIdempotentRemoveAndClusterHashTag(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 5, 10, 15, 0, 0, 0, time.UTC))
	ctx := context.Background()

	pool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client: client,
		Spider: "cluster-acct",
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer pool.Close()

	if err := pool.Add(ctx, anansi.Account{
		ID:           "a1",
		Username:     "v1",
		MaxDailyUses: 2,
	}); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// Use once (dailyUsed=1) and set per-host cooldown.
	l, err := pool.Acquire(ctx, "a.test")
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	_ = pool.Report(ctx, anansi.AccountOutcome{AccountID: "a1", Host: "a.test", Cooldown: time.Minute})
	_ = pool.Release(ctx, l)

	// Re-adding a1 updates data/config while preserving runtime state (idempotent Add).
	if err := pool.Add(ctx, anansi.Account{
		ID:           "a1",
		Username:     "v2",
		MaxDailyUses: 2,
	}); err != nil {
		t.Fatalf("Add update: %v", err)
	}

	// Verify ALL Redis keys share exact single-slot Hash Tag {anansi:cluster-acct:accounts}.
	keys, err := client.Keys(ctx, "*").Result()
	if err != nil || len(keys) == 0 {
		t.Fatalf("Keys: len=%d err=%v", len(keys), err)
	}
	const wantTag = "{anansi:cluster-acct:accounts}"
	for _, k := range keys {
		if !strings.HasPrefix(k, wantTag+":") {
			t.Fatalf("key %q does not share single-slot Hash Tag %q", k, wantTag)
		}
	}

	// Verify updated Username is visible on another host and dailyUsed was preserved (1 -> 2).
	l2, err := pool.Acquire(ctx, "b.test")
	if err != nil {
		t.Fatalf("Acquire after update: %v", err)
	}
	if l2.Account.Username != "v2" {
		t.Fatalf("expected updated Username v2, got %q", l2.Account.Username)
	}
	_ = pool.Release(ctx, l2)
	if _, err := pool.Acquire(ctx, "b.test"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected preserved dailyUsed=2 to hit limit, got %v", err)
	}

	// Remove cleans up :data, :config, :state, :host_cd, :ids completely.
	if err := pool.Remove(ctx, "a1"); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if n, _ := client.HLen(ctx, wantTag+":data").Result(); n != 0 {
		t.Fatalf("orphaned :data entries: %d", n)
	}
	if n, _ := client.HLen(ctx, wantTag+":config").Result(); n != 0 {
		t.Fatalf("orphaned :config entries: %d", n)
	}
	if n, _ := client.HLen(ctx, wantTag+":state").Result(); n != 0 {
		t.Fatalf("orphaned :state entries: %d", n)
	}
	if n, _ := client.HLen(ctx, wantTag+":host_cd").Result(); n != 0 {
		t.Fatalf("orphaned :host_cd entries: %d", n)
	}
	if n, _ := client.ZCard(ctx, wantTag+":ids").Result(); n != 0 {
		t.Fatalf("orphaned :ids entries: %d", n)
	}
}

func TestAccountPoolConcurrentExclusiveRace(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	pool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client:              client,
		Spider:              "acct-race",
		DefaultExclusiveTTL: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer pool.Close()

	if err := pool.Add(ctx,
		anansi.Account{ID: "acct-1"},
		anansi.Account{ID: "acct-2"},
	); err != nil {
		t.Fatalf("Add: %v", err)
	}

	var (
		mu       sync.Mutex
		inUse    = make(map[string]int)
		acquired atomic.Int64
		wg       sync.WaitGroup
	)

	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 15 {
				lease, err := pool.Acquire(ctx, "race.example.com")
				if err != nil {
					if errors.Is(err, anansi.ErrNoAvailableAccount) {
						time.Sleep(time.Millisecond)
						continue
					}
					t.Errorf("unexpected Acquire err: %v", err)
					return
				}
				mu.Lock()
				inUse[lease.Account.ID]++
				if inUse[lease.Account.ID] > 1 {
					t.Errorf("exclusive violation: %q held by %d workers simultaneously", lease.Account.ID, inUse[lease.Account.ID])
				}
				mu.Unlock()

				time.Sleep(time.Millisecond)

				mu.Lock()
				inUse[lease.Account.ID]--
				mu.Unlock()

				if err := pool.Release(ctx, lease); err != nil {
					t.Errorf("Release: %v", err)
					return
				}
				acquired.Add(1)
			}
		}()
	}
	wg.Wait()

	if acquired.Load() == 0 {
		t.Fatalf("expected successful acquisitions")
	}
}

func TestAccountPoolReloginConcurrencyErrorAndNilFunc(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 5, 10, 16, 0, 0, 0, time.UTC))
	ctx := context.Background()

	// 1. Concurrent ReloginFunc deduplication + error recovery.
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	var calls atomic.Int32
	var shouldFail atomic.Bool
	shouldFail.Store(true)

	pool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client: client,
		Spider: "acct-relogin-conc",
		Clock:  clk.Now,
		ReloginFunc: func(_ context.Context, acct anansi.Account) (anansi.Account, error) {
			n := calls.Add(1)
			if n == 1 {
				started <- struct{}{}
				<-release
			}
			if shouldFail.Load() {
				return anansi.Account{}, errors.New("idp down")
			}
			acct.Cookies = []*http.Cookie{{Name: "sid", Value: "recovered"}}
			return acct, nil
		},
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer pool.Close()

	if err := pool.Add(ctx, anansi.Account{ID: "r1"}); err != nil {
		t.Fatalf("Add: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- pool.Report(ctx, anansi.AccountOutcome{AccountID: "r1", NeedRelogin: true})
	}()
	<-started

	// Second concurrent Report(NeedRelogin) returns nil without invoking ReloginFunc twice.
	if err := pool.Report(ctx, anansi.AccountOutcome{AccountID: "r1", NeedRelogin: true}); err != nil {
		t.Fatalf("concurrent Report: %v", err)
	}
	// Acquire while relogging returns temporary EgressSaturatedError.
	if _, err := pool.Acquire(ctx, "example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("Acquire while relogging = %v, want ErrNoAvailableAccount", err)
	} else {
		var sat *anansi.EgressSaturatedError
		if !errors.As(err, &sat) || sat.RetryAfter <= 0 {
			t.Fatalf("expected *EgressSaturatedError while relogging, got %v", err)
		}
	}

	close(release)
	if err := <-errCh; err == nil || err.Error() != "idp down" {
		t.Fatalf("first relogin err = %v, want idp down", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected exactly 1 ReloginFunc call during concurrent triggers, got %d", calls.Load())
	}

	// After failed relogin released the lock, a retry succeeds and updates cookies.
	shouldFail.Store(false)
	if err := pool.Report(ctx, anansi.AccountOutcome{AccountID: "r1", NeedRelogin: true}); err != nil {
		t.Fatalf("retry Report relogin: %v", err)
	}
	l, err := pool.Acquire(ctx, "example.com")
	if err != nil || len(l.Account.Cookies) != 1 || l.Account.Cookies[0].Value != "recovered" {
		t.Fatalf("Acquire after recovered relogin = (%+v, %v)", l, err)
	}

	// 2. NeedRelogin without ReloginFunc parks account permanently (no EgressSaturatedError).
	noFnPool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client: client,
		Spider: "acct-norelogin",
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewAccountPool noFn: %v", err)
	}
	defer noFnPool.Close()
	if err := noFnPool.Add(ctx, anansi.Account{ID: "nr1"}); err != nil {
		t.Fatalf("Add nr1: %v", err)
	}
	if err := noFnPool.Report(ctx, anansi.AccountOutcome{AccountID: "nr1", NeedRelogin: true}); err != nil {
		t.Fatalf("Report nr1: %v", err)
	}
	_, err = noFnPool.Acquire(ctx, "example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected ErrNoAvailableAccount, got %v", err)
	}
	var sat *anansi.EgressSaturatedError
	if errors.As(err, &sat) {
		t.Fatalf("parked needs_relogin account must not wrap *EgressSaturatedError: %v", err)
	}
}

func BenchmarkAccountPoolAcquireRelease(b *testing.B) {
	mr := miniredis.RunT(b)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer client.Close()

	pool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client: client,
		Spider: "bench-acct",
	})
	if err != nil {
		b.Fatal(err)
	}
	defer pool.Close()

	ctx := context.Background()
	accts := make([]anansi.Account, 8)
	for i := range accts {
		accts[i] = anansi.Account{
			ID:      fmt.Sprintf("acct-%d", i),
			Cookies: []*http.Cookie{{Name: "sid", Value: "v"}},
		}
	}
	if err := pool.Add(ctx, accts...); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		lease, err := pool.Acquire(ctx, "example.com")
		if err != nil {
			b.Fatal(err)
		}
		if err := pool.Release(ctx, lease); err != nil {
			b.Fatal(err)
		}
	}
}
