package anansi_test

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestMemoryAccountPoolExclusiveTTLAndFencingRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := anansi.NewMemoryAccountPool([]anansi.Account{
			{
				ID:           "acct-1",
				Username:     "alice",
				ExclusiveTTL: 5 * time.Second,
			},
		})
		defer pool.Close()

		lease1, err := pool.Acquire(context.Background(), "example.com")
		if err != nil {
			t.Fatalf("Acquire failed: %v", err)
		}
		if lease1.Account.ID != "acct-1" || lease1.Token == "" {
			t.Fatalf("unexpected lease: %+v", lease1)
		}

		// Concurrent acquire while leased must fail with ErrNoAvailableAccount + *EgressSaturatedError.
		_, err = pool.Acquire(context.Background(), "example.com")
		if !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("expected ErrNoAvailableAccount, got %v", err)
		}
		var sat *anansi.EgressSaturatedError
		if !errors.As(err, &sat) || sat.RetryAfter <= 0 {
			t.Fatalf("expected *EgressSaturatedError with RetryAfter > 0, got %v", err)
		}

		// Release with stale/wrong token MUST NOT release the active lease.
		stale := lease1
		stale.Token = "wrong-token"
		if err := pool.Release(context.Background(), stale); err != nil {
			t.Fatalf("stale release returned error: %v", err)
		}
		if _, err := pool.Acquire(context.Background(), "example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("stale release must not free lease")
		}

		// Advance past ExclusiveTTL -> lease auto-reclaims without Release!
		time.Sleep(6 * time.Second)
		synctest.Wait()
		lease2, err := pool.Acquire(context.Background(), "example.com")
		if err != nil {
			t.Fatalf("expected expired lease to auto-reclaim: %v", err)
		}
		if lease2.Token == lease1.Token {
			t.Fatalf("expected new fencing token on re-acquire")
		}

		// Valid Release immediately frees the account.
		if err := pool.Release(context.Background(), lease2); err != nil {
			t.Fatalf("Release failed: %v", err)
		}
		if _, err := pool.Acquire(context.Background(), "example.com"); err != nil {
			t.Fatalf("Acquire after Release failed: %v", err)
		}
	})
}

func TestMemoryAccountPoolDailyLimitAndDateRollover(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 5, 10, 23, 59, 0, 0, time.UTC)
	pool := anansi.NewMemoryAccountPool(
		[]anansi.Account{{ID: "daily-1", MaxDailyUses: 2, ExclusiveTTL: time.Second}},
		anansi.WithAccountClock(func() time.Time { return now }),
		anansi.WithAccountLocation(time.UTC),
	)
	defer pool.Close()

	for i := range 2 {
		l, err := pool.Acquire(context.Background(), "example.com")
		if err != nil {
			t.Fatalf("use %d failed: %v", i, err)
		}
		_ = pool.Release(context.Background(), l)
	}

	// 3rd use on the same UTC day must be rejected with RetryAfter ~1m (until midnight).
	_, err := pool.Acquire(context.Background(), "example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected daily limit rejection, got %v", err)
	}
	if wait, ok := anansi.RetryAfter(err); !ok || wait != time.Minute {
		t.Fatalf("expected RetryAfter=1m until midnight, got (%v, %v)", wait, ok)
	}

	// Roll over to next UTC day -> quota resets!
	now = now.Add(2 * time.Minute)
	if _, err := pool.Acquire(context.Background(), "example.com"); err != nil {
		t.Fatalf("expected daily quota reset after rollover, got %v", err)
	}
}

func TestMemoryAccountPoolIntervalJitterAndWorkHours(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 5, 10, 8, 30, 0, 0, time.UTC)
	pool := anansi.NewMemoryAccountPool(
		[]anansi.Account{
			{
				ID:           "work-1",
				UseInterval:  10 * time.Second,
				UseJitter:    5 * time.Second,
				WorkHours:    [2]int{9, 17},
				ExclusiveTTL: 5 * time.Second,
			},
		},
		anansi.WithAccountClock(func() time.Time { return now }),
		anansi.WithAccountLocation(time.UTC),
		anansi.WithAccountJitterFunc(func(d time.Duration) time.Duration { return d / 2 }), // 2.5s
	)
	defer pool.Close()

	// At 08:30 (outside [9, 17)) -> blocked with RetryAfter = 30m.
	_, err := pool.Acquire(context.Background(), "example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected WorkHours rejection at 08:30, got %v", err)
	}
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 30*time.Minute {
		t.Fatalf("expected 30m until 09:00, got (%v, %v)", wait, ok)
	}

	// Move to 09:00 -> eligible.
	now = now.Add(30 * time.Minute)
	lease, err := pool.Acquire(context.Background(), "example.com")
	if err != nil {
		t.Fatalf("expected eligible at 09:00, got %v", err)
	}
	_ = pool.Release(context.Background(), lease)

	// Immediately after release, UseInterval (10s) + Jitter (2.5s) = 12.5s still enforces pacing!
	_, err = pool.Acquire(context.Background(), "example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected UseInterval+Jitter pacing block, got %v", err)
	}
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 12500*time.Millisecond {
		t.Fatalf("expected 12.5s RetryAfter, got (%v, %v)", wait, ok)
	}

	now = now.Add(13 * time.Second)
	if _, err := pool.Acquire(context.Background(), "example.com"); err != nil {
		t.Fatalf("expected eligible after UseInterval+Jitter, got %v", err)
	}

	// Overnight wrap-around window [22, 6).
	nightNow := time.Date(2026, 5, 10, 23, 0, 0, 0, time.UTC)
	nightPool := anansi.NewMemoryAccountPool(
		[]anansi.Account{{ID: "night-1", WorkHours: [2]int{22, 6}}},
		anansi.WithAccountClock(func() time.Time { return nightNow }),
	)
	defer nightPool.Close()
	if l, err := nightPool.Acquire(context.Background(), "example.com"); err != nil {
		t.Fatalf("expected night account active at 23:00, got %v", err)
	} else {
		_ = nightPool.Release(context.Background(), l)
	}
	nightNow = time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC)
	if _, err := nightPool.Acquire(context.Background(), "example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected night account blocked at 12:00, got %v", err)
	}
}

func TestMemoryAccountPoolCooldownBanAndRelogin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reloginCalls atomic.Int32
		pool := anansi.NewMemoryAccountPool(
			[]anansi.Account{
				{
					ID:      "a1",
					Cookies: []*http.Cookie{{Name: "sid", Value: "old-token"}},
				},
				{
					ID: "a2",
				},
			},
			anansi.WithAccountRelogin(func(_ context.Context, acct anansi.Account) (anansi.Account, error) {
				reloginCalls.Add(1)
				acct.Cookies = []*http.Cookie{{Name: "sid", Value: "fresh-token"}}
				return acct, nil
			}),
		)
		defer pool.Close()

		l1, err := pool.Acquire(context.Background(), "shop.example.com")
		if err != nil {
			t.Fatalf("Acquire a1 failed: %v", err)
		}
		// Cool down a1 on shop.example.com for 10s, and release.
		if err := pool.Report(context.Background(), anansi.AccountOutcome{
			AccountID: l1.Account.ID,
			Host:      "shop.example.com",
			Cooldown:  10 * time.Second,
		}); err != nil {
			t.Fatalf("Report cooldown failed: %v", err)
		}
		_ = pool.Release(context.Background(), l1)

		// Next acquire on shop.example.com must pick a2 (not cooled a1).
		l2, err := pool.Acquire(context.Background(), "shop.example.com")
		if err != nil || l2.Account.ID != "a2" {
			t.Fatalf("expected a2 while a1 cooled, got %+v, err=%v", l2, err)
		}

		// Ban a2 permanently.
		if err := pool.Report(context.Background(), anansi.AccountOutcome{
			AccountID: "a2",
			Ban:       true,
		}); err != nil {
			t.Fatalf("Report ban failed: %v", err)
		}

		// Wait for a1 cooldown to expire, then trigger NeedRelogin.
		time.Sleep(11 * time.Second)
		synctest.Wait()

		if err := pool.Report(context.Background(), anansi.AccountOutcome{
			AccountID:   "a1",
			Host:        "shop.example.com",
			StatusCode:  http.StatusUnauthorized,
			NeedRelogin: true,
		}); err != nil {
			t.Fatalf("Report relogin failed: %v", err)
		}
		if reloginCalls.Load() != 1 {
			t.Fatalf("expected 1 relogin callback, got %d", reloginCalls.Load())
		}

		l3, err := pool.Acquire(context.Background(), "shop.example.com")
		if err != nil {
			t.Fatalf("Acquire after relogin failed: %v", err)
		}
		if len(l3.Account.Cookies) != 1 || l3.Account.Cookies[0].Value != "fresh-token" {
			t.Fatalf("expected refreshed cookie from ReloginFunc, got %+v", l3.Account.Cookies)
		}

		// Ban remaining account a1 -> permanent ErrNoAvailableAccount (NOT EgressSaturatedError).
		_ = pool.Report(context.Background(), anansi.AccountOutcome{AccountID: "a1", Ban: true})
		_, err = pool.Acquire(context.Background(), "shop.example.com")
		if !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("expected ErrNoAvailableAccount when all banned, got %v", err)
		}
		var sat *anansi.EgressSaturatedError
		if errors.As(err, &sat) {
			t.Fatalf("permanently banned pool must not wrap *EgressSaturatedError: %v", err)
		}
	})
}

func BenchmarkMemoryAccountPoolAcquireRelease(b *testing.B) {
	accts := make([]anansi.Account, 16)
	for i := range accts {
		accts[i] = anansi.Account{
			ID:      "acct-" + string(rune('a'+i)),
			Cookies: []*http.Cookie{{Name: "sid", Value: "v"}},
		}
	}
	pool := anansi.NewMemoryAccountPool(accts)
	defer pool.Close()
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		lease, err := pool.Acquire(ctx, "example.com")
		if err != nil {
			b.Fatal(err)
		}
		_ = pool.Release(ctx, lease)
	}
}
