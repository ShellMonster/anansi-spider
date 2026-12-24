package testkit

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func addAccountToPool(t *testing.T, ctx context.Context, pool anansi.AccountPool, acct anansi.Account) {
	t.Helper()
	switch p := pool.(type) {
	case interface{ Add(...anansi.Account) }:
		p.Add(acct)
	case interface {
		Add(context.Context, ...anansi.Account) error
	}:
		if err := p.Add(ctx, acct); err != nil {
			t.Fatalf("AccountPool.Add(%q): %v", acct.ID, err)
		}
	default:
		t.Fatalf("AccountPool %T does not expose Add", pool)
	}
}

// RunAccountPoolConformance runs the reusable AccountPool SPI conformance suite.
func RunAccountPoolConformance(t *testing.T, newPool func(t *testing.T, relogin anansi.ReloginFunc) anansi.AccountPool) {
	t.Helper()

	t.Run("ExclusiveTTLLeasingFencingAndExpiry", func(t *testing.T) {
		ctx := context.Background()
		pool := newPool(t, nil)
		t.Cleanup(func() { _ = pool.Close() })

		addAccountToPool(t, ctx, pool, anansi.Account{
			ID:           "acct-1",
			ExclusiveTTL: 50 * time.Millisecond,
		})

		l1, err := pool.Acquire(ctx, "api.example.com")
		if err != nil {
			t.Fatalf("Acquire(1): %v", err)
		}
		if l1.Account.ID != "acct-1" || l1.Token == "" {
			t.Fatalf("unexpected lease: %+v", l1)
		}

		// Second concurrent acquire MUST fail with ErrNoAvailableAccount + *EgressSaturatedError.
		_, err = pool.Acquire(ctx, "api.example.com")
		var satErr *anansi.EgressSaturatedError
		if !errors.Is(err, anansi.ErrNoAvailableAccount) || !errors.As(err, &satErr) {
			t.Fatalf("Acquire(while leased) = %v, want ErrNoAvailableAccount + *EgressSaturatedError", err)
		}

		// Releasing with a stale/wrong token MUST NOT release the active lease.
		stale := l1
		stale.Token = "wrong-fencing-token"
		_ = pool.Release(ctx, stale)
		if _, err := pool.Acquire(ctx, "api.example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("stale Release unlocked active lease; Acquire err=%v", err)
		}

		// Releasing with valid token frees account immediately.
		if err := pool.Release(ctx, l1); err != nil {
			t.Fatalf("Release(valid): %v", err)
		}
		l2, err := pool.Acquire(ctx, "api.example.com")
		if err != nil {
			t.Fatalf("Acquire(after release): %v", err)
		}

		// Expired lease reclamation without explicit Release.
		time.Sleep(80 * time.Millisecond)
		l3, err := pool.Acquire(ctx, "api.example.com")
		if err != nil {
			t.Fatalf("Acquire(after TTL expiry): %v", err)
		}
		if l3.Token == l2.Token {
			t.Fatalf("expected fresh token after expiry reclamation")
		}
		_ = pool.Release(ctx, l3)
	})

	t.Run("DailyQuotaLimit", func(t *testing.T) {
		ctx := context.Background()
		pool := newPool(t, nil)
		t.Cleanup(func() { _ = pool.Close() })

		addAccountToPool(t, ctx, pool, anansi.Account{
			ID:           "quota-acct",
			MaxDailyUses: 2,
			ExclusiveTTL: time.Second,
		})

		for i := 1; i <= 2; i++ {
			l, err := pool.Acquire(ctx, "quota.example.com")
			if err != nil {
				t.Fatalf("Acquire(%d): %v", i, err)
			}
			_ = pool.Release(ctx, l)
		}
		_, err := pool.Acquire(ctx, "quota.example.com")
		var satErr *anansi.EgressSaturatedError
		if !errors.Is(err, anansi.ErrNoAvailableAccount) || !errors.As(err, &satErr) {
			t.Fatalf("Acquire(over daily quota) = %v, want ErrNoAvailableAccount + *EgressSaturatedError", err)
		}
	})

	t.Run("DaytimeAndOvernightWorkHours", func(t *testing.T) {
		ctx := context.Background()
		nowHour := time.Now().UTC().Hour()

		// Daytime active window: [nowHour, nowHour+1)
		pDayActive := newPool(t, nil)
		t.Cleanup(func() { _ = pDayActive.Close() })
		addAccountToPool(t, ctx, pDayActive, anansi.Account{
			ID:        "day-active",
			WorkHours: [2]int{nowHour, nowHour + 1},
		})
		if l, err := pDayActive.Acquire(ctx, "wh.example.com"); err != nil {
			t.Fatalf("daytime active WorkHours [%d,%d) failed: %v", nowHour, nowHour+1, err)
		} else {
			_ = pDayActive.Release(ctx, l)
		}

		// Daytime inactive window guaranteed not to include nowHour.
		inactStart := (nowHour + 2) % 24
		if inactStart == 23 {
			inactStart = 1
		}
		pDayInactive := newPool(t, nil)
		t.Cleanup(func() { _ = pDayInactive.Close() })
		addAccountToPool(t, ctx, pDayInactive, anansi.Account{
			ID:        "day-inactive",
			WorkHours: [2]int{inactStart, inactStart + 1},
		})
		if _, err := pDayInactive.Acquire(ctx, "wh.example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("daytime inactive WorkHours [%d,%d) err=%v, want ErrNoAvailableAccount", inactStart, inactStart+1, err)
		}

		// Overnight active window (start > end) covering nowHour.
		var nightActive [2]int
		if nowHour >= 2 {
			nightActive = [2]int{nowHour, nowHour - 1}
		} else {
			nightActive = [2]int{22, nowHour + 1}
		}
		pNightActive := newPool(t, nil)
		t.Cleanup(func() { _ = pNightActive.Close() })
		addAccountToPool(t, ctx, pNightActive, anansi.Account{
			ID:        "night-active",
			WorkHours: nightActive,
		})
		if l, err := pNightActive.Acquire(ctx, "wh.example.com"); err != nil {
			t.Fatalf("overnight active WorkHours %v failed: %v", nightActive, err)
		} else {
			_ = pNightActive.Release(ctx, l)
		}

		// Overnight inactive window (start > end) excluding nowHour (possible for hours 0..22).
		if nowHour < 23 {
			nightInactive := [2]int{nowHour + 1, nowHour}
			if nowHour == 0 {
				nightInactive = [2]int{22, 0}
			}
			pNightInactive := newPool(t, nil)
			t.Cleanup(func() { _ = pNightInactive.Close() })
			addAccountToPool(t, ctx, pNightInactive, anansi.Account{
				ID:        "night-inactive",
				WorkHours: nightInactive,
			})
			if _, err := pNightInactive.Acquire(ctx, "wh.example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
				t.Fatalf("overnight inactive WorkHours %v err=%v, want ErrNoAvailableAccount", nightInactive, err)
			}
		}
	})

	t.Run("MonotonicCooldownAndPermanentBan", func(t *testing.T) {
		ctx := context.Background()
		pool := newPool(t, nil)
		t.Cleanup(func() { _ = pool.Close() })

		addAccountToPool(t, ctx, pool, anansi.Account{ID: "cd-acct", ExclusiveTTL: time.Second})

		// Apply 200ms per-host cooldown on a.example.com.
		if err := pool.Report(ctx, anansi.AccountOutcome{
			AccountID: "cd-acct",
			Host:      "a.example.com",
			Cooldown:  200 * time.Millisecond,
		}); err != nil {
			t.Fatalf("Report(cooldown 200ms): %v", err)
		}
		// Shorter cooldown MUST NOT shorten the existing 200ms cooldown.
		if err := pool.Report(ctx, anansi.AccountOutcome{
			AccountID: "cd-acct",
			Host:      "a.example.com",
			Cooldown:  10 * time.Millisecond,
		}); err != nil {
			t.Fatalf("Report(cooldown 10ms): %v", err)
		}

		time.Sleep(35 * time.Millisecond)
		if _, err := pool.Acquire(ctx, "a.example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("monotonic cooldown broken: Acquire(a.example.com) err=%v", err)
		}
		// Sibling host b.example.com remains unaffected.
		lB, err := pool.Acquire(ctx, "b.example.com")
		if err != nil {
			t.Fatalf("Acquire(sibling host): %v", err)
		}
		_ = pool.Release(ctx, lB)

		// Permanent ban MUST reject permanently (no *EgressSaturatedError).
		if err := pool.Report(ctx, anansi.AccountOutcome{AccountID: "cd-acct", Ban: true}); err != nil {
			t.Fatalf("Report(ban): %v", err)
		}
		_, err = pool.Acquire(ctx, "b.example.com")
		var satErr *anansi.EgressSaturatedError
		if !errors.Is(err, anansi.ErrNoAvailableAccount) || errors.As(err, &satErr) {
			t.Fatalf("Acquire(banned) = %v, want permanent ErrNoAvailableAccount without EgressSaturatedError", err)
		}
	})

	t.Run("SpecialCharIDsAndHosts", func(t *testing.T) {
		ctx := context.Background()
		pool := newPool(t, nil)
		t.Cleanup(func() { _ = pool.Close() })

		specialID := "acct|tier:gold|region:us:1"
		specialHost := "api|v2.example.com:8443"
		addAccountToPool(t, ctx, pool, anansi.Account{ID: specialID, ExclusiveTTL: time.Second})

		l, err := pool.Acquire(ctx, specialHost)
		if err != nil {
			t.Fatalf("Acquire(special): %v", err)
		}
		if l.Account.ID != specialID {
			t.Fatalf("got ID %q, want %q", l.Account.ID, specialID)
		}
		if err := pool.Release(ctx, l); err != nil {
			t.Fatalf("Release(special): %v", err)
		}
		if err := pool.Report(ctx, anansi.AccountOutcome{
			AccountID: specialID,
			Host:      specialHost,
			Cooldown:  80 * time.Millisecond,
		}); err != nil {
			t.Fatalf("Report(special): %v", err)
		}
		if _, err := pool.Acquire(ctx, specialHost); !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("expected special-char host cooldown to block, err=%v", err)
		}
	})

	t.Run("ReloginFailureBackoffAndSuccessRefresh", func(t *testing.T) {
		ctx := context.Background()
		var calls atomic.Int32
		relogin := func(_ context.Context, acct anansi.Account) (anansi.Account, error) {
			n := calls.Add(1)
			if n == 1 {
				return acct, errors.New("idp timeout")
			}
			cp := acct.Clone()
			if cp.Headers == nil {
				cp.Headers = make(http.Header)
			}
			cp.Headers.Set("Authorization", "Bearer refreshed-token")
			return cp, nil
		}

		pool := newPool(t, relogin)
		t.Cleanup(func() { _ = pool.Close() })

		addAccountToPool(t, ctx, pool, anansi.Account{ID: "fail-relogin", ExclusiveTTL: time.Second})
		if err := pool.Report(ctx, anansi.AccountOutcome{
			AccountID:   "fail-relogin",
			NeedRelogin: true,
			Cooldown:    5 * time.Second,
		}); err == nil {
			t.Fatal("expected error from failing ReloginFunc on call 1")
		}
		// Failed relogin puts account in backoff cooldown.
		if _, err := pool.Acquire(ctx, "auth.example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("expected failed relogin account to back off, err=%v", err)
		}

		// Second account triggers call 2 -> successful credential refresh.
		addAccountToPool(t, ctx, pool, anansi.Account{ID: "ok-relogin", ExclusiveTTL: time.Second})
		if err := pool.Report(ctx, anansi.AccountOutcome{
			AccountID:   "ok-relogin",
			NeedRelogin: true,
		}); err != nil {
			t.Fatalf("Report(successful relogin): %v", err)
		}
		l, err := pool.Acquire(ctx, "auth.example.com")
		if err != nil {
			t.Fatalf("Acquire(after refresh): %v", err)
		}
		if got := l.Account.Headers.Get("Authorization"); got != "Bearer refreshed-token" {
			t.Fatalf("refreshed Authorization = %q, want Bearer refreshed-token", got)
		}
		_ = pool.Release(ctx, l)
	})

	t.Run("AddRotationResetsNeedsReloginAndReloginClearsCooldowns", func(t *testing.T) {
		ctx := context.Background()

		// 1. Without ReloginFunc, NeedRelogin parks account; Add rotation MUST clear needsRelogin.
		pManual := newPool(t, nil)
		t.Cleanup(func() { _ = pManual.Close() })
		addAccountToPool(t, ctx, pManual, anansi.Account{
			ID:           "rot-acct",
			Headers:      http.Header{"Authorization": {"Bearer old"}},
			ExclusiveTTL: time.Second,
		})
		if err := pManual.Report(ctx, anansi.AccountOutcome{
			AccountID:   "rot-acct",
			NeedRelogin: true,
			Cooldown:    time.Minute,
		}); err != nil {
			t.Fatalf("Report(NeedRelogin): %v", err)
		}
		if _, err := pManual.Acquire(ctx, "api.example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("expected parked needsRelogin account to be unavailable, got %v", err)
		}
		addAccountToPool(t, ctx, pManual, anansi.Account{
			ID:           "rot-acct",
			Headers:      http.Header{"Authorization": {"Bearer rotated"}},
			ExclusiveTTL: time.Second,
		})
		l, err := pManual.Acquire(ctx, "api.example.com")
		if err != nil {
			t.Fatalf("Acquire(after Add credential rotation): %v", err)
		}
		if got := l.Account.Headers.Get("Authorization"); got != "Bearer rotated" {
			t.Fatalf("rotated Authorization = %q, want Bearer rotated", got)
		}
		_ = pManual.Release(ctx, l)

		// 2. Relogin success MUST clear both global and per-host active cooldowns.
		pAuto := newPool(t, func(_ context.Context, acct anansi.Account) (anansi.Account, error) {
			cp := acct.Clone()
			cp.Headers = http.Header{"Authorization": {"Bearer fresh"}}
			return cp, nil
		})
		t.Cleanup(func() { _ = pAuto.Close() })
		addAccountToPool(t, ctx, pAuto, anansi.Account{ID: "cd-relogin", ExclusiveTTL: time.Second})
		if err := pAuto.Report(ctx, anansi.AccountOutcome{
			AccountID: "cd-relogin",
			Cooldown:  time.Minute,
		}); err != nil {
			t.Fatalf("Report(global cooldown): %v", err)
		}
		if err := pAuto.Report(ctx, anansi.AccountOutcome{
			AccountID:   "cd-relogin",
			Host:        "cool.example.com",
			Cooldown:    time.Minute,
			NeedRelogin: true,
		}); err != nil {
			t.Fatalf("Report(host cooldown + relogin): %v", err)
		}
		l2, err := pAuto.Acquire(ctx, "cool.example.com")
		if err != nil {
			t.Fatalf("Acquire(after relogin cleared cooldowns): %v", err)
		}
		if got := l2.Account.Headers.Get("Authorization"); got != "Bearer fresh" {
			t.Fatalf("refreshed Authorization = %q, want Bearer fresh", got)
		}
		_ = pAuto.Release(ctx, l2)
	})
}
