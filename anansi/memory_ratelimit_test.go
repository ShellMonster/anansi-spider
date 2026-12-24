package anansi_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestMemoryRateLimiterGCRADryRunNonAdvancement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		rl := anansi.NewMemoryRateLimiter(anansi.WithLimiterMaxInlineWait(500 * time.Millisecond))
		defer rl.Close()

		fastC := anansi.RateConstraint{
			Scope: anansi.ScopeGlobal,
			Key:   "global",
			Rule:  anansi.RateRule{Rate: 10, Burst: 1}, // 100ms interval
		}
		slowC := anansi.RateConstraint{
			Scope: anansi.ScopeDomain,
			Key:   "slow.example.com",
			Rule:  anansi.RateRule{Rate: 1, Burst: 1}, // 1s interval
		}

		// First request passes both constraints immediately (wait=0).
		dec, err := rl.ReservePacing(ctx, []anansi.RateConstraint{slowC, fastC})
		if err != nil {
			t.Fatalf("ReservePacing #1 failed: %v", err)
		}
		if !dec.Allowed || dec.Wait != 0 {
			t.Fatalf("expected immediate allow, got %+v", dec)
		}

		// Second request immediately at t=0: slowC needs 1s (> 500ms MaxInlineWait).
		// Dry-run MUST reject and advance ZERO TATs (including fastC!).
		dec, err = rl.ReservePacing(ctx, []anansi.RateConstraint{fastC, slowC})
		if err != nil {
			t.Fatalf("ReservePacing #2 failed: %v", err)
		}
		if dec.Allowed {
			t.Fatalf("expected Allowed=false when wait exceeds MaxInlineWait, got %+v", dec)
		}
		if dec.Wait != time.Second {
			t.Fatalf("expected Wait=1s, got %s", dec.Wait)
		}
		if dec.LimitedBy.Scope != anansi.ScopeDomain || dec.LimitedBy.Key != "slow.example.com" {
			t.Fatalf("unexpected LimitedBy: %+v", dec.LimitedBy)
		}

		// Verify fastC TAT was NOT advanced by the rejected dry-run:
		// after 100ms (fastC's single interval from request #1), fastC MUST allow immediately!
		time.Sleep(100 * time.Millisecond)
		decFast, err := rl.ReservePacing(ctx, []anansi.RateConstraint{fastC})
		if err != nil {
			t.Fatalf("ReservePacing fastC failed: %v", err)
		}
		if !decFast.Allowed || decFast.Wait != 0 {
			t.Fatalf("dry-run rejection leaked TAT advancement onto fastC: got %+v", decFast)
		}

		// At t=600ms, slowC has 400ms remaining (<= 500ms MaxInlineWait), so ReservePacing
		// MUST commit inline and return Allowed=true, Wait=400ms.
		time.Sleep(500 * time.Millisecond)
		decInline, err := rl.ReservePacing(ctx, []anansi.RateConstraint{slowC})
		if err != nil {
			t.Fatalf("ReservePacing inline failed: %v", err)
		}
		if !decInline.Allowed || decInline.Wait != 400*time.Millisecond {
			t.Fatalf("expected inline allow with 400ms wait, got %+v", decInline)
		}
	})
}

func TestMemoryRateLimiterJitter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		rl := anansi.NewMemoryRateLimiter(
			anansi.WithLimiterMaxInlineWait(5*time.Second),
			anansi.WithJitterFunc(func(maxJitter time.Duration) time.Duration {
				return maxJitter / 2 // deterministic 100ms for Jitter=200ms
			}),
		)
		defer rl.Close()

		c := anansi.RateConstraint{
			Scope: anansi.ScopeDomain,
			Key:   "jitter.example.com",
			Rule:  anansi.RateRule{Rate: 1, Burst: 1, Jitter: 200 * time.Millisecond},
		}

		dec1, err := rl.ReservePacing(ctx, []anansi.RateConstraint{c})
		if err != nil || !dec1.Allowed || dec1.Wait != 0 {
			t.Fatalf("first call unexpected: %+v err=%v", dec1, err)
		}

		dec2, err := rl.ReservePacing(ctx, []anansi.RateConstraint{c})
		if err != nil || !dec2.Allowed {
			t.Fatalf("second call unexpected: %+v err=%v", dec2, err)
		}
		if dec2.Wait != 1100*time.Millisecond {
			t.Fatalf("expected 1.1s wait (1s interval + 100ms jitter), got %s", dec2.Wait)
		}
	})
}

func TestMemoryRateLimiterConcurrencySlotTTLAndAtomicity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		rl := anansi.NewMemoryRateLimiter()
		defer rl.Close()

		globalC := anansi.RateConstraint{
			Scope: anansi.ScopeGlobal,
			Key:   "global",
			Rule:  anansi.RateRule{MaxConcurrency: 2},
		}
		domainC := anansi.RateConstraint{
			Scope: anansi.ScopeDomain,
			Key:   "narrow.example.com",
			Rule:  anansi.RateRule{MaxConcurrency: 1},
		}

		// Acquire slot #1 for both global and domain with 2s TTL.
		rel1, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{globalC, domainC}, 2*time.Second)
		if err != nil {
			t.Fatalf("AcquireSlot #1 failed: %v", err)
		}

		// Acquire slot #2 for same pair: domainC is saturated (1/1).
		// MUST return *EgressSaturatedError and MUST NOT leak a slot on globalC!
		rel2, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{globalC, domainC}, 2*time.Second)
		var satErr *anansi.EgressSaturatedError
		if !errors.As(err, &satErr) {
			t.Fatalf("expected *EgressSaturatedError, got %v", err)
		}
		if rel2 != nil {
			t.Fatalf("expected nil release on error")
		}
		if satErr.RetryAfter != 2*time.Second {
			t.Fatalf("expected RetryAfter=2s, got %s", satErr.RetryAfter)
		}

		// Verify globalC was NOT leaked: we can still acquire a 2nd globalC slot on another domain.
		otherDomain := anansi.RateConstraint{
			Scope: anansi.ScopeDomain,
			Key:   "other.example.com",
			Rule:  anansi.RateRule{MaxConcurrency: 1},
		}
		relOther, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{globalC, otherDomain}, 5*time.Second)
		if err != nil {
			t.Fatalf("globalC slot leaked on failed AcquireSlot: %v", err)
		}

		// Release is idempotent.
		if err := relOther(ctx); err != nil {
			t.Fatalf("first release failed: %v", err)
		}
		if err := relOther(ctx); err != nil {
			t.Fatalf("second idempotent release failed: %v", err)
		}

		// Do NOT release rel1; let its 2s TTL expire to simulate a crashed worker.
		time.Sleep(2 * time.Second)
		relAfterExpiry, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{globalC, domainC}, 2*time.Second)
		if err != nil {
			t.Fatalf("expired slot was not auto-reclaimed: %v", err)
		}
		_ = rel1(ctx) // late release of expired slot must be safe and must NOT remove relAfterExpiry!

		// Domain slot held by relAfterExpiry must still be occupied.
		if _, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{domainC}, 2*time.Second); !errors.As(err, &satErr) {
			t.Fatalf("late release of expired slot corrupted active slot: err=%v", err)
		}
		_ = relAfterExpiry(ctx)
	})
}

func TestMemoryRateLimiterAIMDAndRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		rl := anansi.NewMemoryRateLimiter(anansi.WithLimiterMaxInlineWait(0))
		defer rl.Close()

		c := anansi.RateConstraint{
			Scope: anansi.ScopeDomain,
			Key:   "aimd.example.com",
			Rule: anansi.RateRule{
				Rate:  10,
				Burst: 1,
				Adaptive: anansi.AdaptiveConfig{
					Enabled:        true,
					MinRate:        2,
					MaxRate:        10,
					AdditiveStep:   1,
					Beta:           0.5,
					CooldownWindow: 3 * time.Second,
				},
			},
		}

		// Warm up initial state.
		if dec, err := rl.ReservePacing(ctx, []anansi.RateConstraint{c}); err != nil || !dec.Allowed {
			t.Fatalf("initial ReservePacing failed: %+v err=%v", dec, err)
		}

		// 429 with explicit Retry-After=5s cuts rate 10 -> 5 and enforces 5s cooldown.
		if err := rl.Observe(ctx, anansi.RateFeedback{
			Constraints: []anansi.RateConstraint{c},
			StatusCode:  429,
			RetryAfter:  5 * time.Second,
		}); err != nil {
			t.Fatalf("Observe 429 failed: %v", err)
		}
		rate, ok := rl.EffectiveRate(c.Scope, c.Key)
		if !ok || math.Abs(rate-5.0) > 1e-9 {
			t.Fatalf("rate after 429 = %v (ok=%v), want 5.0", rate, ok)
		}

		// Immediately rejected with ~5s wait.
		dec, err := rl.ReservePacing(ctx, []anansi.RateConstraint{c})
		if err != nil {
			t.Fatalf("ReservePacing during cooldown failed: %v", err)
		}
		if dec.Allowed || dec.Wait != 5*time.Second {
			t.Fatalf("expected 5s cooldown wait, got %+v", dec)
		}

		// Repeated 503s clamp rate down to MinRate=2.
		for range 3 {
			_ = rl.Observe(ctx, anansi.RateFeedback{
				Constraints: []anansi.RateConstraint{c},
				StatusCode:  503,
			})
		}
		rate, _ = rl.EffectiveRate(c.Scope, c.Key)
		if math.Abs(rate-2.0) > 1e-9 {
			t.Fatalf("rate after repeated 503 = %v, want MinRate 2.0", rate)
		}

		// Wait past cooldown; 10 consecutive 200 OKs recover rate by +1 up to MaxRate=10.
		time.Sleep(5 * time.Second)
		for range 10 {
			_ = rl.Observe(ctx, anansi.RateFeedback{
				Constraints: []anansi.RateConstraint{c},
				StatusCode:  200,
			})
		}
		rate, _ = rl.EffectiveRate(c.Scope, c.Key)
		if math.Abs(rate-10.0) > 1e-9 {
			t.Fatalf("rate after 2xx recovery = %v, want MaxRate 10.0", rate)
		}

		// Verify pacing allows immediately after cooldown and uses recovered 10 rps (100ms interval).
		dec1, _ := rl.ReservePacing(ctx, []anansi.RateConstraint{c})
		if !dec1.Allowed {
			t.Fatalf("expected allow after cooldown, got %+v", dec1)
		}
		dec2, _ := rl.ReservePacing(ctx, []anansi.RateConstraint{c})
		if dec2.Allowed || dec2.Wait != 100*time.Millisecond {
			t.Fatalf("expected 100ms wait at recovered 10 rps, got %+v", dec2)
		}
	})
}

func TestMemoryRateLimiterColdKeyEviction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		rl := anansi.NewMemoryRateLimiter(anansi.WithColdKeyTTL(5 * time.Second))
		defer rl.Close()

		for i := range 20 {
			c := anansi.RateConstraint{
				Scope: anansi.ScopeEgressIP,
				Key:   fmt.Sprintf("proxy-%d", i),
				Rule:  anansi.RateRule{Rate: 10, Burst: 1},
			}
			if _, err := rl.ReservePacing(ctx, []anansi.RateConstraint{c}); err != nil {
				t.Fatalf("ReservePacing failed: %v", err)
			}
		}
		if got := rl.KeyCount(); got != 20 {
			t.Fatalf("KeyCount = %d, want 20", got)
		}

		// Before TTL expires, Sweep evicts nothing.
		time.Sleep(4 * time.Second)
		if evicted := rl.Sweep(); evicted != 0 {
			t.Fatalf("evicted %d keys before TTL", evicted)
		}

		// After TTL expires, all idle keys are evicted.
		time.Sleep(2 * time.Second)
		if evicted := rl.Sweep(); evicted != 20 {
			t.Fatalf("evicted %d keys after TTL, want 20", evicted)
		}
		if got := rl.KeyCount(); got != 0 {
			t.Fatalf("KeyCount after sweep = %d, want 0", got)
		}
	})
}

func TestPolicyRegistryPrecedenceAndHotSwap(t *testing.T) {
	reg := anansi.NewPolicyRegistry().
		DefaultRule(anansi.RateRule{Rate: 1, Burst: 1}).
		DomainRule("*.example.com", anansi.RateRule{Rate: 5, Burst: 2}).
		DomainRule("api.example.com", anansi.RateRule{Rate: 10, Burst: 3}).
		URLPrefixRule("api.example.com/v2", anansi.RateRule{Rate: 20, Burst: 4}).
		URLPrefixRule("api.example.com/v2/admin", anansi.RateRule{Rate: 2, Burst: 1}).
		EgressIPRule(anansi.RateRule{Rate: 50, Burst: 5}).
		TargetIPRule(anansi.RateRule{Rate: 30, Burst: 3})

	proxy := &anansi.ProxyEndpoint{ID: "p1", URL: "http://10.0.0.1:8080"}

	cases := []struct {
		name      string
		url       string
		wantRate  float64
		wantKey   string
		wantBkt   string
	}{
		{
			name:     "longest exact path prefix wins",
			url:      "https://api.example.com/v2/admin/users",
			wantRate: 2,
			wantKey:  "api.example.com/v2/admin",
			wantBkt:  "api.example.com/v2/admin",
		},
		{
			name:     "shorter exact path prefix wins over exact domain",
			url:      "https://api.example.com/v2/items",
			wantRate: 20,
			wantKey:  "api.example.com/v2",
			wantBkt:  "api.example.com/v2",
		},
		{
			name:     "exact domain wins over wildcard",
			url:      "https://api.example.com/v1/items",
			wantRate: 10,
			wantKey:  "api.example.com",
			wantBkt:  "api.example.com",
		},
		{
			name:     "wildcard wins over default",
			url:      "https://shop.example.com/products",
			wantRate: 5,
			wantKey:  "shop.example.com",
			wantBkt:  "shop.example.com",
		},
		{
			name:     "default fallback",
			url:      "https://other.org/index",
			wantRate: 1,
			wantKey:  "other.org",
			wantBkt:  "other.org",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := anansi.NewRequest(tc.url)
			if gotBkt := reg.ResolveBucket(req); gotBkt != tc.wantBkt {
				t.Fatalf("ResolveBucket = %q, want %q", gotBkt, tc.wantBkt)
			}
			constraints := reg.ResolveConstraints(req, proxy, "93.184.216.34")
			if len(constraints) != 3 {
				t.Fatalf("expected 3 constraints (Domain, TargetIP, EgressIP), got %d: %+v", len(constraints), constraints)
			}
			if constraints[0].Scope != anansi.ScopeDomain || constraints[0].Key != tc.wantKey || constraints[0].Rule.Rate != tc.wantRate {
				t.Fatalf("domain constraint = %+v, want key=%q rate=%v", constraints[0], tc.wantKey, tc.wantRate)
			}
			if constraints[1].Scope != anansi.ScopeTargetIP || constraints[1].Key != "93.184.216.34" {
				t.Fatalf("target IP constraint = %+v", constraints[1])
			}
			if constraints[2].Scope != anansi.ScopeEgressIP || constraints[2].Key != "p1" {
				t.Fatalf("egress IP constraint = %+v", constraints[2])
			}
		})
	}

	// Concurrent lock-free reads during atomic hot-swap via UpdateRules.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := anansi.NewRequest("https://api.example.com/v1/items")
			for {
				select {
				case <-stop:
					return
				default:
					cs := reg.ResolveConstraints(req, nil, "")
					if len(cs) != 1 || (cs[0].Rule.Rate != 10 && cs[0].Rule.Rate != 99) {
						t.Errorf("observed inconsistent snapshot during hot-swap: %+v", cs)
						return
					}
				}
			}
		}()
	}

	for i := range 50 {
		rate := 10.0
		if i%2 == 1 {
			rate = 99.0
		}
		reg.UpdateRules(func(b *anansi.PolicyBuilder) {
			b.DefaultRule(anansi.RateRule{Rate: rate, Burst: 1})
		})
	}
	close(stop)
	wg.Wait()
}

func BenchmarkMemoryRateLimiterReserve(b *testing.B) {
	ctx := context.Background()
	rl := anansi.NewMemoryRateLimiter(anansi.WithLimiterMaxInlineWait(0))
	defer rl.Close()

	constraints := []anansi.RateConstraint{
		{Scope: anansi.ScopeGlobal, Key: "global", Rule: anansi.RateRule{Rate: 1e9, Burst: 1e6}},
		{Scope: anansi.ScopeDomain, Key: "example.com", Rule: anansi.RateRule{Rate: 1e9, Burst: 1e6}},
		{Scope: anansi.ScopeEgressIP, Key: "proxy-1", Rule: anansi.RateRule{Rate: 1e9, Burst: 1e6}},
	}

	// Warm up shard map entries.
	_, _ = rl.ReservePacing(ctx, constraints)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dec, err := rl.ReservePacing(ctx, constraints)
		if err != nil || !dec.Allowed {
			b.Fatalf("ReservePacing failed: %+v err=%v", dec, err)
		}
	}
}
