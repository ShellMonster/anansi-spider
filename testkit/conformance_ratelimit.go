package testkit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// RunRateLimiterConformance executes the reusable two-phase RateLimiter SPI
// conformance suite (ADR-03, Invariant 1) against any anansi.RateLimiter.
func RunRateLimiterConformance(t *testing.T, newLimiter func(t *testing.T) anansi.RateLimiter) {
	t.Helper()

	t.Run("AtomicDryRunReservePacing", func(t *testing.T) {
		ctx := context.Background()
		rl := newLimiter(t)
		t.Cleanup(func() { _ = rl.Close() })

		cA := anansi.RateConstraint{
			Scope: anansi.ScopeDomain,
			Key:   "atomic-a.example.com",
			Rule:  anansi.RateRule{Rate: 2.0, Burst: 1},
		}
		cB := anansi.RateConstraint{
			Scope: anansi.ScopeDomain,
			Key:   "atomic-b.example.com",
			Rule:  anansi.RateRule{Rate: 0.1, Burst: 1}, // 10s interval (> default 2s MaxInlineWait)
		}

		// Exhaust B's single burst token so any subsequent batch containing B is denied.
		firstB, err := rl.ReservePacing(ctx, []anansi.RateConstraint{cB})
		if err != nil {
			t.Fatalf("ReservePacing(B first): %v", err)
		}
		if !firstB.Allowed {
			t.Fatalf("expected first B reservation to be allowed, got %+v", firstB)
		}

		// Now request [A, B] together: B requires ~10s wait -> MUST deny with zero TAT advance on A!
		denied, err := rl.ReservePacing(ctx, []anansi.RateConstraint{cA, cB})
		if err != nil {
			t.Fatalf("ReservePacing([A, B]): %v", err)
		}
		if denied.Allowed {
			t.Fatalf("expected [A, B] to be denied due to B's 10s wait, got %+v", denied)
		}
		if denied.Wait <= 0 {
			t.Fatalf("expected positive Wait on denial, got %+v", denied)
		}
		if denied.LimitedBy.Key != cB.Key {
			t.Fatalf("LimitedBy.Key = %q, want %q", denied.LimitedBy.Key, cB.Key)
		}

		// A MUST still have its untouched burst token immediately available (Wait == 0).
		decA, err := rl.ReservePacing(ctx, []anansi.RateConstraint{cA})
		if err != nil {
			t.Fatalf("ReservePacing(A after denied batch): %v", err)
		}
		if !decA.Allowed || decA.Wait != 0 {
			t.Fatalf("partial TAT leak on A after denied batch: got %+v, want Allowed=true Wait=0", decA)
		}
	})

	t.Run("TTLLeasedConcurrencySlots", func(t *testing.T) {
		ctx := context.Background()
		rl := newLimiter(t)
		t.Cleanup(func() { _ = rl.Close() })

		c := anansi.RateConstraint{
			Scope: anansi.ScopeDomain,
			Key:   "slots.example.com",
			Rule:  anansi.RateRule{MaxConcurrency: 2},
		}

		rel1, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{c}, 5*time.Second)
		if err != nil {
			t.Fatalf("AcquireSlot(1): %v", err)
		}
		rel2, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{c}, 5*time.Second)
		if err != nil {
			t.Fatalf("AcquireSlot(2): %v", err)
		}

		// 3rd slot MUST be rejected with *EgressSaturatedError.
		_, err = rl.AcquireSlot(ctx, []anansi.RateConstraint{c}, 5*time.Second)
		var satErr *anansi.EgressSaturatedError
		if !errors.As(err, &satErr) {
			t.Fatalf("AcquireSlot(3) = %v, want *EgressSaturatedError", err)
		}

		// Double-releasing rel1 MUST be idempotent and MUST NOT release slot 2.
		if err := rel1(ctx); err != nil {
			t.Fatalf("rel1 first call: %v", err)
		}
		if err := rel1(ctx); err != nil {
			t.Fatalf("rel1 second call (idempotent): %v", err)
		}

		rel3, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{c}, 5*time.Second)
		if err != nil {
			t.Fatalf("AcquireSlot(3 after rel1): %v", err)
		}
		// Capacity is 2 again (rel2 + rel3), so a 4th acquire MUST fail.
		if _, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{c}, 5*time.Second); !errors.As(err, &satErr) {
			t.Fatalf("AcquireSlot(4) = %v, want *EgressSaturatedError (idempotent release violated)", err)
		}
		_ = rel2(ctx)
		_ = rel3(ctx)

		// Automatic TTL expiry reclamation without explicit release.
		cExp := anansi.RateConstraint{
			Scope: anansi.ScopeDomain,
			Key:   "slots-expire.example.com",
			Rule:  anansi.RateRule{MaxConcurrency: 1},
		}
		if _, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{cExp}, 35*time.Millisecond); err != nil {
			t.Fatalf("AcquireSlot(short TTL): %v", err)
		}
		if _, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{cExp}, 35*time.Millisecond); !errors.As(err, &satErr) {
			t.Fatalf("AcquireSlot(saturated before expiry) = %v, want *EgressSaturatedError", err)
		}
		time.Sleep(70 * time.Millisecond)

		relReclaimed, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{cExp}, time.Second)
		if err != nil {
			t.Fatalf("AcquireSlot(after TTL expiry): %v", err)
		}
		_ = relReclaimed(ctx)
	})

	t.Run("ObserveAIMDAndMonotonicRetryAfter", func(t *testing.T) {
		ctx := context.Background()
		rl := newLimiter(t)
		t.Cleanup(func() { _ = rl.Close() })

		c := anansi.RateConstraint{
			Scope: anansi.ScopeDomain,
			Key:   "aimd.example.com",
			Rule: anansi.RateRule{
				Rate:  10.0,
				Burst: 1,
				Adaptive: anansi.AdaptiveConfig{
					Enabled:        true,
					MinRate:        1.0,
					MaxRate:        10.0,
					Beta:           0.5,
					AdditiveStep:   1.0,
					CooldownWindow: 150 * time.Millisecond,
				},
			},
		}

		// Trigger 429 with explicit Retry-After cooldown (300ms).
		if err := rl.Observe(ctx, anansi.RateFeedback{
			Constraints: []anansi.RateConstraint{c},
			StatusCode:  429,
			RetryAfter:  300 * time.Millisecond,
		}); err != nil {
			t.Fatalf("Observe(429): %v", err)
		}

		// Subsequent healthy 200 observation MUST NOT shorten the active Retry-After cooldown!
		if err := rl.Observe(ctx, anansi.RateFeedback{
			Constraints: []anansi.RateConstraint{c},
			StatusCode:  200,
			Latency:     10 * time.Millisecond,
		}); err != nil {
			t.Fatalf("Observe(200): %v", err)
		}

		// Check pacing while still well within the 300ms cooldown window.
		dec, err := rl.ReservePacing(ctx, []anansi.RateConstraint{c})
		if err != nil {
			t.Fatalf("ReservePacing(during cooldown): %v", err)
		}
		// Unconditionally verify Wait reflects the active Retry-After cooldown
		// even when Allowed is false (F-13).
		if dec.Wait < 50*time.Millisecond {
			t.Fatalf("Retry-After cooldown was shortened or ignored: got %+v", dec)
		}

		// Verify AIMD backoff actually slows pacing on a dedicated key (F-13).
		cAimd := anansi.RateConstraint{
			Scope: anansi.ScopeDomain,
			Key:   "aimd-slowdown.example.com",
			Rule: anansi.RateRule{
				Rate:  20.0, // 50ms baseline interval
				Burst: 1,
				Adaptive: anansi.AdaptiveConfig{
					Enabled:      true,
					MinRate:      2.0,
					MaxRate:      20.0,
					Beta:         0.5,
					AdditiveStep: 1.0,
				},
			},
		}
		if _, err := rl.ReservePacing(ctx, []anansi.RateConstraint{cAimd}); err != nil {
			t.Fatalf("ReservePacing(baseline 1): %v", err)
		}
		baseDec, err := rl.ReservePacing(ctx, []anansi.RateConstraint{cAimd})
		if err != nil {
			t.Fatalf("ReservePacing(baseline 2): %v", err)
		}
		time.Sleep(baseDec.Wait + 60*time.Millisecond)

		// Three 429 throttles reduce rate 20 -> 10 -> 5 -> 2.5 req/s (~400ms interval).
		for range 3 {
			if err := rl.Observe(ctx, anansi.RateFeedback{
				Constraints: []anansi.RateConstraint{cAimd},
				StatusCode:  429,
			}); err != nil {
				t.Fatalf("Observe(429 backoff): %v", err)
			}
		}
		if _, err := rl.ReservePacing(ctx, []anansi.RateConstraint{cAimd}); err != nil {
			t.Fatalf("ReservePacing(post-aimd 1): %v", err)
		}
		slowDec, err := rl.ReservePacing(ctx, []anansi.RateConstraint{cAimd})
		if err != nil {
			t.Fatalf("ReservePacing(post-aimd 2): %v", err)
		}
		if slowDec.Wait < 150*time.Millisecond || slowDec.Wait <= baseDec.Wait {
			t.Fatalf("AIMD 429 backoff did not slow pacing: baseline=%v post-aimd=%+v", baseDec.Wait, slowDec)
		}

		// After healthy recovery observations, Observe continues to succeed cleanly.
		for range 5 {
			if err := rl.Observe(ctx, anansi.RateFeedback{
				Constraints: []anansi.RateConstraint{cAimd},
				StatusCode:  200,
			}); err != nil {
				t.Fatalf("Observe(200 recovery): %v", err)
			}
		}
	})

	t.Run("InvalidRatesRejectedOrSafe", func(t *testing.T) {
		ctx := context.Background()
		rl := newLimiter(t)
		t.Cleanup(func() { _ = rl.Close() })

		badRates := []float64{math.NaN(), math.Inf(1), math.Inf(-1), -5.0}
		for i, bad := range badRates {
			key := fmt.Sprintf("invalid-rate-%d.example.com", i)
			dec, err := rl.ReservePacing(ctx, []anansi.RateConstraint{{
				Scope: anansi.ScopeDomain,
				Key:   key,
				Rule:  anansi.RateRule{Rate: bad, Burst: 1},
			}})
			if err != nil {
				// Strict rejection (e.g. ext/redis) satisfies the contract.
				continue
			}
			// In-memory limiters may treat non-positive/NaN/Inf rates as inactive;
			// verify non-negative wait and zero state corruption for subsequent valid calls.
			if dec.Wait < 0 {
				t.Fatalf("ReservePacing(rate=%v) returned negative Wait: %v", bad, dec.Wait)
			}
			validDec, validErr := rl.ReservePacing(ctx, []anansi.RateConstraint{{
				Scope: anansi.ScopeDomain,
				Key:   key,
				Rule:  anansi.RateRule{Rate: 10, Burst: 1},
			}})
			if validErr != nil || !validDec.Allowed || validDec.Wait < 0 {
				t.Fatalf("subsequent valid ReservePacing after rate=%v failed: dec=%+v err=%v", bad, validDec, validErr)
			}
		}
	})
}
