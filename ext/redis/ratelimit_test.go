package redis_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
)

func TestRateLimiterDryRunBatchGCRAAtomicity(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	ctx := context.Background()

	rl, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client:        client,
		Spider:        "rltest",
		MaxInlineWait: 200 * time.Millisecond,
		Clock:         clk.Now,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	defer rl.Close()

	// Fast constraint A (10 rps, burst 1) and slow constraint B (1 rps, burst 1 -> 1s interval).
	cA := anansi.RateConstraint{
		Scope: anansi.ScopeGlobal,
		Key:   "global",
		Rule:  anansi.RateRule{Rate: 10, Burst: 1},
	}
	cB := anansi.RateConstraint{
		Scope: anansi.ScopeDomain,
		Key:   "slow.example",
		Rule:  anansi.RateRule{Rate: 1, Burst: 1},
	}

	// Exhaust B's burst first.
	dec, err := rl.ReservePacing(ctx, []anansi.RateConstraint{cB})
	if err != nil || !dec.Allowed || dec.Wait != 0 {
		t.Fatalf("initial B reserve = (%+v, %v), want Allowed=true Wait=0", dec, err)
	}

	// PeekPacing on [A, B] must report Allowed=false limited by B (~1s > 200ms).
	peek, err := rl.PeekPacing(ctx, []anansi.RateConstraint{cA, cB})
	if err != nil || peek.Allowed || peek.LimitedBy.Key != "slow.example" {
		t.Fatalf("PeekPacing = (%+v, %v), want denied by slow.example", peek, err)
	}

	// ReservePacing on [A, B] MUST reject (1s > 200ms) and advance ZERO TATs on A!
	dec, err = rl.ReservePacing(ctx, []anansi.RateConstraint{cA, cB})
	if err != nil {
		t.Fatalf("ReservePacing [A, B]: %v", err)
	}
	if dec.Allowed || dec.LimitedBy.Key != "slow.example" || dec.Wait < 900*time.Millisecond {
		t.Fatalf("expected denied by slow.example with ~1s wait, got %+v", dec)
	}

	// Verify A's Redis key was NOT created/mutated at all!
	exists, err := client.Exists(ctx, "{anansi:rltest:rl}:gcra:global:global").Result()
	if err != nil {
		t.Fatalf("Exists: %v", err)
	}
	if exists != 0 {
		t.Fatalf("dry-run atomicity violated: constraint A TAT was mutated on denied batch")
	}

	// Verify PEXPIRE was set on B's key.
	pttl, err := client.PTTL(ctx, "{anansi:rltest:rl}:gcra:domain:slow.example").Result()
	if err != nil || pttl <= 0 {
		t.Fatalf("expected positive PEXPIRE on GCRA key, got %v err=%v", pttl, err)
	}

	// Reserve A alone: must succeed immediately with Wait == 0.
	decA, err := rl.ReservePacing(ctx, []anansi.RateConstraint{cA})
	if err != nil || !decA.Allowed || decA.Wait != 0 {
		t.Fatalf("ReservePacing A = (%+v, %v), want Allowed=true Wait=0", decA, err)
	}

	// Advance 900ms: B wait is now 100ms <= 200ms MaxInlineWait -> Allowed=true with Wait=100ms.
	clk.Advance(900 * time.Millisecond)
	decBoth, err := rl.ReservePacing(ctx, []anansi.RateConstraint{cA, cB})
	if err != nil || !decBoth.Allowed || decBoth.Wait != 100*time.Millisecond {
		t.Fatalf("ReservePacing after 900ms = (%+v, %v), want Allowed=true Wait=100ms", decBoth, err)
	}
}

func TestRateLimiterTTLConcurrencySlotsAndAtomicRollback(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	ctx := context.Background()

	rl, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client: client,
		Spider: "slots",
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	defer rl.Close()

	cGlobal := anansi.RateConstraint{
		Scope: anansi.ScopeGlobal,
		Key:   "global",
		Rule:  anansi.RateRule{MaxConcurrency: 2},
	}
	cDomain := anansi.RateConstraint{
		Scope: anansi.ScopeDomain,
		Key:   "api.example",
		Rule:  anansi.RateRule{MaxConcurrency: 1},
	}

	// Acquire 1 slot on [global, domain] with 5s TTL.
	rel1, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{cGlobal, cDomain}, 5*time.Second)
	if err != nil {
		t.Fatalf("AcquireSlot 1: %v", err)
	}

	// Second acquire on [global, domain] MUST fail with *EgressSaturatedError
	// AND must NOT leak a slot on cGlobal (atomic rollback!).
	_, err = rl.AcquireSlot(ctx, []anansi.RateConstraint{cGlobal, cDomain}, 5*time.Second)
	var sat *anansi.EgressSaturatedError
	if !errors.As(err, &sat) || sat.RetryAfter <= 0 {
		t.Fatalf("expected *EgressSaturatedError with positive RetryAfter, got %v", err)
	}
	gCard, err := client.ZCard(ctx, "{anansi:slots:rl}:slots:global:global").Result()
	if err != nil || gCard != 1 {
		t.Fatalf("global slot count = %d (err=%v), want 1 (atomic rollback failed)", gCard, err)
	}

	// Acquire on cGlobal alone must still succeed (cap=2, current=1).
	relGlobal, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{cGlobal}, 5*time.Second)
	if err != nil {
		t.Fatalf("AcquireSlot global-only: %v", err)
	}

	// Idempotent release of relGlobal must only remove its own token, not rel1's.
	if err := relGlobal(ctx); err != nil {
		t.Fatalf("relGlobal 1: %v", err)
	}
	if err := relGlobal(ctx); err != nil {
		t.Fatalf("relGlobal 2 (idempotent): %v", err)
	}
	if gCard, _ := client.ZCard(ctx, "{anansi:slots:rl}:slots:global:global").Result(); gCard != 1 {
		t.Fatalf("expected rel1 still holding global slot (card=1), got %d", gCard)
	}

	// Simulate worker crash: do NOT call rel1; advance clock past 5s TTL -> auto-pruned!
	clk.Advance(6 * time.Second)
	rel2, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{cGlobal, cDomain}, 5*time.Second)
	if err != nil {
		t.Fatalf("AcquireSlot after TTL expiry: %v", err)
	}
	if err := rel2(ctx); err != nil {
		t.Fatalf("rel2: %v", err)
	}
	// Late release of expired rel1 is a safe no-op.
	if err := rel1(ctx); err != nil {
		t.Fatalf("late rel1: %v", err)
	}
}

func TestRateLimiterObserveAIMDAndRetryAfter(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	ctx := context.Background()

	rl, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client:       client,
		Spider:       "aimd",
		NoInlineWait: true,
		Clock:        clk.Now,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	defer rl.Close()

	c := anansi.RateConstraint{
		Scope: anansi.ScopeDomain,
		Key:   "aimd.example",
		Rule: anansi.RateRule{
			Rate:  10,
			Burst: 1,
			Adaptive: anansi.AdaptiveConfig{
				Enabled:      true,
				MinRate:      2,
				MaxRate:      10,
				AdditiveStep: 1,
				Beta:         0.5,
			},
		},
	}

	// 429 with Retry-After: 3s should halve rate (10 -> 5) and push TAT forward 3s.
	if err := rl.Observe(ctx, anansi.RateFeedback{
		Constraints: []anansi.RateConstraint{c},
		StatusCode:  429,
		RetryAfter:  3 * time.Second,
	}); err != nil {
		t.Fatalf("Observe 429: %v", err)
	}

	rate, ok, err := rl.EffectiveRate(ctx, c.Scope, c.Key)
	if err != nil || !ok || rate != 5.0 {
		t.Fatalf("EffectiveRate after 429 = (%v, %v, %v), want (5.0, true, nil)", rate, ok, err)
	}

	dec, err := rl.ReservePacing(ctx, []anansi.RateConstraint{c})
	if err != nil || dec.Allowed || dec.Wait < 2900*time.Millisecond {
		t.Fatalf("expected ~3s Retry-After pushback, got %+v err=%v", dec, err)
	}

	// Healthy 200 OK additively increases rate (5 -> 6).
	if err := rl.Observe(ctx, anansi.RateFeedback{
		Constraints: []anansi.RateConstraint{c},
		StatusCode:  200,
	}); err != nil {
		t.Fatalf("Observe 200: %v", err)
	}
	rate, ok, err = rl.EffectiveRate(ctx, c.Scope, c.Key)
	if err != nil || !ok || rate != 6.0 {
		t.Fatalf("EffectiveRate after 200 = (%v, %v, %v), want (6.0, true, nil)", rate, ok, err)
	}
}

func TestRateLimiterAcquireSlotNeverShortensExistingTTL(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	ctx := context.Background()

	rl, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client: client,
		Spider: "slotttl",
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	defer rl.Close()

	c := anansi.RateConstraint{
		Scope: anansi.ScopeDomain,
		Key:   "long-short.example",
		Rule:  anansi.RateRule{MaxConcurrency: 2},
	}
	slotKey := "{anansi:slotttl:rl}:slots:domain:long-short.example"

	// Acquire a long-TTL (2m) slot first.
	relLong, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{c}, 2*time.Minute)
	if err != nil {
		t.Fatalf("AcquireSlot long: %v", err)
	}
	defer relLong(ctx)

	pttlBefore, err := client.PTTL(ctx, slotKey).Result()
	if err != nil {
		t.Fatalf("PTTL before: %v", err)
	}
	if pttlBefore < 2*time.Minute {
		t.Fatalf("PTTL after 2m acquire = %v, want >= 2m", pttlBefore)
	}

	// Acquire a short-TTL (10s) slot on the same key.
	relShort, err := rl.AcquireSlot(ctx, []anansi.RateConstraint{c}, 10*time.Second)
	if err != nil {
		t.Fatalf("AcquireSlot short: %v", err)
	}
	defer relShort(ctx)

	pttlAfter, err := client.PTTL(ctx, slotKey).Result()
	if err != nil {
		t.Fatalf("PTTL after: %v", err)
	}
	if pttlAfter < 2*time.Minute {
		t.Fatalf("PTTL was shortened by 10s acquire: before=%v after=%v, want >= 2m", pttlBefore, pttlAfter)
	}
}

func TestRateLimiterObserveHealthyDoesNotTruncateLongCooldownTTL(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	ctx := context.Background()

	rl, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client:       client,
		Spider:       "aimdttl",
		NoInlineWait: true,
		ColdKeyTTL:   10 * time.Second, // deliberately much shorter than RetryAfter below
		Clock:        clk.Now,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	defer rl.Close()

	c := anansi.RateConstraint{
		Scope: anansi.ScopeDomain,
		Key:   "cooldown-ttl.example",
		Rule: anansi.RateRule{
			Rate:  10,
			Burst: 1,
			Adaptive: anansi.AdaptiveConfig{
				Enabled:      true,
				MinRate:      2,
				MaxRate:      10,
				AdditiveStep: 1,
				Beta:         0.5,
			},
		},
	}
	gcraKey := "{anansi:aimdttl:rl}:gcra:domain:cooldown-ttl.example"

	// Apply a long 3m Retry-After cooldown (far exceeding 10s ColdKeyTTL).
	if err := rl.Observe(ctx, anansi.RateFeedback{
		Constraints: []anansi.RateConstraint{c},
		StatusCode:  429,
		RetryAfter:  3 * time.Minute,
	}); err != nil {
		t.Fatalf("Observe 429: %v", err)
	}

	pttlBefore, err := client.PTTL(ctx, gcraKey).Result()
	if err != nil {
		t.Fatalf("PTTL before: %v", err)
	}
	if pttlBefore < 3*time.Minute {
		t.Fatalf("PTTL after 3m Retry-After = %v, want >= 3m", pttlBefore)
	}

	// Immediately follow with a healthy 200 OK AIMD response (mutates rate 5 -> 6).
	if err := rl.Observe(ctx, anansi.RateFeedback{
		Constraints: []anansi.RateConstraint{c},
		StatusCode:  200,
	}); err != nil {
		t.Fatalf("Observe 200: %v", err)
	}

	pttlAfter, err := client.PTTL(ctx, gcraKey).Result()
	if err != nil {
		t.Fatalf("PTTL after: %v", err)
	}
	if pttlAfter < 3*time.Minute {
		t.Fatalf("PTTL truncated by healthy AIMD Observe: before=%v after=%v, want >= 3m", pttlBefore, pttlAfter)
	}

	// Verify cooldown remains fully intact.
	dec, err := rl.ReservePacing(ctx, []anansi.RateConstraint{c})
	if err != nil {
		t.Fatalf("ReservePacing: %v", err)
	}
	if dec.Allowed || dec.Wait < 2*time.Minute+50*time.Second {
		t.Fatalf("expected ~3m cooldown to remain intact, got %+v", dec)
	}
}

func TestRedisPolicyProviderHotReloadPubSub(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	// Seed an initial plain JSON rule (simulating direct operator edit in Redis).
	rulesKey := "{anansi:pol:policy}:rules"
	if err := client.HSet(ctx, rulesKey, "default", `{"rate":2,"burst":1,"max_concurrency":2}`).Err(); err != nil {
		t.Fatalf("seed HSet: %v", err)
	}

	provider, err := aredis.NewRedisPolicyProvider(ctx, aredis.PolicyProviderConfig{
		Client: client,
		Spider: "pol",
	})
	if err != nil {
		t.Fatalf("NewRedisPolicyProvider: %v", err)
	}
	defer provider.Close()

	req := anansi.NewRequest("https://api.example.com/v1/items")
	cs := provider.ResolveConstraints(req, nil, "")
	if len(cs) != 1 || cs[0].Rule.Rate != 2 {
		t.Fatalf("initial constraints = %+v, want default rate=2", cs)
	}

	// Hot-update via SetRule (writes Hash + publishes Pub/Sub reload).
	if err := provider.SetRule(ctx, "domain:api.example.com", anansi.RateRule{
		Rate:           25,
		Burst:          5,
		MaxConcurrency: 4,
	}); err != nil {
		t.Fatalf("SetRule: %v", err)
	}

	// Wait briefly for Pub/Sub goroutine to hot-swap atomic.Pointer.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cs = provider.ResolveConstraints(req, nil, "")
		if len(cs) == 1 && cs[0].Rule.Rate == 25 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(cs) != 1 || cs[0].Rule.Rate != 25 || cs[0].Rule.Burst != 5 {
		t.Fatalf("hot-reloaded constraints = %+v, want rate=25 burst=5", cs)
	}

	// DeleteRule should revert back to default rule via Pub/Sub.
	if err := provider.DeleteRule(ctx, "domain:api.example.com"); err != nil {
		t.Fatalf("DeleteRule: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cs = provider.ResolveConstraints(req, nil, "")
		if len(cs) == 1 && cs[0].Rule.Rate == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(cs) != 1 || cs[0].Rule.Rate != 2 {
		t.Fatalf("reverted constraints = %+v, want rate=2", cs)
	}
}
