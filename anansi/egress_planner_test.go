package anansi_test

import (
	"context"
	"errors"
	"net/netip"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	internaldns "github.com/ShellMonster/anansi-spider/internal/dns"
)

func TestMemoryProxyPoolCooldownExpiryAndEviction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		now := time.Now()
		pool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
			{ID: "p-live", URL: "http://10.0.0.1:8080"},
			{ID: "p-expiring", URL: "http://10.0.0.2:8080", ExpiresAt: now.Add(2 * time.Second)},
			{ID: "p-flaky", URL: "http://10.0.0.3:8080"},
		}, anansi.WithMaxFailedTimes(2))
		defer pool.Close()

		// Cool down p-live on example.com for 5s.
		pool.Report(ctx, anansi.ProxyOutcome{
			ProxyID:  "p-live",
			Host:     "example.com",
			Success:  false,
			Cooldown: 5 * time.Second,
		})

		// Fail p-flaky twice -> evicted permanently (MaxFailedTimes=2).
		pool.Report(ctx, anansi.ProxyOutcome{ProxyID: "p-flaky", Host: "example.com", Success: false})
		pool.Report(ctx, anansi.ProxyOutcome{ProxyID: "p-flaky", Host: "example.com", Success: false})
		if pool.Len() != 2 {
			t.Fatalf("expected p-flaky evicted (Len=2), got %d", pool.Len())
		}

		// Right now only p-expiring is eligible for example.com.
		cands, err := pool.SampleCandidates(ctx, "example.com", 3)
		if err != nil {
			t.Fatalf("SampleCandidates failed: %v", err)
		}
		if len(cands) != 1 || cands[0].ID != "p-expiring" {
			t.Fatalf("expected only p-expiring, got %+v", cands)
		}

		// Meanwhile p-live IS still eligible for other.com (cooldown was per-host).
		otherCands, err := pool.SampleCandidates(ctx, "other.com", 3)
		if err != nil || len(otherCands) != 2 {
			t.Fatalf("expected 2 proxies for other.com, got %+v (err=%v)", otherCands, err)
		}

		// Advance 3s: p-expiring has expired, p-live still cooled down for 2s -> 0 eligible.
		time.Sleep(3 * time.Second)
		cands, err = pool.SampleCandidates(ctx, "example.com", 3)
		if err != nil || len(cands) != 0 {
			t.Fatalf("expected 0 eligible proxies at t=3s, got %+v (err=%v)", cands, err)
		}

		// Advance 2s (t=5s): p-live cooldown expires -> p-live is eligible again.
		time.Sleep(2 * time.Second)
		cands, err = pool.SampleCandidates(ctx, "example.com", 3)
		if err != nil || len(cands) != 1 || cands[0].ID != "p-live" {
			t.Fatalf("expected p-live after cooldown expiry, got %+v (err=%v)", cands, err)
		}
	})
}

func TestEgressPlannerPowerOfKSelectsUnthrottledProxy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		policy := anansi.NewPolicyRegistry().
			DomainRule("target.example.com", anansi.RateRule{Rate: 100, Burst: 10}).
			EgressIPRule(anansi.RateRule{Rate: 1, Burst: 1, MaxConcurrency: 2})

		limiter := anansi.NewMemoryRateLimiter(anansi.WithLimiterMaxInlineWait(0))
		defer limiter.Close()

		pool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
			{ID: "proxy-hot", URL: "http://10.0.1.1:8080"},
			{ID: "proxy-idle", URL: "http://10.0.1.2:8080"},
		})
		defer pool.Close()

		// Exhaust proxy-hot's EgressIP token so it has a 1s wait.
		_, err := limiter.ReservePacing(ctx, []anansi.RateConstraint{{
			Scope: anansi.ScopeEgressIP,
			Key:   "proxy-hot",
			Rule:  anansi.RateRule{Rate: 1, Burst: 1},
		}})
		if err != nil {
			t.Fatalf("pre-reserve proxy-hot failed: %v", err)
		}

		// Give proxy-hot a higher health score so without pacing comparison it would be tried first.
		pool.Report(ctx, anansi.ProxyOutcome{ProxyID: "proxy-hot", Host: "target.example.com", Success: true, Latency: 10 * time.Millisecond})

		planner := anansi.NewEgressPlanner(
			policy,
			limiter,
			anansi.WithPlannerProxyPool(pool),
			anansi.WithChoiceK(2),
		)

		req := anansi.NewRequest("https://target.example.com/item/1")
		plan, err := planner.Plan(ctx, req)
		if err != nil {
			t.Fatalf("Plan failed: %v", err)
		}
		if !plan.Decision.Allowed || plan.Decision.Wait != 0 {
			t.Fatalf("expected immediate allow via idle proxy, got %+v", plan.Decision)
		}
		if plan.Proxy == nil || plan.Proxy.ID != "proxy-idle" {
			t.Fatalf("expected Power-of-K to select proxy-idle, got %+v", plan.Proxy)
		}

		// Next immediate call: both proxies are now paced for 1s -> Allowed=false, Wait=1s.
		plan2, err := planner.Plan(ctx, req)
		if err != nil {
			t.Fatalf("Plan #2 failed: %v", err)
		}
		if plan2.Decision.Allowed || plan2.Decision.Wait != time.Second {
			t.Fatalf("expected Allowed=false Wait=1s when all proxies busy, got %+v", plan2.Decision)
		}

		// AcquireSlot & Observe flow.
		release, err := planner.AcquireSlot(ctx, plan, 5*time.Second)
		if err != nil {
			t.Fatalf("AcquireSlot failed: %v", err)
		}
		if err := release(ctx); err != nil {
			t.Fatalf("release failed: %v", err)
		}
		if err := planner.Observe(ctx, plan, "target.example.com", 429, 50*time.Millisecond, 3*time.Second, nil); err != nil {
			t.Fatalf("Observe failed: %v", err)
		}

		// After Observe(429, retryAfter=3s):
		// - ProxyPool cools down proxy-idle for 3s, so at t=1s Plan selects proxy-hot.
		// - RateLimiter also enforces RetryAfter=3s on ScopeDomain, leaving 2s wait.
		time.Sleep(1 * time.Second)
		plan3, err := planner.Plan(ctx, req)
		if err != nil {
			t.Fatalf("Plan #3 failed: %v", err)
		}
		if plan3.Proxy == nil || plan3.Proxy.ID != "proxy-hot" {
			t.Fatalf("expected proxy-hot while proxy-idle is cooled down, got %+v", plan3.Proxy)
		}
		if plan3.Decision.Allowed || plan3.Decision.Wait != 2*time.Second || plan3.Decision.LimitedBy.Scope != anansi.ScopeDomain {
			t.Fatalf("expected 2s remaining domain RetryAfter wait, got %+v", plan3.Decision)
		}

		// After the remaining 2s elapse (t=3s), Plan succeeds immediately.
		time.Sleep(2 * time.Second)
		plan4, err := planner.Plan(ctx, req)
		if err != nil {
			t.Fatalf("Plan #4 failed: %v", err)
		}
		if !plan4.Decision.Allowed || plan4.Decision.Wait != 0 {
			t.Fatalf("expected immediate allow after RetryAfter cooldown, got %+v", plan4.Decision)
		}
	})
}

func TestEgressPlannerTargetIPDNSOnlyWhenConfigured(t *testing.T) {
	ctx := context.Background()
	var dnsCalls atomic.Int32
	resolver := internaldns.NewResolver(
		internaldns.WithLookupFunc(func(_ context.Context, _ string) ([]netip.Addr, error) {
			dnsCalls.Add(1)
			return []netip.Addr{netip.MustParseAddr("203.0.113.10")}, nil
		}),
	)

	limiter := anansi.NewMemoryRateLimiter()
	defer limiter.Close()

	// Without TargetIPRule: DNS must NOT be called.
	policyNoIP := anansi.NewPolicyRegistry().
		DefaultRule(anansi.RateRule{Rate: 10, Burst: 2})
	plannerNoIP := anansi.NewEgressPlanner(policyNoIP, limiter, anansi.WithDNSResolver(resolver))

	plan, err := plannerNoIP.Plan(ctx, anansi.NewRequest("https://a.example.com/1"))
	if err != nil {
		t.Fatalf("Plan without TargetIP failed: %v", err)
	}
	if plan.TargetIP != "" || dnsCalls.Load() != 0 {
		t.Fatalf("expected zero DNS calls when ScopeTargetIP absent, got ip=%q calls=%d", plan.TargetIP, dnsCalls.Load())
	}

	// With TargetIPRule: DNS IS resolved and ScopeTargetIP constraint is populated.
	policyWithIP := anansi.NewPolicyRegistry().
		DefaultRule(anansi.RateRule{Rate: 10, Burst: 2}).
		TargetIPRule(anansi.RateRule{Rate: 5, Burst: 1})
	plannerWithIP := anansi.NewEgressPlanner(policyWithIP, limiter, anansi.WithDNSResolver(resolver))

	planIP, err := plannerWithIP.Plan(ctx, anansi.NewRequest("https://a.example.com/1"))
	if err != nil {
		t.Fatalf("Plan with TargetIP failed: %v", err)
	}
	if planIP.TargetIP != "203.0.113.10" || dnsCalls.Load() != 1 {
		t.Fatalf("expected TargetIP 203.0.113.10 and 1 DNS call, got ip=%q calls=%d", planIP.TargetIP, dnsCalls.Load())
	}
	foundTargetIP := false
	for _, c := range planIP.Constraints {
		if c.Scope == anansi.ScopeTargetIP && c.Key == "203.0.113.10" {
			foundTargetIP = true
		}
	}
	if !foundTargetIP {
		t.Fatalf("missing ScopeTargetIP constraint in %+v", planIP.Constraints)
	}
}

func TestEgressPlannerEmptyProxyPoolReturnsSaturated(t *testing.T) {
	ctx := context.Background()
	policy := anansi.NewPolicyRegistry().DefaultRule(anansi.RateRule{Rate: 10, Burst: 2})
	limiter := anansi.NewMemoryRateLimiter()
	defer limiter.Close()
	emptyPool := anansi.NewMemoryProxyPool(nil)
	defer emptyPool.Close()

	planner := anansi.NewEgressPlanner(policy, limiter, anansi.WithPlannerProxyPool(emptyPool))
	_, err := planner.Plan(ctx, anansi.NewRequest("https://example.com/"))
	var satErr *anansi.EgressSaturatedError
	if !errors.As(err, &satErr) {
		t.Fatalf("expected *EgressSaturatedError when required proxy pool is empty, got %v", err)
	}
}

type wafRecordingProxyPool struct {
	anansi.ProxyPool
	outcomes []anansi.ProxyOutcome
}

func (r *wafRecordingProxyPool) Report(ctx context.Context, outcome anansi.ProxyOutcome) {
	r.outcomes = append(r.outcomes, outcome)
	r.ProxyPool.Report(ctx, outcome)
}

func TestEgressPlannerObserve401And403ReportsProxyFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		policy := anansi.NewPolicyRegistry().DefaultRule(anansi.RateRule{Rate: 100, Burst: 10})
		limiter := anansi.NewMemoryRateLimiter()
		defer limiter.Close()

		memPool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
			{ID: "proxy-a", URL: "http://10.0.2.1:8080"},
			{ID: "proxy-b", URL: "http://10.0.2.2:8080"},
		},
			anansi.WithProxyDefaultCooldown(10*time.Second),
			anansi.WithMaxFailedTimes(3),
		)
		defer memPool.Close()

		spy := &wafRecordingProxyPool{ProxyPool: memPool}
		planner := anansi.NewEgressPlanner(policy, limiter, anansi.WithPlannerProxyPool(spy))

		planA := anansi.EgressPlan{Proxy: &anansi.ProxyEndpoint{ID: "proxy-a", URL: "http://10.0.2.1:8080"}}
		planB := anansi.EgressPlan{Proxy: &anansi.ProxyEndpoint{ID: "proxy-b", URL: "http://10.0.2.2:8080"}}

		// 401 must be reported as Success=false, cooling down proxy-a on target.example.com.
		if err := planner.Observe(ctx, planA, "target.example.com", 401, 20*time.Millisecond, 0, nil); err != nil {
			t.Fatalf("Observe(401): %v", err)
		}
		if len(spy.outcomes) != 1 || spy.outcomes[0].Success {
			t.Fatalf("expected 401 outcome Success=false, got %+v", spy.outcomes)
		}

		cands, err := memPool.SampleCandidates(ctx, "target.example.com", 2)
		if err != nil {
			t.Fatalf("SampleCandidates after 401: %v", err)
		}
		if len(cands) != 1 || cands[0].ID != "proxy-b" {
			t.Fatalf("expected proxy-a cooled down after 401 leaving only proxy-b, got %+v", cands)
		}

		// After cooldown expires, proxy-a has lower EWMA score than proxy-b so proxy-b ranks first.
		time.Sleep(11 * time.Second)
		cands, err = memPool.SampleCandidates(ctx, "target.example.com", 2)
		if err != nil || len(cands) != 2 || cands[0].ID != "proxy-b" {
			t.Fatalf("expected proxy-b ranked above degraded proxy-a after 401, got %+v (err=%v)", cands, err)
		}

		// 403 must also be reported as Success=false, cooling down proxy-b.
		if err := planner.Observe(ctx, planB, "target.example.com", 403, 20*time.Millisecond, 0, nil); err != nil {
			t.Fatalf("Observe(403): %v", err)
		}
		if len(spy.outcomes) != 2 || spy.outcomes[1].Success {
			t.Fatalf("expected 403 outcome Success=false, got %+v", spy.outcomes[1])
		}
		cands, err = memPool.SampleCandidates(ctx, "target.example.com", 2)
		if err != nil || len(cands) != 1 || cands[0].ID != "proxy-a" {
			t.Fatalf("expected proxy-b cooled down after 403 leaving only proxy-a, got %+v (err=%v)", cands, err)
		}

		// Two more 403 failures on proxy-a (3 consecutive failures total) evict proxy-a.
		_ = planner.Observe(ctx, planA, "target.example.com", 403, 15*time.Millisecond, 0, nil)
		_ = planner.Observe(ctx, planA, "target.example.com", 403, 15*time.Millisecond, 0, nil)
		if memPool.Len() != 1 {
			t.Fatalf("expected proxy-a evicted after 3 consecutive 401/403 failures, pool.Len=%d", memPool.Len())
		}

		// 200 and 404 remain Success=true for proxy health scoring.
		_ = planner.Observe(ctx, planB, "target.example.com", 200, 10*time.Millisecond, 0, nil)
		_ = planner.Observe(ctx, planB, "target.example.com", 404, 10*time.Millisecond, 0, nil)
		for _, idx := range []int{len(spy.outcomes) - 2, len(spy.outcomes) - 1} {
			if !spy.outcomes[idx].Success {
				t.Fatalf("expected status %d to report Success=true, got %+v", spy.outcomes[idx].StatusCode, spy.outcomes[idx])
			}
		}
	})
}
