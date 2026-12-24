package anansi

import (
	"context"
	"slices"
	"time"
)

func (p *EgressPlanner) planDirect(ctx context.Context, req *Request, bucketKey, targetIP string) (EgressPlan, error) {
	var constraints []RateConstraint
	if p.policy != nil {
		constraints = p.policy.ResolveConstraints(req, nil, targetIP)
	}
	if p.limiter == nil {
		return EgressPlan{
			BucketKey:   bucketKey,
			TargetIP:    targetIP,
			Constraints: constraints,
			Decision:    PaceDecision{Allowed: true},
		}, nil
	}
	if err := p.checkDeadlineBeforeReserve(ctx, constraints); err != nil {
		return EgressPlan{}, err
	}
	dec, err := p.limiter.ReservePacing(ctx, constraints)
	if err != nil {
		return EgressPlan{}, err
	}
	return EgressPlan{
		BucketKey:   bucketKey,
		TargetIP:    targetIP,
		Constraints: constraints,
		Decision:    dec,
	}, nil
}

func (p *EgressPlanner) planWithCandidates(
	ctx context.Context,
	req *Request,
	bucketKey string,
	targetIP string,
	candidates []ProxyEndpoint,
) (EgressPlan, error) {
	type candidatePlan struct {
		proxy       ProxyEndpoint
		constraints []RateConstraint
		peek        PaceDecision
		origIdx     int
	}

	plans := make([]candidatePlan, len(candidates))
	for i := range candidates {
		cp := candidates[i]
		var constraints []RateConstraint
		if p.policy != nil {
			constraints = p.policy.ResolveConstraints(req, &cp, targetIP)
		}
		plans[i] = candidatePlan{
			proxy:       cp,
			constraints: constraints,
			origIdx:     i,
		}
	}

	if p.limiter == nil {
		chosen := plans[0].proxy
		return EgressPlan{
			BucketKey:   bucketKey,
			Proxy:       &chosen,
			TargetIP:    targetIP,
			Constraints: plans[0].constraints,
			Decision:    PaceDecision{Allowed: true},
		}, nil
	}

	// If the limiter supports non-mutating PeekPacing, rank the K candidates by
	// (Allowed DESC, Wait ASC, ProxyPool health order ASC) before committing any
	// TAT so we never waste tokens on a slower candidate.
	if peeker, ok := p.limiter.(PacingPeeker); ok && len(plans) > 1 {
		for i := range plans {
			dec, err := peeker.PeekPacing(ctx, plans[i].constraints)
			if err != nil {
				return EgressPlan{}, err
			}
			plans[i].peek = dec
		}
		slices.SortFunc(plans, func(a, b candidatePlan) int {
			if a.peek.Allowed != b.peek.Allowed {
				if a.peek.Allowed {
					return -1
				}
				return 1
			}
			if a.peek.Wait != b.peek.Wait {
				if a.peek.Wait < b.peek.Wait {
					return -1
				}
				return 1
			}
			return a.origIdx - b.origIdx
		})
	}

	// Attempt atomic GCRA ReservePacing in best-first order. Any Allowed=false
	// attempt advances zero TATs, so trying subsequent candidates is side-effect free.
	var bestDenied EgressPlan
	hasDenied := false
	for i := range plans {
		if err := p.checkDeadlineBeforeReserve(ctx, plans[i].constraints); err != nil {
			continue
		}
		dec, err := p.limiter.ReservePacing(ctx, plans[i].constraints)
		if err != nil {
			return EgressPlan{}, err
		}
		chosen := plans[i].proxy
		if dec.Allowed {
			return EgressPlan{
				BucketKey:   bucketKey,
				Proxy:       &chosen,
				TargetIP:    targetIP,
				Constraints: plans[i].constraints,
				Decision:    dec,
			}, nil
		}
		if !hasDenied || dec.Wait < bestDenied.Decision.Wait {
			hasDenied = true
			bestDenied = EgressPlan{
				BucketKey:   bucketKey,
				Proxy:       &chosen,
				TargetIP:    targetIP,
				Constraints: plans[i].constraints,
				Decision:    dec,
			}
		}
	}

	if !hasDenied {
		if _, ok := ctx.Deadline(); ok {
			return EgressPlan{}, context.DeadlineExceeded
		}
	}
	return bestDenied, nil
}

// checkDeadlineBeforeReserve peeks GCRA pacing when ctx has a deadline so we
// avoid committing a GCRA token whose required inline Wait exceeds the caller's
// remaining deadline (F-11).
func (p *EgressPlanner) checkDeadlineBeforeReserve(ctx context.Context, constraints []RateConstraint) error {
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline || p.limiter == nil || len(constraints) == 0 {
		return nil
	}
	peeker, ok := p.limiter.(PacingPeeker)
	if !ok {
		return nil
	}
	dec, err := peeker.PeekPacing(ctx, constraints)
	if err != nil {
		return err
	}
	if dec.Wait > 0 && dec.Wait > time.Until(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// AcquireSlot acquires TTL-leased concurrency slots for plan.Constraints.
// Callers MUST wrap ONLY Downloader.Download with this slot and release it
// immediately afterward (Invariant 1).
func (p *EgressPlanner) AcquireSlot(ctx context.Context, plan EgressPlan, ttl time.Duration) (func(context.Context) error, error) {
	if p.limiter == nil {
		return func(context.Context) error { return nil }, nil
	}
	if ttl <= 0 {
		ttl = p.slotTTL
	}
	return p.limiter.AcquireSlot(ctx, plan.Constraints, ttl)
}

// proxyLookup is an optional internal fast-path implemented by MemoryProxyPool
// so pre-plan pinned proxy affinity (Account.ProxyID / SessionPool) still hits
// an eligible pinned proxy even when pool size exceeds ChoiceK.
type proxyLookup interface {
	lookupEligibleProxy(ctx context.Context, host, proxyID string) (ProxyEndpoint, bool, error)
}

// EgressOutcome captures the effective post-download / post-validation result
// reported to EgressPlanner.ObserveOutcome.
type EgressOutcome struct {
	Host       string
	StatusCode int
	Latency    time.Duration
	RetryAfter time.Duration
	SoftBlock  bool
	Err        error
}

// Observe reports attempt execution signals to RateLimiter and ProxyPool
// independently, keeping the two subsystems completely decoupled (ADR-04).
// SoftBlockError values in err are automatically classified as SoftBlock=true.
func (p *EgressPlanner) Observe(
	ctx context.Context,
	plan EgressPlan,
	host string,
	statusCode int,
	latency time.Duration,
	retryAfter time.Duration,
	err error,
) error {
	return p.ObserveOutcome(ctx, plan, EgressOutcome{
		Host:       host,
		StatusCode: statusCode,
		Latency:    latency,
		RetryAfter: retryAfter,
		Err:        err,
	})
}

// ObserveOutcome reports structured execution signals (including post-Validator
// or ResponseClassifierMiddleware SoftBlock detections) to RateLimiter and
// ProxyPool independently (ADR-04).
func (p *EgressPlanner) ObserveOutcome(ctx context.Context, plan EgressPlan, outcome EgressOutcome) error {
	if isNonEgressPoisonError(outcome.Err) {
		return nil
	}
	sb, isSB := IsSoftBlock(outcome.Err)
	softBlock := outcome.SoftBlock || isSB
	retryAfter := outcome.RetryAfter
	if isSB && sb.Cooldown > retryAfter {
		retryAfter = sb.Cooldown
	}
	statusCode := outcome.StatusCode
	if statusCode == 0 && isSB && sb.StatusCode > 0 {
		statusCode = sb.StatusCode
	}

	var observeErr error
	if p.limiter != nil && len(plan.Constraints) > 0 {
		observeErr = p.limiter.Observe(ctx, RateFeedback{
			Constraints: plan.Constraints,
			StatusCode:  statusCode,
			Latency:     outcome.Latency,
			RetryAfter:  retryAfter,
			SoftBlock:   softBlock,
			Err:         outcome.Err,
		})
	}
	if p.proxyPool != nil && plan.Proxy != nil {
		success := !softBlock && outcome.Err == nil && statusCode > 0 && statusCode != 401 && statusCode != 403 && statusCode != 429 && statusCode != 503 && statusCode < 500
		p.proxyPool.Report(ctx, ProxyOutcome{
			ProxyID:    plan.Proxy.ID,
			Host:       outcome.Host,
			Success:    success,
			StatusCode: statusCode,
			Latency:    outcome.Latency,
			Cooldown:   retryAfter,
			Err:        outcome.Err,
		})
	}
	return observeErr
}

func (p *EgressPlanner) needsTargetIP(req *Request) bool {
	if p.policy == nil {
		return false
	}
	if checker, ok := p.policy.(interface{ NeedsTargetIP() bool }); ok {
		return checker.NeedsTargetIP()
	}
	probe := p.policy.ResolveConstraints(req, nil, sentinelTargetIPProbeValue)
	for _, c := range probe {
		if c.Scope == ScopeTargetIP {
			return true
		}
	}
	return false
}
