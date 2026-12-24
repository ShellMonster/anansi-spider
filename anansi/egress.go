package anansi

import (
	"context"
	"math/rand/v2"
	"slices"
	"time"

	internaldns "github.com/ShellMonster/anansi-spider/internal/dns"
)

const (
	// ProxyEWMAAlpha is the smoothing factor for proxy health score EWMA updates.
	ProxyEWMAAlpha = 0.25
	// ProxyMinScore is the floor health score for failing proxies before eviction.
	ProxyMinScore = 0.05
)

// ScoredProxyCandidate pairs a ProxyEndpoint with its current health score for
// Power-of-K-Choices candidate sampling.
type ScoredProxyCandidate struct {
	Endpoint ProxyEndpoint
	Score    float64
}

// SampleScoredProxies selects up to k distinct candidates uniformly at random
// (partial Fisher-Yates) from eligible, then ranks the selected candidates by
// descending Score with uniform random tie-breaking.
func SampleScoredProxies(eligible []ScoredProxyCandidate, k int) []ProxyEndpoint {
	if len(eligible) == 0 || k <= 0 {
		return nil
	}
	work := slices.Clone(eligible)
	limit := min(k, len(work))
	for i := range limit {
		j := i + rand.IntN(len(work)-i)
		work[i], work[j] = work[j], work[i]
	}
	selected := work[:limit]
	slices.SortStableFunc(selected, func(a, b ScoredProxyCandidate) int {
		if a.Score > b.Score {
			return -1
		}
		if a.Score < b.Score {
			return 1
		}
		return 0
	})
	out := make([]ProxyEndpoint, len(selected))
	for i := range selected {
		out[i] = selected[i].Endpoint
	}
	return out
}

// ComputeProxyScore updates a proxy's EWMA health score from prev using
// ProxyEWMAAlpha and ProxyMinScore.
func ComputeProxyScore(prev float64, success bool, latency time.Duration) float64 {
	if !success {
		return max(ProxyMinScore, prev*0.5)
	}
	latencyFactor := 1.0
	if latency > 0 {
		latencyFactor = 1.0 / (1.0 + latency.Seconds())
	}
	return min(1.0, prev*(1-ProxyEWMAAlpha)+latencyFactor*ProxyEWMAAlpha+0.05)
}

// ProxyEndpoint describes a candidate egress proxy returned by ProxyPool.
type ProxyEndpoint struct {
	ID        string    `json:"id"`
	URL       string    `json:"url"`
	ExpiresAt time.Time `json:"expires_at,omitzero"`
}

// ProxyOutcome reports the observed result of executing an attempt through a
// ProxyEndpoint so ProxyPool can update health scores and cooldowns.
type ProxyOutcome struct {
	ProxyID    string
	Host       string
	Success    bool
	StatusCode int
	Latency    time.Duration
	Cooldown   time.Duration
	Err        error
}

// ProxyPool supplies candidate egress proxies without any coupling to
// RateLimiter. EgressPlanner orchestrates ProxyPool and RateLimiter
// unidirectionally via Power-of-K-Choices (ADR-04).
type ProxyPool interface {
	SampleCandidates(ctx context.Context, host string, k int) ([]ProxyEndpoint, error)
	Report(ctx context.Context, outcome ProxyOutcome)
	Close() error
}

const (
	defaultChoiceK             = 2
	defaultProxySaturatedRetry = time.Second
	sentinelTargetIPProbeValue = "0.0.0.0"
)

// TargetIPResolver resolves a hostname to a target IP string for ScopeTargetIP
// rate limiting (ADR-04).
type TargetIPResolver interface {
	Resolve(ctx context.Context, host string) (string, error)
}

// EgressPlan captures the chosen egress route, resolved TargetIP, applicable
// RateConstraints, and GCRA pacing decision for a Request.
type EgressPlan struct {
	BucketKey   string
	Proxy       *ProxyEndpoint
	TargetIP    string
	Constraints []RateConstraint
	Decision    PaceDecision
}

// EgressPlannerOption configures an EgressPlanner.
type EgressPlannerOption func(*EgressPlanner)

// WithPlannerProxyPool attaches a ProxyPool for Power-of-K-Choices proxy selection.
// By default, when a ProxyPool is attached, requests fail with
// *EgressSaturatedError if no eligible proxy is available.
func WithPlannerProxyPool(pool ProxyPool) EgressPlannerOption {
	return func(p *EgressPlanner) {
		p.proxyPool = pool
	}
}

// WithDNSResolver sets the TargetIPResolver used when ScopeTargetIP constraints
// are present. Defaults to a coalescing TTL-cached internal/dns.Resolver.
func WithDNSResolver(resolver TargetIPResolver) EgressPlannerOption {
	return func(p *EgressPlanner) {
		p.resolver = resolver
	}
}

// WithChoiceK configures the number of candidate proxies sampled per Plan call
// under Power-of-K-Choices. Defaults to 2.
func WithChoiceK(k int) EgressPlannerOption {
	return func(p *EgressPlanner) {
		if k > 0 {
			p.choiceK = k
		}
	}
}

// WithRequireProxy controls whether Plan returns *EgressSaturatedError when a
// ProxyPool is configured but yields zero eligible proxies (default true).
// When false, Plan falls back to direct egress (Proxy == nil).
func WithRequireProxy(require bool) EgressPlannerOption {
	return func(p *EgressPlanner) {
		p.requireProxy = require
		p.requireProxySet = true
	}
}

// WithPlannerSlotTTL sets the default concurrency slot lease TTL used by
// EgressPlanner.AcquireSlot when ttl <= 0. Defaults to 30s.
func WithPlannerSlotTTL(ttl time.Duration) EgressPlannerOption {
	return func(p *EgressPlanner) {
		if ttl > 0 {
			p.slotTTL = ttl
		}
	}
}

// WithPlannerProxySaturatedRetry sets the RetryAfter hint attached to
// *EgressSaturatedError when ProxyPool yields zero eligible proxies.
// Defaults to 1s.
func WithPlannerProxySaturatedRetry(d time.Duration) EgressPlannerOption {
	return func(p *EgressPlanner) {
		if d > 0 {
			p.proxySaturatedRetry = d
		}
	}
}

// EgressPlanner unidirectionally orchestrates PolicyProvider, TargetIPResolver
// (when ScopeTargetIP is active), ProxyPool (Power-of-K-Choices), and
// RateLimiter without coupling ProxyPool and RateLimiter (ADR-04).
type EgressPlanner struct {
	policy              PolicyProvider
	limiter             RateLimiter
	proxyPool           ProxyPool
	resolver            TargetIPResolver
	choiceK             int
	requireProxy        bool
	requireProxySet     bool
	slotTTL             time.Duration
	proxySaturatedRetry time.Duration
}

// NewEgressPlanner constructs an EgressPlanner.
func NewEgressPlanner(policy PolicyProvider, limiter RateLimiter, opts ...EgressPlannerOption) *EgressPlanner {
	p := &EgressPlanner{
		policy:              policy,
		limiter:             limiter,
		choiceK:             defaultChoiceK,
		requireProxy:        true,
		slotTTL:             defaultSlotTTL,
		proxySaturatedRetry: defaultProxySaturatedRetry,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	if p.resolver == nil {
		p.resolver = internaldns.NewResolver()
	}
	if !p.requireProxySet && p.proxyPool == nil {
		p.requireProxy = false
	}
	return p
}

// Plan resolves bucket, optional TargetIP (only when ScopeTargetIP is present),
// Power-of-K candidate proxies, and GCRA pacing reservation for req.
func (p *EgressPlanner) Plan(ctx context.Context, req *Request) (EgressPlan, error) {
	if err := ctx.Err(); err != nil {
		return EgressPlan{}, err
	}

	var host string
	if req != nil {
		host, _ = extractHostPath(req.URL)
	}

	bucketKey := ResolveBucketKey(req, p.policy)

	// Only resolve DNS when ScopeTargetIP is actually configured by the policy.
	var targetIP string
	if host != "" && p.resolver != nil && p.needsTargetIP(req) {
		ip, err := p.resolver.Resolve(ctx, host)
		if err != nil {
			return EgressPlan{}, err
		}
		targetIP = ip
	}

	// Direct egress when no ProxyPool is configured.
	if p.proxyPool == nil {
		return p.planDirect(ctx, req, bucketKey, targetIP)
	}

	// Power-of-K-Choices candidate sampling from ProxyPool.
	candidates, err := p.proxyPool.SampleCandidates(ctx, host, p.choiceK)
	if err != nil {
		return EgressPlan{}, err
	}
	if len(candidates) == 0 {
		if p.requireProxy {
			return EgressPlan{
				BucketKey: bucketKey,
				TargetIP:  targetIP,
			}, &EgressSaturatedError{RetryAfter: p.proxySaturatedRetry}
		}
		return p.planDirect(ctx, req, bucketKey, targetIP)
	}

	// If an active Account or SessionPool session specifies a preferred ProxyID,
	// prioritize the matching eligible candidate pre-plan (account affinity wins
	// over session affinity when both are present).
	if req != nil {
		pinnedProxyID, _ := req.Meta(accountProxyIDMetaKey)
		if pinnedProxyID == "" {
			pinnedProxyID, _ = req.Meta(sessionProxyIDMetaKey)
		}
		if pinnedProxyID != "" {
			found := false
			for i := range candidates {
				if candidates[i].ID == pinnedProxyID {
					if i > 0 {
						pinned := candidates[i]
						copy(candidates[1:i+1], candidates[:i])
						candidates[0] = pinned
					}
					found = true
					break
				}
			}
			if !found {
				if lu, ok := p.proxyPool.(proxyLookup); ok {
					if ep, ok, err := lu.lookupEligibleProxy(ctx, host, pinnedProxyID); err == nil && ok {
						candidates = append([]ProxyEndpoint{ep}, candidates...)
					}
				}
			}
		}
	}

	return p.planWithCandidates(ctx, req, bucketKey, targetIP, candidates)
}

// PlanWithProxy resolves bucket, optional TargetIP, and RateConstraints bound
// directly to the caller-supplied proxy (bypassing ProxyPool sampling), and
// reserves GCRA pacing directly against those constraints.
func (p *EgressPlanner) PlanWithProxy(ctx context.Context, req *Request, proxy *ProxyEndpoint) (EgressPlan, error) {
	if err := ctx.Err(); err != nil {
		return EgressPlan{}, err
	}

	var host string
	if req != nil {
		host, _ = extractHostPath(req.URL)
	}

	bucketKey := ResolveBucketKey(req, p.policy)

	var targetIP string
	if host != "" && p.resolver != nil && p.needsTargetIP(req) {
		ip, err := p.resolver.Resolve(ctx, host)
		if err != nil {
			return EgressPlan{}, err
		}
		targetIP = ip
	}

	if proxy == nil {
		return p.planDirect(ctx, req, bucketKey, targetIP)
	}

	cp := *proxy
	var constraints []RateConstraint
	if p.policy != nil {
		constraints = p.policy.ResolveConstraints(req, &cp, targetIP)
	}
	if p.limiter == nil {
		return EgressPlan{
			BucketKey:   bucketKey,
			Proxy:       &cp,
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
		Proxy:       &cp,
		TargetIP:    targetIP,
		Constraints: constraints,
		Decision:    dec,
	}, nil
}
