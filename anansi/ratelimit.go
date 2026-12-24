package anansi

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// RateScope identifies the isolation dimension of a RateConstraint.
type RateScope uint8

const (
	ScopeGlobal RateScope = iota
	ScopeDomain
	ScopeTargetIP
	ScopeAccountDomain
	ScopeEgressIP
	ScopeEgressDomain
)

// String returns a stable lowercase identifier for RateScope suitable for
// Redis keys, policy serialization, and logs.
func (s RateScope) String() string {
	switch s {
	case ScopeGlobal:
		return "global"
	case ScopeDomain:
		return "domain"
	case ScopeTargetIP:
		return "target_ip"
	case ScopeAccountDomain:
		return "account_domain"
	case ScopeEgressIP:
		return "egress_ip"
	case ScopeEgressDomain:
		return "egress_domain"
	default:
		return strconv.Itoa(int(s))
	}
}

// AdaptiveConfig controls AIMD dynamic rate adjustment driven by RateLimiter.Observe.
type AdaptiveConfig struct {
	Enabled        bool
	MinRate        float64
	MaxRate        float64
	AdditiveStep   float64
	Beta           float64
	CooldownWindow time.Duration
}

// RateRule defines pacing rate, burst allowance, concurrency cap, optional
// pacing jitter, optional randomized [MinInterval, MaxInterval] per-bucket
// spacing, and optional AIMD adaptive tuning for a RateConstraint.
type RateRule struct {
	Rate           float64
	Burst          int
	MaxConcurrency int
	Jitter         time.Duration
	MinInterval    time.Duration
	MaxInterval    time.Duration
	Adaptive       AdaptiveConfig
}

// RateConstraint binds a RateRule to a concrete (Scope, Key) identity.
type RateConstraint struct {
	Scope RateScope
	Key   string
	Rule  RateRule
}

// PolicyProvider maps requests and egress metadata into Mercator bucket keys
// and ordered RateConstraints.
type PolicyProvider interface {
	ResolveBucket(req *Request) string
	ResolveConstraints(req *Request, proxy *ProxyEndpoint, targetIP string) []RateConstraint
}

// PaceDecision is the outcome of a dry-run atomic batch GCRA ReservePacing call.
type PaceDecision struct {
	Allowed   bool
	Wait      time.Duration
	LimitedBy RateConstraint
}

// RateFeedback reports download execution signals back to a RateLimiter for
// AIMD adaptation and Retry-After enforcement.
type RateFeedback struct {
	Constraints []RateConstraint
	StatusCode  int
	Latency     time.Duration
	RetryAfter  time.Duration
	SoftBlock   bool
	Err         error
}

// RateLimiter implements two-phase rate limiting (ADR-03):
//  1. ReservePacing performs dry-run atomic batch GCRA checks.
//  2. AcquireSlot acquires TTL-leased concurrency slots wrapping ONLY
//     Downloader.Download (Invariant 1). When saturated, AcquireSlot returns
//     *EgressSaturatedError.
//  3. Observe applies AIMD and Retry-After feedback.
type RateLimiter interface {
	ReservePacing(ctx context.Context, constraints []RateConstraint) (PaceDecision, error)
	AcquireSlot(ctx context.Context, constraints []RateConstraint, ttl time.Duration) (release func(context.Context) error, err error)
	Observe(ctx context.Context, feedback RateFeedback) error
	Close() error
}

// PacingPeeker is an optional interface implemented by RateLimiters that support
// non-mutating GCRA pacing inspection (used by EgressPlanner Power-of-K selection
// to compare candidates without consuming tokens from non-chosen candidates).
type PacingPeeker interface {
	PeekPacing(ctx context.Context, constraints []RateConstraint) (PaceDecision, error)
}

// CompareRateConstraint orders RateConstraints deterministically by (Scope, Key).
func CompareRateConstraint(a, b RateConstraint) int {
	if a.Scope != b.Scope {
		if a.Scope < b.Scope {
			return -1
		}
		return 1
	}
	return strings.Compare(a.Key, b.Key)
}

// ValidateRateRule checks that rule contains finite, non-negative pacing and
// adaptive parameters and consistent Min/Max bounds.
func ValidateRateRule(rule RateRule) error {
	if math.IsNaN(rule.Rate) || math.IsInf(rule.Rate, 0) || rule.Rate < 0 {
		return fmt.Errorf("anansi: invalid rate %v: must be finite and >= 0", rule.Rate)
	}
	if rule.Burst < 0 {
		return fmt.Errorf("anansi: invalid burst %d: must be >= 0", rule.Burst)
	}
	if rule.MaxConcurrency < 0 {
		return fmt.Errorf("anansi: invalid max_concurrency %d: must be >= 0", rule.MaxConcurrency)
	}
	if rule.Jitter < 0 {
		return fmt.Errorf("anansi: invalid jitter %v: must be >= 0", rule.Jitter)
	}
	if rule.MinInterval < 0 {
		return fmt.Errorf("anansi: invalid min_interval %v: must be >= 0", rule.MinInterval)
	}
	if rule.MaxInterval < 0 {
		return fmt.Errorf("anansi: invalid max_interval %v: must be >= 0", rule.MaxInterval)
	}
	if rule.MaxInterval > 0 && rule.MinInterval > rule.MaxInterval {
		return fmt.Errorf("anansi: invalid interval bounds: min_interval %v > max_interval %v", rule.MinInterval, rule.MaxInterval)
	}
	ad := rule.Adaptive
	if math.IsNaN(ad.MinRate) || math.IsInf(ad.MinRate, 0) || ad.MinRate < 0 {
		return fmt.Errorf("anansi: invalid adaptive min_rate %v", ad.MinRate)
	}
	if math.IsNaN(ad.MaxRate) || math.IsInf(ad.MaxRate, 0) || ad.MaxRate < 0 {
		return fmt.Errorf("anansi: invalid adaptive max_rate %v", ad.MaxRate)
	}
	if ad.Enabled {
		if ad.MinRate > 0 && ad.MaxRate > 0 && ad.MinRate > ad.MaxRate {
			return fmt.Errorf("anansi: invalid adaptive bounds: min_rate %v > max_rate %v", ad.MinRate, ad.MaxRate)
		}
		if ad.MinRate > 0 && ad.MaxRate == 0 && rule.Rate > 0 && ad.MinRate > rule.Rate {
			return fmt.Errorf("anansi: invalid adaptive bounds: min_rate %v > rate %v", ad.MinRate, rule.Rate)
		}
	}
	if math.IsNaN(ad.Beta) || math.IsInf(ad.Beta, 0) || ad.Beta < 0 {
		return fmt.Errorf("anansi: invalid adaptive beta %v", ad.Beta)
	}
	if math.IsNaN(ad.AdditiveStep) || math.IsInf(ad.AdditiveStep, 0) || ad.AdditiveStep < 0 {
		return fmt.Errorf("anansi: invalid adaptive additive_step %v", ad.AdditiveStep)
	}
	if ad.CooldownWindow < 0 {
		return fmt.Errorf("anansi: invalid adaptive cooldown_window %v: must be >= 0", ad.CooldownWindow)
	}
	return nil
}

// StricterRateRule merges two RateRules for the same (Scope, Key) keeping the
// more conservative limit for every field, merging all five AdaptiveConfig
// fields, clamping merged Adaptive bounds to the stricter merged Rate (R-06),
// and keeping conservative MinInterval/MaxInterval pacing bounds.
func StricterRateRule(a, b RateRule) RateRule {
	res := a
	if b.Rate > 0 && (res.Rate <= 0 || b.Rate < res.Rate) {
		res.Rate = b.Rate
	}
	if b.Burst > 0 && (res.Burst <= 0 || b.Burst < res.Burst) {
		res.Burst = b.Burst
	}
	if b.MaxConcurrency > 0 && (res.MaxConcurrency <= 0 || b.MaxConcurrency < res.MaxConcurrency) {
		res.MaxConcurrency = b.MaxConcurrency
	}
	if b.Jitter > res.Jitter {
		res.Jitter = b.Jitter
	}
	if b.MinInterval > res.MinInterval {
		res.MinInterval = b.MinInterval
	}
	if b.MaxInterval > res.MaxInterval {
		res.MaxInterval = b.MaxInterval
	}
	if res.MaxInterval > 0 && res.MinInterval > res.MaxInterval {
		res.MaxInterval = res.MinInterval
	}
	if a.Adaptive.Enabled && b.Adaptive.Enabled {
		ad := a.Adaptive
		if b.Adaptive.MaxRate > 0 && (ad.MaxRate <= 0 || b.Adaptive.MaxRate < ad.MaxRate) {
			ad.MaxRate = b.Adaptive.MaxRate
		}
		if b.Adaptive.MinRate > 0 && (ad.MinRate <= 0 || b.Adaptive.MinRate < ad.MinRate) {
			ad.MinRate = b.Adaptive.MinRate
		}
		if b.Adaptive.Beta > 0 && b.Adaptive.Beta < 1 && (ad.Beta <= 0 || ad.Beta >= 1 || b.Adaptive.Beta < ad.Beta) {
			ad.Beta = b.Adaptive.Beta
		}
		if b.Adaptive.AdditiveStep > 0 && (ad.AdditiveStep <= 0 || b.Adaptive.AdditiveStep < ad.AdditiveStep) {
			ad.AdditiveStep = b.Adaptive.AdditiveStep
		}
		if b.Adaptive.CooldownWindow > ad.CooldownWindow {
			ad.CooldownWindow = b.Adaptive.CooldownWindow
		}
		res.Adaptive = ad
	} else if b.Adaptive.Enabled {
		res.Adaptive = b.Adaptive
	}
	// R-06: Clamp merged Adaptive bounds to the stricter merged Rate cap.
	if res.Adaptive.Enabled && res.Rate > 0 {
		if res.Adaptive.MaxRate <= 0 || res.Adaptive.MaxRate > res.Rate {
			res.Adaptive.MaxRate = res.Rate
		}
		if res.Adaptive.MinRate > res.Adaptive.MaxRate {
			res.Adaptive.MinRate = res.Adaptive.MaxRate
		}
	}
	return res
}

// EffectiveAdaptiveBounds resolves normalized AIMD bounds (minRate, maxRate,
// beta, additiveStep) for r, clamping minRate <= maxRate so inverted configs
// never cause upward jumps on throttle. Returns enabled=false when adaptive
// pacing is disabled or r.Rate is not positive and finite.
func (r RateRule) EffectiveAdaptiveBounds() (minRate, maxRate, beta, step float64, enabled bool) {
	if !r.Adaptive.Enabled || r.Rate <= 0 || math.IsNaN(r.Rate) || math.IsInf(r.Rate, 0) {
		return 0, 0, 0, 0, false
	}
	maxRate = r.Adaptive.MaxRate
	if maxRate <= 0 || math.IsNaN(maxRate) || math.IsInf(maxRate, 0) {
		maxRate = r.Rate
	}
	minRate = r.Adaptive.MinRate
	if minRate <= 0 || math.IsNaN(minRate) || math.IsInf(minRate, 0) {
		minRate = r.Rate * 0.1
	}
	if minRate > maxRate {
		minRate = maxRate
	}
	beta = r.Adaptive.Beta
	if beta <= 0 || beta >= 1 || math.IsNaN(beta) || math.IsInf(beta, 0) {
		beta = 0.5
	}
	step = r.Adaptive.AdditiveStep
	if step <= 0 || math.IsNaN(step) || math.IsInf(step, 0) {
		step = max(0.1, r.Rate*0.05)
	}
	return minRate, maxRate, beta, step, true
}
