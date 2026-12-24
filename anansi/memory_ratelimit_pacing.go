package anansi

import (
	"context"
	"math"
	"math/rand/v2"
	"time"
)

const maxGCRADuration = time.Duration(math.MaxInt64 / 4)

func computeGCRAIntervalAndTau(effRate float64, burst int) (interval, tau time.Duration, ok bool) {
	if !(effRate > 0) || math.IsNaN(effRate) || math.IsInf(effRate, 0) {
		return 0, 0, false
	}

	intervalF := float64(time.Second) / effRate
	if math.IsNaN(intervalF) || math.IsInf(intervalF, 0) || intervalF >= float64(maxGCRADuration) {
		interval = maxGCRADuration
	} else if intervalF < 1 {
		interval = 1
	} else {
		interval = time.Duration(intervalF)
	}

	if burst < 1 {
		burst = 1
	}
	if burst > 1 {
		burstMinus1 := int64(burst - 1)
		if interval > 0 && burstMinus1 > int64(maxGCRADuration)/int64(interval) {
			tau = maxGCRADuration
		} else {
			tau = time.Duration(burstMinus1) * interval
		}
	}
	return interval, tau, true
}

func computeGCRA(c RateConstraint, st *rateState, now time.Time) (wait time.Duration, newTAT time.Time, active bool) {
	effRate := c.Rule.Rate
	if st != nil && c.Rule.Adaptive.Enabled && st.currentRate > 0 && !math.IsNaN(st.currentRate) && !math.IsInf(st.currentRate, 0) {
		effRate = st.currentRate
	}
	interval, tau, ok := computeGCRAIntervalAndTau(effRate, c.Rule.Burst)
	if !ok {
		return 0, time.Time{}, false
	}

	baseTAT := now
	if st != nil && st.tat.After(now) {
		baseTAT = st.tat
	}

	allowAt := baseTAT.Add(-tau)
	if st != nil && st.cooldownUntil.After(allowAt) {
		allowAt = st.cooldownUntil
		// Ensure the arrival time respects the active cooldown floor.
		cooldownFloor := st.cooldownUntil.Add(tau)
		if cooldownFloor.After(baseTAT) {
			baseTAT = cooldownFloor
		}
	}

	if allowAt.After(now) {
		wait = allowAt.Sub(now)
	}
	newTAT = baseTAT.Add(interval)
	return wait, newTAT, true
}

func computeIntervalWait(c RateConstraint, st *rateState, now time.Time) (wait time.Duration, active bool) {
	if c.Rule.MinInterval <= 0 && c.Rule.MaxInterval <= 0 {
		return 0, false
	}
	if st != nil {
		if st.nextReady.After(now) {
			wait = st.nextReady.Sub(now)
		}
		if st.cooldownUntil.After(now) {
			if cd := st.cooldownUntil.Sub(now); cd > wait {
				wait = cd
			}
		}
	}
	return wait, true
}

func computeRandomInterval(minI, maxI time.Duration, jitterFn func(time.Duration) time.Duration) time.Duration {
	if minI < 0 {
		minI = 0
	}
	if maxI < minI {
		maxI = minI
	}
	span := maxI - minI
	if span <= 0 {
		return minI
	}
	var extra time.Duration
	if jitterFn != nil {
		extra = jitterFn(span)
	} else {
		extra = time.Duration(rand.Int64N(int64(span) + 1))
	}
	if extra < 0 {
		extra = 0
	} else if extra > span {
		extra = span
	}
	return minI + extra
}

// PeekPacing evaluates GCRA and interval pacing across constraints without
// mutating any TATs or interval deadlines.
func (r *MemoryRateLimiter) PeekPacing(ctx context.Context, constraints []RateConstraint) (PaceDecision, error) {
	if err := ctx.Err(); err != nil {
		return PaceDecision{}, err
	}
	if r.closed.Load() {
		return PaceDecision{}, ErrRateLimiterClosed
	}
	if len(constraints) == 0 {
		return PaceDecision{Allowed: true}, nil
	}

	var resolvedBuf [8]resolvedConstraint
	items := canonicalizeConstraints(resolvedBuf[:0], constraints)

	var shardBuf [8]int
	shardIndices := collectSortedShards(shardBuf[:0], items)

	now := r.now()
	r.rlockShards(shardIndices)
	defer r.runlockShards(shardIndices)

	var maxWait time.Duration
	var limiting RateConstraint

	for i := range items {
		it := &items[i]
		st := r.shards[it.shardIdx].entries[it.rk]
		wait, _, active := computeGCRA(it.constraint, st, now)
		if intWait, intActive := computeIntervalWait(it.constraint, st, now); intActive {
			if !active || intWait > wait {
				wait = intWait
			}
			active = true
		}
		if !active {
			continue
		}
		if wait > maxWait {
			maxWait = wait
			limiting = it.constraint
		}
	}

	return PaceDecision{
		Allowed:   maxWait <= r.maxInlineWait,
		Wait:      maxWait,
		LimitedBy: limiting,
	}, nil
}

// ReservePacing performs atomic dry-run batch GCRA and randomized-interval
// evaluation across all constraints sorted canonically by (Scope, Key). If any
// constraint requires waiting strictly longer than MaxInlineWait, zero TATs or
// intervals are advanced and Allowed=false is returned; otherwise all TATs and
// interval deadlines are committed atomically and Allowed=true is returned.
func (r *MemoryRateLimiter) ReservePacing(ctx context.Context, constraints []RateConstraint) (PaceDecision, error) {
	if err := ctx.Err(); err != nil {
		return PaceDecision{}, err
	}
	if r.closed.Load() {
		return PaceDecision{}, ErrRateLimiterClosed
	}
	if len(constraints) == 0 {
		return PaceDecision{Allowed: true}, nil
	}

	var resolvedBuf [8]resolvedConstraint
	items := canonicalizeConstraints(resolvedBuf[:0], constraints)

	var shardBuf [8]int
	shardIndices := collectSortedShards(shardBuf[:0], items)

	var proposedBuf [8]struct {
		newTAT         time.Time
		active         bool
		intervalActive bool
	}
	proposed := proposedBuf[:0]
	if len(items) > len(proposedBuf) {
		proposed = make([]struct {
			newTAT         time.Time
			active         bool
			intervalActive bool
		}, len(items))
	} else {
		proposed = proposedBuf[:len(items)]
	}

	now := r.now()
	r.lockShards(shardIndices)
	defer r.unlockShards(shardIndices)

	if r.closed.Load() {
		return PaceDecision{}, ErrRateLimiterClosed
	}

	var maxWait time.Duration
	var limiting RateConstraint

	// Phase 1: Dry-run across all constraints.
	for i := range items {
		it := &items[i]
		st := r.shards[it.shardIdx].entries[it.rk]
		wait, newTAT, active := computeGCRA(it.constraint, st, now)
		intWait, intActive := computeIntervalWait(it.constraint, st, now)
		proposed[i].newTAT = newTAT
		proposed[i].active = active
		proposed[i].intervalActive = intActive
		effWait := wait
		effActive := active
		if intActive {
			if !effActive || intWait > effWait {
				effWait = intWait
			}
			effActive = true
		}
		if effActive && effWait > maxWait {
			maxWait = effWait
			limiting = it.constraint
		}
	}

	// If wait exceeds MaxInlineWait, advance ZERO TATs or intervals.
	if maxWait > r.maxInlineWait {
		return PaceDecision{
			Allowed:   false,
			Wait:      maxWait,
			LimitedBy: limiting,
		}, nil
	}

	// Phase 2: Commit ALL TATs and interval next-ready timestamps atomically.
	for i := range items {
		it := &items[i]
		shard := &r.shards[it.shardIdx]
		if proposed[i].active || proposed[i].intervalActive {
			st := shard.entries[it.rk]
			if st == nil {
				st = &rateState{currentRate: it.constraint.Rule.Rate}
				shard.entries[it.rk] = st
			}
			if proposed[i].active {
				newTAT := proposed[i].newTAT
				if it.constraint.Rule.Jitter > 0 && r.jitterFn != nil {
					if j := r.jitterFn(it.constraint.Rule.Jitter); j > 0 {
						newTAT = newTAT.Add(j)
					}
				}
				st.tat = newTAT
			}
			if proposed[i].intervalActive {
				base := now.Add(maxWait)
				if st.nextReady.After(base) {
					base = st.nextReady
				}
				if st.cooldownUntil.After(base) {
					base = st.cooldownUntil
				}
				gap := computeRandomInterval(it.constraint.Rule.MinInterval, it.constraint.Rule.MaxInterval, r.jitterFn)
				st.nextReady = base.Add(gap)
			}
			st.lastAccess = now
		}
		r.maybeSweepShardLocked(shard, now)
	}

	return PaceDecision{
		Allowed:   true,
		Wait:      maxWait,
		LimitedBy: limiting,
	}, nil
}
