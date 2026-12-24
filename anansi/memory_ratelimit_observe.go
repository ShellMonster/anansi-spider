package anansi

import (
	"context"
	"sync/atomic"
	"time"
	"unique"
)

// AcquireSlot atomically acquires TTL-expiring concurrency slots for every constraint
// with MaxConcurrency > 0. If any constraint is saturated, no slots are acquired and
// *EgressSaturatedError is returned. The returned release function is idempotent.
func (r *MemoryRateLimiter) AcquireSlot(ctx context.Context, constraints []RateConstraint, ttl time.Duration) (func(context.Context) error, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.closed.Load() {
		return nil, ErrRateLimiterClosed
	}
	if ttl <= 0 {
		ttl = defaultSlotTTL
	}

	// Filter to constraints enforcing MaxConcurrency.
	var filteredBuf [8]RateConstraint
	filtered := filteredBuf[:0]
	for _, c := range constraints {
		if c.Rule.MaxConcurrency > 0 {
			filtered = append(filtered, c)
		}
	}
	if len(filtered) == 0 {
		return func(context.Context) error { return nil }, nil
	}

	var resolvedBuf [8]resolvedConstraint
	items := canonicalizeConstraints(resolvedBuf[:0], filtered)

	var shardBuf [8]int
	shardIndices := collectSortedShards(shardBuf[:0], items)

	now := r.now()
	r.lockShards(shardIndices)

	if r.closed.Load() {
		r.unlockShards(shardIndices)
		return nil, ErrRateLimiterClosed
	}

	// Phase 1: Prune expired slots and verify capacity across ALL constraints.
	for i := range items {
		it := &items[i]
		shard := &r.shards[it.shardIdx]
		st := shard.entries[it.rk]
		if st == nil {
			continue
		}
		pruneExpiredSlots(st, now)
		if len(st.slots) >= it.constraint.Rule.MaxConcurrency {
			var earliest time.Time
			for _, exp := range st.slots {
				if earliest.IsZero() || exp.Before(earliest) {
					earliest = exp
				}
			}
			retryAfter := earliest.Sub(now)
			if retryAfter <= 0 {
				retryAfter = time.Millisecond
			}
			r.unlockShards(shardIndices)
			return nil, &EgressSaturatedError{RetryAfter: retryAfter}
		}
	}

	// Phase 2: Commit slot lease across ALL constraints.
	slotID := r.nextSlotID.Add(1)
	expiresAt := now.Add(ttl)

	type slotBinding struct {
		rk       rateKey
		shardIdx int
	}
	bindings := make([]slotBinding, len(items))
	ownedShards := make([]int, len(shardIndices))
	copy(ownedShards, shardIndices)

	for i := range items {
		it := &items[i]
		shard := &r.shards[it.shardIdx]
		st := shard.entries[it.rk]
		if st == nil {
			st = &rateState{currentRate: it.constraint.Rule.Rate}
			shard.entries[it.rk] = st
		}
		if st.slots == nil {
			st.slots = make(map[uint64]time.Time)
		}
		st.slots[slotID] = expiresAt
		st.lastAccess = now
		bindings[i] = slotBinding{rk: it.rk, shardIdx: it.shardIdx}
		r.maybeSweepShardLocked(shard, now)
	}
	r.unlockShards(shardIndices)

	var released atomic.Bool
	release := func(releaseCtx context.Context) error {
		if !released.CompareAndSwap(false, true) {
			return nil
		}
		if releaseCtx != nil {
			if err := releaseCtx.Err(); err != nil {
				// Still release slots to avoid leaking capacity on canceled contexts,
				// while surfacing the context error to the caller.
				r.releaseSlotBindings(ownedShards, slotID, func(idx int, fn func(rateKey)) {
					for _, b := range bindings {
						if b.shardIdx == idx {
							fn(b.rk)
						}
					}
				})
				return err
			}
		}
		r.releaseSlotBindings(ownedShards, slotID, func(idx int, fn func(rateKey)) {
			for _, b := range bindings {
				if b.shardIdx == idx {
					fn(b.rk)
				}
			}
		})
		return nil
	}
	return release, nil
}

func (r *MemoryRateLimiter) releaseSlotBindings(shardIndices []int, slotID uint64, forShard func(idx int, fn func(rateKey))) {
	r.lockShards(shardIndices)
	defer r.unlockShards(shardIndices)
	for _, idx := range shardIndices {
		shard := &r.shards[idx]
		forShard(idx, func(rk rateKey) {
			if st := shard.entries[rk]; st != nil && st.slots != nil {
				delete(st.slots, slotID)
			}
		})
	}
}

// Observe records download outcome signals to apply AIMD rate scaling and
// Retry-After / CooldownWindow TAT pushback.
func (r *MemoryRateLimiter) Observe(ctx context.Context, feedback RateFeedback) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.closed.Load() {
		return ErrRateLimiterClosed
	}
	if len(feedback.Constraints) == 0 {
		return nil
	}

	var resolvedBuf [8]resolvedConstraint
	items := canonicalizeConstraints(resolvedBuf[:0], feedback.Constraints)

	var shardBuf [8]int
	shardIndices := collectSortedShards(shardBuf[:0], items)

	now := r.now()
	_, isSoftBlock := IsSoftBlock(feedback.Err)
	softBlock := feedback.SoftBlock || isSoftBlock
	throttled := feedback.StatusCode == 429 || feedback.StatusCode == 503 || feedback.RetryAfter > 0 || softBlock
	healthy := !throttled && feedback.Err == nil && feedback.StatusCode >= 200 && feedback.StatusCode < 300

	r.lockShards(shardIndices)
	defer r.unlockShards(shardIndices)

	if r.closed.Load() {
		return ErrRateLimiterClosed
	}

	for i := range items {
		it := &items[i]
		shard := &r.shards[it.shardIdx]
		st := shard.entries[it.rk]
		if st == nil {
			st = &rateState{currentRate: it.constraint.Rule.Rate}
			shard.entries[it.rk] = st
		}
		st.lastAccess = now

		if st.currentRate <= 0 && it.constraint.Rule.Rate > 0 {
			st.currentRate = it.constraint.Rule.Rate
		}

		cooldown := feedback.RetryAfter
		adaptive := it.constraint.Rule.Adaptive
		if minRate, maxRate, beta, step, ok := it.constraint.Rule.EffectiveAdaptiveBounds(); ok {
			if st.currentRate > maxRate {
				st.currentRate = maxRate
			}
			if throttled {
				st.consecutiveOK = 0
				nextRate := st.currentRate * beta
				if nextRate < minRate {
					nextRate = minRate
				}
				st.currentRate = nextRate
				if cooldown <= 0 && adaptive.CooldownWindow > 0 {
					cooldown = adaptive.CooldownWindow
				}
			} else if healthy {
				st.consecutiveOK++
				nextRate := st.currentRate + step
				if nextRate > maxRate {
					nextRate = maxRate
				}
				st.currentRate = nextRate
			}
		}

		if cooldown > 0 {
			until := now.Add(cooldown)
			if until.After(st.cooldownUntil) {
				st.cooldownUntil = until
			}

			effRate := it.constraint.Rule.Rate
			if adaptive.Enabled && st.currentRate > 0 {
				effRate = st.currentRate
			}
			if _, tau, ok := computeGCRAIntervalAndTau(effRate, it.constraint.Rule.Burst); ok {
				targetTAT := until.Add(tau)
				if targetTAT.After(st.tat) {
					st.tat = targetTAT
				}
			}
		}

		r.maybeSweepShardLocked(shard, now)
	}

	return nil
}

// EffectiveRate returns the current effective rate for (scope, key) if state exists.
func (r *MemoryRateLimiter) EffectiveRate(scope RateScope, key string) (float64, bool) {
	idx := shardIndexForKey(scope, key)
	rk := rateKey{scope: scope, key: unique.Make(key)}
	shard := &r.shards[idx]
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	st, ok := shard.entries[rk]
	if !ok {
		return 0, false
	}
	return st.currentRate, true
}

// Sweep forces an immediate cold-key eviction pass across all 64 shards and
// returns the number of evicted keys.
func (r *MemoryRateLimiter) Sweep() int {
	if r.coldKeyTTL <= 0 {
		return 0
	}
	now := r.now()
	evicted := 0
	for i := range r.shards {
		shard := &r.shards[i]
		shard.mu.Lock()
		shard.lastSweep = now
		for k, st := range shard.entries {
			if now.Sub(st.lastAccess) < r.coldKeyTTL {
				continue
			}
			if st.tat.After(now) || st.nextReady.After(now) || st.cooldownUntil.After(now) {
				continue
			}
			pruneExpiredSlots(st, now)
			if len(st.slots) > 0 {
				continue
			}
			delete(shard.entries, k)
			evicted++
		}
		shard.mu.Unlock()
	}
	return evicted
}

func (r *MemoryRateLimiter) keyCount() int {
	total := 0
	for i := range r.shards {
		shard := &r.shards[i]
		shard.mu.RLock()
		total += len(shard.entries)
		shard.mu.RUnlock()
	}
	return total
}

// Close marks the rate limiter closed and releases all tracked state.
func (r *MemoryRateLimiter) Close() error {
	if !r.closed.CompareAndSwap(false, true) {
		return nil
	}
	for i := range r.shards {
		shard := &r.shards[i]
		shard.mu.Lock()
		clear(shard.entries)
		shard.mu.Unlock()
	}
	return nil
}
