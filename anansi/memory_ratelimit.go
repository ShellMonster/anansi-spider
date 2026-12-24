package anansi

import (
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
	"unique"
)

var (
	// ErrRateLimiterClosed is returned when an operation is attempted on a closed RateLimiter.
	ErrRateLimiterClosed = errors.New("anansi: rate limiter closed")
)

const (
	numRateLimitShards      = 64
	defaultMaxInlineWait    = 2 * time.Second
	defaultColdKeyTTL       = 10 * time.Minute
	defaultSlotTTL          = 30 * time.Second
	rateLimitSweepOpCadence = 256
)

// MemoryRateLimiterOption configures a MemoryRateLimiter instance.
type MemoryRateLimiterOption func(*MemoryRateLimiter)

// WithLimiterMaxInlineWait configures the maximum pacing wait that ReservePacing
// will commit inline. Waits strictly greater than d return
// PaceDecision{Allowed: false} without advancing any TATs. Defaults to 2s.
func WithLimiterMaxInlineWait(d time.Duration) MemoryRateLimiterOption {
	return func(r *MemoryRateLimiter) {
		if d < 0 {
			d = 0
		}
		r.maxInlineWait = d
	}
}

// WithColdKeyTTL configures the inactivity TTL after which idle rate-limiter keys
// are lazily evicted to prevent unbounded memory growth on ephemeral proxies/hosts.
// Set to <= 0 to disable eviction. Defaults to 10m.
func WithColdKeyTTL(d time.Duration) MemoryRateLimiterOption {
	return func(r *MemoryRateLimiter) {
		r.coldKeyTTL = d
	}
}

// WithRateLimiterClock overrides the clock used by MemoryRateLimiter. Defaults to time.Now.
func WithRateLimiterClock(fn func() time.Time) MemoryRateLimiterOption {
	return func(r *MemoryRateLimiter) {
		if fn != nil {
			r.now = fn
		}
	}
}

// WithJitterFunc overrides the jitter generator used when RateRule.Jitter > 0.
// Defaults to uniform [0, maxJitter) via math/rand/v2.
func WithJitterFunc(fn func(maxJitter time.Duration) time.Duration) MemoryRateLimiterOption {
	return func(r *MemoryRateLimiter) {
		if fn != nil {
			r.jitterFn = fn
		}
	}
}

type rateKey struct {
	scope RateScope
	key   unique.Handle[string]
}

type rateState struct {
	tat           time.Time
	nextReady     time.Time
	cooldownUntil time.Time
	lastAccess    time.Time
	currentRate   float64
	consecutiveOK int
	slots         map[uint64]time.Time
}

type rateLimitShard struct {
	mu        sync.RWMutex
	entries   map[rateKey]*rateState
	lastSweep time.Time
	ops       uint64
	_         [64]byte // prevent false sharing across CPU cache lines
}

// MemoryRateLimiter is a 64-shard, cache-line-padded in-memory implementation of
// RateLimiter (ADR-03) with atomic dry-run batch GCRA pacing, TTL-expiring
// concurrency slots, AIMD/Retry-After adaptation, and lazy cold-key eviction.
type MemoryRateLimiter struct {
	shards        [numRateLimitShards]rateLimitShard
	maxInlineWait time.Duration
	coldKeyTTL    time.Duration
	now           func() time.Time
	jitterFn      func(time.Duration) time.Duration
	nextSlotID    atomic.Uint64
	closed        atomic.Bool
}

var (
	_ RateLimiter  = (*MemoryRateLimiter)(nil)
	_ PacingPeeker = (*MemoryRateLimiter)(nil)
)

// NewMemoryRateLimiter creates a new sharded in-memory RateLimiter.
func NewMemoryRateLimiter(opts ...MemoryRateLimiterOption) *MemoryRateLimiter {
	r := &MemoryRateLimiter{
		maxInlineWait: defaultMaxInlineWait,
		coldKeyTTL:    defaultColdKeyTTL,
		now:           time.Now,
		jitterFn: func(maxJitter time.Duration) time.Duration {
			if maxJitter <= 0 {
				return 0
			}
			return time.Duration(rand.Int64N(int64(maxJitter)))
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	for i := range r.shards {
		r.shards[i].entries = make(map[rateKey]*rateState)
	}
	return r
}

type resolvedConstraint struct {
	constraint RateConstraint
	rk         rateKey
	shardIdx   int
}

// canonicalizeConstraints sorts constraints by (Scope, Key), deduplicates exact
// (Scope, Key) duplicates (keeping the strictest rule on collision), and computes
// their shard indices. It reuses dst when capacity permits to avoid heap allocations.
func canonicalizeConstraints(dst []resolvedConstraint, constraints []RateConstraint) []resolvedConstraint {
	dst = dst[:0]
	for _, c := range constraints {
		rk := rateKey{
			scope: c.Scope,
			key:   unique.Make(c.Key),
		}
		dst = append(dst, resolvedConstraint{
			constraint: c,
			rk:         rk,
			shardIdx:   shardIndexForKey(c.Scope, c.Key),
		})
	}
	if len(dst) <= 1 {
		return dst
	}

	// Insertion sort is optimal for small constraint slices (typically 1-6 items)
	// and avoids interface boxing allocations.
	for i := 1; i < len(dst); i++ {
		cur := dst[i]
		j := i - 1
		for j >= 0 && CompareRateConstraint(cur.constraint, dst[j].constraint) < 0 {
			dst[j+1] = dst[j]
			j--
		}
		dst[j+1] = cur
	}

	// Deduplicate identical (Scope, Key) entries.
	out := dst[:1]
	for i := 1; i < len(dst); i++ {
		last := &out[len(out)-1]
		if dst[i].constraint.Scope == last.constraint.Scope && dst[i].constraint.Key == last.constraint.Key {
			last.constraint.Rule = StricterRateRule(last.constraint.Rule, dst[i].constraint.Rule)
			continue
		}
		out = append(out, dst[i])
	}
	return out
}

func shardIndexForKey(scope RateScope, key string) int {
	// FNV-1a 64-bit hash over (scope, key) with zero allocations.
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	h ^= uint64(scope)
	h *= prime64
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= prime64
	}
	return int(h & (numRateLimitShards - 1))
}

// collectSortedShards collects distinct shard indices in strictly ascending order
// to guarantee deadlock-free multi-shard locking.
func collectSortedShards(dst []int, items []resolvedConstraint) []int {
	dst = dst[:0]
	for i := range items {
		idx := items[i].shardIdx
		inserted := false
		for j := 0; j < len(dst); j++ {
			if dst[j] == idx {
				inserted = true
				break
			}
			if dst[j] > idx {
				dst = append(dst, 0)
				copy(dst[j+1:], dst[j:])
				dst[j] = idx
				inserted = true
				break
			}
		}
		if !inserted {
			dst = append(dst, idx)
		}
	}
	return dst
}

func (r *MemoryRateLimiter) lockShards(indices []int) {
	for _, idx := range indices {
		r.shards[idx].mu.Lock()
	}
}

func (r *MemoryRateLimiter) unlockShards(indices []int) {
	for i := len(indices) - 1; i >= 0; i-- {
		r.shards[indices[i]].mu.Unlock()
	}
}

func (r *MemoryRateLimiter) rlockShards(indices []int) {
	for _, idx := range indices {
		r.shards[idx].mu.RLock()
	}
}

func (r *MemoryRateLimiter) runlockShards(indices []int) {
	for i := len(indices) - 1; i >= 0; i-- {
		r.shards[indices[i]].mu.RUnlock()
	}
}

func (r *MemoryRateLimiter) maybeSweepShardLocked(s *rateLimitShard, now time.Time) {
	if r.coldKeyTTL <= 0 {
		return
	}
	s.ops++
	if s.ops%rateLimitSweepOpCadence != 0 && !s.lastSweep.IsZero() && now.Sub(s.lastSweep) < r.coldKeyTTL/2 {
		return
	}
	s.lastSweep = now
	for k, st := range s.entries {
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
		delete(s.entries, k)
	}
}

func pruneExpiredSlots(st *rateState, now time.Time) {
	for id, exp := range st.slots {
		if !exp.After(now) {
			delete(st.slots, id)
		}
	}
}
