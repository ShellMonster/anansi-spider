package anansi

import (
	"container/heap"
	"context"
	"time"
	"unique"
)

// ExtendBatch extends the lease expiry for each active lease whose fencing Token
// matches. Stale or unknown leases are left untouched and cause ErrLeaseLost to
// be returned (Invariant 2).
func (f *MemoryFrontier) ExtendBatch(ctx context.Context, leases []Lease, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(leases) == 0 {
		return nil
	}
	if ttl <= 0 {
		ttl = f.defaultLeaseTTL
	}

	now := f.now()

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.closed {
		return ErrFrontierClosed
	}

	f.reclaimExpiredLocked(now)

	var firstErr error
	for _, lease := range leases {
		inf, ok := f.inflight[lease.ID]
		if !ok || inf.token != lease.Token {
			if firstErr == nil {
				firstErr = ErrLeaseLost
			}
			continue
		}
		inf.expiresAt = now.Add(ttl)
		heap.Fix(&f.inflightHeap, inf.heapIndex)
	}
	return firstErr
}

// AckBatch permanently removes each active lease whose fencing Token matches.
// Stale or unknown tokens are rejected with ErrLeaseLost without affecting active
// leases (Invariant 2).
func (f *MemoryFrontier) AckBatch(ctx context.Context, leases []Lease) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(leases) == 0 {
		return nil
	}

	now := f.now()

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.closed {
		return ErrFrontierClosed
	}

	f.reclaimExpiredLocked(now)

	var firstErr error
	for _, lease := range leases {
		inf, ok := f.inflight[lease.ID]
		if !ok || inf.token != lease.Token {
			if firstErr == nil {
				firstErr = ErrLeaseLost
			}
			continue
		}
		f.removeInflightLocked(inf)
		f.clearActiveEntryLocked(inf.entry)
	}
	return firstErr
}

// NackBatch processes negative acknowledgements after verifying each lease's
// fencing Token (Invariant 2):
//   - NackDefer re-queues without incrementing Failures (Invariant 3).
//   - NackRetry increments Failures and re-queues (optionally after Delay).
//   - NackDeadLetter removes the request permanently.
func (f *MemoryFrontier) NackBatch(ctx context.Context, decisions []NackDecision) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(decisions) == 0 {
		return nil
	}

	now := f.now()

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.closed {
		return ErrFrontierClosed
	}

	f.reclaimExpiredLocked(now)

	var firstErr error
	for _, d := range decisions {
		inf, ok := f.inflight[d.Lease.ID]
		if !ok || inf.token != d.Lease.Token {
			if firstErr == nil {
				firstErr = ErrLeaseLost
			}
			continue
		}

		f.removeInflightLocked(inf)
		entry := inf.entry

		switch d.Action {
		case NackDeadLetter:
			f.clearActiveEntryLocked(entry)
		case NackRetry:
			f.applyNackRetryLocked(entry, d, now)
		case NackDefer:
			// Invariant 3: NackDefer MUST NEVER increment Failures.
			f.requeueEntryLocked(entry, now, d.Delay)
		default:
			f.requeueEntryLocked(entry, now, d.Delay)
		}
	}
	return firstErr
}

// CooldownBucket defers eligibility of bucketKey until at least until in O(log B).
func (f *MemoryFrontier) CooldownBucket(ctx context.Context, bucketKey string, until time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if bucketKey == "" {
		return nil
	}

	handle := unique.Make(bucketKey)

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.closed {
		return ErrFrontierClosed
	}

	now := f.now()
	b := f.getOrCreateBucketLocked(handle)
	if until.After(b.cooldownUntil) {
		b.cooldownUntil = until
	}
	f.syncBucketLocked(b, now)
	return nil
}

// ExportBucketCooldowns implements CheckpointCooldownFrontier, returning a
// fresh copy of all active bucket cooldown deadlines strictly after now.
// When now is zero, the frontier clock is used.
func (f *MemoryFrontier) ExportBucketCooldowns(now time.Time) (map[string]time.Time, error) {
	if now.IsZero() {
		now = f.now()
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.closed {
		return nil, ErrFrontierClosed
	}

	var out map[string]time.Time
	for _, b := range f.buckets {
		if b == nil || b.cooldownUntil.IsZero() || !b.cooldownUntil.After(now) {
			continue
		}
		if out == nil {
			out = make(map[string]time.Time)
		}
		out[b.key.Value()] = b.cooldownUntil
	}
	return out, nil
}

// Stats returns point-in-time queue depth metrics.
func (f *MemoryFrontier) Stats(ctx context.Context) (FrontierStats, error) {
	if err := ctx.Err(); err != nil {
		return FrontierStats{}, err
	}

	now := f.now()

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.closed {
		return FrontierStats{}, ErrFrontierClosed
	}

	f.reclaimExpiredLocked(now)
	f.promoteScheduledBucketsLocked(now)

	return FrontierStats{
		Ready:    f.readyCount,
		InFlight: int64(len(f.inflight)),
		Buckets:  f.nonEmptyBuckets,
	}, nil
}

// Close marks the frontier closed and releases internal references.
func (f *MemoryFrontier) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.closed {
		return nil
	}
	f.closed = true
	f.buckets = nil
	f.readyBuckets = nil
	f.scheduledBuckets = nil
	f.inflight = nil
	f.inflightHeap = nil
	f.activeIDs = nil
	f.activeFingerprints = nil
	f.readyCount = 0
	f.nonEmptyBuckets = 0
	return nil
}
