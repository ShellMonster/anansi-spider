package anansi

import (
	"container/heap"
	"context"
	"errors"
	"strconv"
	"sync"
	"time"
	"unique"
	"uuid"
)

// Lease represents an active, fencing-token-protected claim on a Frontier
// request. Every AckBatch, NackBatch, and ExtendBatch operation MUST verify
// Token atomically (Invariant 2).
type Lease struct {
	ID         string
	BucketKey  string
	Token      string
	Deliveries int
	Failures   int
	Request    *Request
}

// NackAction specifies how a Frontier handles a negatively acknowledged Lease.
type NackAction uint8

const (
	// NackDefer returns the request to its ready bucket without incrementing
	// Lease.Failures (Invariant 3), used for pacing waits and egress saturation.
	NackDefer NackAction = iota

	// NackRetry increments Lease.Failures and re-queues the request for another
	// attempt after Delay.
	NackRetry

	// NackDeadLetter removes the request permanently from the Frontier after
	// terminal failure or retry exhaustion.
	NackDeadLetter
)

// NackDecision instructs Frontier.NackBatch how to disposition a single Lease.
type NackDecision struct {
	Lease  Lease
	Action NackAction
	Delay  time.Duration
	Reason string
}

// PopParams configures a Frontier.PopBatch call.
type PopParams struct {
	Limit    int
	LeaseTTL time.Duration
	Now      time.Time
}

// FrontierStats reports point-in-time queue depth metrics for a Frontier.
type FrontierStats struct {
	Ready    int64
	InFlight int64
	Buckets  int64
}

// Frontier is the Mercator two-level bucketed request scheduler SPI (ADR-02).
type Frontier interface {
	PushBatch(ctx context.Context, reqs []*Request) error
	PopBatch(ctx context.Context, params PopParams) ([]Lease, error)
	ExtendBatch(ctx context.Context, leases []Lease, ttl time.Duration) error
	AckBatch(ctx context.Context, leases []Lease) error
	NackBatch(ctx context.Context, decisions []NackDecision) error
	CooldownBucket(ctx context.Context, bucketKey string, until time.Time) error
	Stats(ctx context.Context) (FrontierStats, error)
	Close() error
}

// CountingFrontier is an optional extension interface implemented by Frontiers
// that report how many requests from a PushBatch call were actually enqueued
// (excluding duplicates dropped by the Frontier). When implemented, Engine uses
// PushBatchWithCount to keep local PendingWork accounting exact across
// deduplicated batches and partial push failures.
type CountingFrontier interface {
	PushBatchWithCount(ctx context.Context, reqs []*Request) (int, error)
}

// ResolveBucketKey resolves the canonical interned Mercator bucket key for req.
// Explicit req.BucketKey takes precedence, followed by policy.ResolveBucket(req)
// when policy is non-nil, followed by DefaultBucketKeyFromURL(req.URL), always
// falling back to "default".
func ResolveBucketKey(req *Request, policy PolicyProvider) string {
	if req == nil {
		return unique.Make("default").Value()
	}
	if req.BucketKey != "" {
		return unique.Make(req.BucketKey).Value()
	}
	if policy != nil {
		if b := policy.ResolveBucket(req); b != "" {
			return unique.Make(b).Value()
		}
	}
	return unique.Make(DefaultBucketKeyFromURL(req.URL)).Value()
}

var (
	// ErrFrontierClosed is returned when an operation is attempted on a closed Frontier.
	ErrFrontierClosed = errors.New("anansi: frontier closed")
)

const defaultFrontierLeaseTTL = 30 * time.Second

// MemoryFrontierOption configures a MemoryFrontier instance.
type MemoryFrontierOption func(*MemoryFrontier)

// WithFrontierPolicy sets an optional PolicyProvider used to resolve bucket keys
// for requests whose Request.BucketKey is empty.
func WithFrontierPolicy(policy PolicyProvider) MemoryFrontierOption {
	return func(f *MemoryFrontier) {
		f.policy = policy
	}
}

// WithFrontierClock overrides the clock function used when PopParams.Now is zero
// or during ExtendBatch/NackBatch delay calculations. Defaults to time.Now.
func WithFrontierClock(fn func() time.Time) MemoryFrontierOption {
	return func(f *MemoryFrontier) {
		if fn != nil {
			f.now = fn
		}
	}
}

// WithDefaultLeaseTTL sets the fallback lease duration used when PopParams.LeaseTTL <= 0.
func WithDefaultLeaseTTL(ttl time.Duration) MemoryFrontierOption {
	return func(f *MemoryFrontier) {
		if ttl > 0 {
			f.defaultLeaseTTL = ttl
		}
	}
}

// MemoryFrontier is an in-memory Mercator two-level bucketed Frontier (ADR-02)
// with per-bucket priority heaps, O(log B) bucket cooldown scheduling,
// monotonic fencing tokens (Invariant 2), and NackDefer failure-budget
// preservation (Invariant 3).
type MemoryFrontier struct {
	mu              sync.Mutex
	closed          bool
	policy          PolicyProvider
	now             func() time.Time
	defaultLeaseTTL time.Duration

	nextSeq    uint64
	nextPopSeq uint64
	nextToken  uint64

	buckets          map[unique.Handle[string]]*frontierBucket
	readyBuckets     readyBucketHeap
	scheduledBuckets scheduledBucketHeap

	inflight     map[string]*inflightEntry
	inflightHeap inflightExpiryHeap

	activeIDs          map[string]struct{}
	activeFingerprints map[string]int

	readyCount      int64
	nonEmptyBuckets int64
}

var (
	_ Frontier         = (*MemoryFrontier)(nil)
	_ CountingFrontier = (*MemoryFrontier)(nil)
)

// NewMemoryFrontier creates a new in-memory Mercator two-level Frontier.
func NewMemoryFrontier(opts ...MemoryFrontierOption) *MemoryFrontier {
	f := &MemoryFrontier{
		now:                time.Now,
		defaultLeaseTTL:    defaultFrontierLeaseTTL,
		buckets:            make(map[unique.Handle[string]]*frontierBucket),
		inflight:           make(map[string]*inflightEntry),
		activeIDs:          make(map[string]struct{}),
		activeFingerprints: make(map[string]int),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(f)
		}
	}
	return f
}

// PushBatch enqueues a batch of requests into their resolved Mercator buckets.
// Active or ready duplicates (by ID or by Fingerprint when FilterRepeat is true)
// are silently deduplicated.
func (f *MemoryFrontier) PushBatch(ctx context.Context, reqs []*Request) error {
	_, err := f.PushBatchWithCount(ctx, reqs)
	return err
}

// PushBatchWithCount implements CountingFrontier, returning the exact number of
// newly enqueued requests (excluding nil or duplicate entries).
func (f *MemoryFrontier) PushBatchWithCount(ctx context.Context, reqs []*Request) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(reqs) == 0 {
		return 0, nil
	}

	type prepared struct {
		req         *Request
		id          string
		bucketKey   unique.Handle[string]
		hasBucket   bool
		fingerprint string
	}

	batch := make([]prepared, 0, len(reqs))
	for _, r := range reqs {
		if r == nil {
			continue
		}
		var fp string
		if r.FilterRepeat {
			var err error
			fp, err = r.Fingerprint()
			if err != nil {
				return 0, err
			}
		}
		var bk unique.Handle[string]
		hasBucket := false
		if r.BucketKey != "" {
			bk = unique.Make(r.BucketKey)
			hasBucket = true
		} else if f.policy != nil {
			// Invoke user PolicyProvider outside f.mu.Lock().
			bk = f.resolveBucketKey(r)
			hasBucket = true
		}
		batch = append(batch, prepared{
			req:         r,
			id:          r.ID,
			bucketKey:   bk,
			hasBucket:   hasBucket,
			fingerprint: fp,
		})
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.closed {
		return 0, ErrFrontierClosed
	}

	pushed := 0
	for _, item := range batch {
		if item.id != "" {
			if _, exists := f.activeIDs[item.id]; exists {
				continue
			}
		}
		if item.fingerprint != "" {
			if f.activeFingerprints[item.fingerprint] > 0 {
				continue
			}
			f.activeFingerprints[item.fingerprint]++
		}
		// Defer CloneForAttempt() and UUIDv7 generation until after duplicate
		// checks pass so 96%+ rejected duplicates do zero cloning work (H4).
		cp := item.req.CloneForAttempt()
		id := item.id
		if id == "" {
			id = uuid.NewV7().String()
			cp.ID = id
		}
		bk := item.bucketKey
		if !item.hasBucket {
			bk = f.resolveBucketKey(cp)
		}
		cp.BucketKey = bk.Value()
		f.activeIDs[id] = struct{}{}

		f.nextSeq++
		entry := &frontierEntry{
			id:          id,
			bucketKey:   bk,
			fingerprint: item.fingerprint,
			req:         cp,
			seq:         f.nextSeq,
		}

		b := f.getOrCreateBucketLocked(bk)
		heap.Push(&b.readyHeap, entry)
		f.readyCount++
		pushed++
		f.syncBucketLocked(b, time.Time{})
	}
	return pushed, nil
}

// PopBatch reclaims expired in-flight leases, promotes buckets whose cooldown or
// delay has elapsed as of params.Now (or time.Now() if zero), and pops up to
// params.Limit leases across ready buckets.
func (f *MemoryFrontier) PopBatch(ctx context.Context, params PopParams) ([]Lease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	now := params.Now
	if now.IsZero() {
		now = f.now()
	}
	ttl := params.LeaseTTL
	if ttl <= 0 {
		ttl = f.defaultLeaseTTL
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.closed {
		return nil, ErrFrontierClosed
	}

	// 1. Reclaim any expired in-flight leases, incrementing Failures on expiry.
	f.reclaimExpiredLocked(now)

	// 2. Promote scheduled buckets whose cooldown or earliest delayed item is due.
	f.promoteScheduledBucketsLocked(now)

	if params.Limit <= 0 || len(f.readyBuckets) == 0 {
		return nil, nil
	}

	leases := make([]Lease, 0, min(params.Limit, int(f.readyCount)))
	for len(leases) < params.Limit && len(f.readyBuckets) > 0 {
		b := f.readyBuckets[0]

		// Promote any due delayed items in this bucket so priority ordering is exact.
		for len(b.delayedHeap) > 0 && !b.delayedHeap[0].readyAt.After(now) {
			d := heap.Pop(&b.delayedHeap).(*frontierEntry)
			d.readyAt = time.Time{}
			heap.Push(&b.readyHeap, d)
		}

		if len(b.readyHeap) == 0 {
			f.syncBucketLocked(b, now)
			continue
		}

		entry := heap.Pop(&b.readyHeap).(*frontierEntry)
		f.readyCount--

		f.nextPopSeq++
		b.lastPopSeq = f.nextPopSeq
		f.syncBucketLocked(b, now)

		f.nextToken++
		token := strconv.FormatUint(f.nextToken, 10)
		entry.deliveries++

		inf := &inflightEntry{
			entry:     entry,
			token:     token,
			expiresAt: now.Add(ttl),
			heapIndex: -1,
		}
		f.inflight[entry.id] = inf
		heap.Push(&f.inflightHeap, inf)

		leases = append(leases, Lease{
			ID:         entry.id,
			BucketKey:  entry.bucketKey.Value(),
			Token:      token,
			Deliveries: entry.deliveries,
			Failures:   entry.failures,
			Request:    entry.req.CloneForAttempt(),
		})
	}

	return leases, nil
}
