package anansi

import (
	"container/heap"
	"time"
	"unique"
)

type bucketHeapState uint8

const (
	bucketUnscheduled bucketHeapState = iota
	bucketInReady
	bucketInScheduled
)

type frontierEntry struct {
	id          string
	bucketKey   unique.Handle[string]
	fingerprint string // non-empty when FilterRepeat is enabled
	req         *Request
	seq         uint64
	deliveries  int
	failures    int
	readyAt     time.Time
}

type inflightEntry struct {
	entry     *frontierEntry
	token     string
	expiresAt time.Time
	heapIndex int
}

type frontierBucket struct {
	key           unique.Handle[string]
	readyHeap     readyEntryHeap
	delayedHeap   delayedEntryHeap
	cooldownUntil time.Time
	nextEligible  time.Time
	lastPopSeq    uint64
	state         bucketHeapState
	heapIndex     int
	hadItems      bool
}

func (f *MemoryFrontier) applyNackRetryLocked(entry *frontierEntry, d NackDecision, now time.Time) {
	entry.failures++
	if d.Lease.Request != nil {
		oldBucketKey := entry.bucketKey
		oldFP := entry.fingerprint

		cp := d.Lease.Request.CloneForAttempt()
		cp.ID = entry.id
		if entry.req != nil && cp.URL != entry.req.URL && cp.BucketKey == oldBucketKey.Value() {
			cp.BucketKey = ""
		}
		bk := f.resolveBucketKey(cp)
		cp.BucketKey = bk.Value()
		entry.req = cp
		entry.bucketKey = bk

		var newFP string
		if cp.FilterRepeat {
			if fp, err := cp.Fingerprint(); err == nil {
				newFP = fp
			}
		}
		if newFP != oldFP {
			f.decActiveFingerprintLocked(oldFP)
			if newFP != "" {
				f.activeFingerprints[newFP]++
			}
			entry.fingerprint = newFP
		}

		if oldBucketKey != entry.bucketKey {
			if oldB, exists := f.buckets[oldBucketKey]; exists {
				f.syncBucketLocked(oldB, now)
			}
		}
	}
	f.requeueEntryLocked(entry, now, d.Delay)
}

func (f *MemoryFrontier) resolveBucketKey(req *Request) unique.Handle[string] {
	return unique.Make(ResolveBucketKey(req, f.policy))
}

func (f *MemoryFrontier) getOrCreateBucketLocked(key unique.Handle[string]) *frontierBucket {
	b, ok := f.buckets[key]
	if !ok {
		b = &frontierBucket{
			key:       key,
			heapIndex: -1,
		}
		f.buckets[key] = b
	}
	return b
}

func (f *MemoryFrontier) removeInflightLocked(inf *inflightEntry) {
	delete(f.inflight, inf.entry.id)
	if inf.heapIndex >= 0 {
		heap.Remove(&f.inflightHeap, inf.heapIndex)
	}
}

func (f *MemoryFrontier) clearActiveEntryLocked(entry *frontierEntry) {
	delete(f.activeIDs, entry.id)
	f.decActiveFingerprintLocked(entry.fingerprint)
}

func (f *MemoryFrontier) decActiveFingerprintLocked(fp string) {
	if fp == "" {
		return
	}
	if n := f.activeFingerprints[fp] - 1; n <= 0 {
		delete(f.activeFingerprints, fp)
	} else {
		f.activeFingerprints[fp] = n
	}
}

func (f *MemoryFrontier) requeueEntryLocked(entry *frontierEntry, now time.Time, delay time.Duration) {
	b := f.getOrCreateBucketLocked(entry.bucketKey)
	if delay > 0 {
		entry.readyAt = now.Add(delay)
		heap.Push(&b.delayedHeap, entry)
	} else {
		entry.readyAt = time.Time{}
		heap.Push(&b.readyHeap, entry)
	}
	f.readyCount++
	f.syncBucketLocked(b, time.Time{})
}

func (f *MemoryFrontier) reclaimExpiredLocked(now time.Time) {
	for len(f.inflightHeap) > 0 {
		inf := f.inflightHeap[0]
		if inf.expiresAt.After(now) {
			break
		}
		f.removeInflightLocked(inf)
		entry := inf.entry
		entry.failures++
		entry.readyAt = time.Time{}

		b := f.getOrCreateBucketLocked(entry.bucketKey)
		heap.Push(&b.readyHeap, entry)
		f.readyCount++
		f.syncBucketLocked(b, now)
	}
}

func (f *MemoryFrontier) promoteScheduledBucketsLocked(now time.Time) {
	for len(f.scheduledBuckets) > 0 {
		b := f.scheduledBuckets[0]
		if b.nextEligible.After(now) {
			break
		}
		if !b.cooldownUntil.IsZero() && !b.cooldownUntil.After(now) {
			b.cooldownUntil = time.Time{}
		}
		for len(b.delayedHeap) > 0 && !b.delayedHeap[0].readyAt.After(now) {
			d := heap.Pop(&b.delayedHeap).(*frontierEntry)
			d.readyAt = time.Time{}
			heap.Push(&b.readyHeap, d)
		}
		f.syncBucketLocked(b, now)
	}
}

func (f *MemoryFrontier) removeBucketFromHeapLocked(b *frontierBucket) {
	switch b.state {
	case bucketInReady:
		if b.heapIndex >= 0 {
			heap.Remove(&f.readyBuckets, b.heapIndex)
		}
	case bucketInScheduled:
		if b.heapIndex >= 0 {
			heap.Remove(&f.scheduledBuckets, b.heapIndex)
		}
	}
	b.state = bucketUnscheduled
	b.heapIndex = -1
}

func (f *MemoryFrontier) syncBucketLocked(b *frontierBucket, now time.Time) {
	hasItems := len(b.readyHeap) > 0 || len(b.delayedHeap) > 0
	if hasItems && !b.hadItems {
		f.nonEmptyBuckets++
		b.hadItems = true
	} else if !hasItems && b.hadItems {
		f.nonEmptyBuckets--
		b.hadItems = false
	}

	if !now.IsZero() && !b.cooldownUntil.IsZero() && !b.cooldownUntil.After(now) {
		b.cooldownUntil = time.Time{}
	}

	if !hasItems {
		if b.cooldownUntil.IsZero() {
			f.removeBucketFromHeapLocked(b)
			delete(f.buckets, b.key)
			return
		}
		// Keep empty cooled bucket in scheduledBuckets so
		// promoteScheduledBucketsLocked clears cooldownUntil and deletes it
		// from f.buckets automatically once cooldown expires (F-08).
		if b.state == bucketInScheduled {
			b.nextEligible = b.cooldownUntil
			heap.Fix(&f.scheduledBuckets, b.heapIndex)
			return
		}
		f.removeBucketFromHeapLocked(b)
		b.nextEligible = b.cooldownUntil
		b.state = bucketInScheduled
		heap.Push(&f.scheduledBuckets, b)
		return
	}

	var targetState bucketHeapState
	var targetNext time.Time

	if !b.cooldownUntil.IsZero() {
		targetState = bucketInScheduled
		if len(b.readyHeap) > 0 {
			targetNext = b.cooldownUntil
		} else {
			targetNext = maxTime(b.cooldownUntil, b.delayedHeap[0].readyAt)
		}
	} else if len(b.readyHeap) > 0 {
		targetState = bucketInReady
	} else {
		targetState = bucketInScheduled
		targetNext = b.delayedHeap[0].readyAt
	}

	if b.state == targetState {
		b.nextEligible = targetNext
		switch targetState {
		case bucketInReady:
			heap.Fix(&f.readyBuckets, b.heapIndex)
		case bucketInScheduled:
			heap.Fix(&f.scheduledBuckets, b.heapIndex)
		}
		return
	}

	f.removeBucketFromHeapLocked(b)
	b.nextEligible = targetNext
	b.state = targetState
	switch targetState {
	case bucketInReady:
		heap.Push(&f.readyBuckets, b)
	case bucketInScheduled:
		heap.Push(&f.scheduledBuckets, b)
	}
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// readyEntryHeap orders ready entries within a bucket by (Priority ASC, seq ASC).
type readyEntryHeap []*frontierEntry

func (h readyEntryHeap) Len() int { return len(h) }
func (h readyEntryHeap) Less(i, j int) bool {
	if h[i].req.Priority != h[j].req.Priority {
		return h[i].req.Priority < h[j].req.Priority
	}
	return h[i].seq < h[j].seq
}
func (h readyEntryHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *readyEntryHeap) Push(x any)   { *h = append(*h, x.(*frontierEntry)) }
func (h *readyEntryHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return item
}

// delayedEntryHeap orders delayed entries within a bucket by (readyAt ASC, Priority ASC, seq ASC).
type delayedEntryHeap []*frontierEntry

func (h delayedEntryHeap) Len() int { return len(h) }
func (h delayedEntryHeap) Less(i, j int) bool {
	if !h[i].readyAt.Equal(h[j].readyAt) {
		return h[i].readyAt.Before(h[j].readyAt)
	}
	if h[i].req.Priority != h[j].req.Priority {
		return h[i].req.Priority < h[j].req.Priority
	}
	return h[i].seq < h[j].seq
}
func (h delayedEntryHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *delayedEntryHeap) Push(x any)   { *h = append(*h, x.(*frontierEntry)) }
func (h *delayedEntryHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return item
}

// readyBucketHeap orders immediately eligible buckets by (lastPopSeq ASC) for fair round-robin.
type readyBucketHeap []*frontierBucket

func (h readyBucketHeap) Len() int           { return len(h) }
func (h readyBucketHeap) Less(i, j int) bool { return h[i].lastPopSeq < h[j].lastPopSeq }
func (h readyBucketHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}
func (h *readyBucketHeap) Push(x any) {
	b := x.(*frontierBucket)
	b.heapIndex = len(*h)
	*h = append(*h, b)
}
func (h *readyBucketHeap) Pop() any {
	old := *h
	n := len(old)
	b := old[n-1]
	old[n-1] = nil
	b.heapIndex = -1
	*h = old[:n-1]
	return b
}

// scheduledBucketHeap orders cooldown/delayed buckets by (nextEligible ASC).
type scheduledBucketHeap []*frontierBucket

func (h scheduledBucketHeap) Len() int { return len(h) }
func (h scheduledBucketHeap) Less(i, j int) bool {
	if !h[i].nextEligible.Equal(h[j].nextEligible) {
		return h[i].nextEligible.Before(h[j].nextEligible)
	}
	return h[i].lastPopSeq < h[j].lastPopSeq
}
func (h scheduledBucketHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}
func (h *scheduledBucketHeap) Push(x any) {
	b := x.(*frontierBucket)
	b.heapIndex = len(*h)
	*h = append(*h, b)
}
func (h *scheduledBucketHeap) Pop() any {
	old := *h
	n := len(old)
	b := old[n-1]
	old[n-1] = nil
	b.heapIndex = -1
	*h = old[:n-1]
	return b
}

// inflightExpiryHeap orders active leases by (expiresAt ASC) for O(k log N) reclamation.
type inflightExpiryHeap []*inflightEntry

func (h inflightExpiryHeap) Len() int           { return len(h) }
func (h inflightExpiryHeap) Less(i, j int) bool { return h[i].expiresAt.Before(h[j].expiresAt) }
func (h inflightExpiryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}
func (h *inflightExpiryHeap) Push(x any) {
	inf := x.(*inflightEntry)
	inf.heapIndex = len(*h)
	*h = append(*h, inf)
}
func (h *inflightExpiryHeap) Pop() any {
	old := *h
	n := len(old)
	inf := old[n-1]
	old[n-1] = nil
	inf.heapIndex = -1
	*h = old[:n-1]
	return inf
}
