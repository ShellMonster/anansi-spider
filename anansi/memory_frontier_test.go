package anansi_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestMemoryFrontierPriorityAndFilterRepeat(t *testing.T) {
	ctx := context.Background()
	f := anansi.NewMemoryFrontier()
	defer f.Close()

	reqs := []*anansi.Request{
		anansi.NewRequest("https://example.com/low", anansi.WithPriority(10)),
		anansi.NewRequest("https://example.com/high", anansi.WithPriority(1)),
		anansi.NewRequest("https://example.com/mid", anansi.WithPriority(5)),
		// Duplicate URL (FilterRepeat=true by default) should be deduplicated while active.
		anansi.NewRequest("https://EXAMPLE.COM:443/high#frag", anansi.WithPriority(0)),
		// Duplicate URL with FilterRepeat=false should be allowed.
		anansi.NewRequest("https://example.com/low", anansi.WithPriority(20), anansi.WithFilterRepeat(false)),
	}
	if err := f.PushBatch(ctx, reqs); err != nil {
		t.Fatalf("PushBatch failed: %v", err)
	}

	stats, err := f.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats failed: %v", err)
	}
	if stats.Ready != 4 || stats.Buckets != 1 || stats.InFlight != 0 {
		t.Fatalf("unexpected stats after push: %+v", stats)
	}

	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 10, LeaseTTL: 5 * time.Second})
	if err != nil {
		t.Fatalf("PopBatch failed: %v", err)
	}
	if len(leases) != 4 {
		t.Fatalf("expected 4 leases, got %d", len(leases))
	}
	wantPrios := []int{1, 5, 10, 20}
	for i, want := range wantPrios {
		if leases[i].Request.Priority != want {
			t.Fatalf("lease[%d].Priority = %d, want %d", i, leases[i].Request.Priority, want)
		}
		if leases[i].Deliveries != 1 || leases[i].Failures != 0 {
			t.Fatalf("lease[%d] unexpected counters: deliveries=%d failures=%d", i, leases[i].Deliveries, leases[i].Failures)
		}
	}

	// Pushing a FilterRepeat duplicate while still in-flight must still be suppressed.
	if err := f.PushBatch(ctx, []*anansi.Request{anansi.NewRequest("https://example.com/high")}); err != nil {
		t.Fatalf("PushBatch while inflight failed: %v", err)
	}
	stats, _ = f.Stats(ctx)
	if stats.Ready != 0 || stats.InFlight != 4 {
		t.Fatalf("expected in-flight duplicate suppressed, got stats %+v", stats)
	}

	// After AckBatch, the request is no longer active in Frontier (long-term dedup is Filter's job).
	if err := f.AckBatch(ctx, leases[:1]); err != nil {
		t.Fatalf("AckBatch failed: %v", err)
	}
	if err := f.PushBatch(ctx, []*anansi.Request{anansi.NewRequest("https://example.com/high")}); err != nil {
		t.Fatalf("PushBatch after ack failed: %v", err)
	}
	stats, _ = f.Stats(ctx)
	if stats.Ready != 1 || stats.InFlight != 3 {
		t.Fatalf("expected 1 ready / 3 inflight after ack+repush, got %+v", stats)
	}
}

func TestMemoryFrontierLeaseTimeoutAndFencingToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		f := anansi.NewMemoryFrontier()
		defer f.Close()

		req := anansi.NewRequest("https://example.com/task-1")
		if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
			t.Fatalf("PushBatch failed: %v", err)
		}

		// Worker 1 pops with a 2s lease.
		leases1, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 2 * time.Second})
		if err != nil || len(leases1) != 1 {
			t.Fatalf("PopBatch #1 failed: leases=%d err=%v", len(leases1), err)
		}
		staleLease := leases1[0]

		// ExtendBatch at t=1.5s pushes expiry to t=3.5s.
		time.Sleep(1500 * time.Millisecond)
		if err := f.ExtendBatch(ctx, []anansi.Lease{staleLease}, 2*time.Second); err != nil {
			t.Fatalf("ExtendBatch failed: %v", err)
		}

		// At t=2.5s (past original 2s TTL, before extended 3.5s TTL), lease must NOT be reclaimed.
		time.Sleep(1 * time.Second)
		leasesNone, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 2 * time.Second})
		if err != nil {
			t.Fatalf("PopBatch before extended expiry failed: %v", err)
		}
		if len(leasesNone) != 0 {
			t.Fatalf("expected 0 leases before extended expiry, got %d", len(leasesNone))
		}

		// Advance past t=3.5s -> lease expires and is reclaimed with Failures incremented.
		time.Sleep(1100 * time.Millisecond)
		leases2, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second})
		if err != nil || len(leases2) != 1 {
			t.Fatalf("PopBatch reclaim failed: leases=%d err=%v", len(leases2), err)
		}
		activeLease := leases2[0]
		if activeLease.Token == staleLease.Token {
			t.Fatalf("expected new fencing token on reclaim, got identical %q", activeLease.Token)
		}
		if activeLease.Deliveries != 2 || activeLease.Failures != 1 {
			t.Fatalf("expected deliveries=2 failures=1 after expiry reclaim, got deliveries=%d failures=%d",
				activeLease.Deliveries, activeLease.Failures)
		}

		// Invariant 2: Stale token MUST be rejected by AckBatch, NackBatch, and ExtendBatch
		// without corrupting activeLease.
		if err := f.AckBatch(ctx, []anansi.Lease{staleLease}); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("stale AckBatch err = %v, want ErrLeaseLost", err)
		}
		if err := f.ExtendBatch(ctx, []anansi.Lease{staleLease}, 5*time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("stale ExtendBatch err = %v, want ErrLeaseLost", err)
		}
		if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: staleLease, Action: anansi.NackDeadLetter}}); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("stale NackBatch err = %v, want ErrLeaseLost", err)
		}

		// Active lease MUST still be intact and ackable.
		stats, _ := f.Stats(ctx)
		if stats.InFlight != 1 || stats.Ready != 0 {
			t.Fatalf("stale operations corrupted active lease: stats=%+v", stats)
		}
		if err := f.AckBatch(ctx, []anansi.Lease{activeLease}); err != nil {
			t.Fatalf("active AckBatch failed: %v", err)
		}
		stats, _ = f.Stats(ctx)
		if stats.InFlight != 0 || stats.Ready != 0 {
			t.Fatalf("expected empty frontier after active ack, got %+v", stats)
		}
	})
}

func TestMemoryFrontierCooldownPreventsSlowDomainLivelock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		f := anansi.NewMemoryFrontier()
		defer f.Close()

		// Enqueue 5 requests for slow.example.com and 5 requests for fast.example.com.
		var reqs []*anansi.Request
		for i := range 5 {
			reqs = append(reqs,
				anansi.NewRequest(fmt.Sprintf("https://slow.example.com/%d", i)),
				anansi.NewRequest(fmt.Sprintf("https://fast.example.com/%d", i)),
			)
		}
		if err := f.PushBatch(ctx, reqs); err != nil {
			t.Fatalf("PushBatch failed: %v", err)
		}

		// Cool down slow.example.com for 10 seconds.
		if err := f.CooldownBucket(ctx, "slow.example.com", time.Now().Add(10*time.Second)); err != nil {
			t.Fatalf("CooldownBucket failed: %v", err)
		}

		// All 5 fast.example.com requests MUST pop immediately without head-of-line blocking.
		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 10, LeaseTTL: 30 * time.Second})
		if err != nil {
			t.Fatalf("PopBatch failed: %v", err)
		}
		if len(leases) != 5 {
			t.Fatalf("expected 5 fast-domain leases, got %d", len(leases))
		}
		for _, l := range leases {
			if l.BucketKey != "fast.example.com" {
				t.Fatalf("expected only fast.example.com during cooldown, got %q", l.BucketKey)
			}
		}

		// Before 10s elapses, slow.example.com remains ineligible.
		time.Sleep(9 * time.Second)
		leases, err = f.PopBatch(ctx, anansi.PopParams{Limit: 10, LeaseTTL: 30 * time.Second})
		if err != nil || len(leases) != 0 {
			t.Fatalf("expected 0 leases before cooldown expiry, got %d (err=%v)", len(leases), err)
		}

		// After 10s elapses, slow.example.com becomes eligible again.
		time.Sleep(1 * time.Second)
		leases, err = f.PopBatch(ctx, anansi.PopParams{Limit: 10, LeaseTTL: 30 * time.Second})
		if err != nil {
			t.Fatalf("PopBatch after cooldown failed: %v", err)
		}
		if len(leases) != 5 {
			t.Fatalf("expected 5 slow-domain leases after cooldown, got %d", len(leases))
		}
		for _, l := range leases {
			if l.BucketKey != "slow.example.com" {
				t.Fatalf("expected slow.example.com, got %q", l.BucketKey)
			}
		}
	})
}

func TestMemoryFrontierNackActions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		f := anansi.NewMemoryFrontier()
		defer f.Close()

		rDefer := anansi.NewRequest("https://example.com/defer")
		rRetry := anansi.NewRequest("https://example.com/retry")
		rDead := anansi.NewRequest("https://example.com/dead")
		if err := f.PushBatch(ctx, []*anansi.Request{rDefer, rRetry, rDead}); err != nil {
			t.Fatalf("PushBatch failed: %v", err)
		}

		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 3, LeaseTTL: 10 * time.Second})
		if err != nil || len(leases) != 3 {
			t.Fatalf("PopBatch failed: len=%d err=%v", len(leases), err)
		}

		byURL := make(map[string]anansi.Lease, 3)
		for _, l := range leases {
			byURL[l.Request.URL] = l
		}

		// Invariant 3: NackDefer MUST preserve Failures == 0.
		// NackRetry increments Failures and respects Delay.
		// NackDeadLetter removes permanently.
		err = f.NackBatch(ctx, []anansi.NackDecision{
			{Lease: byURL[rDefer.URL], Action: anansi.NackDefer},
			{Lease: byURL[rRetry.URL], Action: anansi.NackRetry, Delay: 3 * time.Second},
			{Lease: byURL[rDead.URL], Action: anansi.NackDeadLetter, Reason: "fatal"},
		})
		if err != nil {
			t.Fatalf("NackBatch failed: %v", err)
		}

		// Immediately, only rDefer is ready (rRetry is delayed 3s, rDead is removed).
		pop1, err := f.PopBatch(ctx, anansi.PopParams{Limit: 5, LeaseTTL: 10 * time.Second})
		if err != nil || len(pop1) != 1 {
			t.Fatalf("expected only deferred request immediately, got %d (err=%v)", len(pop1), err)
		}
		if pop1[0].Request.URL != rDefer.URL {
			t.Fatalf("got %q, want %q", pop1[0].Request.URL, rDefer.URL)
		}
		if pop1[0].Failures != 0 || pop1[0].Deliveries != 2 {
			t.Fatalf("NackDefer violated Invariant 3: failures=%d deliveries=%d", pop1[0].Failures, pop1[0].Deliveries)
		}

		// Advance 3s -> rRetry becomes eligible with Failures == 1.
		time.Sleep(3 * time.Second)
		pop2, err := f.PopBatch(ctx, anansi.PopParams{Limit: 5, LeaseTTL: 10 * time.Second})
		if err != nil || len(pop2) != 1 {
			t.Fatalf("expected retried request after delay, got %d (err=%v)", len(pop2), err)
		}
		if pop2[0].Request.URL != rRetry.URL {
			t.Fatalf("got %q, want %q", pop2[0].Request.URL, rRetry.URL)
		}
		if pop2[0].Failures != 1 || pop2[0].Deliveries != 2 {
			t.Fatalf("NackRetry unexpected counters: failures=%d deliveries=%d", pop2[0].Failures, pop2[0].Deliveries)
		}

		// Verify rDead was permanently removed.
		stats, _ := f.Stats(ctx)
		if stats.Ready != 0 || stats.InFlight != 2 {
			t.Fatalf("unexpected stats after dead-letter: %+v", stats)
		}
	})
}

func TestMemoryFrontierNackRetryReplacementRebucketsAndSyncsFingerprints(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		f := anansi.NewMemoryFrontier()
		defer f.Close()

		oldURL := "https://old.example.com/resource"
		newURL := "https://mirror.example.com/fallback"

		orig := anansi.NewRequest(oldURL)
		if err := f.PushBatch(ctx, []*anansi.Request{orig}); err != nil {
			t.Fatalf("PushBatch orig failed: %v", err)
		}

		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second})
		if err != nil || len(leases) != 1 {
			t.Fatalf("PopBatch #1 failed: len=%d err=%v", len(leases), err)
		}
		lease := leases[0]
		if lease.BucketKey != "old.example.com" {
			t.Fatalf("initial BucketKey = %q, want old.example.com", lease.BucketKey)
		}

		// Replace lease.Request with a brand-new Request targeting a different host (fresh UUID, empty BucketKey).
		replacement := anansi.NewRequest(newURL)
		replacementID := replacement.ID
		lease.Request = replacement

		if err := f.NackBatch(ctx, []anansi.NackDecision{{
			Lease:  lease,
			Action: anansi.NackRetry,
		}}); err != nil {
			t.Fatalf("NackBatch retry failed: %v", err)
		}

		// Caller's replacement pointer must not be mutated in place.
		if replacement.ID != replacementID || replacement.BucketKey != "" {
			t.Fatalf("replacement mutated in place: id=%q bucket=%q", replacement.ID, replacement.BucketKey)
		}

		// Empty old bucket must be cleaned up: only 1 non-empty bucket (mirror.example.com).
		stats, err := f.Stats(ctx)
		if err != nil {
			t.Fatalf("Stats failed: %v", err)
		}
		if stats.Ready != 1 || stats.InFlight != 0 || stats.Buckets != 1 {
			t.Fatalf("unexpected stats after re-bucketing retry: %+v", stats)
		}

		// Active fingerprint sync:
		// 1) newURL must now be deduplicated while the retried entry is active.
		pushedNew, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest(newURL)})
		if err != nil {
			t.Fatalf("PushBatchWithCount(newURL) failed: %v", err)
		}
		if pushedNew != 0 {
			t.Fatalf("expected active newURL to be deduplicated, got pushed=%d", pushedNew)
		}

		// 2) oldURL must no longer be suppressed and can be pushed again.
		pushedOld, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest(oldURL)})
		if err != nil {
			t.Fatalf("PushBatchWithCount(oldURL) failed: %v", err)
		}
		if pushedOld != 1 {
			t.Fatalf("expected oldURL to be accepted after replacement freed its fingerprint, got pushed=%d", pushedOld)
		}

		// Cool down old.example.com: PopBatch must still pop the retried entry from mirror.example.com immediately!
		if err := f.CooldownBucket(ctx, "old.example.com", time.Now().Add(30*time.Second)); err != nil {
			t.Fatalf("CooldownBucket failed: %v", err)
		}

		popped, err := f.PopBatch(ctx, anansi.PopParams{Limit: 10, LeaseTTL: 10 * time.Second})
		if err != nil {
			t.Fatalf("PopBatch after re-bucket failed: %v", err)
		}
		if len(popped) != 1 {
			t.Fatalf("expected 1 popped lease from mirror.example.com, got %d", len(popped))
		}
		got := popped[0]
		if got.ID != orig.ID || got.Request.ID != orig.ID {
			t.Fatalf("lease/request ID mismatch: lease.ID=%q req.ID=%q want %q", got.ID, got.Request.ID, orig.ID)
		}
		if got.BucketKey != "mirror.example.com" || got.Request.BucketKey != "mirror.example.com" {
			t.Fatalf("bucket mismatch: lease.BucketKey=%q req.BucketKey=%q want mirror.example.com", got.BucketKey, got.Request.BucketKey)
		}
		if got.Request.URL != newURL {
			t.Fatalf("got URL %q, want %q", got.Request.URL, newURL)
		}
		if got.Failures != 1 || got.Deliveries != 2 {
			t.Fatalf("unexpected counters: failures=%d deliveries=%d", got.Failures, got.Deliveries)
		}

		// After AckBatch of the retried entry, newURL's active fingerprint must be freed cleanly.
		if err := f.AckBatch(ctx, []anansi.Lease{got}); err != nil {
			t.Fatalf("AckBatch failed: %v", err)
		}
		pushedAfterAck, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest(newURL)})
		if err != nil {
			t.Fatalf("PushBatchWithCount(newURL) after ack failed: %v", err)
		}
		if pushedAfterAck != 1 {
			t.Fatalf("expected newURL to be pushable after ack, got pushed=%d", pushedAfterAck)
		}
	})
}

func TestMemoryFrontierActiveFingerprintsRefCounted(t *testing.T) {
	primaryURL := "https://primary.example.com/item"
	mirrorURL := "https://mirror.example.com/item"

	for _, tc := range []struct {
		name           string
		terminateFirst string // "A_deadletter", "A_ack", "B_ack"
	}{
		{name: "A dead-letters first while B stays active", terminateFirst: "A_deadletter"},
		{name: "A acks first while B stays active", terminateFirst: "A_ack"},
		{name: "B acks first while rewritten A stays active", terminateFirst: "B_ack"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				f := anansi.NewMemoryFrontier()
				defer f.Close()

				reqA := anansi.NewRequest(primaryURL, anansi.WithFilterRepeat(true))
				reqB := anansi.NewRequest(mirrorURL, anansi.WithFilterRepeat(true))
				pushed, err := f.PushBatchWithCount(ctx, []*anansi.Request{reqA, reqB})
				if err != nil || pushed != 2 {
					t.Fatalf("PushBatchWithCount(A, B) = (%d, %v), want (2, nil)", pushed, err)
				}

				leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 10 * time.Second})
				if err != nil || len(leases) != 2 {
					t.Fatalf("PopBatch(A, B) = (%d, %v), want (2, nil)", len(leases), err)
				}
				var leaseA, leaseB anansi.Lease
				for _, l := range leases {
					switch l.ID {
					case reqA.ID:
						leaseA = l
					case reqB.ID:
						leaseB = l
					}
				}
				if leaseA.ID == "" || leaseB.ID == "" {
					t.Fatalf("missing popped leases: A=%q B=%q", leaseA.ID, leaseB.ID)
				}

				// Rewrite A onto mirrorURL (same fingerprint as active B).
				leaseA.Request = anansi.NewRequest(mirrorURL, anansi.WithFilterRepeat(true))
				if err := f.NackBatch(ctx, []anansi.NackDecision{{
					Lease:  leaseA,
					Action: anansi.NackRetry,
				}}); err != nil {
					t.Fatalf("NackBatch(A->mirror) failed: %v", err)
				}

				// Both A (queued) and B (in-flight) now share mirrorURL's fingerprint (refcount == 2).
				if n, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest(mirrorURL)}); err != nil || n != 0 {
					t.Fatalf("mirrorURL push while A+B active = (%d, %v), want (0, nil)", n, err)
				}

				switch tc.terminateFirst {
				case "A_deadletter", "A_ack":
					// Pop rewritten A and terminate it first while B remains active.
					popA, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second})
					if err != nil || len(popA) != 1 || popA[0].ID != reqA.ID {
						t.Fatalf("re-pop A failed: leases=%+v err=%v", popA, err)
					}
					if tc.terminateFirst == "A_deadletter" {
						if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: popA[0], Action: anansi.NackDeadLetter}}); err != nil {
							t.Fatalf("NackDeadLetter(A) failed: %v", err)
						}
					} else {
						if err := f.AckBatch(ctx, popA); err != nil {
							t.Fatalf("AckBatch(A) failed: %v", err)
						}
					}

					// B is still active, so mirrorURL MUST still be deduplicated!
					if n, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest(mirrorURL)}); err != nil || n != 0 {
						t.Fatalf("mirrorURL push after A finished (B still active) = (%d, %v), want (0, nil)", n, err)
					}

					// Now finish B; refcount hits 0 so mirrorURL can be pushed again.
					if err := f.AckBatch(ctx, []anansi.Lease{leaseB}); err != nil {
						t.Fatalf("AckBatch(B) failed: %v", err)
					}
					if n, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest(mirrorURL)}); err != nil || n != 1 {
						t.Fatalf("mirrorURL push after both A and B finished = (%d, %v), want (1, nil)", n, err)
					}

				case "B_ack":
					// Finish B first while rewritten A is still active in the queue.
					if err := f.AckBatch(ctx, []anansi.Lease{leaseB}); err != nil {
						t.Fatalf("AckBatch(B) failed: %v", err)
					}

					// Rewritten A is still active, so mirrorURL MUST still be deduplicated!
					if n, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest(mirrorURL)}); err != nil || n != 0 {
						t.Fatalf("mirrorURL push after B finished (A still active) = (%d, %v), want (0, nil)", n, err)
					}

					// Pop and finish A; refcount hits 0 so mirrorURL can be pushed again.
					popA, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second})
					if err != nil || len(popA) != 1 || popA[0].ID != reqA.ID {
						t.Fatalf("re-pop A failed: leases=%+v err=%v", popA, err)
					}
					if err := f.AckBatch(ctx, popA); err != nil {
						t.Fatalf("AckBatch(A) failed: %v", err)
					}
					if n, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest(mirrorURL)}); err != nil || n != 1 {
						t.Fatalf("mirrorURL push after both B and A finished = (%d, %v), want (1, nil)", n, err)
					}
				}
			})
		})
	}
}

func TestMemoryFrontierNackRetryDirectCallerClonedURLRebuckets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		f := anansi.NewMemoryFrontier()
		defer f.Close()

		orig := anansi.NewRequest("https://origin.example.com/resource")
		if err := f.PushBatch(ctx, []*anansi.Request{orig}); err != nil {
			t.Fatalf("PushBatch failed: %v", err)
		}

		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second})
		if err != nil || len(leases) != 1 {
			t.Fatalf("PopBatch #1 failed: len=%d err=%v", len(leases), err)
		}
		lease := leases[0]
		if lease.BucketKey != "origin.example.com" || lease.Request.BucketKey != "origin.example.com" {
			t.Fatalf("initial bucket mismatch: lease=%q req=%q", lease.BucketKey, lease.Request.BucketKey)
		}

		// Direct Frontier.NackBatch caller clones the request, updates URL, and leaves
		// the stale old BucketKey intact.
		cloned := lease.Request.CloneForAttempt()
		cloned.URL = "https://cdn-mirror.example.com/resource"
		if cloned.BucketKey != "origin.example.com" {
			t.Fatalf("precondition failed: expected cloned.BucketKey=%q, got %q", "origin.example.com", cloned.BucketKey)
		}
		lease.Request = cloned

		if err := f.NackBatch(ctx, []anansi.NackDecision{{
			Lease:  lease,
			Action: anansi.NackRetry,
		}}); err != nil {
			t.Fatalf("NackBatch failed: %v", err)
		}

		// Cooldown the old bucket; the re-bucketed entry must pop immediately from cdn-mirror.example.com.
		if err := f.CooldownBucket(ctx, "origin.example.com", time.Now().Add(30*time.Second)); err != nil {
			t.Fatalf("CooldownBucket failed: %v", err)
		}
		stats, err := f.Stats(ctx)
		if err != nil {
			t.Fatalf("Stats failed: %v", err)
		}
		if stats.Ready != 1 || stats.Buckets != 1 {
			t.Fatalf("unexpected stats after direct re-bucket: %+v", stats)
		}

		popped, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second})
		if err != nil || len(popped) != 1 {
			t.Fatalf("PopBatch #2 failed: len=%d err=%v", len(popped), err)
		}
		got := popped[0]
		if got.BucketKey != "cdn-mirror.example.com" || got.Request.BucketKey != "cdn-mirror.example.com" {
			t.Fatalf("re-bucketed mismatch: lease.BucketKey=%q req.BucketKey=%q, want cdn-mirror.example.com",
				got.BucketKey, got.Request.BucketKey)
		}
		if got.Request.URL != "https://cdn-mirror.example.com/resource" {
			t.Fatalf("got URL %q, want https://cdn-mirror.example.com/resource", got.Request.URL)
		}
	})
}

func TestMemoryFrontierConcurrentPushPopAck(t *testing.T) {
	ctx := context.Background()
	f := anansi.NewMemoryFrontier()
	defer f.Close()

	const (
		producers = 4
		perProd   = 100
		total     = producers * perProd
	)

	var pushWG sync.WaitGroup
	for p := range producers {
		pushWG.Add(1)
		go func(pid int) {
			defer pushWG.Done()
			for i := range perProd {
				req := anansi.NewRequest(fmt.Sprintf("https://host-%d.example.com/item/%d", i%8, pid*perProd+i))
				if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
					t.Errorf("PushBatch failed: %v", err)
				}
			}
		}(p)
	}
	pushWG.Wait()

	var acked sync.Map
	var popWG sync.WaitGroup
	for range 4 {
		popWG.Add(1)
		go func() {
			defer popWG.Done()
			for {
				leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 8, LeaseTTL: 30 * time.Second})
				if err != nil {
					t.Errorf("PopBatch failed: %v", err)
					return
				}
				if len(leases) == 0 {
					return
				}
				for _, l := range leases {
					if _, dup := acked.LoadOrStore(l.ID, true); dup {
						t.Errorf("duplicate delivery of active lease %s", l.ID)
					}
				}
				if err := f.AckBatch(ctx, leases); err != nil {
					t.Errorf("AckBatch failed: %v", err)
				}
			}
		}()
	}
	popWG.Wait()

	count := 0
	acked.Range(func(_, _ any) bool {
		count++
		return true
	})
	if count != total {
		t.Fatalf("acked %d items, want %d", count, total)
	}
}

func BenchmarkMemoryFrontierPushPop(b *testing.B) {
	ctx := context.Background()
	f := anansi.NewMemoryFrontier()
	defer f.Close()

	const batchSize = 32
	reqs := make([]*anansi.Request, batchSize)
	for i := range reqs {
		reqs[i] = anansi.NewRequest(
			fmt.Sprintf("https://host-%d.example.com/page/%d", i%16, i),
			anansi.WithPriority(i%5),
			anansi.WithFilterRepeat(false),
		)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := f.PushBatch(ctx, reqs); err != nil {
			b.Fatal(err)
		}
		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: batchSize, LeaseTTL: 30 * time.Second})
		if err != nil {
			b.Fatal(err)
		}
		if err := f.AckBatch(ctx, leases); err != nil {
			b.Fatal(err)
		}
	}
}
