package testkit

import (
	"context"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func runFrontierDeferAndRetryConformance(t *testing.T, newFrontier func(t *testing.T) anansi.Frontier) {
	t.Helper()

	t.Run("NackDeferPreservesFailureBudget", func(t *testing.T) {
		ctx := context.Background()
		f := newFrontier(t)
		t.Cleanup(func() { _ = f.Close() })

		if err := f.PushBatch(ctx, []*anansi.Request{
			anansi.NewRequest("https://defer.example.com/1", anansi.WithBucketKey("defer")),
		}); err != nil {
			t.Fatalf("PushBatch: %v", err)
		}

		for attempt := 1; attempt <= 3; attempt++ {
			leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second})
			if err != nil || len(leases) != 1 {
				t.Fatalf("attempt %d PopBatch: leases=%d err=%v", attempt, len(leases), err)
			}
			l := leases[0]
			if l.Failures != 0 {
				t.Fatalf("Invariant 3 violation on attempt %d: Failures=%d, want 0", attempt, l.Failures)
			}
			if l.Deliveries != attempt {
				t.Fatalf("attempt %d Deliveries=%d, want %d", attempt, l.Deliveries, attempt)
			}
			delay := time.Duration(0)
			if attempt == 2 {
				delay = 15 * time.Millisecond
			}
			if err := f.NackBatch(ctx, []anansi.NackDecision{{
				Lease:  l,
				Action: anansi.NackDefer,
				Delay:  delay,
				Reason: "pacing",
			}}); err != nil {
				t.Fatalf("attempt %d NackDefer: %v", attempt, err)
			}
			if delay > 0 {
				time.Sleep(delay + 20*time.Millisecond)
			}
		}

		finalLeases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second})
		if err != nil || len(finalLeases) != 1 {
			t.Fatalf("final PopBatch: leases=%d err=%v", len(finalLeases), err)
		}
		if finalLeases[0].Failures != 0 {
			t.Fatalf("Invariant 3 violation after 3 NackDefers: Failures=%d, want 0", finalLeases[0].Failures)
		}
		_ = f.AckBatch(ctx, finalLeases)
	})

	t.Run("ExpiredLeaseReclamation", func(t *testing.T) {
		ctx := context.Background()
		f := newFrontier(t)
		t.Cleanup(func() { _ = f.Close() })

		if err := f.PushBatch(ctx, []*anansi.Request{
			anansi.NewRequest("https://expire.example.com/1", anansi.WithBucketKey("expire")),
		}); err != nil {
			t.Fatalf("PushBatch: %v", err)
		}

		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 25 * time.Millisecond})
		if err != nil || len(leases) != 1 {
			t.Fatalf("PopBatch(1): leases=%d err=%v", len(leases), err)
		}
		if leases[0].Failures != 0 || leases[0].Deliveries != 1 {
			t.Fatalf("initial lease counters: failures=%d deliveries=%d", leases[0].Failures, leases[0].Deliveries)
		}

		time.Sleep(60 * time.Millisecond)

		reclaimed, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second})
		if err != nil || len(reclaimed) != 1 {
			t.Fatalf("PopBatch(reclaimed): leases=%d err=%v", len(reclaimed), err)
		}
		if reclaimed[0].Failures != 1 {
			t.Fatalf("reclaimed Failures=%d, want 1", reclaimed[0].Failures)
		}
		if reclaimed[0].Deliveries != 2 {
			t.Fatalf("reclaimed Deliveries=%d, want 2", reclaimed[0].Deliveries)
		}
		if reclaimed[0].Token == leases[0].Token {
			t.Fatalf("expected fresh token on reclaimed lease")
		}
		_ = f.AckBatch(ctx, reclaimed)
	})

	t.Run("NackRetryReplacementAndRefCountedDedup", func(t *testing.T) {
		ctx := context.Background()
		f := newFrontier(t)
		t.Cleanup(func() { _ = f.Close() })

		reqA := anansi.NewRequest("https://a.example.com/v1", anansi.WithPriority(10))
		reqDup := anansi.NewRequest("https://A.EXAMPLE.COM:443/v1#frag", anansi.WithPriority(1))
		reqC := anansi.NewRequest("https://b.example.com/v2", anansi.WithPriority(20))

		if err := f.PushBatch(ctx, []*anansi.Request{reqA, reqDup, reqC}); err != nil {
			t.Fatalf("PushBatch: %v", err)
		}
		st, err := f.Stats(ctx)
		if err != nil {
			t.Fatalf("Stats: %v", err)
		}
		if st.Ready != 2 {
			t.Fatalf("Stats.Ready = %d, want 2 (duplicate filtered)", st.Ready)
		}

		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 5 * time.Second})
		if err != nil || len(leases) != 2 {
			t.Fatalf("PopBatch: leases=%d err=%v", len(leases), err)
		}

		var leaseA, leaseC anansi.Lease
		for _, l := range leases {
			if l.Request.URL == "https://a.example.com/v1" {
				leaseA = l
			} else {
				leaseC = l
			}
		}

		// Replace A's URL, header, priority, and re-bucket to b.example.com (sharing C's fingerprint).
		updated := leaseA.Request.CloneForAttempt()
		updated.URL = "https://b.example.com/v2"
		updated.Priority = -5
		if updated.Headers == nil {
			updated.Headers = make(map[string][]string)
		}
		updated.Headers.Set("X-Retry-Mutated", "yes")
		leaseA.Request = updated

		if err := f.NackBatch(ctx, []anansi.NackDecision{{
			Lease:  leaseA,
			Action: anansi.NackRetry,
			Reason: "redirect-and-mutate",
		}}); err != nil {
			t.Fatalf("NackRetry: %v", err)
		}

		// Ack C while mutated A (same fingerprint) is still active in frontier.
		if err := f.AckBatch(ctx, []anansi.Lease{leaseC}); err != nil {
			t.Fatalf("AckBatch(C): %v", err)
		}

		// Ref-counted active fingerprint: pushing /v2 MUST still be deduplicated while A is active!
		if err := f.PushBatch(ctx, []*anansi.Request{
			anansi.NewRequest("https://b.example.com/v2"),
		}); err != nil {
			t.Fatalf("PushBatch(dup v2): %v", err)
		}
		stAfterDup, err := f.Stats(ctx)
		if err != nil {
			t.Fatalf("Stats(after dup): %v", err)
		}
		if stAfterDup.Ready != 1 {
			t.Fatalf("ref-counted active fingerprint broken: Ready=%d, want 1", stAfterDup.Ready)
		}

		// Pop mutated A and verify URL, header, priority, bucket, and Failures==1.
		repopped, err := f.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 5 * time.Second})
		if err != nil || len(repopped) != 1 {
			t.Fatalf("PopBatch(mutated A): leases=%d err=%v", len(repopped), err)
		}
		got := repopped[0]
		if got.Failures != 1 {
			t.Fatalf("mutated A Failures=%d, want 1", got.Failures)
		}
		if got.Request.URL != "https://b.example.com/v2" {
			t.Fatalf("mutated A URL=%q, want https://b.example.com/v2", got.Request.URL)
		}
		if got.Request.Priority != -5 {
			t.Fatalf("mutated A Priority=%d, want -5", got.Request.Priority)
		}
		if got.Request.Headers.Get("X-Retry-Mutated") != "yes" {
			t.Fatalf("mutated A missing updated header")
		}
		if got.BucketKey != "b.example.com" {
			t.Fatalf("mutated A BucketKey=%q, want b.example.com", got.BucketKey)
		}

		// Ack mutated A -> now /v2 fingerprint count hits 0 and can be pushed again.
		if err := f.AckBatch(ctx, repopped); err != nil {
			t.Fatalf("AckBatch(mutated A): %v", err)
		}
		if err := f.PushBatch(ctx, []*anansi.Request{
			anansi.NewRequest("https://b.example.com/v2"),
		}); err != nil {
			t.Fatalf("PushBatch(re-enqueue v2): %v", err)
		}
		stFinal, err := f.Stats(ctx)
		if err != nil {
			t.Fatalf("Stats(final): %v", err)
		}
		if stFinal.Ready != 1 {
			t.Fatalf("expected /v2 to be re-enqueueable after all holders acked; Ready=%d", stFinal.Ready)
		}
	})

	t.Run("StatsConsistency", func(t *testing.T) {
		ctx := context.Background()
		f := newFrontier(t)
		t.Cleanup(func() { _ = f.Close() })

		check := func(stage string, wantReady, wantInFlight, wantBuckets int64) {
			t.Helper()
			st, err := f.Stats(ctx)
			if err != nil {
				t.Fatalf("%s Stats: %v", stage, err)
			}
			if st.Ready != wantReady || st.InFlight != wantInFlight || st.Buckets != wantBuckets {
				t.Fatalf("%s Stats = %+v, want Ready=%d InFlight=%d Buckets=%d",
					stage, st, wantReady, wantInFlight, wantBuckets)
			}
		}

		check("empty", 0, 0, 0)

		if err := f.PushBatch(ctx, []*anansi.Request{
			anansi.NewRequest("https://b1.example.com/1", anansi.WithBucketKey("b1")),
			anansi.NewRequest("https://b1.example.com/2", anansi.WithBucketKey("b1")),
			anansi.NewRequest("https://b2.example.com/1", anansi.WithBucketKey("b2")),
		}); err != nil {
			t.Fatalf("PushBatch: %v", err)
		}
		check("after-push", 3, 0, 2)

		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 5 * time.Second})
		if err != nil || len(leases) != 2 {
			t.Fatalf("PopBatch(2): leases=%d err=%v", len(leases), err)
		}
		check("after-pop-2", 1, 2, 1)

		if err := f.AckBatch(ctx, leases[:1]); err != nil {
			t.Fatalf("AckBatch(1): %v", err)
		}
		check("after-ack-1", 1, 1, 1)

		if err := f.NackBatch(ctx, []anansi.NackDecision{{
			Lease:  leases[1],
			Action: anansi.NackDeadLetter,
			Reason: "terminal",
		}}); err != nil {
			t.Fatalf("NackDeadLetter: %v", err)
		}
		check("after-dlq-1", 1, 0, 1)

		last, err := f.PopBatch(ctx, anansi.PopParams{Limit: 5, LeaseTTL: 5 * time.Second})
		if err != nil || len(last) != 1 {
			t.Fatalf("PopBatch(last): leases=%d err=%v", len(last), err)
		}
		check("after-pop-last", 0, 1, 0)

		if err := f.AckBatch(ctx, last); err != nil {
			t.Fatalf("AckBatch(last): %v", err)
		}
		check("drained", 0, 0, 0)
	})
}
