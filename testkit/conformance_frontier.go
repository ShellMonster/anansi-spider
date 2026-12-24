package testkit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// RunFrontierConformance executes the reusable SPI conformance suite against
// any anansi.Frontier implementation (in-memory, Redis, or custom backends).
func RunFrontierConformance(t *testing.T, newFrontier func(t *testing.T) anansi.Frontier) {
	t.Helper()

	t.Run("PriorityAndFIFO", func(t *testing.T) {
		ctx := context.Background()
		f := newFrontier(t)
		t.Cleanup(func() { _ = f.Close() })

		// 1. Priority ordering across negative, zero, positive, and MinInt/MaxInt boundaries.
		prios := []int{math.MaxInt, 10, 0, -100, math.MinInt}
		reqs := make([]*anansi.Request, 0, len(prios))
		for i, p := range prios {
			reqs = append(reqs, anansi.NewRequest(
				fmt.Sprintf("https://prio.example.com/item/%d", i),
				anansi.WithBucketKey("prio-bucket"),
				anansi.WithPriority(p),
			))
		}
		if err := f.PushBatch(ctx, reqs); err != nil {
			t.Fatalf("PushBatch(priorities): %v", err)
		}

		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: len(prios), LeaseTTL: 5 * time.Second})
		if err != nil {
			t.Fatalf("PopBatch(priorities): %v", err)
		}
		if len(leases) != len(prios) {
			t.Fatalf("got %d leases, want %d", len(leases), len(prios))
		}
		wantOrder := []int{math.MinInt, -100, 0, 10, math.MaxInt}
		for i, want := range wantOrder {
			if leases[i].Request.Priority != want {
				t.Fatalf("lease[%d].Priority = %d, want %d", i, leases[i].Request.Priority, want)
			}
		}
		if err := f.AckBatch(ctx, leases); err != nil {
			t.Fatalf("AckBatch(priorities): %v", err)
		}

		// 2. Strict FIFO ordering within equal priority in the same bucket.
		const fifoCount = 6
		wantURLs := make([]string, fifoCount)
		for i := range fifoCount {
			u := fmt.Sprintf("https://fifo.example.com/seq/%d", i)
			wantURLs[i] = u
			if err := f.PushBatch(ctx, []*anansi.Request{
				anansi.NewRequest(u, anansi.WithBucketKey("fifo-bucket"), anansi.WithPriority(0)),
			}); err != nil {
				t.Fatalf("PushBatch(fifo %d): %v", i, err)
			}
		}
		fifoLeases, err := f.PopBatch(ctx, anansi.PopParams{Limit: fifoCount, LeaseTTL: 5 * time.Second})
		if err != nil {
			t.Fatalf("PopBatch(fifo): %v", err)
		}
		if len(fifoLeases) != fifoCount {
			t.Fatalf("got %d fifo leases, want %d", len(fifoLeases), fifoCount)
		}
		for i, wantURL := range wantURLs {
			if fifoLeases[i].Request.URL != wantURL {
				t.Fatalf("fifo[%d].URL = %q, want %q", i, fifoLeases[i].Request.URL, wantURL)
			}
		}
		if err := f.AckBatch(ctx, fifoLeases); err != nil {
			t.Fatalf("AckBatch(fifo): %v", err)
		}
	})

	t.Run("MercatorBucketIsolation", func(t *testing.T) {
		ctx := context.Background()
		f := newFrontier(t)
		t.Cleanup(func() { _ = f.Close() })

		now := time.Now()
		if err := f.PushBatch(ctx, []*anansi.Request{
			anansi.NewRequest("https://slow.example.com/1", anansi.WithBucketKey("slow")),
			anansi.NewRequest("https://fast.example.com/1", anansi.WithBucketKey("fast")),
			anansi.NewRequest("https://fast.example.com/2", anansi.WithBucketKey("fast")),
		}); err != nil {
			t.Fatalf("PushBatch: %v", err)
		}

		cooldownUntil := now.Add(30 * time.Second)
		if err := f.CooldownBucket(ctx, "slow", cooldownUntil); err != nil {
			t.Fatalf("CooldownBucket(slow): %v", err)
		}

		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 10, LeaseTTL: 5 * time.Second, Now: now})
		if err != nil {
			t.Fatalf("PopBatch(during cooldown): %v", err)
		}
		if len(leases) != 2 {
			t.Fatalf("expected 2 fast-bucket leases while slow is cooled, got %d", len(leases))
		}
		for _, l := range leases {
			if l.BucketKey != "fast" {
				t.Fatalf("unexpected bucket %q popped while slow bucket is cooling", l.BucketKey)
			}
		}
		if err := f.AckBatch(ctx, leases); err != nil {
			t.Fatalf("AckBatch(fast): %v", err)
		}

		// After cooldown elapses, slow bucket becomes eligible.
		afterLeases, err := f.PopBatch(ctx, anansi.PopParams{
			Limit:    5,
			LeaseTTL: 5 * time.Second,
			Now:      cooldownUntil.Add(time.Second),
		})
		if err != nil {
			t.Fatalf("PopBatch(after cooldown): %v", err)
		}
		if len(afterLeases) != 1 || afterLeases[0].BucketKey != "slow" {
			t.Fatalf("expected 1 slow-bucket lease after cooldown, got %+v", afterLeases)
		}
		if err := f.AckBatch(ctx, afterLeases); err != nil {
			t.Fatalf("AckBatch(slow): %v", err)
		}
	})

	t.Run("FencingTokenEnforcement", func(t *testing.T) {
		ctx := context.Background()
		f := newFrontier(t)
		t.Cleanup(func() { _ = f.Close() })

		if err := f.PushBatch(ctx, []*anansi.Request{
			anansi.NewRequest("https://fence.example.com/1", anansi.WithBucketKey("fence")),
		}); err != nil {
			t.Fatalf("PushBatch: %v", err)
		}

		first, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 25 * time.Millisecond})
		if err != nil || len(first) != 1 {
			t.Fatalf("PopBatch(1): leases=%d err=%v", len(first), err)
		}
		stale := first[0]

		// Wait past TTL so the lease expires on wall clock and is reclaimed.
		time.Sleep(60 * time.Millisecond)

		reclaimed, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second})
		if err != nil || len(reclaimed) != 1 {
			t.Fatalf("PopBatch(reclaim): leases=%d err=%v", len(reclaimed), err)
		}
		active := reclaimed[0]
		if active.Token == stale.Token {
			t.Fatalf("expected new fencing token after reclamation, got identical %q", active.Token)
		}

		// Invariant 2: stale token MUST fail with ErrLeaseLost on Extend, Ack, and Nack.
		if err := f.ExtendBatch(ctx, []anansi.Lease{stale}, time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("ExtendBatch(stale) = %v, want ErrLeaseLost", err)
		}
		if err := f.AckBatch(ctx, []anansi.Lease{stale}); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("AckBatch(stale) = %v, want ErrLeaseLost", err)
		}
		if err := f.NackBatch(ctx, []anansi.NackDecision{{
			Lease:  stale,
			Action: anansi.NackDeadLetter,
			Reason: "stale-worker",
		}}); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("NackBatch(stale) = %v, want ErrLeaseLost", err)
		}

		// Active lease MUST remain untouched and succeed on Extend + Ack.
		if err := f.ExtendBatch(ctx, []anansi.Lease{active}, 5*time.Second); err != nil {
			t.Fatalf("ExtendBatch(active): %v", err)
		}
		if err := f.AckBatch(ctx, []anansi.Lease{active}); err != nil {
			t.Fatalf("AckBatch(active): %v", err)
		}
	})

	runFrontierDeferAndRetryConformance(t, newFrontier)
}
