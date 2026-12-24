package testkit

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// RunFilterConformance runs the reusable Filter SPI conformance suite against
// exact set filters and probabilistic Bloom filters.
func RunFilterConformance(t *testing.T, newFilter func(t *testing.T) anansi.Filter) {
	t.Helper()

	t.Run("EmptyBatchHandling", func(t *testing.T) {
		ctx := context.Background()
		f := newFilter(t)
		t.Cleanup(func() { _ = f.Close() })

		if err := f.AddBatch(ctx, nil); err != nil {
			t.Fatalf("AddBatch(nil): %v", err)
		}
		if err := f.AddBatch(ctx, []string{}); err != nil {
			t.Fatalf("AddBatch(empty): %v", err)
		}
		if got, err := f.ContainsBatch(ctx, nil); err != nil || len(got) != 0 {
			t.Fatalf("ContainsBatch(nil) = (%v, %v), want empty nil err", got, err)
		}
		if got, err := f.ContainsBatch(ctx, []string{}); err != nil || len(got) != 0 {
			t.Fatalf("ContainsBatch(empty) = (%v, %v), want empty nil err", got, err)
		}
	})

	t.Run("ContainsAndAddAccuracy", func(t *testing.T) {
		ctx := context.Background()
		f := newFilter(t)
		t.Cleanup(func() { _ = f.Close() })

		present := make([]string, 32)
		absent := make([]string, 32)
		for i := range 32 {
			present[i] = fmt.Sprintf("fp1:present-%04d", i)
			absent[i] = fmt.Sprintf("fp1:absent-%04d", i)
		}

		if err := f.AddBatch(ctx, present); err != nil {
			t.Fatalf("AddBatch: %v", err)
		}
		gotPresent, err := f.ContainsBatch(ctx, present)
		if err != nil {
			t.Fatalf("ContainsBatch(present): %v", err)
		}
		if len(gotPresent) != len(present) {
			t.Fatalf("len(gotPresent) = %d, want %d", len(gotPresent), len(present))
		}
		for i, ok := range gotPresent {
			if !ok {
				t.Fatalf("false negative on added key %q", present[i])
			}
		}

		gotAbsent, err := f.ContainsBatch(ctx, absent)
		if err != nil {
			t.Fatalf("ContainsBatch(absent): %v", err)
		}
		falsePos := 0
		for _, ok := range gotAbsent {
			if ok {
				falsePos++
			}
		}
		if falsePos > 2 {
			t.Fatalf("excessive false positives on unseen keys: %d / %d", falsePos, len(absent))
		}
	})

	t.Run("ConcurrentRaceSafety", func(t *testing.T) {
		ctx := context.Background()
		f := newFilter(t)
		t.Cleanup(func() { _ = f.Close() })

		var wg sync.WaitGroup
		const workers = 8
		const perWorker = 25
		for w := range workers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				keys := make([]string, perWorker)
				for i := range perWorker {
					keys[i] = fmt.Sprintf("fp1:race-w%d-k%d", id, i)
				}
				if err := f.AddBatch(ctx, keys); err != nil {
					t.Errorf("worker %d AddBatch: %v", id, err)
					return
				}
				res, err := f.ContainsBatch(ctx, keys)
				if err != nil {
					t.Errorf("worker %d ContainsBatch: %v", id, err)
					return
				}
				for i, ok := range res {
					if !ok {
						t.Errorf("worker %d false negative on %q", id, keys[i])
					}
				}
			}(w)
		}
		wg.Wait()
	})
}
