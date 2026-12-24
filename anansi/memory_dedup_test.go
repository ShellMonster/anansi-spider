package anansi_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestMemorySetFilterBatchAndConcurrency(t *testing.T) {
	ctx := context.Background()
	f := anansi.NewMemorySetFilter()
	defer f.Close()

	keys := []string{"fp1:a", "fp1:b", "fp1:c"}
	before, err := f.ContainsBatch(ctx, keys)
	if err != nil {
		t.Fatalf("ContainsBatch failed: %v", err)
	}
	for i, hit := range before {
		if hit {
			t.Fatalf("expected empty set, hit at %d", i)
		}
	}

	if err := f.AddBatch(ctx, []string{"fp1:a", "fp1:c"}); err != nil {
		t.Fatalf("AddBatch failed: %v", err)
	}
	after, err := f.ContainsBatch(ctx, keys)
	if err != nil {
		t.Fatalf("ContainsBatch after add failed: %v", err)
	}
	want := []bool{true, false, true}
	for i := range want {
		if after[i] != want[i] {
			t.Fatalf("after[%d] = %v, want %v", i, after[i], want[i])
		}
	}

	// Concurrent reads/writes across shards under -race.
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			batch := make([]string, 32)
			for i := range batch {
				batch[i] = fmt.Sprintf("fp1:g%d-k%d", id, i)
			}
			if err := f.AddBatch(ctx, batch); err != nil {
				t.Errorf("AddBatch failed: %v", err)
			}
			hits, err := f.ContainsBatch(ctx, batch)
			if err != nil {
				t.Errorf("ContainsBatch failed: %v", err)
				return
			}
			for i, h := range hits {
				if !h {
					t.Errorf("missing inserted key %s", batch[i])
				}
			}
		}(g)
	}
	wg.Wait()

	if err := f.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if _, err := f.ContainsBatch(ctx, keys); !errors.Is(err, anansi.ErrFilterClosed) {
		t.Fatalf("expected ErrFilterClosed after Close, got %v", err)
	}
}

func TestMemoryBloomFilterFalsePositiveRateAndScaling(t *testing.T) {
	ctx := context.Background()
	const (
		expected   = 10_000
		targetFP   = 0.01
		insertN    = 25_000 // > 2.5x expected to exercise scalable layer growth
		probeCount = 20_000
	)

	bf, err := anansi.NewMemoryBloomFilter(expected, targetFP)
	if err != nil {
		t.Fatalf("NewMemoryBloomFilter failed: %v", err)
	}
	defer bf.Close()

	// Insert insertN distinct keys in batches.
	const batchSize = 250
	for start := 0; start < insertN; start += batchSize {
		batch := make([]string, batchSize)
		for i := range batch {
			batch[i] = fmt.Sprintf("fp1:inserted-%07d", start+i)
		}
		if err := bf.AddBatch(ctx, batch); err != nil {
			t.Fatalf("AddBatch failed: %v", err)
		}
	}

	// Zero false negatives on all inserted keys.
	for start := 0; start < insertN; start += batchSize {
		batch := make([]string, batchSize)
		for i := range batch {
			batch[i] = fmt.Sprintf("fp1:inserted-%07d", start+i)
		}
		hits, err := bf.ContainsBatch(ctx, batch)
		if err != nil {
			t.Fatalf("ContainsBatch failed: %v", err)
		}
		for i, hit := range hits {
			if !hit {
				t.Fatalf("false negative for inserted key %s", batch[i])
			}
		}
	}

	// Empirical false-positive rate on disjoint keys must stay bounded near targetFP.
	falsePositives := 0
	for start := 0; start < probeCount; start += batchSize {
		batch := make([]string, batchSize)
		for i := range batch {
			batch[i] = fmt.Sprintf("fp1:unseen-%07d", start+i)
		}
		hits, err := bf.ContainsBatch(ctx, batch)
		if err != nil {
			t.Fatalf("ContainsBatch unseen failed: %v", err)
		}
		for _, hit := range hits {
			if hit {
				falsePositives++
			}
		}
	}

	observedFP := float64(falsePositives) / float64(probeCount)
	// Allow small statistical margin over targetFP=1% (e.g. <= 1.5%).
	if observedFP > 0.015 {
		t.Fatalf("observed false-positive rate %.4f (%d/%d) exceeded bound 0.015", observedFP, falsePositives, probeCount)
	}
	t.Logf("MemoryBloomFilter observed FP rate after 2.5x scale growth: %.4f (%d/%d)", observedFP, falsePositives, probeCount)
}

func TestMemoryBloomFilterConcurrentSafety(t *testing.T) {
	ctx := context.Background()
	bf, err := anansi.NewMemoryBloomFilter(4096, 0.01)
	if err != nil {
		t.Fatalf("NewMemoryBloomFilter failed: %v", err)
	}
	defer bf.Close()

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			batch := make([]string, 64)
			for i := range batch {
				batch[i] = fmt.Sprintf("fp1:worker-%d-%d", id, i)
			}
			if err := bf.AddBatch(ctx, batch); err != nil {
				t.Errorf("AddBatch failed: %v", err)
			}
			hits, err := bf.ContainsBatch(ctx, batch)
			if err != nil {
				t.Errorf("ContainsBatch failed: %v", err)
				return
			}
			for i, h := range hits {
				if !h {
					t.Errorf("false negative for %s", batch[i])
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestMemorySetFilterCloseRace(t *testing.T) {
	ctx := context.Background()

	const (
		writers   = 8
		readers   = 8
		batchSize = 128
	)
	batches := make([][]string, writers)
	for w := range writers {
		batches[w] = make([]string, batchSize)
		for i := range batchSize {
			batches[w][i] = fmt.Sprintf("fp1:set-w%d-k%d", w, i)
		}
	}

	for round := range 32 {
		f := anansi.NewMemorySetFilter()

		var ops atomic.Int64
		var wg sync.WaitGroup
		for w := range writers {
			wg.Add(1)
			go func(keys []string) {
				defer wg.Done()
				for {
					err := f.AddBatch(ctx, keys)
					if errors.Is(err, anansi.ErrFilterClosed) {
						return
					}
					if err != nil {
						t.Errorf("AddBatch unexpected error: %v", err)
						return
					}
					ops.Add(1)
				}
			}(batches[w])
		}

		for r := range readers {
			wg.Add(1)
			go func(keys []string) {
				defer wg.Done()
				for {
					_, err := f.ContainsBatch(ctx, keys)
					if errors.Is(err, anansi.ErrFilterClosed) {
						return
					}
					if err != nil {
						t.Errorf("ContainsBatch unexpected error: %v", err)
						return
					}
					ops.Add(1)
				}
			}(batches[r%writers])
		}

		// Wait until workers are actively executing batches across shards before closing.
		for ops.Load() < writers+readers {
			runtime.Gosched()
		}

		// Close concurrently from two goroutines to verify idempotency and
		// ensure Close blocks until every shard has been cleared.
		var closeWG sync.WaitGroup
		for range 2 {
			closeWG.Add(1)
			go func() {
				defer closeWG.Done()
				if err := f.Close(); err != nil {
					t.Errorf("Close failed: %v", err)
				}
			}()
		}
		closeWG.Wait()
		wg.Wait()

		if got := f.Len(); got != 0 {
			t.Fatalf("round %d: post-Close Len() = %d, want 0 (post-close write leaked)", round, got)
		}
		if err := f.AddBatch(ctx, []string{"fp1:post-close"}); !errors.Is(err, anansi.ErrFilterClosed) {
			t.Fatalf("round %d: post-Close AddBatch err = %v, want ErrFilterClosed", round, err)
		}
		if _, err := f.ContainsBatch(ctx, []string{"fp1:post-close"}); !errors.Is(err, anansi.ErrFilterClosed) {
			t.Fatalf("round %d: post-Close ContainsBatch err = %v, want ErrFilterClosed", round, err)
		}
	}
}

func TestMemoryBloomFilterCloseRace(t *testing.T) {
	ctx := context.Background()

	const (
		writers    = 8
		readers    = 8
		batchSize  = 128
		numBatches = 16
	)
	keySets := make([][][]string, writers)
	for w := range writers {
		keySets[w] = make([][]string, numBatches)
		for b := range numBatches {
			keySets[w][b] = make([]string, batchSize)
			for i := range batchSize {
				keySets[w][b][i] = fmt.Sprintf("fp1:bf-w%d-b%d-k%d", w, b, i)
			}
		}
	}

	for round := range 32 {
		// Small initial expectedItems ensures scalable layer appends also race with Close.
		bf, err := anansi.NewMemoryBloomFilter(256, 0.01)
		if err != nil {
			t.Fatalf("NewMemoryBloomFilter failed: %v", err)
		}

		var ops atomic.Int64
		var wg sync.WaitGroup
		for w := range writers {
			wg.Add(1)
			go func(sets [][]string) {
				defer wg.Done()
				for iter := 0; ; iter++ {
					err := bf.AddBatch(ctx, sets[iter%len(sets)])
					if errors.Is(err, anansi.ErrFilterClosed) {
						return
					}
					if err != nil {
						t.Errorf("AddBatch unexpected error: %v", err)
						return
					}
					ops.Add(1)
				}
			}(keySets[w])
		}

		for r := range readers {
			wg.Add(1)
			go func(sets [][]string) {
				defer wg.Done()
				for iter := 0; ; iter++ {
					_, err := bf.ContainsBatch(ctx, sets[iter%len(sets)])
					if errors.Is(err, anansi.ErrFilterClosed) {
						return
					}
					if err != nil {
						t.Errorf("ContainsBatch unexpected error: %v", err)
						return
					}
					ops.Add(1)
				}
			}(keySets[r%writers])
		}

		// Wait until workers are actively executing batches across shards before closing.
		for ops.Load() < writers+readers {
			runtime.Gosched()
		}

		var closeWG sync.WaitGroup
		for range 2 {
			closeWG.Add(1)
			go func() {
				defer closeWG.Done()
				if err := bf.Close(); err != nil {
					t.Errorf("Close failed: %v", err)
				}
			}()
		}
		closeWG.Wait()
		wg.Wait()

		if err := bf.AddBatch(ctx, []string{"fp1:post-close"}); !errors.Is(err, anansi.ErrFilterClosed) {
			t.Fatalf("round %d: post-Close AddBatch err = %v, want ErrFilterClosed", round, err)
		}
		if _, err := bf.ContainsBatch(ctx, []string{"fp1:post-close"}); !errors.Is(err, anansi.ErrFilterClosed) {
			t.Fatalf("round %d: post-Close ContainsBatch err = %v, want ErrFilterClosed", round, err)
		}
	}
}

func BenchmarkMemoryBloomFilter(b *testing.B) {
	ctx := context.Background()
	bf, err := anansi.NewMemoryBloomFilter(100_000, 0.01)
	if err != nil {
		b.Fatal(err)
	}
	defer bf.Close()

	const batchSize = 32
	keys := make([]string, batchSize)
	for i := range keys {
		keys[i] = fmt.Sprintf("fp1:bench-key-%06d", i)
	}
	if err := bf.AddBatch(ctx, keys); err != nil {
		b.Fatal(err)
	}

	b.Run("AddBatch32", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if err := bf.AddBatch(ctx, keys); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ContainsBatch32", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := bf.ContainsBatch(ctx, keys); err != nil {
				b.Fatal(err)
			}
		}
	})
}
