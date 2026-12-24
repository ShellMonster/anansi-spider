package buffer

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestBatcherFlushesOnMaxBatchSizeAndTicker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var batches [][]int

		b := New(Config{
			MaxBatchSize:    3,
			FlushInterval:   200 * time.Millisecond,
			MaxFlushWorkers: 2,
		}, func(_ context.Context, batch []int) {
			mu.Lock()
			batches = append(batches, batch)
			mu.Unlock()
		})
		b.Start(context.Background())

		// Submit 3 items -> immediate size-based flush.
		for i := range 3 {
			if err := b.Submit(context.Background(), i); err != nil {
				t.Fatalf("Submit(%d): %v", i, err)
			}
		}
		synctest.Wait()

		mu.Lock()
		if len(batches) != 1 || len(batches[0]) != 3 {
			mu.Unlock()
			t.Fatalf("expected 1 batch of 3 after size threshold, got %v", batches)
		}
		mu.Unlock()

		// Submit 2 items -> waits for FlushInterval ticker.
		for i := 3; i < 5; i++ {
			if err := b.Submit(context.Background(), i); err != nil {
				t.Fatalf("Submit(%d): %v", i, err)
			}
		}
		synctest.Wait()
		mu.Lock()
		if len(batches) != 1 {
			mu.Unlock()
			t.Fatalf("flushed early before ticker: %v", batches)
		}
		mu.Unlock()

		time.Sleep(200 * time.Millisecond)
		synctest.Wait()

		mu.Lock()
		if len(batches) != 2 || len(batches[1]) != 2 {
			mu.Unlock()
			t.Fatalf("expected second ticker batch of 2, got %v", batches)
		}
		mu.Unlock()

		if err := b.Drain(context.Background()); err != nil {
			t.Fatalf("Drain failed: %v", err)
		}

		// Submit after Drain returns ErrClosed.
		if err := b.Submit(context.Background(), 99); !errors.Is(err, ErrClosed) {
			t.Fatalf("Submit after Drain = %v, want ErrClosed", err)
		}
	})
}

func TestBatcherFlushPoolNoHeadOfLineBlocking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slowStarted := make(chan struct{})
		releaseSlow := make(chan struct{})
		fastDone := make(chan struct{})

		b := New(Config{
			MaxBatchSize:    1,
			FlushInterval:   time.Second,
			MaxFlushWorkers: 2,
		}, func(_ context.Context, batch []int) {
			if batch[0] == 1 {
				close(slowStarted)
				<-releaseSlow
				return
			}
			if batch[0] == 2 {
				close(fastDone)
			}
		})
		b.Start(context.Background())

		if err := b.Submit(context.Background(), 1); err != nil {
			t.Fatalf("Submit(1): %v", err)
		}
		<-slowStarted

		// Batch 2 must complete even while batch 1 is blocked in another FlushPool worker.
		if err := b.Submit(context.Background(), 2); err != nil {
			t.Fatalf("Submit(2): %v", err)
		}
		<-fastDone

		close(releaseSlow)
		if err := b.Drain(context.Background()); err != nil {
			t.Fatalf("Drain failed: %v", err)
		}
	})
}

func TestBatcherTwoPhaseDrainWithoutCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fetchCtx, cancelFetch := context.WithCancel(context.Background())

		var flushed atomic.Int32
		var sawCanceled atomic.Bool

		b := New(Config{
			MaxBatchSize:    10,
			FlushInterval:   10 * time.Second,
			MaxFlushWorkers: 2,
		}, func(ctx context.Context, batch []int) {
			// Simulate slow durable pipeline write during Phase 2 drain.
			time.Sleep(100 * time.Millisecond)
			if ctx.Err() != nil {
				sawCanceled.Store(true)
			}
			flushed.Add(int32(len(batch)))
		})
		b.Start(fetchCtx)

		for i := range 5 {
			if err := b.Submit(context.Background(), i); err != nil {
				t.Fatalf("Submit(%d): %v", i, err)
			}
		}

		// Phase 1: cancel base/fetch context.
		cancelFetch()

		// Phase 2: drain with a fresh timeout context derived via WithoutCancel.
		drainCtx, cancelDrain := context.WithTimeout(context.WithoutCancel(fetchCtx), time.Second)
		defer cancelDrain()

		if err := b.Drain(drainCtx); err != nil {
			t.Fatalf("Drain failed: %v", err)
		}
		if flushed.Load() != 5 {
			t.Fatalf("flushed = %d, want 5", flushed.Load())
		}
		if sawCanceled.Load() {
			t.Fatal("flush worker saw canceled context despite WithoutCancel drain")
		}
	})
}

func TestBatcherDrainTimeoutCancelsInFlightWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var workerSawCancel atomic.Bool
		started := make(chan struct{})

		b := New(Config{
			MaxBatchSize:    1,
			FlushInterval:   time.Second,
			MaxFlushWorkers: 1,
		}, func(ctx context.Context, _ []int) {
			close(started)
			<-ctx.Done()
			workerSawCancel.Store(true)
		})
		b.Start(context.Background())

		if err := b.Submit(context.Background(), 1); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		<-started

		drainCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		err := b.Drain(drainCtx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Drain err = %v, want DeadlineExceeded", err)
		}
		if !workerSawCancel.Load() {
			t.Fatal("expected stuck FlushPool worker to observe drainCtx cancellation")
		}
	})
}

func TestBatcherDrainUnblocksBackpressuredSubmitNoDeadlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		workerStarted := make(chan struct{})
		var workerCanceled atomic.Bool

		b := New(Config{
			MaxBatchSize:    1,
			FlushInterval:   time.Second,
			ChannelSize:     1,
			MaxFlushWorkers: 1,
		}, func(ctx context.Context, _ []int) {
			select {
			case <-workerStarted:
			default:
				close(workerStarted)
			}
			<-ctx.Done()
			workerCanceled.Store(true)
		})
		b.Start(context.Background())

		// Item 1 enters the sole FlushPool worker and blocks.
		if err := b.Submit(context.Background(), 1); err != nil {
			t.Fatalf("Submit(1): %v", err)
		}
		<-workerStarted

		// Fill flushCh (size 1), runLoop's blocked dispatch, and inputCh (size 1)
		// so the next Submit blocks under backpressure.
		for _, v := range []int{2, 3, 4} {
			if err := b.Submit(context.Background(), v); err != nil {
				t.Fatalf("Submit(%d): %v", v, err)
			}
			synctest.Wait()
		}

		blockedErrCh := make(chan error, 1)
		go func() {
			// Intentionally pass context.Background() to prove Drain itself
			// wakes a blocked Submit without RWMutex deadlock.
			blockedErrCh <- b.Submit(context.Background(), 5)
		}()
		synctest.Wait()

		// Verify Submit(5) is actually blocked before Drain is called.
		select {
		case err := <-blockedErrCh:
			t.Fatalf("Submit(5) returned early (%v), expected it to block under backpressure", err)
		default:
		}

		drainCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		drainErr := b.Drain(drainCtx)
		if !errors.Is(drainErr, context.DeadlineExceeded) {
			t.Fatalf("Drain err = %v, want DeadlineExceeded", drainErr)
		}
		if subErr := <-blockedErrCh; !errors.Is(subErr, ErrClosed) {
			t.Fatalf("blocked Submit err = %v, want ErrClosed", subErr)
		}
		if !workerCanceled.Load() {
			t.Fatal("expected stuck FlushPool worker to be canceled when drainCtx expired")
		}
	})
}

func TestBatcherFlushWithoutClosingAllowsReentrantSubmit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var seen []int

		b := New(Config{
			MaxBatchSize:    1,
			FlushInterval:   10 * time.Second,
			ChannelSize:     1,
			MaxFlushWorkers: 1,
		}, func(_ context.Context, batch []int) {
			mu.Lock()
			seen = append(seen, batch...)
			mu.Unlock()
		})
		b.Start(context.Background())

		if err := b.Submit(context.Background(), 10); err != nil {
			t.Fatalf("Submit(10): %v", err)
		}
		if err := b.Flush(context.Background()); err != nil {
			t.Fatalf("Flush wave 1: %v", err)
		}
		if b.Pending() != 0 {
			t.Fatalf("Pending after wave 1 Flush = %d, want 0", b.Pending())
		}

		// Input channel remains open after Flush so re-entrant hooks can submit wave 2.
		if err := b.Submit(context.Background(), 20); err != nil {
			t.Fatalf("Submit(20) after Flush: %v", err)
		}
		if err := b.Flush(context.Background()); err != nil {
			t.Fatalf("Flush wave 2: %v", err)
		}
		if err := b.Drain(context.Background()); err != nil {
			t.Fatalf("Drain: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(seen) != 2 || seen[0] != 10 || seen[1] != 20 {
			t.Fatalf("seen = %v, want [10 20]", seen)
		}
	})
}

func BenchmarkBatcherSubmitAndFlush(b *testing.B) {
	batcher := New(Config{
		MaxBatchSize:    100,
		FlushInterval:   time.Second,
		ChannelSize:     1024,
		MaxFlushWorkers: 4,
	}, func(_ context.Context, _ []int) {})
	batcher.Start(context.Background())

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := batcher.Submit(ctx, i); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if err := batcher.Drain(ctx); err != nil {
		b.Fatal(err)
	}
}
