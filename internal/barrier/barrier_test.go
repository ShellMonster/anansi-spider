package barrier

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func TestCommitBarrierSuccessDelayedUntilAllSettled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var committed atomic.Int32
		var failed atomic.Int32

		cb := NewCommitBarrier(
			func(context.Context) { committed.Add(1) },
			func(context.Context, error) { failed.Add(1) },
		)

		// Handler adds 3 async units (e.g., 2 item tables + 1 child req batch).
		cb.Add(3)

		// Handler finishes its own ref.
		cb.Done(context.Background())
		if committed.Load() != 0 {
			t.Fatal("barrier committed before async units finished")
		}

		// Settle first two units concurrently.
		var wg sync.WaitGroup
		wg.Go(func() { cb.Done(context.Background()) })
		wg.Go(func() { cb.Done(context.Background()) })
		wg.Wait()

		if committed.Load() != 0 {
			t.Fatal("barrier committed with 1 unit still pending")
		}

		// Settle final unit.
		cb.Done(context.Background())
		if committed.Load() != 1 || failed.Load() != 0 {
			t.Fatalf("committed=%d failed=%d, want 1 and 0", committed.Load(), failed.Load())
		}
		if cb.Failed() || cb.Err() != nil {
			t.Fatalf("expected non-failed barrier, got failed=%v err=%v", cb.Failed(), cb.Err())
		}
	})
}

func TestCommitBarrierFirstErrorWinsAndRunsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errFirst := errors.New("table A failed")
		errSecond := errors.New("table B failed")

		var committed atomic.Int32
		var failed atomic.Int32
		var gotErr error

		cb := NewCommitBarrier(
			func(context.Context) { committed.Add(1) },
			func(_ context.Context, err error) {
				failed.Add(1)
				gotErr = err
			},
		)

		cb.Add(3)
		// Handler succeeds.
		cb.Done(context.Background())
		// First failure recorded.
		cb.Fail(context.Background(), errFirst)
		if failed.Load() != 0 {
			t.Fatal("onFail invoked before all units settled")
		}
		// Second failure does not overwrite first.
		cb.Fail(context.Background(), errSecond)
		if failed.Load() != 0 {
			t.Fatal("onFail invoked with 1 unit still pending")
		}
		// Final unit succeeds, triggering onFail with errFirst.
		cb.Done(context.Background())

		if committed.Load() != 0 || failed.Load() != 1 {
			t.Fatalf("committed=%d failed=%d, want 0 and 1", committed.Load(), failed.Load())
		}
		if !errors.Is(gotErr, errFirst) {
			t.Fatalf("onFail got %v, want %v", gotErr, errFirst)
		}
		if !cb.Failed() || !errors.Is(cb.Err(), errFirst) {
			t.Fatalf("barrier Err() = %v, want %v", cb.Err(), errFirst)
		}
	})
}

func TestCommitBarrierConcurrentFailRaceFree(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const workers = 16
		var onFailCalls atomic.Int32
		var onCommitCalls atomic.Int32

		cb := NewCommitBarrier(
			func(context.Context) { onCommitCalls.Add(1) },
			func(_ context.Context, err error) {
				if err == nil {
					t.Errorf("expected non-nil error in onFail")
				}
				onFailCalls.Add(1)
			},
		)

		cb.Add(workers)
		var wg sync.WaitGroup
		for i := range workers {
			wg.Go(func() {
				if i%2 == 0 {
					cb.Fail(context.Background(), errors.New("boom"))
				} else {
					cb.Done(context.Background())
				}
			})
		}
		wg.Wait()
		cb.Done(context.Background())

		if onCommitCalls.Load() != 0 || onFailCalls.Load() != 1 {
			t.Fatalf("onCommit=%d onFail=%d, want 0 and 1", onCommitCalls.Load(), onFailCalls.Load())
		}
	})
}

func TestPendingWorkZeroDelayCompletion(t *testing.T) {
	t.Run("seed done with zero work closes immediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pw := NewPendingWork()
			select {
			case <-pw.ZeroCh():
				t.Fatal("ZeroCh closed before MarkSeedDone")
			default:
			}
			pw.MarkSeedDone()
			select {
			case <-pw.ZeroCh():
			default:
				t.Fatal("ZeroCh not closed after MarkSeedDone with 0 count")
			}
		})
	})

	t.Run("parent adds child before done", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pw := NewPendingWork()
			pw.Add(1)
			pw.MarkSeedDone()

			select {
			case <-pw.ZeroCh():
				t.Fatal("ZeroCh closed while parent active")
			default:
			}

			// Parent spawns 2 children before finishing.
			pw.Add(2)
			pw.Done()
			if pw.Count() != 2 {
				t.Fatalf("count = %d, want 2", pw.Count())
			}

			var wg sync.WaitGroup
			wg.Go(func() { pw.Done() })
			wg.Go(func() { pw.Done() })
			wg.Wait()

			select {
			case <-pw.ZeroCh():
			default:
				t.Fatal("ZeroCh not closed after all children done")
			}
		})
	})

	t.Run("concurrent Done and MarkSeedDone never deadlocks", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			for range 100 {
				pw := NewPendingWork()
				pw.Add(1)
				var wg sync.WaitGroup
				wg.Go(func() { pw.Done() })
				wg.Go(func() { pw.MarkSeedDone() })
				wg.Wait()
				select {
				case <-pw.ZeroCh():
				default:
					t.Fatal("ZeroCh missed close under concurrent Done and MarkSeedDone")
				}
			}
		})
	})
}
