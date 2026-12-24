package barrier

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

var errCommitFailed = errors.New("barrier: commit failed")

// CommitBarrier coordinates M:N delayed acknowledgement for a single Frontier
// Lease (ADR-06). It begins with a reference count of 1 representing the
// handler execution itself. Callers MUST invoke Add before enqueuing child
// request batches or item batches, and Done or Fail when each unit settles.
//
// CommitBarrier never stores a context.Context (ADR-05); the settling caller
// passes a drain-safe ctx into Done or Fail, which is forwarded to onCommit or
// onFail exactly once when the reference count reaches zero.
type CommitBarrier struct {
	remaining atomic.Int64
	failed    atomic.Bool
	settled   atomic.Bool

	mu       sync.Mutex
	firstErr error

	onCommit func(context.Context)
	onFail   func(context.Context, error)
}

// NewCommitBarrier creates a CommitBarrier initialized with reference count 1.
func NewCommitBarrier(onCommit func(context.Context), onFail func(context.Context, error)) *CommitBarrier {
	b := &CommitBarrier{
		onCommit: onCommit,
		onFail:   onFail,
	}
	b.remaining.Store(1)
	return b
}

// Add increments the barrier's reference count by n. It panics if n is negative
// or if the barrier has already settled.
func (b *CommitBarrier) Add(n int) {
	if n == 0 {
		return
	}
	if n < 0 {
		panic("barrier: CommitBarrier.Add called with negative delta")
	}
	if b.remaining.Add(int64(n)) <= int64(n) {
		panic("barrier: CommitBarrier.Add called after completion")
	}
}

// Done decrements the barrier's reference count by 1. When the count reaches 0,
// onCommit or onFail is invoked exactly once using ctx.
func (b *CommitBarrier) Done(ctx context.Context) {
	rem := b.remaining.Add(-1)
	if rem < 0 {
		panic("barrier: CommitBarrier.Done called more times than Add")
	}
	if rem > 0 {
		return
	}
	if !b.settled.CompareAndSwap(false, true) {
		return
	}
	if b.failed.Load() {
		b.mu.Lock()
		err := b.firstErr
		b.mu.Unlock()
		if b.onFail != nil {
			b.onFail(ctx, err)
		}
		return
	}
	if b.onCommit != nil {
		b.onCommit(ctx)
	}
}

// Fail marks the barrier as failed (first error wins) and decrements the
// reference count by 1. When the count reaches 0, onFail is invoked exactly
// once with the first recorded error.
func (b *CommitBarrier) Fail(ctx context.Context, err error) {
	if err == nil {
		err = errCommitFailed
	}
	if !b.failed.Load() {
		b.mu.Lock()
		if !b.failed.Load() {
			b.firstErr = err
			b.failed.Store(true)
		}
		b.mu.Unlock()
	}
	b.Done(ctx)
}

// Failed reports whether Fail has been called on this barrier.
func (b *CommitBarrier) Failed() bool {
	return b.failed.Load()
}

// Err returns the first failure recorded on this barrier, or nil if none.
func (b *CommitBarrier) Err() error {
	if !b.failed.Load() {
		return nil
	}
	b.mu.Lock()
	err := b.firstErr
	b.mu.Unlock()
	return err
}

// PendingWork tracks active work items across seeds and child requests for
// race-free, zero-delay local completion detection.
//
// Callers MUST call Add(n) BEFORE pushing child work to the Frontier and call
// Done() ONLY after a parent lease reaches a terminal state (Ack, Drop, or
// DeadLetter). ZeroCh is closed once MarkSeedDone has been called AND the count
// reaches 0.
type PendingWork struct {
	count     atomic.Int64
	seedDone  atomic.Bool
	zeroCh    chan struct{}
	closeOnce sync.Once
}

// NewPendingWork creates a new PendingWork counter starting at 0.
func NewPendingWork() *PendingWork {
	return &PendingWork{
		zeroCh: make(chan struct{}),
	}
}

// Add increments the pending work count by n. Panics if n < 0.
func (p *PendingWork) Add(n int64) {
	if n == 0 {
		return
	}
	if n < 0 {
		panic("barrier: PendingWork.Add called with negative delta")
	}
	p.count.Add(n)
}

// Done decrements the pending work count by 1 and closes ZeroCh if MarkSeedDone
// has been called and the count reaches 0.
func (p *PendingWork) Done() {
	p.DoneN(1)
}

// TryDone atomically decrements the pending work count by 1 if it is greater
// than 0, closing ZeroCh if MarkSeedDone has been called and the count
// reaches 0. It returns false if the count was already 0.
func (p *PendingWork) TryDone() bool {
	for {
		cur := p.count.Load()
		if cur <= 0 {
			return false
		}
		if p.count.CompareAndSwap(cur, cur-1) {
			if cur-1 == 0 && p.seedDone.Load() {
				p.closeOnce.Do(func() {
					close(p.zeroCh)
				})
			}
			return true
		}
	}
}

// DoneN decrements the pending work count by n and closes ZeroCh if
// MarkSeedDone has been called and the count reaches 0.
func (p *PendingWork) DoneN(n int64) {
	if n == 0 {
		return
	}
	if n < 0 {
		panic("barrier: PendingWork.DoneN called with negative delta")
	}
	rem := p.count.Add(-n)
	if rem < 0 {
		panic("barrier: PendingWork count went negative")
	}
	if rem == 0 && p.seedDone.Load() {
		p.closeOnce.Do(func() {
			close(p.zeroCh)
		})
	}
}

// MarkSeedDone marks that no further root seeds will be produced. If the
// pending count is already 0, ZeroCh is closed immediately.
func (p *PendingWork) MarkSeedDone() {
	p.seedDone.Store(true)
	if p.count.Load() == 0 {
		p.closeOnce.Do(func() {
			close(p.zeroCh)
		})
	}
}

// Count returns the current number of pending work units.
func (p *PendingWork) Count() int64 {
	return p.count.Load()
}

// SeedDone reports whether MarkSeedDone has been called.
func (p *PendingWork) SeedDone() bool {
	return p.seedDone.Load()
}

// ZeroCh returns a channel closed once MarkSeedDone has been called and all
// pending work has completed.
func (p *PendingWork) ZeroCh() <-chan struct{} {
	return p.zeroCh
}
