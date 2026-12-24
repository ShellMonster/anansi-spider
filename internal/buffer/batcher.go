package buffer

import "context"

// Submit enqueues item for batched flushing. It blocks under backpressure if
// the input channel is full, respecting both ctx cancellation and Drain
// closure without deadlocking against Drain.
func (b *Batcher[T]) Submit(ctx context.Context, item T) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.closed.Load() {
		return ErrClosed
	}

	b.submitMu.RLock()
	if b.closed.Load() {
		b.submitMu.RUnlock()
		return ErrClosed
	}
	b.pending.Add(1)
	select {
	case <-b.closingCh:
		b.pending.Add(-1)
		b.submitMu.RUnlock()
		return ErrClosed
	case <-ctx.Done():
		b.pending.Add(-1)
		b.submitMu.RUnlock()
		return ctx.Err()
	case b.inputCh <- item:
		b.submitMu.RUnlock()
		return nil
	}
}

// SubmitBatch enqueues a non-empty slice of items in a single channel send,
// reducing hchan lock contention when callers emit many items per handler (H2).
// Callers must not mutate items after passing it to SubmitBatch.
func (b *Batcher[T]) SubmitBatch(ctx context.Context, items []T) error {
	if len(items) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.closed.Load() {
		return ErrClosed
	}

	b.submitMu.RLock()
	if b.closed.Load() {
		b.submitMu.RUnlock()
		return ErrClosed
	}
	n := int64(len(items))
	b.pending.Add(n)
	select {
	case <-b.closingCh:
		b.pending.Add(-n)
		b.submitMu.RUnlock()
		return ErrClosed
	case <-ctx.Done():
		b.pending.Add(-n)
		b.submitMu.RUnlock()
		return ctx.Err()
	case b.batchInCh <- items:
		b.submitMu.RUnlock()
		return nil
	}
}

// Closed reports whether Drain has been initiated on the batcher.
func (b *Batcher[T]) Closed() bool {
	return b.closed.Load()
}

// Pending returns the number of accepted items that have not yet finished
// executing in FlushPool.
func (b *Batcher[T]) Pending() int64 {
	return b.pending.Load()
}

// Cancel immediately cancels the context passed to in-flight FlushPool workers
// without closing the input channel.
func (b *Batcher[T]) Cancel() {
	b.mu.Lock()
	cancelWork := b.cancelWork
	b.mu.Unlock()
	if cancelWork != nil {
		cancelWork()
	}
}

// TriggerFlush requests an immediate asynchronous flush of any currently
// buffered items without waiting for FlushInterval.
func (b *Batcher[T]) TriggerFlush() {
	select {
	case b.flushNowCh <- struct{}{}:
	default:
	}
}

// Flush synchronously dispatches all items currently buffered in inputCh or
// the batcher loop and waits for all dispatched FlushPool batches to complete
// (or for ctx to be canceled) without closing inputCh.
func (b *Batcher[T]) Flush(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	b.mu.Lock()
	started := b.started
	b.mu.Unlock()
	if !started {
		return nil
	}

	ack := make(chan struct{})
	select {
	case b.flushSyncCh <- ack:
	case <-b.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}

	select {
	case <-ack:
	case <-b.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}

	for {
		if b.dispatched.Load() == 0 {
			return nil
		}
		b.idleMu.Lock()
		if b.dispatched.Load() == 0 {
			b.idleMu.Unlock()
			return nil
		}
		ch := b.idleCh
		if ch == nil {
			ch = make(chan struct{})
			b.idleCh = ch
		}
		b.idleMu.Unlock()

		select {
		case <-ch:
		case <-b.doneCh:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Drain closes the input channel, flushes all remaining buffered items through
// the FlushPool, and waits for all flush workers to complete or for drainCtx to
// expire. If drainCtx expires first, in-flight FlushPool worker contexts are
// canceled immediately and drainCtx.Err() is returned.
func (b *Batcher[T]) Drain(drainCtx context.Context) error {
	if drainCtx == nil {
		drainCtx = context.Background()
	}

	b.mu.Lock()
	started := b.started
	cancelWork := b.cancelWork
	b.mu.Unlock()

	// Wire drainCtx -> cancelWork BEFORE closing or acquiring submitMu so stuck
	// FlushPool workers and blocked Submit callers always unblock on timeout.
	if cancelWork != nil {
		stopCancel := context.AfterFunc(drainCtx, cancelWork)
		defer stopCancel()
	}

	// Wake any Submit callers currently blocked on b.inputCh <- item.
	b.closeOnce.Do(func() {
		b.closed.Store(true)
		close(b.closingCh)
	})

	// Wait for all active Submit/SubmitBatch calls to exit their select (now
	// guaranteed non-blocking because closingCh is closed), then safely close
	// both input channels.
	b.submitMu.Lock()
	if !b.inputClosed {
		b.inputClosed = true
		close(b.inputCh)
		close(b.batchInCh)
	}
	b.submitMu.Unlock()

	if !started {
		return nil
	}

	select {
	case <-b.doneCh:
		b.wg.Wait()
		return nil
	case <-drainCtx.Done():
		if cancelWork != nil {
			cancelWork()
		}
		<-b.doneCh
		b.wg.Wait()
		return drainCtx.Err()
	}
}
