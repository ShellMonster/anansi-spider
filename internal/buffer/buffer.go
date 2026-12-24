package buffer

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultMaxBatchSize    = 100
	defaultFlushInterval   = 500 * time.Millisecond
	defaultMaxFlushWorkers = 4
)

// ErrClosed is returned by Submit after Drain has started.
var ErrClosed = errors.New("buffer: batcher closed")

// Config configures a generic Batcher and its bounded concurrent FlushPool.
type Config struct {
	MaxBatchSize    int
	FlushInterval   time.Duration
	ChannelSize     int
	MaxFlushWorkers int
}

// FlushFunc processes a single flushed batch of items inside a FlushPool worker.
type FlushFunc[T any] func(ctx context.Context, batch []T)

// Batcher accumulates submitted items from a bounded channel and flushes them
// when MaxBatchSize is reached or FlushInterval ticks. Full batches are
// dispatched to a bounded concurrent FlushPool (MaxFlushWorkers) so slow
// downstream pipelines do not head-of-line block the batcher or deadlock
// AfterItems/AfterRequests callbacks.
//
// Batcher never stores a context.Context (ADR-05).
type Batcher[T any] struct {
	cfg     Config
	flushFn FlushFunc[T]

	inputCh     chan T
	batchInCh   chan []T
	flushCh     chan []T
	flushNowCh  chan struct{}
	flushSyncCh chan chan struct{}
	closingCh   chan struct{}
	doneCh      chan struct{}

	mu         sync.Mutex
	started    bool
	cancelWork context.CancelFunc

	submitMu    sync.RWMutex
	inputClosed bool

	closed     atomic.Bool
	closeOnce  sync.Once
	pending    atomic.Int64
	dispatched atomic.Int64

	idleMu sync.Mutex
	idleCh chan struct{}

	wg *sync.WaitGroup
}

// New creates a Batcher with cfg defaults applied. Call Start before Submit.
func New[T any](cfg Config, flushFn FlushFunc[T]) *Batcher[T] {
	if cfg.MaxBatchSize <= 0 {
		cfg.MaxBatchSize = defaultMaxBatchSize
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = defaultFlushInterval
	}
	if cfg.MaxFlushWorkers <= 0 {
		cfg.MaxFlushWorkers = defaultMaxFlushWorkers
	}
	if cfg.ChannelSize <= 0 {
		cfg.ChannelSize = max(cfg.MaxBatchSize*2, 256)
	}
	if flushFn == nil {
		flushFn = func(context.Context, []T) {}
	}

	batchChSize := max(cfg.ChannelSize/4, 32)
	return &Batcher[T]{
		cfg:         cfg,
		flushFn:     flushFn,
		inputCh:     make(chan T, cfg.ChannelSize),
		batchInCh:   make(chan []T, batchChSize),
		flushCh:     make(chan []T, cfg.MaxFlushWorkers),
		flushNowCh:  make(chan struct{}, 1),
		flushSyncCh: make(chan chan struct{}),
		closingCh:   make(chan struct{}),
		doneCh:      make(chan struct{}),
		wg:          new(sync.WaitGroup),
	}
}

// Start launches the batcher loop and MaxFlushWorkers FlushPool goroutines.
// Worker contexts are derived via context.WithoutCancel(baseCtx) so Phase 1
// fetch cancellation never aborts in-flight pipeline flushes; Drain bounds
// their remaining lifetime via drainCtx (Invariant 6).
func (b *Batcher[T]) Start(baseCtx context.Context) {
	b.mu.Lock()
	if b.started || b.closed.Load() {
		b.mu.Unlock()
		return
	}
	b.started = true
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(baseCtx))
	b.cancelWork = cancelWork
	b.mu.Unlock()

	flushWg := new(sync.WaitGroup)
	for range b.cfg.MaxFlushWorkers {
		flushWg.Go(func() {
			for batch := range b.flushCh {
				b.flushFn(workCtx, batch)
				b.pending.Add(-int64(len(batch)))
				if b.dispatched.Add(-1) == 0 {
					b.notifyIdle()
				}
			}
		})
	}

	b.wg.Go(func() {
		defer func() {
			close(b.flushCh)
			flushWg.Wait()
			cancelWork()
			close(b.doneCh)
		}()
		b.runLoop()
	})
}

func (b *Batcher[T]) notifyIdle() {
	b.idleMu.Lock()
	if b.dispatched.Load() == 0 && b.idleCh != nil {
		close(b.idleCh)
		b.idleCh = nil
	}
	b.idleMu.Unlock()
}

func (b *Batcher[T]) runLoop() {
	ticker := time.NewTicker(b.cfg.FlushInterval)
	defer ticker.Stop()

	buf := make([]T, 0, b.cfg.MaxBatchSize)

	dispatch := func() {
		if len(buf) == 0 {
			return
		}
		batch := buf
		buf = make([]T, 0, b.cfg.MaxBatchSize)
		b.dispatched.Add(1)
		b.flushCh <- batch
	}

	appendChunk := func(chunk []T) {
		if len(chunk) == 0 {
			return
		}
		if len(buf) == 0 && len(chunk) >= b.cfg.MaxBatchSize {
			for len(chunk) >= b.cfg.MaxBatchSize {
				b.dispatched.Add(1)
				b.flushCh <- chunk[:b.cfg.MaxBatchSize:b.cfg.MaxBatchSize]
				chunk = chunk[b.cfg.MaxBatchSize:]
			}
		}
		for len(chunk) > 0 {
			space := b.cfg.MaxBatchSize - len(buf)
			if space <= 0 {
				dispatch()
				space = b.cfg.MaxBatchSize
			}
			take := min(space, len(chunk))
			buf = append(buf, chunk[:take]...)
			chunk = chunk[take:]
			if len(buf) >= b.cfg.MaxBatchSize {
				dispatch()
			}
		}
	}

	inCh := b.inputCh
	batchCh := b.batchInCh

	drainReady := func() bool {
		for {
			if inCh == nil && batchCh == nil {
				dispatch()
				return true
			}
			select {
			case item, ok := <-inCh:
				if !ok {
					inCh = nil
					continue
				}
				buf = append(buf, item)
				if len(buf) >= b.cfg.MaxBatchSize {
					dispatch()
				}
			case chunk, ok := <-batchCh:
				if !ok {
					batchCh = nil
					continue
				}
				appendChunk(chunk)
			default:
				return false
			}
		}
	}

	for {
		if inCh == nil && batchCh == nil {
			dispatch()
			return
		}
		select {
		case item, ok := <-inCh:
			if !ok {
				inCh = nil
				continue
			}
			buf = append(buf, item)
			if len(buf) >= b.cfg.MaxBatchSize {
				dispatch()
			}
		case chunk, ok := <-batchCh:
			if !ok {
				batchCh = nil
				continue
			}
			appendChunk(chunk)
		case <-ticker.C:
			dispatch()
		case <-b.flushNowCh:
			if drainReady() {
				return
			}
			dispatch()
		case ack := <-b.flushSyncCh:
			closed := drainReady()
			dispatch()
			close(ack)
			if closed {
				return
			}
		}
	}
}
