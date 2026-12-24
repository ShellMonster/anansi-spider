package anansi

import (
	"container/list"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/internal/barrier"
	"github.com/ShellMonster/anansi-spider/internal/buffer"
)

// Engine is the Data Plane crawl runtime executing Spider specs against
// pluggable SPI backends (Frontier, RateLimiter, PolicyProvider, ProxyPool,
// Downloader, Pipeline, Filter, DeadLetterSink, EventListener).
//
// Engine never stores a context.Context in its struct (ADR-05).
type Engine struct {
	cfg engineConfig

	stats   *RuntimeStats
	metrics Metrics

	ownedClosers        []io.Closer
	ownedHTTPDownloader *HTTPDownloader
	initErr             error

	closeMu sync.Mutex
	closed  bool

	stopMu     sync.Mutex
	stopCancel context.CancelFunc
	stopped    atomic.Bool

	pauseMu sync.Mutex
	paused  bool
	pauseCh chan struct{}
}

// NewEngine constructs an Engine configured with opts, wiring zero-config
// in-memory defaults (MemoryFrontier, HTTPDownloader, BuildItemBatch via
// internal/schema, MemoryDeadLetterSink, ConsolePipeline, and EgressPlanner
// when rate-limiting or proxies are configured) for any component not
// explicitly provided.
func NewEngine(opts ...Option) *Engine {
	cfg := defaultEngineConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	e := &Engine{cfg: cfg}

	if rs, ok := e.cfg.metrics.(*RuntimeStats); ok && rs != nil {
		e.stats = rs
		e.metrics = rs
	} else {
		e.stats = NewRuntimeStats()
		e.metrics = newMultiMetrics(e.stats, e.cfg.metrics)
	}

	if len(e.cfg.rateLimitRules) > 0 {
		if e.cfg.policyProvider == nil {
			reg := NewPolicyRegistry()
			applyPolicyRules(reg, e.cfg.rateLimitRules)
			e.cfg.policyProvider = reg
		} else if reg, ok := e.cfg.policyProvider.(*PolicyRegistry); ok {
			applyPolicyRules(reg, e.cfg.rateLimitRules)
		}
	}

	if e.cfg.policyProvider != nil && e.cfg.rateLimiter == nil {
		rl := NewMemoryRateLimiter(WithLimiterMaxInlineWait(e.cfg.maxInlineWait))
		e.cfg.rateLimiter = rl
		e.ownedClosers = append(e.ownedClosers, rl)
	}

	if e.cfg.frontier == nil {
		var fOpts []MemoryFrontierOption
		if e.cfg.policyProvider != nil {
			fOpts = append(fOpts, WithFrontierPolicy(e.cfg.policyProvider))
		}
		f := NewMemoryFrontier(fOpts...)
		e.cfg.frontier = f
		e.ownedClosers = append(e.ownedClosers, f)
	}

	if e.cfg.downloader == nil && e.cfg.renderDownloader == nil {
		dl := NewHTTPDownloader()
		e.cfg.downloader = dl
		e.ownedHTTPDownloader = dl
		e.ownedClosers = append(e.ownedClosers, dl)
	}

	if e.cfg.deadLetterSink == nil {
		dlq := NewMemoryDeadLetterSink(defaultDeadLetterMaxSize)
		e.cfg.deadLetterSink = dlq
		e.ownedClosers = append(e.ownedClosers, dlq)
	}

	if e.cfg.filter == nil {
		if e.cfg.memoryDedup {
			flt := NewMemorySetFilter()
			e.cfg.filter = flt
			e.ownedClosers = append(e.ownedClosers, flt)
		} else if e.cfg.memoryBloomCfg != nil {
			bf, err := NewMemoryBloomFilter(
				e.cfg.memoryBloomCfg.expectedItems,
				e.cfg.memoryBloomCfg.fpRate,
				e.cfg.memoryBloomCfg.opts...,
			)
			if err != nil {
				e.initErr = err
			} else {
				e.cfg.filter = bf
				e.ownedClosers = append(e.ownedClosers, bf)
			}
		}
	}

	if len(e.cfg.pipelines) == 0 {
		e.cfg.pipelines = []Pipeline{NewConsolePipeline(e.cfg.logger)}
	}

	return e
}

// Err returns any deferred initialization error recorded by NewEngine (for
// example, invalid WithMemoryBloomDedup parameters), or nil if initialization
// succeeded.
func (e *Engine) Err() error {
	if e == nil {
		return nil
	}
	return e.initErr
}

// Start runs the Spider bound to the Engine (for example via NewAirSpider).
func (e *Engine) Start(ctx context.Context) error {
	return e.Run(ctx, nil)
}

// Frontier returns the Engine's configured or default Frontier.
func (e *Engine) Frontier() Frontier {
	return e.cfg.frontier
}

// DeadLetterSink returns the Engine's configured or default DeadLetterSink.
func (e *Engine) DeadLetterSink() DeadLetterSink {
	return e.cfg.deadLetterSink
}

// Stats returns a point-in-time snapshot of the Engine's atomic RuntimeStats.
func (e *Engine) Stats() StatsSnapshot {
	if e == nil || e.stats == nil {
		return StatsSnapshot{StatusCodes: make(map[int]int64)}
	}
	return e.stats.Snapshot()
}

// RuntimeStats returns the Engine's underlying lock-free RuntimeStats collector.
func (e *Engine) RuntimeStats() *RuntimeStats {
	if e == nil {
		return nil
	}
	return e.stats
}

// Close releases all Engine-owned default components (such as default
// HTTPDownloader, MemoryFrontier, MemoryRateLimiter, MemoryDeadLetterSink, and
// owned in-memory Filters). User-supplied components are never closed by
// Engine.Close. Calling Close multiple times is safe.
func (e *Engine) Close() error {
	e.closeMu.Lock()
	if e.closed {
		e.closeMu.Unlock()
		return nil
	}
	e.closed = true
	closers := e.ownedClosers
	e.ownedClosers = nil
	e.closeMu.Unlock()

	var errs []error
	for i := len(closers) - 1; i >= 0; i-- {
		if closers[i] != nil {
			if err := closers[i].Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// Stop initiates Phase 1 graceful shutdown on an active Run call, stopping new
// fetches while allowing in-flight parses, flushes, and acks to drain within
// ShutdownTimeout (Invariant 6).
func (e *Engine) Stop() {
	e.stopped.Store(true)
	e.stopMu.Lock()
	cancel := e.stopCancel
	e.stopMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

const (
	shutdownCleanupTimeout         = 5 * time.Second
	defaultMaxThrottleDeferEntries = 8192
)

type throttleDeferEntry struct {
	leaseID  string
	count    int
	lastSeen time.Time
	elem     *list.Element
}

// doneChContext is a lightweight context.Context view over a signal channel
// and atomic error pointer so Engine structs never store a context.Context
// (ADR-05) while still propagating shutdown cancellation into Scope emits and
// async hook goroutines.
type doneChContext struct {
	done <-chan struct{}
	err  *atomic.Pointer[error]
}

func (c *doneChContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *doneChContext) Done() <-chan struct{}       { return c.done }
func (c *doneChContext) Value(any) any               { return nil }
func (c *doneChContext) Err() error {
	select {
	case <-c.done:
		if c.err != nil {
			if p := c.err.Load(); p != nil && *p != nil {
				return *p
			}
		}
		return context.Canceled
	default:
		return nil
	}
}

// engineRun holds per-Run ephemeral state without storing any context.Context.
type engineRun struct {
	engine           *Engine
	cfg              engineConfig
	spider           Spider
	router           *Router
	filter           Filter
	proxyPool        ProxyPool
	accountPool      AccountPool
	sessionPool      *SessionPool
	planner          *EgressPlanner
	stats            *RuntimeStats
	metrics          Metrics
	customMetrics    Metrics
	downloadFn       DownloadFunc
	renderDownloadFn DownloadFunc

	pending        *barrier.PendingWork
	itemBuf        *buffer.Batcher[itemEntry]
	reqBuf         *buffer.Batcher[reqEntry]
	barrierWg      *sync.WaitGroup
	activeBarriers atomic.Int64
	lostLeaseSeen  atomic.Bool
	dispatched      atomic.Int64
	processed       atomic.Int64
	budgetClaimed   atomic.Int64
	budgetCompleted atomic.Int64
	budgetItems     atomic.Int64
	debugCap        int64
	fetchStop       context.CancelFunc
	seedCompleted   atomic.Bool

	workDone          chan struct{}
	workErr           atomic.Pointer[error]
	workCtxVal        doneChContext
	shutdownCanceling atomic.Bool
	settlingFPs       *settlingFPSet

	hookMu     sync.Mutex
	hookCount  int64
	hookIdleCh chan struct{}

	leaseMu      sync.Mutex
	activeLeases map[string]Lease

	throttleMu     sync.Mutex
	throttleDefers map[string]*throttleDeferEntry
	throttleLRU    *list.List
}

func (r *engineRun) workContext() context.Context {
	return &r.workCtxVal
}

func (r *engineRun) beginHook() {
	r.hookMu.Lock()
	r.hookCount++
	r.hookMu.Unlock()
}

func (r *engineRun) endHook() {
	r.hookMu.Lock()
	r.hookCount--
	if r.hookCount == 0 && r.hookIdleCh != nil {
		close(r.hookIdleCh)
		r.hookIdleCh = nil
	}
	r.hookMu.Unlock()
}

func (r *engineRun) activeHookCount() int64 {
	r.hookMu.Lock()
	n := r.hookCount
	r.hookMu.Unlock()
	return n
}

func (r *engineRun) waitHooks(ctx context.Context) error {
	for {
		r.hookMu.Lock()
		if r.hookCount == 0 {
			r.hookMu.Unlock()
			return nil
		}
		ch := r.hookIdleCh
		if ch == nil {
			ch = make(chan struct{})
			r.hookIdleCh = ch
		}
		r.hookMu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (r *engineRun) isShutdownInterrupted(ctx context.Context, err error) bool {
	if errors.Is(err, buffer.ErrClosed) {
		return true
	}
	if r.shutdownCanceling.Load() {
		return true
	}
	if ctx != nil && ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return true
	}
	return false
}
