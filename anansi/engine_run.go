package anansi

import (
	"container/list"
	"context"
	"errors"
	"sync"

	"github.com/ShellMonster/anansi-spider/internal/barrier"
	"github.com/ShellMonster/anansi-spider/internal/buffer"
)

// Run executes spider until all work completes (or until ctx is canceled /
// Stop is called), adhering strictly to all 6 System Invariants.
func (e *Engine) Run(ctx context.Context, spider Spider) error {
	if ctx == nil {
		ctx = context.Background()
	}
	e.closeMu.Lock()
	closed := e.closed
	e.closeMu.Unlock()
	if closed {
		return ErrEngineClosed
	}
	if e.initErr != nil {
		return e.initErr
	}
	if spider == nil {
		spider = e.cfg.spider
	}
	if spider == nil {
		return errors.New("anansi: spider must not be nil")
	}
	if e.cfg.frontier == nil {
		return errors.New("anansi: frontier must be configured via WithFrontier")
	}
	if e.cfg.downloader == nil && e.cfg.renderDownloader == nil {
		return errors.New("anansi: downloader must be configured via WithDownloader")
	}

	if e.ownedHTTPDownloader != nil {
		defer e.ownedHTTPDownloader.closeIdleConnections()
	}

	cfg := e.cfg
	filter := cfg.filter
	proxyPool := cfg.proxyPool
	if cfg.debugEnabled {
		cfg.concurrency = 1
		filter = nil
		proxyPool = nil
		if !cfg.debug.SaveToDB {
			cfg.pipelines = []Pipeline{NewConsolePipeline(cfg.logger)}
		}
	}

	var planner *EgressPlanner
	if cfg.egressPlanner != nil && !cfg.debugEnabled {
		planner = cfg.egressPlanner
	} else if cfg.policyProvider != nil || cfg.rateLimiter != nil || proxyPool != nil {
		var plannerOpts []EgressPlannerOption
		if proxyPool != nil {
			plannerOpts = append(plannerOpts, WithPlannerProxyPool(proxyPool))
		}
		if cfg.proxyCandidates > 0 {
			plannerOpts = append(plannerOpts, WithChoiceK(cfg.proxyCandidates))
		}
		if cfg.dnsResolver != nil {
			plannerOpts = append(plannerOpts, WithDNSResolver(cfg.dnsResolver))
		}
		if cfg.leaseTTL > 0 {
			plannerOpts = append(plannerOpts, WithPlannerSlotTTL(cfg.leaseTTL))
		}
		if cfg.throttleCooldownSet {
			plannerOpts = append(plannerOpts, WithPlannerProxySaturatedRetry(cfg.throttleCooldown))
		}
		planner = NewEgressPlanner(cfg.policyProvider, cfg.rateLimiter, plannerOpts...)
	}

	router := NewRouter()
	spider.Register(router)

	// Phase 1 context: stops seeding, popping, and new downloads on cancel.
	// Wire stopCancel BEFORE LifecycleHooks.OnStart so a concurrent Engine.Stop()
	// during OnStart is never lost.
	fetchCtx, cancelFetch := context.WithCancel(ctx)
	defer cancelFetch()

	e.stopMu.Lock()
	e.stopped.Store(false)
	e.stopCancel = cancelFetch
	e.stopMu.Unlock()
	defer func() {
		e.stopMu.Lock()
		e.stopCancel = nil
		e.stopMu.Unlock()
	}()

	if lh, ok := spider.(LifecycleHooks); ok {
		if err := callLifecycleSafe(cfg.logger, "LifecycleHooks.OnStart", lh.OnStart, fetchCtx); err != nil {
			return err
		}
	}

	var downloadFn DownloadFunc
	if cfg.downloader != nil {
		downloadFn = Chain(cfg.downloader.Download, cfg.middlewares...)
	}
	var renderDownloadFn DownloadFunc
	if cfg.renderDownloader != nil {
		renderDownloadFn = Chain(cfg.renderDownloader.Download, cfg.middlewares...)
	} else {
		renderDownloadFn = downloadFn
	}
	if downloadFn == nil {
		downloadFn = renderDownloadFn
	}
	if cfg.sessionPool != nil {
		if ev, ok := cfg.downloader.(SessionEvictor); ok {
			cfg.sessionPool.RegisterEvictor(ev)
		}
		if ev, ok := cfg.renderDownloader.(SessionEvictor); ok {
			cfg.sessionPool.RegisterEvictor(ev)
		}
	}

	// Phase 2 base context: survives Phase 1 cancellation; bounded by
	// ShutdownTimeout during Phase 2 drain (Invariant 6).
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()

	var customMetrics Metrics
	if cfg.metrics != nil && cfg.metrics != e.stats {
		customMetrics = cfg.metrics
	}

	run := &engineRun{
		engine:           e,
		cfg:              cfg,
		spider:           spider,
		router:           router,
		filter:           filter,
		proxyPool:        proxyPool,
		accountPool:      cfg.accountPool,
		sessionPool:      cfg.sessionPool,
		planner:          planner,
		stats:            e.stats,
		metrics:          e.metrics,
		customMetrics:    customMetrics,
		downloadFn:       downloadFn,
		renderDownloadFn: renderDownloadFn,
		pending:          barrier.NewPendingWork(),
		barrierWg:        new(sync.WaitGroup),
		debugCap:         int64(cfg.debug.MaxRequests),
		fetchStop:        cancelFetch,
		workDone:         make(chan struct{}),
		settlingFPs:      newSettlingFPSet(),
		activeLeases:     make(map[string]Lease),
		throttleDefers:   make(map[string]*throttleDeferEntry),
		throttleLRU:      list.New(),
	}
	run.workCtxVal = doneChContext{done: run.workDone, err: &run.workErr}

	var workCloseOnce sync.Once
	cancelWorkAll := func(cause error) {
		if cause == nil {
			cause = context.Canceled
		}
		run.workErr.CompareAndSwap(nil, &cause)
		workCloseOnce.Do(func() {
			close(run.workDone)
		})
		cancelWork()
	}
	defer cancelWorkAll(context.Canceled)

	restoredSeedDone, cpRestoreErr := run.restoreCheckpoint(fetchCtx)
	if cpRestoreErr != nil {
		return cpRestoreErr
	}

	// Account for any pre-populated work already present in the Frontier before
	// starting workers in local (non-keepAlive) mode.
	if !cfg.keepAlive {
		if stats, err := cfg.frontier.Stats(fetchCtx); err == nil {
			if preexisting := stats.Ready + stats.InFlight; preexisting > 0 {
				run.pending.Add(preexisting)
			}
		}
	}

	run.itemBuf = buffer.New(buffer.Config{
		MaxBatchSize:    cfg.itemBatchSize,
		FlushInterval:   cfg.itemFlushInterval,
		MaxFlushWorkers: cfg.flushWorkers,
	}, run.flushItems)

	run.reqBuf = buffer.New(buffer.Config{
		MaxBatchSize:    cfg.requestBatchSize,
		FlushInterval:   cfg.requestFlushInterval,
		MaxFlushWorkers: cfg.flushWorkers,
	}, run.flushRequests)

	run.itemBuf.Start(workCtx)
	run.reqBuf.Start(workCtx)

	// Start background lease-heartbeat goroutine calling ExtendBatch every LeaseTTL/3.
	hbStopCh := make(chan struct{})
	hbWg := new(sync.WaitGroup)
	hbWg.Go(func() {
		run.heartbeatLoop(workCtx, hbStopCh)
	})

	// Local zero-delay completion watcher, budget timer, and periodic checkpoints.
	watchWg := new(sync.WaitGroup)
	run.startLocalCompletionWatcher(fetchCtx, watchWg, cancelFetch)
	run.startBudgetTimer(fetchCtx, watchWg)
	run.startCheckpointLoop(fetchCtx, watchWg)

	// Start pull-based seed goroutine unless a restored checkpoint already completed seeding.
	var seedErrMu sync.Mutex
	var seedErr error
	seedWg := new(sync.WaitGroup)
	if restoredSeedDone {
		run.pending.MarkSeedDone()
	} else {
		seedWg.Go(func() {
			defer run.pending.MarkSeedDone()
			if err := run.seedLoop(fetchCtx); err != nil && fetchCtx.Err() == nil {
				seedErrMu.Lock()
				seedErr = err
				seedErrMu.Unlock()
				cancelFetch()
			}
		})
	}

	// Start optional background HealthMonitor during Phase 1.
	hmWg := new(sync.WaitGroup)
	if cfg.healthMonitor {
		hmCfg := cfg.healthMonitorCfg
		if hmCfg.Spider == "" {
			hmCfg.Spider = spider.Name()
		}
		hm := NewHealthMonitor(hmCfg, e.stats, cfg.frontier, cfg.notifier)
		hm.metrics = e.metrics
		hm.setPausedFunc(e.Paused)
		e.registerHealthMonitor(hm)
		defer e.unregisterHealthMonitor(hm)
		hmWg.Go(func() {
			hm.Run(fetchCtx)
		})
	}

	// Start bounded worker pool.
	workerWg := new(sync.WaitGroup)
	for range cfg.concurrency {
		workerWg.Go(func() {
			run.workerLoop(fetchCtx, workCtx)
		})
	}

	// Wait for Phase 1 termination signal (ctx cancel, Stop(), seed error,
	// debug cap, or local PendingWork reaching zero).
	<-fetchCtx.Done()

	// Phase 2 Graceful Shutdown (Invariant 6):
	// Start ShutdownTimeout IMMEDIATELY when Phase 1 stops so slow/hung
	// handlers, Scope.Fetch calls, backpressured submits, hooks, and buffer
	// flushes are strictly bounded by ShutdownTimeout.
	drainCtx, cancelDrain := context.WithTimeout(context.WithoutCancel(ctx), cfg.shutdownTimeout)
	defer cancelDrain()

	stopAfter := context.AfterFunc(drainCtx, func() {
		run.shutdownCanceling.Store(true)
		cancelWorkAll(drainCtx.Err())
		run.itemBuf.Cancel()
		run.reqBuf.Cancel()
	})
	defer stopAfter()

	// Wait for Phase 1 goroutines to exit (bounded by drainCtx -> cancelWorkAll).
	workerWg.Wait()
	seedWg.Wait()
	watchWg.Wait()
	hmWg.Wait()

	// Drain buffered items, child requests, and re-entrant AfterItems /
	// AfterRequests hooks iteratively before closing buffer inputs so hooks
	// can still emit into either buffer during Phase 2 drain.
	for drainCtx.Err() == nil {
		if err := run.waitHooks(drainCtx); err != nil {
			break
		}
		itemPending := run.itemBuf.Pending()
		reqPending := run.reqBuf.Pending()
		if itemPending == 0 && reqPending == 0 && run.activeHookCount() == 0 {
			break
		}

		flushWg := new(sync.WaitGroup)
		if itemPending > 0 {
			flushWg.Go(func() {
				_ = run.itemBuf.Flush(drainCtx)
			})
		}
		if reqPending > 0 {
			flushWg.Go(func() {
				_ = run.reqBuf.Flush(drainCtx)
			})
		}
		flushWg.Wait()
	}

	var itemDrainErr, reqDrainErr error
	drainWg := new(sync.WaitGroup)
	drainWg.Go(func() {
		itemDrainErr = run.itemBuf.Drain(drainCtx)
	})
	drainWg.Go(func() {
		reqDrainErr = run.reqBuf.Drain(drainCtx)
	})
	drainWg.Wait()

	// Wait for any remaining hook goroutines (if drainCtx expired early,
	// workDone/workCtx are already canceled so hooks exit promptly).
	_ = run.waitHooks(context.Background())

	// Wait for all CommitBarrier onCommit/onFail callbacks to finish.
	barrierDone := make(chan struct{})
	go func() {
		run.barrierWg.Wait()
		close(barrierDone)
	}()
	select {
	case <-barrierDone:
	case <-drainCtx.Done():
		run.shutdownCanceling.Store(true)
		cancelWorkAll(drainCtx.Err())
		<-barrierDone
	}

	// Stop heartbeat goroutine after all barriers/acks have settled.
	close(hbStopCh)
	hbWg.Wait()

	// Defer any still-registered active leases cleanly using a fresh short
	// cleanup context so network-backed Frontiers still receive NackDefer even
	// after drainCtx has expired (Invariants 3 & 6).
	if stranded := run.takeAllActiveLeases(); len(stranded) > 0 {
		decisions := make([]NackDecision, len(stranded))
		for i, l := range stranded {
			decisions[i] = NackDecision{
				Lease:  l,
				Action: NackDefer,
				Reason: "shutdown drain",
			}
		}
		cleanupCtx, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), shutdownCleanupTimeout)
		_ = cfg.frontier.NackBatch(cleanupCtx, decisions)
		cancelCleanup()
	}

	cpSaveErr := run.saveCheckpointOnShutdown()

	var endErr error
	if lh, ok := spider.(LifecycleHooks); ok {
		endCtx, cancelEnd := context.WithTimeout(context.WithoutCancel(ctx), cfg.shutdownTimeout)
		endErr = callLifecycleSafe(cfg.logger, "LifecycleHooks.OnEnd", lh.OnEnd, endCtx)
		cancelEnd()
	}
	if endErr == nil {
		endErr = cpSaveErr
	}

	seedErrMu.Lock()
	sErr := seedErr
	seedErrMu.Unlock()
	if sErr != nil {
		return sErr
	}
	if itemDrainErr != nil {
		return itemDrainErr
	}
	if reqDrainErr != nil {
		return reqDrainErr
	}
	if drainCtx.Err() != nil {
		return drainCtx.Err()
	}
	if ctx.Err() != nil && !e.stopped.Load() {
		return ctx.Err()
	}
	return endErr
}
