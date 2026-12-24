package anansi

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"time"
	"weak"
)

// Pause suspends Frontier lease popping across all Engine workers while
// allowing in-flight downloads, parses, item flushes, and acks to finish
// cleanly. Calling Pause multiple times is idempotent.
func (e *Engine) Pause() {
	if e == nil {
		return
	}
	e.pauseMu.Lock()
	if !e.paused {
		e.paused = true
		e.pauseCh = make(chan struct{})
	}
	e.pauseMu.Unlock()
}

// Resume wakes all paused Engine workers so Frontier lease popping continues.
// Calling Resume when not paused is a no-op.
func (e *Engine) Resume() {
	if e == nil {
		return
	}
	resumed := false
	e.pauseMu.Lock()
	if e.paused {
		e.paused = false
		resumed = true
		if e.pauseCh != nil {
			close(e.pauseCh)
			e.pauseCh = nil
		}
	}
	e.pauseMu.Unlock()
	if resumed {
		e.resetHealthMonitors()
	}
}

// Paused reports whether the Engine is currently paused.
func (e *Engine) Paused() bool {
	if e == nil {
		return false
	}
	e.pauseMu.Lock()
	p := e.paused
	e.pauseMu.Unlock()
	return p
}

// waitIfPaused blocks while the Engine is paused, returning true once resumed
// or false if ctx is canceled before resume.
func (e *Engine) waitIfPaused(ctx context.Context) bool {
	for {
		if ctx.Err() != nil {
			return false
		}
		if e == nil {
			return true
		}
		e.pauseMu.Lock()
		paused := e.paused
		ch := e.pauseCh
		e.pauseMu.Unlock()
		if !paused || ch == nil {
			return true
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return false
		}
	}
}

func (e *Engine) isClosed() bool {
	if e == nil {
		return true
	}
	e.closeMu.Lock()
	c := e.closed
	e.closeMu.Unlock()
	return c
}

type engineHealthLinks struct {
	runHM    *HealthMonitor
	attached []weak.Pointer[HealthMonitor]
}

var (
	engineHealthMu       sync.Mutex
	engineHealthRegistry = make(map[weak.Pointer[Engine]]*engineHealthLinks)
)

func getOrCreateEngineHealthLinksLocked(e *Engine) *engineHealthLinks {
	wp := weak.Make(e)
	links, ok := engineHealthRegistry[wp]
	if !ok {
		links = &engineHealthLinks{}
		engineHealthRegistry[wp] = links
		runtime.AddCleanup(e, cleanupEngineHealthLinks, wp)
	}
	return links
}

func cleanupEngineHealthLinks(wp weak.Pointer[Engine]) {
	engineHealthMu.Lock()
	delete(engineHealthRegistry, wp)
	engineHealthMu.Unlock()
}

func (e *Engine) registerHealthMonitor(hm *HealthMonitor) {
	if e == nil || hm == nil {
		return
	}
	engineHealthMu.Lock()
	links := getOrCreateEngineHealthLinksLocked(e)
	links.runHM = hm
	engineHealthMu.Unlock()
}

func (e *Engine) unregisterHealthMonitor(hm *HealthMonitor) {
	if e == nil || hm == nil {
		return
	}
	wp := weak.Make(e)
	engineHealthMu.Lock()
	if links, ok := engineHealthRegistry[wp]; ok {
		if links.runHM == hm {
			links.runHM = nil
		}
		if links.runHM == nil && len(links.attached) == 0 {
			delete(engineHealthRegistry, wp)
		}
	}
	engineHealthMu.Unlock()
}

func (e *Engine) attachHealthMonitorWeak(hm *HealthMonitor) {
	if e == nil || hm == nil {
		return
	}
	hmWP := weak.Make(hm)
	engineHealthMu.Lock()
	links := getOrCreateEngineHealthLinksLocked(e)
	n := 0
	already := false
	for _, existing := range links.attached {
		if existing.Value() == nil {
			continue
		}
		if existing == hmWP {
			already = true
		}
		links.attached[n] = existing
		n++
	}
	links.attached = links.attached[:n]
	if !already {
		links.attached = append(links.attached, hmWP)
	}
	engineHealthMu.Unlock()
}

func (e *Engine) activeHealthMonitor() *HealthMonitor {
	if e == nil {
		return nil
	}
	wp := weak.Make(e)
	engineHealthMu.Lock()
	var hm *HealthMonitor
	if links, ok := engineHealthRegistry[wp]; ok {
		hm = links.runHM
	}
	engineHealthMu.Unlock()
	return hm
}

func (e *Engine) resetHealthMonitors() {
	if e == nil {
		return
	}
	wp := weak.Make(e)
	var targets []*HealthMonitor
	engineHealthMu.Lock()
	if links, ok := engineHealthRegistry[wp]; ok {
		if links.runHM != nil {
			targets = append(targets, links.runHM)
		}
		n := 0
		for _, hmWP := range links.attached {
			if hm := hmWP.Value(); hm != nil {
				if hm != links.runHM {
					targets = append(targets, hm)
				}
				links.attached[n] = hmWP
				n++
			}
		}
		links.attached = links.attached[:n]
	}
	engineHealthMu.Unlock()

	for _, hm := range targets {
		hm.resetStagnation()
	}
}

func (r *engineRun) startLocalCompletionWatcher(fetchCtx context.Context, wg *sync.WaitGroup, cancelFetch context.CancelFunc) {
	if r.cfg.keepAlive {
		return
	}
	wg.Go(func() {
		select {
		case <-r.pending.ZeroCh():
			if !r.engine.waitIfPaused(fetchCtx) {
				return
			}
			cancelFetch()
		case <-fetchCtx.Done():
		}
	})
}

// DepthMetaKey stores the crawl depth of a Request in Request.RawMeta.
// Seed requests default to depth 0; Engine automatically propagates
// parentDepth + 1 onto child requests emitted via Scope.EmitRequest unless the
// caller explicitly set DepthMetaKey on the child request.
var DepthMetaKey = NewMetaKey[int]("_anansi_depth")

// RequestDepth returns the non-negative crawl depth recorded on req via
// DepthMetaKey, returning 0 when unset, negative, or req is nil.
func RequestDepth(req *Request) int {
	if req == nil {
		return 0
	}
	d, ok := req.Meta(DepthMetaKey)
	if !ok || d < 0 {
		return 0
	}
	return d
}

// CrawlBudget bounds a production Engine.Run execution at full concurrency.
// The moment any configured positive threshold is reached, Engine triggers
// Phase 1 graceful shutdown (Engine.Stop / cancelFetch) so workers stop
// popping and downloading new URLs while in-flight parses, item flushes, and
// acks drain cleanly under ShutdownTimeout (Invariant 6), leaving unpopped
// URLs intact in Frontier and untouched in Filter for seamless resume.
type CrawlBudget struct {
	// MaxRequests caps the total number of downloaded requests (<= 0 = unlimited).
	MaxRequests int64

	// MaxItems caps the total number of emitted items (<= 0 = unlimited).
	MaxItems int64

	// MaxDuration caps the Phase 1 wall-clock crawl duration (<= 0 = unlimited).
	MaxDuration time.Duration
}

// WithMaxDepth caps the maximum crawl depth permitted by Engine. A value <= 0
// disables the limit (default). When maxDepth > 0, child requests and seeds
// whose depth exceeds maxDepth are rejected at the emit/seed boundary BEFORE
// Frontier.PushBatch so excess-depth URLs never enter Frontier or Filter.
func WithMaxDepth(maxDepth int) Option {
	return func(c *engineConfig) {
		if maxDepth <= 0 {
			c.maxDepth = 0
			return
		}
		c.maxDepth = maxDepth
	}
}

// WithDepthPriority adjusts each emitted child request's Priority by
// childDepth * delta when non-zero.
//
// Because Anansi's Frontier schedules lower Request.Priority values first, a
// positive delta (e.g. +1) yields breadth-first (BFS) scheduling (shallower
// pages run earlier) while a negative delta (e.g. -1) yields depth-first (DFS)
// scheduling (deeper pages run earlier).
func WithDepthPriority(delta int) Option {
	return func(c *engineConfig) {
		c.depthPriority = delta
	}
}

// WithCrawlBudget configures a production-safe Phase-1 stop budget
// (MaxRequests, MaxItems, MaxDuration) that operates at full concurrency and
// preserves unpopped Frontier URLs and Filter state per Invariant 6.
func WithCrawlBudget(budget CrawlBudget) Option {
	return func(c *engineConfig) {
		c.crawlBudget = budget
	}
}

func (r *engineRun) exceedsMaxDepth(req *Request) bool {
	return r.cfg.maxDepth > 0 && RequestDepth(req) > r.cfg.maxDepth
}

func (r *engineRun) triggerBudgetStop() {
	if r.engine != nil {
		r.engine.Stop()
		return
	}
	if r.fetchStop != nil {
		r.fetchStop()
	}
}

func (r *engineRun) startBudgetTimer(fetchCtx context.Context, wg *sync.WaitGroup) {
	if r.cfg.crawlBudget.MaxDuration <= 0 {
		return
	}
	d := r.cfg.crawlBudget.MaxDuration
	wg.Go(func() {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-timer.C:
			r.triggerBudgetStop()
		case <-fetchCtx.Done():
		}
	})
}

func (r *engineRun) tryClaimRequestBudget() (claimed bool, done bool) {
	maxReqs := r.cfg.crawlBudget.MaxRequests
	if maxReqs <= 0 {
		return true, false
	}
	if r.budgetCompleted.Load() >= maxReqs {
		r.triggerBudgetStop()
		return false, true
	}
	for {
		cur := r.budgetClaimed.Load()
		if cur >= maxReqs {
			return false, false
		}
		if r.budgetClaimed.CompareAndSwap(cur, cur+1) {
			return true, false
		}
	}
}

func (r *engineRun) releaseRequestBudgetClaim() {
	if r.cfg.crawlBudget.MaxRequests > 0 {
		r.budgetClaimed.Add(-1)
	}
}

func (r *engineRun) markRequestBudgetDownloaded() {
	maxReqs := r.cfg.crawlBudget.MaxRequests
	if maxReqs <= 0 {
		return
	}
	if r.budgetCompleted.Add(1) >= maxReqs {
		r.triggerBudgetStop()
	}
}

func (r *engineRun) recordBudgetItems(n int64) {
	maxItems := r.cfg.crawlBudget.MaxItems
	if maxItems <= 0 || n <= 0 {
		return
	}
	if r.budgetItems.Add(n) >= maxItems {
		r.triggerBudgetStop()
	}
}

// isLocalDeferralError reports whether a download error is a local non-network
// deferral (e.g. BreakerMiddleware host cooldown or egress saturation) that
// never contacted the network and therefore must release its MaxRequests claim
// instead of counting toward CrawlBudget.MaxRequests.
func isLocalDeferralError(err error) bool {
	if err == nil {
		return false
	}
	var satErr *EgressSaturatedError
	return errors.Is(err, ErrHostCoolingDown) || errors.As(err, &satErr)
}
