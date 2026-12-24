package anansi

import (
	"context"
	"sync"

	"github.com/ShellMonster/anansi-spider/internal/barrier"
	"github.com/ShellMonster/anansi-spider/internal/buffer"
)

type itemEntry struct {
	op         WriteOp
	item       any
	updateCols []string
	group      *scopeGroup
}

type reqEntry struct {
	req   *Request
	group *scopeGroup
}

// scopeGroup coordinates all buffered emissions and After* hooks for one
// category (items or requests) under a Lease's CommitBarrier. It maintains the
// invariant that holdingCB == true iff this group currently holds +1 ref on cb,
// dynamically re-acquiring a ref if re-entrant After* hooks emit additional
// items or requests (same-group or cross-group) before releasing cb.
type scopeGroup struct {
	mu           sync.Mutex
	pending      int64
	runningHooks int64
	holdingCB    bool
	failed       bool
	abortHooks   bool
	firstErr     error
	hooks        []func(context.Context) error
	cb           *barrier.CommitBarrier
	run          *engineRun
}

func newScopeGroup(run *engineRun, cb *barrier.CommitBarrier) *scopeGroup {
	cb.Add(1)
	return &scopeGroup{
		pending:   1, // handler execution itself
		holdingCB: true,
		cb:        cb,
		run:       run,
	}
}

func (g *scopeGroup) addPending() {
	g.addPendingN(1)
}

func (g *scopeGroup) addPendingN(delta int64) {
	if delta <= 0 {
		return
	}
	g.mu.Lock()
	g.pending += delta
	if !g.holdingCB {
		g.cb.Add(1)
		g.holdingCB = true
	}
	g.mu.Unlock()
}

func (g *scopeGroup) addHook(fn func(context.Context) error) {
	if fn == nil {
		return
	}
	g.mu.Lock()
	if g.failed || g.abortHooks {
		g.mu.Unlock()
		return
	}
	g.hooks = append(g.hooks, fn)
	if g.pending == 0 && g.runningHooks == 0 {
		if !g.holdingCB {
			g.cb.Add(1)
			g.holdingCB = true
		}
		hooks := g.hooks
		g.hooks = nil
		g.runningHooks++
		g.mu.Unlock()
		g.launchHooks(hooks)
		return
	}
	g.mu.Unlock()
}

func (g *scopeGroup) markAbortHooks() {
	g.mu.Lock()
	g.abortHooks = true
	g.hooks = nil
	g.mu.Unlock()
}

func (g *scopeGroup) settleOne(ctx context.Context, err error) {
	g.settleN(ctx, 1, err)
}

func (g *scopeGroup) settleN(ctx context.Context, delta int64, err error) {
	if delta <= 0 {
		return
	}
	g.mu.Lock()
	if err != nil && !g.failed {
		g.firstErr = err
		g.failed = true
	}

	g.pending -= delta
	if g.pending < 0 {
		g.mu.Unlock()
		panic("anansi: scopeGroup settled more times than pending")
	}
	if g.pending > 0 || g.runningHooks > 0 {
		g.mu.Unlock()
		return
	}

	if g.failed {
		first := g.firstErr
		release := g.holdingCB
		g.holdingCB = false
		g.hooks = nil
		g.mu.Unlock()
		if release {
			g.cb.Fail(ctx, first)
		}
		return
	}

	if !g.abortHooks && len(g.hooks) > 0 {
		hooks := g.hooks
		g.hooks = nil
		g.runningHooks++
		g.mu.Unlock()
		g.launchHooks(hooks)
		return
	}

	release := g.holdingCB
	g.holdingCB = false
	g.mu.Unlock()
	if release {
		g.cb.Done(ctx)
	}
}

func (g *scopeGroup) launchHooks(hooks []func(context.Context) error) {
	// Register active hook synchronously BEFORE returning to the FlushPool
	// worker so Phase 2 drain always observes spawned hooks before Flush exits.
	g.run.beginHook()
	go func() {
		defer g.run.endHook()

		hookCtx := g.run.workContext()
		var hookErr error
		for _, fn := range hooks {
			if err := callHookSafe(g.run.cfg.logger, fn, hookCtx); err != nil {
				hookErr = err
				break
			}
		}

		for {
			g.mu.Lock()
			if hookErr != nil && !g.failed {
				g.firstErr = hookErr
				g.failed = true
			}
			if !g.failed && !g.abortHooks && g.pending == 0 && len(g.hooks) > 0 {
				nextHooks := g.hooks
				g.hooks = nil
				g.mu.Unlock()
				for _, fn := range nextHooks {
					if err := callHookSafe(g.run.cfg.logger, fn, hookCtx); err != nil {
						hookErr = err
						break
					}
				}
				continue
			}

			g.runningHooks--
			if g.pending > 0 || g.runningHooks > 0 {
				g.mu.Unlock()
				return
			}

			if g.failed {
				first := g.firstErr
				release := g.holdingCB
				g.holdingCB = false
				g.hooks = nil
				g.mu.Unlock()
				if release {
					g.cb.Fail(hookCtx, first)
				}
				return
			}

			release := g.holdingCB
			g.holdingCB = false
			g.mu.Unlock()
			if release {
				g.cb.Done(hookCtx)
			}
			return
		}
	}()
}

type engineScopeSink struct {
	run         *engineRun
	parentDepth int
	itemGroup   *scopeGroup
	reqGroup    *scopeGroup

	mu            sync.Mutex
	handlerDone   bool
	localReqs     []reqEntry
	localReqLimit int
}

func newEngineScopeSink(run *engineRun, parentDepth int, itemGroup, reqGroup *scopeGroup) *engineScopeSink {
	limit := max(run.cfg.requestBatchSize, 1)
	return &engineScopeSink{
		run:           run,
		parentDepth:   parentDepth,
		itemGroup:     itemGroup,
		reqGroup:      reqGroup,
		localReqLimit: limit,
	}
}

func prepareChildRequest(req *Request, parentDepth, maxDepth, depthPriority int) (*Request, bool) {
	childDepth, explicitDepth := req.Meta(DepthMetaKey)
	if !explicitDepth {
		childDepth = parentDepth + 1
	} else if childDepth < 0 {
		childDepth = 0
	}
	if maxDepth > 0 && childDepth > maxDepth {
		return nil, false
	}

	cp := req.CloneForAttempt()
	if !explicitDepth {
		_ = cp.SetMeta(DepthMetaKey, childDepth)
	}
	if depthPriority != 0 && childDepth > 0 {
		cp.Priority += childDepth * depthPriority
	}
	// Strip parent Control-Plane tracking metadata from handler-emitted child
	// requests so child completions never double-settle the parent SeedTask (F-05).
	cp.RootTaskID = ""
	if cp.RawMeta != nil {
		delete(cp.RawMeta, taskFanoutMetaKey.Name())
		delete(cp.RawMeta, batchVersionMetaKey.Name())
		delete(cp.RawMeta, accountProxyIDMetaKey.Name())
		delete(cp.RawMeta, sessionProxyIDMetaKey.Name())
	}
	return cp, true
}

func (s *engineScopeSink) EmitRequest(req *Request) error {
	ctx := s.run.workContext()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.run.reqBuf.Closed() {
		return buffer.ErrClosed
	}

	cp, ok := prepareChildRequest(req, s.parentDepth, s.run.cfg.maxDepth, s.run.cfg.depthPriority)
	if !ok {
		return nil
	}

	s.mu.Lock()
	if !s.handlerDone {
		if s.localReqs == nil {
			s.localReqs = make([]reqEntry, 0, min(s.localReqLimit, 16))
		}
		s.localReqs = append(s.localReqs, reqEntry{
			req:   cp,
			group: s.reqGroup,
		})
		if len(s.localReqs) < s.localReqLimit {
			s.mu.Unlock()
			return nil
		}
		chunk := s.localReqs
		s.localReqs = nil
		s.mu.Unlock()
		return s.submitReqChunk(ctx, chunk)
	}
	s.mu.Unlock()

	s.reqGroup.addPending()
	if err := s.run.reqBuf.Submit(ctx, reqEntry{
		req:   cp,
		group: s.reqGroup,
	}); err != nil {
		s.reqGroup.settleOne(ctx, err)
		return err
	}
	return nil
}

func (s *engineScopeSink) submitReqChunk(ctx context.Context, chunk []reqEntry) error {
	if len(chunk) == 0 {
		return nil
	}
	n := int64(len(chunk))
	s.reqGroup.addPendingN(n)
	if err := s.run.reqBuf.SubmitBatch(ctx, chunk); err != nil {
		s.reqGroup.settleN(ctx, n, err)
		return err
	}
	return nil
}

func (s *engineScopeSink) finishHandler(ctx context.Context) error {
	s.mu.Lock()
	s.handlerDone = true
	chunk := s.localReqs
	s.localReqs = nil
	s.mu.Unlock()
	return s.submitReqChunk(ctx, chunk)
}

func (s *engineScopeSink) discardLocalReqs() {
	s.mu.Lock()
	s.handlerDone = true
	s.localReqs = nil
	s.mu.Unlock()
}

func (s *engineScopeSink) EmitItem(op WriteOp, item any, updateCols []string) error {
	ctx := s.run.workContext()
	s.itemGroup.addPending()
	var colsCopy []string
	if len(updateCols) > 0 {
		colsCopy = make([]string, len(updateCols))
		copy(colsCopy, updateCols)
	}
	if err := s.run.itemBuf.Submit(ctx, itemEntry{
		op:         op,
		item:       item,
		updateCols: colsCopy,
		group:      s.itemGroup,
	}); err != nil {
		s.itemGroup.settleOne(ctx, err)
		return err
	}
	s.run.recordBudgetItems(1)
	return nil
}

func (s *engineScopeSink) Fetch(ctx context.Context, req *Request) (*Response, error) {
	return s.run.execSubFetch(ctx, req)
}

func (s *engineScopeSink) AfterItems(fn func(context.Context) error) {
	s.itemGroup.addHook(fn)
}

func (s *engineScopeSink) AfterRequests(fn func(context.Context) error) {
	s.reqGroup.addHook(fn)
}
