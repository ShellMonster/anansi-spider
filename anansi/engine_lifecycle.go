package anansi

import (
	"context"
	"fmt"
	"hash/maphash"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"
)

const settlingFPShards = 64

type settlingFPShard struct {
	mu     sync.RWMutex
	counts map[string]int
	_      [64]byte // prevent false sharing across CPU cache lines
}

// settlingFPSet tracks fingerprints currently transitioning from Frontier.AckBatch
// to Filter.AddBatch inside a single Engine process (H4). Entries are strictly
// ephemeral and ref-counted via defer so an AckBatch failure immediately removes
// them without writing to BloomFilter (preserving Invariant 4).
type settlingFPSet struct {
	seed   maphash.Seed
	shards [settlingFPShards]settlingFPShard
}

func newSettlingFPSet() *settlingFPSet {
	s := &settlingFPSet{
		seed: maphash.MakeSeed(),
	}
	for i := range s.shards {
		s.shards[i].counts = make(map[string]int)
	}
	return s
}

func (s *settlingFPSet) shardFor(fp string) *settlingFPShard {
	return &s.shards[maphash.String(s.seed, fp)&(settlingFPShards-1)]
}

func (s *settlingFPSet) inc(fp string) {
	if s == nil || fp == "" {
		return
	}
	sh := s.shardFor(fp)
	sh.mu.Lock()
	sh.counts[fp]++
	sh.mu.Unlock()
}

func (s *settlingFPSet) dec(fp string) {
	if s == nil || fp == "" {
		return
	}
	sh := s.shardFor(fp)
	sh.mu.Lock()
	if n := sh.counts[fp]; n <= 1 {
		delete(sh.counts, fp)
	} else {
		sh.counts[fp] = n - 1
	}
	sh.mu.Unlock()
}

func (s *settlingFPSet) has(fp string) bool {
	if s == nil || fp == "" {
		return false
	}
	sh := s.shardFor(fp)
	sh.mu.RLock()
	n := sh.counts[fp]
	sh.mu.RUnlock()
	return n > 0
}

func formatRecoveredPanic(logger *slog.Logger, where string, rec any) error {
	stack := string(debug.Stack())
	if logger != nil {
		logger.Error("anansi: recovered panic in user callback", "where", where, "panic", rec, "stack", stack)
	}
	return Fatal(fmt.Errorf("anansi: panic in %s: %v", where, rec))
}

func callHandlerSafe(logger *slog.Logger, handler HandlerFunc, ctx context.Context, scope *Scope, resp *Response) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = formatRecoveredPanic(logger, "handler", rec)
		}
	}()
	return handler(ctx, scope, resp)
}

func callHookSafe(logger *slog.Logger, fn func(context.Context) error, ctx context.Context) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = formatRecoveredPanic(logger, "hook", rec)
		}
	}()
	return fn(ctx)
}

func callModifyRequestSafe(logger *slog.Logger, rm RequestModifier, ctx context.Context, req *Request) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = formatRecoveredPanic(logger, "RequestModifier.ModifyRequest", rec)
		}
	}()
	return rm.ModifyRequest(ctx, req)
}

func callValidateSafe(logger *slog.Logger, v Validator, ctx context.Context, resp *Response) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = formatRecoveredPanic(logger, "Validator.Validate", rec)
		}
	}()
	return v.Validate(ctx, resp)
}

func callOnExceptionSafe(logger *slog.Logger, eh ExceptionHandler, ctx context.Context, req *Request, resp *Response, cause error) (newReq *Request, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			newReq = nil
			err = formatRecoveredPanic(logger, "ExceptionHandler.OnException", rec)
		}
	}()
	return eh.OnException(ctx, req, resp, cause)
}

func callOnFailedSafe(logger *slog.Logger, fh FailedHandler, ctx context.Context, req *Request, resp *Response, cause error) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = formatRecoveredPanic(logger, "FailedHandler.OnFailed", rec)
		}
	}()
	return fh.OnFailed(ctx, req, resp, cause)
}

func callDownloadSafe(logger *slog.Logger, fn DownloadFunc, ctx context.Context, attempt *Attempt) (resp *Response, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			resp = nil
			err = formatRecoveredPanic(logger, "Downloader/Middleware", rec)
		}
	}()
	return fn(ctx, attempt)
}

func callPipelineWriteSafe(logger *slog.Logger, p Pipeline, ctx context.Context, batch *ItemBatch) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = formatRecoveredPanic(logger, "Pipeline.WriteBatch", rec)
		}
	}()
	return p.WriteBatch(ctx, batch)
}

func callLifecycleSafe(logger *slog.Logger, where string, fn func(context.Context) error, ctx context.Context) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = formatRecoveredPanic(logger, where, rec)
		}
	}()
	return fn(ctx)
}

func (r *engineRun) deadLetterLease(ctx context.Context, lease Lease, resp *Response, cause error) {
	r.unregisterLease(lease)
	r.clearThrottleDefer(lease.ID)

	reason := "dead lettered"
	if cause != nil {
		reason = cause.Error()
	}

	dlCtx, cancel := settlementContext(ctx)
	defer cancel()

	// INVARIANT 2 (Fencing Token Enforcement, F-03): Verify lease ownership in
	// the Frontier BEFORE executing external OnFailed / DeadLetterSink / Control
	// Plane side effects or decrementing PendingWork. Abort on ANY error.
	if err := r.cfg.frontier.NackBatch(dlCtx, []NackDecision{{
		Lease:  lease,
		Action: NackDeadLetter,
		Reason: reason,
	}}); err != nil {
		r.cfg.logger.Warn("anansi: frontier nack dead-letter failed", "id", lease.ID, "err", err)
		r.lostLeaseSeen.Store(true)
		if r.debugCap > 0 {
			r.dispatched.Add(-1)
		}
		return
	}

	if fh, ok := r.spider.(FailedHandler); ok {
		if fErr := callOnFailedSafe(r.cfg.logger, fh, dlCtx, lease.Request, resp, cause); fErr != nil {
			r.cfg.logger.Warn("anansi: spider OnFailed hook error", "id", lease.ID, "err", fErr)
		}
	}

	if r.cfg.deadLetterSink != nil {
		rec := DeadLetterRecord{
			ID:         lease.ID,
			Spider:     r.spider.Name(),
			BucketKey:  lease.BucketKey,
			Request:    lease.Request,
			Reason:     reason,
			Failures:   lease.Failures + 1,
			Deliveries: lease.Deliveries,
			FailedAt:   time.Now(),
		}
		if err := r.cfg.deadLetterSink.WriteBatch(dlCtx, []DeadLetterRecord{rec}); err != nil {
			r.cfg.logger.Warn("anansi: dead letter write failed", "id", lease.ID, "err", err)
		}
	}

	r.recordCounterMetric(MetricDeadLettersTotal, 1)

	if r.cfg.eventListener != nil {
		var rootTaskID, reqID string
		var batchVersion int64
		var totalChildren int
		if lease.Request != nil {
			rootTaskID = lease.Request.RootTaskID
			reqID = lease.Request.ID
			batchVersion, _ = lease.Request.Meta(batchVersionMetaKey)
			totalChildren, _ = lease.Request.Meta(taskFanoutMetaKey)
		}
		_ = r.cfg.eventListener.OnTaskEvent(dlCtx, TaskEvent{
			Kind:          TaskDeadLettered,
			RootTaskID:    rootTaskID,
			RequestID:     reqID,
			BatchVersion:  batchVersion,
			TotalChildren: totalChildren,
			Err:           cause,
			OccurredAt:    time.Now(),
		})
	}

	r.finishTerminalWork()
}

func (r *engineRun) finishTerminalWork() {
	n := r.processed.Add(1)
	if r.debugCap > 0 && n >= r.debugCap {
		r.fetchStop()
	}
	if !r.cfg.keepAlive {
		r.pending.TryDone()
	}
}

func (r *engineRun) retryDelay(failures int) time.Duration {
	const maxBackoff = 30 * time.Second
	return ExponentialBackoff(r.cfg.retryBackoff, maxBackoff, min(max(failures, 0), 6))
}

// snapshotResponseForHook returns a race-free shallow copy of resp without
// BodyStream so async CommitBarrier callbacks never race with defer resp.Close().
func snapshotResponseForHook(resp *Response) *Response {
	if resp == nil {
		return nil
	}
	return &Response{
		Request:    resp.Request,
		StatusCode: resp.StatusCode,
		URL:        resp.URL,
		Headers:    resp.Headers,
		Body:       resp.Body,
		Elapsed:    resp.Elapsed,
		EgressIP:   resp.EgressIP,
		TargetIP:   resp.TargetIP,
		FromCache:  resp.FromCache,
	}
}
