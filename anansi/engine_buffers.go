package anansi

import (
	"context"
	"fmt"
	"iter"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"
	"uuid"
)

func (r *engineRun) seedSequence(ctx context.Context) iter.Seq2[*Request, error] {
	if r.cfg.debugEnabled && r.cfg.debug.Request != nil {
		req := r.cfg.debug.Request
		return func(yield func(*Request, error) bool) {
			yield(req, nil)
		}
	}
	return r.spider.Seed(ctx)
}

func (r *engineRun) seedLoop(fetchCtx context.Context) (retErr error) {
	defer func() {
		if rec := recover(); rec != nil {
			retErr = formatRecoveredPanic(r.cfg.logger, "Spider.Seed", rec)
		}
	}()

	seq := r.seedSequence(fetchCtx)
	if seq == nil {
		return nil
	}

	batchSize := max(r.cfg.requestBatchSize, 1)
	batch := make([]*Request, 0, batchSize)

	for req, err := range seq {
		if fetchCtx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("anansi: seed error: %w", err)
		}
		if req == nil || r.exceedsMaxDepth(req) {
			continue
		}
		batch = append(batch, req)
		if len(batch) >= batchSize {
			if err := r.filterAndPushRequests(fetchCtx, batch); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}

	if len(batch) > 0 && fetchCtx.Err() == nil {
		if err := r.filterAndPushRequests(fetchCtx, batch); err != nil {
			return err
		}
	}
	if fetchCtx.Err() == nil {
		r.seedCompleted.Store(true)
	}
	return nil
}

func (r *engineRun) filterAndPushRequests(ctx context.Context, reqs []*Request) error {
	if len(reqs) == 0 {
		return nil
	}

	toPush, err := r.filterRequests(ctx, reqs)
	if err != nil {
		return err
	}
	if len(toPush) == 0 {
		return nil
	}

	for _, req := range toPush {
		if req.ID == "" {
			req.ID = uuid.NewV7().String()
		}
		if req.BucketKey == "" {
			req.BucketKey = r.resolveBucket(req)
		}
	}

	n := int64(len(toPush))
	if !r.cfg.keepAlive {
		r.pending.Add(n)
	}
	var pushed int
	var pushErr error
	if cf, ok := r.cfg.frontier.(CountingFrontier); ok {
		pushed, pushErr = cf.PushBatchWithCount(ctx, toPush)
	} else {
		pushErr = r.cfg.frontier.PushBatch(ctx, toPush)
		if pushErr == nil {
			pushed = len(toPush)
		}
	}
	if !r.cfg.keepAlive {
		clamped := max(0, min(int64(pushed), n))
		if skipped := n - clamped; skipped > 0 {
			r.pending.DoneN(skipped)
		}
	}
	if pushErr != nil {
		return pushErr
	}
	return nil
}

func (r *engineRun) filterRequests(ctx context.Context, reqs []*Request) ([]*Request, error) {
	if len(reqs) == 0 {
		return nil, nil
	}

	var seenIDs map[string]struct{}
	var seenFPs map[string]struct{}

	candidates := make([]*Request, 0, len(reqs))
	var checkIdx []int
	var checkKeys []string

	for _, req := range reqs {
		if req == nil || r.exceedsMaxDepth(req) {
			continue
		}
		if req.ID != "" {
			if seenIDs == nil {
				seenIDs = make(map[string]struct{}, len(reqs))
			}
			if _, dup := seenIDs[req.ID]; dup {
				continue
			}
		}

		var fp string
		if req.FilterRepeat {
			var err error
			fp, err = req.Fingerprint()
			if err != nil {
				return nil, err
			}
			if r.settlingFPs.has(fp) {
				continue
			}
			if seenFPs == nil {
				seenFPs = make(map[string]struct{}, len(reqs))
			}
			if _, dup := seenFPs[fp]; dup {
				continue
			}
			seenFPs[fp] = struct{}{}
		}
		if req.ID != "" {
			seenIDs[req.ID] = struct{}{}
		}

		idx := len(candidates)
		candidates = append(candidates, req)
		if r.filter != nil && fp != "" {
			checkIdx = append(checkIdx, idx)
			checkKeys = append(checkKeys, fp)
		}
	}

	if r.filter == nil || len(checkKeys) == 0 {
		return candidates, nil
	}

	dupSet, err := r.filter.ContainsBatch(ctx, checkKeys)
	if err != nil {
		return nil, fmt.Errorf("anansi: filter contains batch: %w", err)
	}

	isDup := make([]bool, len(candidates))
	hasDup := false
	for j, idx := range checkIdx {
		if j < len(dupSet) && dupSet[j] {
			isDup[idx] = true
			hasDup = true
		}
	}
	if !hasDup {
		return candidates, nil
	}

	out := make([]*Request, 0, len(candidates))
	for i, req := range candidates {
		if !isDup[i] {
			out = append(out, req)
		}
	}
	return out, nil
}

type itemGroupKey struct {
	op         WriteOp
	updateCols string
	typ        reflect.Type
}

func (r *engineRun) flushItems(flushCtx context.Context, entries []itemEntry) {
	if len(entries) == 0 {
		return
	}

	// Group by (op, updateCols, concrete type) preserving order so a failure in
	// one table only fails CommitBarriers that emitted to that table.
	type grouped struct {
		key     itemGroupKey
		cols    []string
		entries []itemEntry
	}
	var order []itemGroupKey
	groups := make(map[itemGroupKey]*grouped)

	for _, e := range entries {
		k := itemGroupKey{
			op:         e.op,
			updateCols: strings.Join(e.updateCols, "\x00"),
			typ:        reflect.TypeOf(e.item),
		}
		g, ok := groups[k]
		if !ok {
			g = &grouped{key: k, cols: e.updateCols}
			groups[k] = g
			order = append(order, k)
		}
		g.entries = append(g.entries, e)
	}

	for _, k := range order {
		g := groups[k]
		if len(r.cfg.pipelines) == 0 {
			for _, e := range g.entries {
				e.group.settleOne(flushCtx, nil)
			}
			continue
		}

		raw := make([]any, len(g.entries))
		for i, e := range g.entries {
			raw[i] = e.item
		}

		batches, buildErr := r.cfg.itemBatchBuilder(g.key.op, raw, g.cols)
		if buildErr != nil {
			for _, e := range g.entries {
				e.group.settleOne(flushCtx, buildErr)
			}
			continue
		}

		var writeErr error
		for _, batch := range batches {
			for _, p := range r.cfg.pipelines {
				if err := callPipelineWriteSafe(r.cfg.logger, p, flushCtx, batch); err != nil {
					writeErr = err
					break
				}
			}
			if writeErr != nil {
				break
			}
		}

		if writeErr == nil {
			r.recordCounterMetric(MetricItemsSavedTotal, int64(len(g.entries)))
		}

		for _, e := range g.entries {
			e.group.settleOne(flushCtx, writeErr)
		}
	}
}

func (r *engineRun) flushRequests(flushCtx context.Context, entries []reqEntry) {
	if len(entries) == 0 {
		return
	}

	reqs := make([]*Request, len(entries))
	for i, e := range entries {
		reqs[i] = e.req
	}

	err := r.filterAndPushRequests(flushCtx, reqs)
	if err == nil || flushCtx.Err() != nil || singleScopeGroup(entries) {
		for _, e := range entries {
			e.group.settleOne(flushCtx, err)
		}
		return
	}

	// Batch push failed across multiple distinct leases: fall back to per-entry
	// filterAndPushRequests so a single rejected/poison request cannot poison
	// healthy sibling leases sharing this flush batch.
	for _, e := range entries {
		if flushCtx.Err() != nil {
			e.group.settleOne(flushCtx, flushCtx.Err())
			continue
		}
		singleErr := r.filterAndPushRequests(flushCtx, []*Request{e.req})
		e.group.settleOne(flushCtx, singleErr)
	}
}

func singleScopeGroup(entries []reqEntry) bool {
	if len(entries) <= 1 {
		return true
	}
	first := entries[0].group
	for _, e := range entries[1:] {
		if e.group != first {
			return false
		}
	}
	return true
}

func (r *engineRun) recordDownloadMetric(statusCode int, latency time.Duration, err error) {
	if r.stats != nil {
		r.stats.RecordDownload(statusCode, latency, err)
	}
	if r.customMetrics != nil {
		status := "error"
		if err == nil && statusCode > 0 && statusCode < 400 {
			status = "success"
		}
		r.customMetrics.IncCounter(
			MetricDownloadsTotal,
			1,
			MetricLabel{Key: "status", Value: status},
			MetricLabel{Key: "status_code", Value: strconv.Itoa(statusCode)},
		)
		r.customMetrics.ObserveDuration(MetricDownloadDuration, latency)
	}
}

func (r *engineRun) recordCounterMetric(name string, delta int64) {
	if delta == 0 {
		return
	}
	if r.stats != nil {
		switch name {
		case MetricRetriesTotal:
			r.stats.RecordRetry()
		case MetricDefersTotal:
			r.stats.RecordDefer()
		case MetricDeadLettersTotal:
			r.stats.RecordDeadLetter()
		case MetricItemsSavedTotal:
			r.stats.RecordItemsSaved(delta)
		default:
			r.stats.IncCounter(name, delta)
		}
	}
	if r.customMetrics != nil {
		r.customMetrics.IncCounter(name, delta)
	}
}

func extractHost(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return canonicalHost(u.Hostname())
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	return SleepContext(ctx, d) == nil
}
