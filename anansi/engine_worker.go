package anansi

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"time"
)

func (r *engineRun) heartbeatLoop(workCtx context.Context, stopCh <-chan struct{}) {
	interval := r.cfg.leaseTTL / 3
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-stopCh:
			return
		case <-workCtx.Done():
			return
		case <-ticker.C:
			leases := r.snapshotActiveLeases()
			if len(leases) == 0 {
				continue
			}
			r.extendActiveLeases(workCtx, leases)
		}
	}
}

func (r *engineRun) extendActiveLeases(workCtx context.Context, leases []Lease) {
	err := r.cfg.frontier.ExtendBatch(workCtx, leases, r.cfg.leaseTTL)
	if err == nil || workCtx.Err() != nil {
		return
	}

	if len(leases) == 1 {
		if errors.Is(err, ErrLeaseLost) {
			r.unregisterLease(leases[0])
			r.clearThrottleDefer(leases[0].ID)
		}
		r.cfg.logger.Warn("anansi: lease heartbeat extend failed", "err", err, "id", leases[0].ID)
		return
	}

	// Batch ExtendBatch failed with multiple active leases (e.g. a single stale
	// lease returned ErrLeaseLost and aborted the batch): fall back to per-lease
	// ExtendBatch so healthy sibling leases are still renewed and any lost lease
	// is immediately evicted from activeLeases.
	for _, l := range leases {
		if workCtx.Err() != nil {
			return
		}
		if singleErr := r.cfg.frontier.ExtendBatch(workCtx, []Lease{l}, r.cfg.leaseTTL); singleErr != nil && workCtx.Err() == nil {
			if errors.Is(singleErr, ErrLeaseLost) {
				r.unregisterLease(l)
				r.clearThrottleDefer(l.ID)
			}
			r.cfg.logger.Warn("anansi: lease heartbeat extend failed", "err", singleErr, "id", l.ID)
		}
	}
}

func leaseMapKey(l Lease) string {
	return l.ID + "\x00" + l.Token
}

func (r *engineRun) registerLease(l Lease) {
	r.leaseMu.Lock()
	r.activeLeases[leaseMapKey(l)] = l
	r.leaseMu.Unlock()
}

func (r *engineRun) unregisterLease(l Lease) {
	r.leaseMu.Lock()
	delete(r.activeLeases, leaseMapKey(l))
	r.leaseMu.Unlock()
}

func (r *engineRun) activeLeaseCount() int {
	r.leaseMu.Lock()
	n := len(r.activeLeases)
	r.leaseMu.Unlock()
	return n
}

func (r *engineRun) maybeReconcileOrphanedWork(fetchCtx context.Context) {
	if r.engine.Paused() {
		return
	}
	if r.cfg.keepAlive || !r.lostLeaseSeen.Load() || !r.pending.SeedDone() || r.pending.Count() == 0 {
		return
	}
	if r.activeLeaseCount() > 0 || r.activeBarriers.Load() > 0 || r.activeHookCount() > 0 {
		return
	}
	if r.reqBuf.Pending() > 0 || r.itemBuf.Pending() > 0 {
		return
	}
	stats, err := r.cfg.frontier.Stats(fetchCtx)
	if err != nil || stats.Ready > 0 || stats.InFlight > 0 {
		return
	}
	if r.activeLeaseCount() > 0 || r.activeBarriers.Load() > 0 || r.activeHookCount() > 0 || r.reqBuf.Pending() > 0 || r.itemBuf.Pending() > 0 {
		return
	}
	for r.pending.TryDone() {
	}
}

func (r *engineRun) snapshotActiveLeases() []Lease {
	r.leaseMu.Lock()
	if len(r.activeLeases) == 0 {
		r.leaseMu.Unlock()
		return nil
	}
	out := make([]Lease, 0, len(r.activeLeases))
	for _, l := range r.activeLeases {
		out = append(out, l)
	}
	r.leaseMu.Unlock()
	return out
}

func (r *engineRun) takeAllActiveLeases() []Lease {
	r.leaseMu.Lock()
	if len(r.activeLeases) == 0 {
		r.leaseMu.Unlock()
		return nil
	}
	out := make([]Lease, 0, len(r.activeLeases))
	for k, l := range r.activeLeases {
		out = append(out, l)
		delete(r.activeLeases, k)
	}
	r.leaseMu.Unlock()
	return out
}

func (r *engineRun) workerLoop(fetchCtx, workCtx context.Context) {
	for {
		if !r.engine.waitIfPaused(fetchCtx) {
			return
		}
		if fetchCtx.Err() != nil {
			return
		}
		if r.debugCap > 0 {
			if r.processed.Load() >= r.debugCap {
				r.fetchStop()
				return
			}
			if r.dispatched.Load() >= r.debugCap {
				if !sleepCtx(fetchCtx, r.cfg.pollInterval) {
					return
				}
				continue
			}
		}

		claimed, budgetDone := r.tryClaimRequestBudget()
		if budgetDone {
			return
		}
		if !claimed {
			if !sleepCtx(fetchCtx, r.cfg.pollInterval) {
				return
			}
			continue
		}

		leases, err := r.cfg.frontier.PopBatch(fetchCtx, PopParams{
			Limit:    1,
			LeaseTTL: r.cfg.leaseTTL,
			Now:      time.Now(),
		})
		if err != nil {
			r.releaseRequestBudgetClaim()
			if fetchCtx.Err() != nil {
				return
			}
			r.cfg.logger.Warn("anansi: frontier pop failed", "err", err)
			// When PopBatch quarantines and permanently removes a poison pill
			// (e.g. corrupt payload wrapping ErrLeaseLost) and returns zero
			// leases, decrement PendingWork so bounded crawls never hang.
			if len(leases) == 0 && errors.Is(err, ErrLeaseLost) {
				r.lostLeaseSeen.Store(true)
				if !r.cfg.keepAlive {
					r.pending.TryDone()
				}
			}
			if !sleepCtx(fetchCtx, r.cfg.pollInterval) {
				return
			}
			continue
		}
		if len(leases) == 0 {
			r.releaseRequestBudgetClaim()
			r.maybeReconcileOrphanedWork(fetchCtx)
			if !sleepCtx(fetchCtx, r.cfg.pollInterval) {
				return
			}
			continue
		}

		for i, lease := range leases {
			if i > 0 {
				extraClaimed, _ := r.tryClaimRequestBudget()
				if !extraClaimed {
					r.deferLease(workCtx, lease, 0, "crawl budget reached")
					continue
				}
			}
			if r.debugCap > 0 {
				r.dispatched.Add(1)
			}
			r.registerLease(lease)
			if fetchCtx.Err() != nil {
				r.releaseRequestBudgetClaim()
				// Phase 1 already canceled: defer this and remaining leases under workCtx.
				r.deferLease(workCtx, lease, 0, "shutdown interrupted")
				for _, rem := range leases[i+1:] {
					r.deferLease(workCtx, rem, 0, "shutdown interrupted")
				}
				return
			}
			r.processLease(fetchCtx, workCtx, lease)
		}
	}
}

func (r *engineRun) checkRobots(fetchCtx, workCtx context.Context, lease Lease, bucketKey string, workReq *Request) bool {
	guard := r.cfg.robotsGuard
	if guard == nil || workReq == nil {
		return true
	}

	policy, origin, err := guard.evaluate(fetchCtx, workReq.URL, r.fetchRobots)
	if err != nil {
		if fetchCtx.Err() != nil {
			r.deferLease(workCtx, lease, 0, "shutdown interrupted")
			return false
		}
		r.handleTerminalOrRetry(workCtx, lease, nil, err)
		return false
	}

	if guard.respectCrawlDelay && policy != nil {
		if delay := policy.CrawlDelay(); delay > 0 {
			wait, allowed := guard.reserveCrawlDelay(origin, delay, r.cfg.maxInlineWait)
			if !allowed {
				_ = r.cfg.frontier.CooldownBucket(workCtx, bucketKey, time.Now().Add(wait))
				r.deferLease(workCtx, lease, wait, "robots crawl-delay")
				return false
			}
			if wait > 0 && !sleepCtx(fetchCtx, wait) {
				r.deferLease(workCtx, lease, 0, "shutdown interrupted")
				return false
			}
		}
	}
	return true
}

// checkRobotsSubFetch enforces opt-in RobotsGuard pre-slot for Scope.Fetch
// (outside AccountPool.Acquire, SessionPool.Acquire, planEgress, and
// AcquireSlot per Invariant 1). RobotsGuard's own /robots.txt fetches call
// r.fetchRobots directly against the Downloader, so sub-fetch enforcement
// cannot recurse.
func (r *engineRun) checkRobotsSubFetch(ctx context.Context, workReq *Request) error {
	guard := r.cfg.robotsGuard
	if guard == nil || workReq == nil {
		return nil
	}

	policy, origin, err := guard.evaluate(ctx, workReq.URL, r.fetchRobots)
	if err != nil {
		return err
	}

	if guard.respectCrawlDelay && policy != nil {
		if delay := policy.CrawlDelay(); delay > 0 {
			wait, _ := guard.reserveCrawlDelay(origin, delay, time.Duration(math.MaxInt64))
			if wait > 0 {
				if err := SleepContext(ctx, wait); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (r *engineRun) fetchRobots(ctx context.Context, robotsURL, userAgent string, maxBodyBytes int64) (int, []byte, error) {
	dl := r.cfg.downloader
	if dl == nil {
		dl = r.cfg.renderDownloader
	}
	if dl == nil {
		return 0, nil, errors.New("anansi: no downloader configured for robots.txt fetch")
	}

	req := NewRequest(robotsURL, WithBodyMode(BodyStream), WithFilterRepeat(false))
	if userAgent != "" {
		req.Headers = http.Header{"User-Agent": {userAgent}}
	}

	resp, err := callDownloadSafe(r.cfg.logger, dl.Download, ctx, &Attempt{
		Request:    req,
		AttemptNum: 1,
	})
	if err != nil {
		if resp != nil {
			_ = resp.Close()
		}
		return 0, nil, err
	}
	if resp == nil {
		return 0, nil, errors.New("anansi: nil robots.txt response")
	}
	defer func() { _ = resp.Close() }()

	if maxBodyBytes <= 0 {
		maxBodyBytes = defaultRobotsMaxBodyBytes
	}
	var body []byte
	if resp.BodyStream != nil {
		readLimit := maxBodyBytes
		if readLimit < math.MaxInt64 {
			readLimit++
		}
		body, err = io.ReadAll(io.LimitReader(resp.BodyStream, readLimit))
		if err != nil {
			return resp.StatusCode, nil, err
		}
		body = truncateRobotsAtLineBoundary(body, maxBodyBytes)
	} else if len(resp.Body) > 0 {
		src := truncateRobotsAtLineBoundary(resp.Body, maxBodyBytes)
		if len(src) > 0 {
			body = make([]byte, len(src))
			copy(body, src)
		}
	}
	return resp.StatusCode, body, nil
}

// truncateRobotsAtLineBoundary caps body to maxBodyBytes and, when body
// exceeded maxBodyBytes, strips back to the last CR/LF boundary so a partial
// trailing directive (e.g. "Disallow: /private-legacy" -> "Disallow: /") is
// never enforced.
func truncateRobotsAtLineBoundary(body []byte, maxBodyBytes int64) []byte {
	if int64(len(body)) <= maxBodyBytes {
		return body
	}
	body = body[:maxBodyBytes]
	idx := bytes.LastIndexAny(body, "\r\n")
	if idx < 0 {
		return nil
	}
	return body[:idx]
}
