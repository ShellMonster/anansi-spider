package anansi

import (
	"context"
	"errors"
	"fmt"
	"time"
)

func settlementContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx != nil && ctx.Err() == nil {
		return ctx, func() {}
	}
	base := ctx
	if base == nil {
		base = context.Background()
	}
	return context.WithTimeout(context.WithoutCancel(base), shutdownCleanupTimeout)
}

func (r *engineRun) ackLease(ctx context.Context, lease Lease) {
	r.unregisterLease(lease)
	r.clearThrottleDefer(lease.ID)

	ackCtx, cancel := settlementContext(ctx)
	defer cancel()

	// Pre-fetch cached fingerprint and track in-memory reversible settlingFPs
	// across {AckBatch -> Filter.AddBatch} to collapse the post-ack redelivery
	// window while strictly preserving Invariant 4 (Filter.AddBatch ONLY runs
	// after AckBatch succeeds, and defer removes settlingFPs on any error).
	var fp string
	if r.filter != nil && lease.Request != nil && lease.Request.FilterRepeat {
		if got, fpErr := lease.Request.Fingerprint(); fpErr == nil {
			fp = got
		}
	}
	if fp != "" {
		r.settlingFPs.inc(fp)
		defer r.settlingFPs.dec(fp)
	}

	if err := r.cfg.frontier.AckBatch(ackCtx, []Lease{lease}); err != nil {
		// INVARIANT 2 & 4 (F-03): On ANY AckBatch failure (ErrLeaseLost or
		// transient backend error), do NOT write to Filter or decrement
		// PendingWork — the Frontier still owns or has reassigned the lease.
		r.cfg.logger.Warn("anansi: frontier ack failed", "id", lease.ID, "err", err)
		r.lostLeaseSeen.Store(true)
		if r.debugCap > 0 {
			r.dispatched.Add(-1)
		}
		return
	}

	// INVARIANT 4 (Post-Ack Dedup Only): write to Filter strictly AFTER AckBatch succeeds.
	if r.filter != nil && fp != "" {
		if err := r.filter.AddBatch(ackCtx, []string{fp}); err != nil {
			r.cfg.logger.Warn("anansi: post-ack filter add failed", "id", lease.ID, "err", err)
		}
	}

	r.recordCounterMetric(MetricRequestsAckedTotal, 1)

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
		_ = r.cfg.eventListener.OnTaskEvent(ackCtx, TaskEvent{
			Kind:          TaskCommitted,
			RootTaskID:    rootTaskID,
			RequestID:     reqID,
			BatchVersion:  batchVersion,
			TotalChildren: totalChildren,
			OccurredAt:    time.Now(),
		})
	}

	r.finishTerminalWork()
}

func (r *engineRun) deferLease(ctx context.Context, lease Lease, delay time.Duration, reason string) {
	if r.debugCap > 0 {
		r.dispatched.Add(-1)
	}
	r.unregisterLease(lease)
	nackCtx := ctx
	var cancel context.CancelFunc
	if nackCtx == nil || nackCtx.Err() != nil {
		base := ctx
		if base == nil {
			base = context.Background()
		}
		nackCtx, cancel = context.WithTimeout(context.WithoutCancel(base), shutdownCleanupTimeout)
		defer cancel()
	}
	if err := r.cfg.frontier.NackBatch(nackCtx, []NackDecision{{
		Lease:  lease,
		Action: NackDefer,
		Delay:  delay,
		Reason: reason,
	}}); err != nil {
		if errors.Is(err, ErrLeaseLost) {
			r.clearThrottleDefer(lease.ID)
		}
		r.cfg.logger.Warn("anansi: frontier nack defer failed", "id", lease.ID, "err", err)
		return
	}
	r.recordCounterMetric(MetricDefersTotal, 1)
}

func (r *engineRun) resolveSoftBlockDefer(ctx context.Context, err error, retryAfter time.Duration) (*SoftBlockError, time.Duration, bool) {
	sb, ok := IsSoftBlock(err)
	if !ok || !sb.Defer {
		return nil, retryAfter, false
	}
	if !IsRetryable(err) || IsDrop(err) || IsFatal(err) || errors.Is(err, ErrLeaseLost) || r.isShutdownInterrupted(ctx, err) {
		return nil, retryAfter, false
	}
	delay := max(sb.Cooldown, retryAfter)
	if delay <= 0 {
		delay = r.effectiveThrottleCooldown()
	}
	return sb, delay, true
}

func (r *engineRun) deferSoftBlock(
	ctx context.Context,
	lease Lease,
	plan EgressPlan,
	bucketKey string,
	resp *Response,
	sb *SoftBlockError,
	origErr error,
	delay time.Duration,
) {
	if r.cfg.maxThrottleDefers > 0 && r.incThrottleDefer(lease.ID) > r.cfg.maxThrottleDefers {
		r.deadLetterLease(ctx, lease, resp, fmt.Errorf("anansi: soft block deferrals exhausted (%d): %w", r.cfg.maxThrottleDefers, origErr))
		return
	}
	if delay <= 0 {
		delay = max(sb.Cooldown, r.effectiveThrottleCooldown())
	}
	reason := "soft block"
	if sb.Reason != "" {
		reason = "soft block: " + sb.Reason
	}
	if plan.Proxy != nil {
		r.deferLease(ctx, lease, 0, reason)
		return
	}
	if delay > 0 && bucketKey != "" {
		_ = r.cfg.frontier.CooldownBucket(ctx, bucketKey, time.Now().Add(delay))
	}
	r.deferLease(ctx, lease, delay, reason)
}

func (r *engineRun) handleTerminalOrRetry(ctx context.Context, lease Lease, resp *Response, err error) {
	if err == nil {
		r.ackLease(ctx, lease)
		return
	}
	if IsDrop(err) {
		r.ackLease(ctx, lease)
		return
	}
	var satErr *EgressSaturatedError
	if errors.As(err, &satErr) {
		if r.cfg.maxThrottleDefers > 0 && r.incThrottleDefer(lease.ID) > r.cfg.maxThrottleDefers {
			r.deadLetterLease(ctx, lease, resp, fmt.Errorf("anansi: egress saturated deferrals exhausted (%d): %w", r.cfg.maxThrottleDefers, err))
			return
		}
		delay := satErr.RetryAfter
		if delay <= 0 {
			delay = r.effectiveThrottleCooldown()
		}
		r.deferLease(ctx, lease, delay, satErr.Error())
		return
	}
	if errors.Is(err, ErrHostCoolingDown) {
		if r.cfg.maxThrottleDefers > 0 && r.incThrottleDefer(lease.ID) > r.cfg.maxThrottleDefers {
			r.deadLetterLease(ctx, lease, resp, fmt.Errorf("anansi: host cooldown deferrals exhausted (%d): %w", r.cfg.maxThrottleDefers, err))
			return
		}
		delay, _ := RetryAfter(err)
		if delay <= 0 {
			delay = r.cfg.pollInterval
		}
		bucketKey := lease.BucketKey
		if bucketKey == "" && lease.Request != nil {
			bucketKey = r.resolveBucket(lease.Request)
		}
		if bucketKey != "" {
			_ = r.cfg.frontier.CooldownBucket(ctx, bucketKey, time.Now().Add(delay))
		}
		r.deferLease(ctx, lease, delay, "host_cooling_down")
		return
	}
	if errors.Is(err, ErrLeaseLost) {
		r.lostLeaseSeen.Store(true)
		if r.debugCap > 0 {
			r.dispatched.Add(-1)
		}
		r.unregisterLease(lease)
		r.clearThrottleDefer(lease.ID)
		return
	}
	if r.isShutdownInterrupted(ctx, err) {
		r.deferLease(ctx, lease, 0, "shutdown interrupted")
		return
	}
	if IsFatal(err) || !IsRetryable(err) {
		r.deadLetterLease(ctx, lease, resp, err)
		return
	}

	maxRetries := r.cfg.defaultMaxRetries
	if lease.Request != nil {
		if lease.Request.MaxRetries > 0 {
			maxRetries = lease.Request.MaxRetries
		} else if lease.Request.MaxRetries < 0 {
			maxRetries = 0
		}
	}

	if lease.Failures+1 > maxRetries {
		r.deadLetterLease(ctx, lease, resp, err)
		return
	}

	if eh, ok := r.spider.(ExceptionHandler); ok {
		var origURL, origBucket, origRootTaskID string
		var origBV int64
		var hadOrigBV bool
		var origFanout int
		var hadOrigFanout bool
		origLeaseBucket := lease.BucketKey
		if lease.Request != nil {
			origURL = lease.Request.URL
			origBucket = lease.Request.BucketKey
			origRootTaskID = lease.Request.RootTaskID
			origBV, hadOrigBV = lease.Request.Meta(batchVersionMetaKey)
			origFanout, hadOrigFanout = lease.Request.Meta(taskFanoutMetaKey)
		}
		if origBucket == "" {
			origBucket = origLeaseBucket
		}

		newReq, newErr := callOnExceptionSafe(r.cfg.logger, eh, ctx, lease.Request, resp, err)
		var target *Request
		if newReq != nil {
			target = newReq.CloneForAttempt()
		} else if lease.Request != nil {
			target = lease.Request.CloneForAttempt()
		}
		if target != nil {
			target.ID = lease.ID
			if target.RootTaskID == "" {
				target.RootTaskID = origRootTaskID
			}
			if hadOrigBV {
				if _, hasBV := target.Meta(batchVersionMetaKey); !hasBV {
					_ = target.SetMeta(batchVersionMetaKey, origBV)
				}
			}
			if hadOrigFanout {
				if _, hasFO := target.Meta(taskFanoutMetaKey); !hasFO {
					_ = target.SetMeta(taskFanoutMetaKey, origFanout)
				}
			}
			if target.URL != origURL && (target.BucketKey == "" || target.BucketKey == origBucket) {
				target.BucketKey = ""
			}
			target.BucketKey = r.resolveBucket(target)
			if target.BucketKey == "" {
				target.BucketKey = origBucket
			}
			lease.Request = target
		}
		// Keep lease.BucketKey as origLeaseBucket so sharded frontiers (e.g. ext/redis)
		// locate the in-flight lease on its owning shard while target.BucketKey carries
		// the updated destination bucket for requeueing.
		lease.BucketKey = origLeaseBucket
		if newErr != nil {
			if IsDrop(newErr) {
				r.ackLease(ctx, lease)
				return
			}
			if IsFatal(newErr) || !IsRetryable(newErr) {
				r.deadLetterLease(ctx, lease, resp, newErr)
				return
			}
			err = newErr
		}
	}

	delay, hasAfter := RetryAfter(err)
	if !hasAfter {
		delay = r.retryDelay(lease.Failures)
	}
	if r.debugCap > 0 {
		r.dispatched.Add(-1)
	}
	r.unregisterLease(lease)
	r.clearThrottleDefer(lease.ID)
	nackCtx, cancel := settlementContext(ctx)
	defer cancel()
	if nackErr := r.cfg.frontier.NackBatch(nackCtx, []NackDecision{{
		Lease:  lease,
		Action: NackRetry,
		Delay:  delay,
		Reason: err.Error(),
	}}); nackErr != nil {
		r.cfg.logger.Warn("anansi: frontier nack retry failed", "id", lease.ID, "err", nackErr)
		return
	}
	r.recordCounterMetric(MetricRetriesTotal, 1)
}
