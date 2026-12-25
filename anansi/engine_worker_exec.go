package anansi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/ShellMonster/anansi-spider/internal/barrier"
)

func (r *engineRun) processLease(fetchCtx, workCtx context.Context, lease Lease) {
	downloaded := false
	defer func() {
		if !downloaded {
			r.releaseRequestBudgetClaim()
		}
	}()

	req := lease.Request
	if req == nil {
		r.ackLease(workCtx, lease)
		return
	}

	bucketKey := lease.BucketKey
	if bucketKey == "" {
		bucketKey = r.resolveBucket(req)
		lease.BucketKey = bucketKey
	}

	workReq := req

	// Optional Spider RequestModifier hook (runs BEFORE AccountPool.Acquire and
	// EgressPlanner.Plan, and outside the concurrency slot per Invariant 1, so
	// URL/host rewrites bind to the right account, TargetIP, proxy, and rate rules).
	modReq, modErr := r.applyRequestModifier(fetchCtx, workReq)
	if modErr != nil {
		if fetchCtx.Err() != nil {
			r.deferLease(workCtx, lease, 0, "shutdown interrupted")
			return
		}
		r.handleTerminalOrRetry(workCtx, lease, nil, modErr)
		return
	}
	workReq = modReq
	host := extractHost(workReq.URL)

	// Opt-in pre-slot RFC 9309 RobotsGuard (OFF by default; runs BEFORE
	// AccountPool.Acquire, planEgress, and AcquireSlot per Invariant 1).
	if !r.checkRobots(fetchCtx, workCtx, lease, bucketKey, workReq) {
		return
	}

	// Optional AccountPool acquisition (before EgressPlanner so
	// ScopeAccountDomain constraints and account cookies/headers apply).
	var acctLease AccountLease
	hasAccount := false
	acctReleased := false
	releaseAccount := func() {
		if !hasAccount || acctReleased || r.accountPool == nil {
			return
		}
		acctReleased = true
		relCtx := workCtx
		var cancel context.CancelFunc
		if relCtx == nil || relCtx.Err() != nil {
			relCtx, cancel = context.WithTimeout(context.Background(), shutdownCleanupTimeout)
			defer cancel()
		}
		_ = r.accountPool.Release(relCtx, acctLease)
	}
	defer releaseAccount()

	if r.accountPool != nil {
		al, acctErr := r.accountPool.Acquire(fetchCtx, host)
		if acctErr != nil {
			if fetchCtx.Err() != nil {
				r.deferLease(workCtx, lease, 0, "shutdown interrupted")
				return
			}
			var satErr *EgressSaturatedError
			if errors.As(acctErr, &satErr) {
				delay := satErr.RetryAfter
				if delay <= 0 {
					delay = r.cfg.pollInterval
				}
				r.deferLease(workCtx, lease, delay, acctErr.Error())
				return
			}
			r.handleTerminalOrRetry(workCtx, lease, nil, acctErr)
			return
		}
		acctLease = al
		hasAccount = true
		workReq = workReq.CloneForAttempt()
		applyAccountToRequest(workReq, acctLease.Account)
	}

	reportAccount := func(statusCode int, retryAfter time.Duration, err error) {
		if !hasAccount || r.accountPool == nil {
			return
		}
		sb, isSB := IsSoftBlock(err)
		cooldown := retryAfter
		if isSB && sb.Cooldown > cooldown {
			cooldown = sb.Cooldown
		}
		success := !isSB && err == nil && statusCode > 0 && statusCode < 400
		outcome := AccountOutcome{
			AccountID:   acctLease.Account.ID,
			Host:        host,
			Success:     success,
			StatusCode:  statusCode,
			Cooldown:    cooldown,
			NeedRelogin: statusCode == http.StatusUnauthorized,
			Err:         err,
		}
		repCtx := workCtx
		var cancel context.CancelFunc
		if repCtx == nil || repCtx.Err() != nil {
			repCtx, cancel = context.WithTimeout(context.Background(), shutdownCleanupTimeout)
			defer cancel()
		}
		if repErr := r.accountPool.Report(repCtx, outcome); repErr != nil {
			r.cfg.logger.Warn("anansi: account pool report failed", "account", acctLease.Account.ID, "err", repErr)
		}
	}

	// Optional SessionPool acquisition (pre-plan so sticky proxy affinity feeds
	// into EgressPlanner.Plan without mutating lease.Request or swapping proxies
	// inside Middleware).
	sessionID := RequestSessionID(workReq)
	managedSession := false
	if r.sessionPool != nil && sessionID == "" {
		if sid, pinnedProxy := r.sessionPool.Acquire(host); sid != "" {
			sessionID = sid
			managedSession = true
			workReq = workReq.CloneForAttempt()
			_ = workReq.SetMeta(SessionIDMetaKey, sid)
			if pinnedProxy != "" {
				_ = workReq.SetMeta(sessionProxyIDMetaKey, pinnedProxy)
			}
		}
	}
	recordSession := func(statusCode int, err error) {
		if !managedSession || r.sessionPool == nil || isNonEgressPoisonError(err) {
			return
		}
		r.sessionPool.RecordOutcome(sessionID, statusCode, err)
	}

	// Step 1: Egress planning via EgressPlanner (ProxyPool Power-of-K +
	// PolicyProvider + TargetIP DNS + Phase 1 GCRA ReservePacing).
	plan, paceErr := r.planEgress(fetchCtx, workReq)
	if fetchCtx.Err() != nil {
		r.deferLease(workCtx, lease, 0, "shutdown interrupted")
		return
	}
	if paceErr != nil {
		var satErr *EgressSaturatedError
		if errors.As(paceErr, &satErr) {
			if r.hasProxyPool() && r.cfg.maxThrottleDefers > 0 && r.incThrottleDefer(lease.ID) > r.cfg.maxThrottleDefers {
				r.deadLetterLease(workCtx, lease, nil, fmt.Errorf("anansi: throttle deferrals exhausted (%d): %w", r.cfg.maxThrottleDefers, paceErr))
				return
			}
			delay := satErr.RetryAfter
			if delay <= 0 {
				delay = r.effectiveThrottleCooldown()
			}
			r.deferLease(workCtx, lease, delay, satErr.Error())
			return
		}
		delay := r.cfg.pollInterval
		if d, ok := RetryAfter(paceErr); ok && d > 0 {
			delay = d
		}
		r.deferLease(workCtx, lease, delay, paceErr.Error())
		return
	}

	if managedSession && r.sessionPool != nil && plan.Proxy != nil && plan.Proxy.ID != "" {
		r.sessionPool.BindProxy(sessionID, plan.Proxy.ID)
	}

	if plan.BucketKey != "" && lease.BucketKey == "" {
		bucketKey = plan.BucketKey
		lease.BucketKey = bucketKey
	}

	paceDec := plan.Decision
	if !paceDec.Allowed || paceDec.Wait > r.cfg.maxInlineWait {
		delay := paceDec.Wait
		if delay <= 0 {
			delay = r.cfg.pollInterval
		}
		if paceDec.LimitedBy.Scope == ScopeDomain || paceDec.LimitedBy.Scope == ScopeGlobal {
			_ = r.cfg.frontier.CooldownBucket(workCtx, bucketKey, time.Now().Add(delay))
		}
		r.deferLease(workCtx, lease, delay, "rate limited")
		return
	}

	if paceDec.Wait > 0 {
		if !sleepCtx(fetchCtx, paceDec.Wait) {
			r.deferLease(workCtx, lease, 0, "shutdown interrupted")
			return
		}
	}

	// Step 2: Phase 2 Concurrency Slot (Invariant 1: wraps ONLY Downloader.Download).
	// AcquireSlot is released before scopedDownload returns; EgressPlanner.Observe
	// is intentionally deferred until after Validator.Validate runs below.
	resp, elapsed, retryAfter, hasRetryAfter, dlErr, satErr := r.scopedDownload(fetchCtx, workCtx, workReq, plan, lease.Deliveries)
	if satErr != nil {
		if fetchCtx.Err() != nil {
			r.deferLease(workCtx, lease, 0, "shutdown interrupted")
			return
		}
		delay := r.cfg.pollInterval
		if d, ok := RetryAfter(satErr); ok && d > 0 {
			delay = d
		}
		r.deferLease(workCtx, lease, delay, satErr.Error())
		return
	}
	if dlErr != nil {
		statusCode := 0
		var hookResp *Response
		if resp != nil {
			statusCode = resp.StatusCode
			hookResp = snapshotResponseForHook(resp)
			_ = resp.Close()
		} else if sb, ok := IsSoftBlock(dlErr); ok && sb.StatusCode > 0 {
			statusCode = sb.StatusCode
		}
		if fetchCtx.Err() != nil {
			r.deferLease(workCtx, lease, 0, "shutdown interrupted")
			return
		}
		if !isLocalDeferralError(dlErr) {
			downloaded = true
			r.markRequestBudgetDownloaded()
		}
		deferSB, obsRetryAfter, deferring := r.resolveSoftBlockDefer(workCtx, dlErr, retryAfter)
		r.observeEgress(workCtx, plan, host, statusCode, elapsed, obsRetryAfter, dlErr)
		if !isNonEgressPoisonError(dlErr) {
			reportAccount(statusCode, obsRetryAfter, dlErr)
			recordSession(statusCode, dlErr)
		}
		releaseAccount()
		if deferring {
			r.deferSoftBlock(workCtx, lease, plan, bucketKey, hookResp, deferSB, dlErr, obsRetryAfter)
			return
		}
		r.handleTerminalOrRetry(workCtx, lease, hookResp, dlErr)
		return
	}
	if resp == nil {
		resp = &Response{Request: workReq}
	}
	downloaded = true
	r.markRequestBudgetDownloaded()
	defer func() {
		_ = resp.Close()
	}()

	// Step 3: Automatic HTTP 429 / 503-with-Retry-After backoff BEFORE
	// Validator.Validate: defer via NackDefer without consuming Lease.Failures
	// (Invariant 3). For direct egress, cool down the Mercator bucket so
	// sibling domains keep progressing fairly.
	if resp.StatusCode == http.StatusTooManyRequests || (resp.StatusCode == http.StatusServiceUnavailable && hasRetryAfter) {
		delay := retryAfter
		if delay <= 0 {
			delay = r.effectiveThrottleCooldown()
		}
		r.observeEgress(workCtx, plan, host, resp.StatusCode, elapsed, delay, nil)
		reportAccount(resp.StatusCode, delay, nil)
		recordSession(resp.StatusCode, nil)
		releaseAccount()

		if r.cfg.maxThrottleDefers > 0 && r.incThrottleDefer(lease.ID) > r.cfg.maxThrottleDefers {
			r.deadLetterLease(workCtx, lease, resp, fmt.Errorf("anansi: http %d rate limited: throttle deferrals exhausted (%d)", resp.StatusCode, r.cfg.maxThrottleDefers))
			return
		}
		if plan.Proxy != nil {
			// ProxyPool.Report already recorded the proxy cooldown (using the
			// effective cooldown); defer with zero delay so another healthy proxy
			// can retry immediately (or a ScopeDomain cooldown in RateLimiter /
			// proxy-pool saturation in EgressPlanner will back off next).
			r.deferLease(workCtx, lease, 0, fmt.Sprintf("http %d rate limited", resp.StatusCode))
			return
		}
		_ = r.cfg.frontier.CooldownBucket(workCtx, bucketKey, time.Now().Add(delay))
		r.deferLease(workCtx, lease, delay, fmt.Sprintf("http %d rate limited", resp.StatusCode))
		return
	}

	// Optional Validator.Validate (runs AFTER concurrency slot is released per
	// Invariant 1 and BEFORE EgressPlanner.Observe so HTTP 200 soft-blocks
	// penalize egress rather than rewarding burned proxies).
	if validator, ok := r.spider.(Validator); ok {
		if valErr := callValidateSafe(r.cfg.logger, validator, workCtx, resp); valErr != nil {
			valRetryAfter := retryAfter
			if d, ok := RetryAfter(valErr); ok && d > valRetryAfter {
				valRetryAfter = d
			}
			deferSB, obsRetryAfter, deferring := r.resolveSoftBlockDefer(workCtx, valErr, valRetryAfter)
			if IsDrop(valErr) {
				r.observeEgress(workCtx, plan, host, resp.StatusCode, elapsed, 0, nil)
				reportAccount(resp.StatusCode, 0, nil)
				recordSession(resp.StatusCode, valErr)
			} else {
				r.observeEgress(workCtx, plan, host, resp.StatusCode, elapsed, obsRetryAfter, valErr)
				if !isNonEgressPoisonError(valErr) {
					reportAccount(resp.StatusCode, obsRetryAfter, valErr)
					recordSession(resp.StatusCode, valErr)
				}
			}
			releaseAccount()
			if deferring {
				r.deferSoftBlock(workCtx, lease, plan, bucketKey, resp, deferSB, valErr, obsRetryAfter)
				return
			}
			r.handleTerminalOrRetry(workCtx, lease, resp, valErr)
			return
		}
	}

	// Download and validation succeeded; observe healthy egress, update session
	// telemetry, and release exclusive account lease before handler parsing.
	r.observeEgress(workCtx, plan, host, resp.StatusCode, elapsed, 0, nil)
	reportAccount(resp.StatusCode, 0, nil)
	recordSession(resp.StatusCode, nil)
	releaseAccount()

	// Download completed without remote throttling; reset any consecutive
	// throttle-deferral streak for this lease.
	r.clearThrottleDefer(lease.ID)

	// Step 4: Router Lookup.
	handler, ok := r.router.Lookup(req.Handler)
	if !ok {
		r.deadLetterLease(workCtx, lease, resp, fmt.Errorf("%w: %q", ErrHandlerNotFound, req.Handler))
		return
	}

	// Step 5: CommitBarrier + Scope + Handler execution.
	respSnap := snapshotResponseForHook(resp)
	r.activeBarriers.Add(1)
	r.barrierWg.Add(1)
	cb := barrier.NewCommitBarrier(
		func(commitCtx context.Context) {
			defer r.barrierWg.Done()
			defer r.activeBarriers.Add(-1)
			r.ackLease(commitCtx, lease)
		},
		func(failCtx context.Context, err error) {
			defer r.barrierWg.Done()
			defer r.activeBarriers.Add(-1)
			r.handleTerminalOrRetry(failCtx, lease, respSnap, err)
		},
	)
	itemGroup := newScopeGroup(r, cb)
	reqGroup := newScopeGroup(r, cb)

	sink := newEngineScopeSink(r, RequestDepth(req), itemGroup, reqGroup)
	scope := NewScope(req, sink)

	handlerErr := callHandlerSafe(r.cfg.logger, handler, workCtx, scope, resp)
	if handlerErr != nil {
		sink.discardLocalReqs()
		itemGroup.markAbortHooks()
		reqGroup.markAbortHooks()
		itemGroup.settleOne(workCtx, nil)
		reqGroup.settleOne(workCtx, nil)
		cb.Fail(workCtx, handlerErr)
		return
	}
	if flushErr := sink.finishHandler(workCtx); flushErr != nil {
		itemGroup.markAbortHooks()
		reqGroup.markAbortHooks()
		itemGroup.settleOne(workCtx, nil)
		reqGroup.settleOne(workCtx, nil)
		cb.Fail(workCtx, flushErr)
		return
	}

	itemGroup.settleOne(workCtx, nil)
	reqGroup.settleOne(workCtx, nil)
	cb.Done(workCtx)
}
