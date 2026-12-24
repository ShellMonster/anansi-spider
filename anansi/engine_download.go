package anansi

import (
	"context"
	"net/http"
	"time"
)

func (r *engineRun) applyRequestModifier(ctx context.Context, req *Request) (*Request, error) {
	rm, ok := r.spider.(RequestModifier)
	if !ok || req == nil {
		return req, nil
	}
	origID := req.ID
	origRootTaskID := req.RootTaskID
	origBV, hadBV := req.Meta(batchVersionMetaKey)
	origFanout, hadFanout := req.Meta(taskFanoutMetaKey)
	origAcctID, hadAcctID := req.Meta(AccountIDMetaKey)
	origAcctProxyID, hadAcctProxyID := req.Meta(accountProxyIDMetaKey)
	origSessProxyID, hadSessProxyID := req.Meta(sessionProxyIDMetaKey)

	modReq := req.CloneForAttempt()
	if err := callModifyRequestSafe(r.cfg.logger, rm, ctx, modReq); err != nil {
		return nil, err
	}

	modReq.ID = origID
	modReq.RootTaskID = origRootTaskID
	restoreMeta(modReq, batchVersionMetaKey, origBV, hadBV)
	restoreMeta(modReq, taskFanoutMetaKey, origFanout, hadFanout)
	restoreMeta(modReq, AccountIDMetaKey, origAcctID, hadAcctID)
	restoreMeta(modReq, accountProxyIDMetaKey, origAcctProxyID, hadAcctProxyID)
	restoreMeta(modReq, sessionProxyIDMetaKey, origSessProxyID, hadSessProxyID)
	return modReq, nil
}

func restoreMeta[T any](req *Request, key MetaKey[T], val T, had bool) {
	if had {
		_ = req.SetMeta(key, val)
	} else if req.RawMeta != nil {
		delete(req.RawMeta, key.Name())
	}
}

func (r *engineRun) planEgress(ctx context.Context, req *Request) (EgressPlan, error) {
	if r.planner == nil {
		return EgressPlan{
			BucketKey: r.resolveBucket(req),
			Decision:  PaceDecision{Allowed: true},
		}, nil
	}
	return r.planner.Plan(ctx, req)
}

// scopedDownload acquires the concurrency slot, executes the middleware +
// downloader chain on req.CloneForAttempt(), and IMMEDIATELY releases the slot
// via defer (Invariant 1). Callers MUST invoke observeEgress after Validator
// runs so soft-block classifications (e.g. HTTP 200 WAF traps) penalize egress
// instead of rewarding burned proxies.
func (r *engineRun) scopedDownload(
	fetchCtx context.Context,
	workCtx context.Context,
	req *Request,
	plan EgressPlan,
	deliveries int,
) (resp *Response, elapsed time.Duration, retryAfter time.Duration, hasRetryAfter bool, dlErr error, satErr error) {
	if r.planner != nil && len(plan.Constraints) > 0 {
		slotTTL := r.cfg.leaseTTL
		if req.Timeout > 0 && req.Timeout+5*time.Second > slotTTL {
			slotTTL = req.Timeout + 5*time.Second
		}
		release, err := r.planner.AcquireSlot(fetchCtx, plan, slotTTL)
		if err != nil {
			return nil, 0, 0, false, nil, err
		}
		// INVARIANT 1: release concurrency slot immediately when Download exits.
		defer func() {
			if release != nil {
				_ = release(workCtx)
			}
		}()
	}

	attemptNum := deliveries
	if attemptNum <= 0 {
		attemptNum = 1
	}
	attempt := &Attempt{
		Request:    req.CloneForAttempt(),
		Proxy:      plan.Proxy,
		TargetIP:   plan.TargetIP,
		AttemptNum: attemptNum,
	}

	dlCtx := fetchCtx
	var dlCancel context.CancelFunc
	if req.Timeout > 0 {
		dlCtx, dlCancel = context.WithTimeout(fetchCtx, req.Timeout)
		defer dlCancel()
	}

	fn := r.downloadFn
	if req.Render {
		fn = r.renderDownloadFn
	}

	start := time.Now()
	resp, dlErr = callDownloadSafe(r.cfg.logger, fn, dlCtx, attempt)
	elapsed = time.Since(start)

	statusCode := 0
	if resp != nil {
		statusCode = resp.StatusCode
	}
	retryAfter, hasRetryAfter = ResolveRetryAfter(resp, dlErr, time.Now())

	if (statusCode == http.StatusTooManyRequests || (statusCode == http.StatusServiceUnavailable && hasRetryAfter)) && retryAfter <= 0 {
		retryAfter = r.effectiveThrottleCooldown()
	}

	r.recordDownloadMetric(statusCode, elapsed, dlErr)

	return resp, elapsed, retryAfter, hasRetryAfter, dlErr, nil
}

func (r *engineRun) observeEgress(
	ctx context.Context,
	plan EgressPlan,
	host string,
	statusCode int,
	elapsed time.Duration,
	retryAfter time.Duration,
	err error,
) {
	if r.planner == nil || isNonEgressPoisonError(err) {
		return
	}
	sb, isSB := IsSoftBlock(err)
	if isSB && sb.Cooldown > retryAfter {
		retryAfter = sb.Cooldown
	}
	if statusCode == 0 && isSB && sb.StatusCode > 0 {
		statusCode = sb.StatusCode
	}
	obsCtx := ctx
	var cancel context.CancelFunc
	if obsCtx == nil || obsCtx.Err() != nil {
		obsCtx, cancel = context.WithTimeout(context.Background(), shutdownCleanupTimeout)
		defer cancel()
	}
	_ = r.planner.ObserveOutcome(obsCtx, plan, EgressOutcome{
		Host:       host,
		StatusCode: statusCode,
		Latency:    elapsed,
		RetryAfter: retryAfter,
		SoftBlock:  isSB,
		Err:        err,
	})
}

func (r *engineRun) effectiveThrottleCooldown() time.Duration {
	if r.cfg.throttleCooldownSet && r.cfg.throttleCooldown > 0 {
		return r.cfg.throttleCooldown
	}
	base := r.cfg.throttleCooldown
	if base <= 0 {
		base = time.Second
	}
	if r.cfg.retryBackoff > base {
		return r.cfg.retryBackoff
	}
	return base
}

func (r *engineRun) hasProxyPool() bool {
	return r.proxyPool != nil || (r.planner != nil && r.planner.proxyPool != nil)
}

func (r *engineRun) incThrottleDefer(leaseID string) int {
	if r.cfg.maxThrottleDefers <= 0 || leaseID == "" {
		return 0
	}
	now := time.Now()
	r.throttleMu.Lock()
	defer r.throttleMu.Unlock()

	if ent, ok := r.throttleDefers[leaseID]; ok {
		ent.count++
		ent.lastSeen = now
		r.throttleLRU.MoveToFront(ent.elem)
		return ent.count
	}

	if len(r.throttleDefers) >= defaultMaxThrottleDeferEntries {
		ttl := max(2*r.cfg.leaseTTL, 10*time.Minute)
		for e := r.throttleLRU.Back(); e != nil && len(r.throttleDefers) >= defaultMaxThrottleDeferEntries; {
			prev := e.Prev()
			old := e.Value.(*throttleDeferEntry)
			if now.Sub(old.lastSeen) >= ttl {
				r.throttleLRU.Remove(e)
				delete(r.throttleDefers, old.leaseID)
			}
			e = prev
		}
		for len(r.throttleDefers) >= defaultMaxThrottleDeferEntries {
			back := r.throttleLRU.Back()
			if back == nil {
				break
			}
			old := back.Value.(*throttleDeferEntry)
			r.throttleLRU.Remove(back)
			delete(r.throttleDefers, old.leaseID)
		}
	}

	ent := &throttleDeferEntry{
		leaseID:  leaseID,
		count:    1,
		lastSeen: now,
	}
	ent.elem = r.throttleLRU.PushFront(ent)
	r.throttleDefers[leaseID] = ent
	return 1
}

func (r *engineRun) clearThrottleDefer(leaseID string) {
	if leaseID == "" {
		return
	}
	r.throttleMu.Lock()
	if ent, ok := r.throttleDefers[leaseID]; ok {
		if ent.elem != nil {
			r.throttleLRU.Remove(ent.elem)
			ent.elem = nil
		}
		delete(r.throttleDefers, leaseID)
	}
	r.throttleMu.Unlock()
}

// execSubFetch executes Scope.Fetch synchronously through egress/downloader
// without acquiring a Frontier worker, so Concurrency=1 never deadlocks.
func (r *engineRun) execSubFetch(ctx context.Context, req *Request) (*Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	workReq, modErr := r.applyRequestModifier(ctx, req)
	if modErr != nil {
		return nil, modErr
	}
	if err := r.checkRobotsSubFetch(ctx, workReq); err != nil {
		return nil, err
	}
	var acctLease AccountLease
	hasAccount := false
	host := extractHost(workReq.URL)
	if r.accountPool != nil {
		al, err := r.accountPool.Acquire(ctx, host)
		if err != nil {
			return nil, err
		}
		acctLease = al
		hasAccount = true
		defer func() {
			relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownCleanupTimeout)
			defer cancel()
			_ = r.accountPool.Release(relCtx, acctLease)
		}()
		workReq = workReq.CloneForAttempt()
		applyAccountToRequest(workReq, acctLease.Account)
	}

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

	plan, err := r.planEgress(ctx, workReq)
	if err != nil {
		return nil, err
	}
	if managedSession && r.sessionPool != nil && plan.Proxy != nil && plan.Proxy.ID != "" {
		r.sessionPool.BindProxy(sessionID, plan.Proxy.ID)
	}
	if !plan.Decision.Allowed {
		return nil, &EgressSaturatedError{RetryAfter: plan.Decision.Wait}
	}
	if plan.Decision.Wait > 0 {
		if !sleepCtx(ctx, plan.Decision.Wait) {
			return nil, ctx.Err()
		}
	}
	cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownCleanupTimeout)
	defer cleanupCancel()
	resp, elapsed, retryAfter, _, dlErr, satErr := r.scopedDownload(ctx, cleanupCtx, workReq, plan, 1)
	if satErr != nil {
		return nil, satErr
	}
	statusCode := 0
	if resp != nil {
		statusCode = resp.StatusCode
	} else if sb, ok := IsSoftBlock(dlErr); ok && sb.StatusCode > 0 {
		statusCode = sb.StatusCode
	}
	r.observeEgress(cleanupCtx, plan, host, statusCode, elapsed, retryAfter, dlErr)
	if managedSession && r.sessionPool != nil && !isNonEgressPoisonError(dlErr) {
		r.sessionPool.RecordOutcome(sessionID, statusCode, dlErr)
	}
	if hasAccount && !isNonEgressPoisonError(dlErr) {
		sb, isSB := IsSoftBlock(dlErr)
		cooldown := retryAfter
		if isSB && sb.Cooldown > cooldown {
			cooldown = sb.Cooldown
		}
		repCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownCleanupTimeout)
		_ = r.accountPool.Report(repCtx, AccountOutcome{
			AccountID:   acctLease.Account.ID,
			Host:        host,
			Success:     !isSB && dlErr == nil && statusCode > 0 && statusCode < 400,
			StatusCode:  statusCode,
			Cooldown:    cooldown,
			NeedRelogin: statusCode == http.StatusUnauthorized,
			Err:         dlErr,
		})
		cancel()
	}
	return resp, dlErr
}

func (r *engineRun) resolveBucket(req *Request) string {
	return ResolveBucketKey(req, r.cfg.policyProvider)
}
