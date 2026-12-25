package rod

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	gorod "github.com/go-rod/rod"
	"github.com/go-rod/rod/lib/proto"
)

const isolatedWorldName = "anansi_isolated"

// ErrPageCrashed is returned when the Chromium renderer tab crashes or
// detaches unexpectedly during navigation, rendering, or HTML extraction.
var ErrPageCrashed = errors.New("rod: renderer page crashed or detached")

func (s *rodPageSession) recordCrash(reason string) {
	s.crashMu.Lock()
	if s.crashErr == nil {
		if reason != "" {
			s.crashErr = fmt.Errorf("%w: %s", ErrPageCrashed, reason)
		} else {
			s.crashErr = ErrPageCrashed
		}
		if s.crashCh != nil {
			close(s.crashCh)
		}
	}
	s.crashMu.Unlock()
}

func (s *rodPageSession) pageCrashErr() error {
	s.crashMu.Lock()
	defer s.crashMu.Unlock()
	return s.crashErr
}

func (s *rodPageSession) CrashCh() <-chan struct{} {
	return s.crashCh
}

func (s *rodPageSession) CrashErr() error {
	return s.pageCrashErr()
}

func (s *rodPageSession) handleCrashEvent(msg *gorod.Message) bool {
	if msg == nil {
		return false
	}
	return s.handleCrashNotification(msg.SessionID, msg.Method, msg.Load)
}

func (s *rodPageSession) handleCrashNotification(
	sessionID proto.TargetSessionID,
	method string,
	load func(proto.Event) bool,
) bool {
	switch method {
	case "Inspector.targetCrashed":
		if sessionID == s.sessionID {
			s.recordCrash("inspector target crashed")
			return true
		}
	case "Target.detachedFromTarget":
		var ev proto.TargetDetachedFromTarget
		if load(&ev) && (ev.SessionID == s.sessionID || (ev.TargetID != "" && ev.TargetID == s.targetID)) {
			s.recordCrash("target detached")
			return true
		}
	case "Target.targetCrashed":
		var ev proto.TargetTargetCrashed
		if load(&ev) && ev.TargetID == s.targetID {
			s.recordCrash(fmt.Sprintf("target crashed (status=%s, code=%d)", ev.Status, ev.ErrorCode))
			return true
		}
	}
	return false
}

func (s *rodPageSession) withCrashCancel(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.crashCh == nil {
		return context.WithCancel(ctx)
	}
	cctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		select {
		case <-s.crashCh:
			cancel()
		case <-done:
		}
	}()
	return cctx, func() {
		close(done)
		cancel()
	}
}

func (s *rodPageSession) checkOrRecordCrash(callerCtx context.Context, cdpErr error) error {
	if crashErr := s.pageCrashErr(); crashErr != nil {
		return crashErr
	}
	if cdpErr != nil && callerCtx.Err() == nil && isCrashedCDPError(cdpErr) {
		s.recordCrash(cdpErr.Error())
		return s.pageCrashErr()
	}
	return nil
}

func (s *rodPageSession) Close(ctx context.Context) error {
	s.closeOnce.Do(func() {
		s.stopXHRCapture()
		if s.stopFetch != nil {
			s.stopFetch()
		}
		if s.fetchDone != nil {
			<-s.fetchDone
		}

		s.closeErr = closeTargetAndContext(ctx, s.cdpClient, s.targetID, s.contextID, s.closeTimeout)
		if s.guardProxy != nil {
			_ = s.guardProxy.Close()
		}
	})
	return s.closeErr
}

func (s *rodPageSession) currentFrameID() proto.PageFrameID {
	s.isolatedMu.Lock()
	defer s.isolatedMu.Unlock()
	return s.frameID
}

func (s *rodPageSession) setFrameID(frameID proto.PageFrameID) {
	if frameID == "" {
		return
	}
	s.isolatedMu.Lock()
	if s.frameID != frameID {
		s.frameID = frameID
		s.isolatedCtxID = 0
	}
	s.isolatedMu.Unlock()
}

func (s *rodPageSession) resetIsolatedWorld() {
	s.isolatedMu.Lock()
	s.isolatedCtxID = 0
	s.isolatedMu.Unlock()
}

func (s *rodPageSession) invalidateIsolatedWorld(staleID proto.RuntimeExecutionContextID) {
	s.isolatedMu.Lock()
	if s.isolatedCtxID == staleID {
		s.isolatedCtxID = 0
	}
	s.isolatedMu.Unlock()
}

// isolatedContextID lazily creates and caches an isolated execution context on
// the main frame so internal DOM extraction and selector polling are invisible
// to page-world monkey-patches (e.g. document.querySelector or
// Error.prepareStackTrace hooks). Falls back gracefully to the main world (0)
// when a minimal CDP backend does not support Page.createIsolatedWorld or
// returns an error.
func (s *rodPageSession) isolatedContextID(ctx context.Context) proto.RuntimeExecutionContextID {
	s.isolatedMu.Lock()
	if s.isolatedUnsupported {
		s.isolatedMu.Unlock()
		return 0
	}
	if s.isolatedCtxID != 0 {
		id := s.isolatedCtxID
		s.isolatedMu.Unlock()
		return id
	}
	frameID := s.frameID
	s.isolatedMu.Unlock()

	if frameID == "" || s.cdpClient == nil {
		return 0
	}
	var res proto.PageCreateIsolatedWorldResult
	err := callCDP(ctx, s.cdpClient, s.sessionID, proto.PageCreateIsolatedWorld{
		FrameID:   frameID,
		WorldName: isolatedWorldName,
	}, &res)
	if err != nil {
		if isUnsupportedCDPError(err) {
			s.isolatedMu.Lock()
			s.isolatedUnsupported = true
			s.isolatedMu.Unlock()
			slog.Debug("rod: Page.createIsolatedWorld unsupported; falling back to main world", "err", err)
		} else if ctx.Err() == nil && !isCrashedCDPError(err) {
			slog.Debug("rod: Page.createIsolatedWorld failed; falling back to main world", "err", err)
		}
		return 0
	}
	if res.ExecutionContextID == 0 {
		return 0
	}
	s.isolatedMu.Lock()
	if s.frameID == frameID && !s.isolatedUnsupported {
		s.isolatedCtxID = res.ExecutionContextID
	}
	s.isolatedMu.Unlock()
	return res.ExecutionContextID
}

// evalJSInWorld evaluates expr via Runtime.evaluate in either the lazily
// created isolated world (isolated=true, for internal framework queries) or the
// page main world (isolated=false, for user-supplied ActionEval scripts).
func (s *rodPageSession) evalJSInWorld(
	actCtx, callerCtx context.Context,
	op string,
	expr string,
	awaitPromise bool,
	isolated bool,
) (proto.RuntimeEvaluateResult, error) {
	var ctxID proto.RuntimeExecutionContextID
	if isolated {
		ctxID = s.isolatedContextID(actCtx)
	}

	var evalRes proto.RuntimeEvaluateResult
	err := callCDP(actCtx, s.cdpClient, s.sessionID, proto.RuntimeEvaluate{
		Expression:    expr,
		ContextID:     ctxID,
		AwaitPromise:  awaitPromise,
		ReturnByValue: true,
	}, &evalRes)
	if err != nil && isolated && ctxID != 0 && isStaleExecutionContextError(err) {
		s.invalidateIsolatedWorld(ctxID)
		ctxID = s.isolatedContextID(actCtx)
		evalRes = proto.RuntimeEvaluateResult{}
		err = callCDP(actCtx, s.cdpClient, s.sessionID, proto.RuntimeEvaluate{
			Expression:    expr,
			ContextID:     ctxID,
			AwaitPromise:  awaitPromise,
			ReturnByValue: true,
		}, &evalRes)
	}
	if fault := s.checkSessionFault(callerCtx, err); fault != nil {
		return proto.RuntimeEvaluateResult{}, fault
	}
	if err != nil {
		if actCtx.Err() != nil {
			return proto.RuntimeEvaluateResult{}, fmt.Errorf("rod: %s: %w", op, actCtx.Err())
		}
		return proto.RuntimeEvaluateResult{}, fmt.Errorf("rod: %s: %w", op, err)
	}
	if evalRes.ExceptionDetails != nil {
		return proto.RuntimeEvaluateResult{}, fmt.Errorf("rod: %s exception: %s", op, evalRes.ExceptionDetails.Text)
	}
	return evalRes, nil
}
