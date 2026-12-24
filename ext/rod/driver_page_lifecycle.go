package rod

import (
	"context"
	"errors"
	"fmt"

	gorod "github.com/go-rod/rod"
	"github.com/go-rod/rod/lib/proto"
)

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
