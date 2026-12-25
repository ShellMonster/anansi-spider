package rod

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-rod/rod/lib/proto"
)

const (
	waitSelectorPollInterval = 25 * time.Millisecond
	stealthClickMinBoxSize   = 6.0
	stealthClickMaxJitterPx  = 6.0
	stealthClickHoldMinMs    = 15
	stealthClickHoldSpanMs   = 31 // [15ms, 45ms]
)

func (s *rodPageSession) actionContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	base := ctx
	var cancelTimeout context.CancelFunc
	if timeout > 0 {
		base, cancelTimeout = context.WithTimeout(ctx, timeout)
	}
	crashCtx, cancelCrash := s.withCrashCancel(base)
	return crashCtx, func() {
		cancelCrash()
		if cancelTimeout != nil {
			cancelTimeout()
		}
	}
}

func (s *rodPageSession) checkSessionFault(callerCtx context.Context, cdpErr error) error {
	if blockErr := s.mainFrameBlockErr(); blockErr != nil {
		return blockErr
	}
	if crashErr := s.checkOrRecordCrash(callerCtx, cdpErr); crashErr != nil {
		return crashErr
	}
	return nil
}

func (s *rodPageSession) WaitSelector(ctx context.Context, selector string, timeout time.Duration) error {
	sel := strings.TrimSpace(selector)
	if sel == "" {
		return nil
	}
	if err := s.checkSessionFault(ctx, nil); err != nil {
		return err
	}

	actCtx, cancel := s.actionContext(ctx, timeout)
	defer cancel()

	selJSON, err := json.Marshal(sel)
	if err != nil {
		return fmt.Errorf("rod: encode selector %q: %w", sel, err)
	}
	expr := fmt.Sprintf(`(() => document.querySelector(%s) !== null)()`, selJSON)
	op := fmt.Sprintf("wait selector %q", sel)

	for {
		evalRes, err := s.evalJSInWorld(actCtx, ctx, op, expr, false, true)
		if err != nil {
			if actCtx.Err() == nil && (isStaleExecutionContextError(err) || isFrameNotFoundError(err)) {
				if fault := s.checkSessionFault(ctx, nil); fault != nil {
					return fault
				}
				s.resetIsolatedWorld()
			} else {
				return err
			}
		} else if evalRes.Result != nil && evalRes.Result.Value.Bool() {
			return nil
		}
		if err := waitWithContextOrCancel(actCtx, waitSelectorPollInterval, s.crashCh); err != nil {
			if fault := s.checkSessionFault(ctx, err); fault != nil {
				return fault
			}
			return fmt.Errorf("rod: %s: %w", op, err)
		}
	}
}

func (s *rodPageSession) RunAction(ctx context.Context, action RenderAction) error {
	if err := s.checkSessionFault(ctx, nil); err != nil {
		return err
	}

	actCtx, cancel := s.actionContext(ctx, action.Timeout)
	defer cancel()

	switch action.Type {
	case ActionClick:
		if err := s.runClickAction(actCtx, ctx, action); err != nil {
			return err
		}
	case ActionFill:
		if err := s.runFillAction(actCtx, ctx, action); err != nil {
			return err
		}
	case ActionScroll:
		if err := s.runScrollAction(actCtx, ctx, action); err != nil {
			return err
		}
	case ActionWait:
		if strings.TrimSpace(action.Selector) != "" {
			if err := s.WaitSelector(actCtx, action.Selector, 0); err != nil {
				return err
			}
		}
		if action.Delay > 0 {
			if err := waitWithContextOrCancel(actCtx, action.Delay, s.crashCh); err != nil {
				if fault := s.checkSessionFault(ctx, err); fault != nil {
					return fault
				}
				return fmt.Errorf("rod: action wait: %w", err)
			}
		}
		return s.checkSessionFault(ctx, nil)
	case ActionEval:
		// User-supplied JS executes in the page main world so it can inspect
		// page window globals and application state.
		if _, err := s.evalJSInWorld(actCtx, ctx, "eval", action.Script, true, false); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%w: unsupported action type %q", ErrInvalidRenderSpec, action.Type)
	}

	if action.Delay > 0 {
		if err := waitWithContextOrCancel(actCtx, action.Delay, s.crashCh); err != nil {
			if fault := s.checkSessionFault(ctx, err); fault != nil {
				return fault
			}
			return fmt.Errorf("rod: action %s post-delay: %w", action.Type, err)
		}
	}
	return s.checkSessionFault(ctx, nil)
}

func (s *rodPageSession) runClickAction(actCtx, callerCtx context.Context, action RenderAction) error {
	sel := strings.TrimSpace(action.Selector)
	if action.Timeout > 0 {
		if err := s.WaitSelector(actCtx, sel, 0); err != nil {
			return err
		}
	}
	selJSON, err := json.Marshal(sel)
	if err != nil {
		return fmt.Errorf("rod: encode click selector %q: %w", sel, err)
	}
	expr := fmt.Sprintf(`((sel) => {
		const el = document.querySelector(sel);
		if (!el) return { found: false };
		if (typeof el.scrollIntoView === 'function') el.scrollIntoView({ block: 'center', inline: 'center', behavior: 'instant' });
		const r = el.getBoundingClientRect();
		if (r && r.width > 0 && r.height > 0) {
			return { found: true, useMouse: true, x: r.left + r.width / 2, y: r.top + r.height / 2, width: r.width, height: r.height };
		}
		el.click();
		return { found: true, useMouse: false };
	})(%s)`, selJSON)

	evalRes, err := s.evalJSInWorld(actCtx, callerCtx, fmt.Sprintf("click %q", sel), expr, false, true)
	if err != nil {
		return err
	}
	if evalRes.Result == nil || !evalRes.Result.Value.Get("found").Bool() {
		return fmt.Errorf("rod: click %q: element not found", sel)
	}
	if !evalRes.Result.Value.Get("useMouse").Bool() {
		return nil
	}

	x := evalRes.Result.Value.Get("x").Num()
	y := evalRes.Result.Value.Get("y").Num()
	width := evalRes.Result.Value.Get("width").Num()
	height := evalRes.Result.Value.Get("height").Num()
	if s.stealth && width >= stealthClickMinBoxSize && height >= stealthClickMinBoxSize {
		x, y = jitterClickPoint(x, y, width, height)
	}

	steps := []proto.InputDispatchMouseEvent{
		{Type: proto.InputDispatchMouseEventTypeMouseMoved, X: x, Y: y},
		{Type: proto.InputDispatchMouseEventTypeMousePressed, X: x, Y: y, Button: proto.InputMouseButtonLeft, ClickCount: 1},
		{Type: proto.InputDispatchMouseEventTypeMouseReleased, X: x, Y: y, Button: proto.InputMouseButtonLeft, ClickCount: 1},
	}
	for i, ev := range steps {
		if err := callCDP(actCtx, s.cdpClient, s.sessionID, ev, nil); err != nil {
			if fault := s.checkSessionFault(callerCtx, err); fault != nil {
				return fault
			}
			return fmt.Errorf("rod: click %q dispatch mouse event: %w", sel, err)
		}
		if i == 1 && s.stealth {
			hold := time.Duration(stealthClickHoldMinMs+rand.IntN(stealthClickHoldSpanMs)) * time.Millisecond
			if err := waitWithContextOrCancel(actCtx, hold, s.crashCh); err != nil {
				if fault := s.checkSessionFault(callerCtx, err); fault != nil {
					return fault
				}
				return fmt.Errorf("rod: click %q hold: %w", sel, err)
			}
		}
	}
	return nil
}

func jitterClickPoint(cx, cy, width, height float64) (float64, float64) {
	maxDX := min(width*0.15, stealthClickMaxJitterPx)
	maxDY := min(height*0.15, stealthClickMaxJitterPx)
	dx := (rand.Float64()*2 - 1) * maxDX
	dy := (rand.Float64()*2 - 1) * maxDY
	if math.Abs(dx) < 0.5 && maxDX >= 0.5 {
		if dx < 0 {
			dx = -0.5
		} else {
			dx = 0.5
		}
	}
	if math.Abs(dy) < 0.5 && maxDY >= 0.5 {
		if dy < 0 {
			dy = -0.5
		} else {
			dy = 0.5
		}
	}
	return cx + dx, cy + dy
}

func (s *rodPageSession) runFillAction(actCtx, callerCtx context.Context, action RenderAction) error {
	sel := strings.TrimSpace(action.Selector)
	if action.Timeout > 0 {
		if err := s.WaitSelector(actCtx, sel, 0); err != nil {
			return err
		}
	}
	selJSON, err := json.Marshal(sel)
	if err != nil {
		return fmt.Errorf("rod: encode fill selector %q: %w", sel, err)
	}
	valJSON, err := json.Marshal(action.Value)
	if err != nil {
		return fmt.Errorf("rod: encode fill value: %w", err)
	}
	expr := fmt.Sprintf(`((sel, val) => {
		const el = document.querySelector(sel);
		if (!el) return { found: false };
		if (typeof el.scrollIntoView === 'function') el.scrollIntoView({ block: 'center', inline: 'center', behavior: 'instant' });
		if (typeof el.focus === 'function') el.focus();
		const proto = el instanceof HTMLTextAreaElement
			? window.HTMLTextAreaElement.prototype
			: (el instanceof HTMLInputElement ? window.HTMLInputElement.prototype : null);
		const desc = proto ? Object.getOwnPropertyDescriptor(proto, 'value') : null;
		if (desc && typeof desc.set === 'function') {
			desc.set.call(el, val);
		} else if ('value' in el) {
			el.value = val;
		} else if (el.isContentEditable) {
			el.textContent = val;
		} else {
			return { found: true, unsupported: true };
		}
		el.dispatchEvent(new Event('input', { bubbles: true }));
		el.dispatchEvent(new Event('change', { bubbles: true }));
		return { found: true, unsupported: false };
	})(%s, %s)`, selJSON, valJSON)

	evalRes, err := s.evalJSInWorld(actCtx, callerCtx, fmt.Sprintf("fill %q", sel), expr, false, true)
	if err != nil {
		return err
	}
	if evalRes.Result == nil || !evalRes.Result.Value.Get("found").Bool() {
		return fmt.Errorf("rod: fill %q: element not found", sel)
	}
	if evalRes.Result.Value.Get("unsupported").Bool() {
		return fmt.Errorf("rod: fill %q: element is not editable", sel)
	}
	return nil
}

func (s *rodPageSession) runScrollAction(actCtx, callerCtx context.Context, action RenderAction) error {
	sel := strings.TrimSpace(action.Selector)
	if sel != "" && action.Timeout > 0 {
		if err := s.WaitSelector(actCtx, sel, 0); err != nil {
			return err
		}
	}
	selJSON, err := json.Marshal(sel)
	if err != nil {
		return fmt.Errorf("rod: encode scroll selector %q: %w", sel, err)
	}
	expr := fmt.Sprintf(`((sel, dy) => {
		if (sel) {
			const el = document.querySelector(sel);
			if (!el) return { found: false };
			if (typeof el.scrollIntoView === 'function') el.scrollIntoView({ block: 'center', inline: 'center', behavior: 'instant' });
			if (dy !== 0 && typeof el.scrollBy === 'function') el.scrollBy({ left: 0, top: dy, behavior: 'instant' });
			return { found: true };
		}
		if (dy !== 0) {
			window.scrollBy({ left: 0, top: dy, behavior: 'instant' });
		} else {
			const h = document.documentElement ? document.documentElement.scrollHeight : (document.body ? document.body.scrollHeight : 0);
			window.scrollTo({ left: 0, top: h, behavior: 'instant' });
		}
		return { found: true };
	})(%s, %d)`, selJSON, action.ScrollY)

	evalRes, err := s.evalJSInWorld(actCtx, callerCtx, "scroll", expr, false, true)
	if err != nil {
		return err
	}
	if sel != "" && (evalRes.Result == nil || !evalRes.Result.Value.Get("found").Bool()) {
		return fmt.Errorf("rod: scroll %q: element not found", sel)
	}
	return nil
}

func (s *rodPageSession) CaptureScreenshot(
	ctx context.Context,
	format string,
	quality int,
	fullPage bool,
	maxBytes int64,
) ([]byte, error) {
	if err := s.checkSessionFault(ctx, nil); err != nil {
		return nil, err
	}
	shotCtx, cancel := s.withCrashCancel(ctx)
	defer cancel()

	req := proto.PageCaptureScreenshot{
		Format:      proto.PageCaptureScreenshotFormatPng,
		FromSurface: true,
	}
	if strings.EqualFold(strings.TrimSpace(format), "jpeg") {
		req.Format = proto.PageCaptureScreenshotFormatJpeg
		if quality > 0 {
			q := quality
			req.Quality = &q
		}
	}
	if fullPage {
		req.CaptureBeyondViewport = true
		var metrics proto.PageGetLayoutMetricsResult
		if err := callCDP(shotCtx, s.cdpClient, s.sessionID, proto.PageGetLayoutMetrics{}, &metrics); err == nil &&
			metrics.CSSContentSize != nil &&
			metrics.CSSContentSize.Width > 0 &&
			metrics.CSSContentSize.Height > 0 {
			req.Clip = &proto.PageViewport{
				X:      0,
				Y:      0,
				Width:  metrics.CSSContentSize.Width,
				Height: metrics.CSSContentSize.Height,
				Scale:  1,
			}
		}
	}

	var res proto.PageCaptureScreenshotResult
	err := callCDP(shotCtx, s.cdpClient, s.sessionID, req, &res)
	if fault := s.checkSessionFault(ctx, err); fault != nil {
		return nil, fault
	}
	if err != nil {
		return nil, fmt.Errorf("rod: capture screenshot: %w", err)
	}
	if maxBytes > 0 && int64(len(res.Data)) > maxBytes {
		return nil, &anansi.BodyTooLargeError{Limit: maxBytes}
	}
	return res.Data, nil
}

func (s *rodPageSession) CurrentURL(ctx context.Context) string {
	if s == nil || s.cdpClient == nil || s.targetID == "" {
		return ""
	}
	var info proto.TargetGetTargetInfoResult
	if err := callCDP(ctx, s.cdpClient, "", proto.TargetGetTargetInfo{TargetID: s.targetID}, &info); err == nil &&
		info.TargetInfo != nil &&
		info.TargetInfo.URL != "" {
		return info.TargetInfo.URL
	}
	return ""
}
