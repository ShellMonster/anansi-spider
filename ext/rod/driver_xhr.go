package rod

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/go-rod/rod/lib/proto"
)

const (
	maxTrackedXHRMethods   = 512
	maxXHRBodyConcurrency  = 8
	xhrBodyFetchTimeout    = 2 * time.Second
	xhrPendingDrainTimeout = 250 * time.Millisecond
)

type xhrCaptureEntry struct {
	item        CapturedXHR
	loadingDone bool
	bodyDone    bool
	failed      bool
}

// xhrCaptureState manages bounded per-session XHR/Fetch response interception.
// Zero context.Context values are stored in this struct (ADR-05).
type xhrCaptureState struct {
	patterns []string
	maxCount int
	maxBytes int64

	stop   func()
	done   chan struct{}
	bodyWG sync.WaitGroup

	mu          sync.Mutex
	methods     map[proto.NetworkRequestID]string
	entries     map[proto.NetworkRequestID]*xhrCaptureEntry
	order       []proto.NetworkRequestID
	activeCount int
	notifyCh    chan struct{}
}

func newXHRCaptureState(patterns []string, maxCount int, maxBytes int64) *xhrCaptureState {
	if maxCount <= 0 {
		maxCount = DefaultMaxXHRCaptures
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxXHRBodyBytes
	}
	cp := make([]string, len(patterns))
	copy(cp, patterns)
	return &xhrCaptureState{
		patterns: cp,
		maxCount: maxCount,
		maxBytes: maxBytes,
		methods:  make(map[proto.NetworkRequestID]string),
		entries:  make(map[proto.NetworkRequestID]*xhrCaptureEntry),
		notifyCh: make(chan struct{}, 1),
	}
}

func (x *xhrCaptureState) signal() {
	select {
	case x.notifyCh <- struct{}{}:
	default:
	}
}

func isXHRMethodResourceType(resType proto.NetworkResourceType) bool {
	return resType == "" ||
		resType == proto.NetworkResourceTypeXHR ||
		resType == proto.NetworkResourceTypeFetch
}

func (x *xhrCaptureState) recordRequestMethod(reqID proto.NetworkRequestID, resType proto.NetworkResourceType, method string) {
	if reqID == "" || method == "" || !isXHRMethodResourceType(resType) {
		return
	}
	x.mu.Lock()
	if _, exists := x.methods[reqID]; exists || len(x.methods) < maxTrackedXHRMethods {
		x.methods[reqID] = method
	}
	x.mu.Unlock()
}

func (x *xhrCaptureState) recordResponse(
	reqID proto.NetworkRequestID,
	resType proto.NetworkResourceType,
	rawURL string,
	statusCode int,
	headers http.Header,
) bool {
	matched := (resType == proto.NetworkResourceTypeXHR || resType == proto.NetworkResourceTypeFetch) &&
		matchAnyXHRPattern(x.patterns, rawURL)

	x.mu.Lock()
	defer x.mu.Unlock()
	method := x.methods[reqID]
	delete(x.methods, reqID)
	if !matched {
		return false
	}
	if _, exists := x.entries[reqID]; exists {
		return false
	}
	if x.activeCount >= x.maxCount {
		return false
	}

	x.entries[reqID] = &xhrCaptureEntry{
		item: CapturedXHR{
			URL:          rawURL,
			Method:       method,
			StatusCode:   statusCode,
			Headers:      headers,
			ResourceType: string(resType),
		},
	}
	x.order = append(x.order, reqID)
	x.activeCount++
	return true
}

func (x *xhrCaptureState) markLoadingFinished(reqID proto.NetworkRequestID) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	delete(x.methods, reqID)
	ent, ok := x.entries[reqID]
	if !ok || ent.failed || ent.loadingDone {
		return false
	}
	ent.loadingDone = true
	return true
}

func (x *xhrCaptureState) recordBody(reqID proto.NetworkRequestID, rawBody string, base64Encoded bool) {
	body, truncated := decodeXHRBody(rawBody, base64Encoded, x.maxBytes)
	x.mu.Lock()
	if ent, ok := x.entries[reqID]; ok && !ent.failed {
		ent.item.Body = body
		ent.item.Truncated = truncated
		ent.bodyDone = true
	}
	x.mu.Unlock()
	x.signal()
}

func (x *xhrCaptureState) markBodyDone(reqID proto.NetworkRequestID) {
	x.mu.Lock()
	if ent, ok := x.entries[reqID]; ok {
		ent.bodyDone = true
	}
	x.mu.Unlock()
	x.signal()
}

func (x *xhrCaptureState) markLoadingFailed(reqID proto.NetworkRequestID) {
	x.mu.Lock()
	delete(x.methods, reqID)
	if ent, ok := x.entries[reqID]; ok && !ent.failed {
		ent.failed = true
		ent.bodyDone = true
		if x.activeCount > 0 {
			x.activeCount--
		}
	}
	x.mu.Unlock()
	x.signal()
}

func (x *xhrCaptureState) hasPending() bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, id := range x.order {
		ent := x.entries[id]
		if ent != nil && !ent.failed && !ent.bodyDone {
			return true
		}
	}
	return false
}

func (x *xhrCaptureState) snapshot() []CapturedXHR {
	x.mu.Lock()
	defer x.mu.Unlock()
	if len(x.order) == 0 {
		return nil
	}
	out := make([]CapturedXHR, 0, len(x.order))
	for _, id := range x.order {
		ent := x.entries[id]
		if ent == nil || ent.failed {
			continue
		}
		cp := ent.item
		if cp.Headers != nil {
			cp.Headers = cp.Headers.Clone()
		}
		if len(cp.Body) > 0 {
			bodyCopy := make([]byte, len(cp.Body))
			copy(bodyCopy, cp.Body)
			cp.Body = bodyCopy
		}
		out = append(out, cp)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (s *rodPageSession) EnableXHRCapture(ctx context.Context, patterns []string, maxCount int, maxBytes int64) error {
	if len(patterns) == 0 {
		return nil
	}
	if err := s.checkSessionFault(ctx, nil); err != nil {
		return err
	}
	if err := callCDP(ctx, s.cdpClient, s.sessionID, proto.NetworkEnable{}, nil); err != nil {
		if fault := s.checkSessionFault(ctx, err); fault != nil {
			return fault
		}
		return fmt.Errorf("rod: enable Network domain for XHR capture: %w", err)
	}

	s.stopXHRCapture()

	state := newXHRCaptureState(patterns, maxCount, maxBytes)
	eventCtx, stopEvents := context.WithCancel(context.Background())
	msgs := s.browser.Context(eventCtx).Event()
	done := make(chan struct{})
	sem := make(chan struct{}, maxXHRBodyConcurrency)

	state.stop = stopEvents
	state.done = done

	go func() {
		defer close(done)
		for msg := range msgs {
			if msg == nil {
				continue
			}
			if s.handleCrashEvent(msg) {
				continue
			}
			if msg.SessionID != s.sessionID {
				continue
			}
			switch msg.Method {
			case "Network.requestWillBeSent":
				var e proto.NetworkRequestWillBeSent
				if msg.Load(&e) && e.Request != nil {
					state.recordRequestMethod(e.RequestID, e.Type, e.Request.Method)
				}
			case "Network.responseReceived":
				var e proto.NetworkResponseReceived
				if !msg.Load(&e) || e.Response == nil {
					continue
				}
				state.recordResponse(
					e.RequestID,
					e.Type,
					e.Response.URL,
					e.Response.Status,
					convertNetworkHeaders(e.Response.Headers),
				)
			case "Network.loadingFinished":
				var e proto.NetworkLoadingFinished
				if !msg.Load(&e) {
					continue
				}
				if !state.markLoadingFinished(e.RequestID) {
					continue
				}
				reqID := e.RequestID
				if !dispatchBounded(eventCtx, sem, &state.bodyWG, func() {
					bodyCtx, cancel := context.WithTimeout(eventCtx, xhrBodyFetchTimeout)
					defer cancel()
					var res proto.NetworkGetResponseBodyResult
					err := callCDP(bodyCtx, s.cdpClient, s.sessionID, proto.NetworkGetResponseBody{
						RequestID: reqID,
					}, &res)
					if err != nil {
						state.markBodyDone(reqID)
						return
					}
					state.recordBody(reqID, res.Body, res.Base64Encoded)
				}) {
					state.markBodyDone(reqID)
				}
			case "Network.loadingFailed":
				var e proto.NetworkLoadingFailed
				if msg.Load(&e) {
					state.markLoadingFailed(e.RequestID)
				}
			}
		}
		state.bodyWG.Wait()
	}()

	s.xhr = state
	return nil
}

func (s *rodPageSession) CapturedXHRs() []CapturedXHR {
	state := s.xhr
	if state == nil {
		return nil
	}
	if state.hasPending() {
		timer := time.NewTimer(xhrPendingDrainTimeout)
		for state.hasPending() {
			select {
			case <-state.notifyCh:
			case <-s.crashCh:
				timer.Stop()
				return state.snapshot()
			case <-timer.C:
				return state.snapshot()
			}
		}
		timer.Stop()
	}
	return state.snapshot()
}

func (s *rodPageSession) stopXHRCapture() {
	if s == nil || s.xhr == nil {
		return
	}
	if s.xhr.stop != nil {
		s.xhr.stop()
	}
	if s.xhr.done != nil {
		<-s.xhr.done
	}
}
