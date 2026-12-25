package rod

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-rod/rod/lib/proto"
)

const maxConcurrentFetchHandlers = 32

func (s *rodPageSession) fetchConcurrency() int {
	if s != nil && s.maxFetchConcurrency > 0 {
		return s.maxFetchConcurrency
	}
	return maxConcurrentFetchHandlers
}

// dispatchBounded acquires one slot from sem (respecting ctx cancellation) and
// runs fn in a tracked goroutine, bounding concurrent CDP handlers per page.
func dispatchBounded(ctx context.Context, sem chan struct{}, wg *sync.WaitGroup, fn func()) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case sem <- struct{}{}:
	case <-ctx.Done():
		return false
	}
	wg.Add(1)
	go func() {
		defer func() {
			<-sem
			wg.Done()
		}()
		fn()
	}()
	return true
}

func (s *rodPageSession) startSessionHandlers(
	ctx context.Context,
	targetURL string,
	proxy *proxyConfig,
	blocked []ResourceType,
	sameOriginHeaders map[string]string,
	safeDialer *anansi.SafeDialer,
	allowedHosts []string,
) error {
	blockedSet := make(map[proto.NetworkResourceType]struct{}, len(blocked))
	for _, rt := range blocked {
		blockedSet[proto.NetworkResourceType(rt)] = struct{}{}
	}

	targetOrigin, _ := anansi.CanonicalOrigin(targetURL)
	hasAuth := proxy != nil && (proxy.Username != "" || proxy.Password != "")
	hasSameOrigin := len(sameOriginHeaders) > 0 && targetOrigin != ""
	hasAllowedHosts := len(allowedHosts) > 0
	enableFetch := hasAuth || len(blockedSet) > 0 || safeDialer != nil || hasAllowedHosts || hasSameOrigin

	var patterns []*proto.FetchRequestPattern
	if hasAuth || safeDialer != nil || hasAllowedHosts || hasSameOrigin {
		patterns = []*proto.FetchRequestPattern{
			{
				URLPattern:   "*",
				RequestStage: proto.FetchRequestStageRequest,
			},
		}
	} else if len(blockedSet) > 0 {
		patterns = make([]*proto.FetchRequestPattern, 0, len(blockedSet))
		for rt := range blockedSet {
			patterns = append(patterns, &proto.FetchRequestPattern{
				URLPattern:   "*",
				ResourceType: rt,
				RequestStage: proto.FetchRequestStageRequest,
			})
		}
	}

	eventCtx, stopEvents := context.WithCancel(ctx)
	msgs := s.browser.Context(eventCtx).Event()

	if err := callCDP(ctx, s.cdpClient, s.sessionID, proto.PageEnable{}, nil); err != nil {
		stopEvents()
		return fmt.Errorf("rod: enable Page domain: %w", err)
	}
	if err := callCDP(ctx, s.cdpClient, s.sessionID, proto.InspectorEnable{}, nil); err != nil &&
		!ignoreLightweightCDPError(s.lightweightCDP, "Inspector.enable", err) {
		stopEvents()
		return fmt.Errorf("rod: enable Inspector domain: %w", err)
	}

	if enableFetch {
		if err := callCDP(ctx, s.cdpClient, s.sessionID, proto.FetchEnable{
			Patterns:           patterns,
			HandleAuthRequests: hasAuth,
		}, nil); err != nil {
			stopEvents()
			return fmt.Errorf("rod: enable Fetch interception: %w", err)
		}
	}

	if err := s.enableWorkerStealthAutoAttach(ctx); err != nil {
		stopEvents()
		return err
	}

	const (
		evDialog         = "Page.javascriptDialogOpening"
		evFetchPaused    = "Fetch.requestPaused"
		evFetchAuth      = "Fetch.authRequired"
		evTargetCreated  = "Target.targetCreated"
		evTargetAttached = "Target.attachedToTarget"
	)

	var (
		authMu    sync.Mutex
		authTried = make(map[proto.FetchRequestID]int)
		handlerWG sync.WaitGroup
		fetchSem  = make(chan struct{}, s.fetchConcurrency())
		workerSem = make(chan struct{}, maxConcurrentWorkerStealthHandlers)
	)

	eventsDone := make(chan struct{})
	go func() {
		defer close(eventsDone)
		for msg := range msgs {
			if msg == nil {
				continue
			}
			if s.handleCrashEvent(msg) {
				continue
			}
			// Browser-level Target.targetCreated: immediately close unexpected
			// child popup page targets spawned by this session (B-01).
			if msg.SessionID == "" && msg.Method == evTargetCreated {
				var ev proto.TargetTargetCreated
				if msg.Load(&ev) && s.isUnexpectedPopupTarget(ev.TargetInfo) {
					childID := ev.TargetInfo.TargetID
					handlerWG.Add(1)
					go func() {
						defer handlerWG.Done()
						_ = callCDP(eventCtx, s.cdpClient, "", proto.TargetCloseTarget{
							TargetID: childID,
						}, nil)
					}()
				}
				continue
			}

			if msg.SessionID != s.sessionID {
				continue
			}

			switch msg.Method {
			case evDialog:
				var ev proto.PageJavascriptDialogOpening
				if !msg.Load(&ev) {
					continue
				}
				// Accept beforeunload so in-page navigations are not canceled;
				// dismiss alert/confirm/prompt dialogs cleanly (B-05).
				accept := ev.Type == proto.PageDialogTypeBeforeunload
				handlerWG.Add(1)
				go func() {
					defer handlerWG.Done()
					_ = callCDP(eventCtx, s.cdpClient, s.sessionID, proto.PageHandleJavaScriptDialog{
						Accept: accept,
					}, nil)
				}()

			case evFetchPaused:
				if !enableFetch {
					continue
				}
				var ev proto.FetchRequestPaused
				if !msg.Load(&ev) {
					continue
				}
				paused := &ev
				dispatchBounded(eventCtx, fetchSem, &handlerWG, func() {
					s.handleFetchRequestPaused(eventCtx, paused, blockedSet, targetOrigin, sameOriginHeaders, safeDialer, allowedHosts)
				})

			case evTargetAttached:
				if !s.needsWorkerStealth() {
					continue
				}
				var ev proto.TargetAttachedToTarget
				if !msg.Load(&ev) || !s.isOwnedWorkerTarget(&ev) {
					continue
				}
				workerSessID := ev.SessionID
				waitingForDebugger := ev.WaitingForDebugger
				dispatchWorkerStealthNonBlocking(eventCtx, workerSem, &handlerWG, func() {
					s.applyWorkerStealthOverrides(eventCtx, workerSessID, waitingForDebugger)
				})

			case evFetchAuth:
				if !hasAuth {
					continue
				}
				var ev proto.FetchAuthRequired
				if !msg.Load(&ev) {
					continue
				}
				attempt := 1
				if ev.AuthChallenge != nil && ev.AuthChallenge.Source == proto.FetchAuthChallengeSourceProxy {
					authMu.Lock()
					authTried[ev.RequestID]++
					attempt = authTried[ev.RequestID]
					authMu.Unlock()
				}
				resp := authChallengeResponse(ev.AuthChallenge, proxy, attempt)
				reqID := ev.RequestID
				handlerWG.Add(1)
				go func() {
					defer handlerWG.Done()
					_ = callCDP(eventCtx, s.cdpClient, s.sessionID, proto.FetchContinueWithAuth{
						RequestID:             reqID,
						AuthChallengeResponse: resp,
					}, nil)
				}()
			}
		}
		handlerWG.Wait()
	}()

	s.stopFetch = stopEvents
	s.fetchDone = eventsDone
	return nil
}

func (s *rodPageSession) handleFetchRequestPaused(
	ctx context.Context,
	e *proto.FetchRequestPaused,
	blockedSet map[proto.NetworkResourceType]struct{},
	targetOrigin string,
	sameOriginHeaders map[string]string,
	safeDialer *anansi.SafeDialer,
	allowedHosts []string,
) {
	if _, shouldBlock := blockedSet[e.ResourceType]; shouldBlock {
		_ = callCDP(ctx, s.cdpClient, s.sessionID, proto.FetchFailRequest{
			RequestID:   e.RequestID,
			ErrorReason: proto.NetworkErrorReasonBlockedByClient,
		}, nil)
		return
	}

	rawURL := ""
	if e.Request != nil {
		rawURL = e.Request.URL
	}

	isMainFrame := isMainFrameDocument(e, s.currentFrameID())
	if safeDialer != nil || (len(allowedHosts) > 0 && isMainFrame) {
		var hostList []string
		if isMainFrame {
			hostList = allowedHosts
		}
		if err := checkFetchRequestURL(ctx, rawURL, safeDialer, hostList); err != nil {
			if isMainFrame {
				s.recordMainFrameBlock(err)
			}
			_ = callCDP(ctx, s.cdpClient, s.sessionID, proto.FetchFailRequest{
				RequestID:   e.RequestID,
				ErrorReason: proto.NetworkErrorReasonBlockedByClient,
			}, nil)
			return
		}
	}

	contReq := proto.FetchContinueRequest{
		RequestID: e.RequestID,
	}
	if len(sameOriginHeaders) > 0 && targetOrigin != "" && e.Request != nil {
		reqOrigin, _ := anansi.CanonicalOrigin(rawURL)
		if isMainFrame && reqOrigin != targetOrigin {
			s.leftTargetOrigin.Store(true)
		}
		if reqOrigin == targetOrigin && !s.leftTargetOrigin.Load() {
			contReq.Headers = mergeFetchHeaders(e.Request.Headers, sameOriginHeaders)
		} else if stripped, changed := stripFetchHeaders(e.Request.Headers, sameOriginHeaders); changed {
			contReq.Headers = stripped
		}
	}

	_ = callCDP(ctx, s.cdpClient, s.sessionID, contReq, nil)
}

// isUnexpectedPopupTarget reports whether info describes an unexpected child
// popup page target belonging to s. In isolated incognito contexts every other
// page target in s.contextID is closed (even with rel="noopener"); in the
// shared default context fallback (s.contextID == ""), popup closing is gated
// strictly on OpenerID == s.targetID so concurrent sibling tabs never kill
// each other.
func (s *rodPageSession) isUnexpectedPopupTarget(info *proto.TargetTargetInfo) bool {
	if info == nil || info.Type != "page" || info.TargetID == "" || info.TargetID == s.targetID {
		return false
	}
	if s.contextID != "" {
		return info.BrowserContextID == s.contextID
	}
	return s.targetID != "" && info.OpenerID == s.targetID
}

func isMainFrameDocument(e *proto.FetchRequestPaused, pageFrameID proto.PageFrameID) bool {
	if e == nil || e.ResourceType != proto.NetworkResourceTypeDocument {
		return false
	}
	if e.FrameID != "" && pageFrameID != "" {
		return e.FrameID == pageFrameID
	}
	return true
}

func (s *rodPageSession) recordMainFrameBlock(err error) {
	if err == nil {
		return
	}
	s.blockMu.Lock()
	if s.blockErr == nil {
		s.blockErr = err
		if s.mainFrameBlockedCh != nil {
			close(s.mainFrameBlockedCh)
		}
	}
	s.blockMu.Unlock()
}

func (s *rodPageSession) mainFrameBlockErr() error {
	s.blockMu.Lock()
	defer s.blockMu.Unlock()
	return s.blockErr
}

// checkFetchRequestURL enforces strict HTTP(S) URL validation via
// anansi.ValidateHTTPURL, optional AllowedHosts matching via
// anansi.CheckAllowedHost, and optional SSRF host validation via safeDialer.
func checkFetchRequestURL(ctx context.Context, rawURL string, safeDialer *anansi.SafeDialer, allowedHosts []string) error {
	parsed, err := anansi.ValidateHTTPURL(rawURL)
	if err != nil {
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			return fmt.Errorf("rod: blocked request URL %q: %w: %w", anansi.RedactURL(rawURL), anansi.ErrBlockedAddress, err)
		}
		return fmt.Errorf("rod: blocked request URL %q: %w", anansi.RedactURL(rawURL), err)
	}
	if len(allowedHosts) > 0 {
		if err := anansi.CheckAllowedHost(parsed.Hostname(), allowedHosts); err != nil {
			return fmt.Errorf("rod: disallowed destination host %q: %w", parsed.Hostname(), err)
		}
	}
	if safeDialer != nil {
		if err := safeDialer.CheckHost(ctx, parsed.Hostname()); err != nil {
			return fmt.Errorf("rod: destination %q blocked: %w", anansi.RedactURL(rawURL), err)
		}
	}
	return nil
}

// authChallengeResponse chooses the CDP Fetch.continueWithAuth response for a
// Fetch.authRequired event. Proxy credentials are supplied ONLY for explicit
// Proxy challenges (HTTP 407) on the first attempt; origin Server challenges
// (HTTP 401) or missing/unknown challenge sources are immediately canceled so
// proxy credentials can never be exfiltrated to an origin server.
func authChallengeResponse(challenge *proto.FetchAuthChallenge, proxy *proxyConfig, attempt int) *proto.FetchAuthChallengeResponse {
	if challenge == nil ||
		challenge.Source != proto.FetchAuthChallengeSourceProxy ||
		proxy == nil ||
		(proxy.Username == "" && proxy.Password == "") ||
		attempt > 1 {
		return &proto.FetchAuthChallengeResponse{
			Response: proto.FetchAuthChallengeResponseResponseCancelAuth,
		}
	}
	return &proto.FetchAuthChallengeResponse{
		Response: proto.FetchAuthChallengeResponseResponseProvideCredentials,
		Username: proxy.Username,
		Password: proxy.Password,
	}
}
