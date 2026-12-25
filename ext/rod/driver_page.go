package rod

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	gorod "github.com/go-rod/rod"
	"github.com/go-rod/rod/lib/cdp"
	"github.com/go-rod/rod/lib/proto"
)

type rodPageSession struct {
	browser             *gorod.Browser
	cdpClient           *cdp.Client
	contextID           proto.BrowserBrowserContextID
	targetID            proto.TargetTargetID
	sessionID           proto.TargetSessionID
	frameID             proto.PageFrameID
	guardProxy          *ssrfGuardProxy
	closeTimeout        time.Duration
	maxFetchConcurrency int
	stealth             bool
	lightweightCDP      bool
	workerUAOverride    *proto.EmulationSetUserAgentOverride
	workerLocale        string

	isolatedMu          sync.Mutex
	isolatedCtxID       proto.RuntimeExecutionContextID
	isolatedUnsupported bool

	stopFetch               func()
	fetchDone               chan struct{}
	unregisterWorkerStealth func()
	leftTargetOrigin    atomic.Bool
	xhr                 *xhrCaptureState
	storageInitScriptID proto.PageScriptIdentifier

	blockMu            sync.Mutex
	blockErr           error
	mainFrameBlockedCh chan struct{}

	crashMu  sync.Mutex
	crashErr error
	crashCh  chan struct{}

	closeOnce sync.Once
	closeErr  error
}

type docResponse struct {
	RequestID  proto.NetworkRequestID
	StatusCode int
	URL        string
	Headers    http.Header
}

func (s *rodPageSession) Navigate(ctx context.Context, targetURL string, waitUntil WaitUntil) (navigationResult, error) {
	if crashErr := s.pageCrashErr(); crashErr != nil {
		return navigationResult{}, crashErr
	}
	s.resetIsolatedWorld()
	navCtx, cancelNav := s.withCrashCancel(ctx)
	defer cancelNav()

	if err := callCDP(navCtx, s.cdpClient, s.sessionID, proto.NetworkEnable{}, nil); err != nil &&
		!ignoreLightweightCDPError(s.lightweightCDP, "Network.enable", err) {
		if crashErr := s.checkOrRecordCrash(ctx, err); crashErr != nil {
			return navigationResult{}, crashErr
		}
		return navigationResult{}, fmt.Errorf("rod: enable Network domain: %w", err)
	}
	if err := callCDP(navCtx, s.cdpClient, s.sessionID, proto.PageEnable{}, nil); err != nil {
		if crashErr := s.checkOrRecordCrash(ctx, err); crashErr != nil {
			return navigationResult{}, crashErr
		}
		return navigationResult{}, fmt.Errorf("rod: enable Page domain: %w", err)
	}
	lifecycleEnabled := true
	if err := callCDP(navCtx, s.cdpClient, s.sessionID, proto.PageSetLifecycleEventsEnabled{Enabled: true}, nil); err != nil {
		if ignoreLightweightCDPError(s.lightweightCDP, "Page.setLifecycleEventsEnabled", err) {
			lifecycleEnabled = false
		} else {
			if crashErr := s.checkOrRecordCrash(ctx, err); crashErr != nil {
				return navigationResult{}, crashErr
			}
			return navigationResult{}, fmt.Errorf("rod: enable Page lifecycle events: %w", err)
		}
	}

	eventCtx, cancelEvents := context.WithCancel(navCtx)
	var (
		mu             sync.Mutex
		lifecycle      = make(map[proto.NetworkLoaderID]map[proto.PageLifecycleEventName]bool)
		docByLoader    = make(map[proto.NetworkLoaderID]docResponse)
		extraHeaders   = make(map[proto.NetworkRequestID]http.Header)
		activeLoaderID proto.NetworkLoaderID
		latestDoc      docResponse
		hasLatestDoc   bool
	)

	notifyCh := make(chan struct{}, 1)
	signal := func() {
		select {
		case notifyCh <- struct{}{}:
		default:
		}
	}

	msgs := s.browser.Context(eventCtx).Event()

	eventDone := make(chan struct{})
	go func() {
		defer close(eventDone)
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
			case "Network.responseReceived":
				var e proto.NetworkResponseReceived
				if !msg.Load(&e) || e.Response == nil {
					continue
				}
				if e.Type != proto.NetworkResourceTypeDocument {
					continue
				}
				if curFrame := s.currentFrameID(); e.FrameID != "" && curFrame != "" && e.FrameID != curFrame {
					continue
				}
				dr := docResponse{
					RequestID:  e.RequestID,
					StatusCode: e.Response.Status,
					URL:        e.Response.URL,
					Headers:    convertNetworkHeaders(e.Response.Headers),
				}
				mu.Lock()
				if e.LoaderID != "" {
					docByLoader[e.LoaderID] = dr
					activeLoaderID = e.LoaderID
				}
				latestDoc = dr
				hasLatestDoc = true
				mu.Unlock()
				signal()

			case "Network.responseReceivedExtraInfo":
				var e proto.NetworkResponseReceivedExtraInfo
				if !msg.Load(&e) || len(e.Headers) == 0 {
					continue
				}
				h := convertNetworkHeaders(e.Headers)
				mu.Lock()
				if existing, ok := extraHeaders[e.RequestID]; ok {
					copyHTTPHeaders(existing, h, nil)
				} else {
					extraHeaders[e.RequestID] = h
				}
				mu.Unlock()

			case "Page.frameNavigated":
				var e proto.PageFrameNavigated
				if !msg.Load(&e) || e.Frame == nil || e.Frame.ParentID != "" {
					continue
				}
				if e.Frame.ID != "" {
					s.setFrameID(e.Frame.ID)
				}
				if e.Frame.URL == "about:blank" || e.Frame.LoaderID == "" {
					continue
				}
				mu.Lock()
				activeLoaderID = e.Frame.LoaderID
				mu.Unlock()
				signal()

			case "Page.lifecycleEvent":
				var e proto.PageLifecycleEvent
				if !msg.Load(&e) {
					continue
				}
				if curFrame := s.currentFrameID(); e.FrameID != "" && curFrame != "" && e.FrameID != curFrame {
					continue
				}
				mu.Lock()
				byName := lifecycle[e.LoaderID]
				if byName == nil {
					byName = make(map[proto.PageLifecycleEventName]bool)
					lifecycle[e.LoaderID] = byName
				}
				byName[e.Name] = true
				if e.LoaderID != "" && e.Name == proto.PageLifecycleEventNameInit {
					activeLoaderID = e.LoaderID
				}
				mu.Unlock()
				signal()
			}
		}
	}()
	defer func() {
		cancelEvents()
		<-eventDone
	}()

	var navRes proto.PageNavigateResult
	err := callCDP(navCtx, s.cdpClient, s.sessionID, proto.PageNavigate{URL: targetURL}, &navRes)
	if blockErr := s.mainFrameBlockErr(); blockErr != nil {
		return navigationResult{}, blockErr
	}
	if crashErr := s.checkOrRecordCrash(ctx, err); crashErr != nil {
		return navigationResult{}, crashErr
	}
	if err != nil {
		return navigationResult{}, fmt.Errorf("rod: navigate %q: %w", anansi.RedactURL(targetURL), anansi.SanitizeURLError(err, targetURL))
	}
	if navRes.ErrorText != "" {
		if isBlockedNavigationError(navRes.ErrorText) {
			return navigationResult{}, fmt.Errorf("rod: navigate %q blocked (%s): %w", anansi.RedactURL(targetURL), navRes.ErrorText, anansi.ErrBlockedAddress)
		}
		if s.guardProxy != nil {
			if blockErr := s.guardProxy.blockErrForURL(targetURL); blockErr != nil {
				return navigationResult{}, blockErr
			}
		}
		return navigationResult{}, fmt.Errorf("rod: navigate %q failed: %s", anansi.RedactURL(targetURL), navRes.ErrorText)
	}

	if navRes.FrameID != "" {
		s.setFrameID(navRes.FrameID)
	}
	s.resetIsolatedWorld()

	mu.Lock()
	if activeLoaderID == "" {
		activeLoaderID = navRes.LoaderID
	}
	waitLoader := activeLoaderID
	mu.Unlock()

	targetEvents := lifecycleTargets(waitUntil)
	if lifecycleEnabled && waitLoader != "" {
		for {
			if blockErr := s.mainFrameBlockErr(); blockErr != nil {
				return navigationResult{}, blockErr
			}
			if crashErr := s.pageCrashErr(); crashErr != nil {
				return navigationResult{}, crashErr
			}
			mu.Lock()
			curLoader := activeLoaderID
			if curLoader == "" {
				curLoader = navRes.LoaderID
			}
			done := isLifecycleSatisfied(lifecycle[curLoader], targetEvents)
			mu.Unlock()
			if done {
				break
			}
			select {
			case <-notifyCh:
			case <-s.mainFrameBlockedCh:
				return navigationResult{}, s.mainFrameBlockErr()
			case <-s.crashCh:
				return navigationResult{}, s.pageCrashErr()
			case <-ctx.Done():
				return navigationResult{}, ctx.Err()
			}
		}
	}

	if blockErr := s.mainFrameBlockErr(); blockErr != nil {
		return navigationResult{}, blockErr
	}
	if crashErr := s.pageCrashErr(); crashErr != nil {
		return navigationResult{}, crashErr
	}

	mu.Lock()
	finalLoader := activeLoaderID
	if finalLoader == "" {
		finalLoader = navRes.LoaderID
	}
	doc, ok := docByLoader[finalLoader]
	if !ok && navRes.LoaderID != "" {
		doc, ok = docByLoader[navRes.LoaderID]
	}
	if !ok && hasLatestDoc {
		doc = latestDoc
		ok = true
	}
	var mergedHeaders http.Header
	if ok {
		mergedHeaders = doc.Headers.Clone()
		if mergedHeaders == nil {
			mergedHeaders = make(http.Header)
		}
		if extra, hasExtra := extraHeaders[doc.RequestID]; hasExtra {
			copyHTTPHeaders(mergedHeaders, extra, func(k string) bool {
				return len(mergedHeaders.Values(k)) > 0
			})
		}
	} else {
		mergedHeaders = make(http.Header)
	}
	mu.Unlock()

	finalURL := targetURL
	var infoRes proto.TargetGetTargetInfoResult
	if infoErr := callCDP(navCtx, s.cdpClient, "", proto.TargetGetTargetInfo{TargetID: s.targetID}, &infoRes); infoErr == nil && infoRes.TargetInfo != nil && infoRes.TargetInfo.URL != "" {
		finalURL = infoRes.TargetInfo.URL
	} else if ok && doc.URL != "" {
		finalURL = doc.URL
	}

	return navigationResult{
		FinalURL:   finalURL,
		StatusCode: doc.StatusCode,
		Headers:    mergedHeaders,
	}, nil
}

func (s *rodPageSession) HTML(ctx context.Context, maxBytes int64, truncate bool) (string, error) {
	if blockErr := s.mainFrameBlockErr(); blockErr != nil {
		return "", blockErr
	}
	if crashErr := s.pageCrashErr(); crashErr != nil {
		return "", crashErr
	}
	evalCtx, cancelEval := s.withCrashCancel(ctx)
	defer cancelEval()

	evalRes, err := s.evalJSInWorld(
		evalCtx,
		ctx,
		"extract rendered HTML",
		htmlExtractExpression(maxBytes, truncate),
		false,
		true,
	)
	if err != nil {
		return "", err
	}
	if evalRes.Result == nil {
		return "", nil
	}
	if evalRes.Result.Value.Get("tooLarge").Bool() {
		return "", &anansi.BodyTooLargeError{Limit: maxBytes}
	}
	return evalRes.Result.Value.Get("html").Str(), nil
}
