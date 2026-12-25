package rod

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	gorod "github.com/go-rod/rod"
	"github.com/go-rod/rod/lib/cdp"
	"github.com/go-rod/rod/lib/proto"
)

type recordedCDPCall struct {
	SessionID string
	Method    string
	Params    json.RawMessage
}

type mockCDPRequest struct {
	ID        int             `json:"id"`
	SessionID string          `json:"sessionId,omitempty"`
	Method    string          `json:"method"`
	Params    json.RawMessage `json:"params,omitempty"`
}

type mockCDPResponse struct {
	ID        int        `json:"id"`
	SessionID string     `json:"sessionId,omitempty"`
	Result    any        `json:"result,omitempty"`
	Error     *cdp.Error `json:"error,omitempty"`
}

type mockCDPEvent struct {
	SessionID string `json:"sessionId,omitempty"`
	Method    string `json:"method"`
	Params    any    `json:"params,omitempty"`
}

// mockCDPServer implements cdp.WebSocketable in-memory so rodBrowserDriver and
// rodPageSession can be tested end-to-end with zero network sockets or browser
// binaries.
type mockCDPServer struct {
	handler func(req mockCDPRequest, emit func(mockCDPEvent)) (any, *cdp.Error)

	mu        sync.Mutex
	calls     []recordedCDPCall
	outCh     chan []byte
	closeCh   chan struct{}
	closeOnce sync.Once
}

func newMockCDPServer(handler func(req mockCDPRequest, emit func(mockCDPEvent)) (any, *cdp.Error)) *mockCDPServer {
	return &mockCDPServer{
		handler: handler,
		outCh:   make(chan []byte, 128),
		closeCh: make(chan struct{}),
	}
}

func (m *mockCDPServer) Send(data []byte) error {
	var req mockCDPRequest
	if err := json.Unmarshal(data, &req); err != nil {
		return err
	}
	m.mu.Lock()
	m.calls = append(m.calls, recordedCDPCall{
		SessionID: req.SessionID,
		Method:    req.Method,
		Params:    append(json.RawMessage(nil), req.Params...),
	})
	m.mu.Unlock()

	emit := func(ev mockCDPEvent) {
		b, err := json.Marshal(ev)
		if err != nil {
			return
		}
		select {
		case m.outCh <- b:
		case <-m.closeCh:
		}
	}

	var (
		res    any
		cdpErr *cdp.Error
	)
	if m.handler != nil {
		res, cdpErr = m.handler(req, emit)
	} else {
		res = map[string]any{}
	}
	if res == nil && cdpErr == nil {
		res = map[string]any{}
	}
	resp := mockCDPResponse{
		ID:        req.ID,
		SessionID: req.SessionID,
		Result:    res,
		Error:     cdpErr,
	}
	b, err := json.Marshal(resp)
	if err != nil {
		return err
	}
	select {
	case m.outCh <- b:
		return nil
	case <-m.closeCh:
		return io.EOF
	}
}

func (m *mockCDPServer) Read() ([]byte, error) {
	select {
	case msg := <-m.outCh:
		return msg, nil
	case <-m.closeCh:
		return nil, io.EOF
	}
}

func (m *mockCDPServer) Close() {
	m.closeOnce.Do(func() {
		close(m.closeCh)
	})
}

func (m *mockCDPServer) recordedCalls() []recordedCDPCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]recordedCDPCall, len(m.calls))
	copy(out, m.calls)
	return out
}

func newMockCDPDriver(t *testing.T, lightweight bool, handler func(req mockCDPRequest, emit func(mockCDPEvent)) (any, *cdp.Error)) (*rodBrowserDriver, *mockCDPServer) {
	t.Helper()
	srv := newMockCDPServer(handler)
	browserCtx, cancelBrowser := context.WithCancel(context.Background())
	client := cdp.New().Start(srv)
	browser := gorod.New().Client(client).NoDefaultDevice().Context(browserCtx)
	if err := browser.Connect(); err != nil {
		cancelBrowser()
		srv.Close()
		t.Fatalf("mock browser.Connect: %v", err)
	}
	drv := &rodBrowserDriver{
		browser:        browser,
		cdpClient:      client,
		stopBrowser:    func() { cancelBrowser(); srv.Close() },
		closeTimeout:   time.Second,
		remote:         true,
		lightweightCDP: lightweight,
	}
	t.Cleanup(func() {
		_ = drv.Close(context.Background())
	})
	return drv, srv
}

type staticDriverFactory struct {
	driver browserDriver
}

func (f *staticDriverFactory) Launch(context.Context) (browserDriver, error) {
	return f.driver, nil
}

func defaultMockCDPHandler(
	override func(req mockCDPRequest, emit func(mockCDPEvent)) (handled bool, res any, cdpErr *cdp.Error),
) func(req mockCDPRequest, emit func(mockCDPEvent)) (any, *cdp.Error) {
	return func(req mockCDPRequest, emit func(mockCDPEvent)) (any, *cdp.Error) {
		if override != nil {
			if handled, res, cdpErr := override(req, emit); handled {
				return res, cdpErr
			}
		}
		switch req.Method {
		case "Target.createBrowserContext":
			return proto.TargetCreateBrowserContextResult{BrowserContextID: "ctx-1"}, nil
		case "Target.createTarget":
			return proto.TargetCreateTargetResult{TargetID: "target-1"}, nil
		case "Target.attachToTarget":
			return proto.TargetAttachToTargetResult{SessionID: "sess-1"}, nil
		case "Target.getTargetInfo":
			return proto.TargetGetTargetInfoResult{
				TargetInfo: &proto.TargetTargetInfo{
					TargetID: "target-1",
					URL:      "https://example.com/rendered",
				},
			}, nil
		case "Page.navigate":
			var p proto.PageNavigate
			_ = json.Unmarshal(req.Params, &p)
			emit(mockCDPEvent{
				SessionID: req.SessionID,
				Method:    "Network.responseReceived",
				Params: proto.NetworkResponseReceived{
					RequestID: "req-1",
					LoaderID:  "loader-1",
					FrameID:   "target-1",
					Type:      proto.NetworkResourceTypeDocument,
					Response: &proto.NetworkResponse{
						URL:    p.URL,
						Status: http.StatusOK,
					},
				},
			})
			emit(mockCDPEvent{
				SessionID: req.SessionID,
				Method:    "Page.lifecycleEvent",
				Params: proto.PageLifecycleEvent{
					FrameID:  "target-1",
					LoaderID: "loader-1",
					Name:     proto.PageLifecycleEventNameLoad,
				},
			})
			return proto.PageNavigateResult{FrameID: "target-1", LoaderID: "loader-1"}, nil
		case "Page.createIsolatedWorld":
			return proto.PageCreateIsolatedWorldResult{ExecutionContextID: 42}, nil
		case "Runtime.evaluate":
			return map[string]any{
				"result": map[string]any{
					"type":  "object",
					"value": map[string]any{"tooLarge": false, "html": "<html><body>ok</body></html>"},
				},
			}, nil
		default:
			return map[string]any{}, nil
		}
	}
}

func TestPRE_StealthScriptLaunchArgsAndExecutableOrder(t *testing.T) {
	// 1. Stealth init script omits webdriver, fakePlugins, permissions.query,
	// Navigator.prototype.language(s) JS getters, and hollow chrome.runtime = {},
	// defining window.chrome only when absent with enumerable: true.
	for _, script := range []string{defaultStealthScript, buildStealthScript("en-US"), buildStealthScript("fr-FR")} {
		for _, forbidden := range []string{
			"webdriver",
			"fakePlugins",
			"navigator.plugins",
			"permissions.query",
			"Navigator.prototype",
			"navigator.languages",
			"chrome.runtime",
			"runtime:",
		} {
			if strings.Contains(script, forbidden) {
				t.Fatalf("stealth script must not contain %q:\n%s", forbidden, script)
			}
		}
		if !strings.Contains(script, "window.chrome") || !strings.Contains(script, "enumerable: true") {
			t.Fatalf("stealth script missing enumerable window.chrome guard:\n%s", script)
		}
	}

	// 2. Stealth launch args omit benchmark/test flags and include aligned --window-size + AutomationControlled.
	cfgStealth := DefaultConfig()
	cfgStealth.Stealth = true
	cfgStealth.Viewport = Viewport{Width: 1440, Height: 900}
	cfgStealth.normalize()
	stealthArgs := buildChromiumArgs(cfgStealth, "/tmp/anansi-stealth")

	if !slices.Contains(stealthArgs, "--disable-blink-features=AutomationControlled") {
		t.Fatalf("stealth args missing --disable-blink-features=AutomationControlled: %v", stealthArgs)
	}
	if !slices.Contains(stealthArgs, "--window-size=1440,988") {
		t.Fatalf("stealth args missing aligned --window-size=1440,988: %v", stealthArgs)
	}
	for _, forbidden := range []string{"--metrics-recording-only", "--disable-ipc-flooding-protection"} {
		if slices.Contains(stealthArgs, forbidden) {
			t.Fatalf("stealth args must omit %q: %v", forbidden, stealthArgs)
		}
	}

	// Non-stealth mode retains compatibility flags and default aligned window size (1366x(768+88)).
	cfgDefault := DefaultConfig()
	cfgDefault.normalize()
	defaultArgs := buildChromiumArgs(cfgDefault, "/tmp/anansi-default")
	if !slices.Contains(defaultArgs, "--window-size=1366,856") {
		t.Fatalf("default args missing --window-size=1366,856: %v", defaultArgs)
	}
	if !slices.Contains(defaultArgs, "--metrics-recording-only") || !slices.Contains(defaultArgs, "--disable-ipc-flooding-protection") {
		t.Fatalf("non-stealth args missing expected flags: %v", defaultArgs)
	}

	// Mobile viewport omits desktop chrome bar height offset.
	cfgMobile := DefaultConfig()
	cfgMobile.Viewport = Viewport{Width: 390, Height: 844, Mobile: true}
	cfgMobile.normalize()
	mobileArgs := buildChromiumArgs(cfgMobile, "/tmp/anansi-mobile")
	if !slices.Contains(mobileArgs, "--window-size=390,844") {
		t.Fatalf("mobile args missing --window-size=390,844: %v", mobileArgs)
	}

	// 3. Official Chrome binaries are preferred before stripped open-source chromium.
	idxGoogleChrome := slices.Index(chromiumExecutableCandidates, "google-chrome")
	idxGoogleStable := slices.Index(chromiumExecutableCandidates, "google-chrome-stable")
	idxChromium := slices.Index(chromiumExecutableCandidates, "chromium")
	if idxGoogleChrome < 0 || idxGoogleStable < 0 || idxChromium < 0 {
		t.Fatalf("unexpected candidate list: %v", chromiumExecutableCandidates)
	}
	if idxGoogleChrome > idxChromium || idxGoogleStable > idxChromium {
		t.Fatalf("expected google-chrome / google-chrome-stable before chromium, got %v", chromiumExecutableCandidates)
	}
}

func TestPRE_ProfileFilteringAndCoherentEmulationUAOverride(t *testing.T) {
	// 1. Non-Chromium profiles (Firefox, Safari, Crawler, iOS CriOS) do NOT overwrite Chromium's UA.
	nonChromium := append(
		anansi.BuiltinProfiles(anansi.CategoryFirefox, anansi.CategorySafari, anansi.CategoryCrawler),
		func() anansi.BrowserProfile {
			for _, p := range anansi.BuiltinProfiles(anansi.CategoryMobileChrome) {
				if p.OS == "ios" {
					return p
				}
			}
			t.Fatal("missing ios chrome profile")
			return anansi.BrowserProfile{}
		}(),
	)
	for _, prof := range nonChromium {
		p := prof
		drv, srv := newMockCDPDriver(t, false, defaultMockCDPHandler(nil))
		dl := NewRenderDownloader(withBrowserFactory(&staticDriverFactory{driver: drv}))
		req := anansi.NewRequest("https://example.com/", anansi.WithHeader("User-Agent", p.UA))
		if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: req, Profile: &p}); err != nil {
			t.Fatalf("Download(%s) failed: %v", p.Name, err)
		}
		for _, c := range srv.recordedCalls() {
			if c.Method == "Emulation.setUserAgentOverride" || c.Method == "Network.setUserAgentOverride" {
				t.Fatalf("non-Chromium profile %q (%s) must not call %s: %s", p.Name, p.Browser, c.Method, string(c.Params))
			}
		}
		_ = dl.Close()
	}

	// 2. Chromium profiles populate Emulation.setUserAgentOverride with coherent Platform + UserAgentMetadata.
	wantPlatforms := map[string]string{
		"windows": "Win32",
		"macos":   "MacIntel",
		"linux":   "Linux x86_64",
		"android": "Linux armv8l",
	}
	profiles := append(
		anansi.BuiltinProfiles(anansi.CategoryChrome, anansi.CategoryEdge),
		func() anansi.BrowserProfile {
			for _, p := range anansi.BuiltinProfiles(anansi.CategoryMobileChrome) {
				if p.OS == "android" {
					return p
				}
			}
			t.Fatal("missing android chrome profile")
			return anansi.BrowserProfile{}
		}(),
	)
	seenOS := make(map[string]bool)
	for _, prof := range profiles {
		p := prof
		if seenOS[p.OS+"-"+p.Browser.String()] {
			continue
		}
		seenOS[p.OS+"-"+p.Browser.String()] = true

		drv, srv := newMockCDPDriver(t, false, defaultMockCDPHandler(nil))
		dl := NewRenderDownloader(withBrowserFactory(&staticDriverFactory{driver: drv}))
		req := anansi.NewRequest("https://example.com/")
		if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: req, Profile: &p}); err != nil {
			t.Fatalf("Download(%s) failed: %v", p.Name, err)
		}

		var got *proto.EmulationSetUserAgentOverride
		for _, c := range srv.recordedCalls() {
			if c.Method == "Emulation.setUserAgentOverride" {
				var v proto.EmulationSetUserAgentOverride
				if err := json.Unmarshal(c.Params, &v); err != nil {
					t.Fatalf("unmarshal Emulation.setUserAgentOverride: %v", err)
				}
				got = &v
			}
		}
		if got == nil {
			t.Fatalf("profile %s did not send Emulation.setUserAgentOverride", p.Name)
		}
		if got.UserAgent != p.UA {
			t.Fatalf("profile %s UserAgent = %q, want %q", p.Name, got.UserAgent, p.UA)
		}
		if got.Platform != wantPlatforms[p.OS] {
			t.Fatalf("profile %s Platform = %q, want %q", p.Name, got.Platform, wantPlatforms[p.OS])
		}
		if got.UserAgentMetadata == nil {
			t.Fatalf("profile %s missing UserAgentMetadata", p.Name)
		}
		md := got.UserAgentMetadata
		if len(md.Brands) != 3 || len(md.FullVersionList) != 3 {
			t.Fatalf("profile %s Brands/FullVersionList len = %d/%d, want 3/3", p.Name, len(md.Brands), len(md.FullVersionList))
		}
		if md.FullVersion != p.Version {
			t.Fatalf("profile %s FullVersion = %q, want %q", p.Name, md.FullVersion, p.Version)
		}
		if wantMobile := (p.OS == "android"); md.Mobile != wantMobile {
			t.Fatalf("profile %s Mobile = %v, want %v", p.Name, md.Mobile, wantMobile)
		}
		if p.OS == "android" && md.Model == "" {
			t.Fatalf("profile %s expected non-empty android Model", p.Name)
		}
		_ = dl.Close()
	}

	// 3. Fallback from Emulation.setUserAgentOverride (-32601) to Network.setUserAgentOverride.
	drvFallback, srvFallback := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			if req.Method == "Emulation.setUserAgentOverride" {
				return true, nil, &cdp.Error{Code: -32601, Message: "'Emulation.setUserAgentOverride' wasn't found"}
			}
			return false, nil, nil
		},
	))
	dlFallback := NewRenderDownloader(withBrowserFactory(&staticDriverFactory{driver: drvFallback}))
	chromeProf := anansi.BuiltinProfiles(anansi.CategoryChrome)[0]
	if _, err := dlFallback.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/"),
		Profile: &chromeProf,
	}); err != nil {
		t.Fatalf("Download with Emulation.setUserAgentOverride fallback failed: %v", err)
	}
	var sawNetworkUA bool
	for _, c := range srvFallback.recordedCalls() {
		if c.Method == "Network.setUserAgentOverride" {
			sawNetworkUA = true
		}
	}
	if !sawNetworkUA {
		t.Fatal("expected fallback to Network.setUserAgentOverride when Emulation.setUserAgentOverride returns -32601")
	}
	_ = dlFallback.Close()
}

func TestPRE_IsolatedWorldFallbackStaleRetryAndStealthClick(t *testing.T) {
	// 1. Internal HTML / WaitSelector / Click / Fill / Scroll use isolated world; ActionEval stays in main world.
	var (
		mu             sync.Mutex
		isolatedCalls  int
		evalContexts   []proto.RuntimeExecutionContextID
		evalExprs      []string
		mouseEvents    []proto.InputDispatchMouseEvent
		failFirstCtx42 = true
	)
	drv, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Page.createIsolatedWorld":
				var p proto.PageCreateIsolatedWorld
				_ = json.Unmarshal(req.Params, &p)
				if p.WorldName != isolatedWorldName {
					t.Errorf("WorldName = %q, want %q", p.WorldName, isolatedWorldName)
				}
				mu.Lock()
				isolatedCalls++
				ctxID := proto.RuntimeExecutionContextID(41 + isolatedCalls)
				mu.Unlock()
				return true, proto.PageCreateIsolatedWorldResult{ExecutionContextID: ctxID}, nil
			case "Runtime.evaluate":
				var p proto.RuntimeEvaluate
				_ = json.Unmarshal(req.Params, &p)
				mu.Lock()
				if failFirstCtx42 && p.ContextID == 42 && strings.Contains(p.Expression, "scrollIntoView") && strings.Contains(p.Expression, "getBoundingClientRect") {
					// Simulate stale execution context after in-page navigation on click.
					failFirstCtx42 = false
					mu.Unlock()
					return true, nil, &cdp.Error{Code: -32000, Message: "Cannot find context with specified id"}
				}
				evalContexts = append(evalContexts, p.ContextID)
				evalExprs = append(evalExprs, p.Expression)
				mu.Unlock()

				switch {
				case strings.Contains(p.Expression, "document.querySelector") && strings.Contains(p.Expression, "!== null"):
					return true, map[string]any{"result": map[string]any{"type": "boolean", "value": true}}, nil
				case strings.Contains(p.Expression, "getBoundingClientRect"):
					return true, map[string]any{"result": map[string]any{"type": "object", "value": map[string]any{
						"found": true, "useMouse": true, "x": 150.0, "y": 120.0, "width": 100.0, "height": 40.0,
					}}}, nil
				case strings.Contains(p.Expression, "dispatchEvent"):
					return true, map[string]any{"result": map[string]any{"type": "object", "value": map[string]any{
						"found": true, "unsupported": false,
					}}}, nil
				case strings.Contains(p.Expression, "scrollBy"):
					return true, map[string]any{"result": map[string]any{"type": "object", "value": map[string]any{"found": true}}}, nil
				case strings.Contains(p.Expression, "window.__pageGlobal"):
					return true, map[string]any{"result": map[string]any{"type": "string", "value": "ok"}}, nil
				default:
					return true, map[string]any{"result": map[string]any{"type": "object", "value": map[string]any{
						"tooLarge": false, "html": "<html><body>isolated</body></html>",
					}}}, nil
				}
			case "Input.dispatchMouseEvent":
				var ev proto.InputDispatchMouseEvent
				_ = json.Unmarshal(req.Params, &ev)
				mu.Lock()
				mouseEvents = append(mouseEvents, ev)
				mu.Unlock()
				return true, map[string]any{}, nil
			}
			return false, nil, nil
		},
	))

	dl := NewRenderDownloader(withBrowserFactory(&staticDriverFactory{driver: drv}), WithStealth(true))
	defer dl.Close()

	req := anansi.NewRequest("https://example.com/")
	if err := req.SetMeta(RenderSpecMetaKey, RenderSpec{
		WaitSelector: "#ready",
		Actions: []RenderAction{
			{Type: ActionClick, Selector: "#btn"},
			{Type: ActionFill, Selector: "#input", Value: "hello"},
			{Type: ActionScroll, Selector: "#list", ScrollY: 200},
			{Type: ActionEval, Script: "window.__pageGlobal = 1;"},
		},
	}); err != nil {
		t.Fatalf("SetMeta: %v", err)
	}

	resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if resp.Text() != "<html><body>isolated</body></html>" {
		t.Fatalf("HTML = %q", resp.Text())
	}

	mu.Lock()
	defer mu.Unlock()
	if isolatedCalls != 2 {
		t.Fatalf("Page.createIsolatedWorld calls = %d, want 2 (initial + stale-context recovery)", isolatedCalls)
	}
	// Expect 6 successful evaluations: WaitSelector (42), Click (43 after stale retry), Fill (43), Scroll (43), ActionEval (0!), HTML (43).
	if len(evalContexts) != 6 {
		t.Fatalf("evalContexts = %v (exprs=%d), want 6", evalContexts, len(evalExprs))
	}
	if evalContexts[0] != 42 || evalContexts[1] != 43 || evalContexts[2] != 43 || evalContexts[3] != 43 || evalContexts[4] != 0 || evalContexts[5] != 43 {
		t.Fatalf("unexpected execution contexts: got %v, want [42 43 43 43 0 43]", evalContexts)
	}
	if len(mouseEvents) != 3 {
		t.Fatalf("mouseEvents len = %d, want 3", len(mouseEvents))
	}
	// Stealth jitter stays strictly inside [150-6, 150+6] x [120-6, 120+6] and avoids exact center.
	dx := math.Abs(mouseEvents[1].X - 150.0)
	dy := math.Abs(mouseEvents[1].Y - 120.0)
	if dx < 0.5 || dx > 6.0 || dy < 0.5 || dy > 6.0 {
		t.Fatalf("stealth click coords (%v, %v) outside expected jitter bounds around (150, 120)", mouseEvents[1].X, mouseEvents[1].Y)
	}

	// 2. Graceful fallback to main world when Page.createIsolatedWorld returns -32601.
	var (
		fbMu              sync.Mutex
		fbCreateWorldHits int
		fbEvalContexts    []proto.RuntimeExecutionContextID
	)
	drvFB, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Page.createIsolatedWorld":
				fbMu.Lock()
				fbCreateWorldHits++
				fbMu.Unlock()
				return true, nil, &cdp.Error{Code: -32601, Message: "'Page.createIsolatedWorld' wasn't found"}
			case "Runtime.evaluate":
				var p proto.RuntimeEvaluate
				_ = json.Unmarshal(req.Params, &p)
				fbMu.Lock()
				fbEvalContexts = append(fbEvalContexts, p.ContextID)
				fbMu.Unlock()
				if strings.Contains(p.Expression, "!== null") {
					return true, map[string]any{"result": map[string]any{"type": "boolean", "value": true}}, nil
				}
				return true, map[string]any{"result": map[string]any{"type": "object", "value": map[string]any{
					"tooLarge": false, "html": "<html><body>fallback</body></html>",
				}}}, nil
			}
			return false, nil, nil
		},
	))
	dlFB := NewRenderDownloader(withBrowserFactory(&staticDriverFactory{driver: drvFB}))
	defer dlFB.Close()
	reqFB := anansi.NewRequest("https://example.com/")
	_ = reqFB.SetMeta(RenderSpecMetaKey, RenderSpec{WaitSelector: "#ok"})
	respFB, err := dlFB.Download(context.Background(), &anansi.Attempt{Request: reqFB})
	if err != nil {
		t.Fatalf("Download with unsupported Page.createIsolatedWorld failed: %v", err)
	}
	if respFB.Text() != "<html><body>fallback</body></html>" {
		t.Fatalf("fallback HTML = %q", respFB.Text())
	}
	fbMu.Lock()
	defer fbMu.Unlock()
	if fbCreateWorldHits != 1 {
		t.Fatalf("Page.createIsolatedWorld hits = %d, want 1 (cached unsupported)", fbCreateWorldHits)
	}
	for _, id := range fbEvalContexts {
		if id != 0 {
			t.Fatalf("expected main-world ContextID 0 on fallback, got %v", fbEvalContexts)
		}
	}
}

func TestPRE_DeviceMetricsIncludesScreenWidthAndHeight(t *testing.T) {
	cases := []struct {
		name        string
		vp          Viewport
		wantScreenW int
		wantScreenH int
	}{
		{name: "desktop", vp: Viewport{Width: 1440, Height: 900}, wantScreenW: 1440, wantScreenH: 988},
		{name: "mobile", vp: Viewport{Width: 390, Height: 844, Mobile: true}, wantScreenW: 390, wantScreenH: 844},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			drv, srv := newMockCDPDriver(t, false, defaultMockCDPHandler(nil))
			dl := NewRenderDownloader(
				withBrowserFactory(&staticDriverFactory{driver: drv}),
				WithViewport(tc.vp),
			)
			defer dl.Close()

			if _, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest("https://example.com/"),
			}); err != nil {
				t.Fatalf("Download failed: %v", err)
			}

			var got *proto.EmulationSetDeviceMetricsOverride
			for _, c := range srv.recordedCalls() {
				if c.Method == "Emulation.setDeviceMetricsOverride" {
					var m proto.EmulationSetDeviceMetricsOverride
					if err := json.Unmarshal(c.Params, &m); err != nil {
						t.Fatalf("unmarshal Emulation.setDeviceMetricsOverride: %v", err)
					}
					got = &m
				}
			}
			if got == nil {
				t.Fatal("missing Emulation.setDeviceMetricsOverride call")
			}
			if got.ScreenWidth == nil || got.ScreenHeight == nil {
				t.Fatalf("ScreenWidth/ScreenHeight must be populated: %+v", got)
			}
			if *got.ScreenWidth != tc.wantScreenW || *got.ScreenHeight != tc.wantScreenH {
				t.Fatalf("ScreenWidth/Height = %dx%d, want %dx%d", *got.ScreenWidth, *got.ScreenHeight, tc.wantScreenW, tc.wantScreenH)
			}
		})
	}
}

func TestPRE_LightweightCDPToleratesUnsupportedOptionalDomainsWithoutWeakeningSecurity(t *testing.T) {
	unsupportedOptional := map[string]bool{
		"Target.createBrowserContext":           true,
		"Browser.setDownloadBehavior":           true,
		"Inspector.enable":                      true,
		"Emulation.setDeviceMetricsOverride":    true,
		"Emulation.setLocaleOverride":           true,
		"Emulation.setTimezoneOverride":         true,
		"Emulation.setUserAgentOverride":        true,
		"Network.setUserAgentOverride":          true,
		"Page.addScriptToEvaluateOnNewDocument": true,
		"Page.setLifecycleEventsEnabled":        true,
		"Page.createIsolatedWorld":              true,
		"Network.enable":                        true,
		"Fetch.enable":                          true,
	}

	lightpandaHandler := defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			if unsupportedOptional[req.Method] {
				return true, nil, &cdp.Error{
					Code:    -32601,
					Message: "'" + req.Method + "' wasn't found",
				}
			}
			if req.Method == "Page.navigate" {
				return true, proto.PageNavigateResult{FrameID: "target-1", LoaderID: "loader-1"}, nil
			}
			return false, nil, nil
		},
	)

	// 1. Default (LightweightCDP=false) fails fast on -32601.
	drvStrict, _ := newMockCDPDriver(t, false, lightpandaHandler)
	dlStrict := NewRenderDownloader(withBrowserFactory(&staticDriverFactory{driver: drvStrict}))
	defer dlStrict.Close()
	if _, err := dlStrict.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/"),
	}); err == nil {
		t.Fatal("expected strict mode (LightweightCDP=false) to fail on -32601")
	}

	// 2. WithLightweightCDP(true) degrades optional domains gracefully and completes Download.
	drvLight, _ := newMockCDPDriver(t, true, lightpandaHandler)
	dlLight := NewRenderDownloader(
		withBrowserFactory(&staticDriverFactory{driver: drvLight}),
		WithLightweightCDP(true),
		WithStealth(true),
		WithLocale("en-US"),
		WithTimezone("UTC"),
		WithUserAgent("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36"),
	)
	defer dlLight.Close()
	if !dlLight.cfg.LightweightCDP {
		t.Fatal("expected WithLightweightCDP(true) to set cfg.LightweightCDP")
	}
	resp, err := dlLight.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/light"),
	})
	if err != nil {
		t.Fatalf("LightweightCDP Download failed: %v", err)
	}
	if resp.Text() != "<html><body>ok</body></html>" {
		t.Fatalf("LightweightCDP HTML = %q", resp.Text())
	}

	// 3. Security boundaries NEVER weaken under WithLightweightCDP(true):
	// (a) AllowedHosts still rejects disallowed origins up front.
	drvSec, _ := newMockCDPDriver(t, true, lightpandaHandler)
	dlAllowed := NewRenderDownloader(
		withBrowserFactory(&staticDriverFactory{driver: drvSec}),
		WithLightweightCDP(true),
		WithAllowedHosts("allowed.example"),
	)
	defer dlAllowed.Close()
	if _, err := dlAllowed.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://evil.example/"),
	}); !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("AllowedHosts under LightweightCDP err = %v, want ErrHostNotAllowed", err)
	}
	// (b) AllowedHosts for an allowed URL still fails closed when Fetch.enable is unsupported.
	if _, err := dlAllowed.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://allowed.example/"),
	}); err == nil {
		t.Fatal("expected AllowedHosts + LightweightCDP to fail closed when Fetch.enable returns -32601")
	}

	// (c) BlockPrivateIPs/SafeDialer still blocks private IPs and never weakens BrowserContext/Fetch isolation.
	drvSSRF, _ := newMockCDPDriver(t, true, lightpandaHandler)
	dlSSRF := NewRenderDownloader(
		withBrowserFactory(&staticDriverFactory{driver: drvSSRF}),
		WithLightweightCDP(true),
		WithBlockPrivateIPs(true),
	)
	defer dlSSRF.Close()
	if _, err := dlSSRF.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("http://169.254.169.254/latest/meta-data/"),
	}); !errors.Is(err, anansi.ErrBlockedAddress) {
		t.Fatalf("BlockPrivateIPs under LightweightCDP err = %v, want ErrBlockedAddress", err)
	}

	// (d) SafeDialer allowing public/loopback target still fails closed if Target.createBrowserContext is unsupported.
	drvSSRFFail, _ := newMockCDPDriver(t, true, lightpandaHandler)
	dlSSRFFail := NewRenderDownloader(
		withBrowserFactory(&staticDriverFactory{driver: drvSSRFFail}),
		WithLightweightCDP(true),
		WithSafeDialer(anansi.NewSafeDialer(anansi.WithAllowLoopback(true))),
	)
	defer dlSSRFFail.Close()
	if _, err := dlSSRFFail.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("http://127.0.0.1:8080/"),
	}); err == nil {
		t.Fatal("expected SafeDialer + LightweightCDP to fail closed when Target.createBrowserContext is unsupported")
	}
}

func TestPRE_ParseSecCHUABrandsMatchesSSOTChromiumSecCHUA(t *testing.T) {
	for _, major := range []string{"131", "132", "134", "144", "146", "150"} {
		full := major + ".0.7000.1"
		secCHUA, fullList := anansi.ChromiumSecCHUA("Google Chrome", major, full)
		brands := parseSecCHUABrands(secCHUA)
		fullBrands := parseSecCHUABrands(fullList)
		if len(brands) != 3 || len(fullBrands) != 3 {
			t.Fatalf("major=%s parsed len=%d/%d, want 3/3 (%q / %q)", major, len(brands), len(fullBrands), secCHUA, fullList)
		}
		var sawChrome, sawChromium bool
		for i, b := range brands {
			if b.Brand == "Google Chrome" && b.Version == major {
				sawChrome = true
			}
			if b.Brand == "Chromium" && b.Version == major {
				sawChromium = true
			}
			if fullBrands[i].Brand != b.Brand {
				t.Fatalf("major=%s brand order mismatch at %d: %q vs %q", major, i, b.Brand, fullBrands[i].Brand)
			}
		}
		if !sawChrome || !sawChromium {
			t.Fatalf("major=%s missing expected brands in %+v", major, brands)
		}
	}
}

func TestPR14_LightweightCDPSiblingIsolationAndAuthFailClosed(t *testing.T) {
	// (a) Two concurrent sessions with contextID == "" do NOT close each other's
	// target, while a popup with OpenerID == s.targetID IS closed.
	var (
		mu         sync.Mutex
		nextID     int
		closedIDs  []proto.TargetTargetID
		emitTarget func(mockCDPEvent)
		popupCh    = make(chan proto.TargetTargetID, 4)
	)
	drv, _ := newMockCDPDriver(t, true, defaultMockCDPHandler(
		func(req mockCDPRequest, emit func(mockCDPEvent)) (bool, any, *cdp.Error) {
			mu.Lock()
			emitTarget = emit
			mu.Unlock()
			switch req.Method {
			case "Target.createBrowserContext":
				return true, nil, &cdp.Error{Code: -32601, Message: "'Target.createBrowserContext' wasn't found"}
			case "Target.createTarget":
				mu.Lock()
				nextID++
				tid := proto.TargetTargetID("tab-" + string(rune('0'+nextID)))
				mu.Unlock()
				// Announce the newly created sibling tab to all browser-level listeners.
				emit(mockCDPEvent{
					Method: "Target.targetCreated",
					Params: proto.TargetTargetCreated{
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         tid,
							Type:             "page",
							BrowserContextID: "",
							OpenerID:         "",
						},
					},
				})
				return true, proto.TargetCreateTargetResult{TargetID: tid}, nil
			case "Target.attachToTarget":
				var p proto.TargetAttachToTarget
				_ = json.Unmarshal(req.Params, &p)
				return true, proto.TargetAttachToTargetResult{SessionID: proto.TargetSessionID("sess-" + string(p.TargetID))}, nil
			case "Target.closeTarget":
				var p proto.TargetCloseTarget
				_ = json.Unmarshal(req.Params, &p)
				mu.Lock()
				closedIDs = append(closedIDs, p.TargetID)
				mu.Unlock()
				select {
				case popupCh <- p.TargetID:
				default:
				}
				return true, map[string]any{}, nil
			}
			return false, nil, nil
		},
	))

	s1, err := drv.NewIncognitoSession(context.Background(), sessionOptions{TargetURL: "https://example.com/1"})
	if err != nil {
		t.Fatalf("NewIncognitoSession(s1) failed: %v", err)
	}
	s2, err := drv.NewIncognitoSession(context.Background(), sessionOptions{TargetURL: "https://example.com/2"})
	if err != nil {
		_ = s1.Close(context.Background())
		t.Fatalf("NewIncognitoSession(s2) failed: %v", err)
	}

	// Emit a popup explicitly opened by s1 (tab-1).
	mu.Lock()
	emitFn := emitTarget
	mu.Unlock()
	emitFn(mockCDPEvent{
		Method: "Target.targetCreated",
		Params: proto.TargetTargetCreated{
			TargetInfo: &proto.TargetTargetInfo{
				TargetID:         "popup-from-tab-1",
				Type:             "page",
				BrowserContextID: "",
				OpenerID:         "tab-1",
			},
		},
	})

	select {
	case got := <-popupCh:
		if got != "popup-from-tab-1" {
			t.Fatalf("unexpected closed target %q, want popup-from-tab-1", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for popup-from-tab-1 to be closed")
	}

	// Verify neither sibling tab-1 nor tab-2 was closed while both sessions are active.
	mu.Lock()
	for _, id := range closedIDs {
		if id == "tab-1" || id == "tab-2" {
			mu.Unlock()
			t.Fatalf("sibling target %q was assassinated under lightweight default context: closed=%v", id, closedIDs)
		}
	}
	mu.Unlock()
	_ = s1.Close(context.Background())
	_ = s2.Close(context.Background())

	// (b) Requests with Cookies, StorageState, or SameOriginHeaders MUST fail closed
	// when Target.createBrowserContext returns -32601.
	noCtxHandler := defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			if req.Method == "Target.createBrowserContext" {
				return true, nil, &cdp.Error{Code: -32601, Message: "'Target.createBrowserContext' wasn't found"}
			}
			return false, nil, nil
		},
	)
	authCases := []struct {
		name string
		req  func() *anansi.Request
	}{
		{
			name: "cookies",
			req: func() *anansi.Request {
				return anansi.NewRequest("https://example.com/", anansi.WithHeader("Cookie", "sid=secret"))
			},
		},
		{
			name: "same_origin_headers",
			req: func() *anansi.Request {
				return anansi.NewRequest("https://example.com/", anansi.WithHeader("Authorization", "Bearer top-secret"))
			},
		},
		{
			name: "storage_state",
			req: func() *anansi.Request {
				r := anansi.NewRequest("https://example.com/")
				_ = r.SetMeta(StorageStateMetaKey, StorageState{
					Cookies: []StorageCookie{{Name: "session", Value: "abc", Domain: "example.com", Path: "/"}},
				})
				return r
			},
		},
	}
	for _, tc := range authCases {
		t.Run(tc.name, func(t *testing.T) {
			dAuth, _ := newMockCDPDriver(t, true, noCtxHandler)
			dl := NewRenderDownloader(
				withBrowserFactory(&staticDriverFactory{driver: dAuth}),
				WithLightweightCDP(true),
			)
			defer dl.Close()
			if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: tc.req()}); err == nil {
				t.Fatalf("expected %s request under LightweightCDP to fail closed when Target.createBrowserContext returns -32601", tc.name)
			}
		})
	}
}

func TestPR14_NativeUALocaleRoutingAndCriOSGuard(t *testing.T) {
	// 1. Custom iOS Chrome profile omitting OS is still rejected via CriOS/ guard.
	customCriOS := &anansi.BrowserProfile{
		Name:    "custom-ios-chrome",
		Browser: anansi.BrowserChrome,
		OS:      "",
		UA:      "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) CriOS/146.0.0.0 Mobile/15E148 Safari/604.1",
	}
	if isChromiumProfile(customCriOS) {
		t.Fatal("expected isChromiumProfile to return false for CriOS/ UA even when OS is omitted")
	}

	// 2. Locale without explicit UA resolves native UA once via Browser.getVersion
	// and propagates AcceptLanguage natively via Emulation.setUserAgentOverride.
	const nativeUA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.7680.153 Safari/537.36"
	var (
		mu             sync.Mutex
		getVersionHits int
		uaOverrides    []proto.EmulationSetUserAgentOverride
	)
	drv, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Browser.getVersion":
				mu.Lock()
				getVersionHits++
				mu.Unlock()
				return true, proto.BrowserGetVersionResult{
					Product:   "Chrome/146.0.7680.153",
					UserAgent: nativeUA,
				}, nil
			case "Emulation.setUserAgentOverride":
				var p proto.EmulationSetUserAgentOverride
				_ = json.Unmarshal(req.Params, &p)
				mu.Lock()
				uaOverrides = append(uaOverrides, p)
				mu.Unlock()
				return true, map[string]any{}, nil
			}
			return false, nil, nil
		},
	))
	dl := NewRenderDownloader(
		withBrowserFactory(&staticDriverFactory{driver: drv}),
		WithStealth(true),
		WithLocale("fr-FR"),
	)
	defer dl.Close()

	for i := 0; i < 2; i++ {
		if _, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/"),
		}); err != nil {
			t.Fatalf("Download #%d failed: %v", i+1, err)
		}
	}

	mu.Lock()
	if getVersionHits != 1 {
		mu.Unlock()
		t.Fatalf("Browser.getVersion hits = %d, want 1 (cached on rodBrowserDriver)", getVersionHits)
	}
	if len(uaOverrides) != 2 {
		mu.Unlock()
		t.Fatalf("Emulation.setUserAgentOverride calls = %d, want 2", len(uaOverrides))
	}
	for i, ov := range uaOverrides {
		if ov.UserAgent != nativeUA {
			mu.Unlock()
			t.Fatalf("override[%d].UserAgent = %q, want %q", i, ov.UserAgent, nativeUA)
		}
		if ov.AcceptLanguage != "fr-FR,fr" {
			mu.Unlock()
			t.Fatalf("override[%d].AcceptLanguage = %q, want fr-FR,fr", i, ov.AcceptLanguage)
		}
	}
	mu.Unlock()

	// 3. Browser.getVersion returning -32601 degrades safely without failing Download.
	drvNoVer, srvNoVer := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			if req.Method == "Browser.getVersion" {
				return true, nil, &cdp.Error{Code: -32601, Message: "'Browser.getVersion' wasn't found"}
			}
			return false, nil, nil
		},
	))
	dlNoVer := NewRenderDownloader(
		withBrowserFactory(&staticDriverFactory{driver: drvNoVer}),
		WithLocale("de-DE"),
	)
	defer dlNoVer.Close()
	if _, err := dlNoVer.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/"),
	}); err != nil {
		t.Fatalf("Download when Browser.getVersion returns -32601 failed: %v", err)
	}
	for _, c := range srvNoVer.recordedCalls() {
		if c.Method == "Emulation.setUserAgentOverride" {
			t.Fatalf("unexpected Emulation.setUserAgentOverride when native UA could not be resolved: %s", string(c.Params))
		}
	}
}

func TestPR14_StrictUnsupportedDetectionAndIsolatedWorldSafety(t *testing.T) {
	// 1. -32602 "Unsupported locale" and generic "wasn't found" MUST NOT be treated
	// as unsupported CDP methods; -32601 MUST be.
	cases := []struct {
		err  *cdp.Error
		want bool
	}{
		{err: &cdp.Error{Code: -32601, Message: "'Page.createIsolatedWorld' wasn't found"}, want: true},
		{err: &cdp.Error{Code: -32602, Message: "Unsupported locale"}, want: false},
		{err: &cdp.Error{Code: -32602, Message: "Method not found"}, want: false},
		{err: &cdp.Error{Code: -32000, Message: "Context wasn't found"}, want: false},
		{err: &cdp.Error{Code: -32000, Message: "Unsupported parameter"}, want: false},
		{err: &cdp.Error{Code: -32000, Message: "Method not found"}, want: true},
		{err: &cdp.Error{Code: -32000, Message: "Unknown command: Foo.bar"}, want: true},
		{err: &cdp.Error{Code: -32000, Message: "Not implemented"}, want: true},
	}
	for _, tc := range cases {
		if got := isUnsupportedCDPError(tc.err); got != tc.want {
			t.Fatalf("isUnsupportedCDPError(%+v) = %v, want %v", tc.err, got, tc.want)
		}
	}

	// 2. Non--32601 error from Page.createIsolatedWorld MUST NOT silently fall back
	// to ContextID: 0 (main world).
	var sawMainWorldEval bool
	drvErr, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Page.createIsolatedWorld":
				return true, nil, &cdp.Error{Code: -32000, Message: "Internal world creation failure"}
			case "Runtime.evaluate":
				var p proto.RuntimeEvaluate
				_ = json.Unmarshal(req.Params, &p)
				if p.ContextID == 0 {
					sawMainWorldEval = true
				}
				return true, map[string]any{"result": map[string]any{"type": "object", "value": map[string]any{
					"tooLarge": false, "html": "<html>leaked</html>",
				}}}, nil
			}
			return false, nil, nil
		},
	))
	dlErr := NewRenderDownloader(withBrowserFactory(&staticDriverFactory{driver: drvErr}))
	defer dlErr.Close()
	if _, err := dlErr.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/"),
	}); err == nil {
		t.Fatal("expected Download to return error when Page.createIsolatedWorld fails with non--32601 error")
	}
	if sawMainWorldEval {
		t.Fatal("Runtime.evaluate leaked to main world (ContextID: 0) after non--32601 createIsolatedWorld error")
	}

	// 3. Frame-not-found refreshes main FrameID via Page.getFrameTree and recreates
	// the isolated world cleanly (without leaking to main world).
	var (
		mu             sync.Mutex
		frameTreeHits  int
		createWorldIDs []proto.PageFrameID
		evalCtxIDs     []proto.RuntimeExecutionContextID
	)
	drvFrame, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Page.createIsolatedWorld":
				var p proto.PageCreateIsolatedWorld
				_ = json.Unmarshal(req.Params, &p)
				mu.Lock()
				createWorldIDs = append(createWorldIDs, p.FrameID)
				mu.Unlock()
				if p.FrameID == "target-1" {
					return true, nil, &cdp.Error{Code: -32000, Message: "Frame with the given id was not found"}
				}
				return true, proto.PageCreateIsolatedWorldResult{ExecutionContextID: 77}, nil
			case "Page.getFrameTree":
				mu.Lock()
				frameTreeHits++
				mu.Unlock()
				return true, proto.PageGetFrameTreeResult{
					FrameTree: &proto.PageFrameTree{
						Frame: &proto.PageFrame{ID: "frame-swapped"},
					},
				}, nil
			case "Runtime.evaluate":
				var p proto.RuntimeEvaluate
				_ = json.Unmarshal(req.Params, &p)
				mu.Lock()
				evalCtxIDs = append(evalCtxIDs, p.ContextID)
				mu.Unlock()
				return true, map[string]any{"result": map[string]any{"type": "object", "value": map[string]any{
					"tooLarge": false, "html": "<html><body>refreshed</body></html>",
				}}}, nil
			}
			return false, nil, nil
		},
	))
	dlFrame := NewRenderDownloader(withBrowserFactory(&staticDriverFactory{driver: drvFrame}))
	defer dlFrame.Close()
	resp, err := dlFrame.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/"),
	})
	if err != nil {
		t.Fatalf("Download after frame-not-found refresh failed: %v", err)
	}
	if resp.Text() != "<html><body>refreshed</body></html>" {
		t.Fatalf("HTML = %q", resp.Text())
	}
	mu.Lock()
	defer mu.Unlock()
	if frameTreeHits != 1 {
		t.Fatalf("Page.getFrameTree hits = %d, want 1", frameTreeHits)
	}
	if len(createWorldIDs) != 2 || createWorldIDs[0] != "target-1" || createWorldIDs[1] != "frame-swapped" {
		t.Fatalf("Page.createIsolatedWorld frameIDs = %v, want [target-1 frame-swapped]", createWorldIDs)
	}
	if len(evalCtxIDs) != 1 || evalCtxIDs[0] != 77 {
		t.Fatalf("Runtime.evaluate contextIDs = %v, want [77]", evalCtxIDs)
	}

	// 4. Page.frameNavigated updates top-level FrameID even when e.Frame.ID != curFrame,
	// and WaitSelector keeps polling across multi-hop frame swaps without leaking to main world.
	var (
		hopMu         sync.Mutex
		hopCreateHits int
		hopMainLeaks  int
		hopEvalCtxs   []proto.RuntimeExecutionContextID
	)
	drvHop, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, emit func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Page.navigate":
				var p proto.PageNavigate
				_ = json.Unmarshal(req.Params, &p)
				emit(mockCDPEvent{
					SessionID: req.SessionID,
					Method:    "Page.frameNavigated",
					Params: proto.PageFrameNavigated{
						Frame: &proto.PageFrame{
							ID:       "frame-hop-1",
							LoaderID: "loader-hop-1",
							URL:      p.URL,
						},
					},
				})
				emit(mockCDPEvent{
					SessionID: req.SessionID,
					Method:    "Network.responseReceived",
					Params: proto.NetworkResponseReceived{
						RequestID: "req-hop-1",
						LoaderID:  "loader-hop-1",
						FrameID:   "frame-hop-1",
						Type:      proto.NetworkResourceTypeDocument,
						Response:  &proto.NetworkResponse{URL: p.URL, Status: http.StatusOK},
					},
				})
				emit(mockCDPEvent{
					SessionID: req.SessionID,
					Method:    "Page.lifecycleEvent",
					Params: proto.PageLifecycleEvent{
						FrameID:  "frame-hop-1",
						LoaderID: "loader-hop-1",
						Name:     proto.PageLifecycleEventNameLoad,
					},
				})
				return true, proto.PageNavigateResult{FrameID: "frame-hop-1", LoaderID: "loader-hop-1"}, nil
			case "Page.createIsolatedWorld":
				var p proto.PageCreateIsolatedWorld
				_ = json.Unmarshal(req.Params, &p)
				hopMu.Lock()
				hopCreateHits++
				hit := hopCreateHits
				hopMu.Unlock()
				// First two calls (initial + first getFrameTree retry on poll 1) fail with frame-not-found.
				if hit <= 2 {
					return true, nil, &cdp.Error{Code: -32000, Message: "Frame with the given id was not found"}
				}
				return true, proto.PageCreateIsolatedWorldResult{ExecutionContextID: 99}, nil
			case "Page.getFrameTree":
				return true, proto.PageGetFrameTreeResult{
					FrameTree: &proto.PageFrameTree{
						Frame: &proto.PageFrame{ID: "frame-hop-2"},
					},
				}, nil
			case "Runtime.evaluate":
				var p proto.RuntimeEvaluate
				_ = json.Unmarshal(req.Params, &p)
				hopMu.Lock()
				if p.ContextID == 0 {
					hopMainLeaks++
				}
				hopEvalCtxs = append(hopEvalCtxs, p.ContextID)
				hopMu.Unlock()
				if strings.Contains(p.Expression, "!== null") {
					return true, map[string]any{"result": map[string]any{"type": "boolean", "value": true}}, nil
				}
				return true, map[string]any{"result": map[string]any{"type": "object", "value": map[string]any{
					"tooLarge": false, "html": "<html><body>hop-ok</body></html>",
				}}}, nil
			}
			return false, nil, nil
		},
	))
	dlHop := NewRenderDownloader(withBrowserFactory(&staticDriverFactory{driver: drvHop}))
	defer dlHop.Close()
	reqHop := anansi.NewRequest("https://example.com/redirect")
	_ = reqHop.SetMeta(RenderSpecMetaKey, RenderSpec{
		WaitSelector:        "#settled",
		WaitSelectorTimeout: time.Second,
	})
	respHop, err := dlHop.Download(context.Background(), &anansi.Attempt{Request: reqHop})
	if err != nil {
		t.Fatalf("Download across multi-hop frame swap failed: %v", err)
	}
	if respHop.Text() != "<html><body>hop-ok</body></html>" {
		t.Fatalf("hop HTML = %q", respHop.Text())
	}
	hopMu.Lock()
	defer hopMu.Unlock()
	if hopMainLeaks != 0 {
		t.Fatalf("WaitSelector leaked %d evaluations to main world during multi-hop redirect", hopMainLeaks)
	}
	if len(hopEvalCtxs) != 2 || hopEvalCtxs[0] != 99 || hopEvalCtxs[1] != 99 {
		t.Fatalf("hopEvalCtxs = %v, want [99 99]", hopEvalCtxs)
	}
}
