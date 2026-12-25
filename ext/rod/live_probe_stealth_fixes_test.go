package rod

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-rod/rod/lib/cdp"
	"github.com/go-rod/rod/lib/proto"
)

func hasBrandVersion(list []*proto.EmulationUserAgentBrandVersion, brand, version string) bool {
	for _, b := range list {
		if b != nil && b.Brand == brand && (version == "" || b.Version == version) {
			return true
		}
	}
	return false
}

func TestPRG2_AcceptLanguageStripsQWeightsAndSyncsWorkerLocale(t *testing.T) {
	// 1. Direct unit checks on cdpAcceptLanguage & resolveEffectiveLocale.
	if got := cdpAcceptLanguage("en-US,en;q=0.9,zh-CN;q=0.8", ""); got != "en-US,en,zh-CN" {
		t.Fatalf("cdpAcceptLanguage = %q, want en-US,en,zh-CN", got)
	}
	if got := cdpAcceptLanguage("*;q=0, 123-invalid, en;q=0", "de_DE"); got != "de-DE,de" {
		t.Fatalf("cdpAcceptLanguage invalid fallback = %q, want de-DE,de", got)
	}
	if got := cdpAcceptLanguage("*;q=0", ""); got != "" {
		t.Fatalf("cdpAcceptLanguage invalid empty locale = %q, want empty", got)
	}
	if got := resolveEffectiveLocale("", "en-US,en;q=0.9,zh-CN;q=0.8"); got != "en-US" {
		t.Fatalf("resolveEffectiveLocale = %q, want en-US", got)
	}
	if got := resolveEffectiveLocale("fr_FR", "en-US,en;q=0.9"); got != "fr-FR" {
		t.Fatalf("resolveEffectiveLocale explicit = %q, want fr-FR", got)
	}

	// 2. End-to-end mock CDP: Accept-Language with ;q= weights strips weights
	// for Emulation.setUserAgentOverride AND derives Emulation.setLocaleOverride
	// when opts.Locale == "".
	var (
		mu             sync.Mutex
		uaOverrides    []proto.EmulationSetUserAgentOverride
		localeCalls    []proto.EmulationSetLocaleOverride
		extraHeaderReq []setExtraHTTPHeadersReq
	)
	drv, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Browser.getVersion":
				return true, proto.BrowserGetVersionResult{
					Product:   "HeadlessChrome/156.0.7680.153",
					UserAgent: "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/156.0.0.0 Safari/537.36",
				}, nil
			case "Emulation.setUserAgentOverride":
				var p proto.EmulationSetUserAgentOverride
				_ = json.Unmarshal(req.Params, &p)
				mu.Lock()
				uaOverrides = append(uaOverrides, p)
				mu.Unlock()
				return true, map[string]any{}, nil
			case "Emulation.setLocaleOverride":
				var p proto.EmulationSetLocaleOverride
				_ = json.Unmarshal(req.Params, &p)
				mu.Lock()
				localeCalls = append(localeCalls, p)
				mu.Unlock()
				return true, map[string]any{}, nil
			case "Network.setExtraHTTPHeaders":
				var p setExtraHTTPHeadersReq
				_ = json.Unmarshal(req.Params, &p)
				mu.Lock()
				extraHeaderReq = append(extraHeaderReq, p)
				mu.Unlock()
				return true, map[string]any{}, nil
			}
			return false, nil, nil
		},
	))

	dl := NewRenderDownloader(
		withBrowserFactory(&staticDriverFactory{driver: drv}),
		WithStealth(true),
	)
	defer dl.Close()

	req := anansi.NewRequest(
		"https://example.com/",
		anansi.WithHeader("Accept-Language", "en-US,en;q=0.9,zh-CN;q=0.8"),
		anansi.WithHeader("X-Trace", "ok"),
	)
	if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: req}); err != nil {
		t.Fatalf("Download failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(uaOverrides) != 1 {
		t.Fatalf("Emulation.setUserAgentOverride calls = %d, want 1", len(uaOverrides))
	}
	if uaOverrides[0].AcceptLanguage != "en-US,en,zh-CN" {
		t.Fatalf("AcceptLanguage = %q, want en-US,en,zh-CN", uaOverrides[0].AcceptLanguage)
	}
	if strings.Contains(uaOverrides[0].AcceptLanguage, ";q=") {
		t.Fatalf("AcceptLanguage must not contain ;q= weights: %q", uaOverrides[0].AcceptLanguage)
	}
	if len(localeCalls) != 1 || localeCalls[0].Locale != "en_US" {
		t.Fatalf("Emulation.setLocaleOverride calls = %+v, want [{Locale:en_US}]", localeCalls)
	}
	for _, eh := range extraHeaderReq {
		for k := range eh.Headers {
			if strings.EqualFold(k, "accept-language") {
				t.Fatalf("redundant Accept-Language leaked into Network.setExtraHTTPHeaders: %+v", eh.Headers)
			}
		}
	}
}

func TestPRG2_StandaloneStealthAndNonChromiumFallbackSanitizeHeadlessUA(t *testing.T) {
	const (
		headlessUA      = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/156.0.0.0 Safari/537.36"
		expectedCleanUA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36"
	)

	// 1. Standalone WithStealth(true): resolves Browser.getVersion, strips
	// HeadlessChrome/, upgrades reduced .0.0.0 full version from ver.Product,
	// and sets "Google Chrome" in UserAgentMetadata.Brands & FullVersionList.
	var (
		mu          sync.Mutex
		uaOverrides []proto.EmulationSetUserAgentOverride
	)
	drv, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Browser.getVersion":
				return true, proto.BrowserGetVersionResult{
					Product:   "HeadlessChrome/156.0.7680.153",
					UserAgent: headlessUA,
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
	)
	defer dl.Close()

	if _, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/standalone"),
	}); err != nil {
		t.Fatalf("standalone stealth Download failed: %v", err)
	}

	// 2. Non-Chromium (Firefox) profile fallback under WithStealth(true) also
	// emits sanitized Chrome UA with "Google Chrome" brand (never HeadlessChrome
	// and never Firefox UA).
	ffProf := anansi.BuiltinProfiles(anansi.CategoryFirefox)[0]
	if _, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/firefox-fallback", anansi.WithHeader("User-Agent", ffProf.UA)),
		Profile: &ffProf,
	}); err != nil {
		t.Fatalf("firefox fallback stealth Download failed: %v", err)
	}

	mu.Lock()
	if len(uaOverrides) != 2 {
		mu.Unlock()
		t.Fatalf("Emulation.setUserAgentOverride calls = %d, want 2", len(uaOverrides))
	}
	for i, ov := range uaOverrides {
		if ov.UserAgent != expectedCleanUA {
			mu.Unlock()
			t.Fatalf("override[%d].UserAgent = %q, want %q", i, ov.UserAgent, expectedCleanUA)
		}
		if strings.Contains(ov.UserAgent, "HeadlessChrome/") {
			mu.Unlock()
			t.Fatalf("override[%d].UserAgent leaked HeadlessChrome: %q", i, ov.UserAgent)
		}
		if ov.Platform != "MacIntel" {
			mu.Unlock()
			t.Fatalf("override[%d].Platform = %q, want MacIntel", i, ov.Platform)
		}
		if ov.UserAgentMetadata == nil {
			mu.Unlock()
			t.Fatalf("override[%d] missing UserAgentMetadata", i)
		}
		if !hasBrandVersion(ov.UserAgentMetadata.Brands, "Google Chrome", "156") {
			mu.Unlock()
			t.Fatalf("override[%d].Brands missing Google Chrome 156: %+v", i, ov.UserAgentMetadata.Brands)
		}
		if !hasBrandVersion(ov.UserAgentMetadata.FullVersionList, "Google Chrome", "156.0.7680.153") {
			mu.Unlock()
			t.Fatalf("override[%d].FullVersionList missing Google Chrome 156.0.7680.153: %+v", i, ov.UserAgentMetadata.FullVersionList)
		}
		if ov.UserAgentMetadata.FullVersion != "156.0.7680.153" {
			mu.Unlock()
			t.Fatalf("override[%d].FullVersion = %q, want 156.0.7680.153", i, ov.UserAgentMetadata.FullVersion)
		}
	}
	mu.Unlock()

	// 3. Locale-only propagation in Stealth mode also sanitizes HeadlessChrome/
	// even when Browser.getVersion omits Product.
	var localeOnlyOV *proto.EmulationSetUserAgentOverride
	drvLoc, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Browser.getVersion":
				return true, proto.BrowserGetVersionResult{
					UserAgent: headlessUA,
				}, nil
			case "Emulation.setUserAgentOverride":
				var p proto.EmulationSetUserAgentOverride
				_ = json.Unmarshal(req.Params, &p)
				mu.Lock()
				localeOnlyOV = &p
				mu.Unlock()
				return true, map[string]any{}, nil
			}
			return false, nil, nil
		},
	))
	dlLoc := NewRenderDownloader(
		withBrowserFactory(&staticDriverFactory{driver: drvLoc}),
		WithStealth(true),
		WithLocale("ja-JP"),
	)
	defer dlLoc.Close()
	if _, err := dlLoc.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/locale-only"),
	}); err != nil {
		t.Fatalf("locale-only stealth Download failed: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if localeOnlyOV == nil {
		t.Fatal("expected Emulation.setUserAgentOverride for locale-only stealth session")
	}
	if localeOnlyOV.UserAgent != expectedCleanUA {
		t.Fatalf("locale-only UserAgent = %q, want %q", localeOnlyOV.UserAgent, expectedCleanUA)
	}
	if localeOnlyOV.AcceptLanguage != "ja-JP,ja" {
		t.Fatalf("locale-only AcceptLanguage = %q, want ja-JP,ja", localeOnlyOV.AcceptLanguage)
	}
	if localeOnlyOV.UserAgentMetadata == nil || !hasBrandVersion(localeOnlyOV.UserAgentMetadata.Brands, "Google Chrome", "156") {
		t.Fatalf("locale-only Brands missing Google Chrome 156: %+v", localeOnlyOV.UserAgentMetadata)
	}
}

func TestPRG2_WorkerStealthAutoAttachAndIsolation(t *testing.T) {
	const headlessUA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/156.0.0.0 Safari/537.36"

	// 1. Stealth enables browser-level Target.setAutoAttach (Filter: shared_worker,
	// service_worker) AND page-level Target.setAutoAttach (Filter: worker), both
	// with WaitForDebuggerOnStart=true & Flatten=true. Overrides run BEFORE
	// Runtime.runIfWaitingForDebugger, while foreign/empty/unregistered/non-worker
	// paused targets receive NO overrides yet ALWAYS receive
	// Runtime.runIfWaitingForDebugger so nothing ever freezes.
	type autoAttachRecord struct {
		SessionID string
		Params    proto.TargetSetAutoAttach
	}
	var (
		mu                sync.Mutex
		autoAttachCalls   []autoAttachRecord
		workerCallOrder   = make(map[string][]string)
		workerUACalls     = make(map[string]proto.EmulationSetUserAgentOverride)
		workerLocaleCalls = make(map[string]proto.EmulationSetLocaleOverride)
		resumedCh         = make(chan string, 32)
	)

	drv, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, emit func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Browser.getVersion":
				return true, proto.BrowserGetVersionResult{
					Product:   "HeadlessChrome/156.0.7680.153",
					UserAgent: headlessUA,
				}, nil
			case "Target.setAutoAttach":
				var p proto.TargetSetAutoAttach
				_ = json.Unmarshal(req.Params, &p)
				mu.Lock()
				autoAttachCalls = append(autoAttachCalls, autoAttachRecord{
					SessionID: req.SessionID,
					Params:    p,
				})
				mu.Unlock()
				return true, map[string]any{}, nil
			case "Page.navigate":
				// Browser-level shared_worker & service_worker owned by ctx-1.
				emit(mockCDPEvent{
					SessionID: "",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID:          "worker-sw-1",
						WaitingForDebugger: true,
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-sw-1",
							Type:             "service_worker",
							BrowserContextID: "ctx-1",
						},
					},
				})
				emit(mockCDPEvent{
					SessionID: "",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID:          "worker-shared-1",
						WaitingForDebugger: true,
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-shared-1",
							Type:             "shared_worker",
							BrowserContextID: "ctx-1",
						},
					},
				})
				// Page-level dedicated worker owned by ctx-1.
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID:          "worker-ded-1",
						WaitingForDebugger: true,
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-ded-1",
							Type:             "worker",
							BrowserContextID: "ctx-1",
						},
					},
				})
				// Browser-level foreign context worker: NO overrides, MUST resume!
				emit(mockCDPEvent{
					SessionID: "",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID:          "worker-foreign-ctx",
						WaitingForDebugger: true,
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-foreign",
							Type:             "service_worker",
							BrowserContextID: "ctx-other",
						},
					},
				})
				// Browser-level empty BrowserContextID: NEVER matches incognito, MUST resume!
				emit(mockCDPEvent{
					SessionID: "",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID:          "worker-empty-browser-ctx",
						WaitingForDebugger: true,
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-empty-browser",
							Type:             "shared_worker",
							BrowserContextID: "",
						},
					},
				})
				// Page-level empty BrowserContextID: NEVER matches incognito, MUST resume!
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID:          "worker-empty-page-ctx",
						WaitingForDebugger: true,
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-empty-page",
							Type:             "worker",
							BrowserContextID: "",
						},
					},
				})
				// Sibling page session event MUST be ignored by sess-1.
				emit(mockCDPEvent{
					SessionID: "sess-other",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID:          "worker-sibling-sess",
						WaitingForDebugger: true,
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-sibling",
							Type:             "worker",
							BrowserContextID: "ctx-1",
						},
					},
				})
				// Non-worker target on page session: NO overrides, MUST resume!
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID:          "page-child-1",
						WaitingForDebugger: true,
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-page-child",
							Type:             "page",
							BrowserContextID: "ctx-1",
						},
					},
				})
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Page.lifecycleEvent",
					Params:    proto.PageLifecycleEvent{FrameID: "target-1", LoaderID: "loader-1", Name: "load"},
				})
				return true, proto.PageNavigateResult{FrameID: "target-1", LoaderID: "loader-1"}, nil
			case "Emulation.setUserAgentOverride":
				if req.SessionID != "sess-1" {
					var p proto.EmulationSetUserAgentOverride
					_ = json.Unmarshal(req.Params, &p)
					mu.Lock()
					workerUACalls[req.SessionID] = p
					workerCallOrder[req.SessionID] = append(workerCallOrder[req.SessionID], req.Method)
					mu.Unlock()
				}
				return true, map[string]any{}, nil
			case "Emulation.setLocaleOverride":
				if req.SessionID != "sess-1" {
					var p proto.EmulationSetLocaleOverride
					_ = json.Unmarshal(req.Params, &p)
					mu.Lock()
					workerLocaleCalls[req.SessionID] = p
					workerCallOrder[req.SessionID] = append(workerCallOrder[req.SessionID], req.Method)
					mu.Unlock()
				}
				return true, map[string]any{}, nil
			case "Runtime.runIfWaitingForDebugger":
				mu.Lock()
				workerCallOrder[req.SessionID] = append(workerCallOrder[req.SessionID], req.Method)
				mu.Unlock()
				resumedCh <- req.SessionID
				return true, map[string]any{}, nil
			}
			return false, nil, nil
		},
	))

	sess, err := drv.NewIncognitoSession(context.Background(), sessionOptions{
		TargetURL:      "https://example.com/",
		AcceptLanguage: "en-US,en;q=0.9",
		Stealth:        true,
	})
	if err != nil {
		t.Fatalf("NewIncognitoSession failed: %v", err)
	}
	if _, err := sess.Navigate(context.Background(), "https://example.com/", WaitLoad); err != nil {
		_ = sess.Close(context.Background())
		t.Fatalf("Navigate failed: %v", err)
	}

	// All 7 attached targets handled by browser-level or sess-1 MUST be resumed
	// (3 owned workers + 4 non-owned/empty/non-worker paused targets).
	wantResumed := map[string]bool{
		"worker-sw-1":              true,
		"worker-shared-1":          true,
		"worker-ded-1":             true,
		"worker-foreign-ctx":       true,
		"worker-empty-browser-ctx": true,
		"worker-empty-page-ctx":    true,
		"page-child-1":             true,
	}
	gotResumed := make(map[string]bool)
	deadline := time.After(3 * time.Second)
	for len(gotResumed) < len(wantResumed) {
		select {
		case sid := <-resumedCh:
			gotResumed[sid] = true
		case <-deadline:
			_ = sess.Close(context.Background())
			t.Fatalf("timed out waiting for Runtime.runIfWaitingForDebugger; got=%v want=%v", gotResumed, wantResumed)
		}
	}
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("sess.Close failed: %v", err)
	}

	// Verify contextID was unregistered on sess.Close().
	drv.workerStealthMu.RLock()
	_, stillRegistered := drv.workerStealthByContext["ctx-1"]
	drv.workerStealthMu.RUnlock()
	if stillRegistered {
		t.Fatal("expected ctx-1 to be unregistered from workerStealthByContext after Close")
	}

	mu.Lock()
	if len(autoAttachCalls) != 2 {
		mu.Unlock()
		t.Fatalf("Target.setAutoAttach calls = %d, want 2 (1 browser + 1 page): %+v", len(autoAttachCalls), autoAttachCalls)
	}
	var browserAA, pageAA *proto.TargetSetAutoAttach
	for i := range autoAttachCalls {
		rec := &autoAttachCalls[i]
		if rec.SessionID == "" {
			browserAA = &rec.Params
		} else if rec.SessionID == "sess-1" {
			pageAA = &rec.Params
		}
	}
	if browserAA == nil {
		mu.Unlock()
		t.Fatal("missing browser-level Target.setAutoAttach")
	}
	if !browserAA.AutoAttach || !browserAA.WaitForDebuggerOnStart || !browserAA.Flatten {
		mu.Unlock()
		t.Fatalf("browser Target.setAutoAttach = %+v, want AutoAttach=true WaitForDebuggerOnStart=true Flatten=true", *browserAA)
	}
	if len(browserAA.Filter) != 2 || browserAA.Filter[0].Type != "shared_worker" || browserAA.Filter[1].Type != "service_worker" {
		mu.Unlock()
		t.Fatalf("browser Target.setAutoAttach Filter = %+v, want [shared_worker, service_worker]", browserAA.Filter)
	}
	if pageAA == nil {
		mu.Unlock()
		t.Fatal("missing page-level Target.setAutoAttach")
	}
	if !pageAA.AutoAttach || !pageAA.WaitForDebuggerOnStart || !pageAA.Flatten {
		mu.Unlock()
		t.Fatalf("page Target.setAutoAttach = %+v, want AutoAttach=true WaitForDebuggerOnStart=true Flatten=true", *pageAA)
	}
	if len(pageAA.Filter) != 1 || pageAA.Filter[0].Type != "worker" {
		mu.Unlock()
		t.Fatalf("page Target.setAutoAttach Filter = %+v, want [worker]", pageAA.Filter)
	}

	for _, wantSess := range []string{"worker-sw-1", "worker-shared-1", "worker-ded-1"} {
		ov, ok := workerUACalls[wantSess]
		if !ok {
			mu.Unlock()
			t.Fatalf("missing Emulation.setUserAgentOverride for worker session %q", wantSess)
		}
		if strings.Contains(ov.UserAgent, "HeadlessChrome/") || !strings.Contains(ov.UserAgent, "Chrome/156.0.0.0") {
			mu.Unlock()
			t.Fatalf("worker %q UserAgent = %q, want sanitized Chrome/156.0.0.0", wantSess, ov.UserAgent)
		}
		if ov.AcceptLanguage != "en-US,en" {
			mu.Unlock()
			t.Fatalf("worker %q AcceptLanguage = %q, want en-US,en", wantSess, ov.AcceptLanguage)
		}
		if ov.UserAgentMetadata == nil || !hasBrandVersion(ov.UserAgentMetadata.Brands, "Google Chrome", "156") {
			mu.Unlock()
			t.Fatalf("worker %q missing Google Chrome brand: %+v", wantSess, ov.UserAgentMetadata)
		}
		loc, ok := workerLocaleCalls[wantSess]
		if !ok || loc.Locale != "en_US" {
			mu.Unlock()
			t.Fatalf("worker %q Emulation.setLocaleOverride = %+v (ok=%v), want en_US", wantSess, loc, ok)
		}
		wantOrder := []string{
			"Emulation.setLocaleOverride",
			"Emulation.setUserAgentOverride",
			"Runtime.runIfWaitingForDebugger",
		}
		if !slices.Equal(workerCallOrder[wantSess], wantOrder) {
			mu.Unlock()
			t.Fatalf("worker %q call order = %v, want %v", wantSess, workerCallOrder[wantSess], wantOrder)
		}
	}
	for _, forbiddenSess := range []string{
		"worker-foreign-ctx",
		"worker-empty-browser-ctx",
		"worker-empty-page-ctx",
		"worker-sibling-sess",
		"page-child-1",
	} {
		if _, leaked := workerUACalls[forbiddenSess]; leaked {
			mu.Unlock()
			t.Fatalf("unexpected Emulation.setUserAgentOverride leaked to %q", forbiddenSess)
		}
		if _, leaked := workerLocaleCalls[forbiddenSess]; leaked {
			mu.Unlock()
			t.Fatalf("unexpected Emulation.setLocaleOverride leaked to %q", forbiddenSess)
		}
	}
	mu.Unlock()

	// Opening a second stealth session on the same driver MUST NOT re-send
	// browser-level Target.setAutoAttach (only page-level once more).
	sess2, err := drv.NewIncognitoSession(context.Background(), sessionOptions{
		TargetURL:      "https://example.com/",
		AcceptLanguage: "en-US,en;q=0.9",
		Stealth:        true,
	})
	if err != nil {
		t.Fatalf("second NewIncognitoSession failed: %v", err)
	}
	_ = sess2.Close(context.Background())
	mu.Lock()
	browserCount := 0
	for _, rec := range autoAttachCalls {
		if rec.SessionID == "" {
			browserCount++
		}
	}
	mu.Unlock()
	if browserCount != 1 {
		t.Fatalf("browser-level Target.setAutoAttach count = %d, want 1 across sessions", browserCount)
	}

	// 2. Under WithLightweightCDP(true), Target.setAutoAttach returning -32601
	// degrades cleanly without failing Download.
	drvLight, _ := newMockCDPDriver(t, true, defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Browser.getVersion":
				return true, proto.BrowserGetVersionResult{UserAgent: headlessUA}, nil
			case "Target.setAutoAttach":
				return true, nil, &cdp.Error{Code: -32601, Message: "'Target.setAutoAttach' wasn't found"}
			}
			return false, nil, nil
		},
	))
	dlLight := NewRenderDownloader(
		withBrowserFactory(&staticDriverFactory{driver: drvLight}),
		WithLightweightCDP(true),
		WithStealth(true),
	)
	defer dlLight.Close()
	if _, err := dlLight.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/light"),
	}); err != nil {
		t.Fatalf("LightweightCDP with unsupported Target.setAutoAttach failed: %v", err)
	}

	// 3. Non-stealth session does NOT call Target.setAutoAttach.
	drvNoStealth, srvNoStealth := newMockCDPDriver(t, false, defaultMockCDPHandler(nil))
	dlNoStealth := NewRenderDownloader(withBrowserFactory(&staticDriverFactory{driver: drvNoStealth}))
	defer dlNoStealth.Close()
	if _, err := dlNoStealth.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/plain"),
	}); err != nil {
		t.Fatalf("non-stealth Download failed: %v", err)
	}
	for _, c := range srvNoStealth.recordedCalls() {
		if c.Method == "Target.setAutoAttach" {
			t.Fatalf("unexpected Target.setAutoAttach in non-stealth mode")
		}
	}

	// 4. Burst of paused worker attachments racing with Close() never blocks
	// the CDP event loop or races/leaks under -race.
	drvBurst, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, emit func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Browser.getVersion":
				return true, proto.BrowserGetVersionResult{UserAgent: headlessUA}, nil
			case "Page.navigate":
				for i := 0; i < 32; i++ {
					emit(mockCDPEvent{
						SessionID: "",
						Method:    "Target.attachedToTarget",
						Params: proto.TargetAttachedToTarget{
							SessionID:          proto.TargetSessionID("worker-burst-" + string(rune('a'+i%26))),
							WaitingForDebugger: true,
							TargetInfo: &proto.TargetTargetInfo{
								TargetID:         "t-burst",
								Type:             "service_worker",
								BrowserContextID: "ctx-1",
							},
						},
					})
				}
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Page.lifecycleEvent",
					Params:    proto.PageLifecycleEvent{FrameID: "target-1", LoaderID: "loader-1", Name: "load"},
				})
				return true, proto.PageNavigateResult{FrameID: "target-1", LoaderID: "loader-1"}, nil
			}
			return false, nil, nil
		},
	))
	sessBurst, err := drvBurst.NewIncognitoSession(context.Background(), sessionOptions{
		TargetURL:      "https://example.com/",
		AcceptLanguage: "en-US,en;q=0.9",
		Stealth:        true,
	})
	if err != nil {
		t.Fatalf("burst NewIncognitoSession failed: %v", err)
	}
	if _, err := sessBurst.Navigate(context.Background(), "https://example.com/", WaitLoad); err != nil {
		_ = sessBurst.Close(context.Background())
		t.Fatalf("burst Navigate failed: %v", err)
	}
	if err := sessBurst.Close(context.Background()); err != nil {
		t.Fatalf("burst Close failed: %v", err)
	}
}

func TestPR16_GuaranteedResumeOnOverrideErrorAndSemaphoreSaturation(t *testing.T) {
	const headlessUA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/156.0.0.0 Safari/537.36"

	// 1. Even when Emulation.setLocaleOverride, Emulation.setUserAgentOverride,
	// AND Network.setUserAgentOverride all return CDP errors,
	// Runtime.runIfWaitingForDebugger MUST still be sent.
	resumedErrCh := make(chan string, 4)
	drvErr, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, emit func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Browser.getVersion":
				return true, proto.BrowserGetVersionResult{UserAgent: headlessUA}, nil
			case "Emulation.setLocaleOverride", "Emulation.setUserAgentOverride", "Network.setUserAgentOverride":
				if req.SessionID != "sess-1" {
					return true, nil, &cdp.Error{Code: -32000, Message: "worker target error"}
				}
				return true, map[string]any{}, nil
			case "Runtime.runIfWaitingForDebugger":
				resumedErrCh <- req.SessionID
				return true, map[string]any{}, nil
			case "Page.navigate":
				emit(mockCDPEvent{
					SessionID: "",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID:          "worker-err-1",
						WaitingForDebugger: true,
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-err-1",
							Type:             "service_worker",
							BrowserContextID: "ctx-1",
						},
					},
				})
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Page.lifecycleEvent",
					Params:    proto.PageLifecycleEvent{FrameID: "target-1", LoaderID: "loader-1", Name: "load"},
				})
				return true, proto.PageNavigateResult{FrameID: "target-1", LoaderID: "loader-1"}, nil
			}
			return false, nil, nil
		},
	))
	sessErr, err := drvErr.NewIncognitoSession(context.Background(), sessionOptions{
		TargetURL:      "https://example.com/",
		AcceptLanguage: "en-US,en;q=0.9",
		Stealth:        true,
	})
	if err != nil {
		t.Fatalf("NewIncognitoSession err case: %v", err)
	}
	if _, err := sessErr.Navigate(context.Background(), "https://example.com/", WaitLoad); err != nil {
		_ = sessErr.Close(context.Background())
		t.Fatalf("Navigate err case: %v", err)
	}
	select {
	case sid := <-resumedErrCh:
		if sid != "worker-err-1" {
			t.Fatalf("resumed session = %q, want worker-err-1", sid)
		}
	case <-time.After(3 * time.Second):
		_ = sessErr.Close(context.Background())
		t.Fatal("timed out waiting for Runtime.runIfWaitingForDebugger after override errors")
	}
	_ = sessErr.Close(context.Background())

	// 2. When concurrency semaphore is 100% saturated, dispatchWorkerStealth
	// MUST still send Runtime.runIfWaitingForDebugger for WaitingForDebugger=true
	// (never silently drop a paused worker!).
	var (
		resumedSat atomic.Int32
		satCh      = make(chan string, 2)
	)
	drvSat, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			if req.Method == "Runtime.runIfWaitingForDebugger" {
				resumedSat.Add(1)
				satCh <- req.SessionID
				return true, map[string]any{}, nil
			}
			return false, nil, nil
		},
	))
	fullSem := make(chan struct{}, 1)
	fullSem <- struct{}{} // pre-saturate semaphore
	var wg sync.WaitGroup
	ok := dispatchWorkerStealth(
		context.Background(),
		drvSat.cdpClient,
		"worker-saturated-1",
		&workerStealthConfig{locale: "en-US"},
		true,
		fullSem,
		&wg,
	)
	if !ok {
		t.Fatal("dispatchWorkerStealth returned false for WaitingForDebugger=true on saturated semaphore")
	}
	select {
	case sid := <-satCh:
		if sid != "worker-saturated-1" {
			t.Fatalf("saturated fallback resumed %q, want worker-saturated-1", sid)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Runtime.runIfWaitingForDebugger on saturated semaphore")
	}
	wg.Wait()
	if got := resumedSat.Load(); got != 1 {
		t.Fatalf("Runtime.runIfWaitingForDebugger calls = %d, want 1", got)
	}
}

func TestPR16_FilterRejectionFallbackAndLightweightDefaultContextScoping(t *testing.T) {
	const headlessUA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/156.0.0.0 Safari/537.36"

	// 1. If CDP rejects Target.setAutoAttach Filter with -32602, browser-level
	// degrades cleanly and page-level retries without Filter (still keeping
	// WaitForDebuggerOnStart: true).
	var (
		mu       sync.Mutex
		aaCalls  []mockCDPRequest
		aaParams []proto.TargetSetAutoAttach
	)
	drvFB, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Browser.getVersion":
				return true, proto.BrowserGetVersionResult{UserAgent: headlessUA}, nil
			case "Target.setAutoAttach":
				var p proto.TargetSetAutoAttach
				_ = json.Unmarshal(req.Params, &p)
				mu.Lock()
				aaCalls = append(aaCalls, req)
				aaParams = append(aaParams, p)
				mu.Unlock()
				if len(p.Filter) > 0 {
					return true, nil, &cdp.Error{Code: -32602, Message: "Invalid parameters: filter not supported"}
				}
				return true, map[string]any{}, nil
			}
			return false, nil, nil
		},
	))
	sessFB, err := drvFB.NewIncognitoSession(context.Background(), sessionOptions{
		TargetURL:      "https://example.com/",
		AcceptLanguage: "en-US,en;q=0.9",
		Stealth:        true,
	})
	if err != nil {
		t.Fatalf("NewIncognitoSession with rejected Filter failed: %v", err)
	}
	_ = sessFB.Close(context.Background())

	mu.Lock()
	if len(aaCalls) != 3 {
		mu.Unlock()
		t.Fatalf("Target.setAutoAttach attempts = %d, want 3 (browser w/ filter, page w/ filter, page fallback w/o filter)", len(aaCalls))
	}
	if aaCalls[2].SessionID != "sess-1" || len(aaParams[2].Filter) != 0 || !aaParams[2].WaitForDebuggerOnStart {
		mu.Unlock()
		t.Fatalf("page fallback Target.setAutoAttach = (sess=%q, %+v), want sess-1 unfiltered WaitForDebuggerOnStart=true", aaCalls[2].SessionID, aaParams[2])
	}
	mu.Unlock()

	// 2. LightweightCDP fallback to default context (s.contextID == ""):
	// page-level worker attachments with empty BrowserContextID apply overrides
	// & resume, while foreign BrowserContextID workers do NOT receive overrides.
	resumedLightCh := make(chan string, 4)
	var (
		lightMu       sync.Mutex
		lightOverrides = make(map[string]bool)
	)
	drvLightCtx, _ := newMockCDPDriver(t, true, defaultMockCDPHandler(
		func(req mockCDPRequest, emit func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Target.createBrowserContext":
				return true, nil, &cdp.Error{Code: -32601, Message: "'Target.createBrowserContext' wasn't found"}
			case "Browser.getVersion":
				return true, proto.BrowserGetVersionResult{UserAgent: headlessUA}, nil
			case "Emulation.setUserAgentOverride":
				if req.SessionID != "sess-1" {
					lightMu.Lock()
					lightOverrides[req.SessionID] = true
					lightMu.Unlock()
				}
				return true, map[string]any{}, nil
			case "Runtime.runIfWaitingForDebugger":
				resumedLightCh <- req.SessionID
				return true, map[string]any{}, nil
			case "Page.navigate":
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID:          "light-default-worker",
						WaitingForDebugger: true,
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-lw-1",
							Type:             "worker",
							BrowserContextID: "",
						},
					},
				})
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID:          "light-foreign-worker",
						WaitingForDebugger: true,
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-lw-2",
							Type:             "worker",
							BrowserContextID: "ctx-foreign",
						},
					},
				})
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Page.lifecycleEvent",
					Params:    proto.PageLifecycleEvent{FrameID: "target-1", LoaderID: "loader-1", Name: "load"},
				})
				return true, proto.PageNavigateResult{FrameID: "target-1", LoaderID: "loader-1"}, nil
			}
			return false, nil, nil
		},
	))
	sessLight, err := drvLightCtx.NewIncognitoSession(context.Background(), sessionOptions{
		TargetURL:      "https://example.com/",
		AcceptLanguage: "en-US,en;q=0.9",
		Stealth:        true,
	})
	if err != nil {
		t.Fatalf("LightweightCDP default-context session failed: %v", err)
	}
	if _, err := sessLight.Navigate(context.Background(), "https://example.com/", WaitLoad); err != nil {
		_ = sessLight.Close(context.Background())
		t.Fatalf("LightweightCDP Navigate failed: %v", err)
	}
	gotLightResumed := make(map[string]bool)
	for len(gotLightResumed) < 2 {
		select {
		case sid := <-resumedLightCh:
			gotLightResumed[sid] = true
		case <-time.After(2 * time.Second):
			_ = sessLight.Close(context.Background())
			t.Fatalf("timed out waiting for lightweight worker resumes; got=%v", gotLightResumed)
		}
	}
	_ = sessLight.Close(context.Background())

	lightMu.Lock()
	if !lightOverrides["light-default-worker"] {
		lightMu.Unlock()
		t.Fatal("expected page-level default-context worker to receive override")
	}
	if lightOverrides["light-foreign-worker"] {
		lightMu.Unlock()
		t.Fatal("foreign BrowserContext worker must not receive override from default-context session")
	}
	lightMu.Unlock()
}

func TestPRG2_LaunchArgsWebRTCAndDefaultStealthLang(t *testing.T) {
	// 1. Stealth with empty Locale emits --lang=en-US, --accept-lang=en-US,en, and both WebRTC flags.
	cfgStealth := DefaultConfig()
	cfgStealth.Stealth = true
	cfgStealth.normalize()
	stealthArgs := buildChromiumArgs(cfgStealth, "/tmp/stealth")
	for _, want := range []string{
		"--lang=en-US",
		"--accept-lang=en-US,en",
		"--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
		"--enforce-webrtc-ip-permission-check",
	} {
		if !slices.Contains(stealthArgs, want) {
			t.Fatalf("stealth args missing %q: %v", want, stealthArgs)
		}
	}
	if slices.Contains(stealthArgs, "--accept-lang=en-US") {
		t.Fatalf("stealth args must include bare primary tag in --accept-lang: %v", stealthArgs)
	}

	// 2. Stealth with explicit Locale emits --lang=<locale> and --accept-lang with bare primary tag.
	for _, tc := range []struct {
		locale         string
		wantLang       string
		wantAcceptLang string
	}{
		{locale: "de_DE", wantLang: "--lang=de-DE", wantAcceptLang: "--accept-lang=de-DE,de"},
		{locale: "zh-CN", wantLang: "--lang=zh-CN", wantAcceptLang: "--accept-lang=zh-CN,zh"},
		{locale: "fr", wantLang: "--lang=fr", wantAcceptLang: "--accept-lang=fr"},
	} {
		cfgStealthLocale := DefaultConfig()
		cfgStealthLocale.Stealth = true
		cfgStealthLocale.Locale = tc.locale
		cfgStealthLocale.normalize()
		stealthLocaleArgs := buildChromiumArgs(cfgStealthLocale, "/tmp/stealth-"+tc.locale)
		for _, want := range []string{tc.wantLang, tc.wantAcceptLang} {
			if !slices.Contains(stealthLocaleArgs, want) {
				t.Fatalf("locale=%q expected %q, got %v", tc.locale, want, stealthLocaleArgs)
			}
		}
		if slices.Contains(stealthLocaleArgs, "--lang=en-US") || slices.Contains(stealthLocaleArgs, "--accept-lang=en-US,en") {
			t.Fatalf("locale=%q unexpected en-US flags when explicit Locale is set: %v", tc.locale, stealthLocaleArgs)
		}
	}

	// 3. Proxy emits both WebRTC leak-prevention flags even when Stealth=false.
	cfgProxy := DefaultConfig()
	cfgProxy.Proxy = "http://127.0.0.1:8080"
	cfgProxy.normalize()
	proxyArgs := buildChromiumArgs(cfgProxy, "/tmp/proxy")
	for _, want := range []string{
		"--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
		"--enforce-webrtc-ip-permission-check",
	} {
		if !slices.Contains(proxyArgs, want) {
			t.Fatalf("proxy args missing %q: %v", want, proxyArgs)
		}
	}
	if slices.Contains(proxyArgs, "--lang=en-US") || slices.Contains(proxyArgs, "--accept-lang=en-US,en") {
		t.Fatalf("unexpected stealth lang flags in non-stealth proxy args: %v", proxyArgs)
	}

	// 4. Default config omits WebRTC flags, --lang=, --accept-lang=, and --user-agent=.
	cfgDefault := DefaultConfig()
	cfgDefault.normalize()
	defaultArgs := buildChromiumArgs(cfgDefault, "/tmp/default")
	for _, forbidden := range []string{
		"--lang=en-US",
		"--accept-lang=en-US",
		"--accept-lang=en-US,en",
		"--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
		"--enforce-webrtc-ip-permission-check",
	} {
		if slices.Contains(defaultArgs, forbidden) {
			t.Fatalf("default args must omit %q: %v", forbidden, defaultArgs)
		}
	}
	for _, a := range defaultArgs {
		if strings.HasPrefix(strings.ToLower(a), "--user-agent=") {
			t.Fatalf("non-stealth default args must omit --user-agent=: %v", defaultArgs)
		}
	}
}

func TestPR16_StealthProcessUserAgentAndAcceptLangFlags(t *testing.T) {
	// 1. parseChromeMajorVersion handles Chrome, Chrome for Testing, Chromium, Edge, and invalid inputs.
	cases := []struct {
		in   string
		want string
	}{
		{"Google Chrome for Testing 156.0.8078.4 \n", "156"},
		{"Google Chrome 146.0.7680.153", "146"},
		{"Chromium 128.0.6613.119 snap", "128"},
		{"HeadlessChrome/156.0.7680.153", "156"},
		{"garbage output without version", ""},
		{"0.0.0.0", ""},
	}
	for _, tc := range cases {
		if got := parseChromeMajorVersion(tc.in); got != tc.want {
			t.Fatalf("parseChromeMajorVersion(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	// 2. platformReducedChromeUA produces coherent platform UAs without HeadlessChrome/.
	if got := platformReducedChromeUA("darwin", "156"); got != "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36" {
		t.Fatalf("darwin UA = %q", got)
	}
	if got := platformReducedChromeUA("linux", "156"); got != "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36" {
		t.Fatalf("linux UA = %q", got)
	}
	if got := platformReducedChromeUA("windows", "156"); got != "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36" {
		t.Fatalf("windows UA = %q", got)
	}
	if got := platformReducedChromeUA("darwin", ""); got != "" {
		t.Fatalf("empty major UA = %q, want empty", got)
	}

	// 3. Explicit cfg.UserAgent in stealth mode is sanitized (no HeadlessChrome/)
	// and wins over probedStealthUA.
	cfgExplicit := DefaultConfig()
	cfgExplicit.Stealth = true
	cfgExplicit.UserAgent = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/144.0.0.0 Safari/537.36"
	cfgExplicit.normalize()
	explicitArgs := buildChromiumArgsWithUA(cfgExplicit, "/tmp/ua-exp", "Mozilla/5.0 ... Chrome/156.0.0.0 Safari/537.36")
	wantExplicit := "--user-agent=Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/144.0.0.0 Safari/537.36"
	if !slices.Contains(explicitArgs, wantExplicit) {
		t.Fatalf("expected %q in %v", wantExplicit, explicitArgs)
	}

	// 4. Empty cfg.UserAgent uses probedStealthUA in stealth mode.
	cfgProbed := DefaultConfig()
	cfgProbed.Stealth = true
	cfgProbed.normalize()
	probedUA := platformReducedChromeUA(runtime.GOOS, "156")
	probedArgs := buildChromiumArgsWithUA(cfgProbed, "/tmp/ua-probe", probedUA)
	if !slices.Contains(probedArgs, "--user-agent="+probedUA) {
		t.Fatalf("expected --user-agent=%s in %v", probedUA, probedArgs)
	}
	for _, a := range probedArgs {
		if strings.Contains(a, "HeadlessChrome/") {
			t.Fatalf("stealth launch args leaked HeadlessChrome/: %v", probedArgs)
		}
	}

	// 5. ExtraArgs passing --user-agent= or --accept-lang= (case-insensitive)
	// suppresses auto-injected flags so user overrides stay authoritative.
	cfgOverride := DefaultConfig()
	cfgOverride.Stealth = true
	cfgOverride.UserAgent = "Mozilla/5.0 Chrome/144.0.0.0"
	cfgOverride.ExtraArgs = []string{"--User-Agent=CustomUA/1.0", "--Accept-Lang=ja-JP"}
	cfgOverride.normalize()
	overrideArgs := buildChromiumArgsWithUA(cfgOverride, "/tmp/ua-override", probedUA)
	uaFlagCount := 0
	alFlagCount := 0
	for _, a := range overrideArgs {
		lower := strings.ToLower(a)
		if strings.HasPrefix(lower, "--user-agent=") {
			uaFlagCount++
		}
		if strings.HasPrefix(lower, "--accept-lang=") {
			alFlagCount++
		}
	}
	if uaFlagCount != 1 {
		t.Fatalf("--user-agent flag count = %d, want 1 (ExtraArgs override only): %v", uaFlagCount, overrideArgs)
	}
	if alFlagCount != 1 {
		t.Fatalf("--accept-lang flag count = %d, want 1 (ExtraArgs override only): %v", alFlagCount, overrideArgs)
	}

	// 6. resolveStealthProcessUA probes `<binPath> --version` once and caches,
	// falling back safely to "" on probe error.
	if runtime.GOOS != "windows" {
		tmpDir := t.TempDir()
		fakeBin := filepath.Join(tmpDir, "fake-chrome")
		script := "#!/bin/sh\necho 'Google Chrome for Testing 156.0.8078.4'\n"
		if err := os.WriteFile(fakeBin, []byte(script), 0o755); err != nil {
			t.Fatalf("write fake chrome script: %v", err)
		}
		factory := newRodFactory(cfgProbed)
		gotUA := factory.resolveStealthProcessUA(context.Background(), fakeBin)
		if gotUA != probedUA {
			t.Fatalf("resolveStealthProcessUA = %q, want %q", gotUA, probedUA)
		}
		// Remove script to prove second call uses cached result.
		_ = os.Remove(fakeBin)
		if gotCached := factory.resolveStealthProcessUA(context.Background(), fakeBin); gotCached != probedUA {
			t.Fatalf("cached resolveStealthProcessUA = %q, want %q", gotCached, probedUA)
		}
		// Non-existent binary degrades safely to "".
		factoryBad := newRodFactory(cfgProbed)
		if gotBad := factoryBad.resolveStealthProcessUA(context.Background(), filepath.Join(tmpDir, "missing-chrome")); gotBad != "" {
			t.Fatalf("missing binary resolveStealthProcessUA = %q, want empty", gotBad)
		}
	}
}

func TestPRG2_DarwinChromeBundleExecutablePriority(t *testing.T) {
	const (
		sysApp  = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
		homeDir = "/Users/tester"
	)
	userApp := filepath.Join(homeDir, "Applications", "Google Chrome.app", "Contents", "MacOS", "Google Chrome")
	errNotFound := errors.New("not found")

	makeExists := func(paths ...string) func(string) bool {
		set := make(map[string]bool, len(paths))
		for _, p := range paths {
			set[p] = true
		}
		return func(p string) bool { return set[p] }
	}
	makeLookPath := func(bins map[string]string) func(string) (string, error) {
		return func(name string) (string, error) {
			if p, ok := bins[name]; ok {
				return p, nil
			}
			return "", errNotFound
		}
	}

	// 1. Explicit path wins over everything.
	got, err := resolveExecutablePathWith(
		"/opt/custom/chrome",
		"darwin",
		homeDir,
		makeExists("/opt/custom/chrome", sysApp, userApp),
		makeLookPath(map[string]string{"google-chrome": "/usr/local/bin/google-chrome", "chromium": "/opt/homebrew/bin/chromium"}),
		func() (string, bool) { return "/fallback/chrome", true },
	)
	if err != nil || got != "/opt/custom/chrome" {
		t.Fatalf("explicit = (%q, %v), want /opt/custom/chrome", got, err)
	}

	// 2. google-chrome in PATH still wins over macOS .app bundles.
	got, err = resolveExecutablePathWith(
		"",
		"darwin",
		homeDir,
		makeExists(sysApp, userApp),
		makeLookPath(map[string]string{"google-chrome": "/usr/local/bin/google-chrome", "chromium": "/opt/homebrew/bin/chromium"}),
		nil,
	)
	if err != nil || got != "/usr/local/bin/google-chrome" {
		t.Fatalf("google-chrome PATH = (%q, %v), want /usr/local/bin/google-chrome", got, err)
	}

	// 3. On darwin, /Applications/Google Chrome.app wins over PATH chromium.
	got, err = resolveExecutablePathWith(
		"",
		"darwin",
		homeDir,
		makeExists(sysApp, userApp),
		makeLookPath(map[string]string{"chromium": "/opt/homebrew/bin/chromium"}),
		nil,
	)
	if err != nil || got != sysApp {
		t.Fatalf("darwin /Applications = (%q, %v), want %q", got, err, sysApp)
	}

	// 4. On darwin, ~/Applications/Google Chrome.app wins over PATH chromium when /Applications is absent.
	got, err = resolveExecutablePathWith(
		"",
		"darwin",
		homeDir,
		makeExists(userApp),
		makeLookPath(map[string]string{"chromium": "/opt/homebrew/bin/chromium"}),
		nil,
	)
	if err != nil || got != userApp {
		t.Fatalf("darwin ~/Applications = (%q, %v), want %q", got, err, userApp)
	}

	// 5. On darwin, falls back to PATH chromium when neither .app bundle exists.
	got, err = resolveExecutablePathWith(
		"",
		"darwin",
		homeDir,
		makeExists(),
		makeLookPath(map[string]string{"chromium": "/opt/homebrew/bin/chromium"}),
		nil,
	)
	if err != nil || got != "/opt/homebrew/bin/chromium" {
		t.Fatalf("darwin fallback chromium = (%q, %v), want /opt/homebrew/bin/chromium", got, err)
	}

	// 6. On linux, macOS .app paths are ignored and PATH chromium is selected.
	got, err = resolveExecutablePathWith(
		"",
		"linux",
		homeDir,
		makeExists(sysApp, userApp),
		makeLookPath(map[string]string{"chromium": "/usr/bin/chromium"}),
		nil,
	)
	if err != nil || got != "/usr/bin/chromium" {
		t.Fatalf("linux chromium = (%q, %v), want /usr/bin/chromium", got, err)
	}
}

func TestWebRTCPreferencesSeeding(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
		want bool
	}{
		{name: "default", cfg: DefaultConfig(), want: false},
		{name: "whitespace-proxy", cfg: Config{Proxy: "   "}, want: false},
		{name: "stealth", cfg: Config{Stealth: true}, want: true},
		{name: "block-private-ips", cfg: Config{BlockPrivateIPs: true}, want: true},
		{name: "safe-dialer", cfg: Config{SafeDialer: anansi.NewSafeDialer()}, want: true},
		{name: "proxy", cfg: Config{Proxy: "http://127.0.0.1:8080"}, want: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldRestrictWebRTC(tc.cfg); got != tc.want {
				t.Fatalf("shouldRestrictWebRTC(%s) = %v, want %v", tc.name, got, tc.want)
			}

			dir := t.TempDir()
			if err := seedChromiumPreferences(dir, tc.cfg); err != nil {
				t.Fatalf("seedChromiumPreferences(%s) failed: %v", tc.name, err)
			}

			prefsPath := filepath.Join(dir, "Default", "Preferences")
			raw, err := os.ReadFile(prefsPath)
			if !tc.want {
				if !os.IsNotExist(err) {
					t.Fatalf("expected %s not to exist when WebRTC restriction is off, got err=%v data=%q", prefsPath, err, string(raw))
				}
				return
			}
			if err != nil {
				t.Fatalf("read %s: %v", prefsPath, err)
			}

			var parsed map[string]any
			if err := json.Unmarshal(raw, &parsed); err != nil {
				t.Fatalf("unmarshal %s (%q): %v", prefsPath, string(raw), err)
			}
			webrtcObj, ok := parsed["webrtc"].(map[string]any)
			if !ok {
				t.Fatalf("missing webrtc object in %s: %s", prefsPath, string(raw))
			}
			if gotPolicy, ok := webrtcObj["ip_handling_policy"].(string); !ok || gotPolicy != "disable_non_proxied_udp" {
				t.Fatalf("webrtc.ip_handling_policy = %#v, want disable_non_proxied_udp", webrtcObj["ip_handling_policy"])
			}
			if gotMulti, ok := webrtcObj["multiple_routes_enabled"].(bool); !ok || gotMulti {
				t.Fatalf("webrtc.multiple_routes_enabled = %#v, want false", webrtcObj["multiple_routes_enabled"])
			}
			if gotUDP, ok := webrtcObj["nonproxied_udp_enabled"].(bool); !ok || gotUDP {
				t.Fatalf("webrtc.nonproxied_udp_enabled = %#v, want false", webrtcObj["nonproxied_udp_enabled"])
			}
		})
	}

	// Error paths: empty userDataDir and non-directory userDataDir both fail cleanly.
	if err := seedChromiumPreferences("", Config{Stealth: true}); err == nil {
		t.Fatal("expected error for empty userDataDir when WebRTC restriction is active")
	}
	blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blockingFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("write blocking file: %v", err)
	}
	if err := seedChromiumPreferences(blockingFile, Config{Stealth: true}); err == nil {
		t.Fatal("expected error when userDataDir is a regular file")
	}
}

func TestStandaloneStealthLocaleSyncAndBarePrimarySubtag(t *testing.T) {
	// 1. Direct unit tests for resolveEffectiveLocaleForMode.
	localeCases := []struct {
		locale     string
		acceptLang string
		stealth    bool
		want       string
	}{
		{"", "", true, "en-US"},
		{"", "", false, ""},
		{"de_DE", "", true, "de-DE"},
		{"de-DE", "", false, "de-DE"},
		{"", "fr-FR,fr;q=0.9,en;q=0.8", true, "fr-FR"},
		{"", "fr-FR,fr;q=0.9,en;q=0.8", false, "fr-FR"},
		{"", "*;q=0", true, "en-US"},
		{"", "*;q=0", false, ""},
	}
	for _, tc := range localeCases {
		if got := resolveEffectiveLocaleForMode(tc.locale, tc.acceptLang, tc.stealth); got != tc.want {
			t.Fatalf("resolveEffectiveLocaleForMode(%q, %q, %v) = %q, want %q", tc.locale, tc.acceptLang, tc.stealth, got, tc.want)
		}
	}

	const headlessUA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/156.0.0.0 Safari/537.36"

	runCapture := func(t *testing.T, opts []Option, req *anansi.Request, emitWorkers bool) (
		pageLocales []proto.EmulationSetLocaleOverride,
		pageUAs []proto.EmulationSetUserAgentOverride,
		workerLocales map[string]proto.EmulationSetLocaleOverride,
		workerUAs map[string]proto.EmulationSetUserAgentOverride,
	) {
		t.Helper()
		var (
			mu          sync.Mutex
			emitted     bool
			resumed     = make(chan string, 4)
			wLocales    = make(map[string]proto.EmulationSetLocaleOverride)
			wUAs        = make(map[string]proto.EmulationSetUserAgentOverride)
		)
		drv, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
			func(r mockCDPRequest, emit func(mockCDPEvent)) (bool, any, *cdp.Error) {
				switch r.Method {
				case "Browser.getVersion":
					return true, proto.BrowserGetVersionResult{
						Product:   "HeadlessChrome/156.0.7680.153",
						UserAgent: headlessUA,
					}, nil
				case "Emulation.setLocaleOverride":
					var p proto.EmulationSetLocaleOverride
					_ = json.Unmarshal(r.Params, &p)
					mu.Lock()
					if r.SessionID == "sess-1" {
						pageLocales = append(pageLocales, p)
					} else {
						wLocales[r.SessionID] = p
					}
					mu.Unlock()
					return true, map[string]any{}, nil
				case "Emulation.setUserAgentOverride":
					var p proto.EmulationSetUserAgentOverride
					_ = json.Unmarshal(r.Params, &p)
					mu.Lock()
					if r.SessionID == "sess-1" {
						pageUAs = append(pageUAs, p)
					} else {
						wUAs[r.SessionID] = p
					}
					mu.Unlock()
					return true, map[string]any{}, nil
				case "Runtime.runIfWaitingForDebugger":
					resumed <- r.SessionID
					return true, map[string]any{}, nil
				case "Page.navigate":
					if emitWorkers {
						mu.Lock()
						shouldEmit := !emitted
						emitted = true
						mu.Unlock()
						if shouldEmit {
							emit(mockCDPEvent{
								SessionID: "sess-1",
								Method:    "Target.attachedToTarget",
								Params: proto.TargetAttachedToTarget{
									SessionID:          "standalone-dedicated-worker",
									WaitingForDebugger: true,
									TargetInfo: &proto.TargetTargetInfo{
										TargetID:         "t-dw",
										Type:             "worker",
										BrowserContextID: "ctx-1",
									},
								},
							})
							emit(mockCDPEvent{
								SessionID: "",
								Method:    "Target.attachedToTarget",
								Params: proto.TargetAttachedToTarget{
									SessionID:          "standalone-shared-worker",
									WaitingForDebugger: true,
									TargetInfo: &proto.TargetTargetInfo{
										TargetID:         "t-sw",
										Type:             "shared_worker",
										BrowserContextID: "ctx-1",
									},
								},
							})
							for i := 0; i < 2; i++ {
								select {
								case <-resumed:
								case <-time.After(2 * time.Second):
									t.Errorf("timed out waiting for worker resume %d", i)
								}
							}
						}
					}
					return false, nil, nil
				}
				return false, nil, nil
			},
		))

		allOpts := append([]Option{withBrowserFactory(&staticDriverFactory{driver: drv})}, opts...)
		dl := NewRenderDownloader(allOpts...)
		defer dl.Close()

		if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: req}); err != nil {
			t.Fatalf("Download failed: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		return pageLocales, pageUAs, wLocales, wUAs
	}

	t.Run("standalone_stealth_defaults_en_US_with_bare_primary_and_worker_sync", func(t *testing.T) {
		pLoc, pUA, wLoc, wUA := runCapture(t, []Option{WithStealth(true)}, anansi.NewRequest("https://example.com/"), true)
		if len(pLoc) != 1 || pLoc[0].Locale != "en_US" {
			t.Fatalf("page Emulation.setLocaleOverride = %+v, want [{Locale:en_US}]", pLoc)
		}
		if len(pUA) != 1 || pUA[0].AcceptLanguage != "en-US,en" {
			t.Fatalf("page Emulation.setUserAgentOverride = %+v, want AcceptLanguage=en-US,en", pUA)
		}
		for _, ws := range []string{"standalone-dedicated-worker", "standalone-shared-worker"} {
			if got, ok := wLoc[ws]; !ok || got.Locale != "en_US" {
				t.Fatalf("worker %q locale override = (%+v, %v), want en_US", ws, got, ok)
			}
			if got, ok := wUA[ws]; !ok || got.AcceptLanguage != "en-US,en" {
				t.Fatalf("worker %q UA AcceptLanguage = (%+v, %v), want en-US,en", ws, got, ok)
			}
		}
	})

	t.Run("standalone_stealth_with_explicit_user_agent_still_syncs_en_US_and_bare_tag", func(t *testing.T) {
		customUA := "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36"
		pLoc, pUA, _, _ := runCapture(t, []Option{WithStealth(true), WithUserAgent(customUA)}, anansi.NewRequest("https://example.com/"), false)
		if len(pLoc) != 1 || pLoc[0].Locale != "en_US" {
			t.Fatalf("page Emulation.setLocaleOverride = %+v, want [{Locale:en_US}]", pLoc)
		}
		if len(pUA) != 1 || pUA[0].AcceptLanguage != "en-US,en" {
			t.Fatalf("page Emulation.setUserAgentOverride = %+v, want AcceptLanguage=en-US,en", pUA)
		}
	})

	t.Run("stealth_explicit_locale_de_DE", func(t *testing.T) {
		pLoc, pUA, _, _ := runCapture(t, []Option{WithStealth(true), WithLocale("de-DE")}, anansi.NewRequest("https://example.com/"), false)
		if len(pLoc) != 1 || pLoc[0].Locale != "de_DE" {
			t.Fatalf("page Emulation.setLocaleOverride = %+v, want [{Locale:de_DE}]", pLoc)
		}
		if len(pUA) != 1 || pUA[0].AcceptLanguage != "de-DE,de" {
			t.Fatalf("page Emulation.setUserAgentOverride = %+v, want AcceptLanguage=de-DE,de", pUA)
		}
	})

	t.Run("stealth_explicit_accept_language", func(t *testing.T) {
		req := anansi.NewRequest("https://example.com/", anansi.WithHeader("Accept-Language", "fr-FR,fr;q=0.9,en;q=0.8"))
		pLoc, pUA, _, _ := runCapture(t, []Option{WithStealth(true)}, req, false)
		if len(pLoc) != 1 || pLoc[0].Locale != "fr_FR" {
			t.Fatalf("page Emulation.setLocaleOverride = %+v, want [{Locale:fr_FR}]", pLoc)
		}
		if len(pUA) != 1 || pUA[0].AcceptLanguage != "fr-FR,fr,en" {
			t.Fatalf("page Emulation.setUserAgentOverride = %+v, want AcceptLanguage=fr-FR,fr,en", pUA)
		}
	})

	t.Run("non_stealth_default_does_not_force_locale_or_ua_override", func(t *testing.T) {
		pLoc, pUA, _, _ := runCapture(t, nil, anansi.NewRequest("https://example.com/"), false)
		if len(pLoc) != 0 {
			t.Fatalf("non-stealth default must not call Emulation.setLocaleOverride, got %+v", pLoc)
		}
		if len(pUA) != 0 {
			t.Fatalf("non-stealth default must not call Emulation.setUserAgentOverride, got %+v", pUA)
		}
	})

	t.Run("non_stealth_explicit_ua_does_not_force_en_US", func(t *testing.T) {
		customUA := "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36"
		pLoc, pUA, _, _ := runCapture(t, []Option{WithUserAgent(customUA)}, anansi.NewRequest("https://example.com/"), false)
		if len(pLoc) != 0 {
			t.Fatalf("non-stealth explicit UA must not call Emulation.setLocaleOverride, got %+v", pLoc)
		}
		if len(pUA) != 1 || pUA[0].AcceptLanguage != "" {
			t.Fatalf("non-stealth explicit UA AcceptLanguage = %+v, want empty", pUA)
		}
	})
}

func TestStealthProfileChimeraGuard(t *testing.T) {
	const (
		mac156HeadlessUA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/156.0.0.0 Safari/537.36"
		mac156CleanUA    = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36"
		linux150UA       = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36"
		custom142WinUA   = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36"
	)

	findBuiltin := func(name string) anansi.BrowserProfile {
		t.Helper()
		for _, p := range anansi.BuiltinProfiles(anansi.CategoryChrome, anansi.CategoryMobileChrome) {
			if p.Name == name {
				return p.Clone()
			}
		}
		t.Fatalf("builtin profile %q not found", name)
		return anansi.BrowserProfile{}
	}

	chrome150Mac := findBuiltin("chrome_150_macos")
	chrome150Linux := findBuiltin("chrome_150_linux")
	chrome156Mac := chrome150Mac.Clone()
	chrome156Mac.Name = "chrome_156_macos"
	chrome156Mac.Version = "156.0.7999.10"
	chrome156Mac.UA = mac156CleanUA
	sec156, full156 := anansi.ChromiumSecCHUA("Google Chrome", "156", "156.0.7999.10")
	chrome156Mac.Headers["Sec-Ch-Ua"] = sec156
	chrome156Mac.Headers["Accept-Language"] = "ja-JP,ja;q=0.9"
	chrome156Mac.HighEntropyHints["Sec-Ch-Ua-Full-Version"] = `"156.0.7999.10"`
	chrome156Mac.HighEntropyHints["Sec-Ch-Ua-Full-Version-List"] = full156
	chrome156Mac.HighEntropyHints["Sec-Ch-Ua-Platform-Version"] = `"15.2.0"`

	chrome156Win := findBuiltin("chrome_150_windows")
	chrome156Win.Name = "chrome_156_windows"
	chrome156Win.Version = "156.0.7999.10"
	chrome156Win.UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36"
	chrome156Win.Headers["Sec-Ch-Ua"] = sec156
	chrome156Win.Headers["Accept-Language"] = "de-DE,de;q=0.9"
	chrome156Win.HighEntropyHints["Sec-Ch-Ua-Full-Version"] = `"156.0.7999.10"`
	chrome156Win.HighEntropyHints["Sec-Ch-Ua-Full-Version-List"] = full156

	// 1. Direct helper checks.
	if !isProfileStampedUserAgent("", chrome150Mac.UA, &chrome150Mac) {
		t.Fatal("expected profile UA with empty defaultUA to be classified as profile-stamped")
	}
	if isProfileStampedUserAgent(custom142WinUA, chrome150Mac.UA, &chrome150Mac) {
		t.Fatal("expected non-empty defaultUA to bypass profile-stamped guard")
	}
	if isProfileStampedUserAgent("", custom142WinUA, &chrome150Mac) {
		t.Fatal("expected custom request UA != profile.UA to bypass profile-stamped guard")
	}
	if !profileMatchesNativeBrowser(&chrome156Mac, mac156HeadlessUA, "HeadlessChrome/156.0.7680.153", "linux") {
		t.Fatal("expected matching macOS Chrome 156 profile to match native macOS Chrome 156")
	}
	if profileMatchesNativeBrowser(&chrome150Mac, mac156HeadlessUA, "HeadlessChrome/156.0.7680.153", "darwin") {
		t.Fatal("expected Chrome 150 macOS profile to mismatch native Chrome 156 macOS")
	}
	if profileMatchesNativeBrowser(&chrome156Win, mac156HeadlessUA, "HeadlessChrome/156.0.7680.153", "darwin") {
		t.Fatal("expected Chrome 156 Windows profile to mismatch native Chrome 156 macOS")
	}
	if !profileMatchesNativeBrowser(&chrome150Linux, linux150UA, "Chrome/150.0.7918.65", "darwin") {
		t.Fatal("expected Linux profile to match remote Linux Chrome 150 regardless of host GOOS")
	}
	if profileMatchesNativeBrowser(&chrome150Mac, linux150UA, "Chrome/150.0.7918.65", "darwin") {
		t.Fatal("expected macOS profile to mismatch remote Linux Chrome 150 regardless of host GOOS")
	}
	if !profileMatchesNativeBrowser(&chrome156Mac, "HeadlessChrome/156.0.0.0", "", "darwin") {
		t.Fatal("expected hostGOOS fallback when nativeUA omits OS token")
	}
	if profileMatchesNativeBrowser(&chrome156Win, "HeadlessChrome/156.0.0.0", "", "darwin") {
		t.Fatal("expected hostGOOS fallback to reject Windows profile on darwin")
	}
	if !profileMatchesNativeBrowser(&chrome150Mac, "", "", "darwin") {
		t.Fatal("expected empty Browser.getVersion to degrade cleanly without dropping profile")
	}

	runSession := func(
		t *testing.T,
		versionRes *proto.BrowserGetVersionResult,
		versionErr *cdp.Error,
		opts []Option,
		attempt *anansi.Attempt,
		emitWorkers bool,
	) (
		pageLocales []proto.EmulationSetLocaleOverride,
		pageUAs []proto.EmulationSetUserAgentOverride,
		workerLocales map[string]proto.EmulationSetLocaleOverride,
		workerUAs map[string]proto.EmulationSetUserAgentOverride,
	) {
		t.Helper()
		var (
			mu       sync.Mutex
			emitted  bool
			resumed  = make(chan string, 4)
			wLocales = make(map[string]proto.EmulationSetLocaleOverride)
			wUAs     = make(map[string]proto.EmulationSetUserAgentOverride)
		)
		drv, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
			func(r mockCDPRequest, emit func(mockCDPEvent)) (bool, any, *cdp.Error) {
				switch r.Method {
				case "Browser.getVersion":
					if versionErr != nil {
						return true, nil, versionErr
					}
					if versionRes != nil {
						return true, *versionRes, nil
					}
					return true, proto.BrowserGetVersionResult{}, nil
				case "Emulation.setLocaleOverride":
					var p proto.EmulationSetLocaleOverride
					_ = json.Unmarshal(r.Params, &p)
					mu.Lock()
					if r.SessionID == "sess-1" {
						pageLocales = append(pageLocales, p)
					} else {
						wLocales[r.SessionID] = p
					}
					mu.Unlock()
					return true, map[string]any{}, nil
				case "Emulation.setUserAgentOverride":
					var p proto.EmulationSetUserAgentOverride
					_ = json.Unmarshal(r.Params, &p)
					mu.Lock()
					if r.SessionID == "sess-1" {
						pageUAs = append(pageUAs, p)
					} else {
						wUAs[r.SessionID] = p
					}
					mu.Unlock()
					return true, map[string]any{}, nil
				case "Runtime.runIfWaitingForDebugger":
					resumed <- r.SessionID
					return true, map[string]any{}, nil
				case "Page.navigate":
					if emitWorkers {
						mu.Lock()
						shouldEmit := !emitted
						emitted = true
						mu.Unlock()
						if shouldEmit {
							emit(mockCDPEvent{
								SessionID: "sess-1",
								Method:    "Target.attachedToTarget",
								Params: proto.TargetAttachedToTarget{
									SessionID:          "chimera-dw",
									WaitingForDebugger: true,
									TargetInfo: &proto.TargetTargetInfo{
										TargetID:         "t-dw",
										Type:             "worker",
										BrowserContextID: "ctx-1",
									},
								},
							})
							emit(mockCDPEvent{
								SessionID: "",
								Method:    "Target.attachedToTarget",
								Params: proto.TargetAttachedToTarget{
									SessionID:          "chimera-sw",
									WaitingForDebugger: true,
									TargetInfo: &proto.TargetTargetInfo{
										TargetID:         "t-sw",
										Type:             "shared_worker",
										BrowserContextID: "ctx-1",
									},
								},
							})
							for i := 0; i < 2; i++ {
								select {
								case <-resumed:
								case <-time.After(2 * time.Second):
									t.Errorf("timed out waiting for worker resume %d", i)
								}
							}
						}
					}
					return false, nil, nil
				}
				return false, nil, nil
			},
		))
		allOpts := append([]Option{withBrowserFactory(&staticDriverFactory{driver: drv})}, opts...)
		dl := NewRenderDownloader(allOpts...)
		defer dl.Close()

		if _, err := dl.Download(context.Background(), attempt); err != nil {
			t.Fatalf("Download failed: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		return pageLocales, pageUAs, wLocales, wUAs
	}

	mac156Ver := &proto.BrowserGetVersionResult{
		Product:   "HeadlessChrome/156.0.7680.153",
		UserAgent: mac156HeadlessUA,
	}

	t.Run("mismatched_major_falls_back_to_native_and_preserves_accept_language", func(t *testing.T) {
		prof := chrome150Mac.Clone()
		prof.Headers["Accept-Language"] = "fr-FR,fr;q=0.9"
		req := anansi.NewRequest("https://example.com/",
			anansi.WithHeader("User-Agent", prof.UA),
			anansi.WithHeader("Accept-Language", "fr-FR,fr;q=0.9"),
		)
		pLoc, pUA, wLoc, wUA := runSession(t, mac156Ver, nil, []Option{WithStealth(true)}, &anansi.Attempt{
			Request: req,
			Profile: &prof,
		}, true)

		if len(pLoc) != 1 || pLoc[0].Locale != "fr_FR" {
			t.Fatalf("page locale = %+v, want fr_FR", pLoc)
		}
		if len(pUA) != 1 {
			t.Fatalf("page UA overrides = %d, want 1", len(pUA))
		}
		ov := pUA[0]
		if ov.UserAgent != mac156CleanUA {
			t.Fatalf("page UserAgent = %q, want native %q", ov.UserAgent, mac156CleanUA)
		}
		if ov.AcceptLanguage != "fr-FR,fr" {
			t.Fatalf("page AcceptLanguage = %q, want fr-FR,fr", ov.AcceptLanguage)
		}
		if ov.Platform != "MacIntel" {
			t.Fatalf("page Platform = %q, want MacIntel", ov.Platform)
		}
		if ov.UserAgentMetadata == nil || !hasBrandVersion(ov.UserAgentMetadata.Brands, "Google Chrome", "156") {
			t.Fatalf("page UserAgentMetadata missing Google Chrome 156: %+v", ov.UserAgentMetadata)
		}
		if ov.UserAgentMetadata.FullVersion != "156.0.7680.153" {
			t.Fatalf("page FullVersion = %q, want 156.0.7680.153", ov.UserAgentMetadata.FullVersion)
		}
		for _, ws := range []string{"chimera-dw", "chimera-sw"} {
			if got, ok := wLoc[ws]; !ok || got.Locale != "fr_FR" {
				t.Fatalf("worker %q locale = (%+v, %v), want fr_FR", ws, got, ok)
			}
			if got, ok := wUA[ws]; !ok || got.UserAgent != mac156CleanUA || got.AcceptLanguage != "fr-FR,fr" {
				t.Fatalf("worker %q UA = (%+v, %v), want %q + fr-FR,fr", ws, got, ok, mac156CleanUA)
			}
		}
	})

	t.Run("mismatched_os_same_major_falls_back_to_native_and_preserves_accept_language", func(t *testing.T) {
		prof := chrome156Win.Clone()
		req := anansi.NewRequest("https://example.com/")
		pLoc, pUA, _, _ := runSession(t, mac156Ver, nil, []Option{WithStealth(true)}, &anansi.Attempt{
			Request: req,
			Profile: &prof,
		}, false)

		if len(pLoc) != 1 || pLoc[0].Locale != "de_DE" {
			t.Fatalf("page locale = %+v, want de_DE", pLoc)
		}
		if len(pUA) != 1 {
			t.Fatalf("page UA overrides = %d, want 1", len(pUA))
		}
		if pUA[0].UserAgent != mac156CleanUA {
			t.Fatalf("UserAgent = %q, want native macOS %q", pUA[0].UserAgent, mac156CleanUA)
		}
		if pUA[0].Platform != "MacIntel" {
			t.Fatalf("Platform = %q, want MacIntel", pUA[0].Platform)
		}
		if pUA[0].AcceptLanguage != "de-DE,de" {
			t.Fatalf("AcceptLanguage = %q, want de-DE,de", pUA[0].AcceptLanguage)
		}
	})

	t.Run("matching_version_and_os_adopts_profile", func(t *testing.T) {
		prof := chrome156Mac.Clone()
		req := anansi.NewRequest("https://example.com/",
			anansi.WithHeader("User-Agent", prof.UA),
			anansi.WithHeader("Accept-Language", prof.Headers["Accept-Language"]),
		)
		pLoc, pUA, _, _ := runSession(t, mac156Ver, nil, []Option{WithStealth(true)}, &anansi.Attempt{
			Request: req,
			Profile: &prof,
		}, false)

		if len(pLoc) != 1 || pLoc[0].Locale != "ja_JP" {
			t.Fatalf("page locale = %+v, want ja_JP", pLoc)
		}
		if len(pUA) != 1 {
			t.Fatalf("page UA overrides = %d, want 1", len(pUA))
		}
		if pUA[0].UserAgent != prof.UA {
			t.Fatalf("UserAgent = %q, want %q", pUA[0].UserAgent, prof.UA)
		}
		if pUA[0].AcceptLanguage != "ja-JP,ja" {
			t.Fatalf("AcceptLanguage = %q, want ja-JP,ja", pUA[0].AcceptLanguage)
		}
		if pUA[0].UserAgentMetadata == nil || pUA[0].UserAgentMetadata.FullVersion != "156.0.7999.10" || pUA[0].UserAgentMetadata.PlatformVersion != "15.2.0" {
			t.Fatalf("expected matching profile metadata to be preserved, got %+v", pUA[0].UserAgentMetadata)
		}
	})

	t.Run("explicit_request_header_override_honored_unchanged", func(t *testing.T) {
		prof := chrome150Mac.Clone()
		req := anansi.NewRequest("https://example.com/",
			anansi.WithHeader("User-Agent", custom142WinUA),
		)
		_, pUA, _, _ := runSession(t, mac156Ver, nil, []Option{WithStealth(true)}, &anansi.Attempt{
			Request: req,
			Profile: &prof,
		}, false)

		if len(pUA) != 1 || pUA[0].UserAgent != custom142WinUA {
			t.Fatalf("explicit header UserAgent = %+v, want %q", pUA, custom142WinUA)
		}
		if pUA[0].Platform != "Win32" {
			t.Fatalf("explicit header Platform = %q, want Win32", pUA[0].Platform)
		}
	})

	t.Run("explicit_with_user_agent_honored_unchanged", func(t *testing.T) {
		_, pUA, _, _ := runSession(t, mac156Ver, nil, []Option{WithStealth(true), WithUserAgent(custom142WinUA)}, &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/"),
		}, false)

		if len(pUA) != 1 || pUA[0].UserAgent != custom142WinUA {
			t.Fatalf("WithUserAgent = %+v, want %q", pUA, custom142WinUA)
		}
	})

	t.Run("empty_or_unsupported_browser_get_version_degrades_cleanly", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  *cdp.Error
		}{
			{name: "empty"},
			{name: "unsupported", err: &cdp.Error{Code: -32601, Message: "'Browser.getVersion' wasn't found"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				prof := chrome150Mac.Clone()
				req := anansi.NewRequest("https://example.com/", anansi.WithHeader("User-Agent", prof.UA))
				_, pUA, _, _ := runSession(t, nil, tc.err, []Option{WithStealth(true)}, &anansi.Attempt{
					Request: req,
					Profile: &prof,
				}, false)

				if len(pUA) != 1 || pUA[0].UserAgent != prof.UA {
					t.Fatalf("empty/unsupported Browser.getVersion UserAgent = %+v, want %q", pUA, prof.UA)
				}
			})
		}
	})

	t.Run("non_stealth_preserves_mismatched_profile_behavior", func(t *testing.T) {
		prof := chrome156Win.Clone()
		req := anansi.NewRequest("https://example.com/", anansi.WithHeader("User-Agent", prof.UA))
		_, pUA, _, _ := runSession(t, mac156Ver, nil, nil, &anansi.Attempt{
			Request: req,
			Profile: &prof,
		}, false)

		if len(pUA) != 1 || pUA[0].UserAgent != prof.UA || pUA[0].Platform != "Win32" {
			t.Fatalf("non-stealth UserAgent = %+v, want %q / Win32", pUA, prof.UA)
		}
	})
}

func TestStealthProfileBrandParityAndRemoteDegradation(t *testing.T) {
	const (
		mac156ChromeHeadlessUA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/156.0.0.0 Safari/537.36"
		mac156ChromeCleanUA    = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36"
		mac156EdgeHeadlessUA   = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/156.0.0.0 Safari/537.36 HeadlessEdg/156.0.0.0"
		mac156EdgeCleanUA      = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36 Edg/156.0.0.0"
		lightpandaUA           = "Mozilla/5.0 (X11; Linux x86_64) Lightpanda/0.2"
	)

	findBuiltin := func(cat anansi.BrowserCategory, name string) anansi.BrowserProfile {
		t.Helper()
		for _, p := range anansi.BuiltinProfiles(cat) {
			if p.Name == name {
				return p.Clone()
			}
		}
		t.Fatalf("builtin profile %q not found in %q", name, cat)
		return anansi.BrowserProfile{}
	}

	chrome150Mac := findBuiltin(anansi.CategoryChrome, "chrome_150_macos")
	chromeSec156, chromeFull156 := anansi.ChromiumSecCHUA("Google Chrome", "156", "156.0.7999.10")
	edgeSec156, edgeFull156 := anansi.ChromiumSecCHUA("Microsoft Edge", "156", "156.0.3510.99")

	chrome156Mac := chrome150Mac.Clone()
	chrome156Mac.Name = "chrome_156_macos"
	chrome156Mac.Version = "156.0.7999.10"
	chrome156Mac.UA = mac156ChromeCleanUA
	chrome156Mac.Headers["Sec-Ch-Ua"] = chromeSec156
	chrome156Mac.Headers["Accept-Language"] = "fr-FR,fr;q=0.9"
	chrome156Mac.HighEntropyHints["Sec-Ch-Ua-Full-Version"] = `"156.0.7999.10"`
	chrome156Mac.HighEntropyHints["Sec-Ch-Ua-Full-Version-List"] = chromeFull156

	chrome156Win := findBuiltin(anansi.CategoryChrome, "chrome_150_windows")
	chrome156Win.Name = "chrome_156_windows"
	chrome156Win.Version = "156.0.7999.10"
	chrome156Win.UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36"
	chrome156Win.Headers["Sec-Ch-Ua"] = chromeSec156
	chrome156Win.HighEntropyHints["Sec-Ch-Ua-Full-Version"] = `"156.0.7999.10"`
	chrome156Win.HighEntropyHints["Sec-Ch-Ua-Full-Version-List"] = chromeFull156

	chrome156Linux := findBuiltin(anansi.CategoryChrome, "chrome_150_linux")
	chrome156Linux.Name = "chrome_156_linux"
	chrome156Linux.Version = "156.0.7999.10"
	chrome156Linux.UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36"
	chrome156Linux.Headers["Sec-Ch-Ua"] = chromeSec156
	chrome156Linux.HighEntropyHints["Sec-Ch-Ua-Full-Version"] = `"156.0.7999.10"`
	chrome156Linux.HighEntropyHints["Sec-Ch-Ua-Full-Version-List"] = chromeFull156

	edgeBase := anansi.BuiltinProfiles(anansi.CategoryEdge)[0].Clone()
	edge156Mac := edgeBase.Clone()
	edge156Mac.Name = "edge_156_macos"
	edge156Mac.Browser = anansi.BrowserEdge
	edge156Mac.OS = "macos"
	edge156Mac.Version = "156.0.3510.99"
	edge156Mac.UA = mac156EdgeCleanUA
	edge156Mac.Headers["Sec-Ch-Ua"] = edgeSec156
	edge156Mac.Headers["Sec-Ch-Ua-Platform"] = `"macOS"`
	edge156Mac.Headers["Accept-Language"] = "ja-JP,ja;q=0.9"
	edge156Mac.HighEntropyHints["Sec-Ch-Ua-Full-Version"] = `"156.0.3510.99"`
	edge156Mac.HighEntropyHints["Sec-Ch-Ua-Full-Version-List"] = edgeFull156
	edge156Mac.HighEntropyHints["Sec-Ch-Ua-Platform-Version"] = `"15.2.0"`

	// 1. Direct helper checks for HeadlessEdg sanitization, brand parity, Lightpanda, and remote hostGOOS="".
	if got := sanitizeHeadlessUserAgent(mac156EdgeHeadlessUA); got != mac156EdgeCleanUA {
		t.Fatalf("sanitizeHeadlessUserAgent(HeadlessEdg) = %q, want %q", got, mac156EdgeCleanUA)
	}
	if profileMatchesNativeBrowser(&edge156Mac, mac156ChromeHeadlessUA, "HeadlessChrome/156.0.7680.153", "darwin") {
		t.Fatal("expected Edge 156 macOS profile to mismatch native Chrome 156 macOS")
	}
	if profileMatchesNativeBrowser(&chrome156Mac, mac156EdgeHeadlessUA, "HeadlessEdg/156.0.3510.42", "darwin") {
		t.Fatal("expected Chrome 156 macOS profile to mismatch native Edge 156 macOS")
	}
	if !profileMatchesNativeBrowser(&edge156Mac, mac156EdgeHeadlessUA, "HeadlessEdg/156.0.3510.42", "darwin") {
		t.Fatal("expected Edge 156 macOS profile to match native Edge 156 macOS")
	}
	if !profileMatchesNativeBrowser(&chrome150Mac, lightpandaUA, "Lightpanda/0.2", "darwin") {
		t.Fatal("expected non-Chromium Lightpanda Browser.getVersion to degrade cleanly")
	}
	for _, prof := range []anansi.BrowserProfile{chrome156Win, chrome156Linux, chrome156Mac} {
		if !profileMatchesNativeBrowser(&prof, "HeadlessChrome/156.0.0.0", "HeadlessChrome/156.0.7680.153", "") {
			t.Fatalf("expected remote hostGOOS=\"\" to accept %s when nativeUA omits OS token", prof.Name)
		}
	}

	runWithDriver := func(
		t *testing.T,
		remote bool,
		versionRes proto.BrowserGetVersionResult,
		attempt *anansi.Attempt,
	) ([]proto.EmulationSetLocaleOverride, []proto.EmulationSetUserAgentOverride) {
		t.Helper()
		var (
			mu      sync.Mutex
			locales []proto.EmulationSetLocaleOverride
			uas     []proto.EmulationSetUserAgentOverride
		)
		drv, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
			func(r mockCDPRequest, _ func(mockCDPEvent)) (bool, any, *cdp.Error) {
				switch r.Method {
				case "Browser.getVersion":
					return true, versionRes, nil
				case "Emulation.setLocaleOverride":
					var p proto.EmulationSetLocaleOverride
					_ = json.Unmarshal(r.Params, &p)
					mu.Lock()
					locales = append(locales, p)
					mu.Unlock()
					return true, map[string]any{}, nil
				case "Emulation.setUserAgentOverride":
					var p proto.EmulationSetUserAgentOverride
					_ = json.Unmarshal(r.Params, &p)
					mu.Lock()
					uas = append(uas, p)
					mu.Unlock()
					return true, map[string]any{}, nil
				}
				return false, nil, nil
			},
		))
		drv.remote = remote
		dl := NewRenderDownloader(
			withBrowserFactory(&staticDriverFactory{driver: drv}),
			WithStealth(true),
		)
		defer dl.Close()

		if _, err := dl.Download(context.Background(), attempt); err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		return locales, uas
	}

	t.Run("edge_profile_same_os_and_major_on_chrome_binary_falls_back_to_chrome", func(t *testing.T) {
		prof := edge156Mac.Clone()
		req := anansi.NewRequest("https://example.com/",
			anansi.WithHeader("User-Agent", prof.UA),
			anansi.WithHeader("Accept-Language", prof.Headers["Accept-Language"]),
		)
		pLoc, pUA := runWithDriver(t, false, proto.BrowserGetVersionResult{
			Product:   "HeadlessChrome/156.0.7680.153",
			UserAgent: mac156ChromeHeadlessUA,
		}, &anansi.Attempt{Request: req, Profile: &prof})

		if len(pLoc) != 1 || pLoc[0].Locale != "ja_JP" {
			t.Fatalf("page locale = %+v, want ja_JP", pLoc)
		}
		if len(pUA) != 1 {
			t.Fatalf("page UA overrides = %d, want 1", len(pUA))
		}
		if pUA[0].UserAgent != mac156ChromeCleanUA {
			t.Fatalf("UserAgent = %q, want native Chrome %q", pUA[0].UserAgent, mac156ChromeCleanUA)
		}
		if pUA[0].AcceptLanguage != "ja-JP,ja" {
			t.Fatalf("AcceptLanguage = %q, want ja-JP,ja", pUA[0].AcceptLanguage)
		}
		if pUA[0].UserAgentMetadata == nil || !hasBrandVersion(pUA[0].UserAgentMetadata.Brands, "Google Chrome", "156") {
			t.Fatalf("expected Google Chrome 156 brand, got %+v", pUA[0].UserAgentMetadata)
		}
		if hasBrandVersion(pUA[0].UserAgentMetadata.Brands, "Microsoft Edge", "") {
			t.Fatalf("unexpected Microsoft Edge brand on Chrome binary: %+v", pUA[0].UserAgentMetadata.Brands)
		}
	})

	t.Run("chrome_profile_same_os_and_major_on_edge_binary_falls_back_to_edge", func(t *testing.T) {
		prof := chrome156Mac.Clone()
		req := anansi.NewRequest("https://example.com/",
			anansi.WithHeader("User-Agent", prof.UA),
			anansi.WithHeader("Accept-Language", prof.Headers["Accept-Language"]),
		)
		pLoc, pUA := runWithDriver(t, false, proto.BrowserGetVersionResult{
			Product:   "HeadlessEdg/156.0.3510.42",
			UserAgent: mac156EdgeHeadlessUA,
		}, &anansi.Attempt{Request: req, Profile: &prof})

		if len(pLoc) != 1 || pLoc[0].Locale != "fr_FR" {
			t.Fatalf("page locale = %+v, want fr_FR", pLoc)
		}
		if len(pUA) != 1 {
			t.Fatalf("page UA overrides = %d, want 1", len(pUA))
		}
		if pUA[0].UserAgent != mac156EdgeCleanUA {
			t.Fatalf("UserAgent = %q, want sanitized Edge %q", pUA[0].UserAgent, mac156EdgeCleanUA)
		}
		if strings.Contains(pUA[0].UserAgent, "HeadlessEdg/") || strings.Contains(pUA[0].UserAgent, "HeadlessChrome/") {
			t.Fatalf("UserAgent leaked headless token: %q", pUA[0].UserAgent)
		}
		if pUA[0].AcceptLanguage != "fr-FR,fr" {
			t.Fatalf("AcceptLanguage = %q, want fr-FR,fr", pUA[0].AcceptLanguage)
		}
		if pUA[0].UserAgentMetadata == nil || !hasBrandVersion(pUA[0].UserAgentMetadata.Brands, "Microsoft Edge", "156") {
			t.Fatalf("expected Microsoft Edge 156 brand, got %+v", pUA[0].UserAgentMetadata)
		}
		if pUA[0].UserAgentMetadata.FullVersion != "156.0.3510.42" {
			t.Fatalf("FullVersion = %q, want 156.0.3510.42", pUA[0].UserAgentMetadata.FullVersion)
		}
		if !hasBrandVersion(pUA[0].UserAgentMetadata.FullVersionList, "Microsoft Edge", "156.0.3510.42") {
			t.Fatalf("FullVersionList missing Microsoft Edge 156.0.3510.42: %+v", pUA[0].UserAgentMetadata.FullVersionList)
		}
	})

	t.Run("edge_profile_matching_edge_binary_adopted_and_headless_edg_sanitized", func(t *testing.T) {
		prof := edge156Mac.Clone()
		prof.UA = mac156EdgeHeadlessUA
		req := anansi.NewRequest("https://example.com/",
			anansi.WithHeader("User-Agent", prof.UA),
			anansi.WithHeader("Accept-Language", prof.Headers["Accept-Language"]),
		)
		pLoc, pUA := runWithDriver(t, false, proto.BrowserGetVersionResult{
			Product:   "HeadlessEdg/156.0.3510.42",
			UserAgent: mac156EdgeHeadlessUA,
		}, &anansi.Attempt{Request: req, Profile: &prof})

		if len(pLoc) != 1 || pLoc[0].Locale != "ja_JP" {
			t.Fatalf("page locale = %+v, want ja_JP", pLoc)
		}
		if len(pUA) != 1 {
			t.Fatalf("page UA overrides = %d, want 1", len(pUA))
		}
		if pUA[0].UserAgent != mac156EdgeCleanUA {
			t.Fatalf("UserAgent = %q, want sanitized %q", pUA[0].UserAgent, mac156EdgeCleanUA)
		}
		if pUA[0].UserAgentMetadata == nil || pUA[0].UserAgentMetadata.FullVersion != "156.0.3510.99" || pUA[0].UserAgentMetadata.PlatformVersion != "15.2.0" {
			t.Fatalf("expected matching Edge profile metadata to be preserved, got %+v", pUA[0].UserAgentMetadata)
		}
	})

	t.Run("lightpanda_non_chromium_version_preserves_chrome_profile", func(t *testing.T) {
		prof := chrome150Mac.Clone()
		req := anansi.NewRequest("https://example.com/",
			anansi.WithHeader("User-Agent", prof.UA),
		)
		_, pUA := runWithDriver(t, false, proto.BrowserGetVersionResult{
			Product:   "Lightpanda/0.2",
			UserAgent: lightpandaUA,
		}, &anansi.Attempt{Request: req, Profile: &prof})

		if len(pUA) != 1 || pUA[0].UserAgent != prof.UA {
			t.Fatalf("Lightpanda degraded UserAgent = %+v, want preserved %q", pUA, prof.UA)
		}
		if strings.Contains(pUA[0].UserAgent, "Lightpanda") {
			t.Fatalf("must not downgrade stealth Chrome profile to Lightpanda UA: %q", pUA[0].UserAgent)
		}
	})

	t.Run("remote_browser_omitting_os_token_does_not_reject_profiles_via_local_goos", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			prof     anansi.BrowserProfile
			platform string
		}{
			{name: "windows", prof: chrome156Win, platform: "Win32"},
			{name: "linux", prof: chrome156Linux, platform: "Linux x86_64"},
			{name: "macos", prof: chrome156Mac, platform: "MacIntel"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				prof := tc.prof.Clone()
				req := anansi.NewRequest("https://example.com/",
					anansi.WithHeader("User-Agent", prof.UA),
				)
				_, pUA := runWithDriver(t, true, proto.BrowserGetVersionResult{
					Product:   "HeadlessChrome/156.0.7680.153",
					UserAgent: "HeadlessChrome/156.0.0.0",
				}, &anansi.Attempt{Request: req, Profile: &prof})

				if len(pUA) != 1 || pUA[0].UserAgent != prof.UA {
					t.Fatalf("remote %s profile UserAgent = %+v, want %q", tc.name, pUA, prof.UA)
				}
				if pUA[0].Platform != tc.platform {
					t.Fatalf("remote %s profile Platform = %q, want %q", tc.name, pUA[0].Platform, tc.platform)
				}
			})
		}
	})
}
