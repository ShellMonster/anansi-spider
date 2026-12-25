package rod

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"sync"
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

	// 1. Stealth enables Target.setAutoAttach (Flatten: true) and propagates
	// Emulation.setUserAgentOverride + Emulation.setLocaleOverride to owned
	// service_worker / shared_worker / worker sessions while ignoring foreign
	// contexts, sibling page sessions, and non-worker targets.
	var (
		mu                sync.Mutex
		autoAttachCalls   []proto.TargetSetAutoAttach
		workerUACalls     = make(map[string]proto.EmulationSetUserAgentOverride)
		workerLocaleCalls = make(map[string]proto.EmulationSetLocaleOverride)
		workerDoneCh      = make(chan struct{}, 16)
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
				autoAttachCalls = append(autoAttachCalls, p)
				mu.Unlock()
				return true, map[string]any{}, nil
			case "Page.navigate":
				// Emit worker attachments on this page session + isolation negatives.
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID: "worker-sw-1",
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-sw-1",
							Type:             "service_worker",
							BrowserContextID: "ctx-1",
						},
					},
				})
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID: "worker-shared-1",
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-shared-1",
							Type:             "shared_worker",
							BrowserContextID: "ctx-1",
						},
					},
				})
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID: "worker-ded-1",
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-ded-1",
							Type:             "worker",
							BrowserContextID: "ctx-1",
						},
					},
				})
				// Cross-context worker MUST be ignored.
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID: "worker-foreign-ctx",
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-foreign",
							Type:             "service_worker",
							BrowserContextID: "ctx-other",
						},
					},
				})
				// Sibling page session event MUST be ignored.
				emit(mockCDPEvent{
					SessionID: "sess-other",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID: "worker-sibling-sess",
						TargetInfo: &proto.TargetTargetInfo{
							TargetID:         "t-sibling",
							Type:             "service_worker",
							BrowserContextID: "ctx-1",
						},
					},
				})
				// Non-worker target MUST be ignored.
				emit(mockCDPEvent{
					SessionID: "sess-1",
					Method:    "Target.attachedToTarget",
					Params: proto.TargetAttachedToTarget{
						SessionID: "page-child-1",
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
					mu.Unlock()
					workerDoneCh <- struct{}{}
				}
				return true, map[string]any{}, nil
			case "Emulation.setLocaleOverride":
				if req.SessionID != "sess-1" {
					var p proto.EmulationSetLocaleOverride
					_ = json.Unmarshal(req.Params, &p)
					mu.Lock()
					workerLocaleCalls[req.SessionID] = p
					mu.Unlock()
					workerDoneCh <- struct{}{}
				}
				return true, map[string]any{}, nil
			}
			return false, nil, nil
		},
	))

	// Open session directly so we can wait deterministically for all 3 owned
	// workers' async overrides before calling sess.Close().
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

	deadline := time.After(3 * time.Second)
	for received := 0; received < 6; received++ {
		select {
		case <-workerDoneCh:
		case <-deadline:
			_ = sess.Close(context.Background())
			t.Fatalf("timed out waiting for worker overrides (received %d/6)", received)
		}
	}
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("sess.Close failed: %v", err)
	}

	mu.Lock()
	if len(autoAttachCalls) != 1 {
		mu.Unlock()
		t.Fatalf("Target.setAutoAttach calls = %d, want 1", len(autoAttachCalls))
	}
	aa := autoAttachCalls[0]
	if !aa.AutoAttach || aa.WaitForDebuggerOnStart || !aa.Flatten {
		mu.Unlock()
		t.Fatalf("Target.setAutoAttach = %+v, want AutoAttach=true WaitForDebuggerOnStart=false Flatten=true", aa)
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
	}
	for _, forbiddenSess := range []string{"worker-foreign-ctx", "worker-sibling-sess", "page-child-1"} {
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

	// 4. Burst of worker target attachments racing with Close() never blocks
	// the CDP event loop or races/leaks under -race.
	drvBurst, _ := newMockCDPDriver(t, false, defaultMockCDPHandler(
		func(req mockCDPRequest, emit func(mockCDPEvent)) (bool, any, *cdp.Error) {
			switch req.Method {
			case "Browser.getVersion":
				return true, proto.BrowserGetVersionResult{UserAgent: headlessUA}, nil
			case "Page.navigate":
				for i := 0; i < 32; i++ {
					emit(mockCDPEvent{
						SessionID: "sess-1",
						Method:    "Target.attachedToTarget",
						Params: proto.TargetAttachedToTarget{
							SessionID: proto.TargetSessionID("worker-burst-" + string(rune('a'+i%26))),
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

func TestPRG2_LaunchArgsWebRTCAndDefaultStealthLang(t *testing.T) {
	// 1. Stealth with empty Locale emits --lang=en-US and both WebRTC flags.
	cfgStealth := DefaultConfig()
	cfgStealth.Stealth = true
	cfgStealth.normalize()
	stealthArgs := buildChromiumArgs(cfgStealth, "/tmp/stealth")
	for _, want := range []string{
		"--lang=en-US",
		"--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
		"--enforce-webrtc-ip-permission-check",
	} {
		if !slices.Contains(stealthArgs, want) {
			t.Fatalf("stealth args missing %q: %v", want, stealthArgs)
		}
	}

	// 2. Stealth with explicit Locale uses that locale (not --lang=en-US).
	cfgStealthLocale := DefaultConfig()
	cfgStealthLocale.Stealth = true
	cfgStealthLocale.Locale = "de_DE"
	cfgStealthLocale.normalize()
	stealthLocaleArgs := buildChromiumArgs(cfgStealthLocale, "/tmp/stealth-de")
	if !slices.Contains(stealthLocaleArgs, "--lang=de-DE") {
		t.Fatalf("expected --lang=de-DE, got %v", stealthLocaleArgs)
	}
	if slices.Contains(stealthLocaleArgs, "--lang=en-US") {
		t.Fatalf("unexpected --lang=en-US when explicit Locale is set: %v", stealthLocaleArgs)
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
	if slices.Contains(proxyArgs, "--lang=en-US") {
		t.Fatalf("unexpected --lang=en-US in non-stealth proxy args: %v", proxyArgs)
	}

	// 4. Default config omits WebRTC flags and --lang=.
	cfgDefault := DefaultConfig()
	cfgDefault.normalize()
	defaultArgs := buildChromiumArgs(cfgDefault, "/tmp/default")
	for _, forbidden := range []string{
		"--lang=en-US",
		"--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
		"--enforce-webrtc-ip-permission-check",
	} {
		if slices.Contains(defaultArgs, forbidden) {
			t.Fatalf("default args must omit %q: %v", forbidden, defaultArgs)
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
