package rod

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-rod/rod/lib/proto"
)

func TestRenderSpec_WireEnvelopeRoundTrip(t *testing.T) {
	spec := RenderSpec{
		WaitSelector:        "#app-ready",
		WaitSelectorTimeout: 2500 * time.Millisecond,
		Actions: []RenderAction{
			{Type: ActionFill, Selector: "input[name='q']", Value: "anansi", Timeout: time.Second},
			{Type: ActionClick, Selector: "button.submit", Delay: 150 * time.Millisecond, Timeout: 2 * time.Second},
			{Type: ActionScroll, ScrollY: 640, Delay: 50 * time.Millisecond},
			{Type: ActionWait, Selector: ".results", Delay: 100 * time.Millisecond, Timeout: 3 * time.Second},
			{Type: ActionEval, Script: "window.__done = true", Timeout: 500 * time.Millisecond},
		},
		CaptureXHRPatterns:  []string{"/api/v1/search", "*graphql*"},
		MaxXHRCaptures:      16,
		MaxXHRBodyBytes:     512 << 10,
		CaptureScreenshot:   true,
		ScreenshotFormat:    "jpeg",
		ScreenshotQuality:   85,
		ScreenshotFullPage:  true,
		CaptureStorageState: true,
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("expected valid spec, got: %v", err)
	}

	state := StorageState{
		Origin: "https://shop.example.com",
		Cookies: []StorageCookie{
			{
				Name:     "sid",
				Value:    "abc123",
				Domain:   ".example.com",
				Path:     "/",
				Expires:  1900000000,
				HTTPOnly: true,
				Secure:   true,
				SameSite: "Lax",
			},
		},
		LocalStorage: map[string]string{
			"jwt":   "header.payload.sig",
			"theme": "dark",
		},
	}

	req := anansi.NewRequest(
		"https://shop.example.com/catalog",
		WithRenderSpec(spec),
		WithStorageState(state),
	)
	if !req.Render {
		t.Fatal("WithRenderSpec must set Request.Render = true")
	}

	wireBytes, err := anansi.MarshalWire(req)
	if err != nil {
		t.Fatalf("MarshalWire failed: %v", err)
	}
	decoded, err := anansi.UnmarshalWire[*anansi.Request](wireBytes)
	if err != nil {
		t.Fatalf("UnmarshalWire failed: %v", err)
	}

	gotSpec, ok := decoded.Meta(RenderSpecMetaKey)
	if !ok {
		t.Fatal("decoded request missing RenderSpecMetaKey")
	}
	if !reflect.DeepEqual(gotSpec, spec) {
		t.Fatalf("round-trip RenderSpec mismatch:\ngot:  %+v\nwant: %+v", gotSpec, spec)
	}

	gotState, ok := decoded.Meta(StorageStateMetaKey)
	if !ok {
		t.Fatal("decoded request missing StorageStateMetaKey")
	}
	if !reflect.DeepEqual(gotState, state) {
		t.Fatalf("round-trip StorageState mismatch:\ngot:  %+v\nwant: %+v", gotState, state)
	}
}

func TestRenderSpec_Validation(t *testing.T) {
	tooManyActions := make([]RenderAction, DefaultMaxRenderActions+1)
	for i := range tooManyActions {
		tooManyActions[i] = RenderAction{Type: ActionScroll, ScrollY: 100}
	}

	cases := []struct {
		name string
		spec RenderSpec
	}{
		{
			name: "negative wait selector timeout",
			spec: RenderSpec{WaitSelector: "#x", WaitSelectorTimeout: -time.Millisecond},
		},
		{
			name: "excessive actions count",
			spec: RenderSpec{Actions: tooManyActions},
		},
		{
			name: "invalid action type",
			spec: RenderSpec{Actions: []RenderAction{{Type: ActionType("hover"), Selector: "#a"}}},
		},
		{
			name: "click missing selector",
			spec: RenderSpec{Actions: []RenderAction{{Type: ActionClick}}},
		},
		{
			name: "fill missing selector",
			spec: RenderSpec{Actions: []RenderAction{{Type: ActionFill, Value: "hi"}}},
		},
		{
			name: "wait missing delay and selector",
			spec: RenderSpec{Actions: []RenderAction{{Type: ActionWait}}},
		},
		{
			name: "eval missing script",
			spec: RenderSpec{Actions: []RenderAction{{Type: ActionEval}}},
		},
		{
			name: "negative action delay",
			spec: RenderSpec{Actions: []RenderAction{{Type: ActionScroll, Delay: -time.Millisecond}}},
		},
		{
			name: "negative action timeout",
			spec: RenderSpec{Actions: []RenderAction{{Type: ActionScroll, Timeout: -time.Millisecond}}},
		},
		{
			name: "negative max xhr captures",
			spec: RenderSpec{MaxXHRCaptures: -1},
		},
		{
			name: "excessive max xhr captures",
			spec: RenderSpec{MaxXHRCaptures: maxXHRCapturesLimit + 1},
		},
		{
			name: "negative max xhr body bytes",
			spec: RenderSpec{MaxXHRBodyBytes: -1},
		},
		{
			name: "excessive max xhr body bytes",
			spec: RenderSpec{MaxXHRBodyBytes: maxXHRBodyBytesLimit + 1},
		},
		{
			name: "unsupported screenshot format",
			spec: RenderSpec{CaptureScreenshot: true, ScreenshotFormat: "webp"},
		},
		{
			name: "screenshot quality negative",
			spec: RenderSpec{CaptureScreenshot: true, ScreenshotFormat: "jpeg", ScreenshotQuality: -1},
		},
		{
			name: "screenshot quality over 100",
			spec: RenderSpec{CaptureScreenshot: true, ScreenshotFormat: "jpeg", ScreenshotQuality: 101},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.spec.Validate()
			if !errors.Is(err, ErrInvalidRenderSpec) {
				t.Fatalf("expected ErrInvalidRenderSpec, got %v", err)
			}
		})
	}
}

func TestRenderSpec_InvalidMetaFailsBeforePoolAcquire(t *testing.T) {
	factory := &fakeFactory{}
	d := NewRenderDownloader(withBrowserFactory(factory))
	defer d.Close()

	badSpecReq := anansi.NewRequest("https://example.com", WithRenderSpec(RenderSpec{
		Actions: []RenderAction{{Type: ActionType("invalid")}},
	}))
	if _, err := d.Download(context.Background(), &anansi.Attempt{Request: badSpecReq}); !errors.Is(err, ErrInvalidRenderSpec) {
		t.Fatalf("expected ErrInvalidRenderSpec, got %v", err)
	}

	corruptSpecReq := anansi.NewRequest("https://example.com")
	corruptSpecReq.RawMeta = map[string][]byte{
		RenderSpecMetaKey.Name(): []byte(`{"actions": "not-an-array"}`),
	}
	if _, err := d.Download(context.Background(), &anansi.Attempt{Request: corruptSpecReq}); !errors.Is(err, ErrInvalidRenderSpec) {
		t.Fatalf("expected ErrInvalidRenderSpec for corrupt metadata, got %v", err)
	}

	corruptStorageReq := anansi.NewRequest("https://example.com")
	corruptStorageReq.RawMeta = map[string][]byte{
		StorageStateMetaKey.Name(): []byte(`{bad-json`),
	}
	if _, err := d.Download(context.Background(), &anansi.Attempt{Request: corruptStorageReq}); !errors.Is(err, ErrInvalidStorageState) {
		t.Fatalf("expected ErrInvalidStorageState for corrupt metadata, got %v", err)
	}

	if got := factory.launchCount.Load(); got != 0 {
		t.Fatalf("expected 0 browser launches on validation failures, got %d", got)
	}
}

func TestRenderSpec_ExecutionOrderArtifactsAndRequestIsolation(t *testing.T) {
	var (
		mu     sync.Mutex
		events []string
	)
	record := func(ev string) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}

	wantShot := []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a, 1, 2, 3}
	wantXHR := CapturedXHR{
		URL:          "https://app.example.com/api/items",
		Method:       http.MethodGet,
		StatusCode:   http.StatusOK,
		Headers:      http.Header{"Content-Type": {"application/json"}},
		Body:         []byte(`{"items":[1,2,3]}`),
		ResourceType: "Fetch",
	}
	wantExported := &StorageState{
		Origin: "https://app.example.com",
		Cookies: []StorageCookie{
			{Name: "session", Value: "new-val", Domain: "app.example.com", Path: "/"},
		},
		LocalStorage: map[string]string{"jwt": "refreshed-token"},
	}

	var gotXHRPatterns []string
	var gotMaxCaptures int
	var gotMaxBytes int64
	var gotShotFormat string
	var gotShotQuality int
	var gotShotFullPage bool

	factory := &fakeFactory{
		launchFn: func(_ context.Context, id int) (browserDriver, error) {
			return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
				return &fakeSession{
					opts: opts,
					applyStorageFn: func(_ context.Context, targetURL string, state StorageState) error {
						record("apply_storage:" + state.Origin)
						return nil
					},
					clearStorageInitFn: func(_ context.Context) error {
						record("clear_storage_init")
						return nil
					},
					enableXHRFn: func(_ context.Context, patterns []string, maxCount int, maxBytes int64) error {
						record("enable_xhr")
						gotXHRPatterns = append([]string(nil), patterns...)
						gotMaxCaptures = maxCount
						gotMaxBytes = maxBytes
						return nil
					},
					navFn: func(_ context.Context, targetURL string, _ WaitUntil) (navigationResult, error) {
						record("navigate")
						return navigationResult{
							FinalURL:   targetURL,
							StatusCode: http.StatusOK,
							Headers:    http.Header{"Content-Type": {"text/html"}},
						}, nil
					},
					waitSelectorFn: func(_ context.Context, selector string, _ time.Duration) error {
						record("wait_selector:" + selector)
						return nil
					},
					runActionFn: func(_ context.Context, action RenderAction) error {
						record("action:" + string(action.Type) + ":" + action.Selector)
						return nil
					},
					htmlFn: func(_ context.Context, _ int64, _ bool) (string, error) {
						record("html")
						return "<html><body>rendered</body></html>", nil
					},
					capturedXHRsFn: func() []CapturedXHR {
						record("captured_xhrs")
						return []CapturedXHR{wantXHR}
					},
					screenshotFn: func(_ context.Context, format string, quality int, fullPage bool, _ int64) ([]byte, error) {
						record("screenshot")
						gotShotFormat = format
						gotShotQuality = quality
						gotShotFullPage = fullPage
						return wantShot, nil
					},
					exportStorageFn: func(_ context.Context, targetURL string) (*StorageState, error) {
						record("export_storage:" + targetURL)
						return wantExported, nil
					},
				}, nil
			}), nil
		},
	}

	d := NewRenderDownloader(withBrowserFactory(factory))
	defer d.Close()

	origReq := anansi.NewRequest(
		"https://app.example.com/dashboard",
		WithStorageState(StorageState{
			Origin:       "https://app.example.com",
			LocalStorage: map[string]string{"jwt": "initial"},
		}),
		WithRenderSpec(RenderSpec{
			WaitSelector:        "#root",
			WaitSelectorTimeout: time.Second,
			Actions: []RenderAction{
				{Type: ActionFill, Selector: "#search", Value: "widgets"},
				{Type: ActionClick, Selector: "#go"},
				{Type: ActionScroll, ScrollY: 500},
			},
			CaptureXHRPatterns:  []string{" /api/items ", ""},
			CaptureScreenshot:   true,
			ScreenshotFormat:    "JPEG",
			ScreenshotQuality:   80,
			ScreenshotFullPage:  true,
			CaptureStorageState: true,
		}),
	)

	resp, err := d.Download(context.Background(), &anansi.Attempt{Request: origReq})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}

	wantOrder := []string{
		"apply_storage:https://app.example.com",
		"enable_xhr",
		"navigate",
		"clear_storage_init",
		"wait_selector:#root",
		"action:fill:#search",
		"action:click:#go",
		"action:scroll:",
		"html",
		"captured_xhrs",
		"screenshot",
		"export_storage:https://app.example.com/dashboard",
	}
	if !reflect.DeepEqual(events, wantOrder) {
		t.Fatalf("execution order mismatch:\ngot:  %v\nwant: %v", events, wantOrder)
	}

	if !reflect.DeepEqual(gotXHRPatterns, []string{"/api/items"}) {
		t.Fatalf("got XHR patterns %v, want [/api/items]", gotXHRPatterns)
	}
	if gotMaxCaptures != DefaultMaxXHRCaptures || gotMaxBytes != DefaultMaxXHRBodyBytes {
		t.Fatalf("got defaults (%d, %d), want (%d, %d)", gotMaxCaptures, gotMaxBytes, DefaultMaxXHRCaptures, DefaultMaxXHRBodyBytes)
	}
	if gotShotFormat != "jpeg" || gotShotQuality != 80 || !gotShotFullPage {
		t.Fatalf("screenshot params = (%q, %d, %v), want (jpeg, 80, true)", gotShotFormat, gotShotQuality, gotShotFullPage)
	}

	// Verify response artifact accessors.
	xhrs := CapturedXHRs(resp)
	if len(xhrs) != 1 || xhrs[0].URL != wantXHR.URL || string(xhrs[0].Body) != string(wantXHR.Body) {
		t.Fatalf("CapturedXHRs mismatch: %+v", xhrs)
	}
	if !reflect.DeepEqual(Screenshot(resp), wantShot) {
		t.Fatalf("Screenshot mismatch: got %v, want %v", Screenshot(resp), wantShot)
	}
	exported, ok := ExportedStorageState(resp)
	if !ok || !reflect.DeepEqual(exported, wantExported) {
		t.Fatalf("ExportedStorageState mismatch: ok=%v got=%+v", ok, exported)
	}

	// Verify caller's original Request is NEVER mutated.
	if resp.Request == origReq {
		t.Fatal("expected resp.Request to be a distinct clone when artifacts are attached")
	}
	if _, leaked := origReq.Meta(RenderArtifactsMetaKey); leaked {
		t.Fatal("caller's original Request was mutated with RenderArtifactsMetaKey")
	}
}

func TestRenderSpec_ActionTimeoutAndCrashFastFail(t *testing.T) {
	t.Run("action timeout propagates", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			factory := &fakeFactory{
				launchFn: func(_ context.Context, id int) (browserDriver, error) {
					return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
						return &fakeSession{
							opts: opts,
							runActionFn: func(ctx context.Context, act RenderAction) error {
								actCtx, cancel := context.WithTimeout(ctx, act.Timeout)
								defer cancel()
								<-actCtx.Done()
								return actCtx.Err()
							},
						}, nil
					}), nil
				},
			}
			d := NewRenderDownloader(withBrowserFactory(factory))
			defer d.Close()

			req := anansi.NewRequest("https://example.com", WithRenderSpec(RenderSpec{
				Actions: []RenderAction{
					{Type: ActionClick, Selector: "#slow", Timeout: 50 * time.Millisecond},
				},
			}))
			_, err := d.Download(context.Background(), &anansi.Attempt{Request: req})
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected DeadlineExceeded, got %v", err)
			}
		})
	})

	t.Run("crash fast-fails WaitSelector and ActionWait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sess := &rodPageSession{
				crashCh: make(chan struct{}),
			}
			errCh := make(chan error, 1)
			go func() {
				errCh <- sess.RunAction(context.Background(), RenderAction{
					Type:  ActionWait,
					Delay: 10 * time.Second,
				})
			}()

			synctest.Wait()
			sess.recordCrash("renderer OOM")
			synctest.Wait()

			err := <-errCh
			if !errors.Is(err, ErrPageCrashed) {
				t.Fatalf("expected ErrPageCrashed on crash fast-fail, got %v", err)
			}
		})
	})
}

func TestRenderSpec_ScreenshotExceedingMaxBodyBytesReturnsBodyTooLarge(t *testing.T) {
	factory := &fakeFactory{
		launchFn: func(_ context.Context, id int) (browserDriver, error) {
			return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
				return &fakeSession{
					opts: opts,
					screenshotFn: func(_ context.Context, _ string, _ int, _ bool, maxBytes int64) ([]byte, error) {
						return nil, &anansi.BodyTooLargeError{Limit: maxBytes}
					},
				}, nil
			}), nil
		},
	}
	d := NewRenderDownloader(
		withBrowserFactory(factory),
		WithMaxBodyBytes(1024),
	)
	defer d.Close()

	req := anansi.NewRequest("https://example.com/big", WithRenderSpec(RenderSpec{
		CaptureScreenshot: true,
	}))
	_, err := d.Download(context.Background(), &anansi.Attempt{Request: req})
	var btl *anansi.BodyTooLargeError
	if !errors.As(err, &btl) {
		t.Fatalf("expected *anansi.BodyTooLargeError, got %v", err)
	}
	if btl.Limit != 1024 || btl.URL != "https://example.com/big" {
		t.Fatalf("unexpected BodyTooLargeError: %+v", btl)
	}
}

func TestXHRPatternMatchingAndCaptureBounds(t *testing.T) {
	cases := []struct {
		pattern string
		rawURL  string
		want    bool
	}{
		{"/api/items", "https://example.com/api/items?page=2", true},
		{"/api/items", "https://example.com/static/app.js", false},
		{"/api/search*", "https://example.com/api/search?q=spider", true},
		{"/api/search*", "https://example.com/v2/api/search?q=spider", false},
		{"*graphql*", "https://shop.example.com/v2/graphql?op=list", true},
		{"https://api.example.com/*/users?id=?", "https://api.example.com/v1/org/users?id=7", true},
		{"https://api.example.com/*/users?id=?", "https://api.example.com/v1/org/users?id=77", false},
		{"*", "https://any.example.com/x", true},
		{"   ", "https://any.example.com/x", false},
	}
	for _, tc := range cases {
		if got := matchXHRPattern(tc.pattern, tc.rawURL); got != tc.want {
			t.Errorf("matchXHRPattern(%q, %q) = %v, want %v", tc.pattern, tc.rawURL, got, tc.want)
		}
	}

	// Verify xhrCaptureState bounds: maxCount, maxBytes truncation, failed slot
	// release, non-XHR filtering, and base64 decoding.
	st := newXHRCaptureState([]string{"/api/*"}, 2, 5)
	if st.recordResponse("doc1", proto.NetworkResourceTypeDocument, "https://a.test/api/page", 200, nil) {
		t.Fatal("document resource type must not be captured as XHR")
	}
	st.recordRequestMethod("r1", proto.NetworkResourceTypeXHR, http.MethodPost)
	if !st.recordResponse("r1", proto.NetworkResourceTypeXHR, "https://a.test/api/1", 200, http.Header{"X-A": {"1"}}) {
		t.Fatal("expected r1 to be recorded")
	}
	st.recordBody("r1", "0123456789", false)

	// Record r2, then fail it (e.g., SSRF blocked) -> slot must be freed for r3.
	if !st.recordResponse("r2", proto.NetworkResourceTypeFetch, "https://a.test/api/2", 200, nil) {
		t.Fatal("expected r2 to be recorded")
	}
	st.markLoadingFailed("r2")

	// r3 should succeed with base64 body; r4 should be dropped due to maxCount=2.
	if !st.recordResponse("r3", proto.NetworkResourceTypeFetch, "https://a.test/api/3", 201, nil) {
		t.Fatal("expected r3 to be recorded after r2 failure released slot")
	}
	st.recordBody("r3", base64.StdEncoding.EncodeToString([]byte("hello world")), true)

	if st.recordResponse("r4", proto.NetworkResourceTypeFetch, "https://a.test/api/4", 200, nil) {
		t.Fatal("expected r4 to be dropped once maxCount=2 reached")
	}

	got := st.snapshot()
	if len(got) != 2 {
		t.Fatalf("captured len = %d, want 2 (%+v)", len(got), got)
	}
	if got[0].URL != "https://a.test/api/1" || got[0].Method != http.MethodPost || string(got[0].Body) != "01234" || !got[0].Truncated {
		t.Fatalf("unexpected first capture: %+v", got[0])
	}
	if got[1].URL != "https://a.test/api/3" || got[1].StatusCode != 201 || string(got[1].Body) != "hello" || !got[1].Truncated {
		t.Fatalf("unexpected second capture: %+v", got[1])
	}

	// Concurrent -race safety stress check on xhrCaptureState.
	raceState := newXHRCaptureState([]string{"*"}, 32, 1024)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := proto.NetworkRequestID("req-" + string(rune('a'+idx)))
			raceState.recordRequestMethod(id, proto.NetworkResourceTypeFetch, http.MethodGet)
			if raceState.recordResponse(id, proto.NetworkResourceTypeFetch, "https://a.test/x", 200, nil) {
				raceState.markLoadingFinished(id)
				raceState.recordBody(id, "ok", false)
			}
			_ = raceState.snapshot()
		}(i)
	}
	wg.Wait()
}

func TestStorageState_SameOriginValidationAndCookieScoping(t *testing.T) {
	// 1. Cross-origin LocalStorage must be rejected with ErrStorageStateOriginMismatch.
	crossOrigin := StorageState{
		Origin:       "https://other.example.com",
		LocalStorage: map[string]string{"jwt": "secret"},
	}
	if _, _, _, err := prepareStorageStateForTarget("https://target.example.com/app", crossOrigin); !errors.Is(err, ErrStorageStateOriginMismatch) {
		t.Fatalf("expected ErrStorageStateOriginMismatch for cross-origin LocalStorage, got %v", err)
	}

	// 2. LocalStorage without explicit Origin must also be rejected (fail-closed).
	noOrigin := StorageState{
		LocalStorage: map[string]string{"jwt": "secret"},
	}
	if _, _, _, err := prepareStorageStateForTarget("https://target.example.com/app", noOrigin); !errors.Is(err, ErrStorageStateOriginMismatch) {
		t.Fatalf("expected ErrStorageStateOriginMismatch when Origin is empty, got %v", err)
	}

	// 3. Canonical origin normalization (uppercase + default :443 port) matches.
	sameOrigin := StorageState{
		Origin: "HTTPS://APP.EXAMPLE.COM:443/ignored-path",
		Cookies: []StorageCookie{
			{Name: "host_only", Value: "1"},
			{Name: "parent_dom", Value: "2", Domain: ".example.com", Secure: true, SameSite: "lax"},
			{Name: "cross_dom", Value: "3", Domain: "evil.com"},
			{Name: "suffix_spoof", Value: "4", Domain: "notexample.com"},
		},
		LocalStorage: map[string]string{"tok": "ok"},
	}
	origin, cookies, ls, err := prepareStorageStateForTarget("https://app.example.com/dashboard", sameOrigin)
	if err != nil {
		t.Fatalf("expected same-origin state to succeed, got %v", err)
	}
	if origin != "https://app.example.com" {
		t.Fatalf("origin = %q, want https://app.example.com", origin)
	}
	if len(cookies) != 2 || cookies[0].Name != "host_only" || cookies[1].Name != "parent_dom" {
		t.Fatalf("expected only same-host/parent-domain cookies, got %+v", cookies)
	}
	if ls["tok"] != "ok" {
		t.Fatalf("localStorage mismatch: %+v", ls)
	}

	// 4. Cross-origin state without LocalStorage must still skip host-only & mismatched cookies.
	crossCookiesOnly := StorageState{
		Origin: "https://login.example.com",
		Cookies: []StorageCookie{
			{Name: "login_host_only", Value: "nope"},
			{Name: "sso_parent", Value: "yes", Domain: ".example.com"},
			{Name: "unrelated", Value: "nope", Domain: "evil.org"},
		},
	}
	_, filtered, ls2, err := prepareStorageStateForTarget("https://app.example.com/home", crossCookiesOnly)
	if err != nil {
		t.Fatalf("unexpected error for parent-domain cookie carry-over: %v", err)
	}
	if len(ls2) != 0 {
		t.Fatalf("expected empty localStorage, got %+v", ls2)
	}
	if len(filtered) != 1 || filtered[0].Name != "sso_parent" {
		t.Fatalf("expected only parent-domain cookie sso_parent, got %+v", filtered)
	}

	// 5. IP addresses never subdomain-match; Secure cookies are skipped on HTTP.
	if cookieDomainMatchesHost("1.1", "127.0.1.1") {
		t.Fatal("IP host must never subdomain-match")
	}
	if !cookieDomainMatchesHost("127.0.0.1", "127.0.0.1") {
		t.Fatal("exact IP match must succeed")
	}
	_, httpCookies, _, err := prepareStorageStateForTarget("http://127.0.0.1:8080/", StorageState{
		Cookies: []StorageCookie{
			{Name: "sec", Value: "1", Secure: true},
			{Name: "plain", Value: "2", Secure: false},
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(httpCookies) != 1 || httpCookies[0].Name != "plain" {
		t.Fatalf("expected Secure cookie skipped on http://, got %+v", httpCookies)
	}

	// 6. Generated init & export scripts include the canonical origin guard.
	initScript, err := buildLocalStorageInitScript("https://app.example.com", map[string]string{"k": "v"})
	if err != nil {
		t.Fatalf("buildLocalStorageInitScript failed: %v", err)
	}
	if !strings.Contains(initScript, `"https://app.example.com"`) || !strings.Contains(initScript, "window.top !== window.self || origin !== expected") {
		t.Fatalf("init script missing origin guard: %s", initScript)
	}
	exportScript, err := buildLocalStorageExportScript("https://app.example.com")
	if err != nil {
		t.Fatalf("buildLocalStorageExportScript failed: %v", err)
	}
	if !strings.Contains(exportScript, `"https://app.example.com"`) || !strings.Contains(exportScript, "mismatch: true") {
		t.Fatalf("export script missing origin guard: %s", exportScript)
	}
}

type renderSpecTestSpider struct {
	seed    iter.Seq2[*anansi.Request, error]
	handler anansi.HandlerFunc
}

func (s renderSpecTestSpider) Name() string { return "rod-render-spec-engine-test" }
func (s renderSpecTestSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return s.seed
}
func (s renderSpecTestSpider) Register(r *anansi.Router) {
	r.Handle(anansi.DefaultHandler, s.handler)
}

func TestRenderSpec_EngineHandlerReadsArtifacts(t *testing.T) {
	factory := &fakeFactory{
		launchFn: func(_ context.Context, id int) (browserDriver, error) {
			return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
				return &fakeSession{
					opts: opts,
					capturedXHRsFn: func() []CapturedXHR {
						return []CapturedXHR{{URL: "https://spa.example.com/api/data", StatusCode: 200, Body: []byte(`{"ok":true}`)}}
					},
					screenshotFn: func(_ context.Context, _ string, _ int, _ bool, _ int64) ([]byte, error) {
						return []byte("png-bytes"), nil
					},
					exportStorageFn: func(_ context.Context, targetURL string) (*StorageState, error) {
						origin, _ := anansi.CanonicalOrigin(targetURL)
						return &StorageState{Origin: origin, LocalStorage: map[string]string{"k": "v"}}, nil
					},
				}, nil
			}), nil
		},
	}

	rd := NewRenderDownloader(withBrowserFactory(factory))
	defer rd.Close()

	var seen atomic.Bool
	spider := renderSpecTestSpider{
		seed: anansi.SeedURLs(
			[]string{"https://spa.example.com/page"},
			WithRenderSpec(RenderSpec{
				CaptureXHRPatterns:  []string{"/api/data"},
				CaptureScreenshot:   true,
				CaptureStorageState: true,
			}),
		),
		handler: func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
			xhrs := CapturedXHRs(resp)
			if len(xhrs) != 1 || string(xhrs[0].Body) != `{"ok":true}` {
				t.Errorf("handler CapturedXHRs = %+v", xhrs)
			}
			if string(Screenshot(resp)) != "png-bytes" {
				t.Errorf("handler Screenshot = %q", string(Screenshot(resp)))
			}
			st, ok := ExportedStorageState(resp)
			if !ok || st.LocalStorage["k"] != "v" {
				t.Errorf("handler ExportedStorageState = (%+v, %v)", st, ok)
			}
			seen.Store(true)
			return nil
		},
	}
	engine, err := anansi.NewAirSpider(
		spider,
		anansi.WithRenderDownloader(rd),
		anansi.WithConcurrency(1),
	)
	if err != nil {
		t.Fatalf("NewAirSpider failed: %v", err)
	}
	defer engine.Close()

	if err := engine.Start(context.Background()); err != nil {
		t.Fatalf("Engine Start failed: %v", err)
	}
	if !seen.Load() {
		t.Fatal("expected handler to execute and read RenderArtifacts")
	}
}

func TestStorageState_ResponseCacheAuthIsolation(t *testing.T) {
	stateA1 := StorageState{
		Origin: "HTTPS://APP.EXAMPLE.COM:443",
		Cookies: []StorageCookie{
			{Name: "b", Value: "2", Domain: ".EXAMPLE.COM", Path: "/", SameSite: "lax"},
			{Name: "a", Value: "1", Domain: "app.example.com", Path: "/", HTTPOnly: true},
		},
		LocalStorage: map[string]string{"jwt": "tok-a", "theme": "dark"},
	}
	// Semantically identical state with reversed cookie order and normalized casing.
	stateA2 := StorageState{
		Origin: "https://app.example.com",
		Cookies: []StorageCookie{
			{Name: "a", Value: "1", Domain: "app.example.com", Path: "/", HTTPOnly: true},
			{Name: "b", Value: "2", Domain: ".example.com", Path: "/", SameSite: "Lax"},
		},
		LocalStorage: map[string]string{"theme": "dark", "jwt": "tok-a"},
	}
	stateB := StorageState{
		Origin:       "https://app.example.com",
		Cookies:      stateA1.Cookies,
		LocalStorage: map[string]string{"jwt": "tok-b", "theme": "dark"},
	}

	reqA1 := anansi.NewRequest("https://app.example.com/profile", WithStorageState(stateA1))
	reqA2 := anansi.NewRequest("https://app.example.com/profile", WithStorageState(stateA2))
	reqB := anansi.NewRequest("https://app.example.com/profile", WithStorageState(stateB))

	sidA1 := anansi.RequestSessionID(reqA1)
	sidA2 := anansi.RequestSessionID(reqA2)
	sidB := anansi.RequestSessionID(reqB)

	if !strings.HasPrefix(sidA1, "rod-storage:") {
		t.Fatalf("expected rod-storage: session ID prefix, got %q", sidA1)
	}
	if sidA1 != sidA2 {
		t.Fatalf("equal StorageStates hashed differently: %q vs %q", sidA1, sidA2)
	}
	if sidA1 == sidB {
		t.Fatalf("distinct StorageStates produced identical session ID: %q", sidA1)
	}

	if anansi.IsCacheableRequest(reqA1, false) {
		t.Fatal("request with WithStorageState must NOT be cacheable when allowAuth=false")
	}
	if !anansi.IsCacheableRequest(reqA1, true) {
		t.Fatal("request with WithStorageState should be cacheable when allowAuth=true")
	}

	keyA1, err := anansi.ResponseCacheKey(reqA1, true)
	if err != nil {
		t.Fatalf("ResponseCacheKey(A1): %v", err)
	}
	keyA2, err := anansi.ResponseCacheKey(reqA2, true)
	if err != nil {
		t.Fatalf("ResponseCacheKey(A2): %v", err)
	}
	keyB, err := anansi.ResponseCacheKey(reqB, true)
	if err != nil {
		t.Fatalf("ResponseCacheKey(B): %v", err)
	}
	if keyA1 != keyA2 {
		t.Fatalf("equal StorageStates produced different cache keys: %q vs %q", keyA1, keyA2)
	}
	if keyA1 == keyB {
		t.Fatalf("distinct StorageStates shared ResponseCacheKey: %q", keyA1)
	}

	// Explicit caller SessionIDMetaKey set before WithStorageState must be preserved.
	reqCustom := anansi.NewRequest(
		"https://app.example.com/profile",
		func(r *anansi.Request) {
			_ = r.SetMeta(anansi.SessionIDMetaKey, "caller-session-42")
		},
		WithStorageState(stateA1),
	)
	if got := anansi.RequestSessionID(reqCustom); got != "caller-session-42" {
		t.Fatalf("expected caller SessionIDMetaKey preserved, got %q", got)
	}

	// Empty StorageState (no cookies or localStorage) does not stamp SessionIDMetaKey.
	reqEmpty := anansi.NewRequest("https://app.example.com/public", WithStorageState(StorageState{Origin: "https://app.example.com"}))
	if got := anansi.RequestSessionID(reqEmpty); got != "" {
		t.Fatalf("expected empty StorageState not to stamp SessionIDMetaKey, got %q", got)
	}
}

func TestDecodeXHRBody_BoundedAndTightCapacity(t *testing.T) {
	const limit int64 = 64

	// Plain string: truncated and tight-capacity without full []byte(raw) copy.
	plainBig := strings.Repeat("abcdefgh", 1024)
	gotPlain, trunc := decodeXHRBody(plainBig, false, limit)
	if !trunc || len(gotPlain) != int(limit) || cap(gotPlain) > int(limit) {
		t.Fatalf("plain truncated: len=%d cap=%d trunc=%v want len=%d cap<=%d trunc=true", len(gotPlain), cap(gotPlain), trunc, limit, limit)
	}
	if string(gotPlain) != plainBig[:limit] {
		t.Fatalf("plain prefix mismatch: got %q", string(gotPlain))
	}

	// Plain string within limit.
	gotSmall, trunc := decodeXHRBody("hello", false, limit)
	if trunc || string(gotSmall) != "hello" || cap(gotSmall) > int(limit) {
		t.Fatalf("plain small: got=%q cap=%d trunc=%v", string(gotSmall), cap(gotSmall), trunc)
	}

	// Base64 multi-MB input: streaming LimitReader avoids full multi-MB decode and returns cap <= maxBytes.
	rawBytes := make([]byte, 2<<20)
	for i := range rawBytes {
		rawBytes[i] = byte('A' + (i % 26))
	}
	bigB64 := base64.StdEncoding.EncodeToString(rawBytes)
	gotB64, trunc := decodeXHRBody(bigB64, true, limit)
	if !trunc || len(gotB64) != int(limit) || cap(gotB64) > int(limit) {
		t.Fatalf("base64 truncated: len=%d cap=%d trunc=%v want len=%d cap<=%d trunc=true", len(gotB64), cap(gotB64), trunc, limit, limit)
	}
	if string(gotB64) != string(rawBytes[:limit]) {
		t.Fatalf("base64 prefix mismatch: got %q, want %q", string(gotB64), string(rawBytes[:limit]))
	}

	// Verify bounded allocation (strictly far below the 2 MiB decoded payload size).
	res := testing.Benchmark(func(b *testing.B) {
		for b.Loop() {
			out, tr := decodeXHRBody(bigB64, true, limit)
			if !tr || len(out) != int(limit) {
				b.Fatalf("unexpected decode result: len=%d tr=%v", len(out), tr)
			}
		}
	})
	if allocBytes := res.AllocedBytesPerOp(); allocBytes > 64<<10 {
		t.Fatalf("decodeXHRBody allocated %d bytes/op for 2 MiB base64 input with limit=%d (expected bounded streaming)", allocBytes, limit)
	}

	// Base64 within limit still returns tight capacity (<= limit).
	smallB64 := base64.StdEncoding.EncodeToString([]byte("ok"))
	gotSmallB64, trunc := decodeXHRBody(smallB64, true, 16)
	if trunc || string(gotSmallB64) != "ok" || cap(gotSmallB64) > 16 {
		t.Fatalf("base64 small: got=%q cap=%d trunc=%v", string(gotSmallB64), cap(gotSmallB64), trunc)
	}

	// Invalid base64 falls back safely within maxBytes and cap <= maxBytes.
	gotBadB64, trunc := decodeXHRBody("!!!"+strings.Repeat("x", 200), true, limit)
	if !trunc || len(gotBadB64) != int(limit) || cap(gotBadB64) > int(limit) {
		t.Fatalf("invalid base64 fallback: len=%d cap=%d trunc=%v", len(gotBadB64), cap(gotBadB64), trunc)
	}
}

func TestXHRCaptureState_MethodsNoLeakAndRedirects(t *testing.T) {
	st := newXHRCaptureState([]string{"/api/target*"}, 8, 1024)

	// 1. Non-XHR/Fetch resource types must be ignored at recordRequestMethod.
	for i := range 200 {
		id := proto.NetworkRequestID(fmt.Sprintf("asset-%d", i))
		st.recordRequestMethod(id, proto.NetworkResourceTypeImage, http.MethodGet)
		st.recordRequestMethod(id, proto.NetworkResourceTypeScript, http.MethodGet)
	}
	if got := len(st.methods); got != 0 {
		t.Fatalf("non-XHR/Fetch resource types polluted methods map: len=%d", got)
	}

	// 2. Non-matching XHR/Fetch/empty-type requests must be cleaned up on
	// responseReceived, loadingFinished, and loadingFailed (>600 total).
	for i := range 250 {
		id := proto.NetworkRequestID(fmt.Sprintf("nomatch-resp-%d", i))
		st.recordRequestMethod(id, proto.NetworkResourceTypeFetch, http.MethodPost)
		if st.recordResponse(id, proto.NetworkResourceTypeFetch, "https://example.com/other", 200, nil) {
			t.Fatalf("unexpected match for %s", id)
		}
	}
	for i := range 200 {
		id := proto.NetworkRequestID(fmt.Sprintf("nomatch-fin-%d", i))
		st.recordRequestMethod(id, "", http.MethodGet)
		st.markLoadingFinished(id)
	}
	for i := range 200 {
		id := proto.NetworkRequestID(fmt.Sprintf("nomatch-fail-%d", i))
		st.recordRequestMethod(id, proto.NetworkResourceTypeXHR, http.MethodPut)
		st.markLoadingFailed(id)
	}
	if got := len(st.methods); got != 0 {
		t.Fatalf("expected methods map completely drained after 650 non-matching requests, got len=%d", got)
	}

	// 3. After >600 non-matching requests, a matching XHR tracks its method cleanly.
	st.recordRequestMethod("match-1", proto.NetworkResourceTypeXHR, http.MethodPost)
	if !st.recordResponse("match-1", proto.NetworkResourceTypeXHR, "https://example.com/api/target/1", 200, nil) {
		t.Fatal("expected match-1 to be recorded")
	}

	// 4. Redirect method update on existing reqID must succeed even when methods map is at maxTrackedXHRMethods.
	for i := range maxTrackedXHRMethods {
		st.recordRequestMethod(proto.NetworkRequestID(fmt.Sprintf("inflight-%d", i)), proto.NetworkResourceTypeFetch, http.MethodPost)
	}
	st.recordRequestMethod("inflight-0", proto.NetworkResourceTypeFetch, http.MethodGet)
	if !st.recordResponse("inflight-0", proto.NetworkResourceTypeFetch, "https://example.com/api/target/redirected", 200, nil) {
		t.Fatal("expected redirected inflight-0 to be recorded")
	}

	got := st.snapshot()
	if len(got) != 2 {
		t.Fatalf("expected 2 captures, got %d (%+v)", len(got), got)
	}
	if got[0].Method != http.MethodPost {
		t.Fatalf("match-1 method = %q, want POST", got[0].Method)
	}
	if got[1].Method != http.MethodGet {
		t.Fatalf("redirected inflight-0 method = %q, want GET", got[1].Method)
	}
}

func TestRenderSpec_CurrentURLRefreshedForRenderWaitAndZeroActionSpec(t *testing.T) {
	t.Run("RenderWait > 0 without RenderSpec", func(t *testing.T) {
		factory := &fakeFactory{
			launchFn: func(_ context.Context, id int) (browserDriver, error) {
				return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
					return &fakeSession{
						opts: opts,
						navFn: func(_ context.Context, targetURL string, _ WaitUntil) (navigationResult, error) {
							return navigationResult{FinalURL: targetURL, StatusCode: http.StatusOK}, nil
						},
						currentURLFn: func(_ context.Context) string {
							return "https://app.example.com/after-render-wait"
						},
					}, nil
				}), nil
			},
		}
		d := NewRenderDownloader(withBrowserFactory(factory))
		defer d.Close()

		req := anansi.NewRequest("https://app.example.com/start", anansi.WithRenderWait(time.Millisecond))
		resp, err := d.Download(context.Background(), &anansi.Attempt{Request: req})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		if resp.URL != "https://app.example.com/after-render-wait" {
			t.Fatalf("resp.URL = %q, want refreshed URL after RenderWait", resp.URL)
		}
	})

	t.Run("WaitSelector with zero actions refreshes resp.URL and ExportStorageState", func(t *testing.T) {
		var exportedTargetURL string
		factory := &fakeFactory{
			launchFn: func(_ context.Context, id int) (browserDriver, error) {
				return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
					return &fakeSession{
						opts: opts,
						navFn: func(_ context.Context, targetURL string, _ WaitUntil) (navigationResult, error) {
							return navigationResult{FinalURL: targetURL, StatusCode: http.StatusOK}, nil
						},
						currentURLFn: func(_ context.Context) string {
							return "https://app.example.com/after-client-redirect"
						},
						exportStorageFn: func(_ context.Context, targetURL string) (*StorageState, error) {
							exportedTargetURL = targetURL
							origin, _ := anansi.CanonicalOrigin(targetURL)
							return &StorageState{Origin: origin}, nil
						},
					}, nil
				}), nil
			},
		}
		d := NewRenderDownloader(withBrowserFactory(factory))
		defer d.Close()

		req := anansi.NewRequest("https://app.example.com/landing", WithRenderSpec(RenderSpec{
			WaitSelector:        "#redirected",
			CaptureStorageState: true,
		}))
		resp, err := d.Download(context.Background(), &anansi.Attempt{Request: req})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		const wantURL = "https://app.example.com/after-client-redirect"
		if resp.URL != wantURL {
			t.Fatalf("resp.URL = %q, want %q", resp.URL, wantURL)
		}
		if exportedTargetURL != wantURL {
			t.Fatalf("ExportStorageState targetURL = %q, want %q", exportedTargetURL, wantURL)
		}
	})
}
