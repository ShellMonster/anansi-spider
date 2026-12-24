//go:build integration

package rod

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestRenderSpec_Integration_InteractiveActionsXHRScreenshotAndStorageState(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/spa":
			http.SetCookie(w, &http.Cookie{
				Name:     "srv_session",
				Value:    "s-999",
				Path:     "/",
				HttpOnly: true,
			})
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			fmt.Fprint(w, `<!doctype html>
<html>
<head><title>Interactive SPA</title></head>
<body style="height: 2000px;">
  <div id="mount"></div>
  <input id="query" type="text" value="" />
  <button id="load-btn" type="button">Load</button>
  <div id="results"></div>
  <div id="scroll-mark">0</div>
  <script>
    setTimeout(function() {
      const ready = document.createElement('div');
      ready.id = 'app-ready';
      ready.textContent = 'ready';
      document.getElementById('mount').appendChild(ready);
    }, 60);

    document.getElementById('load-btn').addEventListener('click', function() {
      const q = document.getElementById('query').value;
      fetch('/api/search?q=' + encodeURIComponent(q))
        .then(function(r) { return r.json(); })
        .then(function(data) {
          const item = document.createElement('div');
          item.className = 'result-item';
          item.textContent = data.query + ':' + data.count;
          document.getElementById('results').appendChild(item);
        });
    });

    window.addEventListener('scroll', function() {
      document.getElementById('scroll-mark').textContent = String(Math.round(window.scrollY));
    });
  </script>
</body>
</html>`)

		case "/api/search":
			w.Header().Set("Content-Type", "application/json")
			q := r.URL.Query().Get("q")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"query": q,
				"count": 42,
			})

		case "/echo-auth":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			cookieVal := ""
			if c, err := r.Cookie("srv_session"); err == nil {
				cookieVal = c.Value
			}
			fmt.Fprintf(w, `<!doctype html>
<html>
<body>
  <div id="srv-cookie">%s</div>
  <div id="ls-token"></div>
  <script>
    document.getElementById('ls-token').textContent = window.localStorage.getItem('spa_jwt') || 'MISSING';
  </script>
</body>
</html>`, cookieVal)

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	d := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(2),
		WithMaxBrowsers(1),
		WithWaitUntil(WaitLoad),
		WithRequestTimeout(25*time.Second),
	)...)
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("Close failed: %v", err)
		}
	}()

	// Step 1: Run declarative WaitSelector + Fill + Click + Wait + Scroll + Eval + XHR + Screenshot + StorageState export.
	origReq := anansi.NewRequest(
		srv.URL+"/spa",
		WithRenderSpec(RenderSpec{
			WaitSelector:        "#app-ready",
			WaitSelectorTimeout: 5 * time.Second,
			Actions: []RenderAction{
				{Type: ActionFill, Selector: "#query", Value: "spider", Timeout: 2 * time.Second},
				{Type: ActionClick, Selector: "#load-btn", Timeout: 2 * time.Second},
				{Type: ActionWait, Selector: "#results .result-item", Timeout: 5 * time.Second},
				{Type: ActionScroll, ScrollY: 400, Delay: 50 * time.Millisecond},
				{Type: ActionEval, Script: `localStorage.setItem('spa_jwt', 'jwt-token-777'); document.cookie = 'client_flag=yes; path=/';`},
			},
			CaptureXHRPatterns:  []string{"/api/search*"},
			CaptureScreenshot:   true,
			ScreenshotFormat:    "png",
			CaptureStorageState: true,
		}),
	)

	resp, err := d.Download(context.Background(), &anansi.Attempt{Request: origReq})
	if err != nil {
		t.Fatalf("Download /spa failed: %v", err)
	}

	html := string(resp.Body)
	if !strings.Contains(html, "spider:42") {
		t.Fatalf("expected rendered HTML to contain XHR result 'spider:42', got:\n%s", html)
	}
	if strings.Contains(html, `<div id="scroll-mark">0</div>`) {
		t.Fatalf("expected ActionScroll to update scrollY, got:\n%s", html)
	}

	// Verify XHR capture.
	xhrs := CapturedXHRs(resp)
	if len(xhrs) != 1 {
		t.Fatalf("expected 1 captured XHR, got %d (%+v)", len(xhrs), xhrs)
	}
	if !strings.Contains(xhrs[0].URL, "/api/search?q=spider") || xhrs[0].StatusCode != http.StatusOK {
		t.Fatalf("unexpected captured XHR metadata: %+v", xhrs[0])
	}
	if !strings.Contains(string(xhrs[0].Body), `"count":42`) {
		t.Fatalf("unexpected captured XHR body: %q", string(xhrs[0].Body))
	}

	// Verify PNG screenshot signature.
	shot := Screenshot(resp)
	pngSig := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}
	if len(shot) < len(pngSig) || !bytes.Equal(shot[:len(pngSig)], pngSig) {
		t.Fatalf("expected valid PNG screenshot, got %d bytes", len(shot))
	}

	// Verify StorageState export (HttpOnly server cookie + client cookie + localStorage).
	exported, ok := ExportedStorageState(resp)
	if !ok || exported == nil {
		t.Fatal("expected exported StorageState")
	}
	wantOrigin, _ := anansi.CanonicalOrigin(srv.URL)
	if exported.Origin != wantOrigin {
		t.Fatalf("exported Origin = %q, want %q", exported.Origin, wantOrigin)
	}
	if exported.LocalStorage["spa_jwt"] != "jwt-token-777" {
		t.Fatalf("exported LocalStorage = %+v, want spa_jwt=jwt-token-777", exported.LocalStorage)
	}
	foundSrvCookie := false
	for _, c := range exported.Cookies {
		if c.Name == "srv_session" && c.Value == "s-999" && c.HTTPOnly {
			foundSrvCookie = true
		}
	}
	if !foundSrvCookie {
		t.Fatalf("expected exported HttpOnly srv_session cookie, got %+v", exported.Cookies)
	}

	// Verify caller's original Request was not mutated.
	if _, mutated := origReq.Meta(RenderArtifactsMetaKey); mutated {
		t.Fatal("origReq must not be mutated with RenderArtifactsMetaKey")
	}

	// Step 2: Re-inject exported StorageState into a brand-new incognito BrowserContext.
	req2 := anansi.NewRequest(
		srv.URL+"/echo-auth",
		anansi.WithRender(true),
		WithStorageState(*exported),
	)
	resp2, err := d.Download(context.Background(), &anansi.Attempt{Request: req2})
	if err != nil {
		t.Fatalf("Download /echo-auth with StorageState failed: %v", err)
	}
	html2 := string(resp2.Body)
	if !strings.Contains(html2, `<div id="srv-cookie">s-999</div>`) {
		t.Fatalf("expected re-injected HttpOnly cookie in new incognito context, got:\n%s", html2)
	}
	if !strings.Contains(html2, `<div id="ls-token">jwt-token-777</div>`) {
		t.Fatalf("expected re-injected localStorage in new incognito context, got:\n%s", html2)
	}

	// Step 3: Verify fresh incognito isolation (no state leakage without WithStorageState).
	req3 := anansi.NewRequest(srv.URL+"/echo-auth", anansi.WithRender(true))
	resp3, err := d.Download(context.Background(), &anansi.Attempt{Request: req3})
	if err != nil {
		t.Fatalf("Download /echo-auth without StorageState failed: %v", err)
	}
	html3 := string(resp3.Body)
	if !strings.Contains(html3, `<div id="srv-cookie"></div>`) || !strings.Contains(html3, `<div id="ls-token">MISSING</div>`) {
		t.Fatalf("incognito isolation violated; state leaked:\n%s", html3)
	}

	// Step 4: Cross-origin StorageState LocalStorage injection is rejected.
	req4 := anansi.NewRequest(
		srv.URL+"/echo-auth",
		anansi.WithRender(true),
		WithStorageState(StorageState{
			Origin:       "https://other.invalid",
			LocalStorage: map[string]string{"spa_jwt": "must-not-inject"},
		}),
	)
	if _, err := d.Download(context.Background(), &anansi.Attempt{Request: req4}); !errors.Is(err, ErrStorageStateOriginMismatch) {
		t.Fatalf("expected ErrStorageStateOriginMismatch, got %v", err)
	}
}

func TestRenderSpec_Integration_SSRFGuardBlocksActionXHR(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, `<!doctype html><html><body><div id="status">init</div></body></html>`)
	}))
	defer srv.Close()

	// Allow ONLY 127.0.0.1/32 for the test server while blocking every other
	// private/metadata IP (e.g., 169.254.169.254 / 127.0.0.2).
	sd := anansi.NewSafeDialer(
		anansi.WithAllowedCIDRs(netip.MustParsePrefix("127.0.0.1/32")),
	)

	d := NewRenderDownloader(testChromiumOpts(
		WithSafeDialer(sd),
		WithPoolSize(1),
		WithMaxBrowsers(1),
		WithRequestTimeout(20*time.Second),
	)...)
	defer d.Close()

	req := anansi.NewRequest(
		srv.URL+"/",
		WithRenderSpec(RenderSpec{
			Actions: []RenderAction{
				{
					Type: ActionEval,
					Script: `(async () => {
						try {
							await fetch('http://127.0.0.2:1/secret');
							document.getElementById('status').textContent = 'UNEXPECTED_SUCCESS';
						} catch (e) {
							document.getElementById('status').textContent = 'BLOCKED';
						}
					})()`,
					Timeout: 5 * time.Second,
				},
			},
			CaptureXHRPatterns: []string{"*secret*"},
		}),
	)

	resp, err := d.Download(context.Background(), &anansi.Attempt{Request: req})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if !strings.Contains(string(resp.Body), `<div id="status">BLOCKED</div>`) {
		t.Fatalf("expected SSRF guard to block in-page action fetch, got:\n%s", string(resp.Body))
	}
	if xhrs := CapturedXHRs(resp); len(xhrs) != 0 {
		t.Fatalf("blocked XHR must not be captured, got %+v", xhrs)
	}
}

func TestRenderSpec_Integration_SmoothScrollClickAndLocalStorageUpdateAcrossNav(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		switch r.URL.Path {
		case "/smooth":
			fmt.Fprint(w, `<!doctype html>
<html style="scroll-behavior: smooth;">
<head><style>html, body { scroll-behavior: smooth; margin: 0; }</style></head>
<body>
  <div style="height: 2400px;">spacer</div>
  <button id="far-btn" type="button" style="width: 120px; height: 40px;"
    onclick="document.getElementById('clicked').textContent = 'YES';">Click Far</button>
  <div id="clicked">NO</div>
  <div style="height: 600px;">tail</div>
</body>
</html>`)

		case "/step1":
			fmt.Fprint(w, `<!doctype html>
<html>
<body>
  <div id="step1-jwt"></div>
  <script>
    document.getElementById('step1-jwt').textContent = window.localStorage.getItem('jwt') || 'NONE';
  </script>
</body>
</html>`)

		case "/step2":
			fmt.Fprint(w, `<!doctype html>
<html>
<body>
  <div id="step2-ready">ready</div>
  <div id="step2-jwt"></div>
  <script>
    document.getElementById('step2-jwt').textContent = window.localStorage.getItem('jwt') || 'NONE';
  </script>
</body>
</html>`)

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	d := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(2),
		WithMaxBrowsers(1),
		WithWaitUntil(WaitLoad),
		WithRequestTimeout(25*time.Second),
	)...)
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("Close failed: %v", err)
		}
	}()

	// (a) Smooth-scroll page (html { scroll-behavior: smooth; }) off-viewport ActionClick succeeds.
	smoothReq := anansi.NewRequest(
		srv.URL+"/smooth",
		WithRenderSpec(RenderSpec{
			Actions: []RenderAction{
				{Type: ActionClick, Selector: "#far-btn", Timeout: 5 * time.Second},
			},
		}),
	)
	smoothResp, err := d.Download(context.Background(), &anansi.Attempt{Request: smoothReq})
	if err != nil {
		t.Fatalf("Download /smooth failed: %v", err)
	}
	if !strings.Contains(string(smoothResp.Body), `<div id="clicked">YES</div>`) {
		t.Fatalf("expected off-viewport smooth-scroll ActionClick to succeed, got:\n%s", string(smoothResp.Body))
	}

	// (b) Same-origin navigation after localStorage.setItem('jwt', 'v2') preserves 'v2'
	// (proving initial StorageState EvalOnNewDocument script was removed after Navigate).
	origin, ok := anansi.CanonicalOrigin(srv.URL)
	if !ok {
		t.Fatalf("CanonicalOrigin(%q) failed", srv.URL)
	}
	navReq := anansi.NewRequest(
		srv.URL+"/step1",
		WithStorageState(StorageState{
			Origin:       origin,
			LocalStorage: map[string]string{"jwt": "v1"},
		}),
		WithRenderSpec(RenderSpec{
			Actions: []RenderAction{
				{
					Type:   ActionEval,
					Script: `window.localStorage.setItem('jwt', 'v2'); window.location.assign('/step2');`,
				},
				{
					Type:     ActionWait,
					Selector: "#step2-ready",
					Timeout:  5 * time.Second,
				},
			},
			CaptureStorageState: true,
		}),
	)
	navResp, err := d.Download(context.Background(), &anansi.Attempt{Request: navReq})
	if err != nil {
		t.Fatalf("Download /step1->/step2 failed: %v", err)
	}
	if !strings.HasSuffix(navResp.URL, "/step2") {
		t.Fatalf("expected final resp.URL to end with /step2, got %q", navResp.URL)
	}
	if !strings.Contains(string(navResp.Body), `<div id="step2-jwt">v2</div>`) {
		t.Fatalf("expected /step2 DOM to see updated jwt='v2' (not clobbered to 'v1'), got:\n%s", string(navResp.Body))
	}
	exported, ok := ExportedStorageState(navResp)
	if !ok || exported == nil {
		t.Fatal("expected exported StorageState")
	}
	if got := exported.LocalStorage["jwt"]; got != "v2" {
		t.Fatalf("ExportedStorageState jwt = %q, want %q", got, "v2")
	}
}
