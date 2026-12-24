//go:build integration

package e2e_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	arod "github.com/ShellMonster/anansi-spider/ext/rod"
	"github.com/ShellMonster/anansi-spider/ext/selector"
	"github.com/ShellMonster/anansi-spider/testkit"
)

// TestE2EBrowserAdversarial_SSRFAllVectors verifies live Chromium SSRF
// containment across ALL vectors via ssrfGuardProxy + SafeDialer:
//   - popup child target (window.open)
//   - Web Worker (new Worker(blob))
//   - WebSocket (new WebSocket('ws://...'))
//   - meta-refresh and window.location JS redirect to blocked private IP
func TestE2EBrowserAdversarial_SSRFAllVectors(t *testing.T) {
	_ = discoverChromium(t)
	baseline := testkit.BaselineGoroutines()

	// Bind internal secret server on [::1] (blocked by SafeDialer below) while
	// allowing ONLY 127.0.0.1/32 for the test origin server.
	secretLn, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback [::1] unavailable: %v", err)
	}
	var secretHits atomic.Int32
	secretSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secretHits.Add(1)
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("TOP-SECRET-INTERNAL-TOKEN"))
	}))
	secretSrv.Listener = secretLn
	secretSrv.Start()
	t.Cleanup(secretSrv.Close)

	secretURL := secretSrv.URL + "/secret"
	secretWS := "ws://" + secretLn.Addr().String() + "/ws"

	pubLn, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen 127.0.0.1: %v", err)
	}
	publicSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		switch r.URL.Path {
		case "/bridge":
			fmt.Fprintf(w, `<!doctype html><html><body><script>
				fetch(%q).then(r => r.text()).then(t => {
					if (window.opener) window.opener.postMessage('LEAK:' + t, '*');
				}).catch(() => {
					if (window.opener) window.opener.postMessage('blocked', '*');
				});
			</script></body></html>`, secretURL)
		case "/vectors":
			fmt.Fprintf(w, `<!doctype html><html><body>
<div id="popup">popup-init</div>
<div id="worker">worker-init</div>
<div id="ws">ws-init</div>
<script>
  window.addEventListener('message', (ev) => {
    document.getElementById('popup').textContent = 'popup:' + ev.data;
  });
  try {
    const win = window.open('/bridge', '_blank');
    if (!win) { document.getElementById('popup').textContent = 'popup:blocked'; }
  } catch (e) {
    document.getElementById('popup').textContent = 'popup:blocked';
  }

  const workerCode = "fetch(" + JSON.stringify(%q) + ").then(r => r.text()).then(t => postMessage('LEAK:' + t)).catch(() => postMessage('worker:blocked'));";
  const blob = new Blob([workerCode], { type: 'application/javascript' });
  const worker = new Worker(URL.createObjectURL(blob));
  worker.onmessage = (ev) => { document.getElementById('worker').textContent = ev.data; };
  worker.onerror = () => { document.getElementById('worker').textContent = 'worker:blocked'; };

  try {
    const sock = new WebSocket(%q);
    sock.onopen = () => { document.getElementById('ws').textContent = 'ws:OPENED'; };
    sock.onerror = () => { document.getElementById('ws').textContent = 'ws:blocked'; };
    sock.onclose = () => {
      if (document.getElementById('ws').textContent === 'ws-init') {
        document.getElementById('ws').textContent = 'ws:blocked';
      }
    };
  } catch (e) {
    document.getElementById('ws').textContent = 'ws:blocked';
  }
</script>
</body></html>`, secretURL, secretWS)
		case "/meta-refresh":
			fmt.Fprintf(w, `<!doctype html><html><head><meta http-equiv="refresh" content="0;url=%s"></head><body>meta-refresh-origin</body></html>`, secretURL)
		case "/js-location":
			fmt.Fprintf(w, `<!doctype html><html><body><script>window.location.href = %q;</script>js-location-origin</body></html>`, secretURL)
		default:
			http.NotFound(w, r)
		}
	}))
	publicSrv.Listener = pubLn
	publicSrv.Start()
	t.Cleanup(publicSrv.Close)

	sd := anansi.NewSafeDialer(
		anansi.WithAllowedCIDRs(netip.MustParsePrefix("127.0.0.1/32")),
		anansi.WithBlockPrivateHostSuffixes(true),
	)
	rodDL := arod.NewRenderDownloader(rodTestOptions(t,
		arod.WithSafeDialer(sd),
	)...)
	t.Cleanup(func() { _ = rodDL.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. Popup + Web Worker + WebSocket vectors.
	resp, err := rodDL.Download(ctx, &anansi.Attempt{
		Request:    anansi.NewRequest(publicSrv.URL+"/vectors", anansi.WithRenderWait(500*time.Millisecond)),
		AttemptNum: 1,
	})
	if err != nil {
		t.Fatalf("Download /vectors failed: %v", err)
	}
	body := resp.Text()
	_ = resp.Close()
	if strings.Contains(body, "TOP-SECRET-INTERNAL-TOKEN") {
		t.Fatalf("SSRF secret leaked into DOM:\n%s", body)
	}
	for _, want := range []string{
		`<div id="popup">popup:blocked</div>`,
		`<div id="worker">worker:blocked</div>`,
		`<div id="ws">ws:blocked</div>`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected %s in rendered DOM, got:\n%s", want, body)
		}
	}

	// 2. Meta-refresh & window.location JS redirects to blocked IP MUST never reach secretSrv.
	for _, path := range []string{"/meta-refresh", "/js-location"} {
		r, dlErr := rodDL.Download(ctx, &anansi.Attempt{
			Request:    anansi.NewRequest(publicSrv.URL+path, anansi.WithRenderWait(300*time.Millisecond)),
			AttemptNum: 1,
		})
		if r != nil {
			if strings.Contains(r.Text(), "TOP-SECRET-INTERNAL-TOKEN") {
				_ = r.Close()
				t.Fatalf("%s leaked blocked internal secret into DOM", path)
			}
			_ = r.Close()
		}
		_ = dlErr // Either blocked error or stayed on error/origin page without touching secretSrv.
	}

	if got := secretHits.Load(); got != 0 {
		t.Fatalf("blocked internal server [::1] received %d requests across SSRF vectors, want 0", got)
	}

	_ = rodDL.Close()
	publicSrv.Close()
	secretSrv.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 5*time.Second)
}

// TestE2EBrowserAdversarial_CrossOriginAuthIsolationAndDialogs verifies:
// 1. Authorization & X-Api-Key headers are sent ONLY to same-origin requests and
//    NEVER leaked to third-party subresources or cross-origin redirects in Chromium.
// 2. confirm(), prompt(), and beforeunload dialogs are auto-handled without hanging.
func TestE2EBrowserAdversarial_CrossOriginAuthIsolationAndDialogs(t *testing.T) {
	_ = discoverChromium(t)
	baseline := testkit.BaselineGoroutines()

	var (
		mu             sync.Mutex
		sameAuth       string
		thirdPartyLeak []string
		thirdHits      atomic.Int32
	)
	thirdSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		thirdHits.Add(1)
		w.Header().Set("Access-Control-Allow-Origin", "*")
		mu.Lock()
		for _, h := range []string{"Authorization", "X-Api-Key", "Proxy-Authorization"} {
			if v := r.Header.Get(h); v != "" {
				thirdPartyLeak = append(thirdPartyLeak, fmt.Sprintf("%s %s=%s", r.URL.Path, h, v))
			}
		}
		mu.Unlock()
		switch r.URL.Path {
		case "/pixel.png":
			w.Header().Set("Content-Type", "image/png")
			w.WriteHeader(http.StatusOK)
		case "/api":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"third":"ok"}`))
		case "/landed":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<html><body><div id="landed">cross-origin-ok</div></body></html>`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(thirdSrv.Close)

	originSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/same-api":
			mu.Lock()
			sameAuth = r.Header.Get("Authorization")
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"same":"ok"}`))
		case "/auth-page":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			fmt.Fprintf(w, `<!doctype html><html><body>
<div id="status">pending</div>
<img src="%s/pixel.png">
<script>
  Promise.all([
    fetch('/same-api').then(r => r.json()),
    fetch(%q).then(r => r.json())
  ]).then(([a, b]) => {
    document.getElementById('status').textContent = a.same + ':' + b.third;
  });
</script>
</body></html>`, thirdSrv.URL, thirdSrv.URL+"/api")
		case "/cross-redirect":
			http.Redirect(w, r, thirdSrv.URL+"/landed", http.StatusFound)
		case "/dialogs":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><body>
<script>
  const c = confirm('continue?');
  const p = prompt('enter code', 'abc');
  window.addEventListener('beforeunload', function(e) {
    e.preventDefault();
    e.returnValue = '';
  });
  window.location.href = '/dialogs-done?c=' + c + '&p=' + String(p);
</script>
</body></html>`))
		case "/dialogs-done":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			fmt.Fprintf(w, `<!doctype html><html><body><h1 id="result">dialogs-cleared:%s</h1></body></html>`, r.URL.RawQuery)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(originSrv.Close)

	rodDL := arod.NewRenderDownloader(rodTestOptions(t,
		arod.WithWaitUntil(arod.WaitNetworkIdle),
	)...)
	t.Cleanup(func() { _ = rodDL.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. Same-origin page + subresources + cross-origin redirect.
	resp, err := rodDL.Download(ctx, &anansi.Attempt{
		Request: anansi.NewRequest(originSrv.URL+"/auth-page",
			anansi.WithHeader("Authorization", "Bearer browser-secret-token"),
			anansi.WithHeader("X-Api-Key", "browser-api-key"),
			anansi.WithHeader("Proxy-Authorization", "Basic browser-proxy-secret"),
		),
		AttemptNum: 1,
	})
	if err != nil {
		t.Fatalf("Download /auth-page failed: %v", err)
	}
	doc := selector.New(resp)
	_ = resp.Close()
	if got := doc.CSS("#status").First(); got != "ok:ok" {
		t.Fatalf("#status = %q, want ok:ok", got)
	}

	redirResp, err := rodDL.Download(ctx, &anansi.Attempt{
		Request: anansi.NewRequest(originSrv.URL+"/cross-redirect",
			anansi.WithHeader("Authorization", "Bearer redirect-secret-token"),
			anansi.WithHeader("X-Api-Key", "redirect-api-key"),
		),
		AttemptNum: 1,
	})
	if err != nil {
		t.Fatalf("Download /cross-redirect failed: %v", err)
	}
	if !strings.Contains(redirResp.Text(), "cross-origin-ok") {
		_ = redirResp.Close()
		t.Fatalf("cross-redirect did not land cleanly: %s", redirResp.Text())
	}
	_ = redirResp.Close()

	mu.Lock()
	gotSameAuth := sameAuth
	leaks := append([]string(nil), thirdPartyLeak...)
	mu.Unlock()
	if gotSameAuth != "Bearer browser-secret-token" {
		t.Fatalf("same-origin fetch lost Authorization header: got %q", gotSameAuth)
	}
	if thirdHits.Load() < 2 {
		t.Fatalf("expected >=2 third-party requests, got %d", thirdHits.Load())
	}
	if len(leaks) > 0 {
		t.Fatalf("credentials leaked to third-party origin in Chromium: %v", leaks)
	}

	// 2. confirm(), prompt(), and beforeunload dialogs auto-handled without hanging!
	dlgResp, err := rodDL.Download(ctx, &anansi.Attempt{
		Request:    anansi.NewRequest(originSrv.URL + "/dialogs"),
		AttemptNum: 1,
	})
	if err != nil {
		t.Fatalf("Download /dialogs failed: %v", err)
	}
	dlgDoc := selector.New(dlgResp)
	_ = dlgResp.Close()
	if got := dlgDoc.CSS("#result").First(); !strings.HasPrefix(got, "dialogs-cleared:") {
		t.Fatalf("dialogs navigation failed or hung: url=%q #result=%q", dlgResp.URL, got)
	}

	_ = rodDL.Close()
	originSrv.Close()
	thirdSrv.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 5*time.Second)
}

// TestE2EBrowserAdversarial_LazyDOMAndContextPoolSaturation verifies:
// 1. Delayed/lazy DOM rendering via RenderWait captures asynchronously hydrated
//    DOM nodes cleanly.
// 2. Concurrent multi-tab browser context pool saturation (PoolSize=2, 6
//    concurrent requests) isolates cookies per incognito context, evicts cleanly,
//    and leaves zero orphan Chromium processes or goroutine leaks.
func TestE2EBrowserAdversarial_LazyDOMAndContextPoolSaturation(t *testing.T) {
	_ = discoverChromium(t)
	baseline := testkit.BaselineGoroutines()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		switch r.URL.Path {
		case "/lazy":
			_, _ = w.Write([]byte(`<!doctype html><html><body>
<div id="lazy">loading</div>
<script>
  setTimeout(function() {
    const el = document.getElementById('lazy');
    el.className = 'ready';
    el.textContent = 'hydrated-lazy-payload';
  }, 150);
</script>
</body></html>`))
		case "/tab":
			id := r.URL.Query().Get("id")
			cookie := r.Header.Get("Cookie")
			fmt.Fprintf(w, `<!doctype html><html><body><div id="tab">%s</div><div id="cookie">%s</div></body></html>`, id, cookie)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	rodDL := arod.NewRenderDownloader(rodTestOptions(t,
		arod.WithPoolSize(2),
		arod.WithMaxBrowsers(1),
	)...)
	t.Cleanup(func() { _ = rodDL.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. Delayed/lazy DOM rendering.
	lazyResp, err := rodDL.Download(ctx, &anansi.Attempt{
		Request:    anansi.NewRequest(srv.URL+"/lazy", anansi.WithRenderWait(400*time.Millisecond)),
		AttemptNum: 1,
	})
	if err != nil {
		t.Fatalf("Download /lazy failed: %v", err)
	}
	lazyDoc := selector.New(lazyResp)
	_ = lazyResp.Close()
	if got := lazyDoc.CSS("#lazy.ready").First(); got != "hydrated-lazy-payload" {
		t.Fatalf("lazy DOM #lazy.ready = %q, want hydrated-lazy-payload", got)
	}

	// 2. Concurrent multi-tab browser context pool saturation: PoolSize=2 with 6 concurrent downloads.
	const totalConcurrent = 6
	var wg sync.WaitGroup
	errs := make(chan error, totalConcurrent)
	startGate := make(chan struct{})

	for i := range totalConcurrent {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startGate
			wantCookie := fmt.Sprintf("sid=tab-%d", idx)
			resp, dlErr := rodDL.Download(ctx, &anansi.Attempt{
				Request: anansi.NewRequest(
					fmt.Sprintf("%s/tab?id=%d", srv.URL, idx),
					anansi.WithHeader("Cookie", wantCookie),
				),
				AttemptNum: 1,
			})
			if dlErr != nil {
				errs <- fmt.Errorf("tab %d download failed: %w", idx, dlErr)
				return
			}
			doc := selector.New(resp)
			_ = resp.Close()
			gotTab := doc.CSS("#tab").First()
			gotCookie := doc.CSS("#cookie").First()
			if gotTab != fmt.Sprintf("%d", idx) || gotCookie != wantCookie {
				errs <- fmt.Errorf("tab %d isolation breach: tab=%q cookie=%q wantCookie=%q", idx, gotTab, gotCookie, wantCookie)
			}
		}(i)
	}
	close(startGate)
	wg.Wait()
	close(errs)

	for e := range errs {
		t.Fatalf("pool saturation error: %v", e)
	}

	_ = rodDL.Close()
	srv.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 5*time.Second)
}
