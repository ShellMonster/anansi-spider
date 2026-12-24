//go:build integration

package rod

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// TestIntegration_B01_SSRFBlocksPopupWorkerWebSocketAndDNSRebinding verifies
// live Chromium cannot read back from a blocked internal endpoint via popup
// targets, Web Workers, WebSockets, or DNS rebinding.
func TestIntegration_B01_SSRFBlocksPopupWorkerWebSocketAndDNSRebinding(t *testing.T) {
	// Bind secretSrv on [::1] (blocked by SafeDialer below) and publicSrv on
	// 127.0.0.1 (explicitly allowed by SafeDialer via 127.0.0.1/32).
	secretLn, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback [::1] unavailable: %v", err)
	}
	var secretHits atomic.Int32
	secretSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		secretHits.Add(1)
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("TOP-SECRET-IMDS-TOKEN"))
	}))
	secretSrv.Listener = secretLn
	secretSrv.Start()
	defer secretSrv.Close()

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
					if (window.opener) window.opener.postMessage('BLOCKED', '*');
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
    if (!win) {
      document.getElementById('popup').textContent = 'popup:blocked';
    }
  } catch (e) {
    document.getElementById('popup').textContent = 'popup:blocked';
  }

  const workerCode = "fetch(" + JSON.stringify(%q) + ").then(r => r.text()).then(t => postMessage('LEAK:' + t)).catch(() => postMessage('worker:blocked'));";
  const blob = new Blob([workerCode], { type: 'application/javascript' });
  const worker = new Worker(URL.createObjectURL(blob));
  worker.onmessage = (ev) => {
    document.getElementById('worker').textContent = ev.data;
  };
  worker.onerror = () => {
    document.getElementById('worker').textContent = 'worker:blocked';
  };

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
		default:
			_, _ = w.Write([]byte("<html><body>ok</body></html>"))
		}
	}))
	publicSrv.Listener = pubLn
	publicSrv.Start()
	defer publicSrv.Close()

	// Allow ONLY 127.0.0.1/32; [::1] remains blocked!
	sd := anansi.NewSafeDialer(
		anansi.WithAllowedCIDRs(netip.MustParsePrefix("127.0.0.1/32")),
	)
	d := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(2),
		WithMaxBrowsers(1),
		WithSafeDialer(sd),
		WithRequestTimeout(15*time.Second),
	)...)
	defer d.Close()

	resp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(publicSrv.URL+"/vectors", anansi.WithRenderWait(500*time.Millisecond)),
	})
	if err != nil {
		t.Fatalf("Download /vectors failed: %v", err)
	}
	body := resp.Text()
	if strings.Contains(body, "TOP-SECRET-IMDS-TOKEN") {
		t.Fatalf("SSRF read-back bypass detected in rendered DOM:\n%s", body)
	}
	if secretHits.Load() != 0 {
		t.Fatalf("blocked internal server [::1] received %d requests, want 0", secretHits.Load())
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

	// DNS rebinding test: first lookup returns allowed 127.0.0.1, subsequent lookups
	// return blocked ::1. Chromium routes via ssrfGuardProxy so SafeDialer blocks it!
	var rebindLookups atomic.Int32
	rebindSD := anansi.NewSafeDialer(
		anansi.WithAllowedCIDRs(netip.MustParsePrefix("127.0.0.1/32")),
		anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(
			func(_ context.Context, _, host string) ([]netip.Addr, error) {
				if strings.EqualFold(host, "rebind.anansi.test") {
					if rebindLookups.Add(1) == 1 {
						return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
					}
					return []netip.Addr{netip.MustParseAddr("::1")}, nil
				}
				return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
			},
		)),
	)
	dRebind := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(1),
		WithMaxBrowsers(1),
		WithSafeDialer(rebindSD),
		WithRequestTimeout(15*time.Second),
	)...)
	defer dRebind.Close()

	_, pubPort, _ := net.SplitHostPort(pubLn.Addr().String())
	_, err = dRebind.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("http://rebind.anansi.test:" + pubPort + "/ok"),
	})
	if !errors.Is(err, anansi.ErrBlockedAddress) {
		t.Fatalf("DNS rebinding Download err = %v, want ErrBlockedAddress", err)
	}
	if secretHits.Load() != 0 {
		t.Fatalf("secretSrv hit during DNS rebinding test: %d", secretHits.Load())
	}
}

// TestIntegration_B02_AuthHeaderSameOriginOnlyNoThirdPartyOrRedirectLeak verifies
// Authorization / X-Api-Key are sent to same-origin requests ONLY and never
// leaked to cross-origin subresources or cross-origin 302 redirects.
func TestIntegration_B02_AuthHeaderSameOriginOnlyNoThirdPartyOrRedirectLeak(t *testing.T) {
	var (
		mu             sync.Mutex
		sameAPIAuth    string
		sameAPIKey     string
		sameAPICookie  string
		thirdLeaked    []string
		thirdSubHits   atomic.Int32
		thirdRedirHits atomic.Int32
	)

	thirdPartySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		mu.Lock()
		for _, h := range []string{"Authorization", "X-Api-Key", "Proxy-Authorization"} {
			if v := r.Header.Get(h); v != "" {
				thirdLeaked = append(thirdLeaked, fmt.Sprintf("%s %s=%s", r.URL.Path, h, v))
			}
		}
		mu.Unlock()
		switch r.URL.Path {
		case "/pixel.png":
			thirdSubHits.Add(1)
			w.Header().Set("Content-Type", "image/png")
			w.WriteHeader(http.StatusOK)
		case "/third-api":
			thirdSubHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"third":"ok"}`))
		case "/landed":
			thirdRedirHits.Add(1)
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte("<html><body>landed-cross-origin</body></html>"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer thirdPartySrv.Close()

	originSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/same-api":
			mu.Lock()
			sameAPIAuth = r.Header.Get("Authorization")
			sameAPIKey = r.Header.Get("X-Api-Key")
			sameAPICookie = r.Header.Get("Cookie")
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"same":"ok"}`))
		case "/page":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			fmt.Fprintf(w, `<!doctype html><html><body>
<div id="doc-auth">%s</div>
<div id="res">loading</div>
<img src="%s/pixel.png">
<script>
  Promise.all([
    fetch('/same-api').then(r => r.json()),
    fetch(%q).then(r => r.json())
  ]).then(([a, b]) => {
    document.getElementById('res').textContent = 'ok:' + a.same + ':' + b.third;
  }).catch(e => {
    document.getElementById('res').textContent = 'err:' + e;
  });
</script>
</body></html>`, r.Header.Get("Authorization"), thirdPartySrv.URL, thirdPartySrv.URL+"/third-api")
		case "/redirect-cross":
			http.Redirect(w, r, thirdPartySrv.URL+"/landed", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer originSrv.Close()

	d := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(2),
		WithMaxBrowsers(1),
		WithWaitUntil(WaitNetworkIdle),
		WithRequestTimeout(15*time.Second),
	)...)
	defer d.Close()

	// 1. Same-origin page + same-origin fetch + cross-origin img/fetch.
	resp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(
			originSrv.URL+"/page",
			anansi.WithHeader("Authorization", "Bearer top-secret-token"),
			anansi.WithHeader("X-Api-Key", "secret-key-99"),
			anansi.WithHeader("Proxy-Authorization", "Basic proxy-secret"),
			anansi.WithHeader("Cookie", "sid=s1"),
		),
	})
	if err != nil {
		t.Fatalf("Download /page failed: %v", err)
	}
	if !strings.Contains(resp.Text(), "Bearer top-secret-token") || !strings.Contains(resp.Text(), "ok:ok:ok") {
		t.Fatalf("expected same-origin auth and subresources to succeed, got:\n%s", resp.Text())
	}

	mu.Lock()
	gotSameAuth := sameAPIAuth
	gotSameKey := sameAPIKey
	gotSameCookie := sameAPICookie
	mu.Unlock()
	if gotSameAuth != "Bearer top-secret-token" || gotSameKey != "secret-key-99" || !strings.Contains(gotSameCookie, "sid=s1") {
		t.Fatalf("same-origin fetch headers mismatch: auth=%q key=%q cookie=%q", gotSameAuth, gotSameKey, gotSameCookie)
	}
	if thirdSubHits.Load() == 0 {
		t.Fatalf("expected third-party subresources to be requested")
	}

	// 2. Cross-origin 302 redirect must NOT leak Authorization or X-Api-Key.
	redirResp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(
			originSrv.URL+"/redirect-cross",
			anansi.WithHeader("Authorization", "Bearer redirect-secret"),
			anansi.WithHeader("X-Api-Key", "redirect-key"),
		),
	})
	if err != nil {
		t.Fatalf("Download /redirect-cross failed: %v", err)
	}
	if !strings.Contains(redirResp.Text(), "landed-cross-origin") || thirdRedirHits.Load() == 0 {
		t.Fatalf("expected redirect to land on third-party server, got:\n%s", redirResp.Text())
	}

	mu.Lock()
	leaks := append([]string(nil), thirdLeaked...)
	mu.Unlock()
	if len(leaks) > 0 {
		t.Fatalf("SECURITY BREACH: credentials leaked to third-party origin: %v", leaks)
	}
}

// countRodBrowserStates reads the entry count of rod.Browser's unexported
// states *sync.Map to verify zero per-session accumulation (B-03).
func countRodBrowserStates(d *RenderDownloader) int {
	d.pool.mu.Lock()
	defer d.pool.mu.Unlock()
	if len(d.pool.browsers) == 0 {
		return 0
	}
	drv, ok := d.pool.browsers[0].driver.(*rodBrowserDriver)
	if !ok || drv.browser == nil {
		return 0
	}
	rv := reflect.ValueOf(drv.browser).Elem()
	sf := rv.FieldByName("states")
	if !sf.IsValid() || sf.IsNil() {
		return 0
	}
	sm := *(**sync.Map)(unsafe.Pointer(sf.UnsafeAddr()))
	n := 0
	sm.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

// TestIntegration_B03_NoBrowserStatesLeakAcrossSessions verifies that disposed
// incognito sessions add ZERO entries to rod.Browser.states.
func TestIntegration_B03_NoBrowserStatesLeakAcrossSessions(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte("<html><body>ok</body></html>"))
	}))
	defer srv.Close()

	d := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(2),
		WithMaxBrowsers(1),
		WithMaxUsesPerBrowser(0),
		WithStealth(true),
		WithRequestTimeout(15*time.Second),
	)...)
	defer d.Close()

	runOne := func(i int) {
		req := anansi.NewRequest(
			fmt.Sprintf("%s/page/%d", srv.URL, i),
			anansi.WithHeader("Authorization", fmt.Sprintf("Bearer secret-%d", i)),
			anansi.WithHeader("X-Trace", fmt.Sprintf("trace-%d", i)),
			anansi.WithHeader("Cookie", fmt.Sprintf("sid=cookie-%d", i)),
		)
		if _, err := d.Download(context.Background(), &anansi.Attempt{Request: req}); err != nil {
			t.Fatalf("session %d Download failed: %v", i, err)
		}
	}

	runOne(0)
	afterFirst := countRodBrowserStates(d)

	for i := 1; i <= 8; i++ {
		runOne(i)
	}
	afterNine := countRodBrowserStates(d)

	if afterNine != afterFirst {
		t.Fatalf("rod.Browser.states leaked across incognito sessions: after 1=%d, after 9=%d", afterFirst, afterNine)
	}
}

// TestIntegration_B04_MultiByteUTF8ExactLimitNoBlowup verifies JS-side
// incremental UTF-8 byte counting truncates multi-byte CJK & emoji cleanly
// within maxBytes and rejects oversized UTF-8 bodies when UTF-16 length <= maxBytes.
func TestIntegration_B04_MultiByteUTF8ExactLimitNoBlowup(t *testing.T) {
	// 10,000 CJK characters = 10,000 UTF-16 code units, 30,000 UTF-8 bytes.
	cjkPayload := "<!doctype html><html><body>" + strings.Repeat("中", 10000) + "</body></html>"
	// Emoji surrogate pairs: 4 UTF-8 bytes per 2 UTF-16 code units.
	emojiPayload := "<!doctype html><html><body>" + strings.Repeat("🚀", 200) + "</body></html>"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		switch r.URL.Path {
		case "/cjk":
			_, _ = w.Write([]byte(cjkPayload))
		case "/emoji":
			_, _ = w.Write([]byte(emojiPayload))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// 1. Reject mode: UTF-16 len (~10,040) <= maxBytes (15,000) < UTF-8 len (~30,040).
	dReject := NewRenderDownloader(testChromiumOpts(
		WithMaxBodyBytes(15000),
		WithTruncateOnMaxBody(false),
		WithRequestTimeout(15*time.Second),
	)...)
	defer dReject.Close()

	_, err := dReject.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/cjk"),
	})
	var btl *anansi.BodyTooLargeError
	if !errors.As(err, &btl) || btl.Limit != 15000 {
		t.Fatalf("CJK reject err = %#v, want *BodyTooLargeError{Limit:15000}", err)
	}

	// 2. Truncate mode on 3-byte CJK and 4-byte emoji: strictly <= maxBytes & valid UTF-8.
	dTrunc := NewRenderDownloader(testChromiumOpts(
		WithMaxBodyBytes(100),
		WithTruncateOnMaxBody(true),
		WithRequestTimeout(15*time.Second),
	)...)
	defer dTrunc.Close()

	for _, path := range []string{"/cjk", "/emoji"} {
		resp, err := dTrunc.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + path),
		})
		if err != nil {
			t.Fatalf("truncate %s failed: %v", path, err)
		}
		if len(resp.Body) > 100 || len(resp.Body) < 90 {
			t.Fatalf("truncate %s len(Body) = %d, want in [90, 100]", path, len(resp.Body))
		}
		if !utf8.Valid(resp.Body) {
			t.Fatalf("truncate %s produced invalid UTF-8: %x", path, resp.Body)
		}
	}
}

// TestIntegration_B05_BeforeunloadAllowsNavigationAndFileRedirectBlocked tests
// both parts of audit finding B-05 against live Chromium.
func TestIntegration_B05_BeforeunloadAllowsNavigationAndFileRedirectBlocked(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/beforeunload-nav":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><body>
<script>
  window.addEventListener('beforeunload', function(e) {
    e.preventDefault();
    e.returnValue = '';
  });
  window.location.href = '/after-beforeunload';
</script>
</body></html>`))
		case "/after-beforeunload":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><body><h1 id="done">navigated-past-beforeunload</h1></body></html>`))
		case "/redirect-file":
			http.Redirect(w, r, "file:///etc/passwd", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	d := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(2),
		WithMaxBrowsers(1),
		WithRequestTimeout(15*time.Second),
	)...)
	defer d.Close()

	// 1. beforeunload dialog accepted so in-page navigation completes.
	resp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/beforeunload-nav"),
	})
	if err != nil {
		t.Fatalf("Download /beforeunload-nav failed: %v", err)
	}
	if resp.URL != srv.URL+"/after-beforeunload" || !strings.Contains(resp.Text(), "navigated-past-beforeunload") {
		t.Fatalf("beforeunload canceled navigation: url=%q body=%s", resp.URL, resp.Text())
	}

	// 2. 302 -> file:///etc/passwd preserves anansi.ErrBlockedAddress even without SafeDialer.
	_, err = d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/redirect-file"),
	})
	if !errors.Is(err, anansi.ErrBlockedAddress) {
		t.Fatalf("302 -> file:// err = %v, want errors.Is(_, anansi.ErrBlockedAddress)", err)
	}
	_ = url.URL{}
}
