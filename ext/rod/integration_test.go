//go:build integration

package rod

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func testChromiumOpts(extra ...Option) []Option {
	var opts []Option
	if bin := strings.TrimSpace(os.Getenv("ANANSI_TEST_CHROMIUM")); bin != "" {
		opts = append(opts, WithExecutablePath(bin))
	}
	opts = append(opts, extra...)
	return opts
}

func TestIntegration_DynamicRenderHeadersCookiesAndStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/dynamic":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("X-Server-Tag", "anansi-rod-ok")
			fmt.Fprintf(w, `<!doctype html>
<html>
<head><title>Dynamic</title></head>
<body>
  <div id="srv-ua">%s</div>
  <div id="srv-header">%s</div>
  <div id="srv-cookie">%s</div>
  <div id="js-mount"></div>
  <div id="js-delayed"></div>
  <div id="js-cookie"></div>
  <script>
    document.getElementById('js-mount').textContent = 'rendered-by-js:' + navigator.userAgent;
    document.getElementById('js-cookie').textContent = document.cookie;
    setTimeout(function() {
      document.getElementById('js-delayed').textContent = 'delayed-ready';
    }, 100);
  </script>
</body>
</html>`, r.Header.Get("User-Agent"), r.Header.Get("X-Anansi-Custom"), r.Header.Get("Cookie"))

		case "/redirect":
			http.Redirect(w, r, "/dynamic", http.StatusFound)

		case "/not-found":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("<html><body><h1>missing-page</h1></body></html>"))

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	d := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(2),
		WithMaxBrowsers(1),
		WithWaitUntil(WaitLoad),
		WithRequestTimeout(20*time.Second),
	)...)
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("Close failed: %v", err)
		}
	}()

	req := anansi.NewRequest(
		srv.URL+"/dynamic",
		anansi.WithRender(true),
		anansi.WithRenderWait(250*time.Millisecond),
		anansi.WithHeader("User-Agent", "AnansiRodTest/1.0"),
		anansi.WithHeader("X-Anansi-Custom", "custom-value-42"),
		anansi.WithHeader("Cookie", "session_id=xyz789; theme=dark"),
	)

	resp, err := d.Download(context.Background(), &anansi.Attempt{Request: req})
	if err != nil {
		t.Fatalf("Download /dynamic failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("StatusCode = %d, want 200", resp.StatusCode)
	}
	if resp.URL != srv.URL+"/dynamic" {
		t.Fatalf("URL = %q, want %q", resp.URL, srv.URL+"/dynamic")
	}
	if resp.Headers.Get("X-Server-Tag") != "anansi-rod-ok" {
		t.Fatalf("X-Server-Tag = %q, want anansi-rod-ok", resp.Headers.Get("X-Server-Tag"))
	}
	if resp.Elapsed <= 0 {
		t.Fatalf("Elapsed = %v, want > 0", resp.Elapsed)
	}

	body := resp.Text()
	for _, want := range []string{
		"AnansiRodTest/1.0",
		"custom-value-42",
		"session_id=xyz789",
		"theme=dark",
		"rendered-by-js:AnansiRodTest/1.0",
		"delayed-ready",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("rendered HTML missing %q:\n%s", want, body)
		}
	}

	// Verify 302 redirect captures final URL and 200 status.
	redirResp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/redirect"),
	})
	if err != nil {
		t.Fatalf("Download /redirect failed: %v", err)
	}
	if redirResp.StatusCode != http.StatusOK || redirResp.URL != srv.URL+"/dynamic" {
		t.Fatalf("redirect got status=%d url=%q, want 200 %q", redirResp.StatusCode, redirResp.URL, srv.URL+"/dynamic")
	}

	// Verify non-200 HTTP status capture.
	notFoundResp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/not-found"),
	})
	if err != nil {
		t.Fatalf("Download /not-found failed: %v", err)
	}
	if notFoundResp.StatusCode != http.StatusNotFound {
		t.Fatalf("StatusCode = %d, want 404", notFoundResp.StatusCode)
	}
	if !strings.Contains(notFoundResp.Text(), "missing-page") {
		t.Fatalf("unexpected 404 body: %s", notFoundResp.Text())
	}
}

func TestIntegration_IncognitoIsolationConcurrent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if r.URL.Query().Get("write") == "1" {
			http.SetCookie(w, &http.Cookie{Name: "srv_secret", Value: "leaked-cookie", Path: "/"})
			_, _ = w.Write([]byte(`<!doctype html><html><body>
<script>
  document.cookie = "js_secret=leaked-js; path=/";
  localStorage.setItem("ls_secret", "leaked-ls");
</script>
<div id="state">wrote</div>
</body></html>`))
			return
		}
		fmt.Fprintf(w, `<!doctype html><html><body>
<div id="srv-cookie">%s</div>
<div id="js-cookie"></div>
<div id="ls-val"></div>
<script>
  document.getElementById('js-cookie').textContent = 'cookie:' + document.cookie;
  document.getElementById('ls-val').textContent = 'ls:' + (localStorage.getItem('ls_secret') || 'empty');
</script>
</body></html>`, r.Header.Get("Cookie"))
	}))
	defer srv.Close()

	// Single shared Chromium process serving multiple concurrent incognito contexts.
	d := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(3),
		WithMaxBrowsers(1),
		WithRequestTimeout(20*time.Second),
	)...)
	defer d.Close()

	// Seed cookies + localStorage in one incognito context.
	writeResp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/isolation?write=1"),
	})
	if err != nil {
		t.Fatalf("writer Download failed: %v", err)
	}
	if !strings.Contains(writeResp.Text(), "wrote") {
		t.Fatalf("unexpected writer body: %s", writeResp.Text())
	}

	// Now run concurrent writers and readers against the SAME shared browser.
	var wg sync.WaitGroup
	errCh := make(chan error, 6)
	for i := 0; i < 6; i++ {
		wg.Add(1)
		isWriter := i%2 == 0
		go func() {
			defer wg.Done()
			u := srv.URL + "/isolation"
			if isWriter {
				u += "?write=1"
			}
			resp, err := d.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(u),
			})
			if err != nil {
				errCh <- err
				return
			}
			if !isWriter {
				html := resp.Text()
				if strings.Contains(html, "leaked-cookie") || strings.Contains(html, "leaked-js") || strings.Contains(html, "leaked-ls") {
					errCh <- fmt.Errorf("incognito isolation breach detected in body:\n%s", html)
					return
				}
				if !strings.Contains(html, "ls:empty") {
					errCh <- fmt.Errorf("expected empty localStorage in fresh incognito context:\n%s", html)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestIntegration_DisableImagesStealthProxyAndCleanup(t *testing.T) {
	var imageHits atomic.Int32
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/images":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><body><img src="/logo.png"><div id="ok">loaded</div></body></html>`))
		case "/logo.png":
			imageHits.Add(1)
			w.Header().Set("Content-Type", "image/png")
			w.WriteHeader(http.StatusOK)
		case "/stealth":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><body>
<div id="out"></div>
<script>
  document.getElementById('out').textContent =
    'webdriver=' + String(navigator.webdriver) +
    '|chrome=' + String(Boolean(window.chrome)) +
    '|plugins=' + String(navigator.plugins.length);
</script>
</body></html>`))
		case "/large":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte("<html><body>" + strings.Repeat("x", 4096) + "</body></html>"))
		case "/slow":
			select {
			case <-time.After(5 * time.Second):
				_, _ = w.Write([]byte("<html><body>slow</body></html>"))
			case <-r.Context().Done():
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer targetSrv.Close()

	// Forward HTTP proxy server to verify per-attempt BrowserContext proxy routing.
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		outReq, err := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		outReq.Header = r.Header.Clone()
		resp, err := http.DefaultTransport.RoundTrip(outReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxySrv.Close()

	d := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(2),
		WithMaxBrowsers(1),
		WithDisableImages(true),
		WithStealth(true),
		WithProxyBypassList("<-loopback>"),
		WithRequestTimeout(20*time.Second),
	)...)

	// 1. DisableImages blocks /logo.png.
	imgResp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(targetSrv.URL + "/images"),
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("Download /images failed: %v", err)
	}
	if !strings.Contains(imgResp.Text(), "loaded") {
		_ = d.Close()
		t.Fatalf("unexpected /images body: %s", imgResp.Text())
	}
	if hits := imageHits.Load(); hits != 0 {
		_ = d.Close()
		t.Fatalf("imageHits = %d, want 0 when WithDisableImages(true)", hits)
	}

	// 2. Stealth relies on C++ --disable-blink-features=AutomationControlled so
	// navigator.webdriver natively returns false (not JS-patched undefined) and
	// window.chrome is populated.
	stealthResp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(targetSrv.URL + "/stealth"),
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("Download /stealth failed: %v", err)
	}
	if !strings.Contains(stealthResp.Text(), "webdriver=false|chrome=true") {
		_ = d.Close()
		t.Fatalf("stealth check failed, body:\n%s", stealthResp.Text())
	}

	// 3. Per-attempt proxy routes request through proxySrv and populates EgressIP.
	proxiedResp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(targetSrv.URL + "/stealth"),
		Proxy: &anansi.ProxyEndpoint{
			ID:  "proxy-local-1",
			URL: proxySrv.URL,
		},
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("proxied Download failed: %v", err)
	}
	if proxiedResp.EgressIP != "proxy-local-1" {
		_ = d.Close()
		t.Fatalf("EgressIP = %q, want proxy-local-1", proxiedResp.EgressIP)
	}
	if proxyHits.Load() == 0 {
		_ = d.Close()
		t.Fatalf("expected proxyHits > 0 for per-attempt proxy")
	}

	// 4. Request timeout aborts slow navigation.
	_, err = d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(targetSrv.URL+"/slow", anansi.WithTimeout(300*time.Millisecond)),
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		_ = d.Close()
		t.Fatalf("slow Download err = %v, want context.DeadlineExceeded", err)
	}

	// 5. Record managed browser PIDs, Close twice (idempotent), verify zero live PIDs.
	pids := d.pool.managedPIDs()
	if len(pids) == 0 {
		_ = d.Close()
		t.Fatalf("expected at least 1 managed browser PID before Close")
	}
	if err := d.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}

	for _, pid := range pids {
		if err := syscall.Kill(pid, 0); err == nil {
			t.Fatalf("managed Chromium process PID %d is still alive after Close", pid)
		}
	}

	// 6. Verify MaxBodyBytes enforcement with real Chromium.
	dCap := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(1),
		WithMaxBrowsers(1),
		WithMaxBodyBytes(256),
	)...)
	defer dCap.Close()

	_, err = dCap.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(targetSrv.URL + "/large"),
	})
	if !errors.Is(err, anansi.ErrBodyTooLarge) {
		t.Fatalf("large Download err = %v, want anansi.ErrBodyTooLarge", err)
	}

	// 7. Verify WaitDOMContentLoaded and WaitNetworkIdle lifecycle modes.
	for _, mode := range []WaitUntil{WaitDOMContentLoaded, WaitNetworkIdle} {
		mode := mode
		t.Run("WaitUntil_"+string(mode), func(t *testing.T) {
			dm := NewRenderDownloader(testChromiumOpts(
				WithPoolSize(1),
				WithMaxBrowsers(1),
				WithWaitUntil(mode),
				WithRequestTimeout(15*time.Second),
			)...)
			defer dm.Close()

			resp, err := dm.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(targetSrv.URL + "/stealth"),
			})
			if err != nil {
				t.Fatalf("Download with WaitUntil=%s failed: %v", mode, err)
			}
			if resp.StatusCode != http.StatusOK || !strings.Contains(resp.Text(), "webdriver=") {
				t.Fatalf("WaitUntil=%s unexpected response status=%d body=%s", mode, resp.StatusCode, resp.Text())
			}
		})
	}
}

func TestIntegration_ProxyAuthNotLeakedOnOrigin401(t *testing.T) {
	const (
		proxyUser = "anansi-proxy-user"
		proxyPass = "anansi-super-secret"
	)
	expectedProxyAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte(proxyUser+":"+proxyPass))

	var (
		originMu         sync.Mutex
		originHits       atomic.Int32
		leakedAuthHeader string
		leakedSecret     bool
	)
	originSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originHits.Add(1)
		originMu.Lock()
		if auth := r.Header.Get("Authorization"); auth != "" {
			leakedAuthHeader = auth
		}
		for _, vals := range r.Header {
			for _, v := range vals {
				if strings.Contains(v, proxyUser) || strings.Contains(v, proxyPass) || strings.Contains(v, expectedProxyAuth) {
					leakedSecret = true
				}
			}
		}
		originMu.Unlock()

		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("WWW-Authenticate", `Basic realm="origin-protected"`)
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte("<html><body><h1>origin-401-unauthorized</h1></body></html>"))
	}))
	defer originSrv.Close()

	var (
		proxy407Count atomic.Int32
		proxyOKCount  atomic.Int32
	)
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Proxy-Authorization") != expectedProxyAuth {
			proxy407Count.Add(1)
			w.Header().Set("Proxy-Authenticate", `Basic realm="anansi-test-proxy"`)
			w.WriteHeader(http.StatusProxyAuthRequired)
			return
		}
		proxyOKCount.Add(1)

		outReq, err := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		outReq.Header = r.Header.Clone()
		outReq.Header.Del("Proxy-Authorization")
		outReq.Header.Del("Proxy-Connection")

		resp, err := http.DefaultTransport.RoundTrip(outReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxySrv.Close()

	parsedProxy, err := url.Parse(proxySrv.URL)
	if err != nil {
		t.Fatalf("parse proxy URL: %v", err)
	}
	parsedProxy.User = url.UserPassword(proxyUser, proxyPass)

	d := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(1),
		WithMaxBrowsers(1),
		WithProxyBypassList("<-loopback>"),
		WithRequestTimeout(20*time.Second),
	)...)
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("Close failed: %v", err)
		}
	}()

	resp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(originSrv.URL + "/protected"),
		Proxy: &anansi.ProxyEndpoint{
			ID:  "auth-proxy-1",
			URL: parsedProxy.String(),
		},
	})
	if err != nil {
		t.Fatalf("Download through authenticated proxy to 401 origin failed: %v", err)
	}
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("StatusCode = %d, want 401", resp.StatusCode)
	}
	if !strings.Contains(resp.Text(), "origin-401-unauthorized") {
		t.Fatalf("unexpected 401 body:\n%s", resp.Text())
	}
	if proxy407Count.Load() == 0 || proxyOKCount.Load() == 0 {
		t.Fatalf("expected proxy 407 challenge and authenticated pass-through, got 407=%d ok=%d",
			proxy407Count.Load(), proxyOKCount.Load())
	}
	if originHits.Load() == 0 {
		t.Fatalf("expected origin server to be reached")
	}

	originMu.Lock()
	gotAuth := leakedAuthHeader
	gotLeaked := leakedSecret
	originMu.Unlock()
	if gotAuth != "" || gotLeaked {
		t.Fatalf("SECURITY BREACH: proxy credentials leaked to 401 origin (Authorization=%q, leakedSecret=%v)",
			gotAuth, gotLeaked)
	}
}

func TestIntegration_RemoteControlURLTeardownNoLeak(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		// Include a beforeunload listener to also prove TargetCloseTarget +
		// TargetDisposeBrowserContext tears down without blocking on modal hooks.
		_, _ = w.Write([]byte(`<!doctype html><html><body>
<div id="remote-ok">hello-remote</div>
<script>
  window.addEventListener('beforeunload', function(e) {
    e.preventDefault();
    e.returnValue = '';
  });
</script>
</body></html>`))
	}))
	defer srv.Close()

	// Start a standalone Chromium process simulating a shared remote browser.
	cfg := DefaultConfig()
	for _, opt := range testChromiumOpts() {
		opt(&cfg)
	}
	cfg.normalize()

	binPath, err := resolveExecutablePath(cfg.ExecutablePath)
	if err != nil {
		t.Fatalf("resolve chromium: %v", err)
	}
	userDataDir, err := os.MkdirTemp("", "anansi-rod-remote-test-*")
	if err != nil {
		t.Fatalf("create temp dir: %v", err)
	}
	cmd := exec.Command(binPath, buildChromiumArgs(cfg, userDataDir)...)
	setProcessGroup(cmd)
	scanner := newDevToolsScanner()
	cmd.Stderr = scanner
	if err := cmd.Start(); err != nil {
		_ = os.RemoveAll(userDataDir)
		t.Fatalf("start remote chromium: %v", err)
	}
	pid := cmd.Process.Pid
	exitCh := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exitCh)
	}()
	defer func() {
		killProcessGroup(pid)
		<-exitCh
		_ = os.RemoveAll(userDataDir)
	}()

	var wsURL string
	select {
	case wsURL = <-scanner.wsCh:
	case <-exitCh:
		t.Fatalf("remote chromium exited early: %s", scanner.tailString())
	case <-time.After(15 * time.Second):
		t.Fatalf("timed out waiting for remote chromium DevTools URL")
	}

	runCycle := func(iter int) {
		d := NewRenderDownloader(
			WithControlURL(wsURL),
			WithPoolSize(1),
			WithMaxBrowsers(1),
			WithRequestTimeout(15*time.Second),
		)
		resp, err := d.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/remote"),
		})
		if err != nil {
			_ = d.Close()
			t.Fatalf("cycle %d Download failed: %v", iter, err)
		}
		if resp.StatusCode != http.StatusOK || !strings.Contains(resp.Text(), "hello-remote") {
			_ = d.Close()
			t.Fatalf("cycle %d unexpected response status=%d body=%s", iter, resp.StatusCode, resp.Text())
		}
		if err := d.Close(); err != nil {
			t.Fatalf("cycle %d Close failed: %v", iter, err)
		}
		// Remote Close must NOT kill the shared remote Chromium process.
		if err := syscall.Kill(pid, 0); err != nil {
			t.Fatalf("cycle %d remote Chromium PID %d died after remote Close: %v", iter, pid, err)
		}
	}

	// Warm up one cycle so stdlib/httptest background goroutines settle.
	runCycle(0)
	time.Sleep(100 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	const cycles = 6
	for i := 1; i <= cycles; i++ {
		runCycle(i)
	}

	// Poll briefly for closed WebSocket read loops (consumeMessages/initEvents) to exit.
	deadline := time.Now().Add(2 * time.Second)
	var after int
	for {
		runtime.GC()
		after = runtime.NumGoroutine()
		if after <= baseline+2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if after > baseline+2 {
		t.Fatalf("goroutine leak after %d remote WithControlURL connect/close cycles: baseline=%d after=%d",
			cycles, baseline, after)
	}
}

func TestIntegration_SSRFGuardAndSchemeBlocking(t *testing.T) {
	var internalHits atomic.Int32
	internalSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		internalHits.Add(1)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("TOP-SECRET-METADATA"))
	}))
	defer internalSrv.Close()

	publicSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect-imds":
			http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
		case "/js-redirect-private":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><head><script>window.location.replace('http://10.255.255.1/admin');</script></head><body>bouncing</body></html>`))
		case "/fetch-private":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><body>
<div id="status">pending</div>
<script>
  fetch('http://169.254.169.254/latest/meta-data/')
    .then(r => r.text())
    .then(t => { document.getElementById('status').textContent = 'leaked:' + t; })
    .catch(() => { document.getElementById('status').textContent = 'fetch-blocked'; });
</script>
</body></html>`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer publicSrv.Close()

	// 1. Default WithBlockPrivateIPs(true) blocks loopback httptest target and file:// immediately.
	dStrict := NewRenderDownloader(testChromiumOpts(
		WithBlockPrivateIPs(true),
		WithRequestTimeout(15*time.Second),
	)...)
	defer dStrict.Close()

	for _, blocked := range []string{"file:///etc/passwd", internalSrv.URL} {
		_, err := dStrict.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(blocked),
		})
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("Download(%q) err = %v, want ErrBlockedAddress", blocked, err)
		}
	}
	if internalHits.Load() != 0 {
		t.Fatalf("internalHits = %d, want 0", internalHits.Load())
	}

	// 2. Allow loopback test server while keeping IMDS (169.254/16) and RFC1918 (10/8) blocked.
	sd := anansi.NewSafeDialer(anansi.WithAllowLoopback(true))
	dGuard := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(2),
		WithMaxBrowsers(1),
		WithSafeDialer(sd),
		WithRequestTimeout(15*time.Second),
	)...)
	defer dGuard.Close()

	// HTTP 302 redirect to cloud metadata IP must return ErrBlockedAddress.
	_, err := dGuard.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(publicSrv.URL + "/redirect-imds"),
	})
	if !errors.Is(err, anansi.ErrBlockedAddress) {
		t.Fatalf("302 redirect to IMDS err = %v, want ErrBlockedAddress", err)
	}

	// Client-side JS redirect to RFC1918 IP must return ErrBlockedAddress.
	_, err = dGuard.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(publicSrv.URL + "/js-redirect-private"),
	})
	if !errors.Is(err, anansi.ErrBlockedAddress) {
		t.Fatalf("JS redirect to private IP err = %v, want ErrBlockedAddress", err)
	}

	// In-page fetch() to IMDS must be blocked while main page finishes cleanly.
	resp, err := dGuard.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(publicSrv.URL+"/fetch-private", anansi.WithRenderWait(200*time.Millisecond)),
	})
	if err != nil {
		t.Fatalf("Download /fetch-private failed: %v", err)
	}
	if !strings.Contains(resp.Text(), "fetch-blocked") {
		t.Fatalf("expected subresource fetch to be blocked, got:\n%s", resp.Text())
	}
}

func TestIntegration_JSRedirectAndModalDialogsDoNotHang(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		switch r.URL.Path {
		case "/js-bounce":
			_, _ = w.Write([]byte(`<!doctype html><html><head><script>window.location.replace('/final');</script></head><body>bouncing</body></html>`))
		case "/final":
			w.Header().Set("X-Final-Page", "yes")
			_, _ = w.Write([]byte(`<!doctype html><html><body><h1 id="done">landed-final</h1></body></html>`))
		case "/dialogs":
			_, _ = w.Write([]byte(`<!doctype html><html><body>
<div id="out">pending</div>
<script>
  alert('blocking alert');
  var c = confirm('blocking confirm');
  var p = prompt('blocking prompt');
  window.addEventListener('beforeunload', function(e) { e.preventDefault(); e.returnValue = ''; });
  document.getElementById('out').textContent = 'dialogs-handled:' + String(c) + ':' + String(p);
</script>
</body></html>`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	d := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(2),
		WithMaxBrowsers(1),
		WithWaitUntil(WaitLoad),
		WithRequestTimeout(10*time.Second),
	)...)
	defer d.Close()

	// 1. Client-side JS redirect before load must not hang and must capture final URL/headers/body.
	resp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/js-bounce"),
	})
	if err != nil {
		t.Fatalf("JS redirect Download failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK || resp.URL != srv.URL+"/final" {
		t.Fatalf("JS redirect got status=%d url=%q, want 200 %q", resp.StatusCode, resp.URL, srv.URL+"/final")
	}
	if resp.Headers.Get("X-Final-Page") != "yes" {
		t.Fatalf("expected final page header X-Final-Page=yes, got %v", resp.Headers)
	}
	if !strings.Contains(resp.Text(), "landed-final") {
		t.Fatalf("expected final page HTML, got:\n%s", resp.Text())
	}

	// 2. alert/confirm/prompt/beforeunload must be auto-dismissed without hanging.
	dialogResp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/dialogs"),
	})
	if err != nil {
		t.Fatalf("modal dialog Download failed: %v", err)
	}
	if !strings.Contains(dialogResp.Text(), "dialogs-handled:false:null") {
		t.Fatalf("unexpected dialog page body:\n%s", dialogResp.Text())
	}
}

func TestIntegration_IdentityMiddlewareInPageFetchWorks(t *testing.T) {
	corsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"cors":"ok"}`))
	}))
	defer corsSrv.Close()

	appSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/data":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"same":"ok"}`))
		case "/spa":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			fmt.Fprintf(w, `<!doctype html><html><body>
<div id="res">loading</div>
<script>
  Promise.all([
    fetch('/api/data').then(r => r.json()),
    fetch(%q).then(r => r.json())
  ]).then(([a, b]) => {
    document.getElementById('res').textContent = 'ok:' + a.same + ':' + b.cors;
  }).catch(err => {
    document.getElementById('res').textContent = 'err:' + err.toString();
  });
</script>
</body></html>`, corsSrv.URL+"/cors")
		default:
			http.NotFound(w, r)
		}
	}))
	defer appSrv.Close()

	d := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(2),
		WithMaxBrowsers(1),
		WithWaitUntil(WaitNetworkIdle),
		WithRequestTimeout(15*time.Second),
	)...)
	defer d.Close()

	for _, cat := range []anansi.BrowserCategory{anansi.CategoryChrome, anansi.CategoryFirefox} {
		t.Run(string(cat), func(t *testing.T) {
			mw := anansi.RandomUAMiddleware(cat)
			dl := mw(d.Download)
			resp, err := dl(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(appSrv.URL + "/spa"),
			})
			if err != nil {
				t.Fatalf("Download with %s IdentityMiddleware failed: %v", cat, err)
			}
			if !strings.Contains(resp.Text(), "ok:ok:ok") {
				t.Fatalf("in-page fetch() failed under %s IdentityMiddleware:\n%s", cat, resp.Text())
			}
		})
	}
}

func TestIntegration_MaxBodyBytesEarlyRejectAndValidUTF8Truncation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		switch r.URL.Path {
		case "/huge-dom":
			_, _ = w.Write([]byte(`<!doctype html><html><body><div id="big"></div><script>document.getElementById('big').textContent = 'A'.repeat(2 * 1024 * 1024);</script></body></html>`))
		case "/utf8":
			_, _ = w.Write([]byte(`<!doctype html><html><body>中文测试内容结束</body></html>`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// 1. Huge DOM rejected before CDP transfer with *anansi.BodyTooLargeError and URL populated.
	dReject := NewRenderDownloader(testChromiumOpts(
		WithMaxBodyBytes(1024),
		WithRequestTimeout(15*time.Second),
	)...)
	defer dReject.Close()

	_, err := dReject.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/huge-dom"),
	})
	var btl *anansi.BodyTooLargeError
	if !errors.As(err, &btl) || btl.Limit != 1024 || btl.URL != srv.URL+"/huge-dom" {
		t.Fatalf("huge DOM err = %#v, want *BodyTooLargeError{Limit:1024, URL:%s}", err, srv.URL+"/huge-dom")
	}

	// 2. TruncateOnMaxBody cutting inside a multi-byte UTF-8 rune produces valid UTF-8.
	dTrunc := NewRenderDownloader(testChromiumOpts(
		WithMaxBodyBytes(26),
		WithTruncateOnMaxBody(true),
		WithRequestTimeout(15*time.Second),
	)...)
	defer dTrunc.Close()

	resp, err := dTrunc.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/utf8"),
	})
	if err != nil {
		t.Fatalf("utf8 truncate Download failed: %v", err)
	}
	if len(resp.Body) > 26 {
		t.Fatalf("len(Body) = %d, want <= 26", len(resp.Body))
	}
	if !utf8.Valid(resp.Body) {
		t.Fatalf("truncated Body is invalid UTF-8: %x", resp.Body)
	}
}
