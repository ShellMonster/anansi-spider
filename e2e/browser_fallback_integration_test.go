//go:build integration

package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	arod "github.com/ShellMonster/anansi-spider/ext/rod"
	"github.com/ShellMonster/anansi-spider/ext/selector"
	atls "github.com/ShellMonster/anansi-spider/ext/tls"
	"github.com/ShellMonster/anansi-spider/testkit"
)

func TestE2EBrowserFallback_TLSAndRodWithIdentitySSRFAndSelector(t *testing.T) {
	_ = discoverChromium(t)
	baseline := testkit.BaselineGoroutines()

	chaos := testkit.NewChaosServer(t)

	// Dedicated SPA server that returns 403 WAF shell to raw TLS client, or renders
	// JS DOM + executes in-page fetch('/api/probe') when rendered by Chromium.
	var (
		mu              sync.Mutex
		inPageFetchHdrs http.Header
		jsPageHits      atomic.Int32
	)
	spaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/spa":
			hit := jsPageHits.Add(1)
			if hit == 1 && r.Header.Get("X-Rod-Bypass") == "" {
				// First attempt (ext/tls) sees a JS challenge 403 -> triggers FallbackDownloader -> ext/rod!
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`<html><body>JS Challenge Required</body></html>`))
				return
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = fmt.Fprint(w, `<!doctype html>
<html>
<head><title>SPA Hostile</title></head>
<body>
  <div id="rendered">pending</div>
  <a id="next" href="/article/7">Next</a>
  <script>
    alert('blocking-dialog-trap');
    fetch('/api/probe').then(function(r) { return r.json(); }).then(function(d) {
      document.getElementById('rendered').textContent = 'js-hydrated:' + d.ok;
    });
  </script>
</body>
</html>`)
		case "/api/probe":
			mu.Lock()
			inPageFetchHdrs = r.Header.Clone()
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":"yes"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(spaSrv.Close)

	// Allow loopback so tests hit local spaSrv and ChaosServer while still blocking IMDS/RFC1918/.internal.
	sdLoop := anansi.NewSafeDialer(
		anansi.WithAllowLoopback(true),
		anansi.WithBlockPrivateHostSuffixes(true),
	)
	tlsDL := atls.NewDownloader(
		atls.WithSafeDialer(sdLoop),
		atls.WithRequestTimeout(10*time.Second),
	)
	t.Cleanup(func() { _ = tlsDL.Close() })
	rodDL := arod.NewRenderDownloader(rodTestOptions(t,
		arod.WithSafeDialer(sdLoop),
		arod.WithDefaultRenderWait(250*time.Millisecond),
	)...)
	t.Cleanup(func() { _ = rodDL.Close() })

	rodSpy := &spyDownloader{inner: rodDL}

	fb, err := anansi.NewFallbackDownloader(
		[]anansi.Downloader{tlsDL, rodSpy},
		anansi.WithFallbackWhen(func(req *anansi.Request, resp *anansi.Response, err error) bool {
			// Fall back to Rod on 403 JS challenge (never on ErrBlockedAddress or non-HTTP schemes!).
			if err != nil {
				return anansi.DefaultShouldFallback(req, resp, err)
			}
			return resp != nil && resp.StatusCode == http.StatusForbidden
		}),
	)
	if err != nil {
		t.Fatalf("NewFallbackDownloader: %v", err)
	}
	t.Cleanup(func() { _ = fb.Close() })

	picker := anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome))
	client, err := anansi.NewClient(
		anansi.WithClientDownloader(fb),
		anansi.WithClientMiddlewares(anansi.IdentityMiddleware(picker)),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. /spa returns 403 to ext/tls -> falls back to ext/rod -> auto-dismisses alert(),
	// runs in-page fetch('/api/probe'), renders DOM, and ext/selector extracts hydrated text + absolute link!
	spaResp, err := client.Get(ctx, spaSrv.URL+"/spa", anansi.CallHeader("X-Trace-ID", "e2e-browser-1"))
	if err != nil {
		t.Fatalf("client.Get(/spa) failed: %v", err)
	}
	if spaResp.StatusCode != http.StatusOK {
		t.Fatalf("/spa status = %d, want 200", spaResp.StatusCode)
	}
	if rodSpy.calls.Load() != 1 {
		t.Fatalf("expected rod fallback call == 1, got %d", rodSpy.calls.Load())
	}
	doc := selector.New(spaResp, selector.WithMakeAbsoluteLinks(true))
	if got := doc.CSS("#rendered").First(); got != "js-hydrated:yes" {
		t.Fatalf("JS-rendered #rendered = %q, want js-hydrated:yes (html=%s)", got, doc.Text())
	}
	links := doc.CSS("#next").Links()
	if len(links) != 1 || links[0] != spaSrv.URL+"/article/7" {
		t.Fatalf("extracted links = %v, want [%s/article/7]", links, spaSrv.URL)
	}
	_ = spaResp.Close()

	// Verify in-page fetch() did NOT receive stripped navigation-only Sec-Fetch-Dest=document header!
	mu.Lock()
	hdrs := inPageFetchHdrs
	mu.Unlock()
	if hdrs == nil {
		t.Fatal("in-page fetch('/api/probe') never reached server")
	}
	if hdrs.Get("X-Trace-ID") != "e2e-browser-1" {
		t.Fatalf("custom header missing on in-page fetch: %+v", hdrs)
	}
	if dest := hdrs.Get("Sec-Fetch-Dest"); dest == "document" {
		t.Fatalf("navigation-only Sec-Fetch-Dest=document leaked into in-page fetch(): %+v", hdrs)
	}

	// 2. Hostile JS page on ChaosServer (/js-hostile has alert('trap') + fetch('/api/data') + redirect to /ok).
	// Verify Rod handles alert() without hanging!
	hostileResp, err := rodDL.Download(ctx, &anansi.Attempt{
		Request:    anansi.NewRequest(chaos.URL()+"/js-hostile", anansi.WithRenderWait(150*time.Millisecond)),
		AttemptNum: 1,
	})
	if err != nil {
		t.Fatalf("rod.Download(/js-hostile) failed: %v", err)
	}
	if hostileResp.StatusCode != http.StatusOK || !strings.Contains(hostileResp.Text(), "ok") {
		t.Fatalf("/js-hostile rendered unexpectedly: status=%d url=%q body=%q", hostileResp.StatusCode, hostileResp.URL, hostileResp.Text())
	}
	_ = hostileResp.Close()

	// 3. SSRF & file:// blocking across both ext/tls and ext/rod with zero fallback escalation!
	rodBefore := rodSpy.calls.Load()
	for _, blocked := range []string{
		"file:///etc/passwd",
		"http://169.254.169.254/latest/meta-data/",
		"http://secret.internal/",
		chaos.URL() + "/redirect-ssrf/imds",
	} {
		r, dlErr := client.Get(ctx, blocked)
		if r != nil {
			_ = r.Close()
		}
		if dlErr == nil {
			t.Fatalf("expected %q to be blocked", blocked)
		}
		if !strings.HasPrefix(blocked, "file://") && !errors.Is(dlErr, anansi.ErrBlockedAddress) {
			t.Fatalf("blocked %q err = %v, want ErrBlockedAddress", blocked, dlErr)
		}
	}
	if rodSpy.calls.Load() != rodBefore {
		t.Fatalf("SSRF/file:// escalated from ext/tls to ext/rod (%d -> %d)", rodBefore, rodSpy.calls.Load())
	}

	// Also prove ext/rod independently blocks file:// and IMDS redirect when invoked directly.
	for _, blocked := range []string{
		"file:///etc/passwd",
		"http://169.254.169.254/latest/meta-data/",
		chaos.URL() + "/redirect-ssrf/imds",
	} {
		r, dlErr := rodDL.Download(ctx, &anansi.Attempt{
			Request:    anansi.NewRequest(blocked, anansi.WithTimeout(5*time.Second)),
			AttemptNum: 1,
		})
		if r != nil {
			_ = r.Close()
		}
		if !errors.Is(dlErr, anansi.ErrBlockedAddress) {
			t.Fatalf("direct rod.Download(%q) err = %v, want ErrBlockedAddress", blocked, dlErr)
		}
	}
	_ = client.Close()
	_ = fb.Close()
	_ = rodDL.Close()
	_ = tlsDL.Close()
	spaSrv.Close()
	chaos.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 5*time.Second)
}
