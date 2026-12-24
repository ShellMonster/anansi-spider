//go:build integration

package rod

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-rod/rod/lib/cdp"
	"github.com/go-rod/rod/lib/proto"
)

func activeBrowserCDPClient(t *testing.T, d *RenderDownloader) (*cdp.Client, string) {
	t.Helper()
	d.pool.mu.Lock()
	defer d.pool.mu.Unlock()
	if len(d.pool.browsers) == 0 {
		t.Fatal("expected at least one pooled browser")
	}
	drv, ok := d.pool.browsers[0].driver.(*rodBrowserDriver)
	if !ok {
		t.Fatalf("unexpected driver type %T", d.pool.browsers[0].driver)
	}
	return drv.cdpClient, drv.userDataDir
}

func findTargetIDByURLSubstring(ctx context.Context, client *cdp.Client, substr string) (proto.TargetTargetID, error) {
	var res proto.TargetGetTargetsResult
	if err := callCDP(ctx, client, "", proto.TargetGetTargets{}, &res); err != nil {
		return "", err
	}
	for _, info := range res.TargetInfos {
		if info.Type == "page" && strings.Contains(info.URL, substr) {
			return info.TargetID, nil
		}
	}
	return "", fmt.Errorf("no page target matching %q", substr)
}

// TestIntegration_W9_FastFailOnCrashedOrDetachedRendererTab verifies live
// Chromium fails fast with ErrPageCrashed when a renderer crashes (Page.crash)
// or detaches (Target.closeTarget) mid-navigation instead of stalling until
// RequestTimeout.
func TestIntegration_W9_FastFailOnCrashedOrDetachedRendererTab(t *testing.T) {
	var (
		slowMu      sync.Mutex
		slowHitCh   chan struct{}
		unblockSlow chan struct{}
	)
	resetSlow := func() (hit <-chan struct{}, release func()) {
		slowMu.Lock()
		slowHitCh = make(chan struct{}, 1)
		unblockSlow = make(chan struct{})
		hitCh := slowHitCh
		relCh := unblockSlow
		slowMu.Unlock()
		var once sync.Once
		return hitCh, func() { once.Do(func() { close(relCh) }) }
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte("<html><body>ok</body></html>"))
		case "/hang":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><body><img src="/slow"></body></html>`))
		case "/slow":
			slowMu.Lock()
			hit := slowHitCh
			rel := unblockSlow
			slowMu.Unlock()
			select {
			case hit <- struct{}{}:
			default:
			}
			select {
			case <-rel:
			case <-r.Context().Done():
			}
			w.WriteHeader(http.StatusOK)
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

	// Warm up browser process so cdpClient is available.
	if _, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/ok"),
	}); err != nil {
		t.Fatalf("warmup Download failed: %v", err)
	}
	client, _ := activeBrowserCDPClient(t, d)

	t.Run("PageCrashFastFails", func(t *testing.T) {
		hitCh, releaseSlow := resetSlow()
		defer releaseSlow()

		type dlResult struct {
			err     error
			elapsed time.Duration
		}
		resCh := make(chan dlResult, 1)
		go func() {
			start := time.Now()
			_, err := d.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(srv.URL + "/hang"),
			})
			resCh <- dlResult{err: err, elapsed: time.Since(start)}
		}()

		select {
		case <-hitCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for /hang to request /slow")
		}

		opCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		targetID, err := findTargetIDByURLSubstring(opCtx, client, "/hang")
		if err != nil {
			t.Fatalf("findTargetID: %v", err)
		}
		var attachRes proto.TargetAttachToTargetResult
		if err := callCDP(opCtx, client, "", proto.TargetAttachToTarget{
			TargetID: targetID,
			Flatten:  true,
		}, &attachRes); err != nil {
			t.Fatalf("attach to crash target: %v", err)
		}
		// Trigger real renderer crash on the target tab. Page.crash kills the
		// renderer before it can send a CDP reply, so invoke it asynchronously.
		go func() {
			crashCtx, crashCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer crashCancel()
			_ = callCDP(crashCtx, client, attachRes.SessionID, proto.PageCrash{}, nil)
		}()

		select {
		case res := <-resCh:
			if !errors.Is(res.err, ErrPageCrashed) {
				t.Fatalf("Download err = %v, want ErrPageCrashed", res.err)
			}
			if res.elapsed > 3*time.Second {
				t.Fatalf("crash fast-fail took %v, expected < 3s (RequestTimeout=15s)", res.elapsed)
			}
		case <-time.After(6 * time.Second):
			t.Fatal("Download stalled instead of fast-failing on renderer crash")
		}

		// Subsequent request must still succeed cleanly on the pool.
		resp, err := d.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/ok"),
		})
		if err != nil || !strings.Contains(resp.Text(), "ok") {
			t.Fatalf("post-crash recovery Download failed: resp=%v err=%v", resp, err)
		}
	})

	t.Run("TargetDetachedFastFails", func(t *testing.T) {
		hitCh, releaseSlow := resetSlow()
		defer releaseSlow()

		start := time.Now()
		errCh := make(chan error, 1)
		go func() {
			_, err := d.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(srv.URL + "/hang"),
			})
			errCh <- err
		}()

		select {
		case <-hitCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for /hang to request /slow")
		}

		opCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		targetID, err := findTargetIDByURLSubstring(opCtx, client, "/hang")
		if err != nil {
			t.Fatalf("findTargetID: %v", err)
		}
		if err := callCDP(opCtx, client, "", proto.TargetCloseTarget{
			TargetID: targetID,
		}, nil); err != nil {
			t.Fatalf("TargetCloseTarget: %v", err)
		}

		select {
		case err := <-errCh:
			elapsed := time.Since(start)
			if !errors.Is(err, ErrPageCrashed) {
				t.Fatalf("Download err = %v, want ErrPageCrashed", err)
			}
			if elapsed > 5*time.Second {
				t.Fatalf("detach fast-fail took %v, expected < 5s", elapsed)
			}
		case <-time.After(6 * time.Second):
			t.Fatal("Download stalled instead of fast-failing on target detach")
		}
	})
}

// TestIntegration_W9_DenyBrowserDownloads verifies that Browser.setDownloadBehavior
// deny prevents writing attachment files to disk and prevents navigation hangs.
func TestIntegration_W9_DenyBrowserDownloads(t *testing.T) {
	const filename = "anansi-w9-denied-download.pdf"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte("<html><body>ok</body></html>"))
		case "/attachment.pdf":
			w.Header().Set("Content-Type", "application/pdf")
			w.Header().Set("Content-Disposition", `attachment; filename="`+filename+`"`)
			_, _ = w.Write([]byte("%PDF-1.4\n%anansi-test-payload\n"))
		case "/trigger-download":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			fmt.Fprintf(w, `<!doctype html><html><body>
<a id="dl" href="/attachment.pdf" download="%s">download</a>
<div id="done">init</div>
<script>
  document.getElementById('dl').click();
  document.getElementById('done').textContent = 'clicked';
</script>
</body></html>`, filename)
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

	// Warm up browser to get userDataDir for verifying zero files written.
	if _, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/ok"),
	}); err != nil {
		t.Fatalf("warmup Download failed: %v", err)
	}
	_, userDataDir := activeBrowserCDPClient(t, d)

	// 1. Direct navigation to Content-Disposition: attachment fails quickly (not hanging 15s).
	start := time.Now()
	_, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/attachment.pdf"),
	})
	if err == nil {
		t.Fatal("expected error when navigating directly to denied attachment download")
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("denied attachment navigation took %v, expected fast abort", time.Since(start))
	}

	// 2. Clicking a download link inside an HTML page does not hang or write to disk.
	resp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL+"/trigger-download", anansi.WithRenderWait(250*time.Millisecond)),
	})
	if err != nil {
		t.Fatalf("Download /trigger-download failed: %v", err)
	}
	if !strings.Contains(resp.Text(), `<div id="done">clicked</div>`) {
		t.Fatalf("unexpected rendered HTML:\n%s", resp.Text())
	}

	// Verify no downloaded file exists in userDataDir or home Downloads dir.
	checkNoFile := func(root string) {
		if root == "" {
			return
		}
		_ = filepath.WalkDir(root, func(p string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return nil
			}
			if !entry.IsDir() && strings.Contains(entry.Name(), "anansi-w9-denied-download") {
				t.Fatalf("unexpected downloaded file written to disk: %s", p)
			}
			return nil
		})
	}
	checkNoFile(userDataDir)
	if home, err := os.UserHomeDir(); err == nil {
		if _, err := os.Stat(filepath.Join(home, "Downloads", filename)); err == nil {
			t.Fatalf("unexpected downloaded file written to ~/Downloads/%s", filename)
		}
	}
}

// TestIntegration_W9_StealthLocaleTimezoneAndFetchBurst verifies live Chromium:
// 1. Stealth removes deprecated Native Client and aligns navigator.languages.
// 2. WithLocale & WithTimezone apply Emulation overrides to Intl and Date APIs.
// 3. Burst of 80 intercepted Fetch.requestPaused subrequests completes cleanly
//    through the bounded concurrency semaphore.
func TestIntegration_W9_StealthLocaleTimezoneAndFetchBurst(t *testing.T) {
	var subHits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/probe":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><body>
<div id="webdriver"></div>
<div id="plugins"></div>
<div id="lang"></div>
<div id="langs"></div>
<div id="intl-locale"></div>
<div id="tz"></div>
<script>
  document.getElementById('webdriver').textContent = String(navigator.webdriver);
  document.getElementById('plugins').textContent = Array.from(navigator.plugins || []).map(p => p.name).join('|');
  document.getElementById('lang').textContent = String(navigator.language);
  document.getElementById('langs').textContent = (navigator.languages || []).join(',');
  const opts = Intl.DateTimeFormat().resolvedOptions();
  document.getElementById('intl-locale').textContent = opts.locale;
  document.getElementById('tz').textContent = opts.timeZone;
</script>
</body></html>`))
		case r.URL.Path == "/burst":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><body>
<div id="count">pending</div>
<script>
  const reqs = [];
  for (let i = 0; i < 80; i++) {
    reqs.push(fetch('/sub/' + i).then(r => r.text()));
  }
  Promise.all(reqs).then(vals => {
    document.getElementById('count').textContent = 'count:' + vals.length;
  });
</script>
</body></html>`))
		case strings.HasPrefix(r.URL.Path, "/sub/"):
			subHits.Add(1)
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("ok"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	sdAllowLoopback := anansi.NewSafeDialer(anansi.WithAllowLoopback(true))
	d := NewRenderDownloader(testChromiumOpts(
		WithPoolSize(2),
		WithMaxBrowsers(1),
		WithStealth(true),
		WithLocale("fr-FR"),
		WithTimezone("Asia/Tokyo"),
		WithSafeDialer(sdAllowLoopback),
		WithRequestTimeout(20*time.Second),
	)...)
	defer d.Close()

	resp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/probe"),
	})
	if err != nil {
		t.Fatalf("Download /probe failed: %v", err)
	}
	body := resp.Text()
	if strings.Contains(body, "Native Client") {
		t.Fatalf("deprecated Native Client found in rendered plugins:\n%s", body)
	}
	for _, want := range []string{
		`<div id="webdriver">undefined</div>`,
		`<div id="lang">fr-FR</div>`,
		`<div id="langs">fr-FR,fr</div>`,
		`<div id="intl-locale">fr-FR</div>`,
		`<div id="tz">Asia/Tokyo</div>`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected %s in rendered DOM, got:\n%s", want, body)
		}
	}

	// Burst test: 80 concurrent subrequests intercepted by Fetch.requestPaused.
	burstResp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL+"/burst", anansi.WithRenderWait(500*time.Millisecond)),
	})
	if err != nil {
		t.Fatalf("Download /burst failed: %v", err)
	}
	if !strings.Contains(burstResp.Text(), `<div id="count">count:80</div>`) {
		t.Fatalf("burst subrequests did not all resolve:\n%s", burstResp.Text())
	}
	if got := subHits.Load(); got != 80 {
		t.Fatalf("subHits = %d, want 80", got)
	}
}
