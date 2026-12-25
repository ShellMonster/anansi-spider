package rod

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type stubDownloader func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error)

func (f stubDownloader) Download(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
	return f(ctx, attempt)
}

func (stubDownloader) Close() error { return nil }

func TestValidateTargetURLSchemeAllowlistAndFallbackIsolation(t *testing.T) {
	factory := &fakeFactory{}
	d := NewRenderDownloader(withBrowserFactory(factory))
	defer d.Close()

	blockedURLs := []string{
		"file:///etc/passwd",
		"FILE:///etc/passwd",
		"view-source:file:///etc/passwd",
		"chrome://settings",
		"data:text/html,<h1>hello</h1>",
		"javascript:alert(1)",
		"about:blank",
		"ftp://example.com/file.txt",
	}
	for _, raw := range blockedURLs {
		_, err := d.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(raw),
		})
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("Download(%q) err = %v, want errors.Is(_, anansi.ErrBlockedAddress)", raw, err)
		}
	}
	if got := factory.launchCount.Load(); got != 0 {
		t.Fatalf("launchCount = %d, want 0 (blocked schemes must fail before launching browser)", got)
	}

	// Hostless HTTP(S) opaque/empty-host URLs must also fail.
	for _, bad := range []string{"http://", "https://", "http:relative/path", "https:///no-host"} {
		if _, err := anansi.ValidateHTTPURL(bad); err == nil {
			t.Fatalf("anansi.ValidateHTTPURL(%q) = nil, want error", bad)
		}
	}

	// Defense-in-depth Layer (a): Default FallbackDownloader([primary, rod, tertiary])
	// stops non-HTTP(S) schemes at primary before ever reaching rod or tertiary.
	var rodCalls atomic.Int32
	var tertiaryCalls atomic.Int32
	primaryErr := errors.New(`unsupported protocol scheme "file"`)
	primary := stubDownloader(func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
		return nil, primaryErr
	})
	rodSpy := stubDownloader(func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		rodCalls.Add(1)
		return d.Download(ctx, attempt)
	})
	tertiary := stubDownloader(func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
		tertiaryCalls.Add(1)
		return &anansi.Response{StatusCode: http.StatusOK}, nil
	})
	fbDefault, err := anansi.NewFallbackDownloader([]anansi.Downloader{primary, rodSpy, tertiary})
	if err != nil {
		t.Fatalf("NewFallbackDownloader(default): %v", err)
	}
	_, err = fbDefault.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("file:///etc/passwd"),
	})
	if !errors.Is(err, primaryErr) {
		t.Fatalf("default FallbackDownloader(file://) err = %v, want %v", err, primaryErr)
	}
	if rodCalls.Load() != 0 {
		t.Fatalf("default FallbackDownloader escalated file:// to rod (%d calls)", rodCalls.Load())
	}
	if tertiaryCalls.Load() != 0 {
		t.Fatalf("default FallbackDownloader escalated file:// to tertiary (%d calls)", tertiaryCalls.Load())
	}
	if got := factory.launchCount.Load(); got != 0 {
		t.Fatalf("launchCount after default fallback = %d, want 0", got)
	}

	// Defense-in-depth Layer (b): With a permissive fallback predicate, primary
	// escalates to rod; rod independently blocks file:// with ErrBlockedAddress
	// without launching Chromium and without escalating to tertiary.
	fbPermissive, err := anansi.NewFallbackDownloader(
		[]anansi.Downloader{primary, rodSpy, tertiary},
		anansi.WithFallbackWhen(func(_ *anansi.Request, _ *anansi.Response, err error) bool {
			return err != nil && !errors.Is(err, anansi.ErrBlockedAddress)
		}),
	)
	if err != nil {
		t.Fatalf("NewFallbackDownloader(permissive): %v", err)
	}
	_, err = fbPermissive.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("file:///etc/passwd"),
	})
	if !errors.Is(err, anansi.ErrBlockedAddress) {
		t.Fatalf("permissive FallbackDownloader(file://) err = %v, want ErrBlockedAddress", err)
	}
	if rodCalls.Load() != 1 {
		t.Fatalf("rodCalls = %d, want 1 (primary should escalate to rod under permissive predicate)", rodCalls.Load())
	}
	if got := factory.launchCount.Load(); got != 0 {
		t.Fatalf("launchCount after permissive fallback = %d, want 0", got)
	}
	if tertiaryCalls.Load() != 0 {
		t.Fatalf("tertiary downloader was invoked %d times after ErrBlockedAddress", tertiaryCalls.Load())
	}
}

func TestSSRFGuardInitialURLAndValidateAllowedURL(t *testing.T) {
	factory := &fakeFactory{}
	d := NewRenderDownloader(
		withBrowserFactory(factory),
		WithBlockPrivateIPs(true),
	)
	defer d.Close()

	blocked := []string{
		"http://127.0.0.1:8080/secret",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.1/internal",
		"http://[::1]:8080/",
		"http://[::ffff:127.0.0.1]/",
	}
	for _, u := range blocked {
		_, err := d.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(u),
		})
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("Download(%q) with BlockPrivateIPs err = %v, want ErrBlockedAddress", u, err)
		}
	}
	if factory.launchCount.Load() != 0 {
		t.Fatalf("launchCount = %d, want 0", factory.launchCount.Load())
	}

	// Custom SafeDialer with blocked private host suffixes blocks .internal before DNS.
	sd := anansi.NewSafeDialer(anansi.WithBlockPrivateHostSuffixes(true))
	dCustom := NewRenderDownloader(
		withBrowserFactory(factory),
		WithSafeDialer(sd),
	)
	defer dCustom.Close()

	_, err := dCustom.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://admin.internal/dashboard"),
	})
	if !errors.Is(err, anansi.ErrBlockedAddress) {
		t.Fatalf("Download(.internal) err = %v, want ErrBlockedAddress", err)
	}

	// checkFetchRequestURL allows public IPs and rejects non-HTTP(S) schemes / private IPs.
	if err := checkFetchRequestURL(context.Background(), "https://93.184.216.34/page", sd, nil); err != nil {
		t.Fatalf("checkFetchRequestURL public IP unexpected error: %v", err)
	}
	for _, bad := range []string{
		"",
		"file:///etc/passwd",
		"data:text/html,hi",
		"chrome://version",
		"http://",
		"http://169.254.169.254/",
		"https://db.internal/",
	} {
		if err := checkFetchRequestURL(context.Background(), bad, sd, nil); !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("checkFetchRequestURL(%q) = %v, want ErrBlockedAddress", bad, err)
		}
	}

	// Without SSRF guard, --dns-prefetch-disable is omitted; with SafeDialer it is added.
	cfgNoGuard := DefaultConfig()
	cfgNoGuard.normalize()
	if strings.Contains(strings.Join(buildChromiumArgs(cfgNoGuard, "/tmp/p"), " "), "--dns-prefetch-disable") {
		t.Fatalf("did not expect --dns-prefetch-disable when SSRF guard is off")
	}
	cfgSafe := DefaultConfig()
	cfgSafe.SafeDialer = sd
	cfgSafe.normalize()
	if !strings.Contains(strings.Join(buildChromiumArgs(cfgSafe, "/tmp/p"), " "), "--dns-prefetch-disable") {
		t.Fatalf("expected --dns-prefetch-disable when SafeDialer is set")
	}
}

// flakyAliveDriver returns Alive()==true for the first flipAfter calls, then
// returns false to deterministically reproduce an idle browser crash occurring
// between pruneDeadLocked and selectBestLocked in browserPool.Acquire.
type flakyAliveDriver struct {
	*fakeDriver
	aliveCalls atomic.Int32
	flipAfter  int32
}

func (d *flakyAliveDriver) Alive() bool {
	if d.aliveCalls.Add(1) > d.flipAfter {
		d.alive.Store(false)
		return false
	}
	return d.fakeDriver.Alive()
}

func TestPoolAcquireNoDeadlockWhenIdleBrowserDiesBetweenPruneAndSelect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var flaky *flakyAliveDriver
		factory := &fakeFactory{
			launchFn: func(_ context.Context, id int) (browserDriver, error) {
				fd := newFakeDriver(id, nil)
				if id == 1 {
					// Alive() call timeline for browser #1:
					// 1: Download #1 NewIncognitoSession/Release check (Release calls Alive())
					// 2: Download #2 Acquire -> pruneDeadLocked check (returns true!)
					// 3: Download #2 Acquire -> selectBestLocked check (flips to false!)
					flaky = &flakyAliveDriver{
						fakeDriver: fd,
						flipAfter:  2,
					}
					return flaky, nil
				}
				return fd, nil
			},
		}

		d := NewRenderDownloader(
			withBrowserFactory(factory),
			WithPoolSize(2),
			WithMaxBrowsers(1),
		)
		defer d.Close()

		// Download #1 launches browser #1 and returns it idle to the pool.
		if _, err := d.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/1"),
		}); err != nil {
			t.Fatalf("Download #1 failed: %v", err)
		}

		// Download #2 triggers the exact race: browser #1 dies between
		// pruneDeadLocked and selectBestLocked. Must NOT deadlock!
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, err := d.Download(ctx, &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/2"),
		}); err != nil {
			t.Fatalf("Download #2 deadlocked or failed: %v", err)
		}

		if got := factory.launchCount.Load(); got != 2 {
			t.Fatalf("launchCount = %d, want 2 (replacement browser launched)", got)
		}
		if flaky.closeCalls.Load() != 1 {
			t.Fatalf("dead browser closeCalls = %d, want 1", flaky.closeCalls.Load())
		}
	})
}

func TestPrepareRequestHeadersStripsIdentityFetchMetadata(t *testing.T) {
	for _, cat := range []anansi.BrowserCategory{
		anansi.CategoryChrome,
		anansi.CategoryFirefox,
		anansi.CategorySafari,
		anansi.CategoryEdge,
	} {
		t.Run(string(cat), func(t *testing.T) {
			var captured sessionOptions
			factory := &fakeFactory{
				launchFn: func(_ context.Context, id int) (browserDriver, error) {
					return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
						captured = opts
						return &fakeSession{opts: opts}, nil
					}), nil
				},
			}
			d := NewRenderDownloader(withBrowserFactory(factory))
			defer d.Close()

			mw := anansi.RandomUAMiddleware(cat)
			dl := mw(d.Download)

			req := anansi.NewRequest(
				"https://example.com/app",
				anansi.WithHeader("X-Custom-Trace", "trace-42"),
			)
			_, err := dl(context.Background(), &anansi.Attempt{Request: req})
			if err != nil {
				t.Fatalf("Download failed: %v", err)
			}

			isChromium := cat == anansi.CategoryChrome || cat == anansi.CategoryEdge
			if isChromium {
				if captured.UserAgent == "" {
					t.Fatalf("expected non-empty UserAgent from Chromium %s profile", cat)
				}
				if captured.AcceptLanguage == "" {
					t.Fatalf("expected non-empty AcceptLanguage from Chromium %s profile", cat)
				}
				if captured.UserAgentOverride == nil || captured.UserAgentOverride.UserAgentMetadata == nil {
					t.Fatalf("expected coherent UserAgentOverride metadata for %s profile", cat)
				}
			} else {
				if captured.UserAgent != "" {
					t.Fatalf("expected non-Chromium %s profile UA to be ignored, got %q", cat, captured.UserAgent)
				}
				if captured.UserAgentOverride != nil {
					t.Fatalf("expected nil UserAgentOverride for non-Chromium %s profile, got %+v", cat, captured.UserAgentOverride)
				}
			}
			if captured.ExtraHeaders["X-Custom-Trace"] != "trace-42" {
				t.Fatalf("expected custom header preserved, got %+v", captured.ExtraHeaders)
			}
			for k := range captured.ExtraHeaders {
				lower := strings.ToLower(k)
				if strings.HasPrefix(lower, "sec-fetch-") ||
					lower == "sec-ch-ua" ||
					strings.HasPrefix(lower, "sec-ch-ua-") ||
					lower == "upgrade-insecure-requests" ||
					lower == "accept-encoding" ||
					lower == "accept-language" ||
					lower == "accept" ||
					lower == "priority" {
					t.Fatalf("navigation/forbidden header %q leaked into ExtraHeaders: %+v", k, captured.ExtraHeaders)
				}
			}
		})
	}

	// Profile fallback UA & Accept-Language when req.Headers omits them.
	prof := anansi.BuiltinProfiles(anansi.CategoryChrome)[0]
	ua, lang, extra, _ := prepareRequestHeaders("FallbackUA/1.0", nil, http.Header{
		"Accept": {"application/json"},
	}, &prof)
	if ua != prof.UA {
		t.Fatalf("ua = %q, want profile UA %q", ua, prof.UA)
	}
	if lang != prof.Headers["Accept-Language"] {
		t.Fatalf("lang = %q, want %q", lang, prof.Headers["Accept-Language"])
	}
	// Explicit non-profile Accept header should be preserved.
	if extra["Accept"] != "application/json" {
		t.Fatalf("explicit Accept header lost: %+v", extra)
	}
}

func TestResolveProxyConfigSocksNormalizationAndAuthRejection(t *testing.T) {
	// socks5h normalizes to socks5 for Chromium compatibility.
	pc, err := resolveProxyConfig(&anansi.ProxyEndpoint{
		ID:  "socks-1",
		URL: "socks5h://proxy.example.com:1080",
	}, "", "")
	if err != nil {
		t.Fatalf("socks5h unexpected error: %v", err)
	}
	if pc.Server != "socks5://proxy.example.com:1080" {
		t.Fatalf("Server = %q, want socks5://proxy.example.com:1080", pc.Server)
	}
	if pc.EgressIP != "socks-1" {
		t.Fatalf("EgressIP = %q, want socks-1", pc.EgressIP)
	}

	// Authenticated SOCKS proxies must be rejected cleanly up front.
	for _, bad := range []string{
		"socks5://user:pass@proxy.example.com:1080",
		"socks5h://user:pass@proxy.example.com:1080",
		"socks4://user:pass@proxy.example.com:1080",
		"socks5://user@proxy.example.com:1080",
	} {
		if _, err := resolveProxyConfig(&anansi.ProxyEndpoint{URL: bad}, "", ""); err == nil {
			t.Fatalf("expected error for unsupported authenticated SOCKS proxy %q", bad)
		}
	}
}

func TestEnforceBodyLimitTruncatesValidUTF8AndEarlyRejectURL(t *testing.T) {
	sample := "<!doctype html><html><body>中文测试🚀结尾</body></html>"
	for limit := int64(1); limit <= int64(len(sample)); limit++ {
		got, err := enforceBodyLimit(sample, limit, true, "https://example.com/")
		if err != nil {
			t.Fatalf("limit=%d unexpected error: %v", limit, err)
		}
		if int64(len(got)) > limit {
			t.Fatalf("limit=%d len(got)=%d exceeds limit", limit, len(got))
		}
		if !utf8.Valid(got) {
			t.Fatalf("limit=%d produced invalid UTF-8: %x", limit, got)
		}
	}

	// Verify early BodyTooLargeError returned by sess.HTML gets finalURL populated.
	factory := &fakeFactory{
		launchFn: func(_ context.Context, id int) (browserDriver, error) {
			return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
				return &fakeSession{
					opts: opts,
					navFn: func(_ context.Context, targetURL string, _ WaitUntil) (navigationResult, error) {
						return navigationResult{FinalURL: targetURL + "/final", StatusCode: http.StatusOK}, nil
					},
					htmlFn: func(_ context.Context, maxBytes int64, truncate bool) (string, error) {
						if maxBytes != 128 || truncate {
							t.Errorf("HTML got (maxBytes=%d, truncate=%v), want (128, false)", maxBytes, truncate)
						}
						return "", &anansi.BodyTooLargeError{Limit: maxBytes}
					},
				}, nil
			}), nil
		},
	}
	d := NewRenderDownloader(withBrowserFactory(factory), WithMaxBodyBytes(128))
	defer d.Close()

	_, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/huge"),
	})
	var btl *anansi.BodyTooLargeError
	if !errors.As(err, &btl) || btl.Limit != 128 || btl.URL != "https://example.com/huge/final" {
		t.Fatalf("err = %#v, want *BodyTooLargeError{Limit:128, URL:https://example.com/huge/final}", err)
	}
}

func TestDevToolsScannerStartupCapAndConcurrentFastDiscard(t *testing.T) {
	sc := newDevToolsScanner()

	// Blast 256 KiB of newline-free noise before DevTools ready; buffer must stay <= 64 KiB.
	noise := []byte(strings.Repeat("X", 80<<10))
	for range 4 {
		if _, err := sc.Write(noise); err != nil {
			t.Fatalf("Write noise: %v", err)
		}
		sc.mu.Lock()
		bufLen := sc.buf.Len()
		sc.mu.Unlock()
		if bufLen > devToolsMaxStartupBufLen {
			t.Fatalf("startup buf len = %d, exceeds cap %d", bufLen, devToolsMaxStartupBufLen)
		}
	}

	// DevTools URL split across chunks still matches cleanly.
	_, _ = sc.Write([]byte("\nDevTools listening on "))
	_, _ = sc.Write([]byte("ws://127.0.0.1:9222/devtools/browser/test-id\n"))

	select {
	case got := <-sc.wsCh:
		if got != "ws://127.0.0.1:9222/devtools/browser/test-id" {
			t.Fatalf("wsURL = %q", got)
		}
	default:
		t.Fatalf("expected wsURL on wsCh")
	}
	if !sc.found.Load() {
		t.Fatalf("expected sc.found == true")
	}

	// Concurrent post-ready writes under -race discard immediately without buffering.
	var wg sync.WaitGroup
	payload := []byte(strings.Repeat("console log output\n", 512))
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				n, err := sc.Write(payload)
				if err != nil || n != len(payload) {
					t.Errorf("post-ready Write = (%d, %v)", n, err)
				}
			}
		}()
	}
	wg.Wait()

	sc.mu.Lock()
	afterLen := sc.buf.Len()
	sc.mu.Unlock()
	if afterLen != 0 {
		t.Fatalf("post-ready buf len = %d, want 0", afterLen)
	}
}
