package rod

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestSSOTWave10D_AccountAndCSRFHeaderSameOriginIsolation(t *testing.T) {
	var (
		mu       sync.Mutex
		captured sessionOptions
	)
	factory := &fakeFactory{
		launchFn: func(_ context.Context, id int) (browserDriver, error) {
			return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
				mu.Lock()
				captured = opts
				mu.Unlock()
				return &fakeSession{
					opts: opts,
					navFn: func(_ context.Context, targetURL string, _ WaitUntil) (navigationResult, error) {
						return navigationResult{FinalURL: targetURL, StatusCode: http.StatusOK}, nil
					},
					htmlFn: func(_ context.Context, _ int64, _ bool) (string, error) {
						return "<html>ok</html>", nil
					},
				}, nil
			}), nil
		},
	}

	d := NewRenderDownloader(withBrowserFactory(factory))
	defer d.Close()

	req := anansi.NewRequest("https://app.example.com/dashboard",
		anansi.WithHeader("X-Tenant-Billing-Pin", "pin-999"),
		anansi.WithHeader("X-Csrf-Token", "csrf-abc"),
		anansi.WithHeader("X-Xsrf-Token", "xsrf-def"),
		anansi.WithHeader("X-Credentials", "cred-ghi"),
		anansi.WithHeader("X-Session-Id", "sess-jkl"),
		anansi.WithHeader("X-Trace-Id", "trace-safe"),
	)
	_ = req.SetMeta(anansi.NewMetaKey[[]string]("_anansi_account_header_keys"), []string{"X-Tenant-Billing-Pin"})

	if _, err := d.Download(context.Background(), &anansi.Attempt{Request: req}); err != nil {
		t.Fatalf("Download failed: %v", err)
	}

	mu.Lock()
	opts := captured
	mu.Unlock()

	// Sensitive headers (including opaque Account.Headers key and CSRF/Credentials/Session headers)
	// MUST NOT be installed page-wide via Network.setExtraHTTPHeaders.
	for _, sensitive := range []string{
		"X-Tenant-Billing-Pin",
		"X-Csrf-Token",
		"X-Xsrf-Token",
		"X-Credentials",
		"X-Session-Id",
	} {
		if _, leaked := opts.ExtraHeaders[sensitive]; leaked {
			t.Fatalf("sensitive header %q leaked into page-wide ExtraHeaders: %+v", sensitive, opts.ExtraHeaders)
		}
		if opts.SameOriginHeaders[sensitive] == "" {
			t.Fatalf("sensitive header %q missing from SameOriginHeaders: %+v", sensitive, opts.SameOriginHeaders)
		}
	}

	if opts.ExtraHeaders["X-Trace-Id"] != "trace-safe" {
		t.Fatalf("benign header X-Trace-Id missing from page-wide ExtraHeaders: %+v", opts.ExtraHeaders)
	}
	if _, present := opts.SameOriginHeaders["X-Trace-Id"]; present {
		t.Fatalf("benign header X-Trace-Id unexpectedly placed in SameOriginHeaders: %+v", opts.SameOriginHeaders)
	}
}

func TestSSOTWave10D_RedactedProxyErrors(t *testing.T) {
	badProxies := []string{
		"http://alice:s3cr3tPass@bad host:8080",
		"http://alice:p@ssword123@",
		"ftp://bob:topSecret99@proxy.example.com:21",
	}
	for _, raw := range badProxies {
		_, err := resolveProxyConfig(&anansi.ProxyEndpoint{URL: raw}, "", "")
		if err == nil {
			t.Fatalf("resolveProxyConfig(%q) = nil, want error", raw)
		}
		msg := err.Error()
		for _, secret := range []string{"alice", "s3cr3tPass", "p@ssword123", "bob", "topSecret99"} {
			if strings.Contains(msg, secret) {
				t.Fatalf("resolveProxyConfig(%q) leaked secret %q in error: %s", raw, secret, msg)
			}
		}
	}

	// Credentialed ProxyEndpoint.ID must be redacted in EgressIP.
	pc, err := resolveProxyConfig(&anansi.ProxyEndpoint{
		ID:  "http://user:myPass@proxy.example.com:8080",
		URL: "http://user:myPass@proxy.example.com:8080",
	}, "", "")
	if err != nil {
		t.Fatalf("resolveProxyConfig valid failed: %v", err)
	}
	if strings.Contains(pc.EgressIP, "myPass") || strings.Contains(pc.EgressIP, "user:") {
		t.Fatalf("EgressIP leaked credentials: %q", pc.EgressIP)
	}
}

func TestSSOTWave10D_AllowedHostsAndClosedSentinel(t *testing.T) {
	factory := &fakeFactory{
		launchFn: func(_ context.Context, id int) (browserDriver, error) {
			return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
				return &fakeSession{
					opts: opts,
					navFn: func(_ context.Context, targetURL string, _ WaitUntil) (navigationResult, error) {
						return navigationResult{FinalURL: targetURL, StatusCode: http.StatusOK}, nil
					},
					htmlFn: func(_ context.Context, _ int64, _ bool) (string, error) {
						return "<html>allowed</html>", nil
					},
				}, nil
			}), nil
		},
	}

	d := NewRenderDownloader(
		withBrowserFactory(factory),
		WithAllowedHosts("allowed.example", "*.trusted.example"),
	)

	// Disallowed initial URL fails with ErrHostNotAllowed before launching Chromium.
	_, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://evil.example/page"),
	})
	if !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("disallowed initial URL err = %v, want ErrHostNotAllowed", err)
	}
	if factory.launchCount.Load() != 0 {
		t.Fatalf("launchCount = %d, want 0 for disallowed host", factory.launchCount.Load())
	}

	// Allowed wildcard host succeeds.
	resp, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://sub.trusted.example/page"),
	})
	if err != nil {
		t.Fatalf("allowed wildcard host failed: %v", err)
	}
	if string(resp.Body) != "<html>allowed</html>" {
		t.Fatalf("body = %q, want <html>allowed</html>", resp.Body)
	}

	// Main-frame Fetch.requestPaused URL check enforces AllowedHosts.
	if err := checkFetchRequestURL(context.Background(), "https://evil.example/redirect", nil, []string{"allowed.example", "*.trusted.example"}); !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("checkFetchRequestURL(evil.example) = %v, want ErrHostNotAllowed", err)
	}
	if err := checkFetchRequestURL(context.Background(), "https://allowed.example/ok", nil, []string{"allowed.example", "*.trusted.example"}); err != nil {
		t.Fatalf("checkFetchRequestURL(allowed.example) = %v, want nil", err)
	}

	// Closed RenderDownloader returns error matching BOTH anansi.ErrDownloaderClosed and rod.ErrClosed.
	if err := d.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	_, err = d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://allowed.example/after-close"),
	})
	if !errors.Is(err, anansi.ErrDownloaderClosed) || !errors.Is(err, ErrClosed) {
		t.Fatalf("closed Download err = %v, want anansi.ErrDownloaderClosed / rod.ErrClosed", err)
	}
}
