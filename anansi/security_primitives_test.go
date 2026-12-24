package anansi_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestRedactURL(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", ""},
		{"whitespace", "   ", ""},
		{"no creds", "https://example.com/path?email=a@b.com", "https://example.com/path?email=a@b.com"},
		{"standard user pass", "http://alice:s3cr3t@proxy.example.com:8080/path", "http://REDACTED:REDACTED@proxy.example.com:8080/path"},
		{"standard user only", "https://alice@example.com/v1", "https://REDACTED:REDACTED@example.com/v1"},
		{"schemeless host port", "alice:s3cr3t@proxy.example.com:8080", "REDACTED:REDACTED@proxy.example.com:8080"},
		{"schemeless with path", "alice:s3cr3t@proxy.example.com:8080/foo?x=1", "REDACTED:REDACTED@proxy.example.com:8080/foo?x=1"},
		{"malformed port with creds", "http://alice:s3cr3t@proxy.example.com:badport/path", "http://REDACTED:REDACTED@proxy.example.com:badport/path"},
		{"password containing at", "http://alice:p@ss@proxy.example.com:8080/path", "http://REDACTED:REDACTED@proxy.example.com:8080/path"},
		{"schemeless no creds with at in path", "example.com/u/a@b", "example.com/u/a@b"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := anansi.RedactURL(tc.in)
			if got != tc.want {
				t.Fatalf("RedactURL(%q) = %q, want %q", tc.in, got, tc.want)
			}
			if strings.Contains(got, "s3cr3t") || strings.Contains(got, "p@ss") {
				t.Fatalf("RedactURL(%q) leaked secret in %q", tc.in, got)
			}
		})
	}
}

func TestSameOrigin(t *testing.T) {
	mustURL := func(raw string) *url.URL {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("parse %q: %v", raw, err)
		}
		return u
	}

	cases := []struct {
		name string
		a, b *url.URL
		want bool
	}{
		{"nil a", nil, mustURL("https://example.com"), false},
		{"nil b", mustURL("https://example.com"), nil, false},
		{"relative", mustURL("/a"), mustURL("/b"), false},
		{"exact match", mustURL("https://example.com/a"), mustURL("https://example.com/b"), true},
		{"case and trailing dot", mustURL("HTTPS://Example.COM./a"), mustURL("https://example.com/b"), true},
		{"default https 443", mustURL("https://example.com/a"), mustURL("https://example.com:443/b"), true},
		{"default http 80", mustURL("http://example.com:80/a"), mustURL("http://example.com/b"), true},
		{"default wss 443", mustURL("wss://example.com:443/s"), mustURL("wss://example.com/s"), true},
		{"scheme mismatch", mustURL("https://example.com/a"), mustURL("http://example.com/a"), false},
		{"port mismatch", mustURL("https://example.com:8443/a"), mustURL("https://example.com/a"), false},
		{"host mismatch", mustURL("https://a.example.com/a"), mustURL("https://b.example.com/a"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := anansi.SameOrigin(tc.a, tc.b); got != tc.want {
				t.Fatalf("SameOrigin(%v, %v) = %v, want %v", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

func TestSensitiveAuthHeadersAndStripping(t *testing.T) {
	sensitive := []string{
		"Authorization", "Proxy-Authorization", "Cookie", "Cookie2",
		"Www-Authenticate", "Proxy-Authenticate",
		"X-API-Key", "X-Auth-Token", "X-CSRF-Token", "X-Session-ID",
		"X-Custom-Secret", "X-Vendor-Credential", "X-App-Session",
	}
	for _, h := range sensitive {
		if !anansi.IsSensitiveAuthHeader(h) {
			t.Errorf("IsSensitiveAuthHeader(%q) = false, want true", h)
		}
	}
	benign := []string{"Accept", "User-Agent", "Content-Type", "X-Request-ID", "Referer", ""}
	for _, h := range benign {
		if anansi.IsSensitiveAuthHeader(h) {
			t.Errorf("IsSensitiveAuthHeader(%q) = true, want false", h)
		}
	}

	hdr := http.Header{
		"Authorization": []string{"Bearer tok"},
		"Cookie":        []string{"sid=1"},
		"X-Api-Key":     []string{"k1"},
		"X-Session-Id":  []string{"s1"},
		"x-tenant-sig":  []string{"non-canonical"},
		"Accept":        []string{"application/json"},
		"User-Agent":    []string{"anansi-test"},
	}
	anansi.StripSensitiveRedirectHeaders(hdr, []string{"X-Tenant-Sig"})

	for _, gone := range []string{"Authorization", "Cookie", "X-Api-Key", "X-Session-Id", "x-tenant-sig"} {
		if _, ok := hdr[gone]; ok {
			t.Fatalf("expected header %q to be stripped", gone)
		}
	}
	if hdr.Get("Accept") != "application/json" || hdr.Get("User-Agent") != "anansi-test" {
		t.Fatalf("non-sensitive headers unexpectedly mutated: %v", hdr)
	}
}

func TestCheckContentType(t *testing.T) {
	if err := anansi.CheckContentType("text/html; charset=utf-8", nil, nil); err != nil {
		t.Fatalf("empty rules err = %v", err)
	}
	if err := anansi.CheckContentType("application/json; charset=utf-8", []string{"text/", "application/json"}, nil); err != nil {
		t.Fatalf("allowed json err = %v", err)
	}
	// Blocklist takes precedence over allowlist.
	err := anansi.CheckContentType("application/pdf; version=1.7", []string{"application/"}, []string{"application/pdf"})
	var ctErr *anansi.DisallowedContentTypeError
	if !errors.Is(err, anansi.ErrDisallowedContentType) || !errors.As(err, &ctErr) {
		t.Fatalf("blocked pdf err = %v, want *DisallowedContentTypeError wrapping ErrDisallowedContentType", err)
	}
	if err := anansi.CheckContentType("image/png", []string{"text/html"}, nil); !errors.Is(err, anansi.ErrDisallowedContentType) {
		t.Fatalf("disallowed png err = %v, want ErrDisallowedContentType", err)
	}
}

func TestCheckAllowedHost(t *testing.T) {
	// Empty host is always rejected.
	if err := anansi.CheckAllowedHost("", nil); !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("empty host err = %v, want ErrHostNotAllowed", err)
	}
	if err := anansi.CheckAllowedHost("example.com", nil); err != nil {
		t.Fatalf("empty allowlist err = %v", err)
	}

	allowed := []string{"Example.COM.", "*.sub.example.org", "[::1]"}
	for _, okHost := range []string{
		"example.com",
		"EXAMPLE.COM.",
		"example.com:8443",
		"a.sub.example.org",
		"deep.a.sub.example.org.",
		"::1",
		"[::1]:8080",
	} {
		if err := anansi.CheckAllowedHost(okHost, allowed); err != nil {
			t.Errorf("CheckAllowedHost(%q) = %v, want nil", okHost, err)
		}
	}
	for _, badHost := range []string{
		"",
		"   ",
		"other.example.com",
		"sub.example.org", // bare root must not match *.sub.example.org
		"notsub.example.org",
		"evil.com",
	} {
		if err := anansi.CheckAllowedHost(badHost, allowed); !errors.Is(err, anansi.ErrHostNotAllowed) {
			t.Errorf("CheckAllowedHost(%q) = %v, want ErrHostNotAllowed", badHost, err)
		}
	}
}

type fnDownloader func(context.Context, *anansi.Attempt) (*anansi.Response, error)

func (f fnDownloader) Download(ctx context.Context, a *anansi.Attempt) (*anansi.Response, error) {
	return f(ctx, a)
}

func (fnDownloader) Close() error { return nil }

func TestHTTPAllowedHostsInitialRedirectFallbackAndMiddleware(t *testing.T) {
	var evilHits atomic.Int32
	evilSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		evilHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer evilSrv.Close()

	// Use IPv6 loopback vs IPv4 loopback or localhost vs 127.0.0.1 so hosts differ.
	goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect-evil" {
			u, _ := url.Parse(evilSrv.URL)
			http.Redirect(w, r, "http://localhost:"+u.Port()+"/steal", http.StatusFound)
			return
		}
		if r.URL.Path == "/redirect-good" {
			http.Redirect(w, r, "/ok", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer goodSrv.Close()

	ctx := context.Background()
	dl := anansi.NewHTTPDownloader(anansi.WithHTTPAllowedHosts("127.0.0.1"))
	defer dl.Close()

	// 1. Allowed initial URL and same-host redirect succeed.
	resp, err := dl.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(goodSrv.URL + "/redirect-good")})
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("allowed download = (%v, %v), want 200", resp, err)
	}

	// 2. Disallowed initial URL rejected with ErrHostNotAllowed.
	u, _ := url.Parse(goodSrv.URL)
	_, err = dl.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest("http://localhost:" + u.Port() + "/ok")})
	if !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("disallowed initial host err = %v, want ErrHostNotAllowed", err)
	}

	// 3. Disallowed 3xx redirect rejected with ErrHostNotAllowed before hitting evil host.
	_, err = dl.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(goodSrv.URL + "/redirect-evil")})
	if !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("disallowed redirect err = %v, want ErrHostNotAllowed", err)
	}
	if evilHits.Load() != 0 {
		t.Fatalf("evil server received %d hits, want 0", evilHits.Load())
	}

	// 4. FallbackDownloader MUST NOT escalate ErrHostNotAllowed.
	var fallbackHits atomic.Int32
	secondary := fnDownloader(func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
		fallbackHits.Add(1)
		return &anansi.Response{StatusCode: 200}, nil
	})
	fb, err := anansi.NewFallbackDownloader([]anansi.Downloader{dl, secondary})
	if err != nil {
		t.Fatalf("NewFallbackDownloader: %v", err)
	}
	_, err = fb.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest("http://localhost:" + u.Port() + "/ok")})
	if !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("FallbackDownloader err = %v, want ErrHostNotAllowed", err)
	}
	if fallbackHits.Load() != 0 {
		t.Fatalf("FallbackDownloader escalated ErrHostNotAllowed to secondary (%d hits)", fallbackHits.Load())
	}

	// 5. AllowedHostsMiddleware works on Client and fails fast without retries.
	var nextHits atomic.Int32
	stubDL := fnDownloader(func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
		nextHits.Add(1)
		return &anansi.Response{StatusCode: 200}, nil
	})
	client, err := anansi.NewClient(
		anansi.WithClientDownloader(stubDL),
		anansi.WithClientMiddlewares(anansi.AllowedHostsMiddleware("*.allowed.example")),
		anansi.WithClientMaxRetries(3),
		anansi.WithClientRetryBackoff(0),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	if _, err := client.Get(ctx, "https://api.allowed.example/items"); err != nil {
		t.Fatalf("AllowedHostsMiddleware allowed err = %v", err)
	}
	if nextHits.Load() != 1 {
		t.Fatalf("nextHits = %d, want 1", nextHits.Load())
	}
	if _, err := client.Get(ctx, "https://blocked.example/items"); !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("AllowedHostsMiddleware blocked err = %v, want ErrHostNotAllowed", err)
	}
	if nextHits.Load() != 1 {
		t.Fatalf("AllowedHostsMiddleware retried or called downstream on blocked host: nextHits=%d", nextHits.Load())
	}
}

func TestIdentityMiddlewareModeTransportOnly(t *testing.T) {
	chCache := anansi.NewAcceptCHCache()
	chCache.Record("https://api.example.com", http.Header{
		"Accept-CH": []string{"Sec-CH-UA-Arch, Sec-CH-UA-Model"},
	})

	picker := anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome))
	mw := anansi.IdentityMiddleware(
		picker,
		anansi.WithAcceptCHCache(chCache),
		anansi.WithOverwriteHeaders(true),
	)

	var seenAttempt *anansi.Attempt
	fn := mw(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		seenAttempt = attempt
		return &anansi.Response{StatusCode: 200, URL: attempt.Request.URL}, nil
	})

	req := anansi.NewRequest("https://api.example.com/v1/signed",
		anansi.WithHeader("Authorization", "AWS4-HMAC-SHA256 sig"),
		anansi.WithHeader("X-Custom-Signed", "abc123"),
	)
	if err := req.SetMeta(anansi.RequestModeMetaKey, anansi.ModeTransportOnly); err != nil {
		t.Fatalf("SetMeta: %v", err)
	}

	if _, err := fn(context.Background(), &anansi.Attempt{Request: req}); err != nil {
		t.Fatalf("download err = %v", err)
	}

	if seenAttempt.Profile == nil {
		t.Fatal("expected attempt.Profile to be populated in ModeTransportOnly")
	}
	if req.Headers.Get("User-Agent") == "" {
		t.Fatal("expected minimal User-Agent to be stamped when absent")
	}
	if req.Headers.Get("Authorization") != "AWS4-HMAC-SHA256 sig" {
		t.Fatalf("Authorization modified: %q", req.Headers.Get("Authorization"))
	}
	if req.Headers.Get("X-Custom-Signed") != "abc123" {
		t.Fatalf("X-Custom-Signed modified: %q", req.Headers.Get("X-Custom-Signed"))
	}
	for _, forbidden := range []string{
		"Sec-Fetch-Dest", "Sec-Fetch-Mode", "Sec-Fetch-Site", "Sec-Fetch-User",
		"Sec-Ch-Ua", "Sec-Ch-Ua-Mobile", "Sec-Ch-Ua-Platform", "Sec-Ch-Ua-Arch",
		"Accept", "Upgrade-Insecure-Requests",
	} {
		if v := req.Headers.Get(forbidden); v != "" {
			t.Fatalf("ModeTransportOnly stamped forbidden browser header %s=%q", forbidden, v)
		}
	}

	// Caller-provided User-Agent must be preserved even when WithOverwriteHeaders(true).
	reqCustomUA := anansi.NewRequest("https://api.example.com/v2",
		anansi.WithHeader("User-Agent", "MySignedSDK/1.0"),
	)
	_ = reqCustomUA.SetMeta(anansi.RequestModeMetaKey, anansi.ModeTransportOnly)
	if _, err := fn(context.Background(), &anansi.Attempt{Request: reqCustomUA}); err != nil {
		t.Fatalf("custom UA download err = %v", err)
	}
	if got := reqCustomUA.Headers.Get("User-Agent"); got != "MySignedSDK/1.0" {
		t.Fatalf("caller User-Agent overwritten: got %q, want MySignedSDK/1.0", got)
	}
}

func TestResponseMaxJSONBytesAndHTTPStreamWiring(t *testing.T) {
	// 1. Direct Response SetMaxJSONBytes / MaxJSONBytes unit check.
	r := &anansi.Response{
		URL:        "https://api.example.com/data",
		BodyStream: io.NopCloser(strings.NewReader(`{"msg":"` + strings.Repeat("a", 128) + `"}`)),
	}
	if r.MaxJSONBytes() != 0 {
		t.Fatalf("default MaxJSONBytes = %d, want 0", r.MaxJSONBytes())
	}
	r.SetMaxJSONBytes(32)
	if r.MaxJSONBytes() != 32 {
		t.Fatalf("MaxJSONBytes = %d, want 32", r.MaxJSONBytes())
	}
	if _, err := r.JSON[map[string]string](); !errors.Is(err, anansi.ErrBodyTooLarge) {
		t.Fatalf("JSON over limit err = %v, want ErrBodyTooLarge", err)
	}
	_ = r.Close()

	// 2. HTTPDownloader wires SetMaxJSONBytes(MaxBodyBytes) in BodyStream mode.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":"` + strings.Repeat("x", 100) + `"}`))
	}))
	defer srv.Close()

	dl := anansi.NewHTTPDownloader(anansi.WithMaxBodyBytes(64))
	defer dl.Close()

	req := anansi.NewRequest(srv.URL, anansi.WithBodyMode(anansi.BodyStream))
	resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
	if err != nil {
		t.Fatalf("Download(BodyStream): %v", err)
	}
	defer resp.Close()

	if resp.MaxJSONBytes() != 64 {
		t.Fatalf("HTTPDownloader stream resp.MaxJSONBytes() = %d, want 64", resp.MaxJSONBytes())
	}
	if _, err := resp.JSON[map[string]string](); !errors.Is(err, anansi.ErrBodyTooLarge) {
		t.Fatalf("stream JSON over MaxBodyBytes err = %v, want ErrBodyTooLarge", err)
	}
}

func TestCheckResponseContentTypeAndHTTPBodylessStatuses(t *testing.T) {
	allowed := []string{"application/json"}

	// Direct CheckResponseContentType checks for RFC 9110 bodyless statuses.
	for _, code := range []int{http.StatusContinue, http.StatusEarlyHints, http.StatusNoContent, http.StatusNotModified} {
		if err := anansi.CheckResponseContentType(code, "", allowed, nil); err != nil {
			t.Fatalf("CheckResponseContentType(%d, empty) = %v, want nil", code, err)
		}
		if err := anansi.CheckResponseContentType(code, "   ", allowed, nil); err != nil {
			t.Fatalf("CheckResponseContentType(%d, whitespace) = %v, want nil", code, err)
		}
		// Present Content-Type on 204/304/1xx is still validated.
		if err := anansi.CheckResponseContentType(code, "image/png", allowed, nil); !errors.Is(err, anansi.ErrDisallowedContentType) {
			t.Fatalf("CheckResponseContentType(%d, image/png) = %v, want ErrDisallowedContentType", code, err)
		}
		if err := anansi.CheckResponseContentType(code, "application/json", nil, []string{"application/json"}); !errors.Is(err, anansi.ErrDisallowedContentType) {
			t.Fatalf("CheckResponseContentType(%d, blocked json) = %v, want ErrDisallowedContentType", code, err)
		}
	}
	if err := anansi.CheckResponseContentType(http.StatusOK, "", allowed, nil); !errors.Is(err, anansi.ErrDisallowedContentType) {
		t.Fatalf("CheckResponseContentType(200, empty) = %v, want ErrDisallowedContentType", err)
	}

	// End-to-end HTTPDownloader check with WithAllowedContentTypes("application/json").
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/204":
			w.WriteHeader(http.StatusNoContent)
		case "/304":
			w.WriteHeader(http.StatusNotModified)
		case "/200-empty-ct":
			// Suppress net/http automatic Content-Type sniffing.
			w.Header()["Content-Type"] = nil
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("raw"))
		case "/200-png":
			w.Header().Set("Content-Type", "image/png")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("pngdata"))
		case "/200-json":
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer srv.Close()

	dl := anansi.NewHTTPDownloader(anansi.WithAllowedContentTypes("application/json"))
	defer dl.Close()

	ctx := context.Background()
	for _, tc := range []struct {
		path       string
		wantStatus int
		wantErr    error
	}{
		{"/204", http.StatusNoContent, nil},
		{"/304", http.StatusNotModified, nil},
		{"/200-json", http.StatusOK, nil},
		{"/200-empty-ct", 0, anansi.ErrDisallowedContentType},
		{"/200-png", 0, anansi.ErrDisallowedContentType},
	} {
		resp, err := dl.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(srv.URL + tc.path)})
		if tc.wantErr != nil {
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Download(%s) err = %v, want %v", tc.path, err, tc.wantErr)
			}
			continue
		}
		if err != nil {
			t.Fatalf("Download(%s) unexpected err = %v", tc.path, err)
		}
		if resp.StatusCode != tc.wantStatus {
			t.Fatalf("Download(%s) status = %d, want %d", tc.path, resp.StatusCode, tc.wantStatus)
		}
	}
}

func TestAllowedHostsMiddlewareNonCanonicalAndMultiValueHostHeader(t *testing.T) {
	mw := anansi.AllowedHostsMiddleware("*.allowed.example")

	var downstreamHits atomic.Int32
	fn := mw(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		downstreamHits.Add(1)
		return &anansi.Response{StatusCode: 200, URL: attempt.Request.URL}, nil
	})

	ctx := context.Background()

	// 1. Non-canonical lowercase "host" header rejected.
	reqLower := anansi.NewRequest("https://api.allowed.example/items")
	reqLower.Headers = http.Header{"host": []string{"evil.internal"}}
	if _, err := fn(ctx, &anansi.Attempt{Request: reqLower}); !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("non-canonical host header err = %v, want ErrHostNotAllowed", err)
	}

	// 2. Mixed-case "HOST" header with port rejected.
	reqUpper := anansi.NewRequest("https://api.allowed.example/items")
	reqUpper.Headers = http.Header{"HOST": []string{"evil.internal:8080"}}
	if _, err := fn(ctx, &anansi.Attempt{Request: reqUpper}); !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("uppercase HOST header err = %v, want ErrHostNotAllowed", err)
	}

	// 3. Multi-value Host header where any value is disallowed rejected.
	reqMulti := anansi.NewRequest("https://api.allowed.example/items")
	reqMulti.Headers = http.Header{"Host": []string{"api.allowed.example", "evil.internal"}}
	if _, err := fn(ctx, &anansi.Attempt{Request: reqMulti}); !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("multi-value Host header err = %v, want ErrHostNotAllowed", err)
	}

	// 4. Multi-value non-canonical header with empty entry + disallowed value rejected.
	reqMultiLower := anansi.NewRequest("https://api.allowed.example/items")
	reqMultiLower.Headers = http.Header{"host": []string{"", "api.allowed.example", "evil.internal"}}
	if _, err := fn(ctx, &anansi.Attempt{Request: reqMultiLower}); !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("multi-value lowercase host header err = %v, want ErrHostNotAllowed", err)
	}

	if downstreamHits.Load() != 0 {
		t.Fatalf("downstream called %d times for rejected Host headers, want 0", downstreamHits.Load())
	}

	// 5. Multi-value non-canonical header where all non-empty values are allowed succeeds.
	reqMultiOK := anansi.NewRequest("https://api.allowed.example/items")
	reqMultiOK.Headers = http.Header{"host": []string{"api.allowed.example", "sub.allowed.example:443"}}
	if _, err := fn(ctx, &anansi.Attempt{Request: reqMultiOK}); err != nil {
		t.Fatalf("allowed multi-value host header err = %v, want nil", err)
	}
	if downstreamHits.Load() != 1 {
		t.Fatalf("downstreamHits = %d, want 1", downstreamHits.Load())
	}
}

func TestPolicyRejectionClassificationNoFallbackNoRetry(t *testing.T) {
	req := anansi.NewRequest("https://example.com/resource")
	policyErrs := []struct {
		name string
		err  error
	}{
		{"ErrDisallowedContentType", anansi.ErrDisallowedContentType},
		{"DisallowedContentTypeError", &anansi.DisallowedContentTypeError{ContentType: "image/png", URL: req.URL}},
		{"wrapped_ErrDisallowedContentType", fmt.Errorf("download: %w", anansi.ErrDisallowedContentType)},
		{"ErrHostNotAllowed", anansi.ErrHostNotAllowed},
		{"wrapped_ErrHostNotAllowed", fmt.Errorf("middleware: %w", anansi.ErrHostNotAllowed)},
		{"ErrBlockedAddress", anansi.ErrBlockedAddress},
		{"wrapped_ErrBlockedAddress", fmt.Errorf("dial: %w", anansi.ErrBlockedAddress)},
	}

	for _, tc := range policyErrs {
		t.Run(tc.name, func(t *testing.T) {
			if anansi.DefaultShouldFallback(req, nil, tc.err) {
				t.Fatalf("DefaultShouldFallback(%s) = true, want false", tc.name)
			}
			if anansi.IsRetryable(tc.err) {
				t.Fatalf("IsRetryable(%s) = true, want false", tc.name)
			}
			if !anansi.IsRetryable(anansi.Retry(tc.err, anansi.WithRetryAfter(time.Second))) {
				t.Fatalf("IsRetryable(Retry(%s)) = false, want true", tc.name)
			}
			if anansi.IsRetryable(anansi.Fatal(anansi.Retry(tc.err))) {
				t.Fatalf("IsRetryable(Fatal(Retry(%s))) = true, want false", tc.name)
			}

			// FallbackDownloader must not escalate policy rejection to secondary.
			var secondaryHits atomic.Int32
			primary := fnDownloader(func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
				return nil, tc.err
			})
			secondary := fnDownloader(func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
				secondaryHits.Add(1)
				return &anansi.Response{StatusCode: 200}, nil
			})
			fb, err := anansi.NewFallbackDownloader([]anansi.Downloader{primary, secondary})
			if err != nil {
				t.Fatalf("NewFallbackDownloader: %v", err)
			}
			if _, err := fb.Download(context.Background(), &anansi.Attempt{Request: req}); !errors.Is(err, tc.err) {
				t.Fatalf("FallbackDownloader err = %v, want %v", err, tc.err)
			}
			if secondaryHits.Load() != 0 {
				t.Fatalf("FallbackDownloader escalated %s to secondary (%d hits)", tc.name, secondaryHits.Load())
			}

			// Client must not retry policy rejections even with MaxRetries(3).
			var attempts atomic.Int32
			dl := fnDownloader(func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
				attempts.Add(1)
				return nil, tc.err
			})
			client, err := anansi.NewClient(
				anansi.WithClientDownloader(dl),
				anansi.WithClientMaxRetries(3),
				anansi.WithClientRetryBackoff(time.Millisecond),
			)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer client.Close()

			if _, err := client.Get(context.Background(), req.URL); !errors.Is(err, tc.err) {
				t.Fatalf("Client.Get err = %v, want %v", err, tc.err)
			}
			if attempts.Load() != 1 {
				t.Fatalf("Client retried %s: attempts = %d, want 1", tc.name, attempts.Load())
			}
		})
	}
}
