package tls

import (
	"context"
	cryptotls "crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestSSOTWave10D_DisallowedContentTypeParity(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/pdf":
			w.Header().Set("Content-Type", "application/pdf; charset=binary")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "%PDF-1.7")
		case "/no-content":
			w.WriteHeader(http.StatusNoContent)
		case "/html":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "<html>ok</html>")
		}
	}))
	defer srv.Close()

	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithAllowedContentTypes("text/html", "application/json"),
	)
	defer dl.Close()

	// Disallowed Content-Type must match BOTH anansi.ErrDisallowedContentType and tls.ErrDisallowedContentType
	// and unwrap to *anansi.DisallowedContentTypeError with URL populated.
	_, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/pdf"),
	})
	if err == nil {
		t.Fatal("expected error for application/pdf, got nil")
	}
	if !errors.Is(err, anansi.ErrDisallowedContentType) {
		t.Fatalf("err = %v, want errors.Is(_, anansi.ErrDisallowedContentType)", err)
	}
	if !errors.Is(err, ErrDisallowedContentType) {
		t.Fatalf("err = %v, want errors.Is(_, tls.ErrDisallowedContentType)", err)
	}
	var dctErr *anansi.DisallowedContentTypeError
	if !errors.As(err, &dctErr) {
		t.Fatalf("err = %T (%v), want *anansi.DisallowedContentTypeError", err, err)
	}
	if !strings.HasSuffix(dctErr.URL, "/pdf") {
		t.Fatalf("DisallowedContentTypeError.URL = %q, want suffix /pdf", dctErr.URL)
	}

	// Bodyless 204 without Content-Type must be permitted.
	resp, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/no-content"),
	})
	if err != nil {
		t.Fatalf("204 No Content unexpected err = %v", err)
	}
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", resp.StatusCode)
	}
}

func TestSSOTWave10D_HostOverrideSSRFAndAllowedHosts(t *testing.T) {
	srvAllowed := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			_, _ = io.WriteString(w, "allowed-ok")
		case "/redirect-bad":
			http.Redirect(w, r, "https://evil.example/steal", http.StatusFound)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srvAllowed.Close()
	srvURL, _ := url.Parse(srvAllowed.URL)

	dialToTestSrv := func(ctx context.Context, network, addr string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, srvURL.Host)
	}

	// 1. SafeDialer blocks Host: override targeting loopback / IMDS even via non-canonical map key casing.
	sd := anansi.NewSafeDialer(
		anansi.WithBaseDialer(dialToTestSrv),
	)
	dlSSRF := NewDownloader(
		WithInsecureSkipVerify(true),
		WithSafeDialer(sd),
	)
	defer dlSSRF.Close()

	for _, key := range []string{"Host", "host", "hOsT"} {
		req := anansi.NewRequest("https://93.184.216.34/ok")
		req.Headers = http.Header{key: []string{"169.254.169.254"}}
		_, err := dlSSRF.Download(context.Background(), &anansi.Attempt{Request: req})
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("Host key %q override err = %v, want ErrBlockedAddress", key, err)
		}
	}

	// 2. WithAllowedHosts guards initial URL, explicit Host override (case-insensitive), and 3xx redirects.
	dlAllow := NewDownloader(
		WithInsecureSkipVerify(true),
		WithDialContext(dialToTestSrv),
		WithAllowedHosts("allowed.example", "*.trusted.example"),
	)
	defer dlAllow.Close()

	// Allowed initial URL succeeds.
	resp, err := dlAllow.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://api.trusted.example/ok"),
	})
	if err != nil {
		t.Fatalf("allowed subdomain failed: %v", err)
	}
	if string(resp.Body) != "allowed-ok" {
		t.Fatalf("body = %q, want allowed-ok", resp.Body)
	}

	// Disallowed initial URL rejected with ErrHostNotAllowed.
	_, err = dlAllow.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://evil.example/ok"),
	})
	if !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("disallowed initial URL err = %v, want ErrHostNotAllowed", err)
	}

	// Disallowed Host header override (non-canonical key) rejected with ErrHostNotAllowed.
	reqBadHost := anansi.NewRequest("https://allowed.example/ok")
	reqBadHost.Headers = http.Header{"host": []string{"evil.example:443"}}
	_, err = dlAllow.Download(context.Background(), &anansi.Attempt{Request: reqBadHost})
	if !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("disallowed Host header err = %v, want ErrHostNotAllowed", err)
	}

	// Disallowed 3xx redirect target rejected with ErrHostNotAllowed.
	_, err = dlAllow.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://allowed.example/redirect-bad"),
	})
	if !errors.Is(err, anansi.ErrHostNotAllowed) {
		t.Fatalf("disallowed redirect err = %v, want ErrHostNotAllowed", err)
	}
}

func TestSSOTWave10D_RedactedProxyErrorsAndCredentialFreeProxyKey(t *testing.T) {
	badProxies := []string{
		"http://alice:s3cr3tPass@bad host:8080",
		"http://alice:p@ssword123@",
		"http://alice:superSecret@:badport",
	}
	for _, raw := range badProxies {
		_, _, _, _, err := resolveProxyKey(&anansi.ProxyEndpoint{URL: raw})
		if err == nil {
			t.Fatalf("resolveProxyKey(%q) = nil, want error", raw)
		}
		msg := err.Error()
		for _, secret := range []string{"alice", "s3cr3tPass", "p@ssword123", "superSecret"} {
			if strings.Contains(msg, secret) {
				t.Fatalf("resolveProxyKey(%q) leaked secret %q in error: %s", raw, secret, msg)
			}
		}
	}

	key1, _, _, _, err := resolveProxyKey(&anansi.ProxyEndpoint{URL: "http://alice:secret1@proxy.example:8080"})
	if err != nil {
		t.Fatalf("resolveProxyKey valid 1 failed: %v", err)
	}
	key2, _, _, _, err := resolveProxyKey(&anansi.ProxyEndpoint{URL: "http://alice:secret2@proxy.example:8080"})
	if err != nil {
		t.Fatalf("resolveProxyKey valid 2 failed: %v", err)
	}
	if strings.Contains(key1, "secret1") || strings.Contains(key1, "alice") {
		t.Fatalf("proxyKey leaked credentials: %q", key1)
	}
	if key1 == key2 {
		t.Fatalf("distinct proxy credentials collided on proxyKey %q", key1)
	}
}

func TestSSOTWave10D_CallSessionIDCookieJarIsolation(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/set":
			val := r.URL.Query().Get("v")
			http.SetCookie(w, &http.Cookie{Name: "sid", Value: val, Path: "/"})
			_, _ = io.WriteString(w, "set:"+val)
		case "/echo":
			c, err := r.Cookie("sid")
			if err != nil {
				_, _ = io.WriteString(w, "none")
				return
			}
			_, _ = io.WriteString(w, c.Value)
		}
	}))
	defer srv.Close()

	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithCookies(true),
	)
	defer dl.Close()

	mkReq := func(path, sessionID string) *anansi.Request {
		req := anansi.NewRequest(srv.URL + path)
		_ = req.SetMeta(anansi.AccountIDMetaKey, "shared-acct")
		if sessionID != "" {
			_ = req.SetMeta(anansi.SessionIDMetaKey, sessionID)
		}
		return req
	}

	if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: mkReq("/set?v=alpha", "sess-A")}); err != nil {
		t.Fatalf("set sess-A: %v", err)
	}
	if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: mkReq("/set?v=beta", "sess-B")}); err != nil {
		t.Fatalf("set sess-B: %v", err)
	}

	respA, err := dl.Download(context.Background(), &anansi.Attempt{Request: mkReq("/echo", "sess-A")})
	if err != nil {
		t.Fatalf("echo sess-A: %v", err)
	}
	if string(respA.Body) != "alpha" {
		t.Fatalf("sess-A cookie = %q, want alpha", respA.Body)
	}

	respB, err := dl.Download(context.Background(), &anansi.Attempt{Request: mkReq("/echo", "sess-B")})
	if err != nil {
		t.Fatalf("echo sess-B: %v", err)
	}
	if string(respB.Body) != "beta" {
		t.Fatalf("sess-B cookie = %q, want beta", respB.Body)
	}

	respNone, err := dl.Download(context.Background(), &anansi.Attempt{Request: mkReq("/echo", "sess-C")})
	if err != nil {
		t.Fatalf("echo sess-C: %v", err)
	}
	if string(respNone.Body) != "none" {
		t.Fatalf("sess-C leaked cookie = %q, want none", respNone.Body)
	}
}

func TestSSOTWave10D_BodyStreamSetsMaxJSONBytes(t *testing.T) {
	payload := fmt.Sprintf(`{"data":"%s"}`, strings.Repeat("a", 256))
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, payload)
	}))
	defer srv.Close()

	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithMaxBodyBytes(64),
	)
	defer dl.Close()

	req := anansi.NewRequest(srv.URL + "/json")
	req.BodyMode = anansi.BodyStream
	resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
	if err != nil {
		t.Fatalf("stream download failed: %v", err)
	}
	defer resp.Close()

	type doc struct {
		Data string `json:"data"`
	}
	_, err = resp.JSON[doc]()
	var btl *anansi.BodyTooLargeError
	if !errors.As(err, &btl) {
		t.Fatalf("JSON decode on oversized BodyStream err = %v, want *anansi.BodyTooLargeError", err)
	}
	if btl.Limit != 64 {
		t.Fatalf("BodyTooLargeError.Limit = %d, want 64", btl.Limit)
	}
}

func TestSSOTWave10D_IsTLSHandshakeErrorNonFallbackAndClosedSentinel(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"fatal_wrapped_tls_alert", anansi.Fatal(cryptotls.AlertError(40)), false},
		{"err_drop", anansi.ErrDrop, false},
		{"err_host_cooling_down", anansi.ErrHostCoolingDown, false},
		{"err_disallowed_content_type", anansi.ErrDisallowedContentType, false},
		{"tls_err_disallowed_content_type", ErrDisallowedContentType, false},
		{"err_host_not_allowed", anansi.ErrHostNotAllowed, false},
		{"err_downloader_closed", anansi.ErrDownloaderClosed, false},
		{"tls_err_closed", ErrClosed, false},
		{"real_tls_alert", cryptotls.AlertError(40), true},
	}
	for _, tc := range cases {
		if got := IsTLSHandshakeError(tc.err); got != tc.want {
			t.Errorf("%s: IsTLSHandshakeError(%v) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}

	// Closed downloader returns error matching both anansi.ErrDownloaderClosed and tls.ErrClosed.
	dl := NewDownloader()
	_ = dl.Close()
	_, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/"),
	})
	if !errors.Is(err, anansi.ErrDownloaderClosed) || !errors.Is(err, ErrClosed) {
		t.Fatalf("closed Download err = %v, want anansi.ErrDownloaderClosed / tls.ErrClosed", err)
	}

	// Chrome 131 GREASE Sec-CH-UA parity with root anansi.ChromiumSecCHUA.
	wantSecCHUA, _ := anansi.ChromiumSecCHUA("Google Chrome", "131", "131.0.0.0")
	if got := ProfileChrome131.DefaultHeaders.Get("Sec-Ch-Ua"); got != wantSecCHUA {
		t.Fatalf("ProfileChrome131 Sec-Ch-Ua = %q, want %q", got, wantSecCHUA)
	}
}
