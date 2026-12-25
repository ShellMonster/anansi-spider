package tls

import (
	"bufio"
	"bytes"
	"context"
	cryptotls "crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	fhttp "github.com/bogdanfinn/fhttp"
)

func certPoolFromServer(t *testing.T, srv *httptest.Server) *x509.CertPool {
	t.Helper()
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	return pool
}

func TestHTTP2AndHTTP1AndRequestBodies(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("X-Proto", r.Proto)
		w.Header().Set("X-Method", r.Method)
		w.Header().Set("X-UA", r.Header.Get("User-Agent"))
		w.Header().Set("X-Content-Type", r.Header.Get("Content-Type"))
		w.Header().Set("X-Custom", r.Header.Get("X-Custom"))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	roots := certPoolFromServer(t, srv)

	for _, tc := range []struct {
		name      string
		disableH2 bool
		wantProto string
	}{
		{"h2", false, "HTTP/2.0"},
		{"h1", true, "HTTP/1.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dl := NewDownloader(
				WithProfile(ProfileChrome150),
				WithDisableHTTP2(tc.disableH2),
				WithRootCAs(roots),
			)
			defer dl.Close()

			// 1. GET request
			getResp, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(srv.URL + "/echo"),
			})
			if err != nil {
				t.Fatalf("GET failed: %v", err)
			}
			if got := getResp.Headers.Get("X-Proto"); got != tc.wantProto {
				t.Fatalf("GET proto=%q, want %q", got, tc.wantProto)
			}
			if got := getResp.Headers.Get("X-UA"); got != ProfileChrome150.UserAgent {
				t.Fatalf("GET User-Agent=%q, want %q", got, ProfileChrome150.UserAgent)
			}

			// 2. POST / PUT / PATCH with bodies (proving tls-client handles bodies directly)
			for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch} {
				payload := []byte(`{"method":"` + method + `","ok":true}`)
				req := anansi.NewRequest(
					srv.URL+"/echo",
					anansi.WithMethod(method),
					anansi.WithBody(payload),
					anansi.WithHeader("Content-Type", "application/json"),
					anansi.WithHeader("X-Custom", "anansi-"+method),
				)
				resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
				if err != nil {
					t.Fatalf("%s failed: %v", method, err)
				}
				if resp.Headers.Get("X-Proto") != tc.wantProto {
					t.Fatalf("%s proto=%q, want %q", method, resp.Headers.Get("X-Proto"), tc.wantProto)
				}
				if resp.Headers.Get("X-Method") != method {
					t.Fatalf("%s method=%q, want %q", method, resp.Headers.Get("X-Method"), method)
				}
				if resp.Headers.Get("X-Content-Type") != "application/json" {
					t.Fatalf("%s content-type=%q", method, resp.Headers.Get("X-Content-Type"))
				}
				if resp.Headers.Get("X-Custom") != "anansi-"+method {
					t.Fatalf("%s x-custom=%q", method, resp.Headers.Get("X-Custom"))
				}
				if !bytes.Equal(resp.Body, payload) {
					t.Fatalf("%s echoed body=%q, want %q", method, resp.Body, payload)
				}
			}
		})
	}
}

func TestHeaderOrderPreservationOnWire(t *testing.T) {
	// Use a raw HTTP/1.1 TLS server so we can read the exact wire header order
	// emitted by bogdanfinn/tls-client.
	certSrv := httptest.NewTLSServer(http.NewServeMux())
	tlsCert := certSrv.TLS.Certificates[0]
	certSrv.Close()

	ln, err := cryptotls.Listen("tcp", "127.0.0.1:0", &cryptotls.Config{
		Certificates: []cryptotls.Certificate{tlsCert},
		NextProtos:   []string{"http/1.1"},
	})
	if err != nil {
		t.Fatalf("tls listen: %v", err)
	}
	defer ln.Close()

	wireOrderCh := make(chan []string, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		br := bufio.NewReader(conn)
		// Read request line.
		if _, err := br.ReadString('\n'); err != nil {
			return
		}
		var order []string
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				break
			}
			trimmed := strings.TrimRight(line, "\r\n")
			if trimmed == "" {
				break
			}
			if name, _, ok := strings.Cut(trimmed, ":"); ok {
				order = append(order, strings.ToLower(strings.TrimSpace(name)))
			}
		}
		wireOrderCh <- order
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
	}()

	dl := NewDownloader(
		WithProfile(ProfileChrome150),
		WithDisableHTTP2(true),
		WithInsecureSkipVerify(true),
	)
	defer dl.Close()

	req := anansi.NewRequest(
		"https://"+ln.Addr().String()+"/order",
		anansi.WithHeader("X-Zeta", "z"),
		anansi.WithHeader("X-Alpha", "a"),
	)
	resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if string(resp.Body) != "ok" {
		t.Fatalf("body=%q, want ok", resp.Body)
	}

	var gotOrder []string
	select {
	case gotOrder = <-wireOrderCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for wire header order")
	}

	// Verify key Chrome order invariants: sec-ch-ua -> user-agent -> accept -> accept-encoding -> accept-language -> x-alpha -> x-zeta.
	mustOrder := []string{
		"sec-ch-ua",
		"sec-ch-ua-mobile",
		"sec-ch-ua-platform",
		"user-agent",
		"accept",
		"accept-encoding",
		"accept-language",
		"x-alpha",
		"x-zeta",
	}
	lastIdx := -1
	for _, h := range mustOrder {
		idx := slices.Index(gotOrder, h)
		if idx == -1 {
			t.Fatalf("missing expected header %q in wire order %v", h, gotOrder)
		}
		if idx <= lastIdx {
			t.Fatalf("header %q at index %d appeared out of order (prev=%d) in %v", h, idx, lastIdx, gotOrder)
		}
		lastIdx = idx
	}
}

func TestProfileResolverAndCookiesAndRedirects(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/set-cookie", func(w http.ResponseWriter, r *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: "sid", Value: "anansi123", Path: "/"})
		http.Redirect(w, r, "/whoami", http.StatusFound)
	})
	mux.HandleFunc("/whoami", func(w http.ResponseWriter, r *http.Request) {
		c, _ := r.Cookie("sid")
		val := ""
		if c != nil {
			val = c.Value
		}
		w.Header().Set("X-Cookie", val)
		w.Header().Set("X-UA", r.Header.Get("User-Agent"))
		w.Header().Set("X-Sec-CH-UA", r.Header.Get("Sec-Ch-Ua"))
		_, _ = io.WriteString(w, "done")
	})

	srv := httptest.NewTLSServer(mux)
	defer srv.Close()

	// 1. Dynamic ProfileResolver + shared cookie jar + redirects followed
	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithCookies(true),
		WithProfileResolver(func(attempt *anansi.Attempt) Profile {
			if strings.Contains(attempt.Request.URL, "firefox") {
				return ProfileFirefox148
			}
			return ProfileChrome150
		}),
	)
	defer dl.Close()

	resp1, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/set-cookie"),
	})
	if err != nil {
		t.Fatalf("redirect+cookie request failed: %v", err)
	}
	if resp1.StatusCode != http.StatusOK || !strings.HasSuffix(resp1.URL, "/whoami") {
		t.Fatalf("unexpected final response status=%d url=%q", resp1.StatusCode, resp1.URL)
	}
	if resp1.Headers.Get("X-Cookie") != "anansi123" {
		t.Fatalf("cookie not preserved across redirect: got %q", resp1.Headers.Get("X-Cookie"))
	}
	if resp1.Headers.Get("X-Sec-CH-UA") == "" {
		t.Fatal("expected Chrome Sec-Ch-Ua header")
	}

	// Same profile (Chrome) reuses session cookie across subsequent requests.
	respSame, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/whoami"),
	})
	if err != nil {
		t.Fatalf("same-profile chrome whoami failed: %v", err)
	}
	if respSame.Headers.Get("X-Cookie") != "anansi123" {
		t.Fatalf("same-profile cookie not preserved: got %q, want anansi123", respSame.Headers.Get("X-Cookie"))
	}

	// Switch to Firefox via ProfileResolver: must have Firefox UA, no Sec-Ch-Ua,
	// and an isolated cookie jar (no cross-profile cookie correlation).
	resp2, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/whoami?profile=firefox"),
	})
	if err != nil {
		t.Fatalf("firefox resolver request failed: %v", err)
	}
	if !strings.Contains(resp2.Headers.Get("X-UA"), "Firefox/148") {
		t.Fatalf("expected Firefox/148 UA, got %q", resp2.Headers.Get("X-UA"))
	}
	if resp2.Headers.Get("X-Sec-CH-UA") != "" {
		t.Fatalf("Firefox request must not send Sec-Ch-Ua, got %q", resp2.Headers.Get("X-Sec-CH-UA"))
	}
	if resp2.Headers.Get("X-Cookie") != "" {
		t.Fatalf("cookie jar leaked across rotated profiles: got %q, want empty", resp2.Headers.Get("X-Cookie"))
	}
	if stats := dl.PoolStats(); stats.TLSClientPoolSize != 2 {
		t.Fatalf("expected 2 pooled tls-clients (chrome + firefox), got %d", stats.TLSClientPoolSize)
	}

	// 2. FollowRedirects = false
	dlNoRedir := NewDownloader(
		WithInsecureSkipVerify(true),
		WithFollowRedirects(false),
	)
	defer dlNoRedir.Close()

	respNoRedir, err := dlNoRedir.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/set-cookie"),
	})
	if err != nil {
		t.Fatalf("no-redirect download failed: %v", err)
	}
	if respNoRedir.StatusCode != http.StatusFound {
		t.Fatalf("expected 302 with FollowRedirects=false, got %d", respNoRedir.StatusCode)
	}

	// 3. CheckRedirect custom policy returning http.ErrUseLastResponse
	dlCustomRedir := NewDownloader(
		WithInsecureSkipVerify(true),
		WithCheckRedirect(func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		}),
	)
	defer dlCustomRedir.Close()

	respCustom, err := dlCustomRedir.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/set-cookie"),
	})
	if err != nil {
		t.Fatalf("custom redirect download failed: %v", err)
	}
	if respCustom.StatusCode != http.StatusFound {
		t.Fatalf("expected 302 with ErrUseLastResponse CheckRedirect, got %d", respCustom.StatusCode)
	}
}

func TestRequestHostHeaderPreserved(t *testing.T) {
	var gotHost string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()

	dl := NewDownloader(WithInsecureSkipVerify(true))
	defer dl.Close()

	req := anansi.NewRequest(srv.URL+"/host", anansi.WithHeader("Host", "virtual.example.test"))
	if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: req}); err != nil {
		t.Fatalf("download failed: %v", err)
	}
	if gotHost != "virtual.example.test" {
		t.Fatalf("Host=%q, want virtual.example.test", gotHost)
	}
}

func TestDialOverrideIPv6AndHostFormatting(t *testing.T) {
	cases := []struct {
		orig     string
		targetIP string
		want     string
	}{
		{"example.com:443", "127.0.0.1", "127.0.0.1:443"},
		{"example.com:443", "::1", "[::1]:443"},
		{"example.com:443", "[::1]", "[::1]:443"},
		{"example.com:443", "[::1]:8443", "[::1]:8443"},
		{"example.com:443", "10.0.0.5:9443", "10.0.0.5:9443"},
		{"example.com:443", "2001:db8::1", "[2001:db8::1]:443"},
		{"example.com:443", "[2001:db8::1]", "[2001:db8::1]:443"},
		{"example.com:443", "", "example.com:443"},
	}
	for _, tc := range cases {
		if got, _ := anansi.OverrideDialAddr(tc.orig, tc.targetIP); got != tc.want {
			t.Errorf("anansi.OverrideDialAddr(%q, %q) = %q, want %q", tc.orig, tc.targetIP, got, tc.want)
		}
	}

	// Verify IPv6 listener round-trip if IPv6 loopback is available on host.
	ln, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ipv6-ok")
	}))
	srv.Listener = ln
	srv.StartTLS()
	defer srv.Close()

	_, port, _ := net.SplitHostPort(ln.Addr().String())
	dl := NewDownloader(
		WithInsecureSkipVerify(true),
	)
	defer dl.Close()

	resp, err := dl.Download(context.Background(), &anansi.Attempt{
		Request:  anansi.NewRequest("https://ipv6-host.example:" + port + "/"),
		TargetIP: "[::1]",
	})
	if err != nil {
		t.Fatalf("IPv6 TargetIP download failed: %v", err)
	}
	if string(resp.Body) != "ipv6-ok" {
		t.Fatalf("body=%q, want ipv6-ok", resp.Body)
	}
}

func TestFHTTPHeaderOrderPreservesCookieAndRefererSlots(t *testing.T) {
	req := anansi.NewRequest("https://example.test/page")
	freq, err := buildFHTTPRequest(context.Background(), req, nil, http.MethodGet, ProfileChrome150, true)
	if err != nil {
		t.Fatalf("buildFHTTPRequest: %v", err)
	}
	order := freq.Header[fhttp.HeaderOrderKey]
	if !slices.Contains(order, "cookie") {
		t.Fatalf("HeaderOrderKey missing 'cookie' slot: %v", order)
	}
	if !slices.Contains(order, "referer") {
		t.Fatalf("HeaderOrderKey missing 'referer' slot: %v", order)
	}

	// Verify wire order when CookieJar populates Cookie on an HTTP/1.1 TLS request:
	// Chrome places "cookie" AFTER "accept-language" and BEFORE caller custom headers.
	certSrv := httptest.NewTLSServer(http.NewServeMux())
	tlsCert := certSrv.TLS.Certificates[0]
	certSrv.Close()

	ln, err := cryptotls.Listen("tcp", "127.0.0.1:0", &cryptotls.Config{
		Certificates: []cryptotls.Certificate{tlsCert},
		NextProtos:   []string{"http/1.1"},
	})
	if err != nil {
		t.Fatalf("tls listen: %v", err)
	}
	defer ln.Close()

	wireOrderCh := make(chan []string, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		br := bufio.NewReader(conn)
		if _, err := br.ReadString('\n'); err != nil {
			return
		}
		var got []string
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				break
			}
			trimmed := strings.TrimRight(line, "\r\n")
			if trimmed == "" {
				break
			}
			if name, _, ok := strings.Cut(trimmed, ":"); ok {
				got = append(got, strings.ToLower(strings.TrimSpace(name)))
			}
		}
		wireOrderCh <- got
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
	}()

	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("cookiejar.New: %v", err)
	}
	targetURL, _ := url.Parse("https://" + ln.Addr().String() + "/jar")
	jar.SetCookies(targetURL, []*http.Cookie{{Name: "sid", Value: "jar-cookie"}})

	dl := NewDownloader(
		WithProfile(ProfileChrome150),
		WithDisableHTTP2(true),
		WithInsecureSkipVerify(true),
		WithCookieJar(jar),
	)
	defer dl.Close()

	resp, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(targetURL.String(), anansi.WithHeader("X-After", "1")),
	})
	if err != nil {
		t.Fatalf("Download: %v", err)
	}
	if string(resp.Body) != "ok" {
		t.Fatalf("body=%q, want ok", resp.Body)
	}

	var gotOrder []string
	select {
	case gotOrder = <-wireOrderCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for wire header order")
	}

	acceptLangIdx := slices.Index(gotOrder, "accept-language")
	cookieIdx := slices.Index(gotOrder, "cookie")
	afterIdx := slices.Index(gotOrder, "x-after")
	if acceptLangIdx == -1 || cookieIdx == -1 || afterIdx == -1 {
		t.Fatalf("missing expected headers in wire order: %v", gotOrder)
	}
	if !(acceptLangIdx < cookieIdx && cookieIdx < afterIdx) {
		t.Fatalf("jar Cookie not placed in Chrome wire slot (accept-language=%d, cookie=%d, x-after=%d): %v",
			acceptLangIdx, cookieIdx, afterIdx, gotOrder)
	}
}

func TestWithDialContextOverride(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "custom-dial-ok")
	}))
	defer srv.Close()

	var dialCalls atomic.Int32
	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialCalls.Add(1)
			return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, addr)
		}),
	)
	defer dl.Close()

	resp, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/ok"),
	})
	if err != nil {
		t.Fatalf("Download with custom DialContext failed: %v", err)
	}
	if string(resp.Body) != "custom-dial-ok" {
		t.Fatalf("body=%q, want custom-dial-ok", resp.Body)
	}
	if dialCalls.Load() < 1 {
		t.Fatalf("expected custom DialContext to be invoked, got %d calls", dialCalls.Load())
	}

	// Verify SSRF-style dial rejection propagates without wrapping into a TLS error.
	ssrfErr := errors.New("ssrf: blocked private address")
	dlBlocked := NewDownloader(
		WithInsecureSkipVerify(true),
		WithDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
			return nil, ssrfErr
		}),
	)
	defer dlBlocked.Close()

	_, err = dlBlocked.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/blocked"),
	})
	if !errors.Is(err, ssrfErr) {
		t.Fatalf("expected ssrfErr, got %v", err)
	}
	if IsTLSHandshakeError(err) {
		t.Fatalf("SSRF dial block must not classify as TLS handshake error: %v", err)
	}
}

func TestModeFetchHeaderSafetyAcrossAllPaths(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/fetch", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Sec-Fetch-Dest", r.Header.Get("Sec-Fetch-Dest"))
		w.Header().Set("X-Sec-Fetch-Mode", r.Header.Get("Sec-Fetch-Mode"))
		w.Header().Set("X-Sec-Fetch-Site", r.Header.Get("Sec-Fetch-Site"))
		w.Header().Set("X-Sec-Fetch-User", r.Header.Get("Sec-Fetch-User"))
		w.Header().Set("X-Upgrade", r.Header.Get("Upgrade-Insecure-Requests"))
		w.Header().Set("X-Cache-Control", r.Header.Get("Cache-Control"))
		_, _ = io.WriteString(w, "ok")
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	roots := certPoolFromServer(t, srv)

	assertNoNavHeaders := func(t *testing.T, resp *anansi.Response) {
		t.Helper()
		if got := resp.Headers.Get("X-Upgrade"); got != "" {
			t.Fatalf("unexpected Upgrade-Insecure-Requests=%q", got)
		}
		if got := resp.Headers.Get("X-Sec-Fetch-User"); got != "" {
			t.Fatalf("unexpected Sec-Fetch-User=%q", got)
		}
		if got := resp.Headers.Get("X-Cache-Control"); got != "" {
			t.Fatalf("unexpected Cache-Control=%q", got)
		}
		if got := resp.Headers.Get("X-Sec-Fetch-Dest"); strings.EqualFold(got, "document") {
			t.Fatalf("unexpected navigation Sec-Fetch-Dest=%q", got)
		}
		if got := resp.Headers.Get("X-Sec-Fetch-Mode"); strings.EqualFold(got, "navigate") {
			t.Fatalf("unexpected navigation Sec-Fetch-Mode=%q", got)
		}
	}

	t.Run("direct_attempt_profile_mode_fetch_meta", func(t *testing.T) {
		dl := NewDownloader(WithRootCAs(roots))
		defer dl.Close()

		chromes := anansi.BuiltinProfiles(anansi.CategoryChrome)
		bp := chromes[0].Clone()

		reqNoRef := anansi.NewRequest(srv.URL + "/fetch")
		if err := reqNoRef.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch); err != nil {
			t.Fatalf("SetMeta: %v", err)
		}
		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: reqNoRef,
			Profile: &bp,
		})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		assertNoNavHeaders(t, resp)
		if got := resp.Headers.Get("X-Sec-Fetch-Dest"); got != "empty" {
			t.Fatalf("Sec-Fetch-Dest=%q, want empty", got)
		}
		if got := resp.Headers.Get("X-Sec-Fetch-Mode"); got != "cors" {
			t.Fatalf("Sec-Fetch-Mode=%q, want cors", got)
		}
		if got := resp.Headers.Get("X-Sec-Fetch-Site"); got != "none" {
			t.Fatalf("Sec-Fetch-Site=%q, want none", got)
		}

		// Same-origin Referer -> Sec-Fetch-Site: same-origin.
		reqSameOrigin := anansi.NewRequest(srv.URL+"/fetch", anansi.WithHeader("Referer", srv.URL+"/page"))
		if err := reqSameOrigin.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch); err != nil {
			t.Fatalf("SetMeta: %v", err)
		}
		respRef, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: reqSameOrigin,
			Profile: &bp,
		})
		if err != nil {
			t.Fatalf("Download with Referer failed: %v", err)
		}
		assertNoNavHeaders(t, respRef)
		if got := respRef.Headers.Get("X-Sec-Fetch-Site"); got != "same-origin" {
			t.Fatalf("Sec-Fetch-Site=%q, want same-origin", got)
		}

		// Crawler Attempt.Profile + ModeFetch must NOT inject Sec-Fetch-* headers.
		crawlers := anansi.BuiltinProfiles(anansi.CategoryCrawler)
		crawlerBP := crawlers[0].Clone()
		reqCrawler := anansi.NewRequest(srv.URL + "/fetch")
		if err := reqCrawler.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch); err != nil {
			t.Fatalf("SetMeta: %v", err)
		}
		respCrawler, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: reqCrawler,
			Profile: &crawlerBP,
		})
		if err != nil {
			t.Fatalf("crawler Download failed: %v", err)
		}
		assertNoNavHeaders(t, respCrawler)
		if got := respCrawler.Headers.Get("X-Sec-Fetch-Dest"); got != "" {
			t.Fatalf("crawler injected Sec-Fetch-Dest=%q", got)
		}
		if got := respCrawler.Headers.Get("X-Sec-Fetch-Mode"); got != "" {
			t.Fatalf("crawler injected Sec-Fetch-Mode=%q", got)
		}
		if got := respCrawler.Headers.Get("X-Sec-Fetch-Site"); got != "" {
			t.Fatalf("crawler injected Sec-Fetch-Site=%q", got)
		}
	})

	t.Run("identity_middleware_mode_fetch_explicit_sec_fetch_headers", func(t *testing.T) {
		dl := NewDownloader(WithRootCAs(roots))
		defer dl.Close()

		picker := anansi.NewProfilePicker(
			anansi.WithBrowserCategories(anansi.CategoryChrome),
			anansi.WithOS("macos"),
		)
		chain := anansi.Chain(
			dl.Download,
			anansi.IdentityMiddleware(picker, anansi.WithIdentityMode(anansi.ModeFetch)),
		)

		// Caller-explicit Sec-Fetch-Mode: same-origin.
		respMode, err := chain(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL+"/fetch", anansi.WithHeader("Sec-Fetch-Mode", "same-origin")),
		})
		if err != nil {
			t.Fatalf("Download (Sec-Fetch-Mode: same-origin) failed: %v", err)
		}
		assertNoNavHeaders(t, respMode)
		if got := respMode.Headers.Get("X-Sec-Fetch-Mode"); got != "same-origin" {
			t.Fatalf("Sec-Fetch-Mode=%q, want same-origin", got)
		}
		if got := respMode.Headers.Get("X-Sec-Fetch-Dest"); got != "empty" {
			t.Fatalf("Sec-Fetch-Dest=%q, want empty", got)
		}

		// Caller-explicit Sec-Fetch-Dest: script.
		respDest, err := chain(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL+"/fetch", anansi.WithHeader("Sec-Fetch-Dest", "script")),
		})
		if err != nil {
			t.Fatalf("Download (Sec-Fetch-Dest: script) failed: %v", err)
		}
		assertNoNavHeaders(t, respDest)
		if got := respDest.Headers.Get("X-Sec-Fetch-Dest"); got != "script" {
			t.Fatalf("Sec-Fetch-Dest=%q, want script", got)
		}
		if got := respDest.Headers.Get("X-Sec-Fetch-Mode"); got != "cors" {
			t.Fatalf("Sec-Fetch-Mode=%q, want cors", got)
		}
	})

	t.Run("standalone_downloader_mode_fetch_meta", func(t *testing.T) {
		dl := NewDownloader(
			WithProfile(ProfileChrome150),
			WithRootCAs(roots),
		)
		defer dl.Close()

		reqNoRef := anansi.NewRequest(srv.URL + "/fetch")
		if err := reqNoRef.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch); err != nil {
			t.Fatalf("SetMeta: %v", err)
		}
		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: reqNoRef,
		})
		if err != nil {
			t.Fatalf("standalone Download failed: %v", err)
		}
		assertNoNavHeaders(t, resp)
		if got := resp.Headers.Get("X-Sec-Fetch-Dest"); got != "empty" {
			t.Fatalf("Sec-Fetch-Dest=%q, want empty", got)
		}
		if got := resp.Headers.Get("X-Sec-Fetch-Mode"); got != "cors" {
			t.Fatalf("Sec-Fetch-Mode=%q, want cors", got)
		}
		if got := resp.Headers.Get("X-Sec-Fetch-Site"); got != "none" {
			t.Fatalf("Sec-Fetch-Site=%q, want none", got)
		}

		// Same-origin Referer on standalone downloader -> Sec-Fetch-Site: same-origin.
		reqRef := anansi.NewRequest(srv.URL+"/fetch", anansi.WithHeader("Referer", srv.URL+"/app"))
		if err := reqRef.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch); err != nil {
			t.Fatalf("SetMeta: %v", err)
		}
		respRef, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: reqRef,
		})
		if err != nil {
			t.Fatalf("standalone Download with Referer failed: %v", err)
		}
		assertNoNavHeaders(t, respRef)
		if got := respRef.Headers.Get("X-Sec-Fetch-Site"); got != "same-origin" {
			t.Fatalf("Sec-Fetch-Site=%q, want same-origin", got)
		}
	})
}

func TestSafeDialerDirectBlocksAndRedirectsAndOptionOrder(t *testing.T) {
	var secretHits atomic.Int32
	secretSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secretHits.Add(1)
		_, _ = io.WriteString(w, "internal-secret")
	}))
	defer secretSrv.Close()

	redirectorSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/to-imds":
			http.Redirect(w, r, "https://169.254.169.254/latest/meta-data/", http.StatusFound)
		case "/to-loopback":
			http.Redirect(w, r, secretSrv.URL+"/secret", http.StatusFound)
		default:
			_, _ = io.WriteString(w, "public-ok")
		}
	}))
	defer redirectorSrv.Close()

	var rawDialer net.Dialer
	customDial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr == "93.184.216.34:443" {
			return rawDialer.DialContext(ctx, network, redirectorSrv.Listener.Addr().String())
		}
		return rawDialer.DialContext(ctx, network, addr)
	}

	// Verify WithBlockPrivateIPs(true) wraps WithDialContext regardless of option order.
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{
			name: "BlockBeforeDialContext",
			opts: []Option{
				WithInsecureSkipVerify(true),
				WithBlockPrivateIPs(true),
				WithDialContext(customDial),
			},
		},
		{
			name: "DialContextBeforeBlock",
			opts: []Option{
				WithInsecureSkipVerify(true),
				WithDialContext(customDial),
				WithBlockPrivateIPs(true),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dl := NewDownloader(tc.opts...)
			defer dl.Close()

			// Direct blocked private/loopback IP must fail with ErrBlockedAddress.
			for _, blockedURL := range []string{secretSrv.URL + "/direct", "https://169.254.169.254/latest/meta-data/"} {
				_, err := dl.Download(context.Background(), &anansi.Attempt{
					Request: anansi.NewRequest(blockedURL),
				})
				if !errors.Is(err, anansi.ErrBlockedAddress) {
					t.Fatalf("Download(%s) err = %v, want ErrBlockedAddress", blockedURL, err)
				}
				if IsTLSHandshakeError(err) {
					t.Fatalf("blocked address error classified as TLS handshake error: %v", err)
				}
			}

			// Direct cross-host 3xx redirects to IMDS and loopback must be blocked.
			for _, path := range []string{"/to-imds", "/to-loopback"} {
				_, err := dl.Download(context.Background(), &anansi.Attempt{
					Request: anansi.NewRequest("https://93.184.216.34" + path),
				})
				if !errors.Is(err, anansi.ErrBlockedAddress) {
					t.Fatalf("redirect Download(%s) err = %v, want ErrBlockedAddress", path, err)
				}
			}
		})
	}

	if secretHits.Load() != 0 {
		t.Fatalf("secret server hit %d times, want 0", secretHits.Load())
	}
}

func TestSafeDialerBlocksNonLiteralTargetIPWithWarmConnection(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "public-warm-ok")
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	var dialCalls atomic.Int32
	var rawDialer net.Dialer
	sd := anansi.NewSafeDialer(
		anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, host string) ([]netip.Addr, error) {
			switch host {
			case "public.example.test":
				return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
			case "localhost":
				return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
			case "internal.local":
				return []netip.Addr{netip.MustParseAddr("10.0.0.5")}, nil
			default:
				return nil, errors.New("unexpected lookup for " + host)
			}
		})),
		anansi.WithBaseDialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialCalls.Add(1)
			if addr == "93.184.216.34:443" {
				return rawDialer.DialContext(ctx, network, srv.Listener.Addr().String())
			}
			return nil, errors.New("unexpected dial to " + addr)
		}),
	)

	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithSafeDialer(sd),
	)
	defer dl.Close()

	// Warm up HTTP/2 / keep-alive connection to public.example.test.
	for _, path := range []string{"/warm-1", "/warm-2"} {
		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://public.example.test" + path),
		})
		if err != nil {
			t.Fatalf("warm Download(%s) failed: %v", path, err)
		}
		if string(resp.Body) != "public-warm-ok" {
			t.Fatalf("warm body = %q, want public-warm-ok", resp.Body)
		}
	}
	if dialCalls.Load() != 1 {
		t.Fatalf("expected warm H2/keep-alive reuse with 1 dial, got %d", dialCalls.Load())
	}

	// Non-literal and IP-literal blocked TargetIPs MUST be rejected up front even
	// though a warm connection exists for public.example.test.
	for _, targetIP := range []string{"localhost:8080", "localhost", "internal.local:443", "169.254.169.254", "[::1]:8443"} {
		_, err := dl.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("https://public.example.test/override"),
			TargetIP: targetIP,
		})
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("Download with TargetIP=%q err = %v, want ErrBlockedAddress", targetIP, err)
		}
	}
}

func TestSafeDialerBlocksProxiedDestinationsAndRedirects(t *testing.T) {
	var totalProxyHits atomic.Int32
	var blockedProxyHits atomic.Int32
	var redirectHopHits atomic.Int32

	publicTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/to-imds":
			redirectHopHits.Add(1)
			http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
		case "/to-loopback":
			redirectHopHits.Add(1)
			http.Redirect(w, r, "http://127.0.0.1:8080/secret", http.StatusFound)
		case "/to-internal-host":
			redirectHopHits.Add(1)
			http.Redirect(w, r, "http://internal.example.test/secret", http.StatusFound)
		case "/to-public":
			redirectHopHits.Add(1)
			http.Redirect(w, r, "http://public.example.test/final", http.StatusFound)
		case "/loop":
			http.Redirect(w, r, "http://public.example.test/loop", http.StatusFound)
		case "/final":
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "proxied-public-ok")
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer publicTarget.Close()

	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		totalProxyHits.Add(1)
		host := r.URL.Hostname()
		if r.Method == http.MethodConnect {
			if h, _, err := net.SplitHostPort(r.Host); err == nil {
				host = h
			} else {
				host = r.Host
			}
		}
		switch host {
		case "169.254.169.254", "127.0.0.1", "internal.example.test":
			blockedProxyHits.Add(1)
			http.Error(w, "leaked-via-proxy", http.StatusOK)
			return
		case "public.example.test":
			if r.Method == http.MethodConnect {
				targetConn, err := net.DialTimeout("tcp", publicTarget.Listener.Addr().String(), 5*time.Second)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadGateway)
					return
				}
				hj, ok := w.(http.Hijacker)
				if !ok {
					_ = targetConn.Close()
					http.Error(w, "hijack unsupported", http.StatusInternalServerError)
					return
				}
				clientConn, _, err := hj.Hijack()
				if err != nil {
					_ = targetConn.Close()
					return
				}
				_, _ = io.WriteString(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n")
				go func() {
					defer targetConn.Close()
					defer clientConn.Close()
					_, _ = io.Copy(targetConn, clientConn)
				}()
				go func() {
					defer targetConn.Close()
					defer clientConn.Close()
					_, _ = io.Copy(clientConn, targetConn)
				}()
				return
			}
			// Plain HTTP proxy forwarding to publicTarget.
			outReq := r.Clone(r.Context())
			outReq.RequestURI = ""
			outReq.URL.Scheme = "http"
			outReq.URL.Host = publicTarget.Listener.Addr().String()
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
		default:
			w.WriteHeader(http.StatusBadGateway)
		}
	}))
	defer proxySrv.Close()

	sd := anansi.NewSafeDialer(
		anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, host string) ([]netip.Addr, error) {
			switch host {
			case "public.example.test":
				return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
			case "internal.example.test":
				return []netip.Addr{netip.MustParseAddr("10.0.0.1")}, nil
			default:
				return nil, errors.New("unexpected lookup for " + host)
			}
		})),
	)

	proxy := &anansi.ProxyEndpoint{
		ID:  "proxy-local",
		URL: proxySrv.URL,
	}

	dl := NewDownloader(WithSafeDialer(sd))
	defer dl.Close()

	t.Run("BlocksInitialProxiedDestinationsBeforeProxy", func(t *testing.T) {
		for _, targetURL := range []string{
			"http://169.254.169.254/latest/meta-data/",
			"http://127.0.0.1:8080/admin",
			"http://internal.example.test/secret",
		} {
			_, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(targetURL),
				Proxy:   proxy,
			})
			if !errors.Is(err, anansi.ErrBlockedAddress) {
				t.Fatalf("proxied Download(%s) err = %v, want ErrBlockedAddress", targetURL, err)
			}
		}
		if totalProxyHits.Load() != 0 {
			t.Fatalf("proxy received %d requests for blocked destinations, want 0", totalProxyHits.Load())
		}
	})

	t.Run("BlocksProxiedCrossHostRedirects", func(t *testing.T) {
		for _, path := range []string{"/to-imds", "/to-loopback", "/to-internal-host"} {
			_, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest("http://public.example.test" + path),
				Proxy:   proxy,
			})
			if !errors.Is(err, anansi.ErrBlockedAddress) {
				t.Fatalf("proxied redirect Download(%s) err = %v, want ErrBlockedAddress", path, err)
			}
		}
		if redirectHopHits.Load() != 3 {
			t.Fatalf("expected 3 initial public hops to proxy, got %d", redirectHopHits.Load())
		}
		if blockedProxyHits.Load() != 0 {
			t.Fatalf("proxy forwarded %d blocked redirect requests, want 0", blockedProxyHits.Load())
		}
	})

	t.Run("RespectsFollowRedirectsFalse", func(t *testing.T) {
		dlNoFollow := NewDownloader(
			WithSafeDialer(sd),
			WithFollowRedirects(false),
		)
		defer dlNoFollow.Close()

		resp, err := dlNoFollow.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("http://public.example.test/to-imds"),
			Proxy:   proxy,
		})
		if err != nil {
			t.Fatalf("FollowRedirects=false Download failed: %v", err)
		}
		if resp.StatusCode != http.StatusFound {
			t.Fatalf("StatusCode = %d, want 302", resp.StatusCode)
		}
	})

	t.Run("AllowsPublicRedirectRunsCheckRedirectAndCaps10Redirects", func(t *testing.T) {
		var customCalled atomic.Int32
		dlCustom := NewDownloader(
			WithSafeDialer(sd),
			WithCheckRedirect(func(_ *http.Request, _ []*http.Request) error {
				customCalled.Add(1)
				return nil
			}),
		)
		defer dlCustom.Close()

		resp, err := dlCustom.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("http://public.example.test/to-public"),
			Proxy:   proxy,
		})
		if err != nil {
			t.Fatalf("public proxied redirect failed: %v", err)
		}
		if resp.StatusCode != http.StatusOK || string(resp.Body) != "proxied-public-ok" {
			t.Fatalf("unexpected response: status=%d body=%q", resp.StatusCode, resp.Body)
		}
		if customCalled.Load() != 1 {
			t.Fatalf("custom CheckRedirect called %d times, want 1", customCalled.Load())
		}

		// Default redirect guard caps at 10 redirects.
		_, err = dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("http://public.example.test/loop"),
			Proxy:   proxy,
		})
		if err == nil || !strings.Contains(err.Error(), "stopped after 10 redirects") {
			t.Fatalf("expected max-10 redirect error, got %v", err)
		}
	})
}

func TestIsTLSHandshakeErrorRejectsBlockedAddress(t *testing.T) {
	if IsTLSHandshakeError(anansi.ErrBlockedAddress) {
		t.Fatal("IsTLSHandshakeError(anansi.ErrBlockedAddress) = true, want false")
	}
	wrapped := fmt.Errorf("tls: blocked destination: %w", anansi.ErrBlockedAddress)
	if IsTLSHandshakeError(wrapped) {
		t.Fatalf("IsTLSHandshakeError(%v) = true, want false", wrapped)
	}
}

func TestClientIdentityMiddlewareFallbackDownloaderComposition(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/items", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Proto", r.Proto)
		w.Header().Set("X-UA", r.Header.Get("User-Agent"))
		w.Header().Set("X-Sec-CH-UA", r.Header.Get("Sec-Ch-Ua"))
		_, _ = io.WriteString(w, `{"ok":true}`)
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	roots := certPoolFromServer(t, srv)
	picker := anansi.NewProfilePicker(
		anansi.WithBrowserCategories(anansi.CategoryChrome),
		anansi.WithOS("macos"),
	)

	t.Run("PrimaryExtTLSSucceedsWithIdentityMiddleware", func(t *testing.T) {
		tlsDL := NewDownloader(WithRootCAs(roots))
		defer tlsDL.Close()

		var httpFallbackHits atomic.Int32
		httpDL := anansi.NewHTTPDownloader(
			anansi.WithTLSConfig(&cryptotls.Config{RootCAs: roots}),
			anansi.WithHTTPDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
				httpFallbackHits.Add(1)
				return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, addr)
			}),
		)
		defer httpDL.Close()

		fb, err := anansi.NewFallbackDownloader(
			[]anansi.Downloader{tlsDL, httpDL},
			anansi.WithFallbackWhen(func(_ *anansi.Request, _ *anansi.Response, err error) bool {
				return IsTLSHandshakeError(err)
			}),
		)
		if err != nil {
			t.Fatalf("NewFallbackDownloader: %v", err)
		}

		client, err := anansi.NewClient(
			anansi.WithClientDownloader(fb),
			anansi.WithClientMiddlewares(anansi.IdentityMiddleware(picker)),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		resp, err := client.Get(context.Background(), srv.URL+"/items")
		if err != nil {
			t.Fatalf("Client.Get failed: %v", err)
		}
		defer resp.Close()

		if resp.StatusCode != http.StatusOK || string(resp.Body) != `{"ok":true}` {
			t.Fatalf("unexpected response: status=%d body=%q", resp.StatusCode, resp.Body)
		}
		if resp.Headers.Get("X-Proto") != "HTTP/2.0" {
			t.Fatalf("proto=%q, want HTTP/2.0", resp.Headers.Get("X-Proto"))
		}
		if !strings.Contains(resp.Headers.Get("X-UA"), "Chrome/") {
			t.Fatalf("expected Chrome UA from IdentityMiddleware, got %q", resp.Headers.Get("X-UA"))
		}
		if resp.Headers.Get("X-Sec-CH-UA") == "" {
			t.Fatal("expected Sec-Ch-Ua header from IdentityMiddleware")
		}
		if httpFallbackHits.Load() != 0 {
			t.Fatalf("expected primary ext/tls to succeed without fallback, got %d fallback dials", httpFallbackHits.Load())
		}
	})

	t.Run("FallsBackToHTTPDownloaderOnTLSHandshakeError", func(t *testing.T) {
		// Primary ext/tls does NOT trust srv's self-signed cert -> x509 TLS error -> triggers fallback.
		tlsDL := NewDownloader()
		defer tlsDL.Close()

		var httpFallbackHits atomic.Int32
		httpDL := anansi.NewHTTPDownloader(
			anansi.WithTLSConfig(&cryptotls.Config{RootCAs: roots}),
			anansi.WithHTTPDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
				httpFallbackHits.Add(1)
				return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, addr)
			}),
		)
		defer httpDL.Close()

		fb, err := anansi.NewFallbackDownloader(
			[]anansi.Downloader{tlsDL, httpDL},
			anansi.WithFallbackWhen(func(_ *anansi.Request, _ *anansi.Response, err error) bool {
				return IsTLSHandshakeError(err)
			}),
		)
		if err != nil {
			t.Fatalf("NewFallbackDownloader: %v", err)
		}

		client, err := anansi.NewClient(
			anansi.WithClientDownloader(fb),
			anansi.WithClientMiddlewares(anansi.IdentityMiddleware(picker)),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		resp, err := client.Get(context.Background(), srv.URL+"/items")
		if err != nil {
			t.Fatalf("Client.Get fallback failed: %v", err)
		}
		defer resp.Close()

		if resp.StatusCode != http.StatusOK || string(resp.Body) != `{"ok":true}` {
			t.Fatalf("unexpected fallback response: status=%d body=%q", resp.StatusCode, resp.Body)
		}
		if httpFallbackHits.Load() != 1 {
			t.Fatalf("expected exactly 1 HTTPDownloader fallback dial, got %d", httpFallbackHits.Load())
		}
	})

	t.Run("DoesNotBypassSSRFViaFallbackDownloader", func(t *testing.T) {
		tlsDL := NewDownloader(
			WithRootCAs(roots),
			WithBlockPrivateIPs(true),
		)
		defer tlsDL.Close()

		var httpFallbackHits atomic.Int32
		httpDL := anansi.NewHTTPDownloader(
			anansi.WithTLSConfig(&cryptotls.Config{RootCAs: roots}),
			anansi.WithHTTPDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
				httpFallbackHits.Add(1)
				return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, addr)
			}),
		)
		defer httpDL.Close()

		fb, err := anansi.NewFallbackDownloader(
			[]anansi.Downloader{tlsDL, httpDL},
			anansi.WithFallbackWhen(func(_ *anansi.Request, _ *anansi.Response, err error) bool {
				return IsTLSHandshakeError(err)
			}),
		)
		if err != nil {
			t.Fatalf("NewFallbackDownloader: %v", err)
		}

		client, err := anansi.NewClient(
			anansi.WithClientDownloader(fb),
			anansi.WithClientMiddlewares(anansi.IdentityMiddleware(picker)),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		_, err = client.Get(context.Background(), srv.URL+"/items")
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("expected ErrBlockedAddress without fallback, got %v", err)
		}
		if httpFallbackHits.Load() != 0 {
			t.Fatalf("SSRF block bypassed via fallback downloader: %d fallback dials", httpFallbackHits.Load())
		}
	})
}

func TestIdentityMiddlewareExtTLSChromeWireHeaderOrderAndAcceptCH(t *testing.T) {
	certSrv := httptest.NewTLSServer(http.NewServeMux())
	tlsCert := certSrv.TLS.Certificates[0]
	certSrv.Close()

	ln, err := cryptotls.Listen("tcp", "127.0.0.1:0", &cryptotls.Config{
		Certificates: []cryptotls.Certificate{tlsCert},
		NextProtos:   []string{"http/1.1"},
	})
	if err != nil {
		t.Fatalf("tls listen: %v", err)
	}
	defer ln.Close()

	type capturedWire struct {
		order  []string
		values map[string]string
	}
	wireCh := make(chan capturedWire, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		br := bufio.NewReader(conn)
		if _, err := br.ReadString('\n'); err != nil {
			return
		}
		res := capturedWire{values: make(map[string]string)}
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				break
			}
			trimmed := strings.TrimRight(line, "\r\n")
			if trimmed == "" {
				break
			}
			if name, val, ok := strings.Cut(trimmed, ":"); ok {
				lnName := strings.ToLower(strings.TrimSpace(name))
				res.order = append(res.order, lnName)
				res.values[lnName] = strings.TrimSpace(val)
			}
		}
		wireCh <- res
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
	}()

	var chrome150 anansi.BrowserProfile
	for _, p := range anansi.BuiltinProfiles(anansi.CategoryChrome) {
		if p.Name == "chrome_150_macos" {
			chrome150 = p
			break
		}
	}
	if chrome150.Name == "" {
		t.Fatal("missing chrome_150_macos profile")
	}

	targetURL := "https://" + ln.Addr().String() + "/probe"
	chCache := anansi.NewAcceptCHCache()
	chRespHeaders := make(http.Header)
	chRespHeaders.Set("Accept-CH", "Sec-CH-UA-Arch, Sec-CH-UA-Bitness, Sec-CH-UA-Full-Version, Sec-CH-UA-Full-Version-List, Sec-CH-UA-Model, Sec-CH-UA-Platform-Version, Sec-CH-UA-WoW64")
	chCache.Record(targetURL, chRespHeaders)

	picker := anansi.NewProfilePicker(anansi.WithProfiles(chrome150))
	dl := NewDownloader(
		WithDisableHTTP2(true),
		WithInsecureSkipVerify(true),
	)
	defer dl.Close()

	chain := anansi.Chain(
		dl.Download,
		anansi.IdentityMiddleware(picker, anansi.WithAcceptCHCache(chCache)),
	)

	req := anansi.NewRequest(
		targetURL,
		anansi.WithHeader("Referer", "https://"+ln.Addr().String()+"/"),
		anansi.WithHeader("Cookie", "sid=abc123"),
	)
	if _, err := chain(context.Background(), &anansi.Attempt{Request: req}); err != nil {
		t.Fatalf("Download failed: %v", err)
	}

	var got capturedWire
	select {
	case got = <-wireCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for wire capture")
	}

	wantOrder := []string{
		"sec-ch-ua",
		"sec-ch-ua-mobile",
		"sec-ch-ua-platform",
		"sec-ch-ua-arch",
		"sec-ch-ua-bitness",
		"sec-ch-ua-full-version",
		"sec-ch-ua-full-version-list",
		"sec-ch-ua-model",
		"sec-ch-ua-platform-version",
		"sec-ch-ua-wow64",
		"upgrade-insecure-requests",
		"user-agent",
		"accept",
		"sec-fetch-site",
		"sec-fetch-mode",
		"sec-fetch-user",
		"sec-fetch-dest",
		"referer",
		"accept-encoding",
		"accept-language",
		"cookie",
		"priority",
	}
	lastIdx := -1
	for _, h := range wantOrder {
		idx := slices.Index(got.order, h)
		if idx == -1 {
			t.Fatalf("missing expected Chrome wire header %q in %v", h, got.order)
		}
		if idx <= lastIdx {
			t.Fatalf("wire header %q at index %d appeared out of order (prev=%d) in %v", h, idx, lastIdx, got.order)
		}
		lastIdx = idx
	}
	if got.values["priority"] != "u=0, i" {
		t.Fatalf("wire priority = %q, want %q", got.values["priority"], "u=0, i")
	}
}

func TestModeDocumentAndModeFetchPriorityAndAcceptAcrossPaths(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Accept", r.Header.Get("Accept"))
		w.Header().Set("X-Priority", r.Header.Get("Priority"))
		_, _ = io.WriteString(w, "ok")
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	roots := certPoolFromServer(t, srv)

	runPath := func(t *testing.T, name string, exec func(req *anansi.Request) (*anansi.Response, error)) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			// ModeDocument -> HTML Accept + Priority: u=0, i.
			docResp, err := exec(anansi.NewRequest(srv.URL + "/echo"))
			if err != nil {
				t.Fatalf("ModeDocument failed: %v", err)
			}
			if got := docResp.Headers.Get("X-Priority"); got != "u=0, i" {
				t.Fatalf("ModeDocument Priority = %q, want u=0, i", got)
			}
			if got := docResp.Headers.Get("X-Accept"); !strings.Contains(got, "text/html") {
				t.Fatalf("ModeDocument Accept = %q, want text/html", got)
			}

			// ModeFetch -> Accept: */* + Priority: u=1, i.
			fetchReq := anansi.NewRequest(srv.URL + "/echo")
			_ = fetchReq.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch)
			fetchResp, err := exec(fetchReq)
			if err != nil {
				t.Fatalf("ModeFetch failed: %v", err)
			}
			if got := fetchResp.Headers.Get("X-Accept"); got != "*/*" {
				t.Fatalf("ModeFetch Accept = %q, want */*", got)
			}
			if got := fetchResp.Headers.Get("X-Priority"); got != "u=1, i" {
				t.Fatalf("ModeFetch Priority = %q, want u=1, i", got)
			}

			// ModeFetch with explicit caller Accept & Priority -> preserved.
			explicitReq := anansi.NewRequest(
				srv.URL+"/echo",
				anansi.WithHeader("Accept", "application/json"),
				anansi.WithHeader("Priority", "u=4"),
			)
			_ = explicitReq.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch)
			explicitResp, err := exec(explicitReq)
			if err != nil {
				t.Fatalf("ModeFetch explicit failed: %v", err)
			}
			if got := explicitResp.Headers.Get("X-Accept"); got != "application/json" {
				t.Fatalf("ModeFetch explicit Accept = %q, want application/json", got)
			}
			if got := explicitResp.Headers.Get("X-Priority"); got != "u=4" {
				t.Fatalf("ModeFetch explicit Priority = %q, want u=4", got)
			}
		})
	}

	// 1. Standalone ext/tls Downloader (compiledProfileTemplate path).
	dlStandalone := NewDownloader(WithProfile(ProfileChrome150), WithRootCAs(roots))
	defer dlStandalone.Close()
	runPath(t, "standalone_template", func(req *anansi.Request) (*anansi.Response, error) {
		return dlStandalone.Download(context.Background(), &anansi.Attempt{Request: req})
	})

	// 2. Direct Attempt.Profile without IdentityMiddleware.
	dlDirect := NewDownloader(WithRootCAs(roots))
	defer dlDirect.Close()
	chromes := anansi.BuiltinProfiles(anansi.CategoryChrome)
	runPath(t, "direct_attempt_profile", func(req *anansi.Request) (*anansi.Response, error) {
		bp := chromes[0].Clone()
		return dlDirect.Download(context.Background(), &anansi.Attempt{Request: req, Profile: &bp})
	})

	// 3. IdentityMiddleware + ext/tls Downloader.
	dlMW := NewDownloader(WithRootCAs(roots))
	defer dlMW.Close()
	picker := anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome), anansi.WithOS("macos"))
	chain := anansi.Chain(dlMW.Download, anansi.IdentityMiddleware(picker))
	runPath(t, "identity_middleware", func(req *anansi.Request) (*anansi.Response, error) {
		return chain(context.Background(), &anansi.Attempt{Request: req})
	})
}

func TestModeFetchOverriddenProfileReconciliation(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		for _, k := range []string{
			"User-Agent",
			"Accept",
			"Accept-Encoding",
			"Priority",
			"Sec-Ch-Ua",
			"Sec-Fetch-Dest",
			"Sec-Fetch-Mode",
			"Sec-Fetch-Site",
			"Sec-Fetch-User",
			"Upgrade-Insecure-Requests",
			"X-Caller",
		} {
			w.Header().Set("Echo-"+k, r.Header.Get(k))
		}
		_, _ = io.WriteString(w, "ok")
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	roots := certPoolFromServer(t, srv)

	// Scenario 1: Caller-explicit Priority: "u=0, i", HTML Accept (identical to
	// ModeDocument defaults), and explicit nav headers in ModeFetch MUST be
	// preserved even when overriddenProfile != nil (aliased profile such as
	// chrome_132 / Safari, or explicit MetaTLSProfile override).
	t.Run("preserves_caller_explicit_doc_values_in_mode_fetch_when_overridden", func(t *testing.T) {
		var chrome132 anansi.BrowserProfile
		for _, p := range anansi.BuiltinProfiles(anansi.CategoryChrome) {
			if p.Name == "chrome_132_macos" {
				chrome132 = p
				break
			}
		}
		if chrome132.Name == "" {
			t.Fatal("missing chrome_132_macos profile")
		}

		dl := NewDownloader(WithRootCAs(roots))
		defer dl.Close()

		// 1a. Aliased Attempt.Profile (chrome_132 -> ProfileChrome133 => overriddenProfile != nil)
		// via real IdentityMiddleware + ModeFetch.
		picker := anansi.NewProfilePicker(anansi.WithProfiles(chrome132))
		chain := anansi.Chain(dl.Download, anansi.IdentityMiddleware(picker))

		docAccept := chrome132.Headers["Accept"]
		reqAliased := anansi.NewRequest(
			srv.URL+"/echo",
			anansi.WithHeader("Accept", docAccept),
			anansi.WithHeader("Priority", "u=0, i"),
		)
		if err := reqAliased.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch); err != nil {
			t.Fatalf("SetMeta: %v", err)
		}
		respAliased, err := chain(context.Background(), &anansi.Attempt{Request: reqAliased})
		if err != nil {
			t.Fatalf("aliased ModeFetch Download failed: %v", err)
		}
		if got := respAliased.Headers.Get("Echo-Accept"); got != docAccept {
			t.Fatalf("aliased ModeFetch clobbered explicit HTML Accept: got %q, want %q", got, docAccept)
		}
		if got := respAliased.Headers.Get("Echo-Priority"); got != "u=0, i" {
			t.Fatalf("aliased ModeFetch clobbered explicit Priority: got %q, want %q", got, "u=0, i")
		}
		if got := respAliased.Headers.Get("Echo-Sec-Fetch-Mode"); got != "cors" {
			t.Fatalf("aliased ModeFetch Sec-Fetch-Mode = %q, want cors", got)
		}

		// 1b. Direct MetaTLSProfile override (chrome_132 -> firefox_148) with
		// caller-explicit Priority, HTML Accept, Sec-Fetch-User, and Upgrade-Insecure-Requests.
		bp := chrome132.Clone()
		reqDirect := anansi.NewRequest(
			srv.URL+"/echo",
			anansi.WithHeader("Accept", docAccept),
			anansi.WithHeader("Priority", "u=0, i"),
			anansi.WithHeader("Sec-Fetch-User", "?1"),
			anansi.WithHeader("Upgrade-Insecure-Requests", "1"),
		)
		_ = reqDirect.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch)
		_ = reqDirect.SetMeta(MetaTLSProfile, "firefox_148")
		respDirect, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: reqDirect,
			Profile: &bp,
		})
		if err != nil {
			t.Fatalf("MetaTLSProfile ModeFetch Download failed: %v", err)
		}
		if got := respDirect.Headers.Get("Echo-Accept"); got != docAccept {
			t.Fatalf("MetaTLSProfile ModeFetch clobbered explicit Accept: got %q, want %q", got, docAccept)
		}
		if got := respDirect.Headers.Get("Echo-Priority"); got != "u=0, i" {
			t.Fatalf("MetaTLSProfile ModeFetch clobbered explicit Priority: got %q, want %q", got, "u=0, i")
		}
		if got := respDirect.Headers.Get("Echo-Sec-Fetch-User"); got != "?1" {
			t.Fatalf("MetaTLSProfile ModeFetch clobbered explicit Sec-Fetch-User: got %q, want ?1", got)
		}
		if got := respDirect.Headers.Get("Echo-Upgrade-Insecure-Requests"); got != "1" {
			t.Fatalf("MetaTLSProfile ModeFetch clobbered explicit Upgrade-Insecure-Requests: got %q, want 1", got)
		}
	})

	// Scenario 2: Overriding a ModeFetch browser Attempt.Profile (via
	// IdentityMiddleware) to a non-browser profile (okhttp4_android_13) cleanly
	// strips IdentityMiddleware's ModeFetch-stamped Priority, Sec-Fetch-*, and
	// Sec-Ch-Ua headers without emitting a chimera.
	t.Run("strips_mode_fetch_browser_headers_when_overridden_to_okhttp4", func(t *testing.T) {
		dl := NewDownloader(WithRootCAs(roots))
		defer dl.Close()

		picker := anansi.NewProfilePicker(
			anansi.WithBrowserCategories(anansi.CategoryChrome),
			anansi.WithOS("macos"),
		)
		chain := anansi.Chain(dl.Download, anansi.IdentityMiddleware(picker))

		for _, tc := range []struct {
			name    string
			referer string
		}{
			{name: "without_referer", referer: ""},
			{name: "same_origin_referer", referer: srv.URL + "/app"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				opts := []anansi.RequestOption{anansi.WithHeader("X-Caller", "keep-me")}
				if tc.referer != "" {
					opts = append(opts, anansi.WithHeader("Referer", tc.referer))
				}
				req := anansi.NewRequest(srv.URL+"/echo", opts...)
				if err := req.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch); err != nil {
					t.Fatalf("SetMeta ModeFetch: %v", err)
				}
				if err := req.SetMeta(MetaTLSProfile, "okhttp4_android_13"); err != nil {
					t.Fatalf("SetMeta MetaTLSProfile: %v", err)
				}

				resp, err := chain(context.Background(), &anansi.Attempt{Request: req})
				if err != nil {
					t.Fatalf("okhttp4 override Download failed: %v", err)
				}
				if got := resp.Headers.Get("Echo-User-Agent"); got != ProfileOkHttp4Android13.UserAgent {
					t.Fatalf("User-Agent = %q, want %q", got, ProfileOkHttp4Android13.UserAgent)
				}
				if got := resp.Headers.Get("Echo-Accept"); got != "*/*" {
					t.Fatalf("Accept = %q, want */*", got)
				}
				if got := resp.Headers.Get("Echo-X-Caller"); got != "keep-me" {
					t.Fatalf("X-Caller = %q, want keep-me", got)
				}
				for _, leaked := range []string{
					"Echo-Priority",
					"Echo-Sec-Ch-Ua",
					"Echo-Sec-Fetch-Dest",
					"Echo-Sec-Fetch-Mode",
					"Echo-Sec-Fetch-Site",
					"Echo-Sec-Fetch-User",
					"Echo-Upgrade-Insecure-Requests",
				} {
					if got := resp.Headers.Get(leaked); got != "" {
						t.Fatalf("okhttp4_android_13 leaked browser ModeFetch header %s=%q", leaked, got)
					}
				}
			})
		}
	})
}

func TestWireHeaderOrderCrossOriginFetchGETAndPOST(t *testing.T) {
	type capturedWire struct {
		order  []string
		values map[string]string
	}

	certSrv := httptest.NewTLSServer(http.NewServeMux())
	tlsCert := certSrv.TLS.Certificates[0]
	certSrv.Close()
	tlsCfg := &cryptotls.Config{
		Certificates: []cryptotls.Certificate{tlsCert},
		NextProtos:   []string{"http/1.1"},
	}

	captureRequest := func(t *testing.T, profile Profile, method string, body []byte) capturedWire {
		t.Helper()

		ln, err := cryptotls.Listen("tcp", "127.0.0.1:0", tlsCfg)
		if err != nil {
			t.Fatalf("tls.Listen: %v", err)
		}
		defer ln.Close()

		wireCh := make(chan capturedWire, 1)
		go func() {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			br := bufio.NewReader(conn)
			if _, err := br.ReadString('\n'); err != nil {
				return
			}
			res := capturedWire{values: make(map[string]string)}
			for {
				line, err := br.ReadString('\n')
				if err != nil {
					break
				}
				trimmed := strings.TrimRight(line, "\r\n")
				if trimmed == "" {
					break
				}
				if name, val, ok := strings.Cut(trimmed, ":"); ok {
					lnName := strings.ToLower(strings.TrimSpace(name))
					res.order = append(res.order, lnName)
					res.values[lnName] = strings.TrimSpace(val)
				}
			}
			wireCh <- res
			_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
		}()

		dl := NewDownloader(
			WithProfile(profile),
			WithDisableHTTP2(true),
			WithInsecureSkipVerify(true),
		)
		defer dl.Close()

		opts := []anansi.RequestOption{
			anansi.WithMethod(method),
			anansi.WithHeader("Origin", "https://origin.other.example"),
			anansi.WithHeader("Referer", "https://origin.other.example/app"),
			anansi.WithHeader("Cookie", "sid=xyz"),
		}
		if len(body) > 0 {
			opts = append(opts,
				anansi.WithHeader("Content-Type", "application/json"),
				anansi.WithBody(body),
			)
		}
		req := anansi.NewRequest("https://"+ln.Addr().String()+"/api/probe", opts...)
		if err := req.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch); err != nil {
			t.Fatalf("SetMeta: %v", err)
		}
		if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: req}); err != nil {
			t.Fatalf("Download(%s %s) failed: %v", profile.Name, method, err)
		}

		select {
		case got := <-wireCh:
			return got
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for wire capture (%s %s)", profile.Name, method)
			return capturedWire{}
		}
	}

	assertSubsequence := func(t *testing.T, label string, actual, want []string) {
		t.Helper()
		lastIdx := -1
		for _, h := range want {
			idx := slices.Index(actual, h)
			if idx == -1 {
				t.Fatalf("%s: missing wire header %q in %v", label, h, actual)
			}
			if idx <= lastIdx {
				t.Fatalf("%s: wire header %q at index %d out of order (prev=%d) in %v", label, h, idx, lastIdx, actual)
			}
			lastIdx = idx
		}
	}

	cases := []struct {
		name      string
		profile   Profile
		getOrder  []string
		postOrder []string
	}{
		{
			name:    "chrome",
			profile: ProfileChrome150,
			getOrder: []string{
				"sec-ch-ua",
				"user-agent",
				"accept",
				"origin",
				"sec-fetch-site",
				"sec-fetch-mode",
				"sec-fetch-dest",
				"referer",
				"accept-encoding",
				"accept-language",
				"cookie",
				"priority",
			},
			postOrder: []string{
				"content-length",
				"sec-ch-ua",
				"content-type",
				"user-agent",
				"accept",
				"origin",
				"sec-fetch-site",
				"sec-fetch-mode",
				"sec-fetch-dest",
				"referer",
				"accept-encoding",
				"accept-language",
				"cookie",
				"priority",
			},
		},
		{
			name:    "firefox",
			profile: ProfileFirefox148,
			getOrder: []string{
				"user-agent",
				"accept",
				"accept-language",
				"accept-encoding",
				"referer",
				"origin",
				"sec-fetch-dest",
				"sec-fetch-mode",
				"sec-fetch-site",
				"cookie",
				"priority",
			},
			postOrder: []string{
				"user-agent",
				"accept",
				"accept-language",
				"accept-encoding",
				"referer",
				"content-type",
				"content-length",
				"origin",
				"sec-fetch-dest",
				"sec-fetch-mode",
				"sec-fetch-site",
				"cookie",
				"priority",
			},
		},
		{
			name:    "safari",
			profile: ProfileSafari27_2,
			getOrder: []string{
				"origin",
				"accept",
				"sec-fetch-site",
				"sec-fetch-dest",
				"accept-language",
				"sec-fetch-mode",
				"user-agent",
				"referer",
				"accept-encoding",
				"cookie",
				"priority",
			},
			postOrder: []string{
				"content-type",
				"origin",
				"accept",
				"sec-fetch-site",
				"sec-fetch-dest",
				"accept-language",
				"sec-fetch-mode",
				"user-agent",
				"referer",
				"content-length",
				"accept-encoding",
				"cookie",
				"priority",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name+"_get_cross_origin_fetch", func(t *testing.T) {
			got := captureRequest(t, tc.profile, http.MethodGet, nil)
			assertSubsequence(t, tc.name+" GET", got.order, tc.getOrder)
			if got.values["sec-fetch-site"] != "cross-site" {
				t.Fatalf("%s GET sec-fetch-site = %q, want cross-site", tc.name, got.values["sec-fetch-site"])
			}
			if got.values["priority"] != "u=1, i" {
				t.Fatalf("%s GET priority = %q, want u=1, i", tc.name, got.values["priority"])
			}
		})
		t.Run(tc.name+"_post_cross_origin_fetch", func(t *testing.T) {
			got := captureRequest(t, tc.profile, http.MethodPost, []byte(`{"ok":true}`))
			assertSubsequence(t, tc.name+" POST", got.order, tc.postOrder)
			if got.values["sec-fetch-site"] != "cross-site" {
				t.Fatalf("%s POST sec-fetch-site = %q, want cross-site", tc.name, got.values["sec-fetch-site"])
			}
			prioIdx := slices.Index(got.order, "priority")
			for _, h := range []string{"origin", "content-type", "content-length"} {
				if idx := slices.Index(got.order, h); idx == -1 || idx >= prioIdx {
					t.Fatalf("%s POST expected %q (idx=%d) before priority (idx=%d) in %v", tc.name, h, idx, prioIdx, got.order)
				}
			}
		})
	}
}

func TestSecFetchSiteParityStandaloneAndMiddleware(t *testing.T) {
	// Verify buildFHTTPRequestForAttempt produces identical Sec-Fetch-Site values
	// to IdentityMiddleware across ModeDocument, ModeFetch, standalone template,
	// direct Attempt.Profile, and overridden non-browser profile paths.
	chromes := anansi.BuiltinProfiles(anansi.CategoryChrome)
	chromeBP := chromes[0].Clone()

	t.Run("standalone_template_and_direct_profile", func(t *testing.T) {
		cases := []struct {
			name     string
			mode     anansi.RequestMode
			method   string
			url      string
			headers  map[string]string
			wantSite string
		}{
			{
				name:     "doc_no_referer",
				mode:     anansi.ModeDocument,
				method:   http.MethodGet,
				url:      "https://api.shop.co.uk/page",
				wantSite: "none",
			},
			{
				name:     "doc_same_origin_referer",
				mode:     anansi.ModeDocument,
				method:   http.MethodGet,
				url:      "https://api.shop.co.uk/page",
				headers:  map[string]string{"Referer": "https://api.shop.co.uk/home"},
				wantSite: "same-origin",
			},
			{
				name:     "doc_same_site_referer",
				mode:     anansi.ModeDocument,
				method:   http.MethodGet,
				url:      "https://api.shop.co.uk/page",
				headers:  map[string]string{"Referer": "https://www.shop.co.uk/home"},
				wantSite: "same-site",
			},
			{
				name:     "doc_cross_site_referer",
				mode:     anansi.ModeDocument,
				method:   http.MethodGet,
				url:      "https://api.shop.co.uk/page",
				headers:  map[string]string{"Referer": "https://other.example.com/"},
				wantSite: "cross-site",
			},
			{
				name:     "doc_post_cross_site_origin_no_referer",
				mode:     anansi.ModeDocument,
				method:   http.MethodPost,
				url:      "https://api.shop.co.uk/submit",
				headers:  map[string]string{"Origin": "https://other.example"},
				wantSite: "cross-site",
			},
			{
				name:     "doc_post_null_origin_no_referer",
				mode:     anansi.ModeDocument,
				method:   http.MethodPost,
				url:      "https://api.shop.co.uk/submit",
				headers:  map[string]string{"Origin": "null"},
				wantSite: "cross-site",
			},
			{
				name:   "doc_post_origin_precedes_referer",
				mode:   anansi.ModeDocument,
				method: http.MethodPost,
				url:    "https://api.shop.co.uk/submit",
				headers: map[string]string{
					"Origin":  "https://other.example",
					"Referer": "https://api.shop.co.uk/form",
				},
				wantSite: "cross-site",
			},
			{
				name:   "doc_explicit_sec_fetch_site_preserved",
				mode:   anansi.ModeDocument,
				method: http.MethodGet,
				url:    "https://api.shop.co.uk/page",
				headers: map[string]string{
					"Referer":        "https://other.example.com/",
					"Sec-Fetch-Site": "same-origin",
				},
				wantSite: "same-origin",
			},
			{
				name:     "fetch_origin_precedes_referer",
				mode:     anansi.ModeFetch,
				method:   http.MethodGet,
				url:      "https://api.shop.co.uk/v1",
				headers:  map[string]string{"Origin": "https://other.example.com", "Referer": "https://api.shop.co.uk/app"},
				wantSite: "cross-site",
			},
			{
				name:     "fetch_same_site_origin",
				mode:     anansi.ModeFetch,
				method:   http.MethodGet,
				url:      "https://api.shop.co.uk/v1",
				headers:  map[string]string{"Origin": "https://www.shop.co.uk"},
				wantSite: "same-site",
			},
			{
				name:     "fetch_referer_fallback",
				mode:     anansi.ModeFetch,
				method:   http.MethodGet,
				url:      "https://api.shop.co.uk/v1",
				headers:  map[string]string{"Referer": "https://www.shop.co.uk/app"},
				wantSite: "same-site",
			},
			{
				name:     "fetch_none_without_origin_or_referer",
				mode:     anansi.ModeFetch,
				method:   http.MethodGet,
				url:      "https://api.shop.co.uk/v1",
				wantSite: "none",
			},
			{
				name:     "fetch_null_origin_cross_site",
				mode:     anansi.ModeFetch,
				method:   http.MethodPost,
				url:      "https://api.shop.co.uk/v1",
				headers:  map[string]string{"Origin": "null"},
				wantSite: "cross-site",
			},
			{
				name:   "fetch_explicit_sec_fetch_site_preserved",
				mode:   anansi.ModeFetch,
				method: http.MethodGet,
				url:    "https://api.shop.co.uk/v1",
				headers: map[string]string{
					"Origin":         "https://other.example.com",
					"Sec-Fetch-Site": "same-site",
				},
				wantSite: "same-site",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				makeReq := func() *anansi.Request {
					var opts []anansi.RequestOption
					if tc.method != "" {
						opts = append(opts, anansi.WithMethod(tc.method))
					}
					for k, v := range tc.headers {
						opts = append(opts, anansi.WithHeader(k, v))
					}
					r := anansi.NewRequest(tc.url, opts...)
					if tc.mode != anansi.ModeDocument {
						_ = r.SetMeta(anansi.RequestModeMetaKey, tc.mode)
					}
					return r
				}

				// 1. Standalone template path (browserProfile == nil).
				freqStandalone, err := buildFHTTPRequest(context.Background(), makeReq(), nil, tc.method, ProfileChrome150, true)
				if err != nil {
					t.Fatalf("standalone buildFHTTPRequest: %v", err)
				}
				if got := freqStandalone.Header.Get("Sec-Fetch-Site"); got != tc.wantSite {
					t.Fatalf("standalone Sec-Fetch-Site = %q, want %q", got, tc.wantSite)
				}

				// 2. Direct Attempt.Profile path (without IdentityMiddleware).
				bp := chromeBP.Clone()
				freqDirect, err := buildFHTTPRequest(context.Background(), makeReq(), &bp, tc.method, ProfileChrome150, true)
				if err != nil {
					t.Fatalf("direct buildFHTTPRequest: %v", err)
				}
				if got := freqDirect.Header.Get("Sec-Fetch-Site"); got != tc.wantSite {
					t.Fatalf("direct Attempt.Profile Sec-Fetch-Site = %q, want %q", got, tc.wantSite)
				}

				// 3. IdentityMiddleware parity check.
				mw := anansi.IdentityMiddleware(anansi.NewProfilePicker(anansi.WithProfiles(chromeBP)))
				reqMW := makeReq()
				var mwSite string
				_, _ = mw(func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
					mwSite = a.Request.Headers.Get("Sec-Fetch-Site")
					return &anansi.Response{StatusCode: http.StatusOK}, nil
				})(context.Background(), &anansi.Attempt{Request: reqMW})
				if mwSite != tc.wantSite {
					t.Fatalf("IdentityMiddleware Sec-Fetch-Site = %q, want %q", mwSite, tc.wantSite)
				}
			})
		}
	})

	t.Run("okhttp4_override_strips_cross_site_and_doc_referer_sec_fetch_site", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Echo-Sec-Fetch-Site", r.Header.Get("Sec-Fetch-Site"))
			_, _ = io.WriteString(w, "ok")
		})
		srv := httptest.NewUnstartedServer(mux)
		srv.EnableHTTP2 = true
		srv.StartTLS()
		defer srv.Close()

		dl := NewDownloader(WithRootCAs(certPoolFromServer(t, srv)))
		defer dl.Close()

		picker := anansi.NewProfilePicker(anansi.WithProfiles(chromeBP))
		chain := anansi.Chain(dl.Download, anansi.IdentityMiddleware(picker))

		for _, tc := range []struct {
			name string
			mode anansi.RequestMode
			opts []anansi.RequestOption
		}{
			{
				name: "fetch_cross_site_origin",
				mode: anansi.ModeFetch,
				opts: []anansi.RequestOption{anansi.WithHeader("Origin", "https://other.example.com")},
			},
			{
				name: "doc_cross_site_referer",
				mode: anansi.ModeDocument,
				opts: []anansi.RequestOption{anansi.WithHeader("Referer", "https://other.example.com/link")},
			},
			{
				name: "doc_post_cross_site_origin_no_referer",
				mode: anansi.ModeDocument,
				opts: []anansi.RequestOption{
					anansi.WithMethod(http.MethodPost),
					anansi.WithHeader("Origin", "https://other.example"),
				},
			},
			{
				name: "doc_post_null_origin_no_referer",
				mode: anansi.ModeDocument,
				opts: []anansi.RequestOption{
					anansi.WithMethod(http.MethodPost),
					anansi.WithHeader("Origin", "null"),
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				req := anansi.NewRequest(srv.URL+"/echo", tc.opts...)
				if tc.mode != anansi.ModeDocument {
					_ = req.SetMeta(anansi.RequestModeMetaKey, tc.mode)
				}
				_ = req.SetMeta(MetaTLSProfile, "okhttp4_android_13")
				resp, err := chain(context.Background(), &anansi.Attempt{Request: req})
				if err != nil {
					t.Fatalf("override download failed: %v", err)
				}
				if got := resp.Headers.Get("Echo-Sec-Fetch-Site"); got != "" {
					t.Fatalf("okhttp4_android_13 leaked Sec-Fetch-Site=%q", got)
				}
			})
		}
	})
}

func TestEnableHTTP3ProtocolRacingConfigurations(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "h3-config-ok")
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	roots := certPoolFromServer(t, srv)
	srvURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("url.Parse: %v", err)
	}

	t.Run("direct_enables_h3_and_protocol_racing", func(t *testing.T) {
		dl := NewDownloader(WithEnableHTTP3(true), WithRootCAs(roots))
		defer dl.Close()
		if dl.Err() != nil {
			t.Fatalf("unexpected Err(): %v", dl.Err())
		}
		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/"),
		})
		if err != nil {
			t.Fatalf("direct Download with WithEnableHTTP3(true) failed: %v", err)
		}
		if string(resp.Body) != "h3-config-ok" {
			t.Fatalf("body = %q, want h3-config-ok", resp.Body)
		}
		dl.tlsClient.mu.RLock()
		defer dl.tlsClient.mu.RUnlock()
		if len(dl.tlsClient.pool) != 1 {
			t.Fatalf("pool size = %d, want 1", len(dl.tlsClient.pool))
		}
		for k := range dl.tlsClient.pool {
			if !k.enableH3 {
				t.Fatalf("expected direct client enableH3=true, got %+v", k)
			}
		}
	})

	t.Run("disable_http2_constructs_cleanly_without_racing_conflict", func(t *testing.T) {
		dl := NewDownloader(WithEnableHTTP3(true), WithDisableHTTP2(true), WithRootCAs(roots))
		defer dl.Close()
		if dl.Err() != nil {
			t.Fatalf("unexpected Err(): %v", dl.Err())
		}
		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/"),
		})
		if err != nil {
			t.Fatalf("DisableHTTP2 + EnableHTTP3 Download failed: %v", err)
		}
		if string(resp.Body) != "h3-config-ok" {
			t.Fatalf("body = %q, want h3-config-ok", resp.Body)
		}
		dl.tlsClient.mu.RLock()
		defer dl.tlsClient.mu.RUnlock()
		if len(dl.tlsClient.pool) != 1 {
			t.Fatalf("pool size = %d, want 1", len(dl.tlsClient.pool))
		}
		for k := range dl.tlsClient.pool {
			if k.enableH3 {
				t.Fatalf("expected DisableHTTP2 client enableH3=false, got %+v", k)
			}
		}
	})

	t.Run("disable_http2_with_enable_http3_rejects_h3_only_alpn_eagerly", func(t *testing.T) {
		dl := NewDownloader(
			WithEnableHTTP3(true),
			WithDisableHTTP2(true),
			WithCustomFingerprint(CustomFingerprint{
				JA3:           testChromeJA3,
				ALPNProtocols: []string{"h3"},
			}),
		)
		defer dl.Close()
		if !errors.Is(dl.Err(), ErrInvalidFingerprint) {
			t.Fatalf("Downloader.Err() = %v, want ErrInvalidFingerprint", dl.Err())
		}
		_, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/"),
		})
		if !errors.Is(err, ErrInvalidFingerprint) {
			t.Fatalf("Download() err = %v, want ErrInvalidFingerprint", err)
		}
	})

	t.Run("proxy_schemes_guarded_cleanly", func(t *testing.T) {
		dl := NewDownloader(WithEnableHTTP3(true), WithRootCAs(roots))
		defer dl.Close()

		cases := []struct {
			name     string
			proxyURL string
			wantH3   bool
		}{
			{"http_proxy", "http://127.0.0.1:8080", false},
			{"https_proxy", "https://127.0.0.1:8443", false},
			{"socks4_proxy", "socks4://127.0.0.1:1080", false},
			{"socks5_proxy", "socks5://127.0.0.1:1080", true},
			{"socks5h_proxy", "socks5h://user:pass@127.0.0.1:1080", true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				client, _, release, err := dl.tlsClient.getClient(
					ProfileChrome150,
					&anansi.ProxyEndpoint{URL: tc.proxyURL},
					"",
					"",
					"example.com",
					"",
				)
				if err != nil {
					t.Fatalf("getClient(%s) failed: %v", tc.proxyURL, err)
				}
				if client == nil {
					t.Fatalf("getClient(%s) returned nil client", tc.proxyURL)
				}
				release()
				proxyKey, _, _, _, err := resolveProxyKey(&anansi.ProxyEndpoint{URL: tc.proxyURL})
				if err != nil {
					t.Fatalf("resolveProxyKey: %v", err)
				}
				dl.tlsClient.mu.RLock()
				_, found := dl.tlsClient.pool[tlsClientKey{
					profileKey: ProfileChrome150.TLSClientKey,
					proxyKey:   proxyKey,
					enableH3:   tc.wantH3,
				}]
				dl.tlsClient.mu.RUnlock()
				if !found {
					t.Fatalf("expected pool key with enableH3=%v for proxy %q", tc.wantH3, tc.proxyURL)
				}
			})
		}
	})

	t.Run("safe_dialer_fails_closed", func(t *testing.T) {
		dl := NewDownloader(WithEnableHTTP3(true), WithSafeDialer(anansi.NewSafeDialer()))
		defer dl.Close()
		if !errors.Is(dl.Err(), ErrInvalidConfig) {
			t.Fatalf("Downloader.Err() = %v, want ErrInvalidConfig", dl.Err())
		}
	})

	t.Run("target_ip_disables_h3_and_constructs_cleanly", func(t *testing.T) {
		dl := NewDownloader(WithEnableHTTP3(true), WithInsecureSkipVerify(true))
		defer dl.Close()
		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("https://target-ip.example:" + srvURL.Port() + "/"),
			TargetIP: "127.0.0.1",
		})
		if err != nil {
			t.Fatalf("TargetIP + EnableHTTP3 Download failed: %v", err)
		}
		if string(resp.Body) != "h3-config-ok" {
			t.Fatalf("body = %q, want h3-config-ok", resp.Body)
		}
		dl.tlsClient.mu.RLock()
		defer dl.tlsClient.mu.RUnlock()
		for k := range dl.tlsClient.pool {
			if k.enableH3 {
				t.Fatalf("expected TargetIP client enableH3=false, got %+v", k)
			}
		}
	})

	t.Run("insecure_skip_verify_enables_h3_cleanly", func(t *testing.T) {
		dl := NewDownloader(WithEnableHTTP3(true), WithInsecureSkipVerify(true))
		defer dl.Close()
		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/"),
		})
		if err != nil {
			t.Fatalf("InsecureSkipVerify + EnableHTTP3 Download failed: %v", err)
		}
		if string(resp.Body) != "h3-config-ok" {
			t.Fatalf("body = %q, want h3-config-ok", resp.Body)
		}
		dl.tlsClient.mu.RLock()
		defer dl.tlsClient.mu.RUnlock()
		for k := range dl.tlsClient.pool {
			if !k.enableH3 {
				t.Fatalf("expected InsecureSkipVerify client enableH3=true, got %+v", k)
			}
		}
	})
}
