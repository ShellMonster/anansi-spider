package anansi_test

import (
	"compress/gzip"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestHTTPDownloaderKeepAliveReuse(t *testing.T) {
	var newConns atomic.Int64
	bodyPayload := strings.Repeat("a", 8<<10)

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, bodyPayload)
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	dl := anansi.NewHTTPDownloader(anansi.WithMaxBodyBytes(16 << 10))
	defer dl.Close()

	ctx := context.Background()
	for i := range 20 {
		resp, err := dl.Download(ctx, &anansi.Attempt{
			Request:    anansi.NewRequest(srv.URL + "/page"),
			AttemptNum: 1,
		})
		if err != nil {
			t.Fatalf("request %d failed: %v", i, err)
		}
		if resp.StatusCode != http.StatusOK || len(resp.Body) != len(bodyPayload) {
			t.Fatalf("request %d unexpected response: status=%d len=%d", i, resp.StatusCode, len(resp.Body))
		}
	}

	if got := newConns.Load(); got != 1 {
		t.Fatalf("expected 1 reused keep-alive TCP connection, got %d new connections", got)
	}
}

func TestHTTPDownloaderMaxBodyBytesFailAndTruncate(t *testing.T) {
	var newConns atomic.Int64
	payload := strings.Repeat("x", 4096) // well under 64KB drain window

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/small" {
			_, _ = io.WriteString(w, "ok")
			return
		}
		_, _ = io.WriteString(w, payload)
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	// Default mode: fail on exceed and close body immediately without draining
	// so a slow-drip tarpit cannot stall worker teardown.
	dlFail := anansi.NewHTTPDownloader(anansi.WithMaxBodyBytes(1024))
	defer dlFail.Close()

	ctx := context.Background()
	_, err := dlFail.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(srv.URL + "/large")})
	if err == nil {
		t.Fatal("expected BodyTooLargeError, got nil")
	}
	if !errors.Is(err, anansi.ErrBodyTooLarge) {
		t.Fatalf("expected errors.Is(err, ErrBodyTooLarge), got %v", err)
	}
	var btl *anansi.BodyTooLargeError
	if !errors.As(err, &btl) || btl.Limit != 1024 {
		t.Fatalf("expected *BodyTooLargeError{Limit: 1024}, got %T (%v)", err, err)
	}

	// Follow-up small request must still succeed cleanly on a fresh connection.
	resp, err := dlFail.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(srv.URL + "/small")})
	if err != nil || resp.Text() != "ok" {
		t.Fatalf("follow-up request failed: resp=%+v err=%v", resp, err)
	}
	if got := newConns.Load(); got < 2 {
		t.Fatalf("expected BodyTooLargeError to close connection without draining (newConns>=2), got %d", got)
	}

	// Truncate mode: succeeds with exact MaxBodyBytes prefix.
	dlTrunc := anansi.NewHTTPDownloader(
		anansi.WithMaxBodyBytes(512),
		anansi.WithTruncateOnMaxBody(true),
	)
	defer dlTrunc.Close()

	truncResp, err := dlTrunc.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(srv.URL + "/large")})
	if err != nil {
		t.Fatalf("truncate mode failed: %v", err)
	}
	if len(truncResp.Body) != 512 {
		t.Fatalf("expected truncated body len=512, got %d", len(truncResp.Body))
	}
}

func TestHTTPDownloaderBodyStream(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/gzip" {
			w.Header().Set("Content-Encoding", "gzip")
			gz := gzip.NewWriter(w)
			_, _ = io.WriteString(gz, "streamed-gzip-payload")
			_ = gz.Close()
			return
		}
		_, _ = io.WriteString(w, "streamed-plain-payload")
	}))
	defer srv.Close()

	dl := anansi.NewHTTPDownloader()
	defer dl.Close()

	// Plain stream mode.
	req := anansi.NewRequest(srv.URL+"/plain", anansi.WithBodyMode(anansi.BodyStream), anansi.WithTimeout(5*time.Second))
	resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
	if err != nil {
		t.Fatalf("BodyStream download failed: %v", err)
	}
	if len(resp.Body) != 0 {
		t.Fatalf("expected empty resp.Body in BodyStream mode, got %d bytes", len(resp.Body))
	}
	if resp.BodyStream == nil {
		t.Fatal("expected non-nil resp.BodyStream")
	}
	data, err := io.ReadAll(resp.BodyStream)
	if err != nil {
		t.Fatalf("read BodyStream failed: %v", err)
	}
	if string(data) != "streamed-plain-payload" {
		t.Fatalf("BodyStream data = %q, want streamed-plain-payload", string(data))
	}
	if err := resp.Close(); err != nil {
		t.Fatalf("resp.Close failed: %v", err)
	}

	// Gzipped stream mode with explicit Accept-Encoding: gzip.
	gzReq := anansi.NewRequest(
		srv.URL+"/gzip",
		anansi.WithBodyMode(anansi.BodyStream),
		anansi.WithHeader("Accept-Encoding", "gzip"),
	)
	gzResp, err := dl.Download(context.Background(), &anansi.Attempt{Request: gzReq})
	if err != nil {
		t.Fatalf("gzip BodyStream download failed: %v", err)
	}
	defer gzResp.Close()
	gzData, err := io.ReadAll(gzResp.BodyStream)
	if err != nil {
		t.Fatalf("read gzip BodyStream failed: %v", err)
	}
	if string(gzData) != "streamed-gzip-payload" {
		t.Fatalf("gzip BodyStream data = %q, want streamed-gzip-payload", string(gzData))
	}
}

func TestHTTPDownloaderGzipTransparent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Type", "text/plain")
		gz := gzip.NewWriter(w)
		_, _ = io.WriteString(gz, "hello compressed world")
		_ = gz.Close()
	}))
	defer srv.Close()

	dl := anansi.NewHTTPDownloader()
	defer dl.Close()

	// Case 1: No explicit Accept-Encoding (stdlib auto-gzip).
	resp1, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL),
	})
	if err != nil {
		t.Fatalf("auto-gzip download failed: %v", err)
	}
	if resp1.Text() != "hello compressed world" {
		t.Fatalf("auto-gzip body = %q, want %q", resp1.Text(), "hello compressed world")
	}

	// Case 2: Explicit Accept-Encoding: gzip (downloader transparently decompresses).
	resp2, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL, anansi.WithHeader("Accept-Encoding", "gzip")),
	})
	if err != nil {
		t.Fatalf("explicit-gzip download failed: %v", err)
	}
	if resp2.Text() != "hello compressed world" {
		t.Fatalf("explicit-gzip body = %q, want %q", resp2.Text(), "hello compressed world")
	}
	if ce := resp2.Headers.Get("Content-Encoding"); ce != "" {
		t.Fatalf("expected Content-Encoding stripped after decompression, got %q", ce)
	}
}

func TestHTTPDownloaderBodylessAndEmptyChunkedGzip(t *testing.T) {
	var newConns atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/head":
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Length", "1234")
			w.WriteHeader(http.StatusOK)
		case "/204":
			w.Header().Set("Content-Encoding", "gzip")
			w.WriteHeader(http.StatusNoContent)
		case "/304":
			w.Header().Set("Content-Encoding", "gzip")
			w.WriteHeader(http.StatusNotModified)
		case "/empty-cl":
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Length", "0")
			w.WriteHeader(http.StatusOK)
		case "/empty-chunked":
			w.Header().Set("Content-Encoding", "gzip")
			w.WriteHeader(http.StatusOK)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
		case "/corrupt-gzip":
			w.Header().Set("Content-Encoding", "gzip")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "not-valid-gzip")
		default:
			_, _ = io.WriteString(w, "ok")
		}
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	dl := anansi.NewHTTPDownloader()
	defer dl.Close()

	cases := []struct {
		name       string
		method     string
		path       string
		wantStatus int
	}{
		{name: "HEAD", method: http.MethodHead, path: "/head", wantStatus: http.StatusOK},
		{name: "204", method: http.MethodGet, path: "/204", wantStatus: http.StatusNoContent},
		{name: "304", method: http.MethodGet, path: "/304", wantStatus: http.StatusNotModified},
		{name: "ContentLength0", method: http.MethodGet, path: "/empty-cl", wantStatus: http.StatusOK},
		{name: "EmptyChunked", method: http.MethodGet, path: "/empty-chunked", wantStatus: http.StatusOK},
	}

	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.name+"/Buffered", func(t *testing.T) {
			req := anansi.NewRequest(
				srv.URL+tc.path,
				anansi.WithMethod(tc.method),
				anansi.WithHeader("Accept-Encoding", "gzip"),
			)
			resp, err := dl.Download(ctx, &anansi.Attempt{Request: req})
			if err != nil {
				t.Fatalf("buffered %s failed: %v", tc.name, err)
			}
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.wantStatus)
			}
			if len(resp.Body) != 0 {
				t.Fatalf("expected empty body, got %d bytes", len(resp.Body))
			}
		})

		t.Run(tc.name+"/BodyStream", func(t *testing.T) {
			req := anansi.NewRequest(
				srv.URL+tc.path,
				anansi.WithMethod(tc.method),
				anansi.WithHeader("Accept-Encoding", "gzip"),
				anansi.WithBodyMode(anansi.BodyStream),
			)
			resp, err := dl.Download(ctx, &anansi.Attempt{Request: req})
			if err != nil {
				t.Fatalf("stream %s failed: %v", tc.name, err)
			}
			defer resp.Close()
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.wantStatus)
			}
			if resp.BodyStream == nil {
				t.Fatal("expected non-nil BodyStream")
			}
			data, err := io.ReadAll(resp.BodyStream)
			if err != nil {
				t.Fatalf("read BodyStream failed: %v", err)
			}
			if len(data) != 0 {
				t.Fatalf("expected empty stream, got %d bytes", len(data))
			}
			if err := resp.Close(); err != nil {
				t.Fatalf("resp.Close failed: %v", err)
			}
		})
	}

	// Verify connection was cleanly kept alive across all bodyless/0-byte-chunked requests.
	resp, err := dl.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(srv.URL + "/ok")})
	if err != nil || resp.Text() != "ok" {
		t.Fatalf("follow-up request failed: resp=%+v err=%v", resp, err)
	}
	if got := newConns.Load(); got != 1 {
		t.Fatalf("expected 1 reused keep-alive connection, got %d", got)
	}

	// Corrupt non-empty gzip payload must still return an error in both modes.
	for _, mode := range []anansi.BodyMode{anansi.BodyBuffered, anansi.BodyStream} {
		req := anansi.NewRequest(
			srv.URL+"/corrupt-gzip",
			anansi.WithHeader("Accept-Encoding", "gzip"),
			anansi.WithBodyMode(mode),
		)
		if _, err := dl.Download(ctx, &anansi.Attempt{Request: req}); err == nil {
			t.Fatalf("expected error for corrupt gzip payload in mode %v, got nil", mode)
		}
	}
}

func TestHTTPDownloaderProxyRoutingAndIdleCleanup(t *testing.T) {
	var proxyHits atomic.Int64
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.Header().Set("X-Via-Proxy", "proxy-1")
		_, _ = io.WriteString(w, "proxied:"+r.Host+r.URL.Path)
	}))
	defer proxySrv.Close()

	dl := anansi.NewHTTPDownloader(
		anansi.WithProxyTransportTTL(50*time.Millisecond),
		anansi.WithProxyCleanupInterval(20*time.Millisecond),
	)
	defer dl.Close()

	proxy := &anansi.ProxyEndpoint{
		ID:  "p1",
		URL: proxySrv.URL,
	}

	for range 3 {
		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("http://origin.example/test"),
			Proxy:   proxy,
		})
		if err != nil {
			t.Fatalf("proxied download failed: %v", err)
		}
		if resp.Headers.Get("X-Via-Proxy") != "proxy-1" {
			t.Fatalf("expected X-Via-Proxy header, got %+v", resp.Headers)
		}
		if resp.Text() != "proxied:origin.example/test" {
			t.Fatalf("unexpected proxied body: %q", resp.Text())
		}
	}

	if proxyHits.Load() != 3 {
		t.Fatalf("expected 3 proxy hits, got %d", proxyHits.Load())
	}
	if dl.ProxyTransportCount() != 1 {
		t.Fatalf("expected 1 cached proxy transport, got %d", dl.ProxyTransportCount())
	}

	// Wait past ProxyTransportTTL and prune.
	time.Sleep(70 * time.Millisecond)
	evicted := dl.PruneIdleTransports()
	if evicted != 1 || dl.ProxyTransportCount() != 0 {
		t.Fatalf("expected 1 evicted transport and 0 remaining, got evicted=%d count=%d", evicted, dl.ProxyTransportCount())
	}
}

func TestHTTPDownloaderTargetIPDirectDialing(t *testing.T) {
	// 1. Plain HTTP: virtual host dialed directly via TargetIP 127.0.0.1 while preserving Host header.
	var gotHost string
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		_, _ = io.WriteString(w, "http-direct-ok")
	}))
	defer httpSrv.Close()

	parsedHTTP, err := url.Parse(httpSrv.URL)
	if err != nil {
		t.Fatal(err)
	}

	dlHTTP := anansi.NewHTTPDownloader()
	defer dlHTTP.Close()

	resp, err := dlHTTP.Download(context.Background(), &anansi.Attempt{
		Request:  anansi.NewRequest("http://virtual.anansi.invalid:" + parsedHTTP.Port() + "/hello"),
		TargetIP: "127.0.0.1",
	})
	if err != nil {
		t.Fatalf("HTTP TargetIP download failed: %v", err)
	}
	if resp.Text() != "http-direct-ok" {
		t.Fatalf("unexpected HTTP body: %q", resp.Text())
	}
	wantHost := "virtual.anansi.invalid:" + parsedHTTP.Port()
	if gotHost != wantHost {
		t.Fatalf("server saw Host=%q, want %q", gotHost, wantHost)
	}

	// 2. HTTPS: httptest.NewTLSServer cert includes DNSName "example.com".
	// Dialing https://example.com:<port> with TargetIP 127.0.0.1 verifies SNI & TLS ServerName.
	var gotSNI, gotTLSHost string
	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTLSHost = r.Host
		if r.TLS != nil {
			gotSNI = r.TLS.ServerName
		}
		_, _ = io.WriteString(w, "tls-direct-ok")
	}))
	defer tlsSrv.Close()

	parsedTLS, err := url.Parse(tlsSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	tlsCfg := tlsSrv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()

	dlTLS := anansi.NewHTTPDownloader(anansi.WithTLSConfig(tlsCfg))
	defer dlTLS.Close()

	tlsResp, err := dlTLS.Download(context.Background(), &anansi.Attempt{
		Request:  anansi.NewRequest("https://example.com:" + parsedTLS.Port() + "/secure"),
		TargetIP: "127.0.0.1",
	})
	if err != nil {
		t.Fatalf("HTTPS TargetIP download failed: %v", err)
	}
	if tlsResp.Text() != "tls-direct-ok" {
		t.Fatalf("unexpected TLS body: %q", tlsResp.Text())
	}
	if gotSNI != "example.com" {
		t.Fatalf("TLS ServerName (SNI) = %q, want example.com", gotSNI)
	}
	if gotTLSHost != "example.com:"+parsedTLS.Port() {
		t.Fatalf("TLS Host header = %q, want example.com:%s", gotTLSHost, parsedTLS.Port())
	}
}

func TestHTTPDownloaderTargetIPCrossHostRedirect(t *testing.T) {
	var hitsA, hitsB atomic.Int64
	var gotHostB string

	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitsB.Add(1)
		gotHostB = r.Host
		_, _ = io.WriteString(w, "reached-server-b")
	}))
	defer srvB.Close()

	var redirectTarget atomic.Value
	redirectTarget.Store(srvB.URL + "/dest")

	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitsA.Add(1)
		if r.URL.Path == "/start" {
			http.Redirect(w, r, redirectTarget.Load().(string), http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srvA.Close()

	parsedA, err := url.Parse(srvA.URL)
	if err != nil {
		t.Fatal(err)
	}
	parsedB, err := url.Parse(srvB.URL)
	if err != nil {
		t.Fatal(err)
	}

	dl := anansi.NewHTTPDownloader()
	defer dl.Close()

	// 1. Cross-host redirect with host:port TargetIP bound to origin.anansi.invalid
	// must NOT misroute the redirect to serverB back to serverA.
	resp, err := dl.Download(context.Background(), &anansi.Attempt{
		Request:  anansi.NewRequest("http://origin.anansi.invalid:80/start"),
		TargetIP: parsedA.Host,
	})
	if err != nil {
		t.Fatalf("cross-host redirect download failed: %v", err)
	}
	if resp.Text() != "reached-server-b" {
		t.Fatalf("body = %q, want reached-server-b", resp.Text())
	}
	if resp.URL != srvB.URL+"/dest" {
		t.Fatalf("final URL = %q, want %q", resp.URL, srvB.URL+"/dest")
	}
	if gotHostB != parsedB.Host {
		t.Fatalf("server B saw Host=%q, want %q", gotHostB, parsedB.Host)
	}
	if hitsA.Load() != 1 || hitsB.Load() != 1 {
		t.Fatalf("expected hitsA=1 hitsB=1, got hitsA=%d hitsB=%d", hitsA.Load(), hitsB.Load())
	}

	// 2. Cross-host redirect with bare IP TargetIP ("127.0.0.1") redirecting to an IPv6
	// serverB ("[::1]:<port>"): if TargetIP were erroneously applied to the redirect host,
	// dialing 127.0.0.1:<portB> would fail with connection refused.
	if ln6, err6 := net.Listen("tcp6", "[::1]:0"); err6 == nil {
		var hitsB6 atomic.Int64
		srvB6 := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hitsB6.Add(1)
			_, _ = io.WriteString(w, "reached-server-b-v6")
		}))
		srvB6.Listener = ln6
		srvB6.Start()
		defer srvB6.Close()

		redirectTarget.Store(srvB6.URL + "/dest6")
		resp6, err := dl.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("http://origin.anansi.invalid:" + parsedA.Port() + "/start"),
			TargetIP: "127.0.0.1",
		})
		if err != nil {
			t.Fatalf("cross-host IPv4->IPv6 redirect failed: %v", err)
		}
		if resp6.Text() != "reached-server-b-v6" || hitsB6.Load() != 1 {
			t.Fatalf("unexpected IPv6 redirect result: body=%q hitsB6=%d", resp6.Text(), hitsB6.Load())
		}
	}

	// 3. Same-host redirect (case-insensitive hostname) MUST still use TargetIP.
	srvSame := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/step1" {
			_, port, _ := net.SplitHostPort(r.Host)
			http.Redirect(w, r, "http://ORIGIN.ANANSI.INVALID:"+port+"/step2", http.StatusFound)
			return
		}
		_, _ = io.WriteString(w, "same-host-ok")
	}))
	defer srvSame.Close()
	parsedSame, err := url.Parse(srvSame.URL)
	if err != nil {
		t.Fatal(err)
	}

	sameResp, err := dl.Download(context.Background(), &anansi.Attempt{
		Request:  anansi.NewRequest("http://origin.anansi.invalid:" + parsedSame.Port() + "/step1"),
		TargetIP: "127.0.0.1",
	})
	if err != nil {
		t.Fatalf("same-host redirect with TargetIP failed: %v", err)
	}
	if sameResp.Text() != "same-host-ok" {
		t.Fatalf("same-host redirect body = %q, want same-host-ok", sameResp.Text())
	}
}

func TestHTTPDownloaderTargetIPIPv6Literal(t *testing.T) {
	ln, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}

	var gotHost string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		_, _ = io.WriteString(w, "ipv6-direct-ok")
	}))
	srv.Listener = ln
	srv.Start()
	defer srv.Close()

	parsed, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	dl := anansi.NewHTTPDownloader()
	defer dl.Close()

	for _, targetIP := range []string{"::1", "[::1]"} {
		t.Run("TargetIP="+targetIP, func(t *testing.T) {
			gotHost = ""
			resp, err := dl.Download(context.Background(), &anansi.Attempt{
				Request:  anansi.NewRequest("http://ipv6.anansi.invalid:" + parsed.Port() + "/ping"),
				TargetIP: targetIP,
			})
			if err != nil {
				t.Fatalf("Download with TargetIP=%q failed: %v", targetIP, err)
			}
			if resp.Text() != "ipv6-direct-ok" {
				t.Fatalf("body = %q, want ipv6-direct-ok", resp.Text())
			}
			wantHost := "ipv6.anansi.invalid:" + parsed.Port()
			if gotHost != wantHost {
				t.Fatalf("Host = %q, want %q", gotHost, wantHost)
			}
		})
	}
}

func TestHTTPDownloaderCookieSession(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/login" {
			http.SetCookie(w, &http.Cookie{Name: "sid", Value: "secret-42", Path: "/"})
			_, _ = io.WriteString(w, "logged-in")
			return
		}
		c, err := r.Cookie("sid")
		if err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = io.WriteString(w, "cookie="+c.Value)
	}))
	defer srv.Close()

	dl := anansi.NewHTTPDownloader(anansi.WithCookies(true))
	defer dl.Close()

	ctx := context.Background()
	if _, err := dl.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(srv.URL + "/login")}); err != nil {
		t.Fatalf("login failed: %v", err)
	}
	resp, err := dl.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(srv.URL + "/profile")})
	if err != nil {
		t.Fatalf("profile failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK || resp.Text() != "cookie=secret-42" {
		t.Fatalf("unexpected cookie response: status=%d body=%q", resp.StatusCode, resp.Text())
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

	h1 := http.Header{"Retry-After": []string{"120"}}
	if d, ok := anansi.ParseRetryAfter(h1, now); !ok || d != 120*time.Second {
		t.Fatalf("delta-seconds = (%v, %v), want (120s, true)", d, ok)
	}

	hZero := http.Header{"Retry-After": []string{"0"}}
	if d, ok := anansi.ParseRetryAfter(hZero, now); !ok || d != 0 {
		t.Fatalf("zero delta = (%v, %v), want (0s, true)", d, ok)
	}

	futureDate := now.Add(45 * time.Second).UTC().Format(http.TimeFormat)
	hDate := http.Header{"Retry-After": []string{futureDate}}
	if d, ok := anansi.ParseRetryAfter(hDate, now); !ok || d != 45*time.Second {
		t.Fatalf("http-date future = (%v, %v), want (45s, true)", d, ok)
	}

	pastDate := now.Add(-10 * time.Second).UTC().Format(http.TimeFormat)
	hPast := http.Header{"Retry-After": []string{pastDate}}
	if d, ok := anansi.ParseRetryAfter(hPast, now); !ok || d != 0 {
		t.Fatalf("http-date past = (%v, %v), want (0s, true)", d, ok)
	}

	// Overflowing delta-seconds must clamp to math.MaxInt64 and never become negative.
	maxSecs := math.MaxInt64 / int64(time.Second)
	hExactMax := http.Header{"Retry-After": []string{strconv.FormatInt(maxSecs, 10)}}
	if d, ok := anansi.ParseRetryAfter(hExactMax, now); !ok || d != time.Duration(maxSecs)*time.Second || d <= 0 {
		t.Fatalf("exact max delta = (%v, %v), want (%v, true)", d, ok, time.Duration(maxSecs)*time.Second)
	}

	for _, huge := range []string{
		"1745000000000",
		strconv.FormatInt(maxSecs+1, 10),
		strconv.FormatInt(math.MaxInt64, 10),
		"99999999999999999999999999999",
	} {
		hHuge := http.Header{"Retry-After": []string{huge}}
		d, ok := anansi.ParseRetryAfter(hHuge, now)
		if !ok {
			t.Fatalf("huge Retry-After %q returned ok=false, want true", huge)
		}
		if d < 0 || d != time.Duration(math.MaxInt64) {
			t.Fatalf("huge Retry-After %q = %v, want %v (non-negative)", huge, d, time.Duration(math.MaxInt64))
		}
	}

	for _, bad := range []http.Header{
		nil,
		{},
		{"Retry-After": []string{""}},
		{"Retry-After": []string{"-10"}},
		{"Retry-After": []string{"-99999999999999999999999999999"}},
		{"Retry-After": []string{"not-a-date"}},
	} {
		if d, ok := anansi.ParseRetryAfter(bad, now); ok {
			t.Fatalf("expected invalid Retry-After %v to return ok=false, got (%v, true)", bad, d)
		}
	}
}

func TestUserAgentMiddleware(t *testing.T) {
	agents := []string{"AgentA/1.0", "AgentB/2.0", "AgentC/3.0"}
	var got []string
	var mu sync.Mutex

	base := func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		mu.Lock()
		got = append(got, attempt.Request.Headers.Get("User-Agent"))
		mu.Unlock()
		return &anansi.Response{StatusCode: http.StatusOK}, nil
	}

	fn := anansi.Chain(base, anansi.UserAgentMiddleware(agents))
	for range 4 {
		_, err := fn(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://example.com")})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
	}
	// Explicit User-Agent must be preserved.
	_, err := fn(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com", anansi.WithHeader("User-Agent", "Custom/9.9")),
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	want := []string{"AgentA/1.0", "AgentB/2.0", "AgentC/3.0", "AgentA/1.0", "Custom/9.9"}
	if !slices.Equal(got, want) {
		t.Fatalf("User-Agents = %v, want %v", got, want)
	}
}

func TestMemoryResponseCacheMiddlewareDeterministicTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		base := func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			n := calls.Add(1)
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
				Headers:    http.Header{"X-Call": []string{strings.Repeat("x", int(n))}},
				Body:       []byte("cached-body"),
			}, nil
		}

		cached := anansi.Chain(base, anansi.MemoryResponseCacheMiddleware(10*time.Second))

		// First call: cache miss.
		r1, err := cached(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("HTTPS://Example.COM:443/items?b=2&a=1"),
		})
		if err != nil || r1.FromCache || calls.Load() != 1 {
			t.Fatalf("first call expected miss: resp=%+v err=%v calls=%d", r1, err, calls.Load())
		}

		// Second call with canonically equivalent URL within TTL: cache hit.
		time.Sleep(5 * time.Second)
		r2, err := cached(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/items?a=1&b=2#frag"),
		})
		if err != nil || !r2.FromCache || calls.Load() != 1 {
			t.Fatalf("second call expected cache hit: resp=%+v err=%v calls=%d", r2, err, calls.Load())
		}
		// Mutating r2.Body must not corrupt cached entry.
		r2.Body[0] = 'Z'

		r3, err := cached(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/items?a=1&b=2"),
		})
		if err != nil || !r3.FromCache || r3.Text() != "cached-body" {
			t.Fatalf("expected isolated cached body, got %q (fromCache=%v)", r3.Text(), r3.FromCache)
		}

		// Advance past TTL: cache expires and re-fetches.
		time.Sleep(6 * time.Second)
		r4, err := cached(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/items?a=1&b=2"),
		})
		if err != nil || r4.FromCache || calls.Load() != 2 {
			t.Fatalf("expected cache miss after TTL: fromCache=%v calls=%d err=%v", r4.FromCache, calls.Load(), err)
		}

		// BodyStream requests must bypass cache.
		rStream, err := cached(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/items?a=1&b=2", anansi.WithBodyMode(anansi.BodyStream)),
		})
		if err != nil || rStream.FromCache || calls.Load() != 3 {
			t.Fatalf("expected BodyStream to bypass cache: fromCache=%v calls=%d err=%v", rStream.FromCache, calls.Load(), err)
		}
	})
}

func TestResponseHelpers(t *testing.T) {
	htmlBody := `<!doctype html>
<html>
<body>
<!-- <a href="/commented">ignored</a> -->
<article data-href="/not-anchor">
  <A HREF="/products/1?a=1&amp;b=2" title="price > 10">Item 1</A>
  <a class="nav" href='../about'>About</a>
  <a href=https://other.example/x>External</a>
  <img src="/img/logo.png" alt="logo" />
  <span class="price">$19.99</span>
  <span class="price">$29.50</span>
</article>
</body>
</html>`

	resp := &anansi.Response{
		URL:  "https://shop.example/catalog/list.html",
		Body: []byte(htmlBody),
	}

	resolved, err := anansi.ResolveURL(resp, "../detail/42?ref=1")
	if err != nil || resolved != "https://shop.example/detail/42?ref=1" {
		t.Fatalf("ResolveURL = (%q, %v)", resolved, err)
	}
	if _, err := anansi.ResolveURL(nil, "/a"); err == nil {
		t.Fatal("expected error for nil response in ResolveURL")
	}

	prices, err := anansi.RegexFindAll(resp, `\$[0-9]+\.[0-9]{2}`)
	if err != nil || !slices.Equal(prices, []string{"$19.99", "$29.50"}) {
		t.Fatalf("RegexFindAll = (%v, %v)", prices, err)
	}
	first, ok, err := anansi.RegexFindFirst(resp, `\$[0-9]+\.[0-9]{2}`)
	if err != nil || !ok || first != "$19.99" {
		t.Fatalf("RegexFindFirst = (%q, %v, %v)", first, ok, err)
	}
	if _, found, err := anansi.RegexFindFirst(resp, `NO_SUCH_TOKEN`); err != nil || found {
		t.Fatalf("expected no match, got found=%v err=%v", found, err)
	}
	if _, _, err := anansi.RegexFindFirst(resp, `[invalid`); err == nil {
		t.Fatal("expected error for invalid regex")
	}
	sub, ok, err := anansi.RegexFindSubmatch(resp, `\$(\d+)\.(\d+)`)
	if err != nil || !ok || !slices.Equal(sub, []string{"$19.99", "19", "99"}) {
		t.Fatalf("RegexFindSubmatch = (%v, %v, %v)", sub, ok, err)
	}

	hrefs := anansi.ExtractAttrValues(resp, "a", "href")
	wantHrefs := []string{"/products/1?a=1&b=2", "../about", "https://other.example/x"}
	if !slices.Equal(hrefs, wantHrefs) {
		t.Fatalf("ExtractAttrValues(a, href) = %v, want %v", hrefs, wantHrefs)
	}
	imgs := anansi.ExtractAttrValues(resp, "img", "src")
	if !slices.Equal(imgs, []string{"/img/logo.png"}) {
		t.Fatalf("ExtractAttrValues(img, src) = %v, want [/img/logo.png]", imgs)
	}

	links := anansi.ExtractLinks(resp)
	wantLinks := []string{
		"https://shop.example/products/1?a=1&b=2",
		"https://shop.example/about",
		"https://other.example/x",
	}
	if !slices.Equal(links, wantLinks) {
		t.Fatalf("ExtractLinks = %v, want %v", links, wantLinks)
	}
}

func TestHTTPDownloaderWithIdentityMiddlewareAcceptEncodingFiltering(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var seenAcceptEnc []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ae := r.Header.Get("Accept-Encoding")
		mu.Lock()
		seenAcceptEnc = append(seenAcceptEnc, ae)
		mu.Unlock()

		// Simulate a real CDN that picks br/zstd/deflate if advertised, or gzip otherwise.
		lower := strings.ToLower(ae)
		if strings.Contains(lower, "br") || strings.Contains(lower, "zstd") || strings.Contains(lower, "deflate") {
			w.Header().Set("Content-Encoding", "br")
			_, _ = w.Write([]byte{0x0b, 0x02, 0x80, 0x62, 0x72, 0x03}) // raw brotli bytes
			return
		}
		if strings.Contains(lower, "gzip") {
			w.Header().Set("Content-Encoding", "gzip")
			gz := gzip.NewWriter(w)
			_, _ = io.WriteString(gz, "decoded-gzip-ok")
			_ = gz.Close()
			return
		}
		_, _ = io.WriteString(w, "plain-identity-ok")
	}))
	defer srv.Close()

	dl := anansi.NewHTTPDownloader()
	defer dl.Close()

	// 1. Built-in Chrome profile via IdentityMiddleware:
	//    - Attempt.Profile retains full "gzip, deflate, br, zstd" for ext/tls.
	//    - Wire Accept-Encoding sent by HTTPDownloader does NOT advertise br/zstd/deflate
	//      and negotiates + transparently decodes gzip.
	picker := anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome))
	chain := anansi.Chain(dl.Download, anansi.IdentityMiddleware(picker))

	attempt1 := &anansi.Attempt{Request: anansi.NewRequest(srv.URL + "/chrome")}
	resp1, err := chain(context.Background(), attempt1)
	if err != nil {
		t.Fatalf("IdentityMiddleware + HTTPDownloader failed: %v", err)
	}
	if resp1.Text() != "decoded-gzip-ok" {
		t.Fatalf("body = %q, want %q", resp1.Text(), "decoded-gzip-ok")
	}
	if attempt1.Profile == nil {
		t.Fatal("expected attempt1.Profile to be populated")
	}
	if got := attempt1.Profile.Headers["Accept-Encoding"]; got != "gzip, deflate, br, zstd" {
		t.Fatalf("attempt.Profile.Headers[Accept-Encoding] = %q, want %q", got, "gzip, deflate, br, zstd")
	}

	// 2. Caller-explicit Accept-Encoding: identity is preserved verbatim by IdentityMiddleware
	//    and sent verbatim by HTTPDownloader.
	attempt2 := &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL+"/explicit-identity", anansi.WithHeader("Accept-Encoding", "identity")),
	}
	resp2, err := chain(context.Background(), attempt2)
	if err != nil {
		t.Fatalf("caller-explicit identity download failed: %v", err)
	}
	if resp2.Text() != "plain-identity-ok" {
		t.Fatalf("explicit identity body = %q, want %q", resp2.Text(), "plain-identity-ok")
	}

	// 3. RandomUAMiddleware + HTTPDownloader must also never advertise br/zstd/deflate.
	randChain := anansi.Chain(dl.Download, anansi.RandomUAMiddleware(anansi.CategoryChrome, anansi.CategoryFirefox, anansi.CategorySafari, anansi.CategoryEdge))
	attempt3 := &anansi.Attempt{Request: anansi.NewRequest(srv.URL + "/random-ua")}
	resp3, err := randChain(context.Background(), attempt3)
	if err != nil {
		t.Fatalf("RandomUAMiddleware + HTTPDownloader failed: %v", err)
	}
	if resp3.Text() != "decoded-gzip-ok" {
		t.Fatalf("RandomUAMiddleware body = %q, want %q", resp3.Text(), "decoded-gzip-ok")
	}

	// 4. Custom profile with identity only ("br, identity") -> sends "identity".
	identityOnlyPicker := anansi.NewProfilePicker(anansi.WithProfiles(anansi.BrowserProfile{
		Name:    "identity_only",
		UA:      "TestUA/1.0",
		Headers: map[string]string{"Accept-Encoding": "br, zstd, identity"},
	}))
	identityOnlyChain := anansi.Chain(dl.Download, anansi.IdentityMiddleware(identityOnlyPicker))
	attempt4 := &anansi.Attempt{Request: anansi.NewRequest(srv.URL + "/profile-identity")}
	resp4, err := identityOnlyChain(context.Background(), attempt4)
	if err != nil {
		t.Fatalf("identity-only profile download failed: %v", err)
	}
	if resp4.Text() != "plain-identity-ok" {
		t.Fatalf("identity-only profile body = %q, want %q", resp4.Text(), "plain-identity-ok")
	}

	// 5. Custom profile with only unsupported encodings ("br, zstd") -> omitted so stdlib transport negotiates gzip.
	unsupportedOnlyPicker := anansi.NewProfilePicker(anansi.WithProfiles(anansi.BrowserProfile{
		Name:    "br_zstd_only",
		UA:      "TestUA/2.0",
		Headers: map[string]string{"Accept-Encoding": "br, zstd"},
	}))
	unsupportedOnlyChain := anansi.Chain(dl.Download, anansi.IdentityMiddleware(unsupportedOnlyPicker))
	attempt5 := &anansi.Attempt{Request: anansi.NewRequest(srv.URL + "/profile-br-only")}
	resp5, err := unsupportedOnlyChain(context.Background(), attempt5)
	if err != nil {
		t.Fatalf("br-only profile download failed: %v", err)
	}
	if resp5.Text() != "decoded-gzip-ok" {
		t.Fatalf("br-only profile body = %q, want %q", resp5.Text(), "decoded-gzip-ok")
	}

	mu.Lock()
	gotHeaders := slices.Clone(seenAcceptEnc)
	mu.Unlock()

	wantHeaders := []string{"gzip", "identity", "gzip", "identity", "gzip"}
	if !slices.Equal(gotHeaders, wantHeaders) {
		t.Fatalf("wire Accept-Encoding headers = %q, want %q", gotHeaders, wantHeaders)
	}
}

func BenchmarkHTTPDownloader(b *testing.B) {
	payload := []byte(strings.Repeat("anansi-spider-bench-payload-", 512)) // ~14KB
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	dl := anansi.NewHTTPDownloader()
	defer dl.Close()

	ctx := context.Background()
	attempt := &anansi.Attempt{
		Request:    anansi.NewRequest(srv.URL + "/bench"),
		AttemptNum: 1,
	}

	// Warm up keep-alive TCP connection.
	if _, err := dl.Download(ctx, attempt); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		resp, err := dl.Download(ctx, attempt)
		if err != nil {
			b.Fatal(err)
		}
		if len(resp.Body) != len(payload) {
			b.Fatalf("unexpected body len=%d", len(resp.Body))
		}
	}
}

func TestHTTPDownloaderSlowDripTarpitAbortsImmediately(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		switch r.URL.Path {
		case "/tarpit-cl":
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Content-Length", strconv.Itoa(1<<20))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("slow-drip-start!"))
			if flusher != nil {
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
		case "/tarpit-chunked":
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusOK)
			// Write 1 byte past maxBytes (1024), then stall like a 1 B/s tarpit.
			_, _ = w.Write([]byte(strings.Repeat("x", 1025)))
			if flusher != nil {
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
		case "/tarpit-ct":
			w.Header().Set("Content-Type", "video/mp4")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("drip"))
			if flusher != nil {
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	dl := anansi.NewHTTPDownloader(
		anansi.WithRequestTimeout(10*time.Second),
		anansi.WithMaxBodyBytes(1024),
		anansi.WithBlockedContentTypes("video/", "application/pdf", "application/octet-stream"),
	)
	defer dl.Close()

	cases := []struct {
		name    string
		path    string
		wantErr error
	}{
		{name: "ContentLengthExceedsMaxBody", path: "/tarpit-cl", wantErr: anansi.ErrBodyTooLarge},
		{name: "ChunkedExceedsMaxBody", path: "/tarpit-chunked", wantErr: anansi.ErrBodyTooLarge},
		{name: "DisallowedContentType", path: "/tarpit-ct", wantErr: anansi.ErrDisallowedContentType},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			_, err := dl.Download(context.Background(), &anansi.Attempt{
				Request:    anansi.NewRequest(srv.URL + tc.path),
				AttemptNum: 1,
			})
			elapsed := time.Since(start)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Download(%s) err = %v, want %v", tc.path, err, tc.wantErr)
			}
			if elapsed > 1*time.Second {
				t.Fatalf("Download(%s) stalled for %v (expected immediate abort without 64 KiB drain)", tc.path, elapsed)
			}
		})
	}
}

func TestHTTPDownloaderContentTypeGate(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/html":
			w.Header().Set("Content-Type", "Text/HTML; charset=utf-8")
			_, _ = io.WriteString(w, "<html>ok</html>")
		case "/json":
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			_, _ = io.WriteString(w, `{"ok":true}`)
		case "/pdf":
			w.Header().Set("Content-Type", "Application/PDF; name=report.pdf")
			_, _ = io.WriteString(w, "%PDF-1.7")
		case "/bin":
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = io.WriteString(w, "binary")
		case "/none":
			w.Header()["Content-Type"] = nil
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "plain")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx := context.Background()

	// Blocked prefixes reject matching types (buffered & BodyStream), allow others.
	dlBlocked := anansi.NewHTTPDownloader(
		anansi.WithBlockedContentTypes("application/pdf", "video/", "application/octet-stream"),
	)
	defer dlBlocked.Close()

	for _, p := range []string{"/pdf", "/bin"} {
		_, err := dlBlocked.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(srv.URL + p)})
		if !errors.Is(err, anansi.ErrDisallowedContentType) {
			t.Fatalf("blocked Download(%s) err = %v, want ErrDisallowedContentType", p, err)
		}
		var ctErr *anansi.DisallowedContentTypeError
		if !errors.As(err, &ctErr) || ctErr.URL == "" {
			t.Fatalf("expected *DisallowedContentTypeError, got %T (%v)", err, err)
		}
	}
	// BodyStream mode also rejects disallowed Content-Type before returning stream.
	_, err := dlBlocked.Download(ctx, &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL+"/pdf", anansi.WithBodyMode(anansi.BodyStream)),
	})
	if !errors.Is(err, anansi.ErrDisallowedContentType) {
		t.Fatalf("BodyStream blocked Download(/pdf) err = %v, want ErrDisallowedContentType", err)
	}
	for _, p := range []string{"/html", "/json", "/none"} {
		resp, err := dlBlocked.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(srv.URL + p)})
		if err != nil {
			t.Fatalf("allowed Download(%s) unexpected err: %v", p, err)
		}
		_ = resp.Close()
	}

	// Allowed + Blocked combination: block takes precedence over allow.
	dlCombo := anansi.NewHTTPDownloader(
		anansi.WithAllowedContentTypes("text/", "application/"),
		anansi.WithBlockedContentTypes("application/pdf"),
	)
	defer dlCombo.Close()

	for _, p := range []string{"/html", "/json"} {
		resp, err := dlCombo.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(srv.URL + p)})
		if err != nil {
			t.Fatalf("combo allowed Download(%s) unexpected err: %v", p, err)
		}
		_ = resp.Close()
	}
	for _, p := range []string{"/pdf", "/none"} {
		if _, err := dlCombo.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(srv.URL + p)}); !errors.Is(err, anansi.ErrDisallowedContentType) {
			t.Fatalf("combo rejected Download(%s) err = %v, want ErrDisallowedContentType", p, err)
		}
	}
}

func TestHTTPDownloaderRedirectPortStripsCredentials(t *testing.T) {
	ctx := context.Background()

	var targetHeaders atomic.Pointer[http.Header]
	var bounceHeaders atomic.Pointer[http.Header]

	var originURL string
	targetSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/land":
			hdr := r.Header.Clone()
			targetHeaders.Store(&hdr)
			w.WriteHeader(http.StatusOK)
		case "/bounce":
			http.Redirect(w, r, originURL+"/landed-back", http.StatusFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer targetSrv.Close()

	originSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/to-other-port":
			http.Redirect(w, r, targetSrv.URL+"/land", http.StatusFound)
		case "/to-bounce":
			http.Redirect(w, r, targetSrv.URL+"/bounce", http.StatusFound)
		case "/landed-back":
			hdr := r.Header.Clone()
			bounceHeaders.Store(&hdr)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer originSrv.Close()
	originURL = originSrv.URL

	// Trust both self-signed httptest TLS certs by cloning root pool from both.
	tlsCfg := originSrv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tlsCfg.InsecureSkipVerify = true

	dl := anansi.NewHTTPDownloader(anansi.WithTLSConfig(tlsCfg))
	defer dl.Close()

	// Cross-port redirect on identical host (https://127.0.0.1:portA -> https://127.0.0.1:portB)
	// MUST strip Authorization, Cookie, custom auth headers, and Account.Headers.
	acctPool := anansi.NewMemoryAccountPool([]anansi.Account{{
		ID:      "acct-port",
		Headers: http.Header{"X-Account-Custom": []string{"acct-custom-val"}},
	}})
	defer acctPool.Close()

	makeReq := func(path string) *anansi.Request {
		return anansi.NewRequest(
			originSrv.URL+path,
			anansi.WithHeader("Authorization", "Bearer top-secret"),
			anansi.WithHeader("Cookie", "sid=secret-cookie"),
			anansi.WithHeader("X-API-Key", "api-key-123"),
			anansi.WithHeader("X-Custom-Safe", "keep-me"),
		)
	}

	// Execute via Engine + AccountPool so Account.Headers are stamped via accountHeaderKeysMetaKey.
	spider := &funcSpider{
		name:  "redirect-port-test",
		seeds: []*anansi.Request{makeReq("/to-other-port"), makeReq("/to-bounce")},
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
				return nil
			})
		},
	}
	engine := anansi.NewEngine(
		anansi.WithDownloader(dl),
		anansi.WithAccountPool(acctPool),
		anansi.WithConcurrency(1),
		anansi.WithPollInterval(5*time.Millisecond),
	)
	defer engine.Close()
	if err := engine.Run(ctx, spider); err != nil {
		t.Fatalf("engine.Run: %v", err)
	}

	got := targetHeaders.Load()
	if got == nil {
		t.Fatal("target port server never received redirected request")
	}
	for _, secretHdr := range []string{"Authorization", "Cookie", "X-API-Key", "X-Account-Custom"} {
		if v := got.Get(secretHdr); v != "" {
			t.Fatalf("cross-port redirect leaked %s=%q", secretHdr, v)
		}
	}
	if got.Get("X-Custom-Safe") != "keep-me" {
		t.Fatalf("cross-port redirect dropped benign header, got %q", got.Get("X-Custom-Safe"))
	}

	gotBounce := bounceHeaders.Load()
	if gotBounce == nil {
		t.Fatal("origin server never received bounce-back request")
	}
	for _, secretHdr := range []string{"Authorization", "Cookie", "X-API-Key", "X-Account-Custom"} {
		if v := gotBounce.Get(secretHdr); v != "" {
			t.Fatalf("cross-port bounce-back redirect leaked %s=%q", secretHdr, v)
		}
	}
}

func TestHTTPDownloaderCookieJarIsolationAndLRU(t *testing.T) {
	ctx := context.Background()

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if val := r.URL.Query().Get("set"); val != "" {
			http.SetCookie(w, &http.Cookie{Name: "sid", Value: val, Path: "/"})
			_, _ = io.WriteString(w, "set="+val)
			return
		}
		if c, err := r.Cookie("sid"); err == nil {
			_, _ = io.WriteString(w, "sid="+c.Value)
			return
		}
		_, _ = io.WriteString(w, "sid=none")
	}))
	defer origin.Close()

	newForwardProxy := func() *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	}
	proxy1 := newForwardProxy()
	defer proxy1.Close()
	proxy2 := newForwardProxy()
	defer proxy2.Close()

	t.Run("AccountAndProxyIsolation", func(t *testing.T) {
		dl := anansi.NewHTTPDownloader(anansi.WithCookies(true))
		defer dl.Close()

		reqWithAcct := func(rawURL, acctID string) *anansi.Request {
			r := anansi.NewRequest(rawURL)
			if acctID != "" {
				_ = r.SetMeta(anansi.AccountIDMetaKey, acctID)
			}
			return r
		}

		// Direct unauthenticated session persists its own cookie.
		if _, err := dl.Download(ctx, &anansi.Attempt{Request: reqWithAcct(origin.URL+"/?set=direct", "")}); err != nil {
			t.Fatalf("direct login: %v", err)
		}
		// Account A and Account B on direct egress get isolated jars.
		if _, err := dl.Download(ctx, &anansi.Attempt{Request: reqWithAcct(origin.URL+"/?set=acctA", "acct-a")}); err != nil {
			t.Fatalf("acct-a login: %v", err)
		}
		if _, err := dl.Download(ctx, &anansi.Attempt{Request: reqWithAcct(origin.URL+"/?set=acctB", "acct-b")}); err != nil {
			t.Fatalf("acct-b login: %v", err)
		}

		// Proxy 1 vs Proxy 2 without account get isolated jars.
		p1 := &anansi.ProxyEndpoint{ID: "p1", URL: proxy1.URL}
		p2 := &anansi.ProxyEndpoint{ID: "p2", URL: proxy2.URL}
		if _, err := dl.Download(ctx, &anansi.Attempt{Request: reqWithAcct(origin.URL+"/?set=p1", ""), Proxy: p1}); err != nil {
			t.Fatalf("p1 login: %v", err)
		}
		if _, err := dl.Download(ctx, &anansi.Attempt{Request: reqWithAcct(origin.URL+"/?set=p2", ""), Proxy: p2}); err != nil {
			t.Fatalf("p2 login: %v", err)
		}
		// Account A on Proxy 1 is isolated from Account B on Proxy 1 and from (no-acct, Proxy 1).
		if _, err := dl.Download(ctx, &anansi.Attempt{Request: reqWithAcct(origin.URL+"/?set=acctA_p1", "acct-a"), Proxy: p1}); err != nil {
			t.Fatalf("acct-a+p1 login: %v", err)
		}
		if _, err := dl.Download(ctx, &anansi.Attempt{Request: reqWithAcct(origin.URL+"/?set=acctB_p1", "acct-b"), Proxy: p1}); err != nil {
			t.Fatalf("acct-b+p1 login: %v", err)
		}

		checks := []struct {
			acct  string
			proxy *anansi.ProxyEndpoint
			want  string
		}{
			{"", nil, "sid=direct"},
			{"acct-a", nil, "sid=acctA"},
			{"acct-b", nil, "sid=acctB"},
			{"acct-c", nil, "sid=none"},
			{"", p1, "sid=p1"},
			{"", p2, "sid=p2"},
			{"acct-a", p1, "sid=acctA_p1"},
			{"acct-b", p1, "sid=acctB_p1"},
		}
		for _, tc := range checks {
			resp, err := dl.Download(ctx, &anansi.Attempt{Request: reqWithAcct(origin.URL+"/check", tc.acct), Proxy: tc.proxy})
			if err != nil {
				t.Fatalf("check acct=%q proxy=%v: %v", tc.acct, tc.proxy, err)
			}
			if got := resp.Text(); got != tc.want {
				t.Fatalf("cookie isolation mismatch for acct=%q proxy=%v: got %q, want %q", tc.acct, tc.proxy, got, tc.want)
			}
		}
	})

	t.Run("BoundedLRUEviction", func(t *testing.T) {
		dl := anansi.NewHTTPDownloader(
			anansi.WithCookies(true),
			anansi.WithMaxProxyTransports(2),
		)
		defer dl.Close()

		reqWithAcct := func(rawURL, acctID string) *anansi.Request {
			r := anansi.NewRequest(rawURL)
			_ = r.SetMeta(anansi.AccountIDMetaKey, acctID)
			return r
		}

		for _, id := range []string{"a1", "a2", "a3"} {
			if _, err := dl.Download(ctx, &anansi.Attempt{Request: reqWithAcct(origin.URL+"/?set="+id, id)}); err != nil {
				t.Fatalf("set %s: %v", id, err)
			}
			if got := dl.CookieJarCount(); got > 2 {
				t.Fatalf("CookieJarCount = %d, exceeds cap 2", got)
			}
		}

		// a2 and a3 must still be resident; a1 was evicted as LRU.
		resp2, err := dl.Download(ctx, &anansi.Attempt{Request: reqWithAcct(origin.URL+"/check", "a2")})
		if err != nil || resp2.Text() != "sid=a2" {
			t.Fatalf("a2 check = (%v, %v), want sid=a2", resp2, err)
		}
		resp3, err := dl.Download(ctx, &anansi.Attempt{Request: reqWithAcct(origin.URL+"/check", "a3")})
		if err != nil || resp3.Text() != "sid=a3" {
			t.Fatalf("a3 check = (%v, %v), want sid=a3", resp3, err)
		}
		resp1, err := dl.Download(ctx, &anansi.Attempt{Request: reqWithAcct(origin.URL+"/check", "a1")})
		if err != nil || resp1.Text() != "sid=none" {
			t.Fatalf("evicted a1 check = (%v, %v), want sid=none", resp1, err)
		}
	})

	t.Run("CustomCookieJarSharedAsConfigured", func(t *testing.T) {
		customJar, err := cookiejar.New(nil)
		if err != nil {
			t.Fatalf("cookiejar.New: %v", err)
		}
		dl := anansi.NewHTTPDownloader(anansi.WithCookieJar(customJar))
		defer dl.Close()

		r1 := anansi.NewRequest(origin.URL + "/?set=shared")
		_ = r1.SetMeta(anansi.AccountIDMetaKey, "acct-1")
		if _, err := dl.Download(ctx, &anansi.Attempt{Request: r1}); err != nil {
			t.Fatalf("set shared: %v", err)
		}
		r2 := anansi.NewRequest(origin.URL + "/check")
		_ = r2.SetMeta(anansi.AccountIDMetaKey, "acct-2")
		resp, err := dl.Download(ctx, &anansi.Attempt{Request: r2})
		if err != nil || resp.Text() != "sid=shared" {
			t.Fatalf("custom jar check = (%v, %v), want sid=shared", resp, err)
		}
		if dl.CookieJarCount() != 0 {
			t.Fatalf("expected CookieJarCount=0 with custom jar, got %d", dl.CookieJarCount())
		}
	})

	t.Run("ConcurrentRaceStress", func(t *testing.T) {
		dl := anansi.NewHTTPDownloader(
			anansi.WithCookies(true),
			anansi.WithMaxProxyTransports(4),
		)
		defer dl.Close()

		var wg sync.WaitGroup
		for g := range 8 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := range 5 {
					r := anansi.NewRequest(origin.URL + "/?set=" + strconv.Itoa(id))
					_ = r.SetMeta(anansi.AccountIDMetaKey, "acct-"+strconv.Itoa((id+i)%6))
					_, _ = dl.Download(ctx, &anansi.Attempt{Request: r})
				}
			}(g)
		}
		wg.Wait()
		if dl.CookieJarCount() > 4 {
			t.Fatalf("CookieJarCount=%d exceeded cap 4", dl.CookieJarCount())
		}
	})
}
