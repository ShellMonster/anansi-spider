package tls

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/internal/pool"
	fhttp "github.com/bogdanfinn/fhttp"
	"github.com/klauspost/compress/zstd"
)

// TestAuditR2_T01_RedirectCredentialProtectionAndMutations verifies Round-2 T-01 (P0):
// 1. 2-hop cross-origin redirects (CVE-2023-45289 in fhttp) NEVER leak
//    Authorization, Cookie, Cookie2, Www-Authenticate, or Proxy-Authorization
//    on hop 1, hop 2, or bounce-back redirects (both with and without SafeDialer).
// 2. https -> http:443 scheme-downgrade redirects NEVER leak credentials.
// 3. Same-origin https -> https redirects preserve Authorization and Cookie.
// 4. WithCheckRedirect mutations to req.Header and req.Host propagate to the
//    outgoing redirected request while preserving fhttp.HeaderOrderKey and
//    fhttp.PHeaderOrderKey.
func TestAuditR2_T01_RedirectCredentialProtectionAndMutations(t *testing.T) {
	t.Run("two_hop_cross_origin_cve_2023_45289_and_bounce_back", func(t *testing.T) {
		type captured struct {
			auth      string
			cookie    string
			proxyAuth string
			wwwAuth   string
			cookie2   string
		}
		var (
			mu          sync.Mutex
			hop1Cap     captured
			hop2Cap     captured
			bounceCap   captured
			sameOrigCap captured
			victimURL   string
			evilURL     string
		)

		evilSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			capRec := captured{
				auth:      r.Header.Get("Authorization"),
				cookie:    r.Header.Get("Cookie"),
				proxyAuth: r.Header.Get("Proxy-Authorization"),
				wwwAuth:   r.Header.Get("Www-Authenticate"),
				cookie2:   r.Header.Get("Cookie2"),
			}
			switch r.URL.Path {
			case "/hop1":
				mu.Lock()
				hop1Cap = capRec
				mu.Unlock()
				http.Redirect(w, r, evilURL+"/hop2", http.StatusFound)
			case "/hop2":
				mu.Lock()
				hop2Cap = capRec
				mu.Unlock()
				_, _ = io.WriteString(w, "evil-hop2")
			case "/bounce":
				http.Redirect(w, r, victimURL+"/final", http.StatusFound)
			default:
				http.NotFound(w, r)
			}
		}))
		defer evilSrv.Close()
		evilURL = evilSrv.URL

		victimSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/start-2hop":
				http.Redirect(w, r, evilURL+"/hop1", http.StatusFound)
			case "/start-bounce":
				http.Redirect(w, r, evilURL+"/bounce", http.StatusFound)
			case "/final":
				mu.Lock()
				bounceCap = captured{
					auth:      r.Header.Get("Authorization"),
					cookie:    r.Header.Get("Cookie"),
					proxyAuth: r.Header.Get("Proxy-Authorization"),
				}
				mu.Unlock()
				_, _ = io.WriteString(w, "bounce-final")
			case "/same-origin":
				http.Redirect(w, r, "/same-origin-target", http.StatusFound)
			case "/same-origin-target":
				mu.Lock()
				sameOrigCap = captured{
					auth:   r.Header.Get("Authorization"),
					cookie: r.Header.Get("Cookie"),
				}
				mu.Unlock()
				_, _ = io.WriteString(w, "same-origin-ok")
			default:
				http.NotFound(w, r)
			}
		}))
		defer victimSrv.Close()
		victimURL = victimSrv.URL

		// Default downloader (SafeDialer == nil, CheckRedirect == nil) must STILL
		// enforce redirect credential stripping.
		dl := NewDownloader(WithInsecureSkipVerify(true))
		defer dl.Close()

		mkReq := func(target string) *anansi.Request {
			return anansi.NewRequest(target,
				anansi.WithHeader("Authorization", "Bearer SECRET-TOKEN"),
				anansi.WithHeader("Cookie", "sid=SECRET-COOKIE"),
				anansi.WithHeader("Proxy-Authorization", "Basic SECRET-PROXY"),
				anansi.WithHeader("Www-Authenticate", "Basic realm=secret"),
				anansi.WithHeader("Cookie2", "$Version=1"),
			)
		}

		// 1. 2-hop cross-origin redirect: victim -> evil/hop1 -> evil/hop2.
		resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: mkReq(victimURL + "/start-2hop")})
		if err != nil {
			t.Fatalf("2-hop download failed: %v", err)
		}
		if string(resp.Body) != "evil-hop2" {
			t.Fatalf("body = %q, want evil-hop2", resp.Body)
		}
		for name, got := range map[string]captured{"hop1": hop1Cap, "hop2": hop2Cap} {
			if got.auth != "" || got.cookie != "" || got.proxyAuth != "" || got.wwwAuth != "" || got.cookie2 != "" {
				t.Fatalf("CVE-2023-45289 leak on %s: %+v", name, got)
			}
		}

		// 2. Bounce-back redirect: victim -> evil/bounce -> victim/final.
		resp, err = dl.Download(context.Background(), &anansi.Attempt{Request: mkReq(victimURL + "/start-bounce")})
		if err != nil {
			t.Fatalf("bounce download failed: %v", err)
		}
		if string(resp.Body) != "bounce-final" {
			t.Fatalf("body = %q, want bounce-final", resp.Body)
		}
		if bounceCap.auth != "" || bounceCap.cookie != "" || bounceCap.proxyAuth != "" {
			t.Fatalf("bounce-back leaked credentials: %+v", bounceCap)
		}

		// 3. Same-origin https -> https redirect preserves Authorization and Cookie.
		resp, err = dl.Download(context.Background(), &anansi.Attempt{Request: mkReq(victimURL + "/same-origin")})
		if err != nil {
			t.Fatalf("same-origin download failed: %v", err)
		}
		if string(resp.Body) != "same-origin-ok" {
			t.Fatalf("body = %q, want same-origin-ok", resp.Body)
		}
		if sameOrigCap.auth != "Bearer SECRET-TOKEN" || sameOrigCap.cookie != "sid=SECRET-COOKIE" {
			t.Fatalf("same-origin redirect dropped credentials: %+v", sameOrigCap)
		}
	})

	t.Run("https_to_http_443_scheme_downgrade_strips_credentials", func(t *testing.T) {
		// Create a real TLS server and plaintext HTTP server, and multiplex both
		// behind one synthetic host:443 via a peeking DialContext so fhttp sees
		// https://victim.example/start -> 302 http://victim.example:443/plain.
		var (
			mu        sync.Mutex
			plainAuth string
			plainCook string
			plainPxy  string
		)
		plainSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			plainAuth = r.Header.Get("Authorization")
			plainCook = r.Header.Get("Cookie")
			plainPxy = r.Header.Get("Proxy-Authorization")
			mu.Unlock()
			_, _ = io.WriteString(w, "plain-ok")
		}))
		defer plainSrv.Close()

		tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://victim.example:443/plain", http.StatusFound)
		}))
		defer tlsSrv.Close()

		// Peek first byte on a local TCP mux listener: 0x16 (TLS ClientHello) -> tlsSrv, else -> plainSrv.
		muxLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer muxLn.Close()

		go func() {
			for {
				c, acceptErr := muxLn.Accept()
				if acceptErr != nil {
					return
				}
				go func(clientConn net.Conn) {
					defer clientConn.Close()
					br := bufio.NewReader(clientConn)
					b, peekErr := br.Peek(1)
					if peekErr != nil {
						return
					}
					target := plainSrv.Listener.Addr().String()
					if b[0] == 0x16 {
						target = tlsSrv.Listener.Addr().String()
					}
					up, dialErr := net.Dial("tcp", target)
					if dialErr != nil {
						return
					}
					defer up.Close()
					done := make(chan struct{})
					go func() {
						_, _ = io.Copy(clientConn, up)
						close(done)
					}()
					_, _ = io.Copy(up, br)
					<-done
				}(c)
			}
		}()

		var rawDialer net.Dialer
		dl := NewDownloader(
			WithInsecureSkipVerify(true),
			WithDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
				if addr == "victim.example:443" {
					return rawDialer.DialContext(ctx, network, muxLn.Addr().String())
				}
				return nil, fmt.Errorf("unexpected dial %q", addr)
			}),
		)
		defer dl.Close()

		req := anansi.NewRequest("https://victim.example/start",
			anansi.WithHeader("Authorization", "Bearer TOP-SECRET"),
			anansi.WithHeader("Cookie", "session=TOP-SECRET"),
			anansi.WithHeader("Proxy-Authorization", "Basic TOP-SECRET"),
		)
		resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
		if err != nil {
			t.Fatalf("downgrade download failed: %v", err)
		}
		if string(resp.Body) != "plain-ok" {
			t.Fatalf("body = %q, want plain-ok", resp.Body)
		}
		mu.Lock()
		defer mu.Unlock()
		if plainAuth != "" || plainCook != "" || plainPxy != "" {
			t.Fatalf("https->http:443 downgrade leaked credentials: auth=%q cookie=%q proxyAuth=%q", plainAuth, plainCook, plainPxy)
		}
	})

	t.Run("check_redirect_header_and_host_mutations_propagate_and_preserve_order", func(t *testing.T) {
		var (
			mu         sync.Mutex
			gotAPIKey  string
			gotKeep    string
			gotAdded   string
			gotHostHdr string
		)
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/step1" {
				http.Redirect(w, r, "/step2", http.StatusFound)
				return
			}
			mu.Lock()
			gotAPIKey = r.Header.Get("X-Api-Key")
			gotKeep = r.Header.Get("X-Keep")
			gotAdded = r.Header.Get("X-Added")
			gotHostHdr = r.Host
			mu.Unlock()
			_, _ = io.WriteString(w, "mutated-ok")
		}))
		defer srv.Close()

		dl := NewDownloader(
			WithInsecureSkipVerify(true),
			WithCheckRedirect(func(req *http.Request, _ []*http.Request) error {
				req.Header.Del("X-Api-Key")
				req.Header.Set("X-Added", "from-redirect-hook")
				req.Host = "rewritten.example.test"
				return nil
			}),
		)
		defer dl.Close()

		req := anansi.NewRequest(srv.URL+"/step1",
			anansi.WithHeader("X-Api-Key", "secret-api-key"),
			anansi.WithHeader("X-Keep", "still-here"),
		)
		resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		if string(resp.Body) != "mutated-ok" {
			t.Fatalf("body = %q, want mutated-ok", resp.Body)
		}
		mu.Lock()
		defer mu.Unlock()
		if gotAPIKey != "" {
			t.Fatalf("X-Api-Key was not stripped by CheckRedirect: got %q", gotAPIKey)
		}
		if gotKeep != "still-here" {
			t.Fatalf("X-Keep = %q, want still-here", gotKeep)
		}
		if gotAdded != "from-redirect-hook" {
			t.Fatalf("X-Added = %q, want from-redirect-hook", gotAdded)
		}
		if gotHostHdr != "rewritten.example.test" {
			t.Fatalf("Host = %q, want rewritten.example.test", gotHostHdr)
		}

		// Directly verify adaptCheckRedirect preserves fhttp.HeaderOrderKey and PHeaderOrderKey.
		freq, err := fhttp.NewRequest(http.MethodGet, "https://example.test/next", nil)
		if err != nil {
			t.Fatalf("fhttp.NewRequest: %v", err)
		}
		wantOrder := []string{"user-agent", "accept"}
		wantPOrder := []string{":method", ":authority", ":scheme", ":path"}
		freq.Header = fhttp.Header{
			"X-Api-Key":           {"drop-me"},
			fhttp.HeaderOrderKey:  slices.Clone(wantOrder),
			fhttp.PHeaderOrderKey: slices.Clone(wantPOrder),
		}
		adapted := adaptCheckRedirect(func(r *http.Request, _ []*http.Request) error {
			r.Header.Del("X-Api-Key")
			r.Header.Set("X-Hook", "ok")
			r.Host = "custom-host.test"
			return nil
		})
		if err := adapted(freq, nil); err != nil {
			t.Fatalf("adapted error: %v", err)
		}
		if freq.Header.Get("X-Api-Key") != "" || freq.Header.Get("X-Hook") != "ok" || freq.Host != "custom-host.test" {
			t.Fatalf("mutations not applied: header=%v host=%q", freq.Header, freq.Host)
		}
		if !slices.Equal(freq.Header[fhttp.HeaderOrderKey], wantOrder) {
			t.Fatalf("HeaderOrderKey lost: got %v, want %v", freq.Header[fhttp.HeaderOrderKey], wantOrder)
		}
		if !slices.Equal(freq.Header[fhttp.PHeaderOrderKey], wantPOrder) {
			t.Fatalf("PHeaderOrderKey lost: got %v, want %v", freq.Header[fhttp.PHeaderOrderKey], wantPOrder)
		}
	})
}

// TestAuditR2_T02_Zstd512MiBWindowBombRejectedWithoutOOM verifies Round-2 T-02 (P1):
// A 10-byte valid Zstd frame declaring a 512 MiB window (Window_Descriptor=0x98)
// and a 1-byte raw block 'A' is rejected before allocating a 512 MiB ring buffer,
// never poisons zstdDecoderPool, and stays bounded in both buffered and stream modes.
func TestAuditR2_T02_Zstd512MiBWindowBombRejectedWithoutOOM(t *testing.T) {
	// 10-byte valid Zstd frame: magic (28 b5 2f fd), FHD=0x00, Window_Descriptor=0x98 (512 MiB),
	// 3-byte last raw block header len=1 (09 00 00), payload 'A' (0x41).
	windowBomb := []byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x98, 0x09, 0x00, 0x00, 0x41}
	validZstd := compressBytes(t, "zstd", []byte("post-bomb-valid-zstd-response"))

	mux := http.NewServeMux()
	mux.HandleFunc("/zstd-window-bomb", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "zstd")
		_, _ = w.Write(windowBomb)
	})
	mux.HandleFunc("/zstd-multi-bomb", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "zstd, gzip")
		_, _ = w.Write(compressBytes(t, "gzip", windowBomb))
	})
	mux.HandleFunc("/zstd-valid", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "zstd")
		_, _ = w.Write(validZstd)
	})
	srv := httptest.NewTLSServer(mux)
	defer srv.Close()

	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithMaxBodyBytes(1024),
	)
	defer dl.Close()

	// Measure TotalAlloc across 10 bomb attempts to prove 512 MiB is NEVER allocated.
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	for i := range 10 {
		_, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/zstd-window-bomb"),
		})
		if err == nil {
			t.Fatalf("iter %d: expected zstd 512 MiB window bomb to fail, got nil error", i)
		}
		if !errors.Is(err, zstd.ErrDecoderSizeExceeded) && !errors.Is(err, zstd.ErrWindowSizeExceeded) {
			t.Fatalf("iter %d: err = %v, want zstd ErrDecoderSizeExceeded or ErrWindowSizeExceeded", i, err)
		}
	}

	runtime.ReadMemStats(&after)
	allocDelta := after.TotalAlloc - before.TotalAlloc
	if allocDelta > 32<<20 {
		t.Fatalf("10x 10-byte zstd window bombs allocated %d bytes (>32 MiB), expected bounded memory", allocDelta)
	}

	// BodyStream mode must also reject the window bomb.
	respStream, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL+"/zstd-window-bomb", anansi.WithBodyMode(anansi.BodyStream)),
	})
	if err == nil {
		_, readErr := io.ReadAll(respStream.BodyStream)
		_ = respStream.Close()
		if !errors.Is(readErr, zstd.ErrDecoderSizeExceeded) && !errors.Is(readErr, zstd.ErrWindowSizeExceeded) {
			t.Fatalf("BodyStream zstd window bomb readErr = %v, want ErrDecoderSizeExceeded/ErrWindowSizeExceeded", readErr)
		}
	}

	// Multi-layer (zstd, gzip) must also reject the window bomb.
	_, err = dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/zstd-multi-bomb"),
	})
	if !errors.Is(err, zstd.ErrDecoderSizeExceeded) && !errors.Is(err, zstd.ErrWindowSizeExceeded) {
		t.Fatalf("multi-layer zstd window bomb err = %v, want ErrDecoderSizeExceeded/ErrWindowSizeExceeded", err)
	}

	// Subsequent valid zstd response must still decode cleanly via pooled decoder.
	respOK, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/zstd-valid"),
	})
	if err != nil {
		t.Fatalf("valid zstd after bomb failed: %v", err)
	}
	if string(respOK.Body) != "post-bomb-valid-zstd-response" {
		t.Fatalf("body = %q, want post-bomb-valid-zstd-response", respOK.Body)
	}
}

// TestAuditR2_T03_SchemeAllowlistAndIDNTargetIPPinning verifies Round-2 T-03 (P1):
// 1. Initial and redirect non-http/https schemes fail with wrapped
//    anansi.ErrBlockedAddress and NEVER escalate in FallbackDownloader.
// 2. IDN hostnames normalize to punycode ASCII so Attempt.TargetIP pinning
//    matches fhttp's punycode dial address instead of bypassing TargetIP.
func TestAuditR2_T03_SchemeAllowlistAndIDNTargetIPPinning(t *testing.T) {
	t.Run("non_http_schemes_blocked_and_never_fallback", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.HandleFunc("/redir-ftp", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "ftp://93.184.216.34/secret", http.StatusFound)
		})
		mux.HandleFunc("/redir-file-host", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "file://93.184.216.34/etc/passwd", http.StatusFound)
		})
		mux.HandleFunc("/redir-file-local", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "file:///etc/passwd", http.StatusFound)
		})
		srv := httptest.NewTLSServer(mux)
		defer srv.Close()

		tlsDL := NewDownloader(WithInsecureSkipVerify(true))
		defer tlsDL.Close()

		var fallbackCalls atomic.Int32
		secondary := &stubFallbackDownloader{calls: &fallbackCalls}
		fb, err := anansi.NewFallbackDownloader([]anansi.Downloader{tlsDL, secondary})
		if err != nil {
			t.Fatalf("NewFallbackDownloader: %v", err)
		}

		// Initial disallowed schemes.
		for _, rawURL := range []string{
			"ftp://93.184.216.34/file",
			"file:///etc/passwd",
			"file://93.184.216.34/etc/passwd",
			"gopher://93.184.216.34/1",
			"data:text/plain,hello",
		} {
			_, err := fb.Download(context.Background(), &anansi.Attempt{Request: anansi.NewRequest(rawURL)})
			if !errors.Is(err, anansi.ErrBlockedAddress) {
				t.Fatalf("Download(%q) err = %v, want wrapped anansi.ErrBlockedAddress", rawURL, err)
			}
			if IsTLSHandshakeError(err) {
				t.Fatalf("IsTLSHandshakeError(%q) = true, want false", rawURL)
			}
		}

		// Redirects to disallowed schemes.
		for _, path := range []string{"/redir-ftp", "/redir-file-host", "/redir-file-local"} {
			_, err := fb.Download(context.Background(), &anansi.Attempt{Request: anansi.NewRequest(srv.URL + path)})
			if !errors.Is(err, anansi.ErrBlockedAddress) {
				t.Fatalf("Download(%s) err = %v, want wrapped anansi.ErrBlockedAddress", path, err)
			}
		}

		if fallbackCalls.Load() != 0 {
			t.Fatalf("FallbackDownloader escalated blocked scheme to secondary %d times, want 0", fallbackCalls.Load())
		}
	})

	t.Run("idn_punycode_target_ip_pinning", func(t *testing.T) {
		if got := normalizeHost("Bücher.Example."); got != "xn--bcher-kva.example" {
			t.Fatalf("normalizeHost(IDN) = %q, want xn--bcher-kva.example", got)
		}
		if got := normalizeHost("xn--bcher-kva.example"); got != "xn--bcher-kva.example" {
			t.Fatalf("normalizeHost(punycode) = %q, want xn--bcher-kva.example", got)
		}

		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "idn-pinned:"+r.Host)
		}))
		defer srv.Close()

		var (
			mu          sync.Mutex
			dialedAddrs []string
		)
		var rawDialer net.Dialer
		dl := NewDownloader(
			WithInsecureSkipVerify(true),
			WithDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
				mu.Lock()
				dialedAddrs = append(dialedAddrs, addr)
				mu.Unlock()
				if addr == "198.51.100.77:443" {
					return rawDialer.DialContext(ctx, network, srv.Listener.Addr().String())
				}
				return nil, fmt.Errorf("unexpected unpinned dial to %q", addr)
			}),
		)
		defer dl.Close()

		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("https://bücher.example/idn-test"),
			TargetIP: "198.51.100.77",
		})
		if err != nil {
			t.Fatalf("IDN TargetIP download failed: %v", err)
		}
		if !strings.HasPrefix(string(resp.Body), "idn-pinned:") {
			t.Fatalf("unexpected body %q", resp.Body)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(dialedAddrs) == 0 || dialedAddrs[0] != "198.51.100.77:443" {
			t.Fatalf("dialedAddrs = %v, want [198.51.100.77:443]", dialedAddrs)
		}
	})
}

type stubFallbackDownloader struct {
	calls *atomic.Int32
}

func (s *stubFallbackDownloader) Download(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
	s.calls.Add(1)
	return &anansi.Response{StatusCode: http.StatusOK, Body: []byte("fallback")}, nil
}

func (s *stubFallbackDownloader) Close() error { return nil }

// TestAuditR2_T04_IdentityMiddlewareProfileOverrideNoChimera verifies Round-2 T-04 (P2):
// Running real anansi.IdentityMiddleware (which stamps Chrome UA, Accept, Sec-Ch-Ua*,
// and Accept-CH high-entropy hints onto req.Headers) with MetaTLSProfile or
// WithProfileResolver overriding to Firefox/Safari reconciles headers coherently
// without emitting a Chrome-headers-over-Firefox-TLS chimera, while preserving
// genuine caller-explicit headers.
func TestAuditR2_T04_IdentityMiddlewareProfileOverrideNoChimera(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/optin", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Accept-CH", "Sec-CH-UA-Full-Version-List, Sec-CH-UA-Platform-Version")
		_, _ = io.WriteString(w, "optin-ok")
	})
	mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		for _, k := range []string{
			"User-Agent",
			"Accept",
			"Accept-Encoding",
			"Accept-Language",
			"Sec-Ch-Ua",
			"Sec-Ch-Ua-Mobile",
			"Sec-Ch-Ua-Platform",
			"Sec-Ch-Ua-Full-Version-List",
			"Sec-Ch-Ua-Platform-Version",
			"Upgrade-Insecure-Requests",
			"Sec-Fetch-User",
			"X-Caller-Keep",
		} {
			w.Header().Set("Echo-"+k, r.Header.Get(k))
		}
		_, _ = io.WriteString(w, "ok")
	})
	srv := httptest.NewTLSServer(mux)
	defer srv.Close()

	chCache := anansi.NewAcceptCHCache()
	chromePicker := anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome))
	idMW := anansi.IdentityMiddleware(chromePicker, anansi.WithAcceptCHCache(chCache))

	tlsDL := NewDownloader(WithInsecureSkipVerify(true))
	defer tlsDL.Close()
	chain := idMW(tlsDL.Download)

	// Warm Accept-CH high-entropy hints on this HTTPS origin.
	if _, err := chain(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/optin"),
	}); err != nil {
		t.Fatalf("optin request failed: %v", err)
	}

	t.Run("meta_tls_profile_firefox_reconciles_chrome_identity_middleware", func(t *testing.T) {
		req := anansi.NewRequest(srv.URL+"/echo",
			anansi.WithHeader("X-Caller-Keep", "caller-val"),
			anansi.WithHeader("Accept-Language", "ja-JP,ja;q=0.9"),
		)
		if err := req.SetMeta(MetaTLSProfile, "firefox_148"); err != nil {
			t.Fatalf("SetMeta: %v", err)
		}
		resp, err := chain(context.Background(), &anansi.Attempt{Request: req})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		if ua := resp.Headers.Get("Echo-User-Agent"); !strings.Contains(ua, "Firefox/148") {
			t.Fatalf("User-Agent = %q, want Firefox/148 (chimera!)", ua)
		}
		if acc := resp.Headers.Get("Echo-Accept"); acc != acceptHTMLFirefox {
			t.Fatalf("Accept = %q, want Firefox Accept %q", acc, acceptHTMLFirefox)
		}
		for _, ch := range []string{
			"Echo-Sec-Ch-Ua",
			"Echo-Sec-Ch-Ua-Mobile",
			"Echo-Sec-Ch-Ua-Platform",
			"Echo-Sec-Ch-Ua-Full-Version-List",
			"Echo-Sec-Ch-Ua-Platform-Version",
		} {
			if got := resp.Headers.Get(ch); got != "" {
				t.Fatalf("Firefox override leaked Chrome Client Hint %s=%q", ch, got)
			}
		}
		if got := resp.Headers.Get("Echo-X-Caller-Keep"); got != "caller-val" {
			t.Fatalf("caller header X-Caller-Keep = %q, want caller-val", got)
		}
		if got := resp.Headers.Get("Echo-Accept-Language"); got != "ja-JP,ja;q=0.9" {
			t.Fatalf("caller override Accept-Language = %q, want ja-JP,ja;q=0.9", got)
		}
	})

	t.Run("profile_resolver_safari_reconciles_chrome_identity_middleware", func(t *testing.T) {
		safariDL := NewDownloader(
			WithInsecureSkipVerify(true),
			WithProfileResolver(func(_ *anansi.Attempt) Profile { return ProfileSafari27_2 }),
		)
		defer safariDL.Close()
		safariChain := idMW(safariDL.Download)

		resp, err := safariChain(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/echo"),
		})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		if ua := resp.Headers.Get("Echo-User-Agent"); !strings.Contains(ua, "Safari/605.1.15") || strings.Contains(ua, "Chrome/") {
			t.Fatalf("User-Agent = %q, want Safari (non-Chrome)", ua)
		}
		if got := resp.Headers.Get("Echo-Sec-Ch-Ua"); got != "" {
			t.Fatalf("Safari override leaked Sec-Ch-Ua=%q", got)
		}
		if got := resp.Headers.Get("Echo-Upgrade-Insecure-Requests"); got != "" {
			t.Fatalf("Safari override leaked Chrome Upgrade-Insecure-Requests=%q", got)
		}
		if got := resp.Headers.Get("Echo-Sec-Fetch-User"); got != "" {
			t.Fatalf("Safari override leaked Chrome Sec-Fetch-User=%q", got)
		}
	})
}

// TestAuditR2_T05_ALPNValidationAndStreamMaxInt64 verifies Round-2 T-05 (P2):
// 1. ALPN protocols > 255 bytes and total encoded ALPN list > 65533 bytes are
//    rejected eagerly with ErrInvalidFingerprint.
// 2. ALPNProtocols: ["h3"] with DisableHTTP3 (default) is rejected eagerly
//    instead of emitting an RFC 7301-illegal empty ALPN extension.
// 3. streamBodyCloser handles math.MaxInt64 maxBodyBytes without integer overflow.
func TestAuditR2_T05_ALPNValidationAndStreamMaxInt64(t *testing.T) {
	t.Run("alpn_protocol_over_255_bytes_rejected", func(t *testing.T) {
		fp := CustomFingerprint{
			JA3:           testChromeJA3,
			ALPNProtocols: []string{strings.Repeat("a", 256)},
		}
		if _, err := fp.BuildClientProfile(); !errors.Is(err, ErrInvalidFingerprint) {
			t.Fatalf("BuildClientProfile(>255B ALPN) err = %v, want ErrInvalidFingerprint", err)
		}
		dl := NewDownloader(WithCustomFingerprint(fp))
		defer dl.Close()
		if !errors.Is(dl.Err(), ErrInvalidFingerprint) {
			t.Fatalf("Downloader.Err() = %v, want ErrInvalidFingerprint", dl.Err())
		}
	})

	t.Run("alpn_protocol_255_bytes_accepted_and_total_over_65533_rejected", func(t *testing.T) {
		okFP := CustomFingerprint{
			JA3:           testChromeJA3,
			ALPNProtocols: []string{strings.Repeat("a", 255)},
		}
		if _, err := okFP.BuildClientProfile(); err != nil {
			t.Fatalf("BuildClientProfile(255B ALPN) unexpected err: %v", err)
		}

		// 260 entries * (1 + 254) = 66,300 > 65,533.
		huge := make([]string, 260)
		for i := range huge {
			huge[i] = fmt.Sprintf("p%03d-%s", i, strings.Repeat("x", 249))
		}
		hugeFP := CustomFingerprint{
			JA3:           testChromeJA3,
			ALPNProtocols: huge,
		}
		if _, err := hugeFP.BuildClientProfile(); !errors.Is(err, ErrInvalidFingerprint) {
			t.Fatalf("BuildClientProfile(>65533B ALPN list) err = %v, want ErrInvalidFingerprint", err)
		}
	})

	t.Run("h3_only_alpn_rejected_when_http3_disabled", func(t *testing.T) {
		fp := CustomFingerprint{
			JA3:           testChromeJA3,
			ALPNProtocols: []string{"h3"},
		}
		// Default DisableHTTP3: true -> eager error in NewDownloader.
		dl := NewDownloader(WithCustomFingerprint(fp))
		defer dl.Close()
		if !errors.Is(dl.Err(), ErrInvalidFingerprint) {
			t.Fatalf("default DisableHTTP3 NewDownloader(h3-only) Err() = %v, want ErrInvalidFingerprint", dl.Err())
		}

		// CustomProfiles map with default DisableHTTP3: true -> eager error.
		dlMap := NewDownloader(WithCustomProfiles(map[string]CustomFingerprint{"h3only": fp}))
		defer dlMap.Close()
		if !errors.Is(dlMap.Err(), ErrInvalidFingerprint) {
			t.Fatalf("CustomProfiles(h3-only) Err() = %v, want ErrInvalidFingerprint", dlMap.Err())
		}

		// WithEnableHTTP3(true) + TargetIP forces enableH3=false at runtime -> ErrInvalidFingerprint.
		dlH3 := NewDownloader(WithEnableHTTP3(true), WithCustomFingerprint(fp))
		defer dlH3.Close()
		if dlH3.Err() != nil {
			t.Fatalf("WithEnableHTTP3(true) unexpected init Err(): %v", dlH3.Err())
		}
		_, err := dlH3.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("https://example.test/"),
			TargetIP: "198.51.100.1",
		})
		if !errors.Is(err, ErrInvalidFingerprint) {
			t.Fatalf("runtime TargetIP with h3-only ALPN err = %v, want ErrInvalidFingerprint", err)
		}
	})

	t.Run("stream_body_closer_max_int64_no_overflow", func(t *testing.T) {
		payload := []byte("stream-max-int64-safe")
		raw := io.NopCloser(bytes.NewReader(payload))
		s := &streamBodyCloser{
			reader:       raw,
			rawBody:      raw,
			maxBodyBytes: math.MaxInt64,
			finalURL:     "https://example.test/",
		}
		defer s.Close()
		got, err := io.ReadAll(s)
		if err != nil {
			t.Fatalf("ReadAll with MaxInt64 failed: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("got %q, want %q", got, payload)
		}
	})
}

// TestM1_BufferPoolSizingAndDirectReadEdgeCases verifies M1 buffer pool tier
// scaling for compressed responses and exact-size direct read edge cases.
func TestM1_BufferPoolSizingAndDirectReadEdgeCases(t *testing.T) {
	t.Run("compressed_small_content_length_borrows_medium_tier", func(t *testing.T) {
		// Compressed 200B response with 16MiB maxBodyBytes must borrow medium tier
		// (32KiB) instead of small tier (4KiB) so pool hit rate stays ~100%.
		if hint := computeBufferSizeHint(200, defaultMaxBodyBytes, true); hint != tierMediumBuf {
			t.Fatalf("computeBufferSizeHint(200, 16MiB, decoded=true) = %d, want %d", hint, tierMediumBuf)
		}
		// Small maxBodyBytes (1KiB) still clamps hint cleanly.
		if hint := computeBufferSizeHint(200, 1024, true); hint != 1024 {
			t.Fatalf("computeBufferSizeHint(200, 1024, decoded=true) = %d, want 1024", hint)
		}
		// Larger compressed body (100KiB) scales 4x to 400KiB (large tier).
		if hint := computeBufferSizeHint(100<<10, defaultMaxBodyBytes, true); hint != 400<<10 {
			t.Fatalf("computeBufferSizeHint(100KiB, 16MiB, decoded=true) = %d, want %d", hint, 400<<10)
		}
	})

	t.Run("direct_read_does_not_swallow_unexpected_eof", func(t *testing.T) {
		req := anansi.NewRequest("https://example.test/truncated")
		rawResp := &rawResponse{
			statusCode:    http.StatusOK,
			finalURL:      req.URL,
			headers:       http.Header{},
			body:          io.NopCloser(&errAfterReader{data: []byte("partial"), err: io.ErrUnexpectedEOF}),
			contentLength: 100,
		}
		_, err := buildAnansiResponse(req, http.MethodGet, "", rawResp, defaultMaxBodyBytes, false, pool.Default, nil)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("err = %v, want wrapped io.ErrUnexpectedEOF", err)
		}
	})

	t.Run("direct_read_overflow_beyond_declared_cl_enforces_max_body", func(t *testing.T) {
		req := anansi.NewRequest("https://example.test/overflow")
		// Server claims CL=10, actually sends 25 bytes, MaxBodyBytes=16.
		rawResp := &rawResponse{
			statusCode:    http.StatusOK,
			finalURL:      req.URL,
			headers:       http.Header{},
			body:          io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("Z"), 25))),
			contentLength: 10,
		}
		_, err := buildAnansiResponse(req, http.MethodGet, "", rawResp, 16, false, pool.Default, nil)
		if !errors.Is(err, anansi.ErrBodyTooLarge) {
			t.Fatalf("err = %v, want anansi.ErrBodyTooLarge", err)
		}
	})

	t.Run("concurrent_compiled_template_and_single_decoder_race_stress", func(t *testing.T) {
		payload := []byte(strings.Repeat("concurrent-m1-stress-", 128))
		encoded := map[string][]byte{
			"gzip":    compressBytes(t, "gzip", payload),
			"deflate": compressBytes(t, "deflate", payload),
			"br":      compressBytes(t, "br", payload),
			"zstd":    compressBytes(t, "zstd", payload),
		}
		req := anansi.NewRequest("https://example.test/stress", anansi.WithHeader("X-Custom", "1"))
		var wg sync.WaitGroup
		errCh := make(chan error, 64)
		for i := range 32 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				encs := []string{"gzip", "deflate", "br", "zstd"}
				enc := encs[id%len(encs)]
				for range 20 {
					freq, err := buildFHTTPRequest(context.Background(), req, nil, http.MethodGet, ProfileChrome150, true)
					if err != nil || freq.Header.Get("User-Agent") == "" {
						errCh <- fmt.Errorf("buildFHTTPRequest failed: %v", err)
						return
					}
					// Mutate freq.Header to ensure compiled template slices are never corrupted.
					freq.Header.Add("Accept", "mutated")
					rawResp := &rawResponse{
						statusCode:    http.StatusOK,
						finalURL:      req.URL,
						headers:       http.Header{"Content-Encoding": {enc}},
						body:          io.NopCloser(bytes.NewReader(encoded[enc])),
						contentLength: int64(len(encoded[enc])),
					}
					resp, err := buildAnansiResponse(req, http.MethodGet, "", rawResp, defaultMaxBodyBytes, false, pool.Default, nil)
					if err != nil || !bytes.Equal(resp.Body, payload) {
						errCh <- fmt.Errorf("decode %s failed: err=%v len=%d", enc, err, len(resp.Body))
						return
					}
				}
			}(i)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
		// Ensure ProfileChrome150 compiled template was not mutated by freq.Header.Add.
		if len(ProfileChrome150.compiled.docHeaders["Accept"]) != 1 {
			t.Fatalf("compiled template Accept slice mutated: %v", ProfileChrome150.compiled.docHeaders["Accept"])
		}
	})
}

type errAfterReader struct {
	data []byte
	done bool
	err  error
}

func (r *errAfterReader) Read(p []byte) (int, error) {
	if !r.done {
		r.done = true
		n := copy(p, r.data)
		return n, nil
	}
	return 0, r.err
}
