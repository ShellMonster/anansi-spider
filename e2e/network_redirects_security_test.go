package e2e_test

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/ext/selector"
	atls "github.com/ShellMonster/anansi-spider/ext/tls"
	"github.com/ShellMonster/anansi-spider/testkit"
	"github.com/klauspost/compress/zstd"
)

func testCertPool(t *testing.T, srvs ...*httptest.Server) *x509.CertPool {
	t.Helper()
	pool := x509.NewCertPool()
	for _, s := range srvs {
		if s != nil && s.Certificate() != nil {
			pool.AddCert(s.Certificate())
		}
	}
	return pool
}

// TestE2ENetwork_RedirectCredentialProtectionBothDownloaders verifies 2-hop
// cross-origin redirects (CVE-2023-45289), bounce-back redirects, and HTTPS->HTTP
// scheme downgrades strip Authorization, Cookie, Proxy-Authorization, and custom
// X-Api-Key / Account.Headers across both HTTPDownloader and ext/tls.Downloader.
func TestE2ENetwork_RedirectCredentialProtectionBothDownloaders(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	type capturedHdrs struct {
		auth      string
		cookie    string
		proxyAuth string
		apiKey    string
		acctHdr   string
		safeHdr   string
	}
	capture := func(r *http.Request) capturedHdrs {
		return capturedHdrs{
			auth:      r.Header.Get("Authorization"),
			cookie:    r.Header.Get("Cookie"),
			proxyAuth: r.Header.Get("Proxy-Authorization"),
			apiKey:    r.Header.Get("X-Api-Key"),
			acctHdr:   r.Header.Get("X-Account-Secret"),
			safeHdr:   r.Header.Get("X-Safe-Trace"),
		}
	}

	var (
		mu          sync.Mutex
		evilHop1    capturedHdrs
		evilHop2    capturedHdrs
		bounceFinal capturedHdrs
		downgrade   capturedHdrs
		victimURL   string
		evilURL     string
		plainURL    string
	)

	// Plain HTTP target for HTTPS -> HTTP scheme downgrade.
	plainSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		downgrade = capture(r)
		mu.Unlock()
		_, _ = io.WriteString(w, "plain-downgraded")
	}))
	t.Cleanup(plainSrv.Close)
	plainURL = plainSrv.URL

	// Evil HTTPS server reached via "localhost" (distinct hostname from victim's "127.0.0.1").
	evilSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/hop1":
			mu.Lock()
			evilHop1 = capture(r)
			mu.Unlock()
			http.Redirect(w, r, evilURL+"/hop2", http.StatusFound)
		case "/hop2":
			mu.Lock()
			evilHop2 = capture(r)
			mu.Unlock()
			_, _ = io.WriteString(w, "evil-hop2")
		case "/bounce":
			http.Redirect(w, r, victimURL+"/bounce-final", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(evilSrv.Close)
	evilURL = strings.Replace(evilSrv.URL, "127.0.0.1", "localhost", 1)

	victimSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/start-2hop":
			http.Redirect(w, r, evilURL+"/hop1", http.StatusFound)
		case "/start-bounce":
			http.Redirect(w, r, evilURL+"/bounce", http.StatusFound)
		case "/bounce-final":
			mu.Lock()
			bounceFinal = capture(r)
			mu.Unlock()
			_, _ = io.WriteString(w, "bounce-final")
		case "/start-downgrade":
			http.Redirect(w, r, plainURL+"/land", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(victimSrv.Close)
	victimURL = victimSrv.URL

	httpDL := anansi.NewHTTPDownloader(
		anansi.WithTLSConfig(victimSrv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()),
		anansi.WithRequestTimeout(5*time.Second),
	)
	httpDL.Close() // unused template; build with InsecureSkipVerify for localhost SAN.

	tlsCfg := victimSrv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tlsCfg.InsecureSkipVerify = true
	httpDL = anansi.NewHTTPDownloader(
		anansi.WithTLSConfig(tlsCfg),
		anansi.WithRequestTimeout(5*time.Second),
	)
	t.Cleanup(func() { _ = httpDL.Close() })

	tlsDL := atls.NewDownloader(
		atls.WithInsecureSkipVerify(true),
		atls.WithRequestTimeout(5*time.Second),
		atls.WithCheckRedirect(func(req *http.Request, via []*http.Request) error {
			if len(via) > 0 {
				orig := via[0].URL
				crossed := req.URL.Host != orig.Host || (orig.Scheme == "https" && req.URL.Scheme != "https")
				if !crossed {
					for _, hop := range via[1:] {
						if hop.URL.Host != orig.Host || (orig.Scheme == "https" && hop.URL.Scheme != "https") {
							crossed = true
							break
						}
					}
				}
				if crossed {
					req.Header.Del("X-Api-Key")
					req.Header.Del("X-Account-Secret")
				}
			}
			return nil
		}),
	)
	t.Cleanup(func() { _ = tlsDL.Close() })

	downloaders := []struct {
		name string
		dl   anansi.Downloader
	}{
		{"HTTPDownloader", httpDL},
		{"ext/tls", tlsDL},
	}

	ctx := context.Background()
	for _, d := range downloaders {
		t.Run(d.name, func(t *testing.T) {
			mkReq := func(target string) *anansi.Request {
				return anansi.NewRequest(target,
					anansi.WithHeader("Authorization", "Bearer TOP-SECRET"),
					anansi.WithHeader("Cookie", "sid=SECRET-COOKIE"),
					anansi.WithHeader("Proxy-Authorization", "Basic SECRET-PROXY"),
					anansi.WithHeader("X-Api-Key", "SECRET-API-KEY"),
					anansi.WithHeader("X-Account-Secret", "SECRET-ACCT"),
					anansi.WithHeader("X-Safe-Trace", "keep-trace"),
				)
			}

			// 1. 2-hop cross-origin redirect: victim -> evil/hop1 -> evil/hop2.
			mu.Lock()
			evilHop1, evilHop2 = capturedHdrs{}, capturedHdrs{}
			mu.Unlock()
			resp, err := d.dl.Download(ctx, &anansi.Attempt{Request: mkReq(victimURL + "/start-2hop"), AttemptNum: 1})
			if err != nil {
				t.Fatalf("2-hop download failed: %v", err)
			}
			if string(resp.Body) != "evil-hop2" {
				t.Fatalf("2-hop body = %q, want evil-hop2", resp.Body)
			}
			_ = resp.Close()
			mu.Lock()
			h1, h2 := evilHop1, evilHop2
			mu.Unlock()
			for hopName, got := range map[string]capturedHdrs{"hop1": h1, "hop2": h2} {
				if got.auth != "" || got.cookie != "" || got.proxyAuth != "" || got.apiKey != "" || got.acctHdr != "" {
					t.Fatalf("%s 2-hop %s leaked secrets: %+v", d.name, hopName, got)
				}
				if got.safeHdr != "keep-trace" {
					t.Fatalf("%s 2-hop %s dropped non-sensitive header: %+v", d.name, hopName, got)
				}
			}

			// 2. Bounce-back redirect: victim -> evil/bounce -> victim/bounce-final.
			mu.Lock()
			bounceFinal = capturedHdrs{}
			mu.Unlock()
			resp, err = d.dl.Download(ctx, &anansi.Attempt{Request: mkReq(victimURL + "/start-bounce"), AttemptNum: 1})
			if err != nil {
				t.Fatalf("bounce-back download failed: %v", err)
			}
			if string(resp.Body) != "bounce-final" {
				t.Fatalf("bounce-back body = %q, want bounce-final", resp.Body)
			}
			_ = resp.Close()
			mu.Lock()
			bf := bounceFinal
			mu.Unlock()
			if bf.auth != "" || bf.cookie != "" || bf.proxyAuth != "" || bf.apiKey != "" || bf.acctHdr != "" {
				t.Fatalf("%s bounce-back leaked secrets: %+v", d.name, bf)
			}

			// 3. HTTPS -> HTTP scheme downgrade.
			mu.Lock()
			downgrade = capturedHdrs{}
			mu.Unlock()
			resp, err = d.dl.Download(ctx, &anansi.Attempt{Request: mkReq(victimURL + "/start-downgrade"), AttemptNum: 1})
			if err != nil {
				t.Fatalf("https->http downgrade download failed: %v", err)
			}
			if string(resp.Body) != "plain-downgraded" {
				t.Fatalf("downgrade body = %q, want plain-downgraded", resp.Body)
			}
			_ = resp.Close()
			mu.Lock()
			dg := downgrade
			mu.Unlock()
			if dg.auth != "" || dg.cookie != "" || dg.proxyAuth != "" || dg.apiKey != "" || dg.acctHdr != "" {
				t.Fatalf("%s https->http downgrade leaked secrets: %+v", d.name, dg)
			}
		})
	}

	// 4. Verify Engine + AccountPool Account.Headers are automatically stripped on
	// cross-origin redirect without any custom CheckRedirect hook on HTTPDownloader.
	mu.Lock()
	evilHop2 = capturedHdrs{}
	mu.Unlock()
	acctPool := anansi.NewMemoryAccountPool([]anansi.Account{{
		ID: "redirect-acct-1",
		Headers: http.Header{
			"X-Account-Secret": {"account-pool-secret"},
			"Authorization":    {"Bearer account-pool-bearer"},
		},
	}})
	t.Cleanup(func() { _ = acctPool.Close() })

	var landed atomic.Bool
	spider := &e2eFuncSpider{
		name:  "e2e-account-redirect-strip",
		seeds: []*anansi.Request{anansi.NewRequest(victimURL + "/start-2hop")},
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
				if string(resp.Body) == "evil-hop2" {
					landed.Store(true)
				}
				return nil
			})
		},
	}
	eng := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithDownloader(httpDL),
		anansi.WithAccountPool(acctPool),
		anansi.WithPollInterval(10*time.Millisecond),
	)
	t.Cleanup(func() { _ = eng.Close() })
	if err := eng.Run(ctx, spider); err != nil {
		t.Fatalf("Engine.Run(account redirect): %v", err)
	}
	if !landed.Load() {
		t.Fatal("account redirect crawl did not reach evil-hop2")
	}
	mu.Lock()
	acctLeak := evilHop2
	mu.Unlock()
	if acctLeak.acctHdr != "" || acctLeak.auth != "" {
		t.Fatalf("Account.Headers leaked across cross-origin redirect: %+v", acctLeak)
	}

	_ = eng.Close()
	_ = acctPool.Close()
	_ = tlsDL.Close()
	_ = httpDL.Close()
	victimSrv.Close()
	evilSrv.Close()
	plainSrv.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// TestE2ENetwork_RedirectMethodPreservationAndLoopRejection verifies 307/308
// preserve POST method + body while 301/302/303 rewrite to GET, and redirect
// loops (>10 hops) fail with bounded rejection on both HTTPDownloader and ext/tls.
func TestE2ENetwork_RedirectMethodPreservationAndLoopRejection(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	var (
		mu         sync.Mutex
		gotMethod  string
		gotBody    string
		loopCounts atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/r301":
			http.Redirect(w, r, "/target", http.StatusMovedPermanently)
		case "/r302":
			http.Redirect(w, r, "/target", http.StatusFound)
		case "/r303":
			http.Redirect(w, r, "/target", http.StatusSeeOther)
		case "/r307":
			http.Redirect(w, r, "/target", http.StatusTemporaryRedirect)
		case "/r308":
			http.Redirect(w, r, "/target", http.StatusPermanentRedirect)
		case "/target":
			b, _ := io.ReadAll(io.LimitReader(r.Body, 4096))
			mu.Lock()
			gotMethod = r.Method
			gotBody = string(b)
			mu.Unlock()
			_, _ = io.WriteString(w, "ok")
		case "/loop":
			n := loopCounts.Add(1)
			http.Redirect(w, r, fmt.Sprintf("/loop?hop=%d", n), http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	httpDL := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
	t.Cleanup(func() { _ = httpDL.Close() })
	tlsDL := atls.NewDownloader(atls.WithRequestTimeout(5 * time.Second))
	t.Cleanup(func() { _ = tlsDL.Close() })

	cases := []struct {
		path       string
		wantMethod string
		wantBody   string
	}{
		{"/r307", http.MethodPost, "order=42&item=spider"},
		{"/r308", http.MethodPost, "order=42&item=spider"},
		{"/r301", http.MethodGet, ""},
		{"/r302", http.MethodGet, ""},
		{"/r303", http.MethodGet, ""},
	}

	ctx := context.Background()
	for _, d := range []struct {
		name string
		dl   anansi.Downloader
	}{
		{"HTTPDownloader", httpDL},
		{"ext/tls", tlsDL},
	} {
		t.Run(d.name, func(t *testing.T) {
			for _, tc := range cases {
				mu.Lock()
				gotMethod, gotBody = "", ""
				mu.Unlock()
				req := anansi.NewRequest(
					srv.URL+tc.path,
					anansi.WithMethod(http.MethodPost),
					anansi.WithBody([]byte("order=42&item=spider")),
					anansi.WithHeader("Content-Type", "application/x-www-form-urlencoded"),
				)
				resp, err := d.dl.Download(ctx, &anansi.Attempt{Request: req, AttemptNum: 1})
				if err != nil {
					t.Fatalf("%s POST %s failed: %v", d.name, tc.path, err)
				}
				_ = resp.Close()
				mu.Lock()
				m, b := gotMethod, gotBody
				mu.Unlock()
				if m != tc.wantMethod || b != tc.wantBody {
					t.Fatalf("%s POST %s -> method=%q body=%q, want method=%q body=%q", d.name, tc.path, m, b, tc.wantMethod, tc.wantBody)
				}
			}

			// Redirect loop (>10 hops) MUST terminate cleanly with bounded hops.
			loopCounts.Store(0)
			resp, err := d.dl.Download(ctx, &anansi.Attempt{
				Request:    anansi.NewRequest(srv.URL + "/loop"),
				AttemptNum: 1,
			})
			if resp != nil {
				_ = resp.Close()
			}
			if err == nil {
				t.Fatalf("%s expected redirect loop error, got nil", d.name)
			}
			if hops := loopCounts.Load(); hops > 12 {
				t.Fatalf("%s redirect loop ran %d hops, expected bounded <= 12", d.name, hops)
			}
		})
	}

	_ = tlsDL.Close()
	_ = httpDL.Close()
	srv.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// TestE2ENetwork_AbruptResetAndGiantContentLengthNoOOM verifies abrupt mid-body
// TCP resets return errors cleanly and spoofed giant Content-Length headers
// (1 GB) never cause OOM pre-allocation on either HTTPDownloader or ext/tls.
func TestE2ENetwork_AbruptResetAndGiantContentLengthNoOOM(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	// Raw TCP listener that either RSTs mid-body or sends Content-Length: 1000000000.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	var mode atomic.Int32 // 1 = abrupt reset mid-body, 2 = giant Content-Length: 1000000000
	var srvWG sync.WaitGroup
	srvWG.Add(1)
	go func() {
		defer srvWG.Done()
		for {
			conn, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			srvWG.Add(1)
			go func(c net.Conn) {
				defer srvWG.Done()
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(3 * time.Second))
				// Drain request headers minimally.
				buf := make([]byte, 1024)
				_, _ = c.Read(buf)
				if mode.Load() == 1 {
					_, _ = io.WriteString(c, "HTTP/1.1 200 OK\r\nContent-Length: 100000\r\nConnection: close\r\n\r\npartial-chunk")
					if tcp, ok := c.(*net.TCPConn); ok {
						_ = tcp.SetLinger(0) // Force immediate TCP RST.
					}
					return
				}
				// Spoofed 1 GB Content-Length with tiny body then close.
				_, _ = io.WriteString(c, "HTTP/1.1 200 OK\r\nContent-Length: 1000000000\r\nConnection: close\r\n\r\nhello-tiny")
			}(conn)
		}
	}()

	httpDL := anansi.NewHTTPDownloader(
		anansi.WithMaxBodyBytes(4096),
		anansi.WithRequestTimeout(5*time.Second),
	)
	t.Cleanup(func() { _ = httpDL.Close() })

	tlsDL := atls.NewDownloader(
		atls.WithMaxBodyBytes(4096),
		atls.WithRequestTimeout(5*time.Second),
	)
	t.Cleanup(func() { _ = tlsDL.Close() })

	rawURL := "http://" + ln.Addr().String() + "/adversarial"
	ctx := context.Background()

	for _, d := range []struct {
		name string
		dl   anansi.Downloader
	}{
		{"HTTPDownloader", httpDL},
		{"ext/tls", tlsDL},
	} {
		t.Run(d.name+"_abrupt_tcp_reset", func(t *testing.T) {
			mode.Store(1)
			resp, dlErr := d.dl.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(rawURL), AttemptNum: 1})
			if resp != nil {
				_ = resp.Close()
			}
			if dlErr == nil {
				t.Fatalf("%s expected error on abrupt TCP reset mid-body, got nil", d.name)
			}
		})

		t.Run(d.name+"_spoofed_1gb_content_length_no_oom", func(t *testing.T) {
			mode.Store(2)
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)

			resp, dlErr := d.dl.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest(rawURL), AttemptNum: 1})
			if resp != nil {
				_ = resp.Close()
			}
			if dlErr == nil {
				t.Fatalf("%s expected error on truncated 1GB Content-Length response, got nil", d.name)
			}

			runtime.ReadMemStats(&after)
			allocDelta := after.TotalAlloc - before.TotalAlloc
			if allocDelta > 16<<20 {
				t.Fatalf("%s spoofed 1GB Content-Length allocated %d bytes (>16 MiB OOM pre-allocation!)", d.name, allocDelta)
			}
		})
	}

	_ = tlsDL.Close()
	_ = httpDL.Close()
	_ = ln.Close()
	srvWG.Wait()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// TestE2ENetwork_SafeDialerPercentZoneAndHostHeaderOverride verifies %-zone
// SSRF bypasses (<public-ipv4>%<domain>) are blocked across SafeDialer,
// HTTPDownloader, and ext/tls, and explicit Host header overrides targeting
// loopback/IMDS are blocked by HTTPDownloader (plus TargetIP on ext/tls).
func TestE2ENetwork_SafeDialerPercentZoneAndHostHeaderOverride(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	ctx := context.Background()

	sdStrict := anansi.NewSafeDialer(
		anansi.WithBlockPrivateHostSuffixes(true),
		anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, _ string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		})),
	)
	for _, h := range []string{
		"93.184.216.34%.metadata.internal",
		"93.184.216.34%eth0",
		"fe80::1%eth0",
		"public.example.com%zone",
	} {
		if err := sdStrict.CheckHost(ctx, h); !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("SafeDialer.CheckHost(%q) = %v, want ErrBlockedAddress", h, err)
		}
	}

	httpStrict := anansi.NewHTTPDownloader(anansi.WithSafeDialer(sdStrict), anansi.WithRequestTimeout(5*time.Second))
	t.Cleanup(func() { _ = httpStrict.Close() })
	tlsStrict := atls.NewDownloader(atls.WithSafeDialer(sdStrict), atls.WithRequestTimeout(5*time.Second))
	t.Cleanup(func() { _ = tlsStrict.Close() })

	// %-zone bypass via TargetIP and URL host blocked across BOTH downloaders.
	for _, d := range []struct {
		name string
		dl   anansi.Downloader
	}{
		{"HTTPDownloader", httpStrict},
		{"ext/tls", tlsStrict},
	} {
		for _, badTargetIP := range []string{"93.184.216.34%eth0:80", "93.184.216.34%.metadata.internal:80", "127.0.0.1:80"} {
			resp, err := d.dl.Download(ctx, &anansi.Attempt{
				Request:    anansi.NewRequest("http://public.example.com/probe"),
				TargetIP:   badTargetIP,
				AttemptNum: 1,
			})
			if resp != nil {
				_ = resp.Close()
			}
			if !errors.Is(err, anansi.ErrBlockedAddress) {
				t.Fatalf("%s TargetIP=%q err = %v, want ErrBlockedAddress", d.name, badTargetIP, err)
			}
		}
	}

	// Explicit Host header override targeting loopback/IMDS blocked on HTTPDownloader.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "reached")
	}))
	t.Cleanup(srv.Close)

	sdHostCheck := anansi.NewSafeDialer(
		anansi.WithAllowedCIDRs(netip.MustParsePrefix("127.0.0.1/32")),
		anansi.WithBlockPrivateHostSuffixes(true),
	)
	httpHostDL := anansi.NewHTTPDownloader(anansi.WithSafeDialer(sdHostCheck), anansi.WithRequestTimeout(5*time.Second))
	t.Cleanup(func() { _ = httpHostDL.Close() })

	for _, badHost := range []string{"169.254.169.254", "169.254.169.254:80", "metadata.internal", "[::1]:80"} {
		req := anansi.NewRequest(srv.URL+"/ok", anansi.WithHeader("Host", badHost))
		resp, err := httpHostDL.Download(ctx, &anansi.Attempt{Request: req, AttemptNum: 1})
		if resp != nil {
			_ = resp.Close()
		}
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("HTTPDownloader Host=%q err = %v, want ErrBlockedAddress", badHost, err)
		}
	}

	// Strict no-loopback SafeDialer blocks Host: 127.0.0.1 even when destination DNS resolves public.
	reqLoopHost := anansi.NewRequest("http://public.example.com/ok", anansi.WithHeader("Host", "127.0.0.1"))
	if resp, err := httpStrict.Download(ctx, &anansi.Attempt{Request: reqLoopHost, AttemptNum: 1}); !errors.Is(err, anansi.ErrBlockedAddress) {
		if resp != nil {
			_ = resp.Close()
		}
		t.Fatalf("HTTPDownloader Host=127.0.0.1 err = %v, want ErrBlockedAddress", err)
	}

	_ = httpHostDL.Close()
	_ = tlsStrict.Close()
	_ = httpStrict.Close()
	srv.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// TestE2ENetwork_ZstdWindowBombAndSelectorBaseHrefAmplification verifies:
// 1. A 10-byte Zstd 512 MiB window bomb is rejected cleanly by ext/tls without
//    OOM or zstdDecoderPool poisoning (subsequent valid zstd decodes cleanly).
// 2. WithMakeAbsoluteLinks(true) bounds O(N * len(baseURL)) amplification within
//    WithMaxDecodeBytes in ext/selector.
func TestE2ENetwork_ZstdWindowBombAndSelectorBaseHrefAmplification(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	// 10-byte valid Zstd frame: magic (28 b5 2f fd), FHD=0x00, Window_Descriptor=0x98 (512 MiB),
	// 3-byte last raw block len=1 (09 00 00), payload 'A' (0x41).
	windowBomb := []byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x98, 0x09, 0x00, 0x00, 0x41}

	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	validZstd := enc.EncodeAll([]byte("valid-zstd-after-bomb"), nil)
	_ = enc.Close()

	hugeBase := "https://evil.example/" + strings.Repeat("A", 8192) + "/"
	ampHTML := `<!doctype html><html><head><base href="` + hugeBase + `"></head><body>` +
		strings.Repeat(`<a href="x">k</a>`, 2000) + `</body></html>`

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/zstd-bomb":
			w.Header().Set("Content-Encoding", "zstd")
			_, _ = w.Write(windowBomb)
		case "/zstd-ok":
			w.Header().Set("Content-Encoding", "zstd")
			_, _ = w.Write(validZstd)
		case "/base-amp":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = io.WriteString(w, ampHTML)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	tlsDL := atls.NewDownloader(
		atls.WithRootCAs(testCertPool(t, srv)),
		atls.WithMaxBodyBytes(64<<10),
		atls.WithRequestTimeout(5*time.Second),
	)
	t.Cleanup(func() { _ = tlsDL.Close() })

	ctx := context.Background()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	for i := range 8 {
		resp, dlErr := tlsDL.Download(ctx, &anansi.Attempt{
			Request:    anansi.NewRequest(srv.URL + "/zstd-bomb"),
			AttemptNum: 1,
		})
		if resp != nil {
			_ = resp.Close()
		}
		if dlErr == nil {
			t.Fatalf("iter %d: expected zstd 512 MiB window bomb rejection", i)
		}
		if !errors.Is(dlErr, zstd.ErrWindowSizeExceeded) && !errors.Is(dlErr, zstd.ErrDecoderSizeExceeded) {
			t.Fatalf("iter %d: zstd bomb err = %v, want ErrWindowSizeExceeded/ErrDecoderSizeExceeded", i, dlErr)
		}
	}

	runtime.ReadMemStats(&after)
	if delta := after.TotalAlloc - before.TotalAlloc; delta > 32<<20 {
		t.Fatalf("8x 10-byte zstd window bombs allocated %d bytes (>32 MiB)", delta)
	}

	// Prove zstdDecoderPool was NOT poisoned: valid zstd decodes cleanly immediately after.
	okResp, err := tlsDL.Download(ctx, &anansi.Attempt{
		Request:    anansi.NewRequest(srv.URL + "/zstd-ok"),
		AttemptNum: 1,
	})
	if err != nil {
		t.Fatalf("valid zstd after window bomb failed: %v", err)
	}
	if string(okResp.Body) != "valid-zstd-after-bomb" {
		t.Fatalf("valid zstd body = %q, want valid-zstd-after-bomb", okResp.Body)
	}
	_ = okResp.Close()

	// Prove WithMakeAbsoluteLinks(true) bounds O(N * len(baseURL)) amplification in ext/selector.
	ampResp, err := tlsDL.Download(ctx, &anansi.Attempt{
		Request:    anansi.NewRequest(srv.URL + "/base-amp"),
		AttemptNum: 1,
	})
	if err != nil {
		t.Fatalf("fetch /base-amp failed: %v", err)
	}
	const decodeLimit int64 = 32 << 10
	doc := selector.New(ampResp, selector.WithMaxDecodeBytes(decodeLimit), selector.WithMakeAbsoluteLinks(true))
	_ = ampResp.Close()

	if int64(len(doc.Text())) > decodeLimit {
		t.Fatalf("MakeAbsoluteLinks output len=%d exceeds MaxDecodeBytes(%d)", len(doc.Text()), decodeLimit)
	}
	if !utf8.ValidString(doc.Text()) {
		t.Fatal("bounded MakeAbsoluteLinks produced invalid UTF-8")
	}
	if doc.BaseURL() != srv.URL+"/base-amp" {
		t.Fatalf("oversized <base href> hijacked BaseURL(): got %q", doc.BaseURL())
	}

	_ = tlsDL.Close()
	srv.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// TestE2ENetwork_EgressPlannerProxyFailoverAndRedaction verifies Power-of-K-Choices
// proxy failover across a broken proxy, healthy forward proxy, and authenticated
// proxy, plus strict credential redaction in proxy error strings.
func TestE2ENetwork_EgressPlannerProxyFailoverAndRedaction(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	originSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, "origin-ok:"+r.URL.Path)
	}))
	t.Cleanup(originSrv.Close)

	// Allocate and immediately close a TCP port to simulate a permanently broken proxy.
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen dead proxy port: %v", err)
	}
	deadProxyURL := "http://" + deadLn.Addr().String()
	_ = deadLn.Close()

	healthyProxy := startEphemeralForwardProxy(t, "", "")
	authProxy := startEphemeralForwardProxy(t, "proxyuser", "s3cr3t-pass!")

	pp := anansi.NewMemoryProxyPool(
		[]anansi.ProxyEndpoint{
			{ID: "broken-proxy", URL: deadProxyURL},
			{ID: "healthy-proxy", URL: healthyProxy.URL()},
			{ID: "auth-proxy", URL: authProxy.AuthURL("proxyuser", "s3cr3t-pass!")},
		},
		anansi.WithProxyDefaultCooldown(10*time.Second),
	)
	t.Cleanup(func() { _ = pp.Close() })

	rl := anansi.NewMemoryRateLimiter()
	t.Cleanup(func() { _ = rl.Close() })
	policy := anansi.NewPolicyRegistry().DefaultRule(anansi.RateRule{Rate: 100, Burst: 50, MaxConcurrency: 10})
	planner := anansi.NewEgressPlanner(
		policy,
		rl,
		anansi.WithPlannerProxyPool(pp),
		anansi.WithChoiceK(3),
	)

	httpDL := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
	t.Cleanup(func() { _ = httpDL.Close() })
	tlsDL := atls.NewDownloader(atls.WithRequestTimeout(5 * time.Second))
	t.Cleanup(func() { _ = tlsDL.Close() })

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(httpDL),
		anansi.WithClientEgressPlanner(planner),
		anansi.WithClientMaxRetries(3),
		anansi.WithClientRetryBackoff(5*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	ctx := context.Background()
	// Run enough requests that both healthy and auth proxies carry traffic and
	// any hit on broken-proxy is automatically retried & cooled down.
	for i := range 12 {
		resp, getErr := client.Get(ctx, fmt.Sprintf("%s/item/%d", originSrv.URL, i))
		if getErr != nil {
			t.Fatalf("request %d failed despite healthy failover proxies: %v", i, getErr)
		}
		if resp.StatusCode != http.StatusOK || !strings.HasPrefix(string(resp.Body), "origin-ok:/item/") {
			t.Fatalf("request %d unexpected response: status=%d body=%q", i, resp.StatusCode, resp.Body)
		}
		_ = resp.Close()
	}

	if healthyProxy.TotalRequests()+authProxy.TotalRequests() < 12 {
		t.Fatalf("expected >=12 requests across healthy/auth proxies, got healthy=%d auth=%d",
			healthyProxy.TotalRequests(), authProxy.TotalRequests())
	}
	if authProxy.authFailures.Load() != 0 {
		t.Fatalf("auth proxy rejected %d requests, want 0", authProxy.authFailures.Load())
	}

	// Verify zero proxy credential leaks in HTTPDownloader errors.
	badCredProxy := &anansi.ProxyEndpoint{
		ID:  "bad-cred-proxy",
		URL: "http://proxyuser:s3cr3t-pass!@bad host:9999",
	}
	resp, dlErr := httpDL.Download(ctx, &anansi.Attempt{
		Request:    anansi.NewRequest(originSrv.URL + "/redaction"),
		Proxy:      badCredProxy,
		AttemptNum: 1,
	})
	if resp != nil {
		_ = resp.Close()
	}
	if dlErr == nil {
		t.Fatal("HTTPDownloader expected error on malformed proxy URL")
	}
	if strings.Contains(dlErr.Error(), "s3cr3t-pass!") || strings.Contains(dlErr.Error(), "proxyuser") {
		t.Fatalf("HTTPDownloader leaked raw proxy credentials in error: %q", dlErr.Error())
	}

	_ = client.Close()
	_ = tlsDL.Close()
	_ = httpDL.Close()
	_ = rl.Close()
	_ = pp.Close()
	authProxy.Close()
	healthyProxy.Close()
	originSrv.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}
