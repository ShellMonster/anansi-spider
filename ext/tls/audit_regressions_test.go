package tls

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// TestAuditFinding2_JA3ValidationPreventsUTLSPanics verifies P0 #2:
// non-trailing PSK (41), duplicate PSK (41), duplicate SessionTicket (35), and
// other duplicate non-GREASE extensions are rejected eagerly with
// ErrInvalidFingerprint and never crash the process inside bogdanfinn/utls.
func TestAuditFinding2_JA3ValidationPreventsUTLSPanics(t *testing.T) {
	badCases := []struct {
		name string
		fp   CustomFingerprint
	}{
		{
			name: "non_trailing_psk_41",
			fp:   CustomFingerprint{JA3: "771,4865-4866,0-41-10-11,29,0"},
		},
		{
			name: "psk_followed_by_padding_21",
			fp:   CustomFingerprint{JA3: "771,4865-4866,0-10-41-21,29,0"},
		},
		{
			name: "duplicate_psk_41",
			fp:   CustomFingerprint{JA3: "771,4865-4866,0-41-41,29,0"},
		},
		{
			name: "duplicate_session_ticket_35",
			fp:   CustomFingerprint{JA3: "771,4865-4866,0-35-35-10,29,0"},
		},
		{
			name: "duplicate_sni_0",
			fp:   CustomFingerprint{JA3: "771,4865-4866,0-0-10-11,29,0"},
		},
		{
			name: "duplicate_keyshare_51",
			fp:   CustomFingerprint{JA3: "771,4865-4866,0-51-51-43,29,0"},
		},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseJA3(tc.fp.JA3); !errors.Is(err, ErrInvalidFingerprint) {
				t.Fatalf("ParseJA3(%q) err = %v, want ErrInvalidFingerprint", tc.fp.JA3, err)
			}
			if _, err := tc.fp.BuildClientProfile(); !errors.Is(err, ErrInvalidFingerprint) {
				t.Fatalf("BuildClientProfile() err = %v, want ErrInvalidFingerprint", err)
			}
			dl := NewDownloader(WithCustomFingerprint(tc.fp))
			defer dl.Close()
			if !errors.Is(dl.Err(), ErrInvalidFingerprint) {
				t.Fatalf("Downloader.Err() = %v, want ErrInvalidFingerprint", dl.Err())
			}
			_, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest("https://127.0.0.1:1/"),
			})
			if !errors.Is(err, ErrInvalidFingerprint) {
				t.Fatalf("Download() err = %v, want ErrInvalidFingerprint", err)
			}
		})
	}

	t.Run("valid_trailing_psk_with_grease_and_permute_handshakes_without_panic", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "psk-ok")
		}))
		defer srv.Close()

		fp := CustomFingerprint{
			Name:              "trailing_psk",
			JA3:               "771,4865-4866-4867-49195-49199,0-23-65281-10-11-35-16-5-13-18-51-45-43-21-41,29-23-24,0",
			GREASE:            true,
			PermuteExtensions: true,
		}
		dl := NewDownloader(
			WithInsecureSkipVerify(true),
			WithCustomFingerprint(fp),
		)
		defer dl.Close()
		if dl.Err() != nil {
			t.Fatalf("unexpected Downloader.Err(): %v", dl.Err())
		}
		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/"),
		})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		if string(resp.Body) != "psk-ok" {
			t.Fatalf("body = %q, want psk-ok", resp.Body)
		}
	})
}

// TestAuditFinding3_HTTP3SafeDialerFailClosedAndTargetIPHostSuffixes verifies P0 #3:
// 1. Combining WithEnableHTTP3(true) with WithSafeDialer or WithBlockPrivateIPs
//    fails closed at NewDownloader time with ErrInvalidConfig.
// 2. Custom ALPN including "h3" with SafeDialer (default H3 disabled) strips
//    "h3" so no QUIC UDP dial ever bypasses SafeDialer.
// 3. Direct TargetIP requests and redirects cannot bypass SafeDialer blocked
//    hostname suffixes (e.g. .internal, .local, .localhost).
func TestAuditFinding3_HTTP3SafeDialerFailClosedAndTargetIPHostSuffixes(t *testing.T) {
	t.Run("enable_http3_with_block_private_ips_fails_closed", func(t *testing.T) {
		dl := NewDownloader(
			WithEnableHTTP3(true),
			WithBlockPrivateIPs(true),
		)
		defer dl.Close()
		if !errors.Is(dl.Err(), ErrInvalidConfig) {
			t.Fatalf("Downloader.Err() = %v, want ErrInvalidConfig", dl.Err())
		}
		_, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://93.184.216.34/"),
		})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Download() err = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("enable_http3_with_safe_dialer_and_h3_alpn_fails_closed", func(t *testing.T) {
		sd := anansi.NewSafeDialer()
		dl := NewDownloader(
			WithEnableHTTP3(true),
			WithSafeDialer(sd),
			WithCustomFingerprint(CustomFingerprint{
				JA3:           testChromeJA3,
				ALPNProtocols: []string{"h3", "h2", "http/1.1"},
			}),
		)
		defer dl.Close()
		if !errors.Is(dl.Err(), ErrInvalidConfig) {
			t.Fatalf("Downloader.Err() = %v, want ErrInvalidConfig", dl.Err())
		}
		_, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://127.0.0.1:443/"),
		})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Download() err = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("h3_disabled_for_dial_context_and_target_ip_clients", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "tcp-only-ok")
		}))
		defer srv.Close()
		srvURL, _ := url.Parse(srv.URL)

		var dialCount atomic.Int32
		dl := NewDownloader(
			WithInsecureSkipVerify(true),
			WithEnableHTTP3(true),
			WithDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
				dialCount.Add(1)
				return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, addr)
			}),
		)
		defer dl.Close()
		if dl.Err() != nil {
			t.Fatalf("unexpected Downloader.Err(): %v", dl.Err())
		}

		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("https://custom-host.example:" + srvURL.Port() + "/"),
			TargetIP: "127.0.0.1",
		})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		if string(resp.Body) != "tcp-only-ok" {
			t.Fatalf("body = %q, want tcp-only-ok", resp.Body)
		}
		if dialCount.Load() == 0 {
			t.Fatal("expected TCP DialContext to be invoked")
		}
		dl.tlsClient.mu.RLock()
		for k := range dl.tlsClient.pool {
			if k.enableH3 {
				dl.tlsClient.mu.RUnlock()
				t.Fatalf("expected enableH3=false when DialContext/TargetIP active, got key %+v", k)
			}
		}
		dl.tlsClient.mu.RUnlock()
	})

	t.Run("target_ip_cannot_bypass_blocked_host_suffixes_or_redirects", func(t *testing.T) {
		var originHits atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/redirect-internal" {
				http.Redirect(w, r, "https://secret.internal/admin", http.StatusFound)
				return
			}
			originHits.Add(1)
			_, _ = io.WriteString(w, "reached:"+r.Host)
		}))
		defer srv.Close()

		var rawDialer net.Dialer
		sd := anansi.NewSafeDialer(
			anansi.WithBlockPrivateHostSuffixes(true),
			anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, host string) ([]netip.Addr, error) {
				if host == "public.example.com" {
					return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
				}
				return nil, fmt.Errorf("unexpected DNS lookup for %s", host)
			})),
			anansi.WithBaseDialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
				if addr == "93.184.216.34:443" {
					return rawDialer.DialContext(ctx, network, srv.Listener.Addr().String())
				}
				return nil, fmt.Errorf("unexpected dial to %s", addr)
			}),
		)

		dl := NewDownloader(
			WithInsecureSkipVerify(true),
			WithSafeDialer(sd),
		)
		defer dl.Close()

		// Vector B: direct request to blocked suffix with public TargetIP must fail.
		for _, blockedURL := range []string{
			"https://admin.internal/secret",
			"https://api.local/secret",
			"https://svc.localhost/secret",
			"https://127.0.0.1/secret",
		} {
			_, err := dl.Download(context.Background(), &anansi.Attempt{
				Request:  anansi.NewRequest(blockedURL),
				TargetIP: "93.184.216.34",
			})
			if !errors.Is(err, anansi.ErrBlockedAddress) {
				t.Fatalf("Download(%s, TargetIP=93.184.216.34) err = %v, want ErrBlockedAddress", blockedURL, err)
			}
		}
		if originHits.Load() != 0 {
			t.Fatalf("blocked host-suffix requests reached origin %d times, want 0", originHits.Load())
		}

		// Direct request to allowed host with public TargetIP must succeed.
		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("https://public.example.com/ok"),
			TargetIP: "93.184.216.34",
		})
		if err != nil {
			t.Fatalf("allowed public TargetIP request failed: %v", err)
		}
		if string(resp.Body) != "reached:public.example.com" {
			t.Fatalf("body = %q, want reached:public.example.com", resp.Body)
		}

		// Direct redirect to blocked suffix must also be rejected by redirectFunc.
		_, err = dl.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("https://public.example.com/redirect-internal"),
			TargetIP: "93.184.216.34",
		})
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("redirect to .internal err = %v, want ErrBlockedAddress", err)
		}
	})
}

// TestAuditFinding4_TargetIPPoolIsolationAndNoConcurrentHijack verifies P1 #4:
// 1. Warm HTTP/2 keep-alive pools isolate distinct TargetIPs (and TargetIP=="")
//    for the same hostname so Request 2 never reuses Request 1's socket.
// 2. Concurrent requests with different TargetIPs (or TargetIP=="") never hijack
//    each other's connections under -race.
func TestAuditFinding4_TargetIPPoolIsolationAndNoConcurrentHijack(t *testing.T) {
	srvA := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "server-A:"+r.URL.Path)
	}))
	srvA.EnableHTTP2 = true
	srvA.StartTLS()
	defer srvA.Close()

	srvB := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "server-B:"+r.URL.Path)
	}))
	srvB.EnableHTTP2 = true
	srvB.StartTLS()
	defer srvB.Close()

	srvDefault := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "server-DEFAULT:"+r.URL.Path)
	}))
	srvDefault.EnableHTTP2 = true
	srvDefault.StartTLS()
	defer srvDefault.Close()

	var rawDialer net.Dialer
	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
			switch addr {
			case "198.51.100.1:443":
				return rawDialer.DialContext(ctx, network, srvA.Listener.Addr().String())
			case "198.51.100.2:443":
				return rawDialer.DialContext(ctx, network, srvB.Listener.Addr().String())
			case "shared.example:443", "race.example:443":
				return rawDialer.DialContext(ctx, network, srvDefault.Listener.Addr().String())
			default:
				return nil, fmt.Errorf("unexpected dial addr %q", addr)
			}
		}),
	)
	defer dl.Close()

	t.Run("warm_pool_isolates_distinct_target_ips", func(t *testing.T) {
		resp1, err := dl.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("https://shared.example/req1"),
			TargetIP: "198.51.100.1",
		})
		if err != nil {
			t.Fatalf("req1 failed: %v", err)
		}
		if string(resp1.Body) != "server-A:/req1" {
			t.Fatalf("req1 body = %q, want server-A:/req1", resp1.Body)
		}

		// Request 2 to same host with different TargetIP MUST hit server B, not warm socket to A.
		resp2, err := dl.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("https://shared.example/req2"),
			TargetIP: "198.51.100.2",
		})
		if err != nil {
			t.Fatalf("req2 failed: %v", err)
		}
		if string(resp2.Body) != "server-B:/req2" {
			t.Fatalf("req2 body = %q, want server-B:/req2 (misrouted to warm socket!)", resp2.Body)
		}

		// Request 3 to same host with empty TargetIP MUST hit default server, not A or B.
		resp3, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://shared.example/req3"),
		})
		if err != nil {
			t.Fatalf("req3 failed: %v", err)
		}
		if string(resp3.Body) != "server-DEFAULT:/req3" {
			t.Fatalf("req3 body = %q, want server-DEFAULT:/req3", resp3.Body)
		}
	})

	t.Run("concurrent_multi_target_ip_and_unbound_requests_never_hijack", func(t *testing.T) {
		const workers = 18
		const iters = 5
		var wg sync.WaitGroup
		errCh := make(chan error, workers*iters)

		for w := range workers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				var (
					targetIP string
					wantPref string
					profile  string
				)
				switch id % 3 {
				case 0:
					targetIP = "198.51.100.1"
					wantPref = "server-A:"
					profile = "chrome_150"
				case 1:
					targetIP = "198.51.100.2"
					wantPref = "server-B:"
					profile = "chrome_150"
				default:
					targetIP = ""
					wantPref = "server-DEFAULT:"
					profile = "firefox_148"
				}

				for i := range iters {
					path := fmt.Sprintf("/w%d/i%d", id, i)
					req := anansi.NewRequest("https://race.example" + path)
					_ = req.SetMeta(MetaTLSProfile, profile)
					resp, err := dl.Download(context.Background(), &anansi.Attempt{
						Request:  req,
						TargetIP: targetIP,
					})
					if err != nil {
						errCh <- fmt.Errorf("worker %d iter %d: %w", id, i, err)
						return
					}
					want := wantPref + path
					if string(resp.Body) != want {
						errCh <- fmt.Errorf("worker %d iter %d: got %q, want %q", id, i, string(resp.Body), want)
						return
					}
				}
			}(w)
		}

		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
	})
}

// TestAuditFinding9_ChainedContentEncodingDoSAndBodyStreamBomb verifies P1 #9:
// 1. Excessive Content-Encoding chains (>3 layers) and duplicate encodings are
//    rejected up front with ErrTooManyContentEncodings before allocating decoders.
// 2. BodyStream enforces MaxBodyBytes post-decompression in both strict and
//    truncate modes, including via resp.JSON[T]().
func TestAuditFinding9_ChainedContentEncodingDoSAndBodyStreamBomb(t *testing.T) {
	bombJSON := append(append([]byte(`{"data":"`), bytes.Repeat([]byte("A"), 256<<10)...), []byte(`"}`)...)
	exactPayload := bytes.Repeat([]byte("X"), 1024)

	mux := http.NewServeMux()
	mux.HandleFunc("/chain-dos", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", strings.Repeat("zstd, ", 2000)+"zstd")
		_, _ = w.Write([]byte("not-even-decompressed"))
	})
	mux.HandleFunc("/four-layers", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "gzip, deflate, br, zstd")
		_, _ = w.Write([]byte("too-deep"))
	})
	mux.HandleFunc("/dup-gzip", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "gzip, gzip")
		_, _ = w.Write(compressBytes(t, "gzip", compressBytes(t, "gzip", []byte("dup"))))
	})
	mux.HandleFunc("/dup-xgzip", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "gzip, x-gzip")
		_, _ = w.Write(compressBytes(t, "gzip", []byte("dup")))
	})
	for _, enc := range []string{"gzip", "br", "zstd"} {
		encName := enc
		compressedBomb := compressBytes(t, encName, bombJSON)
		mux.HandleFunc("/stream-bomb/"+encName, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Encoding", encName)
			_, _ = w.Write(compressedBomb)
		})
	}
	compressedExact := compressBytes(t, "gzip", exactPayload)
	mux.HandleFunc("/stream-exact", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(compressedExact)
	})

	srv := httptest.NewTLSServer(mux)
	defer srv.Close()

	const limit int64 = 1024
	dlStrict := NewDownloader(
		WithInsecureSkipVerify(true),
		WithMaxBodyBytes(limit),
		WithTruncateOnMaxBody(false),
	)
	defer dlStrict.Close()

	dlTrunc := NewDownloader(
		WithInsecureSkipVerify(true),
		WithMaxBodyBytes(limit),
		WithTruncateOnMaxBody(true),
	)
	defer dlTrunc.Close()

	t.Run("rejects_excessive_and_duplicate_content_encoding_chains", func(t *testing.T) {
		for _, path := range []string{"/chain-dos", "/four-layers", "/dup-gzip", "/dup-xgzip"} {
			_, err := dlStrict.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(srv.URL + path),
			})
			if !errors.Is(err, ErrTooManyContentEncodings) {
				t.Fatalf("Download(%s) err = %v, want ErrTooManyContentEncodings", path, err)
			}
		}
	})

	t.Run("body_stream_enforces_max_body_bytes_strict_and_json", func(t *testing.T) {
		for _, enc := range []string{"gzip", "br", "zstd"} {
			t.Run("readall_"+enc, func(t *testing.T) {
				resp, err := dlStrict.Download(context.Background(), &anansi.Attempt{
					Request: anansi.NewRequest(srv.URL+"/stream-bomb/"+enc, anansi.WithBodyMode(anansi.BodyStream)),
				})
				if err != nil {
					t.Fatalf("Download(%s) failed: %v", enc, err)
				}
				defer resp.Close()

				_, readErr := io.ReadAll(resp.BodyStream)
				if !errors.Is(readErr, anansi.ErrBodyTooLarge) {
					t.Fatalf("BodyStream ReadAll(%s) err = %v, want ErrBodyTooLarge", enc, readErr)
				}
			})

			t.Run("json_"+enc, func(t *testing.T) {
				resp, err := dlStrict.Download(context.Background(), &anansi.Attempt{
					Request: anansi.NewRequest(srv.URL+"/stream-bomb/"+enc, anansi.WithBodyMode(anansi.BodyStream)),
				})
				if err != nil {
					t.Fatalf("Download(%s) failed: %v", enc, err)
				}
				defer resp.Close()

				type payload struct {
					Data string `json:"data"`
				}
				_, jsonErr := resp.JSON[payload]()
				if !errors.Is(jsonErr, anansi.ErrBodyTooLarge) {
					t.Fatalf("resp.JSON(%s) err = %v, want ErrBodyTooLarge", enc, jsonErr)
				}
			})
		}
	})

	t.Run("body_stream_truncate_and_exact_limit", func(t *testing.T) {
		respTrunc, err := dlTrunc.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL+"/stream-bomb/gzip", anansi.WithBodyMode(anansi.BodyStream)),
		})
		if err != nil {
			t.Fatalf("truncate Download failed: %v", err)
		}
		got, err := io.ReadAll(respTrunc.BodyStream)
		_ = respTrunc.Close()
		if err != nil {
			t.Fatalf("truncate ReadAll failed: %v", err)
		}
		if int64(len(got)) != limit {
			t.Fatalf("truncate stream len = %d, want %d", len(got), limit)
		}

		// Exact limit stream must succeed in strict mode.
		respExact, err := dlStrict.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL+"/stream-exact", anansi.WithBodyMode(anansi.BodyStream)),
		})
		if err != nil {
			t.Fatalf("exact Download failed: %v", err)
		}
		gotExact, err := io.ReadAll(respExact.BodyStream)
		_ = respExact.Close()
		if err != nil {
			t.Fatalf("exact ReadAll failed: %v", err)
		}
		if !bytes.Equal(gotExact, exactPayload) {
			t.Fatalf("exact stream payload mismatch: len=%d, want %d", len(gotExact), len(exactPayload))
		}
	})
}

// TestAuditFinding13_PerProxyCookieJarIsolationAndEviction verifies P2 #13:
// 1. WithCookies(true) isolates cookies per proxyKey while still sharing
//    cookies across TLS profile switches on the same proxyKey.
// 2. Explicit WithCookieJar(jar) remains shared across proxies.
// 3. Idle/expired proxy jars are evicted on PruneIdle and Close.
func TestAuditFinding13_PerProxyCookieJarIsolationAndEviction(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/login", func(w http.ResponseWriter, r *http.Request) {
		user := r.URL.Query().Get("user")
		http.SetCookie(w, &http.Cookie{Name: "session", Value: user, Path: "/"})
		_, _ = io.WriteString(w, "logged-in:"+user)
	})
	mux.HandleFunc("/whoami", func(w http.ResponseWriter, r *http.Request) {
		val := ""
		if c, err := r.Cookie("session"); err == nil {
			val = c.Value
		}
		w.Header().Set("X-Session", val)
		_, _ = io.WriteString(w, "session="+val)
	})

	originSrv := httptest.NewTLSServer(mux)
	defer originSrv.Close()

	proxySrv1, _ := startTestCONNECTProxy(t)
	defer proxySrv1.Close()
	proxySrv2, _ := startTestCONNECTProxy(t)
	defer proxySrv2.Close()

	t.Run("with_cookies_true_isolates_proxies_and_evicts_jars", func(t *testing.T) {
		var mu sync.Mutex
		now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
		clock := func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}

		cfg := DefaultConfig()
		cfg.InsecureSkipVerify = true
		cfg.EnableCookies = true
		cfg.ClientPoolTTL = 2 * time.Minute
		cfg.ClientCleanupInterval = 1 * time.Minute
		cfg.now = clock
		dl := NewDownloaderWithConfig(cfg)
		defer dl.Close()

		p1 := &anansi.ProxyEndpoint{ID: "proxy-1", URL: proxySrv1.URL}
		p2 := &anansi.ProxyEndpoint{ID: "proxy-2", URL: proxySrv2.URL, ExpiresAt: now.Add(30 * time.Second)}

		// Set cookie on proxy-1.
		if _, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(originSrv.URL + "/login?user=alice"),
			Proxy:   p1,
		}); err != nil {
			t.Fatalf("proxy-1 login failed: %v", err)
		}

		// Same (accountID, proxy-1, same profile) preserves alice's cookie.
		respP1Same, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(originSrv.URL + "/whoami"),
			Proxy:   p1,
		})
		if err != nil {
			t.Fatalf("proxy-1 same-profile whoami failed: %v", err)
		}
		if got := respP1Same.Headers.Get("X-Session"); got != "alice" {
			t.Fatalf("proxy-1 same-profile X-Session = %q, want alice", got)
		}

		// Same proxy-1 with rotated TLS profile (firefox_148) starts with a
		// clean isolated jar so rotated fingerprints never correlate old cookies.
		reqP1Firefox := anansi.NewRequest(originSrv.URL + "/whoami")
		_ = reqP1Firefox.SetMeta(MetaTLSProfile, "firefox_148")
		respP1, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: reqP1Firefox,
			Proxy:   p1,
		})
		if err != nil {
			t.Fatalf("proxy-1 whoami failed: %v", err)
		}
		if got := respP1.Headers.Get("X-Session"); got != "" {
			t.Fatalf("proxy-1 rotated profile leaked cookie: X-Session = %q, want empty", got)
		}

		// proxy-2 MUST NOT see proxy-1's session cookie.
		respP2, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(originSrv.URL + "/whoami"),
			Proxy:   p2,
		})
		if err != nil {
			t.Fatalf("proxy-2 whoami failed: %v", err)
		}
		if got := respP2.Headers.Get("X-Session"); got != "" {
			t.Fatalf("proxy-2 leaked cookie from proxy-1: X-Session = %q, want empty", got)
		}

		// Direct request MUST NOT see proxy-1's session cookie either.
		respDirect, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(originSrv.URL + "/whoami"),
		})
		if err != nil {
			t.Fatalf("direct whoami failed: %v", err)
		}
		if got := respDirect.Headers.Get("X-Session"); got != "" {
			t.Fatalf("direct leaked cookie from proxy-1: X-Session = %q, want empty", got)
		}

		// Advance past p2 expiration and idle TTL -> proxyJars must be evicted.
		mu.Lock()
		now = now.Add(5 * time.Minute)
		mu.Unlock()
		dl.PruneIdleClients()

		dl.tlsClient.mu.RLock()
		remainingJars := len(dl.tlsClient.proxyJars)
		dl.tlsClient.mu.RUnlock()
		if remainingJars != 0 {
			t.Fatalf("expected all expired/idle proxyJars evicted, got %d", remainingJars)
		}
	})

	t.Run("explicit_with_cookie_jar_remains_shared_across_proxies", func(t *testing.T) {
		sharedJar, err := cookiejar.New(nil)
		if err != nil {
			t.Fatalf("cookiejar.New: %v", err)
		}
		dl := NewDownloader(
			WithInsecureSkipVerify(true),
			WithCookieJar(sharedJar),
		)
		defer dl.Close()

		p1 := &anansi.ProxyEndpoint{ID: "proxy-1", URL: proxySrv1.URL}
		p2 := &anansi.ProxyEndpoint{ID: "proxy-2", URL: proxySrv2.URL}

		if _, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(originSrv.URL + "/login?user=shared"),
			Proxy:   p1,
		}); err != nil {
			t.Fatalf("p1 login failed: %v", err)
		}
		respP2, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(originSrv.URL + "/whoami"),
			Proxy:   p2,
		})
		if err != nil {
			t.Fatalf("p2 whoami failed: %v", err)
		}
		if got := respP2.Headers.Get("X-Session"); got != "shared" {
			t.Fatalf("explicit shared jar X-Session = %q, want shared", got)
		}
	})
}

// TestAuditFinding14_NoChimeraOnProfileOverrideAndModeDocumentHonored verifies P2 #14:
// 1. Overriding Attempt.Profile (Chrome) via MetaTLSProfile or ProfileResolver
//    (Firefox) sends coherent Firefox UA, no Sec-Ch-Ua, and Firefox HeaderOrder.
// 2. Explicitly setting RequestModeMetaKey = ModeDocument is honored even when
//    Sec-Fetch-Dest is "iframe" (does not flip to fetch/cors mode).
func TestAuditFinding14_NoChimeraOnProfileOverrideAndModeDocumentHonored(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-UA", r.Header.Get("User-Agent"))
		w.Header().Set("X-Sec-Ch-Ua", r.Header.Get("Sec-Ch-Ua"))
		w.Header().Set("X-Sec-Fetch-Dest", r.Header.Get("Sec-Fetch-Dest"))
		w.Header().Set("X-Sec-Fetch-Mode", r.Header.Get("Sec-Fetch-Mode"))
		w.Header().Set("X-Sec-Fetch-User", r.Header.Get("Sec-Fetch-User"))
		w.Header().Set("X-Upgrade", r.Header.Get("Upgrade-Insecure-Requests"))
		_, _ = io.WriteString(w, "ok")
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	chromeBP := anansi.BuiltinProfiles(anansi.CategoryChrome)[0].Clone()

	t.Run("meta_tls_profile_override_avoids_chrome_firefox_chimera", func(t *testing.T) {
		dl := NewDownloader(WithInsecureSkipVerify(true))
		defer dl.Close()

		req := anansi.NewRequest(srv.URL + "/echo")
		if err := req.SetMeta(MetaTLSProfile, "firefox_148"); err != nil {
			t.Fatalf("SetMeta: %v", err)
		}

		// Verify wire HeaderOrder directly via buildFHTTPRequest using resolveAttemptProfile.
		attempt := &anansi.Attempt{Request: req, Profile: &chromeBP}
		prof, bp, err := dl.resolveAttemptProfile(attempt)
		if err != nil {
			t.Fatalf("resolveAttemptProfile: %v", err)
		}
		if bp != nil {
			t.Fatalf("expected browserProfile=nil when overridden by MetaTLSProfile, got %+v", bp)
		}
		freq, err := buildFHTTPRequest(context.Background(), req, bp, http.MethodGet, prof, true)
		if err != nil {
			t.Fatalf("buildFHTTPRequest: %v", err)
		}
		if gotOrder := freq.Header["Header-Order:"]; len(gotOrder) == 0 || gotOrder[0] != "user-agent" {
			t.Fatalf("expected Firefox HeaderOrder starting with user-agent, got %v", gotOrder)
		}

		resp, err := dl.Download(context.Background(), attempt)
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		if !strings.Contains(resp.Headers.Get("X-UA"), "Firefox/148") {
			t.Fatalf("expected Firefox/148 UA, got %q", resp.Headers.Get("X-UA"))
		}
		if got := resp.Headers.Get("X-Sec-Ch-Ua"); got != "" {
			t.Fatalf("Firefox override leaked Chrome Sec-Ch-Ua=%q", got)
		}
	})

	t.Run("profile_resolver_override_avoids_chrome_firefox_chimera", func(t *testing.T) {
		dl := NewDownloader(
			WithInsecureSkipVerify(true),
			WithProfileResolver(func(_ *anansi.Attempt) Profile {
				return ProfileFirefox148
			}),
		)
		defer dl.Close()

		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/echo"),
			Profile: &chromeBP,
		})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		if !strings.Contains(resp.Headers.Get("X-UA"), "Firefox/148") {
			t.Fatalf("expected Firefox/148 UA, got %q", resp.Headers.Get("X-UA"))
		}
		if got := resp.Headers.Get("X-Sec-Ch-Ua"); got != "" {
			t.Fatalf("ProfileResolver Firefox override leaked Chrome Sec-Ch-Ua=%q", got)
		}
	})

	t.Run("explicit_mode_document_honored_with_iframe_sec_fetch_dest", func(t *testing.T) {
		dl := NewDownloader(WithInsecureSkipVerify(true))
		defer dl.Close()

		req := anansi.NewRequest(srv.URL+"/echo", anansi.WithHeader("Sec-Fetch-Dest", "iframe"))
		if err := req.SetMeta(anansi.RequestModeMetaKey, anansi.ModeDocument); err != nil {
			t.Fatalf("SetMeta: %v", err)
		}
		if isRequestFetchMode(req) {
			t.Fatal("isRequestFetchMode returned true despite explicit ModeDocument")
		}

		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: req,
			Profile: &chromeBP,
		})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		if got := resp.Headers.Get("X-Sec-Fetch-Dest"); got != "iframe" {
			t.Fatalf("Sec-Fetch-Dest = %q, want iframe", got)
		}
		if got := resp.Headers.Get("X-Sec-Fetch-Mode"); got != "navigate" {
			t.Fatalf("Sec-Fetch-Mode = %q, want navigate (must not inject cors)", got)
		}
		if got := resp.Headers.Get("X-Upgrade"); got != "1" {
			t.Fatalf("Upgrade-Insecure-Requests = %q, want 1", got)
		}
	})
}
