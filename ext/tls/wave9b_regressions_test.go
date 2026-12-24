package tls

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/internal/pool"
)

func TestWave9B_1_ExactOriginRedirectAndAuthHeaderStripping(t *testing.T) {
	t.Run("exact_origin_rules_for_subdomain_port_default_port_and_scheme", func(t *testing.T) {
		mustURL := func(raw string) *url.URL {
			u, err := url.Parse(raw)
			if err != nil {
				t.Fatalf("url.Parse(%q): %v", raw, err)
			}
			return u
		}

		cases := []struct {
			name string
			orig string
			hop  string
			want bool
		}{
			{"same_https_default_port_explicit", "https://example.com:443/a", "https://example.com/b", true},
			{"same_https_default_port_implicit", "https://example.com/a", "https://example.com:443/b", true},
			{"same_http_default_port", "http://example.com:80/a", "http://example.com/b", true},
			{"same_host_case_and_trailing_dot", "https://EXAMPLE.COM./a", "https://example.com/b", true},
			{"subdomain_strips", "https://example.com/a", "https://other.example.com/b", false},
			{"parent_domain_strips", "https://sub.example.com/a", "https://example.com/b", false},
			{"different_port_strips", "https://host.example:8443/a", "https://host.example:9443/b", false},
			{"https_to_http_downgrade_strips", "https://host.example/a", "http://host.example/b", false},
			{"https_to_http_443_downgrade_strips", "https://host.example/a", "http://host.example:443/b", false},
			{"http_to_https_different_origin_strips", "http://host.example/a", "https://host.example/b", false},
		}

		for _, tc := range cases {
			got := anansi.SameOrigin(mustURL(tc.orig), mustURL(tc.hop))
			if got != tc.want {
				t.Errorf("%s: anansi.SameOrigin(%q, %q) = %v, want %v", tc.name, tc.orig, tc.hop, got, tc.want)
			}
		}
	})

	t.Run("subdomain_and_port_redirects_strip_standard_custom_and_account_headers", func(t *testing.T) {
		type captured map[string]string
		var (
			mu       sync.Mutex
			captures = make(map[string]captured)
		)
		sensitiveHeaders := []string{
			"Authorization",
			"Www-Authenticate",
			"Cookie",
			"Cookie2",
			"Proxy-Authorization",
			"X-Api-Key",
			"Api-Key",
			"X-Auth-Token",
			"X-Access-Token",
			"X-Csrf-Token",
			"X-Xsrf-Token",
			"X-Session-Token",
			"X-Session-Id",
			"X-Amz-Security-Token",
			"X-Tenant-Billing-Pin", // opaque Account.Headers key
		}

		record := func(tag string, r *http.Request) {
			rec := make(captured, len(sensitiveHeaders)+1)
			for _, h := range sensitiveHeaders {
				rec[h] = r.Header.Get(h)
			}
			rec["X-Keep-Me"] = r.Header.Get("X-Keep-Me")
			mu.Lock()
			captures[tag] = rec
			mu.Unlock()
		}

		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/start-sub":
				http.Redirect(w, r, "https://other.example.test/sub-target", http.StatusFound)
			case "/sub-target":
				record("sub", r)
				_, _ = io.WriteString(w, "sub-ok")
			case "/start-port":
				http.Redirect(w, r, "https://example.test:9443/port-target", http.StatusFound)
			case "/port-target":
				record("port", r)
				_, _ = io.WriteString(w, "port-ok")
			case "/start-same":
				http.Redirect(w, r, "https://example.test/same-target", http.StatusFound)
			case "/same-target":
				record("same", r)
				_, _ = io.WriteString(w, "same-ok")
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		var rawDialer net.Dialer
		dl := NewDownloader(
			WithInsecureSkipVerify(true),
			WithDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
				switch addr {
				case "example.test:443", "other.example.test:443", "example.test:8443", "example.test:9443":
					return rawDialer.DialContext(ctx, network, srv.Listener.Addr().String())
				default:
					return nil, fmt.Errorf("unexpected dial %q", addr)
				}
			}),
		)
		defer dl.Close()

		mkReq := func(target string) *anansi.Request {
			req := anansi.NewRequest(target, anansi.WithHeader("X-Keep-Me", "benign-value"))
			for _, h := range sensitiveHeaders {
				req.Headers.Set(h, "secret-"+h)
			}
			_ = req.SetMeta(anansi.NewMetaKey[[]string]("_anansi_account_header_keys"), []string{"X-Tenant-Billing-Pin"})
			return req
		}

		// 1. Subdomain redirect: example.test -> other.example.test MUST strip all auth/account headers.
		if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: mkReq("https://example.test/start-sub")}); err != nil {
			t.Fatalf("subdomain redirect failed: %v", err)
		}
		// 2. Port-change redirect: example.test:8443 -> example.test:9443 MUST strip all auth/account headers.
		if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: mkReq("https://example.test:8443/start-port")}); err != nil {
			t.Fatalf("port redirect failed: %v", err)
		}
		// 3. Same exact origin (explicit :443 -> implicit :443) MUST preserve headers.
		if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: mkReq("https://example.test:443/start-same")}); err != nil {
			t.Fatalf("same-origin redirect failed: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		for _, tag := range []string{"sub", "port"} {
			got := captures[tag]
			for _, h := range sensitiveHeaders {
				if got[h] != "" {
					t.Errorf("%s redirect leaked header %s=%q", tag, h, got[h])
				}
			}
			if got["X-Keep-Me"] != "benign-value" {
				t.Errorf("%s redirect dropped benign header X-Keep-Me=%q", tag, got["X-Keep-Me"])
			}
		}
		same := captures["same"]
		for _, h := range sensitiveHeaders {
			if want := "secret-" + h; same[h] != want {
				t.Errorf("same-origin redirect dropped %s: got %q, want %q", h, same[h], want)
			}
		}
	})

	t.Run("end_to_end_account_pool_headers_stripped_on_cross_origin_redirect", func(t *testing.T) {
		var (
			mu           sync.Mutex
			leakedOpaque string
			leakedAPIKey string
		)
		evilSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			leakedOpaque = r.Header.Get("X-Opaque-Account-Header")
			leakedAPIKey = r.Header.Get("X-Api-Key")
			mu.Unlock()
			_, _ = io.WriteString(w, "evil")
		}))
		defer evilSrv.Close()

		originSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, evilSrv.URL+"/steal", http.StatusFound)
		}))
		defer originSrv.Close()

		acctPool := anansi.NewMemoryAccountPool([]anansi.Account{{
			ID: "acct-secret",
			Headers: http.Header{
				"X-Opaque-Account-Header": {"top-secret-account-val"},
				"X-Api-Key":               {"account-api-key"},
			},
		}})
		defer acctPool.Close()

		tlsDL := NewDownloader(WithInsecureSkipVerify(true))
		defer tlsDL.Close()

		var completed atomic.Int64
		spider := &wave9bTestSpider{
			seedURL: originSrv.URL + "/start",
			onResp: func() {
				completed.Add(1)
			},
		}
		eng := anansi.NewEngine(
			anansi.WithDownloader(tlsDL),
			anansi.WithAccountPool(acctPool),
		)
		defer eng.Close()
		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("eng.Run failed: %v", err)
		}
		if completed.Load() != 1 {
			t.Fatalf("expected 1 completed response, got %d", completed.Load())
		}

		mu.Lock()
		defer mu.Unlock()
		if leakedOpaque != "" || leakedAPIKey != "" {
			t.Fatalf("cross-origin redirect leaked Account.Headers: opaque=%q apiKey=%q", leakedOpaque, leakedAPIKey)
		}
	})
}

type wave9bTestSpider struct {
	seedURL string
	onResp  func()
}

func (s *wave9bTestSpider) Name() string { return "wave9b-acct-redirect" }

func (s *wave9bTestSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		yield(anansi.NewRequest(s.seedURL), nil)
	}
}

func (s *wave9bTestSpider) Register(r *anansi.Router) {
	r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
		if s.onResp != nil {
			s.onResp()
		}
		return nil
	})
}

type failingReaderCloser struct {
	reads  int
	closed bool
}

func (f *failingReaderCloser) Read([]byte) (int, error) {
	f.reads++
	return 0, errors.New("simulated read error")
}

func (f *failingReaderCloser) Close() error {
	f.closed = true
	return nil
}

func TestWave9B_2_SlowDripTarpitImmediateClose(t *testing.T) {
	t.Run("body_too_large_gzip_bomb_and_truncate_do_not_drain_tarpit", func(t *testing.T) {
		mux := http.NewServeMux()
		dripTarpit := func(w http.ResponseWriter, r *http.Request, initial []byte, contentEncoding string) {
			if contentEncoding != "" {
				w.Header().Set("Content-Encoding", contentEncoding)
			}
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(initial)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			// Drip 1 byte every 500ms; draining 64 KiB would take hours (or hit 10s RequestTimeout).
			ticker := time.NewTicker(500 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-r.Context().Done():
					return
				case <-ticker.C:
					if _, err := w.Write([]byte("x")); err != nil {
						return
					}
					if fl, ok := w.(http.Flusher); ok {
						fl.Flush()
					}
				}
			}
		}

		mux.HandleFunc("/tarpit-plain", func(w http.ResponseWriter, r *http.Request) {
			dripTarpit(w, r, []byte(strings.Repeat("A", 512)), "")
		})
		mux.HandleFunc("/tarpit-gzip", func(w http.ResponseWriter, r *http.Request) {
			var b strings.Builder
			gz := gzip.NewWriter(&b)
			_, _ = gz.Write([]byte(strings.Repeat("B", 4096)))
			_ = gz.Flush()
			dripTarpit(w, r, []byte(b.String()), "gzip")
		})
		mux.HandleFunc("/tarpit-chained", func(w http.ResponseWriter, r *http.Request) {
			dripTarpit(w, r, []byte("irrelevant"), "gzip, br, zstd, deflate")
		})

		srv := httptest.NewTLSServer(mux)
		defer srv.Close()

		dl := NewDownloader(
			WithInsecureSkipVerify(true),
			WithMaxBodyBytes(128),
			WithRequestTimeout(10*time.Second),
		)
		defer dl.Close()

		// 1. Uncompressed BodyTooLargeError returns immediately without draining 64 KiB.
		start := time.Now()
		_, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/tarpit-plain"),
		})
		elapsed := time.Since(start)
		var tooLarge *anansi.BodyTooLargeError
		if !errors.As(err, &tooLarge) {
			t.Fatalf("tarpit-plain err = %v, want *anansi.BodyTooLargeError", err)
		}
		if elapsed > 1500*time.Millisecond {
			t.Fatalf("tarpit-plain took %v (likely drained under active reqCtx)", elapsed)
		}

		// 2. Compressed decompression bomb returns immediately without draining 64 KiB.
		start = time.Now()
		_, err = dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/tarpit-gzip"),
		})
		elapsed = time.Since(start)
		if !errors.As(err, &tooLarge) {
			t.Fatalf("tarpit-gzip err = %v, want *anansi.BodyTooLargeError", err)
		}
		if elapsed > 1500*time.Millisecond {
			t.Fatalf("tarpit-gzip took %v (likely drained under active reqCtx)", elapsed)
		}

		// 3. Chained Content-Encoding bomb closes immediately without draining.
		start = time.Now()
		_, err = dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/tarpit-chained"),
		})
		elapsed = time.Since(start)
		if !errors.Is(err, ErrTooManyContentEncodings) {
			t.Fatalf("tarpit-chained err = %v, want ErrTooManyContentEncodings", err)
		}
		if elapsed > 1500*time.Millisecond {
			t.Fatalf("tarpit-chained took %v (likely drained under active reqCtx)", elapsed)
		}

		// 4. TruncateOnMaxBody also closes immediately without draining 64 KiB.
		dlTrunc := NewDownloader(
			WithInsecureSkipVerify(true),
			WithMaxBodyBytes(128),
			WithTruncateOnMaxBody(true),
			WithRequestTimeout(10*time.Second),
		)
		defer dlTrunc.Close()

		start = time.Now()
		resp, err := dlTrunc.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/tarpit-plain"),
		})
		elapsed = time.Since(start)
		if err != nil {
			t.Fatalf("tarpit-plain truncate err = %v", err)
		}
		if len(resp.Body) != 128 {
			t.Fatalf("truncated len = %d, want 128", len(resp.Body))
		}
		if elapsed > 1500*time.Millisecond {
			t.Fatalf("tarpit-plain truncate took %v (likely drained under active reqCtx)", elapsed)
		}
	})

	t.Run("read_error_closes_without_draining_and_clean_response_reuses_keepalive", func(t *testing.T) {
		frc := &failingReaderCloser{}
		canceled := false
		raw := &rawResponse{
			statusCode:    http.StatusOK,
			finalURL:      "https://example.test/fail",
			headers:       http.Header{"Content-Type": {"text/plain"}},
			body:          frc,
			contentLength: -1,
		}
		_, err := buildBufferedResponse(
			anansi.NewRequest("https://example.test/fail"),
			http.MethodGet,
			"",
			raw,
			raw.headers,
			frc,
			nil,
			nil,
			false,
			1024,
			false,
			pool.Default,
			func() { canceled = true },
		)
		if err == nil {
			t.Fatal("expected read error, got nil")
		}
		if frc.reads != 1 {
			t.Fatalf("expected exactly 1 read (no drain after read error), got %d", frc.reads)
		}
		if !frc.closed || !canceled {
			t.Fatalf("expected raw body closed (%v) and context canceled (%v)", frc.closed, canceled)
		}

		// Verify clean responses still reuse HTTP/1.1 keep-alive connections.
		var (
			mu    sync.Mutex
			addrs []string
		)
		kaSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			addrs = append(addrs, r.RemoteAddr)
			mu.Unlock()
			w.Header().Set("Content-Encoding", "gzip")
			gz := gzip.NewWriter(w)
			_, _ = gz.Write([]byte("keepalive-ok"))
			_ = gz.Close()
		}))
		defer kaSrv.Close()

		dl := NewDownloader(WithInsecureSkipVerify(true), WithDisableHTTP2(true))
		defer dl.Close()

		for range 2 {
			resp, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(kaSrv.URL + "/ka"),
			})
			if err != nil {
				t.Fatalf("keepalive download failed: %v", err)
			}
			if string(resp.Body) != "keepalive-ok" {
				t.Fatalf("body = %q, want keepalive-ok", resp.Body)
			}
		}
		mu.Lock()
		defer mu.Unlock()
		if len(addrs) != 2 || addrs[0] != addrs[1] {
			t.Fatalf("expected HTTP/1.1 keep-alive connection reuse across clean responses, got remote addrs %v", addrs)
		}
	})
}

func TestWave9B_3_CookieJarIsolationAccountProxyProfileAndEviction(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/login", func(w http.ResponseWriter, r *http.Request) {
		user := r.URL.Query().Get("user")
		http.SetCookie(w, &http.Cookie{Name: "sid", Value: user, Path: "/"})
		if r.URL.Query().Get("status") == "403" {
			w.WriteHeader(http.StatusForbidden)
		}
		_, _ = io.WriteString(w, "ok:"+user)
	})
	mux.HandleFunc("/whoami", func(w http.ResponseWriter, r *http.Request) {
		val := ""
		if c, err := r.Cookie("sid"); err == nil {
			val = c.Value
		}
		w.Header().Set("X-SID", val)
		_, _ = io.WriteString(w, "sid="+val)
	})

	originSrv := httptest.NewTLSServer(mux)
	defer originSrv.Close()

	proxySrv, _ := startTestCONNECTProxy(t)
	defer proxySrv.Close()

	t.Run("multi_account_isolation_on_same_proxy_and_direct_egress", func(t *testing.T) {
		dl := NewDownloader(WithInsecureSkipVerify(true), WithCookies(true))
		defer dl.Close()

		proxy := &anansi.ProxyEndpoint{ID: "shared-proxy", URL: proxySrv.URL}
		for _, mode := range []struct {
			name  string
			proxy *anansi.ProxyEndpoint
		}{
			{"shared_proxy", proxy},
			{"direct_egress", nil},
		} {
			mkReq := func(path, acctID string) *anansi.Request {
				req := anansi.NewRequest(originSrv.URL + path)
				if acctID != "" {
					_ = req.SetMeta(anansi.AccountIDMetaKey, acctID)
				}
				return req
			}

			if _, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: mkReq("/login?user=alice", "acct-alice"),
				Proxy:   mode.proxy,
			}); err != nil {
				t.Fatalf("%s alice login: %v", mode.name, err)
			}

			// acct-bob MUST NOT see acct-alice's cookie on the same proxy/direct egress.
			respBobBefore, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: mkReq("/whoami", "acct-bob"),
				Proxy:   mode.proxy,
			})
			if err != nil {
				t.Fatalf("%s bob whoami before login: %v", mode.name, err)
			}
			if got := respBobBefore.Headers.Get("X-SID"); got != "" {
				t.Fatalf("%s acct-bob leaked acct-alice cookie: %q", mode.name, got)
			}

			// acct-bob logs in; both accounts retain their own independent cookies.
			if _, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: mkReq("/login?user=bob", "acct-bob"),
				Proxy:   mode.proxy,
			}); err != nil {
				t.Fatalf("%s bob login: %v", mode.name, err)
			}
			respAlice, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: mkReq("/whoami", "acct-alice"),
				Proxy:   mode.proxy,
			})
			if err != nil {
				t.Fatalf("%s alice whoami: %v", mode.name, err)
			}
			if got := respAlice.Headers.Get("X-SID"); got != "alice" {
				t.Fatalf("%s alice X-SID = %q, want alice", mode.name, got)
			}
			respBob, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: mkReq("/whoami", "acct-bob"),
				Proxy:   mode.proxy,
			})
			if err != nil {
				t.Fatalf("%s bob whoami: %v", mode.name, err)
			}
			if got := respBob.Headers.Get("X-SID"); got != "bob" {
				t.Fatalf("%s bob X-SID = %q, want bob", mode.name, got)
			}
		}
	})

	t.Run("identity_middleware_403_rotation_starts_with_clean_jar", func(t *testing.T) {
		var pChrome, pFirefox anansi.BrowserProfile
		for _, p := range anansi.BuiltinProfiles(anansi.CategoryChrome) {
			if p.TLSKey == "chrome_131" && p.OS == "macos" {
				pChrome = p.Clone()
				break
			}
		}
		for _, p := range anansi.BuiltinProfiles(anansi.CategoryFirefox) {
			if p.TLSKey == "firefox_135" && p.OS == "macos" {
				pFirefox = p.Clone()
				break
			}
		}
		if pChrome.TLSKey == "" || pFirefox.TLSKey == "" {
			t.Fatal("missing chrome_131 or firefox_135 root profile")
		}

		picker := anansi.NewProfilePicker(anansi.WithProfiles(pChrome, pFirefox))
		dl := NewDownloader(WithInsecureSkipVerify(true), WithCookies(true))
		defer dl.Close()

		chain := anansi.Chain(
			dl.Download,
			anansi.IdentityMiddleware(picker, anansi.WithRotateOnStatus(http.StatusForbidden)),
		)

		// First request sets burnt cookie and returns 403 -> triggers IdentityMiddleware rotation.
		a1 := &anansi.Attempt{Request: anansi.NewRequest(originSrv.URL + "/login?user=burnt&status=403")}
		resp1, err := chain(context.Background(), a1)
		if err != nil {
			t.Fatalf("first attempt failed: %v", err)
		}
		if resp1.StatusCode != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", resp1.StatusCode)
		}
		firstTLSKey := a1.Profile.TLSKey

		// Second request uses rotated TLS fingerprint and MUST start with a clean cookie jar.
		a2 := &anansi.Attempt{Request: anansi.NewRequest(originSrv.URL + "/whoami")}
		resp2, err := chain(context.Background(), a2)
		if err != nil {
			t.Fatalf("second attempt failed: %v", err)
		}
		if a2.Profile.TLSKey == firstTLSKey {
			t.Fatalf("expected IdentityMiddleware to rotate TLSKey away from %q", firstTLSKey)
		}
		if got := resp2.Headers.Get("X-SID"); got != "" {
			t.Fatalf("rotated TLS fingerprint %q inherited burnt cookie %q from %q", a2.Profile.TLSKey, got, firstTLSKey)
		}
	})

	t.Run("proxy_jars_strictly_bounded_by_max_pool_size_lru_and_ttl", func(t *testing.T) {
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
		cfg.MaxPoolSize = 3
		cfg.ClientPoolTTL = 2 * time.Minute
		cfg.ClientCleanupInterval = 10 * time.Minute
		cfg.now = clock
		dl := NewDownloaderWithConfig(cfg)
		defer dl.Close()

		for i := range 10 {
			mu.Lock()
			now = now.Add(time.Second)
			mu.Unlock()
			req := anansi.NewRequest(fmt.Sprintf("%s/login?user=u%d", originSrv.URL, i))
			_ = req.SetMeta(anansi.AccountIDMetaKey, fmt.Sprintf("acct-%d", i))
			if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: req}); err != nil {
				t.Fatalf("acct-%d login: %v", i, err)
			}
			dl.tlsClient.mu.RLock()
			jarCount := len(dl.tlsClient.proxyJars)
			poolCount := len(dl.tlsClient.pool)
			dl.tlsClient.mu.RUnlock()
			if jarCount > cfg.MaxPoolSize {
				t.Fatalf("step %d: proxyJars len = %d exceeds MaxPoolSize %d", i, jarCount, cfg.MaxPoolSize)
			}
			if poolCount > cfg.MaxPoolSize {
				t.Fatalf("step %d: pool len = %d exceeds MaxPoolSize %d", i, poolCount, cfg.MaxPoolSize)
			}
		}

		mu.Lock()
		now = now.Add(5 * time.Minute)
		mu.Unlock()
		dl.PruneIdleClients()

		dl.tlsClient.mu.RLock()
		remaining := len(dl.tlsClient.proxyJars)
		dl.tlsClient.mu.RUnlock()
		if remaining != 0 {
			t.Fatalf("expected 0 proxyJars after TTL expiry, got %d", remaining)
		}
	})

	t.Run("concurrent_multi_account_race_safe", func(t *testing.T) {
		dl := NewDownloader(WithInsecureSkipVerify(true), WithCookies(true))
		defer dl.Close()

		var wg sync.WaitGroup
		var errs atomic.Int64
		for i := range 8 {
			acct := fmt.Sprintf("acct-%d", i)
			wg.Add(1)
			go func(id string) {
				defer wg.Done()
				loginReq := anansi.NewRequest(originSrv.URL + "/login?user=" + id)
				_ = loginReq.SetMeta(anansi.AccountIDMetaKey, id)
				if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: loginReq}); err != nil {
					errs.Add(1)
					return
				}
				whoReq := anansi.NewRequest(originSrv.URL + "/whoami")
				_ = whoReq.SetMeta(anansi.AccountIDMetaKey, id)
				resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: whoReq})
				if err != nil || resp.Headers.Get("X-SID") != id {
					errs.Add(1)
				}
			}(acct)
		}
		wg.Wait()
		if errs.Load() != 0 {
			t.Fatalf("concurrent multi-account cookie isolation had %d failures", errs.Load())
		}
	})
}

func TestWave9B_4_ChromiumGREASEAndSafariParityAndAliasReconciliation(t *testing.T) {
	t.Run("chromium_grease_per_major_rotation", func(t *testing.T) {
		wantSecCHUA := map[string]string{
			"chrome_124": `"Chromium";v="124", "Google Chrome";v="124", "Not-A.Brand";v="99"`,
			"chrome_131": `"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"`,
			"chrome_133": `"Not(A:Brand";v="99", "Google Chrome";v="133", "Chromium";v="133"`,
			"chrome_144": `"Not(A:Brand";v="8", "Chromium";v="144", "Google Chrome";v="144"`,
			"chrome_146": `"Chromium";v="146", "Not-A.Brand";v="24", "Google Chrome";v="146"`,
			"chrome_150": `"Not;A=Brand";v="8", "Chromium";v="150", "Google Chrome";v="150"`,
			"chrome_152": `"Chromium";v="152", "Not?A_Brand";v="24", "Google Chrome";v="152"`,
			"chrome_154": `"Chromium";v="154", "Google Chrome";v="154", "Not A(Brand";v="99"`,
		}
		for name, want := range wantSecCHUA {
			p, ok := LookupProfile(name)
			if !ok {
				t.Fatalf("LookupProfile(%q) failed", name)
			}
			got := p.DefaultHeaders.Get("Sec-Ch-Ua")
			if strings.Contains(got, `"Not)A;Brand";v="99"`) {
				t.Errorf("%s still hardcodes Not)A;Brand v=99: %q", name, got)
			}
			if got != want {
				t.Errorf("%s Sec-Ch-Ua = %q, want %q", name, got, want)
			}
		}

		// Verify chrome_133 matches root identity_profiles.go byte-for-byte.
		for _, rp := range anansi.BuiltinProfiles(anansi.CategoryChrome) {
			if rp.TLSKey == "chrome_133" {
				if got := ProfileChrome133.DefaultHeaders.Get("Sec-Ch-Ua"); got != rp.Headers["Sec-Ch-Ua"] {
					t.Fatalf("ProfileChrome133 Sec-Ch-Ua = %q, want root identity_profiles.go %q", got, rp.Headers["Sec-Ch-Ua"])
				}
				break
			}
		}
	})

	t.Run("safari_desktop_and_ios_ua_parity", func(t *testing.T) {
		if !strings.Contains(ProfileSafari27_2.UserAgent, "Version/27.2 Safari/605.1.15") {
			t.Errorf("ProfileSafari27_2 UA = %q, want Version/27.2 Safari/605.1.15", ProfileSafari27_2.UserAgent)
		}
		if strings.Contains(ProfileSafari27_2.UserAgent, "Version/18.3") {
			t.Errorf("ProfileSafari27_2 UA still has contradictory Version/18.3: %q", ProfileSafari27_2.UserAgent)
		}
		if !strings.Contains(ProfileSafariIOS26_0.UserAgent, "Version/26.0") || !strings.Contains(ProfileSafariIOS26_0.UserAgent, "iPhone OS 18_6") {
			t.Errorf("ProfileSafariIOS26_0 UA = %q, want iPhone OS 18_6 + Version/26.0", ProfileSafariIOS26_0.UserAgent)
		}
		if strings.Contains(ProfileSafariIOS26_0.UserAgent, "Version/18.5") {
			t.Errorf("ProfileSafariIOS26_0 UA still has contradictory Version/18.5: %q", ProfileSafariIOS26_0.UserAgent)
		}
	})

	t.Run("aliased_attempt_profile_reconciles_headers_coherently", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			for _, h := range []string{
				"User-Agent",
				"Sec-Ch-Ua",
				"Sec-Ch-Ua-Mobile",
				"Sec-Ch-Ua-Platform",
				"Accept",
				"X-Caller-Keep",
			} {
				w.Header().Set("Echo-"+h, r.Header.Get(h))
			}
			_, _ = io.WriteString(w, "ok")
		}))
		defer srv.Close()

		findRootProfile := func(cat anansi.BrowserCategory, name string) anansi.BrowserProfile {
			for _, bp := range anansi.BuiltinProfiles(cat) {
				if bp.Name == name {
					return bp.Clone()
				}
			}
			t.Fatalf("root profile %q not found in %q", name, cat)
			return anansi.BrowserProfile{}
		}

		dl := NewDownloader(WithInsecureSkipVerify(true))
		defer dl.Close()

		runWithProfile := func(bp anansi.BrowserProfile) *anansi.Response {
			picker := anansi.NewProfilePicker(anansi.WithProfiles(bp))
			chain := anansi.Chain(dl.Download, anansi.IdentityMiddleware(picker))
			req := anansi.NewRequest(srv.URL+"/echo", anansi.WithHeader("X-Caller-Keep", "keep"))
			resp, err := chain(context.Background(), &anansi.Attempt{Request: req})
			if err != nil {
				t.Fatalf("profile %q download failed: %v", bp.Name, err)
			}
			if got := resp.Headers.Get("Echo-X-Caller-Keep"); got != "keep" {
				t.Fatalf("profile %q dropped caller header: got %q", bp.Name, got)
			}
			return resp
		}

		// 1. Aliased Chrome 132 Windows -> Chrome 133 TLS: must reconcile to Chrome 133 coherent headers.
		resp132 := runWithProfile(findRootProfile(anansi.CategoryChrome, "chrome_132_windows"))
		if got := resp132.Headers.Get("Echo-User-Agent"); got != ProfileChrome133.UserAgent {
			t.Errorf("aliased chrome_132_windows UA = %q, want %q", got, ProfileChrome133.UserAgent)
		}
		if got := resp132.Headers.Get("Echo-Sec-Ch-Ua"); got != ProfileChrome133.DefaultHeaders.Get("Sec-Ch-Ua") {
			t.Errorf("aliased chrome_132_windows Sec-Ch-Ua = %q, want %q", got, ProfileChrome133.DefaultHeaders.Get("Sec-Ch-Ua"))
		}
		if got := resp132.Headers.Get("Echo-Sec-Ch-Ua-Platform"); got != `"macOS"` {
			t.Errorf("aliased chrome_132_windows platform = %q, want \"macOS\"", got)
		}

		// 2. Aliased Mobile Android Chrome -> Desktop Chrome 133 TLS: must reconcile mobile/OS headers.
		respAndroid := runWithProfile(findRootProfile(anansi.CategoryMobileChrome, "chrome_132_android_pixel"))
		if got := respAndroid.Headers.Get("Echo-Sec-Ch-Ua-Mobile"); got != "?0" {
			t.Errorf("aliased chrome_132_android_pixel Sec-Ch-Ua-Mobile = %q, want ?0", got)
		}
		if got := respAndroid.Headers.Get("Echo-Sec-Ch-Ua-Platform"); got != `"macOS"` {
			t.Errorf("aliased chrome_132_android_pixel Sec-Ch-Ua-Platform = %q, want \"macOS\"", got)
		}

		// 3. Aliased Safari 17.6 macOS -> Safari 27.2 TLS: must emit Safari 27.2 UA and no Sec-Ch-Ua.
		respSafari := runWithProfile(findRootProfile(anansi.CategorySafari, "safari_17_6_macos"))
		if got := respSafari.Headers.Get("Echo-User-Agent"); got != ProfileSafari27_2.UserAgent {
			t.Errorf("aliased safari_17_6_macos UA = %q, want %q", got, ProfileSafari27_2.UserAgent)
		}
		if got := respSafari.Headers.Get("Echo-Sec-Ch-Ua"); got != "" {
			t.Errorf("aliased safari_17_6_macos leaked Sec-Ch-Ua = %q", got)
		}

		// 4. Aliased Firefox 134 Linux -> Firefox 135 TLS: must emit Firefox 135 UA.
		respFF := runWithProfile(findRootProfile(anansi.CategoryFirefox, "firefox_134_linux"))
		if got := respFF.Headers.Get("Echo-User-Agent"); got != ProfileFirefox135.UserAgent {
			t.Errorf("aliased firefox_134_linux UA = %q, want %q", got, ProfileFirefox135.UserAgent)
		}

		// 5. Mismatched browser with empty TLSKey falling back to Chrome 150 default -> reconciles to Chrome 150.
		ffNoKey := findRootProfile(anansi.CategoryFirefox, "firefox_135_linux")
		ffNoKey.TLSKey = ""
		respFallback := runWithProfile(ffNoKey)
		if got := respFallback.Headers.Get("Echo-User-Agent"); got != ProfileChrome150.UserAgent {
			t.Errorf("firefox empty TLSKey fallback UA = %q, want %q", got, ProfileChrome150.UserAgent)
		}

		// 6. Exact-match Chrome 133 Windows preserves Windows UA and Sec-Ch-Ua-Platform.
		chrome133Win := findRootProfile(anansi.CategoryChrome, "chrome_133_windows")
		respExact := runWithProfile(chrome133Win)
		if got := respExact.Headers.Get("Echo-User-Agent"); got != chrome133Win.UA {
			t.Errorf("exact chrome_133_windows UA = %q, want %q", got, chrome133Win.UA)
		}
		if got := respExact.Headers.Get("Echo-Sec-Ch-Ua-Platform"); got != `"Windows"` {
			t.Errorf("exact chrome_133_windows platform = %q, want \"Windows\"", got)
		}

		// 7. Exact-match Edge 133 Windows preserves Edge 133 UA over Chromium 133 TLS.
		edge133Win := findRootProfile(anansi.CategoryEdge, "edge_133_windows")
		respEdge := runWithProfile(edge133Win)
		if got := respEdge.Headers.Get("Echo-User-Agent"); got != edge133Win.UA {
			t.Errorf("exact edge_133_windows UA = %q, want %q", got, edge133Win.UA)
		}
	})
}

func TestWave9B_5_PreBodyContentTypeGate(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/html", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "Text/HTML; charset=utf-8")
		_, _ = io.WriteString(w, "<html>ok</html>")
	})
	mux.HandleFunc("/json", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "APPLICATION/JSON; charset=UTF-8")
		_, _ = io.WriteString(w, `{"ok":true}`)
	})
	mux.HandleFunc("/css", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/css")
		_, _ = io.WriteString(w, "body{}")
	})
	mux.HandleFunc("/missing-ct", func(w http.ResponseWriter, _ *http.Request) {
		w.Header()["Content-Type"] = nil
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "raw-bytes")
	})
	mux.HandleFunc("/no-content", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/video-tarpit-bomb", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp4")
		// Declared 4-layer Content-Encoding bomb + slow-drip body: must be rejected
		// by Content-Type gate BEFORE decompression and WITHOUT draining!
		w.Header().Set("Content-Encoding", "gzip, br, zstd, deflate")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("not-even-gzip"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-ticker.C:
				if _, err := w.Write([]byte("x")); err != nil {
					return
				}
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
			}
		}
	})

	srv := httptest.NewTLSServer(mux)
	defer srv.Close()

	t.Run("allowed_and_blocked_prefixes_and_precedence", func(t *testing.T) {
		dl := NewDownloader(
			WithInsecureSkipVerify(true),
			WithAllowedContentTypes("TEXT/", "application/json"),
			WithBlockedContentTypes("text/css"),
		)
		defer dl.Close()

		for _, path := range []string{"/html", "/json", "/no-content"} {
			resp, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(srv.URL + path),
			})
			if err != nil {
				t.Fatalf("%s unexpectedly rejected: %v", path, err)
			}
			_ = resp.Close()
		}

		for _, path := range []string{"/css", "/missing-ct", "/video-tarpit-bomb"} {
			start := time.Now()
			_, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(srv.URL + path),
			})
			elapsed := time.Since(start)
			if !errors.Is(err, ErrDisallowedContentType) {
				t.Fatalf("%s err = %v, want ErrDisallowedContentType", path, err)
			}
			if elapsed > 1500*time.Millisecond {
				t.Fatalf("%s took %v (likely drained slow-drip body)", path, elapsed)
			}
		}
	})

	t.Run("blocklist_only_rejects_before_decompression_and_not_tls_error", func(t *testing.T) {
		dl := NewDownloader(
			WithInsecureSkipVerify(true),
			WithBlockedContentTypes("VIDEO/", "application/octet-stream"),
			WithRequestTimeout(10*time.Second),
		)
		defer dl.Close()

		// HTML allowed when only blocklist is set.
		if _, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/html"),
		}); err != nil {
			t.Fatalf("/html unexpectedly failed: %v", err)
		}

		// Video tarpit with 4-layer encoding bomb rejected immediately with ErrDisallowedContentType
		// (proving pre-decompression check and immediate close without draining).
		start := time.Now()
		_, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/video-tarpit-bomb"),
		})
		elapsed := time.Since(start)
		if !errors.Is(err, ErrDisallowedContentType) {
			t.Fatalf("err = %v, want ErrDisallowedContentType", err)
		}
		if IsTLSHandshakeError(err) {
			t.Fatalf("ErrDisallowedContentType must not be classified as TLS handshake error")
		}
		if elapsed > 1500*time.Millisecond {
			t.Fatalf("video tarpit took %v, expected immediate close", elapsed)
		}
	})
}
