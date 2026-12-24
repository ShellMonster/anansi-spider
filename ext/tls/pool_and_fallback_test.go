package tls

import (
	"context"
	cryptotls "crypto/tls"
	"crypto/x509"
	"errors"
	"io"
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
)

// startTestCONNECTProxy starts a minimal HTTP/HTTPS CONNECT proxy for tests.
func startTestCONNECTProxy(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Method == http.MethodConnect {
			targetConn, err := net.DialTimeout("tcp", r.Host, 5*time.Second)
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
		// Plain HTTP proxy forwarding.
		outReq := r.Clone(r.Context())
		outReq.RequestURI = ""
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
	t.Cleanup(proxySrv.Close)
	return proxySrv, &hits
}

func TestProxyRouting(t *testing.T) {
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "via-proxy-ok")
	}))
	defer target.Close()

	proxySrv, hits := startTestCONNECTProxy(t)

	before := hits.Load()
	dl := NewDownloader(WithInsecureSkipVerify(true))
	defer dl.Close()

	resp, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(target.URL + "/check"),
		Proxy: &anansi.ProxyEndpoint{
			ID:  "proxy-a",
			URL: proxySrv.URL,
		},
	})
	if err != nil {
		t.Fatalf("proxy download failed: %v", err)
	}
	if string(resp.Body) != "via-proxy-ok" {
		t.Fatalf("body=%q, want via-proxy-ok", resp.Body)
	}
	if hits.Load() <= before {
		t.Fatalf("expected proxy CONNECT tunnel hit, got 0")
	}
	if resp.EgressIP != "127.0.0.1" {
		t.Fatalf("EgressIP=%q, want 127.0.0.1", resp.EgressIP)
	}
}

func TestClientPoolBoundedLRUEvictionIdleTTLAndClose(t *testing.T) {
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer target.Close()

	proxySrv, _ := startTestCONNECTProxy(t)

	var mu sync.Mutex
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	cfg := DefaultConfig()
	cfg.InsecureSkipVerify = true
	cfg.MaxPoolSize = 2
	cfg.ClientPoolTTL = 2 * time.Minute
	cfg.ClientCleanupInterval = 30 * time.Second
	cfg.now = clock

	dl := NewDownloaderWithConfig(cfg)

	// 1. Create 3 distinct proxy keys -> MaxPoolSize=2 must evict LRU so size stays <= 2.
	for i, pid := range []string{"p1", "p2", "p3"} {
		advance(time.Second)
		_, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(target.URL + "/"),
			Proxy:   &anansi.ProxyEndpoint{ID: pid, URL: proxySrv.URL},
		})
		if err != nil {
			t.Fatalf("req %d (%s) failed: %v", i, pid, err)
		}
		if got := dl.PoolStats().TLSClientPoolSize; got > 2 {
			t.Fatalf("pool size=%d exceeded MaxPoolSize=2 after %s", got, pid)
		}
	}
	if got := dl.PoolStats().TLSClientPoolSize; got != 2 {
		t.Fatalf("expected pool size 2, got %d", got)
	}

	// 2. Advance past ClientPoolTTL -> PruneIdleClients must evict all idle clients.
	advance(3 * time.Minute)
	evicted := dl.PruneIdleClients()
	if evicted != 2 {
		t.Fatalf("PruneIdleClients evicted=%d, want 2", evicted)
	}
	if got := dl.PoolStats().TLSClientPoolSize; got != 0 {
		t.Fatalf("expected pool size 0 after prune, got %d", got)
	}

	// 3. Expired ProxyEndpoint.ExpiresAt is pruned cleanly.
	_, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(target.URL + "/"),
		Proxy: &anansi.ProxyEndpoint{
			ID:        "expiring",
			URL:       proxySrv.URL,
			ExpiresAt: clock().Add(10 * time.Second),
		},
	})
	if err != nil {
		t.Fatalf("expiring proxy req failed: %v", err)
	}
	advance(15 * time.Second)
	if evicted := dl.PruneIdleClients(); evicted != 1 {
		t.Fatalf("expected 1 expired proxy evicted, got %d", evicted)
	}

	// 4. Close() empties pools, is idempotent, and rejects further Download calls.
	_, err = dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(target.URL + "/"),
	})
	if err != nil {
		t.Fatalf("direct req failed: %v", err)
	}
	if err := dl.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}
	if err := dl.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
	if stats := dl.PoolStats(); stats.TLSClientPoolSize != 0 {
		t.Fatalf("expected empty pool after Close, got %+v", stats)
	}
	if _, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(target.URL + "/"),
	}); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}
}

func TestHostBoundTargetIPAcrossCrossHostRedirect(t *testing.T) {
	// Server B: redirect destination (distinct listener).
	srvB := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "reached-server-B")
	}))
	defer srvB.Close()
	urlB, _ := url.Parse(srvB.URL)

	// Server A: redirects from origin.example -> other.example:<portB>/final.
	srvA := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://other.example:"+urlB.Port()+"/final", http.StatusFound)
	}))
	defer srvA.Close()
	urlA, _ := url.Parse(srvA.URL)

	var (
		mu          sync.Mutex
		dialedAddrs []string
	)
	customDial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		mu.Lock()
		dialedAddrs = append(dialedAddrs, addr)
		mu.Unlock()
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		// Route synthetic host "other.example" to srvB's loopback IP ONLY if it was
		// NOT wrongly rewritten to srvA's TargetIP!
		if host == "other.example" {
			return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, net.JoinHostPort("127.0.0.1", port))
		}
		return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, addr)
	}

	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithDialContext(customDial),
	)
	defer dl.Close()

	// Pass TargetIP = "127.0.0.1" bound ONLY to origin.example.
	resp, err := dl.Download(context.Background(), &anansi.Attempt{
		Request:  anansi.NewRequest("https://origin.example:" + urlA.Port() + "/start"),
		TargetIP: "127.0.0.1",
	})
	if err != nil {
		t.Fatalf("cross-host redirect failed: %v", err)
	}
	if string(resp.Body) != "reached-server-B" {
		t.Fatalf("body=%q, want reached-server-B", resp.Body)
	}

	mu.Lock()
	addrs := append([]string(nil), dialedAddrs...)
	mu.Unlock()

	if len(addrs) < 2 {
		t.Fatalf("expected >= 2 dials, got %v", addrs)
	}
	if addrs[0] != "127.0.0.1:"+urlA.Port() {
		t.Fatalf("first dial=%q, want 127.0.0.1:%s", addrs[0], urlA.Port())
	}
	// Crucial invariant: redirect host other.example MUST NOT be rewritten to 127.0.0.1!
	if addrs[1] != "other.example:"+urlB.Port() {
		t.Fatalf("cross-host redirect dial=%q was misrouted; want other.example:%s", addrs[1], urlB.Port())
	}
}

func TestIsTLSHandshakeError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"context_canceled", context.Canceled, false},
		{"context_deadline", context.DeadlineExceeded, false},
		{"err_closed", ErrClosed, false},
		{"err_unknown_profile", ErrUnknownProfile, false},
		{"connection_refused", errors.New("dial tcp 127.0.0.1:443: connect: connection refused"), false},
		{"no_such_host", errors.New("lookup example.invalid: no such host"), false},
		{"io_timeout", errors.New("read tcp 127.0.0.1:443: i/o timeout"), false},
		{"unsupported_scheme_mailto", errors.New(`Get "mailto:test@example.com": unsupported protocol scheme "mailto"`), false},
		{"unsupported_scheme_ftp", errors.New(`Get "ftp://example.com/file": unsupported protocol scheme "ftp"`), false},
		{"anansi_tls_prefix", errors.New("anansi/tls: invalid request URL"), false},

		{"stdlib_alert", cryptotls.AlertError(40), true},
		{"stdlib_record_header", cryptotls.RecordHeaderError{Msg: "first record does not look like a TLS handshake"}, true},
		{"stdlib_cert_verify", &cryptotls.CertificateVerificationError{Err: errors.New("expired")}, true},
		{"x509_unknown_authority", x509.UnknownAuthorityError{}, true},
		{"x509_hostname", x509.HostnameError{Host: "example.com"}, true},
		{"x509_cert_invalid", x509.CertificateInvalidError{}, true},
		{"bogdanfinn_remote_alert", errors.New("remote error: tls: protocol version not supported"), true},
		{"bogdanfinn_local_alert", errors.New("local error: tls: bad record MAC"), true},
		{"tls_handshake_timeout_msg", errors.New("tls handshake failure"), true},
		{"protocol_version_not_supported", errors.New("protocol version not supported"), true},
		{"unrecognized_name", errors.New("tls: unrecognized name"), true},
		{"first_record_not_tls", errors.New("tls: first record does not look like a TLS handshake"), true},
		{"x509_string", errors.New("x509: certificate signed by unknown authority"), true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsTLSHandshakeError(tc.err); got != tc.want {
				t.Fatalf("IsTLSHandshakeError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestUnknownProfileReturnsErrUnknownProfile(t *testing.T) {
	dl := NewDownloader(
		WithProfile(Profile{
			Name:         "fake_browser",
			TLSClientKey: "does_not_exist_999",
		}),
	)
	defer dl.Close()

	_, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://127.0.0.1:1/never"),
	})
	if !errors.Is(err, ErrUnknownProfile) {
		t.Fatalf("expected ErrUnknownProfile, got %v", err)
	}
	if IsTLSHandshakeError(err) {
		t.Fatalf("ErrUnknownProfile must not classify as TLS handshake error: %v", err)
	}
}

func TestUnsupportedProtocolSchemeRedirectIsNotTLSError(t *testing.T) {
	for _, target := range []string{"mailto:test@example.com", "ftp://example.com/resource"} {
		t.Run(strings.Split(target, ":")[0], func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				http.Redirect(w, r, target, http.StatusFound)
			}))
			defer srv.Close()

			dl := NewDownloader(WithInsecureSkipVerify(true))
			defer dl.Close()

			_, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(srv.URL + "/redir"),
			})
			if err == nil {
				t.Fatalf("expected error on redirect to %s", target)
			}
			if hits.Load() != 1 {
				t.Fatalf("expected 1 attempt on redirect to %s, got %d hits", target, hits.Load())
			}
			if IsTLSHandshakeError(err) {
				t.Fatalf("redirect to %s erroneously classified as TLS handshake error: %v", target, err)
			}
		})
	}
}

func TestConcurrentDownloadsRaceSafe(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "br")
		_, _ = w.Write(compressBytes(t, "br", []byte("concurrent-ok")))
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithProfileResolver(func(attempt *anansi.Attempt) Profile {
			if attempt.AttemptNum%2 == 0 {
				return ProfileChrome150
			}
			return ProfileFirefox148
		}),
	)
	defer dl.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := range 16 {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			resp, err := dl.Download(context.Background(), &anansi.Attempt{
				Request:    anansi.NewRequest(srv.URL + "/"),
				AttemptNum: n + 1,
			})
			if err != nil {
				errCh <- err
				return
			}
			if string(resp.Body) != "concurrent-ok" {
				errCh <- errors.New("unexpected body: " + string(resp.Body))
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestTLSClientRefCountedEvictionActiveStreamAndRequests(t *testing.T) {
	newStreamingServer := func(t *testing.T) (*httptest.Server, chan struct{}) {
		t.Helper()
		gate := make(chan struct{})
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/stream" {
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "chunk-1|")
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
				select {
				case <-gate:
				case <-r.Context().Done():
					return
				}
				_, _ = io.WriteString(w, "chunk-2")
				return
			}
			_, _ = io.WriteString(w, "fast-ok")
		}))
		t.Cleanup(srv.Close)
		return srv, gate
	}

	t.Run("MaxPoolSize_1_eviction_does_not_abort_active_stream", func(t *testing.T) {
		srv, gate := newStreamingServer(t)
		dl := NewDownloader(
			WithInsecureSkipVerify(true),
			WithMaxPoolSize(1),
			WithProfileResolver(func(attempt *anansi.Attempt) Profile {
				if strings.Contains(attempt.Request.URL, "firefox") {
					return ProfileFirefox148
				}
				return ProfileChrome150
			}),
		)
		defer dl.Close()

		// Open streaming response on Chrome client.
		streamResp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL+"/stream", anansi.WithBodyMode(anansi.BodyStream)),
		})
		if err != nil {
			t.Fatalf("open stream: %v", err)
		}

		buf := make([]byte, len("chunk-1|"))
		if _, err := io.ReadFull(streamResp.BodyStream, buf); err != nil {
			_ = streamResp.Close()
			t.Fatalf("read chunk-1: %v", err)
		}
		if string(buf) != "chunk-1|" {
			_ = streamResp.Close()
			t.Fatalf("got %q, want chunk-1|", buf)
		}

		// Trigger MaxPoolSize=1 eviction with a different profile while streamResp is open.
		otherResp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/fast?profile=firefox"),
		})
		if err != nil {
			close(gate)
			_ = streamResp.Close()
			t.Fatalf("second request failed: %v", err)
		}
		if string(otherResp.Body) != "fast-ok" {
			t.Fatalf("otherResp body=%q, want fast-ok", otherResp.Body)
		}

		// Retired Chrome client MUST NOT be closed until streamResp is closed!
		if got := dl.tlsClient.closedCount.Load(); got != 0 {
			close(gate)
			_ = streamResp.Close()
			t.Fatalf("retired in-flight client was closed prematurely: closedCount=%d", got)
		}

		// Release server gate and verify active stream finishes cleanly.
		close(gate)
		rest, err := io.ReadAll(streamResp.BodyStream)
		if err != nil {
			_ = streamResp.Close()
			t.Fatalf("read chunk-2 after eviction: %v", err)
		}
		if string(rest) != "chunk-2" {
			_ = streamResp.Close()
			t.Fatalf("chunk-2=%q, want chunk-2", rest)
		}

		// Closing the stream releases the last borrow and closes the retired client.
		if err := streamResp.Close(); err != nil {
			t.Fatalf("streamResp.Close: %v", err)
		}
		if got := dl.tlsClient.closedCount.Load(); got != 1 {
			t.Fatalf("expected retired client to close upon release: closedCount=%d, want 1", got)
		}
	})

	t.Run("TTL_and_ExpiresAt_pruning_defers_close_until_release", func(t *testing.T) {
		srv, gate := newStreamingServer(t)
		proxySrv, _ := startTestCONNECTProxy(t)

		var mu sync.Mutex
		now := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
		clock := func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}

		cfg := DefaultConfig()
		cfg.InsecureSkipVerify = true
		cfg.ClientPoolTTL = 20 * time.Second
		cfg.ClientCleanupInterval = 5 * time.Second
		cfg.now = clock

		dl := NewDownloaderWithConfig(cfg)
		defer dl.Close()

		streamResp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL+"/stream", anansi.WithBodyMode(anansi.BodyStream)),
			Proxy: &anansi.ProxyEndpoint{
				ID:        "short-lived",
				URL:       proxySrv.URL,
				ExpiresAt: clock().Add(10 * time.Second),
			},
		})
		if err != nil {
			t.Fatalf("open proxied stream: %v", err)
		}

		buf := make([]byte, len("chunk-1|"))
		if _, err := io.ReadFull(streamResp.BodyStream, buf); err != nil {
			close(gate)
			_ = streamResp.Close()
			t.Fatalf("read chunk-1: %v", err)
		}

		// Advance past both ExpiresAt and ClientPoolTTL and prune while stream is open.
		advance(30 * time.Second)
		if pruned := dl.PruneIdleClients(); pruned != 1 {
			close(gate)
			_ = streamResp.Close()
			t.Fatalf("PruneIdleClients=%d, want 1", pruned)
		}
		if dl.PoolStats().TLSClientPoolSize != 0 {
			t.Fatalf("expected pool size 0 after prune, got %d", dl.PoolStats().TLSClientPoolSize)
		}
		if got := dl.tlsClient.closedCount.Load(); got != 0 {
			close(gate)
			_ = streamResp.Close()
			t.Fatalf("expired in-flight client closed prematurely: closedCount=%d", got)
		}

		close(gate)
		rest, err := io.ReadAll(streamResp.BodyStream)
		if err != nil {
			_ = streamResp.Close()
			t.Fatalf("read chunk-2 after TTL/ExpiresAt prune: %v", err)
		}
		if string(rest) != "chunk-2" {
			_ = streamResp.Close()
			t.Fatalf("chunk-2=%q, want chunk-2", rest)
		}
		if err := streamResp.Close(); err != nil {
			t.Fatalf("streamResp.Close: %v", err)
		}
		if got := dl.tlsClient.closedCount.Load(); got != 1 {
			t.Fatalf("expected retired client closed on stream release: closedCount=%d, want 1", got)
		}
	})
}

func TestTLSClientTargetIPPreservedOnBackgroundContextDial(t *testing.T) {
	inHandler := make(chan struct{})
	releaseHandler := make(chan struct{})

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(inHandler)
		<-releaseHandler
		_, _ = io.WriteString(w, "h2-targetip-ok")
	}))
	defer srv.Close()
	srvURL, _ := url.Parse(srv.URL)

	var (
		mu          sync.Mutex
		dialedAddrs []string
	)
	probeDial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		mu.Lock()
		dialedAddrs = append(dialedAddrs, addr)
		mu.Unlock()
		// Real dial only for loopback server port; synthetic dials return immediately.
		if strings.HasSuffix(addr, ":"+srvURL.Port()) {
			return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, addr)
		}
		return nil, errors.New("synthetic-probe-stop")
	}

	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithDialContext(probeDial),
	)
	defer dl.Close()

	doneCh := make(chan error, 1)
	go func() {
		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("https://orig.example:" + srvURL.Port() + "/wait"),
			TargetIP: "127.0.0.1",
		})
		if err != nil {
			doneCh <- err
			return
		}
		if string(resp.Body) != "h2-targetip-ok" {
			doneCh <- errors.New("unexpected body: " + string(resp.Body))
			return
		}
		doneCh <- nil
	}()

	// Wait until request is actively in-flight inside client.Do.
	<-inHandler

	// Grab the TargetIP-bound pooled client's dialer and verify background
	// HTTP/2 reconnects (context.Background()) remain pinned to orig.example ->
	// 127.0.0.1 without affecting other hosts or unrelated non-TargetIP clients.
	dl.tlsClient.mu.RLock()
	boundKey := tlsClientKey{
		profileKey: DefaultProfile().TLSClientKey,
		proxyKey:   "direct",
		enableH3:   false,
		targetHost: "orig.example",
		targetIP:   "127.0.0.1",
	}
	boundEntry := dl.tlsClient.pool[boundKey]
	dl.tlsClient.mu.RUnlock()
	if boundEntry == nil || boundEntry.dialFn == nil {
		t.Fatalf("expected TargetIP-bound pooled client for key %+v", boundKey)
	}

	// 1. Original host on the bound client MUST resolve to Attempt.TargetIP ("127.0.0.1").
	_, _ = boundEntry.dialFn(context.Background(), "tcp", "orig.example:443")
	// 2. Different host on the bound client MUST NOT be rewritten to Attempt.TargetIP.
	_, _ = boundEntry.dialFn(context.Background(), "tcp", "other.example:443")

	// 3. A concurrent non-TargetIP client MUST NOT inherit orig.example -> 127.0.0.1.
	_, _, relUnbound, err := dl.tlsClient.getClient(ProfileFirefox148, nil, "", "", "orig.example", "")
	if err != nil {
		t.Fatalf("getClient unbound failed: %v", err)
	}
	defer relUnbound()
	dl.tlsClient.mu.RLock()
	unboundEntry := dl.tlsClient.pool[tlsClientKey{
		profileKey: ProfileFirefox148.TLSClientKey,
		proxyKey:   "direct",
		enableH3:   false,
	}]
	dl.tlsClient.mu.RUnlock()
	if unboundEntry == nil || unboundEntry.dialFn == nil {
		t.Fatal("expected unbound pooled client")
	}
	_, _ = unboundEntry.dialFn(context.Background(), "tcp", "orig.example:443")

	close(releaseHandler)
	if err := <-doneCh; err != nil {
		t.Fatalf("in-flight download failed: %v", err)
	}

	mu.Lock()
	got := append([]string(nil), dialedAddrs...)
	mu.Unlock()

	// Expect:
	// [0] "127.0.0.1:<srvPort>" (initial dial)
	// [1] "127.0.0.1:443"       (in-flight context.Background() dial for orig.example on bound client)
	// [2] "other.example:443"   (in-flight context.Background() dial for other.example on bound client)
	// [3] "orig.example:443"    (concurrent dial for orig.example on unrelated unbound client)
	want := []string{
		"127.0.0.1:" + srvURL.Port(),
		"127.0.0.1:443",
		"other.example:443",
		"orig.example:443",
	}
	if len(got) != len(want) {
		t.Fatalf("dialedAddrs=%v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("dialedAddrs[%d]=%q, want %q (all=%v)", i, got[i], want[i], got)
		}
	}
}
