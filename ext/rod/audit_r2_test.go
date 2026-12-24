package rod

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-rod/rod/lib/proto"
	"github.com/ysmood/gson"
)

func TestB01_ChromiumArgsHardeningAndSSRFGuardProxy(t *testing.T) {
	// 1. --disable-popup-blocking must never be passed; WebRTC non-proxied UDP
	// must be disabled when SafeDialer/BlockPrivateIPs is enabled.
	cfgDefault := DefaultConfig()
	cfgDefault.normalize()
	defaultArgs := strings.Join(buildChromiumArgs(cfgDefault, "/tmp/p"), " ")
	if strings.Contains(defaultArgs, "--disable-popup-blocking") {
		t.Fatalf("unexpected --disable-popup-blocking in args: %s", defaultArgs)
	}

	cfgSafe := DefaultConfig()
	cfgSafe.BlockPrivateIPs = true
	cfgSafe.normalize()
	safeArgs := strings.Join(buildChromiumArgs(cfgSafe, "/tmp/p"), " ")
	if strings.Contains(safeArgs, "--disable-popup-blocking") {
		t.Fatalf("unexpected --disable-popup-blocking in safe args: %s", safeArgs)
	}
	if !strings.Contains(safeArgs, "--force-webrtc-ip-handling-policy=disable_non_proxied_udp") {
		t.Fatalf("expected --force-webrtc-ip-handling-policy=disable_non_proxied_udp in safe args: %s", safeArgs)
	}

	// 2. Direct ssrfGuardProxy: allows permitted target, blocks private/loopback
	// on both HTTP and CONNECT, and stops DNS rebinding at dial time.
	allowedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Origin", "allowed")
		_, _ = w.Write([]byte("hello-allowed"))
	}))
	defer allowedSrv.Close()

	sdAllowLoopback := anansi.NewSafeDialer(anansi.WithAllowLoopback(true))
	gp, err := newSSRFGuardProxy(sdAllowLoopback, nil)
	if err != nil {
		t.Fatalf("newSSRFGuardProxy: %v", err)
	}
	defer gp.Close()

	proxyURL, err := url.Parse("http://" + gp.Addr())
	if err != nil {
		t.Fatalf("parse proxyURL: %v", err)
	}
	client := &http.Client{
		Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)},
		Timeout:   5 * time.Second,
	}
	defer client.CloseIdleConnections()

	resp, err := client.Get(allowedSrv.URL + "/ok")
	if err != nil {
		t.Fatalf("GET allowed through guard proxy failed: %v", err)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "hello-allowed" {
		t.Fatalf("unexpected allowed response: status=%d body=%q", resp.StatusCode, string(body))
	}

	// Blocked IMDS IP via plain HTTP aborts connection and records ErrBlockedAddress.
	if _, err := client.Get("http://169.254.169.254/latest/meta-data/"); err == nil {
		t.Fatalf("expected error for blocked IMDS HTTP request")
	}
	if blockErr := gp.blockErrForURL("http://169.254.169.254/latest/meta-data/"); !errors.Is(blockErr, anansi.ErrBlockedAddress) {
		t.Fatalf("blockErrForURL(IMDS) = %v, want ErrBlockedAddress", blockErr)
	}

	// Blocked RFC1918 IP via CONNECT returns 403 and records ErrBlockedAddress.
	conn, err := net.DialTimeout("tcp", gp.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial guard proxy: %v", err)
	}
	_, _ = io.WriteString(conn, "CONNECT 10.0.0.1:443 HTTP/1.1\r\nHost: 10.0.0.1:443\r\n\r\n")
	br := bufio.NewReader(conn)
	connectResp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	_ = conn.Close()
	if err != nil {
		t.Fatalf("read CONNECT response: %v", err)
	}
	if connectResp.StatusCode != http.StatusForbidden {
		t.Fatalf("CONNECT blocked status = %d, want 403", connectResp.StatusCode)
	}
	if blockErr := gp.blockErrForURL("https://10.0.0.1/"); !errors.Is(blockErr, anansi.ErrBlockedAddress) {
		t.Fatalf("blockErrForURL(10.0.0.1) = %v, want ErrBlockedAddress", blockErr)
	}

	// 3. DNS rebinding: resolver returns public IP first, then private IP on dial.
	var lookups atomic.Int32
	rebindSD := anansi.NewSafeDialer(anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(
		func(_ context.Context, _, host string) ([]netip.Addr, error) {
			if lookups.Add(1) == 1 {
				return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
			}
			return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
		},
	)))
	if err := rebindSD.CheckHost(context.Background(), "rebind.example"); err != nil {
		t.Fatalf("initial CheckHost failed unexpectedly: %v", err)
	}
	gpRebind, err := newSSRFGuardProxy(rebindSD, nil)
	if err != nil {
		t.Fatalf("newSSRFGuardProxy(rebind): %v", err)
	}
	defer gpRebind.Close()

	rebindProxyURL, _ := url.Parse("http://" + gpRebind.Addr())
	rebindClient := &http.Client{
		Transport: &http.Transport{Proxy: http.ProxyURL(rebindProxyURL)},
		Timeout:   5 * time.Second,
	}
	defer rebindClient.CloseIdleConnections()

	if _, err := rebindClient.Get("http://rebind.example/"); err == nil {
		t.Fatalf("expected DNS rebinding request to fail")
	}
	if blockErr := gpRebind.blockErrForURL("http://rebind.example/"); !errors.Is(blockErr, anansi.ErrBlockedAddress) {
		t.Fatalf("rebind blockErr = %v, want ErrBlockedAddress", blockErr)
	}

	// 4. Upstream HTTP proxy chaining validates destination via SafeDialer before forwarding.
	var (
		upstreamHits atomic.Int32
		gotProxyAuth string
		authMu       sync.Mutex
	)
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		authMu.Lock()
		gotProxyAuth = r.Header.Get("Proxy-Authorization")
		authMu.Unlock()
		outReq, err := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		outReq.Header = r.Header.Clone()
		outReq.Header.Del("Proxy-Authorization")
		outResp, err := http.DefaultTransport.RoundTrip(outReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer outResp.Body.Close()
		copyProxyResponseHeaders(w.Header(), outResp.Header)
		w.WriteHeader(outResp.StatusCode)
		_, _ = io.Copy(w, outResp.Body)
	}))
	defer upstreamSrv.Close()

	gpChain, err := newSSRFGuardProxy(sdAllowLoopback, &proxyConfig{
		Server:   upstreamSrv.URL,
		Username: "u1",
		Password: "p1",
	})
	if err != nil {
		t.Fatalf("newSSRFGuardProxy(chain): %v", err)
	}
	defer gpChain.Close()

	chainProxyURL, _ := url.Parse("http://" + gpChain.Addr())
	chainClient := &http.Client{
		Transport: &http.Transport{Proxy: http.ProxyURL(chainProxyURL)},
		Timeout:   5 * time.Second,
	}
	defer chainClient.CloseIdleConnections()

	// Blocked target must NOT even reach upstream proxy.
	if _, err := chainClient.Get("http://169.254.169.254/"); err == nil {
		t.Fatalf("expected chained guard proxy to block IMDS")
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("blocked target leaked to upstream proxy (%d hits)", upstreamHits.Load())
	}

	// Allowed target forwards through upstream proxy with credentials.
	chainResp, err := chainClient.Get(allowedSrv.URL + "/chained")
	if err != nil {
		t.Fatalf("chained allowed GET failed: %v", err)
	}
	_ = chainResp.Body.Close()
	if chainResp.StatusCode != http.StatusOK || upstreamHits.Load() != 1 {
		t.Fatalf("chained response status=%d upstreamHits=%d", chainResp.StatusCode, upstreamHits.Load())
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("u1:p1"))
	authMu.Lock()
	actualAuth := gotProxyAuth
	authMu.Unlock()
	if actualAuth != wantAuth {
		t.Fatalf("upstream Proxy-Authorization = %q, want %q", actualAuth, wantAuth)
	}
}

func TestB02_OriginSensitiveHeaderIsolationAndProxyAuthExcluded(t *testing.T) {
	// Proxy-Authorization must be stripped from extra headers entirely.
	_, _, extra, _ := prepareRequestHeaders("", nil, http.Header{
		"Proxy-Authorization": {"Basic secret"},
		"Authorization":       {"Bearer tok-123"},
		"X-Api-Key":           {"key-456"},
		"X-Trace":             {"trace-ok"},
	}, nil)
	if _, leaked := extra["Proxy-Authorization"]; leaked {
		t.Fatalf("Proxy-Authorization leaked into extra headers: %+v", extra)
	}

	pageWide, sameOrigin := splitOriginSensitiveHeaders(extra)
	if pageWide["X-Trace"] != "trace-ok" {
		t.Fatalf("pageWide missing X-Trace: %+v", pageWide)
	}
	if _, leaked := pageWide["Authorization"]; leaked {
		t.Fatalf("Authorization leaked into pageWide headers: %+v", pageWide)
	}
	if _, leaked := pageWide["X-Api-Key"]; leaked {
		t.Fatalf("X-Api-Key leaked into pageWide headers: %+v", pageWide)
	}
	if sameOrigin["Authorization"] != "Bearer tok-123" || sameOrigin["X-Api-Key"] != "key-456" {
		t.Fatalf("sameOrigin = %+v, want Authorization and X-Api-Key", sameOrigin)
	}

	// Origin canonicalization checks.
	if got, _ := anansi.CanonicalOrigin("HTTP://Example.COM:80/a"); got != "http://example.com" {
		t.Fatalf("CanonicalOrigin(http:80) = %q", got)
	}
	if got, _ := anansi.CanonicalOrigin("https://Example.COM:443/b"); got != "https://example.com" {
		t.Fatalf("CanonicalOrigin(https:443) = %q", got)
	}
	if got, _ := anansi.CanonicalOrigin("https://example.com:8443/b"); got != "https://example.com:8443" {
		t.Fatalf("CanonicalOrigin(https:8443) = %q", got)
	}
	if got, _ := anansi.CanonicalOrigin("http://[::1]:8080/c"); got != "http://[::1]:8080" {
		t.Fatalf("CanonicalOrigin([::1]:8080) = %q", got)
	}

	// Merge and strip Fetch header helpers.
	existing := proto.NetworkHeaders{
		"Accept":        gson.New("text/html"),
		"Authorization": gson.New("Bearer old"),
	}
	merged := mergeFetchHeaders(existing, map[string]string{"Authorization": "Bearer new", "X-Api-Key": "k1"})
	mergedMap := make(map[string]string, len(merged))
	for _, h := range merged {
		mergedMap[h.Name] = h.Value
	}
	if mergedMap["Accept"] != "text/html" || mergedMap["Authorization"] != "Bearer new" || mergedMap["X-Api-Key"] != "k1" {
		t.Fatalf("unexpected merged headers: %+v", mergedMap)
	}
	stripped, changed := stripFetchHeaders(existing, map[string]string{"Authorization": "Bearer new"})
	if !changed || len(stripped) != 1 || stripped[0].Name != "Accept" {
		t.Fatalf("unexpected stripped headers: changed=%v stripped=%+v", changed, stripped)
	}

	// Verify Download routes Authorization into SameOriginHeaders, never ExtraHeaders.
	var captured sessionOptions
	factory := &fakeFactory{
		launchFn: func(_ context.Context, id int) (browserDriver, error) {
			return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
				captured = opts
				return &fakeSession{opts: opts}, nil
			}), nil
		},
	}
	d := NewRenderDownloader(withBrowserFactory(factory))
	defer d.Close()

	_, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(
			"https://api.example.com/v1",
			anansi.WithHeader("Authorization", "Bearer top-secret"),
			anansi.WithHeader("Proxy-Authorization", "Basic proxy-secret"),
			anansi.WithHeader("X-Trace", "t1"),
		),
	})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if _, leaked := captured.ExtraHeaders["Authorization"]; leaked {
		t.Fatalf("Authorization leaked into sessionOptions.ExtraHeaders")
	}
	if _, leaked := captured.ExtraHeaders["Proxy-Authorization"]; leaked {
		t.Fatalf("Proxy-Authorization leaked into sessionOptions.ExtraHeaders")
	}
	if captured.SameOriginHeaders["Authorization"] != "Bearer top-secret" {
		t.Fatalf("SameOriginHeaders = %+v, want Authorization", captured.SameOriginHeaders)
	}
	if captured.ExtraHeaders["X-Trace"] != "t1" {
		t.Fatalf("ExtraHeaders = %+v, want X-Trace=t1", captured.ExtraHeaders)
	}
}

func TestB03_B04_B05_StructInvariantsHTMLExtractAndBlockedNavErrors(t *testing.T) {
	// B-03: ADR-05 zero context.Context fields in new structs.
	ctxType := reflect.TypeFor[context.Context]()
	for _, typ := range []reflect.Type{
		reflect.TypeFor[ssrfGuardProxy](),
		reflect.TypeFor[rodPageSession](),
		reflect.TypeFor[rodBrowserDriver](),
	} {
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			if f.Type == ctxType || f.Type.Implements(ctxType) {
				t.Fatalf("ADR-05 violation: %s.%s stores context.Context", typ.Name(), f.Name)
			}
		}
	}

	// B-04: htmlExtractExpression avoids TextEncoder allocation.
	expr := htmlExtractExpression(4096, true)
	if strings.Contains(expr, "TextEncoder") {
		t.Fatalf("htmlExtractExpression must not allocate via TextEncoder: %s", expr)
	}
	if !strings.Contains(expr, "0xD800") || !strings.Contains(expr, "html.slice(0, i)") {
		t.Fatalf("htmlExtractExpression missing UTF-8 byte counter logic: %s", expr)
	}

	// B-05: blocked scheme redirect navigation errors map to ErrBlockedAddress.
	for _, blockedErr := range []string{"net::ERR_UNSAFE_REDIRECT", "net::ERR_DISALLOWED_URL_SCHEME"} {
		if !isBlockedNavigationError(blockedErr) {
			t.Fatalf("isBlockedNavigationError(%q) = false, want true", blockedErr)
		}
	}
	for _, otherErr := range []string{"net::ERR_NAME_NOT_RESOLVED", "net::ERR_CONNECTION_REFUSED", ""} {
		if isBlockedNavigationError(otherErr) {
			t.Fatalf("isBlockedNavigationError(%q) = true, want false", otherErr)
		}
	}
	_ = fmt.Sprintf // ensure fmt remains used if needed
}
