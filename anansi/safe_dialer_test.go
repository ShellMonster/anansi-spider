package anansi_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestIsBlockedIPDefaults(t *testing.T) {
	blocked := []string{
		// Loopback
		"127.0.0.1",
		"127.255.255.254",
		"::1",
		// RFC1918
		"10.0.0.1",
		"172.16.0.1",
		"172.31.255.254",
		"192.168.1.1",
		// Link-local / Cloud IMDS
		"169.254.169.254",
		"169.254.0.1",
		"fe80::1",
		"fe80::1%eth0",
		// CGNAT
		"100.64.0.1",
		"100.127.255.254",
		// IPv6 ULA
		"fc00::1",
		"fd12:3456:789a::1",
		// Unspecified
		"0.0.0.0",
		"0.1.2.3",
		"::",
		// Multicast & broadcast / reserved
		"224.0.0.1",
		"239.255.255.250",
		"ff02::1",
		"255.255.255.255",
		"240.0.0.1",
		// Documentation & benchmark
		"192.0.2.1",
		"198.18.0.1",
		"198.51.100.1",
		"203.0.113.1",
		"2001:db8::1",
		"2001:2::1",
		// IPv4-mapped IPv6 bypasses
		"::ffff:127.0.0.1",
		"::ffff:169.254.169.254",
		"::ffff:10.0.0.5",
		"::ffff:192.168.0.1",
	}

	for _, raw := range blocked {
		ip := netip.MustParseAddr(raw)
		if !anansi.IsBlockedIP(ip) {
			t.Errorf("IsBlockedIP(%q) = false, want true", raw)
		}
	}

	allowed := []string{
		"1.1.1.1",
		"8.8.8.8",
		"93.184.216.34",
		"172.15.255.255",
		"172.32.0.1",
		"100.63.255.255",
		"100.128.0.1",
		"2606:2800:220:1:248:1893:25c8:1946",
		"::ffff:93.184.216.34",
	}

	for _, raw := range allowed {
		ip := netip.MustParseAddr(raw)
		if anansi.IsBlockedIP(ip) {
			t.Errorf("IsBlockedIP(%q) = true, want false", raw)
		}
	}

	// Invalid netip.Addr must be blocked.
	if !anansi.IsBlockedIP(netip.Addr{}) {
		t.Error("IsBlockedIP(invalid Addr) = false, want true")
	}
}

func TestSafeDialerOptionsPrecedence(t *testing.T) {
	t.Run("AllowLoopback", func(t *testing.T) {
		sd := anansi.NewSafeDialer(anansi.WithAllowLoopback(true))
		if err := sd.CheckIP(netip.MustParseAddr("127.0.0.1")); err != nil {
			t.Fatalf("expected 127.0.0.1 allowed, got %v", err)
		}
		if err := sd.CheckIP(netip.MustParseAddr("::1")); err != nil {
			t.Fatalf("expected ::1 allowed, got %v", err)
		}
		if err := sd.CheckIP(netip.MustParseAddr("10.0.0.1")); !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("expected 10.0.0.1 still blocked, got %v", err)
		}
	})

	t.Run("AllowPrivateIPs", func(t *testing.T) {
		sd := anansi.NewSafeDialer(anansi.WithAllowPrivateIPs(true))
		for _, ip := range []string{"10.1.2.3", "172.20.0.1", "192.168.10.1", "100.64.1.1", "fd00::1"} {
			if err := sd.CheckIP(netip.MustParseAddr(ip)); err != nil {
				t.Fatalf("expected %s allowed with AllowPrivateIPs, got %v", ip, err)
			}
		}
		// Metadata and loopback must still remain blocked unless explicitly allowed.
		if err := sd.CheckIP(netip.MustParseAddr("169.254.169.254")); !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("expected IMDS blocked even with AllowPrivateIPs, got %v", err)
		}
		if err := sd.CheckIP(netip.MustParseAddr("127.0.0.1")); !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("expected loopback blocked even with AllowPrivateIPs, got %v", err)
		}
	})

	t.Run("AllowedAndBlockedCIDRs", func(t *testing.T) {
		sd := anansi.NewSafeDialer(
			anansi.WithAllowedCIDRs(netip.MustParsePrefix("10.0.0.0/8")),
			anansi.WithBlockedCIDRs(
				netip.MustParsePrefix("10.0.0.1/32"),
				netip.MustParsePrefix("8.8.8.0/24"),
			),
		)
		if err := sd.CheckIP(netip.MustParseAddr("10.0.0.2")); err != nil {
			t.Fatalf("expected 10.0.0.2 allowed via AllowedCIDRs, got %v", err)
		}
		if err := sd.CheckIP(netip.MustParseAddr("10.0.0.1")); !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("expected 10.0.0.1 blocked via BlockedCIDRs override, got %v", err)
		}
		if err := sd.CheckIP(netip.MustParseAddr("8.8.8.8")); !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("expected 8.8.8.8 blocked via BlockedCIDRs, got %v", err)
		}
	})
}

func TestSafeDialerDNSResolutionAndRebindingProtection(t *testing.T) {
	t.Run("ValidatesAllResolvedIPsAndDialsLiteral", func(t *testing.T) {
		var dialedAddr string
		sd := anansi.NewSafeDialer(
			anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, host string) ([]netip.Addr, error) {
				if host != "public.example.test" {
					t.Fatalf("unexpected lookup host %q", host)
				}
				return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
			})),
			anansi.WithBaseDialer(func(_ context.Context, _, addr string) (net.Conn, error) {
				dialedAddr = addr
				c1, c2 := net.Pipe()
				_ = c2.Close()
				return c1, nil
			}),
		)

		conn, err := sd.DialContext(context.Background(), "tcp", "public.example.test:443")
		if err != nil {
			t.Fatalf("DialContext failed: %v", err)
		}
		_ = conn.Close()
		if dialedAddr != "93.184.216.34:443" {
			t.Fatalf("dialed addr = %q, want validated IP literal %q", dialedAddr, "93.184.216.34:443")
		}
	})

	t.Run("RejectsMixedPublicAndPrivateDNSAnswers", func(t *testing.T) {
		var dialCalls atomic.Int32
		sd := anansi.NewSafeDialer(
			anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, _ string) ([]netip.Addr, error) {
				return []netip.Addr{
					netip.MustParseAddr("93.184.216.34"),
					netip.MustParseAddr("127.0.0.1"),
				}, nil
			})),
			anansi.WithBaseDialer(func(_ context.Context, _, _ string) (net.Conn, error) {
				dialCalls.Add(1)
				return nil, errors.New("should not dial")
			}),
		)

		_, err := sd.DialContext(context.Background(), "tcp", "rebind.example.test:80")
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("DialContext err = %v, want ErrBlockedAddress", err)
		}
		if dialCalls.Load() != 0 {
			t.Fatalf("base dialer called %d times, want 0", dialCalls.Load())
		}
	})

	t.Run("RejectsIPv4MappedIPv6Literal", func(t *testing.T) {
		var dialCalls atomic.Int32
		sd := anansi.NewSafeDialer(
			anansi.WithBaseDialer(func(_ context.Context, _, _ string) (net.Conn, error) {
				dialCalls.Add(1)
				return nil, errors.New("should not dial")
			}),
		)

		_, err := sd.DialContext(context.Background(), "tcp", "[::ffff:169.254.169.254]:80")
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("DialContext err = %v, want ErrBlockedAddress", err)
		}
		if dialCalls.Load() != 0 {
			t.Fatalf("base dialer called %d times, want 0", dialCalls.Load())
		}
	})
}

func TestHTTPDownloaderWithBlockPrivateIPsAndTargetIP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("secret-internal"))
	}))
	defer srv.Close()

	dl := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(true))
	defer dl.Close()

	t.Run("BlocksDirectLoopbackURL", func(t *testing.T) {
		_, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL),
		})
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("Download(%s) err = %v, want ErrBlockedAddress", srv.URL, err)
		}
	})

	t.Run("BlocksPrivateTargetIPOverride", func(t *testing.T) {
		_, err := dl.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("http://public.example.com/resource"),
			TargetIP: srv.Listener.Addr().String(), // 127.0.0.1:<port>
		})
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("Download with private TargetIP err = %v, want ErrBlockedAddress", err)
		}
	})

	t.Run("BlocksMetadataTargetIPOverride", func(t *testing.T) {
		_, err := dl.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("http://public.example.com/latest/meta-data/"),
			TargetIP: "169.254.169.254",
		})
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("Download with IMDS TargetIP err = %v, want ErrBlockedAddress", err)
		}
	})

	t.Run("CustomDialContextAllowsLoopbackWhenConfigured", func(t *testing.T) {
		sd := anansi.NewSafeDialer(anansi.WithAllowLoopback(true))
		dlAllowLoop := anansi.NewHTTPDownloader(anansi.WithHTTPDialContext(sd.DialContext))
		defer dlAllowLoop.Close()

		resp, err := dlAllowLoop.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL),
		})
		if err != nil {
			t.Fatalf("Download with AllowLoopback SafeDialer failed: %v", err)
		}
		defer resp.Close()
		if resp.StatusCode != http.StatusOK || resp.Text() != "secret-internal" {
			t.Fatalf("unexpected response: status=%d body=%q", resp.StatusCode, resp.Text())
		}
	})
}

func TestSafeDialerCheckHost(t *testing.T) {
	sd := anansi.NewSafeDialer(
		anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, host string) ([]netip.Addr, error) {
			switch host {
			case "public.example.test":
				return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
			case "private.example.test":
				return []netip.Addr{netip.MustParseAddr("10.0.0.1")}, nil
			case "mixed.example.test":
				return []netip.Addr{
					netip.MustParseAddr("93.184.216.34"),
					netip.MustParseAddr("169.254.169.254"),
				}, nil
			case "empty.example.test":
				return nil, nil
			default:
				return nil, errors.New("nxdomain")
			}
		})),
	)

	allowed := []string{
		"93.184.216.34",
		"[2606:2800:220:1:248:1893:25c8:1946]",
		"public.example.test",
	}
	for _, host := range allowed {
		if err := sd.CheckHost(context.Background(), host); err != nil {
			t.Errorf("CheckHost(%q) = %v, want nil", host, err)
		}
	}

	blocked := []string{
		"",
		"127.0.0.1",
		"[::1]",
		"fe80::1%eth0",
		"[fe80::1%eth0]",
		"::ffff:169.254.169.254",
		"169.254.169.254",
		"private.example.test",
		"mixed.example.test",
	}
	for _, host := range blocked {
		if err := sd.CheckHost(context.Background(), host); !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Errorf("CheckHost(%q) = %v, want ErrBlockedAddress", host, err)
		}
	}

	if err := sd.CheckHost(context.Background(), "empty.example.test"); err == nil {
		t.Error("CheckHost(empty.example.test) = nil, want non-nil error for empty DNS result")
	}
}

func TestHTTPDownloaderSafeDialerDirectCrossHostRedirect(t *testing.T) {
	var secretHits atomic.Int32
	secretSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secretHits.Add(1)
		_, _ = w.Write([]byte("internal-secret"))
	}))
	defer secretSrv.Close()

	redirectorSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/to-imds":
			http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
		case "/to-loopback":
			http.Redirect(w, r, secretSrv.URL+"/secret", http.StatusFound)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer redirectorSrv.Close()

	var rawDialer net.Dialer
	dl := anansi.NewHTTPDownloader(
		anansi.WithBlockPrivateIPs(true),
		anansi.WithHTTPDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
			if addr == "93.184.216.34:80" {
				return rawDialer.DialContext(ctx, network, redirectorSrv.Listener.Addr().String())
			}
			return nil, errors.New("unexpected dial to " + addr)
		}),
	)
	defer dl.Close()

	for _, tc := range []struct {
		name string
		path string
	}{
		{name: "RedirectToIMDS", path: "/to-imds"},
		{name: "RedirectToLoopback", path: "/to-loopback"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest("http://93.184.216.34" + tc.path),
			})
			if !errors.Is(err, anansi.ErrBlockedAddress) {
				t.Fatalf("Download(%s) err = %v, want ErrBlockedAddress", tc.path, err)
			}
		})
	}

	if secretHits.Load() != 0 {
		t.Fatalf("secret server hit %d times, want 0", secretHits.Load())
	}
}

func TestHTTPDownloaderSafeDialerBlocksProxiedDestinationsAndRedirects(t *testing.T) {
	var totalProxyHits atomic.Int32
	var blockedProxyHits atomic.Int32
	var redirectHopHits atomic.Int32

	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		totalProxyHits.Add(1)
		host := r.URL.Hostname()
		switch host {
		case "169.254.169.254", "127.0.0.1", "internal.example.test":
			blockedProxyHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("leaked-via-proxy"))
		case "public.example.test":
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
			case "/final":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("public-ok"))
			default:
				w.WriteHeader(http.StatusOK)
			}
		default:
			w.WriteHeader(http.StatusBadGateway)
		}
	}))
	defer proxySrv.Close()

	var rawDialer net.Dialer
	sd := anansi.NewSafeDialer(
		anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, host string) ([]netip.Addr, error) {
			switch host {
			case "public.example.test":
				return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
			case "proxy.example.test":
				return []netip.Addr{netip.MustParseAddr("93.184.216.35")}, nil
			case "internal.example.test":
				return []netip.Addr{netip.MustParseAddr("10.0.0.1")}, nil
			default:
				return nil, errors.New("unexpected lookup for " + host)
			}
		})),
		anansi.WithBaseDialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
			if addr == "93.184.216.35:8080" {
				return rawDialer.DialContext(ctx, network, proxySrv.Listener.Addr().String())
			}
			return nil, errors.New("unexpected dial to " + addr)
		}),
	)

	dl := anansi.NewHTTPDownloader(anansi.WithSafeDialer(sd))
	defer dl.Close()

	proxy := &anansi.ProxyEndpoint{
		ID:  "proxy-public",
		URL: "http://proxy.example.test:8080",
	}

	t.Run("BlocksInitialProxiedDestinationsBeforeProxy", func(t *testing.T) {
		cases := []string{
			"http://169.254.169.254/latest/meta-data/",
			"http://127.0.0.1:8080/admin",
			"http://internal.example.test/secret",
		}
		for _, targetURL := range cases {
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
		cases := []struct {
			name string
			url  string
		}{
			{name: "RedirectToIMDS", url: "http://public.example.test/to-imds"},
			{name: "RedirectToLoopback", url: "http://public.example.test/to-loopback"},
			{name: "RedirectToPrivateDNS", url: "http://public.example.test/to-internal-host"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := dl.Download(context.Background(), &anansi.Attempt{
					Request: anansi.NewRequest(tc.url),
					Proxy:   proxy,
				})
				if !errors.Is(err, anansi.ErrBlockedAddress) {
					t.Fatalf("proxied redirect Download(%s) err = %v, want ErrBlockedAddress", tc.url, err)
				}
			})
		}
		if redirectHopHits.Load() != 3 {
			t.Fatalf("expected 3 initial public hops to proxy, got %d", redirectHopHits.Load())
		}
		if blockedProxyHits.Load() != 0 {
			t.Fatalf("proxy forwarded %d blocked redirect requests, want 0", blockedProxyHits.Load())
		}
	})

	t.Run("AllowsPublicProxiedRedirectAndRunsCustomCheckRedirect", func(t *testing.T) {
		var customCalled atomic.Int32
		dlCustom := anansi.NewHTTPDownloader(
			anansi.WithSafeDialer(sd),
			anansi.WithCheckRedirect(func(_ *http.Request, _ []*http.Request) error {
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
		defer resp.Close()
		if resp.StatusCode != http.StatusOK || resp.Text() != "public-ok" {
			t.Fatalf("unexpected response: status=%d body=%q", resp.StatusCode, resp.Text())
		}
		if customCalled.Load() != 1 {
			t.Fatalf("custom CheckRedirect called %d times, want 1", customCalled.Load())
		}
	})
}

func TestHTTPDownloaderSafeDialerBlocksNonLiteralTargetIPWithWarmKeepAlive(t *testing.T) {
	publicSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("public-keepalive"))
	}))
	defer publicSrv.Close()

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
			if addr == "93.184.216.34:80" {
				return rawDialer.DialContext(ctx, network, publicSrv.Listener.Addr().String())
			}
			return nil, errors.New("unexpected dial to " + addr)
		}),
	)

	dl := anansi.NewHTTPDownloader(anansi.WithSafeDialer(sd))
	defer dl.Close()

	// Warm up keep-alive pool on directTransport for public.example.test:80.
	for _, path := range []string{"/warm-1", "/warm-2"} {
		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("http://public.example.test" + path),
		})
		if err != nil {
			t.Fatalf("warm Download(%s) failed: %v", path, err)
		}
		_ = resp.Close()
	}
	if dialCalls.Load() != 1 {
		t.Fatalf("expected warm keep-alive reuse with 1 dial, got %d", dialCalls.Load())
	}

	// Non-literal and bracketed IPv6 blocked TargetIP values MUST still fail
	// closed with ErrBlockedAddress even though the transport has a warm idle
	// connection for public.example.test:80.
	for _, targetIP := range []string{"localhost:8080", "localhost", "internal.local:80", "[::1]:8080"} {
		_, err := dl.Download(context.Background(), &anansi.Attempt{
			Request:  anansi.NewRequest("http://public.example.test/blocked"),
			TargetIP: targetIP,
		})
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("Download with TargetIP=%q err = %v, want ErrBlockedAddress", targetIP, err)
		}
	}
}

func TestSafeDialerPrivateHostSuffixBlocking(t *testing.T) {
	wantDefaults := []string{".local", ".internal", ".lan", ".localhost", ".test", ".example"}
	gotDefaults := anansi.DefaultPrivateHostSuffixes()
	if len(gotDefaults) != len(wantDefaults) {
		t.Fatalf("DefaultPrivateHostSuffixes() len = %d, want %d", len(gotDefaults), len(wantDefaults))
	}
	for i := range wantDefaults {
		if gotDefaults[i] != wantDefaults[i] {
			t.Fatalf("DefaultPrivateHostSuffixes()[%d] = %q, want %q", i, gotDefaults[i], wantDefaults[i])
		}
	}
	// Mutating returned slice must not affect subsequent calls.
	gotDefaults[0] = ".mutated"
	if anansi.DefaultPrivateHostSuffixes()[0] != ".local" {
		t.Fatal("DefaultPrivateHostSuffixes returned shared backing slice")
	}

	var dnsCalls atomic.Int32
	var dialCalls atomic.Int32
	sd := anansi.NewSafeDialer(
		anansi.WithBlockPrivateHostSuffixes(true),
		anansi.WithBlockedHostSuffixes("corp.net", ".CLUSTER.LOCAL."),
		anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, host string) ([]netip.Addr, error) {
			dnsCalls.Add(1)
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		})),
		anansi.WithBaseDialer(func(_ context.Context, _, addr string) (net.Conn, error) {
			dialCalls.Add(1)
			c1, c2 := net.Pipe()
			_ = c2.Close()
			return c1, nil
		}),
	)

	blockedHosts := []string{
		"foo.local",
		"foo.local.",
		"FOO.LOCAL.",
		"local",
		"db.internal",
		"router.lan",
		"sub.localhost",
		"localhost",
		"service.test",
		"api.example",
		"wiki.corp.net",
		"corp.net",
		"svc.default.cluster.local.",
	}
	for _, host := range blockedHosts {
		if err := sd.CheckHost(context.Background(), host); !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("CheckHost(%q) err = %v, want ErrBlockedAddress", host, err)
		}
		if conn, err := sd.DialContext(context.Background(), "tcp", net.JoinHostPort(host, "443")); !errors.Is(err, anansi.ErrBlockedAddress) {
			if conn != nil {
				_ = conn.Close()
			}
			t.Fatalf("DialContext(%q) err = %v, want ErrBlockedAddress", host, err)
		}
	}
	if dnsCalls.Load() != 0 {
		t.Fatalf("DNS resolver called %d times for blocked suffixes, want 0", dnsCalls.Load())
	}
	if dialCalls.Load() != 0 {
		t.Fatalf("base dialer called %d times for blocked suffixes, want 0", dialCalls.Load())
	}

	// Non-matching hosts (substring without dot boundary) MUST proceed to DNS/dial.
	allowedHosts := []string{"mylocal.com", "notlocal", "mycorp.net", "example.com"}
	for _, host := range allowedHosts {
		if err := sd.CheckHost(context.Background(), host); err != nil {
			t.Fatalf("CheckHost(%q) unexpected err = %v", host, err)
		}
		conn, err := sd.DialContext(context.Background(), "tcp", net.JoinHostPort(host, "443"))
		if err != nil {
			t.Fatalf("DialContext(%q) unexpected err = %v", host, err)
		}
		_ = conn.Close()
	}
	if dnsCalls.Load() != int32(len(allowedHosts)*2) {
		t.Fatalf("DNS calls = %d, want %d", dnsCalls.Load(), len(allowedHosts)*2)
	}

	// Public IP literals are unaffected by host suffix blocking and skip DNS.
	beforeDNS := dnsCalls.Load()
	if err := sd.CheckHost(context.Background(), "93.184.216.34"); err != nil {
		t.Fatalf("CheckHost(public IP) unexpected err = %v", err)
	}
	conn, err := sd.DialContext(context.Background(), "tcp", "93.184.216.34:443")
	if err != nil {
		t.Fatalf("DialContext(public IP) unexpected err = %v", err)
	}
	_ = conn.Close()
	if dnsCalls.Load() != beforeDNS {
		t.Fatal("IP literal unexpectedly triggered DNS lookup")
	}
}

func TestSafeDialerHappyEyeballsFailoverFromBlackholedIPv6(t *testing.T) {
	const (
		publicIPv6 = "2606:2800:220:1:248:1893:25c8:1946"
		publicIPv4 = "93.184.216.34"
	)

	t.Run("BlackholedIPv6FailsOverToIPv4At300ms", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var ipv6Started, ipv6Canceled, ipv4Dialed atomic.Bool
			ipv6Exited := make(chan struct{})

			sd := anansi.NewSafeDialer(
				anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, _ string) ([]netip.Addr, error) {
					return []netip.Addr{
						netip.MustParseAddr(publicIPv6),
						netip.MustParseAddr(publicIPv4),
					}, nil
				})),
				anansi.WithBaseDialer(func(ctx context.Context, _, addr string) (net.Conn, error) {
					if strings.HasPrefix(addr, "["+publicIPv6+"]") {
						ipv6Started.Store(true)
						defer close(ipv6Exited)
						timer := time.NewTimer(15 * time.Second)
						defer timer.Stop()
						select {
						case <-ctx.Done():
							ipv6Canceled.Store(true)
							return nil, ctx.Err()
						case <-timer.C:
							return nil, errors.New("ipv6 blackhole timeout")
						}
					}
					if addr == publicIPv4+":443" {
						ipv4Dialed.Store(true)
						c1, c2 := net.Pipe()
						_ = c2.Close()
						return c1, nil
					}
					return nil, errors.New("unexpected addr: " + addr)
				}),
			)

			start := time.Now()
			conn, err := sd.DialContext(context.Background(), "tcp", "dualstack.example.com:443")
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("DialContext failed: %v", err)
			}
			_ = conn.Close()

			if !ipv6Started.Load() || !ipv4Dialed.Load() {
				t.Fatalf("expected both IPv6 primary and IPv4 fallback to be attempted (v6=%v v4=%v)", ipv6Started.Load(), ipv4Dialed.Load())
			}
			if elapsed != 300*time.Millisecond {
				t.Fatalf("Happy Eyeballs failover elapsed = %v, want 300ms", elapsed)
			}
			<-ipv6Exited
			if !ipv6Canceled.Load() {
				t.Fatal("expected losing IPv6 dial context to be canceled cleanly")
			}
		})
	})

	t.Run("FastPrimaryErrorStartsFallbackImmediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sd := anansi.NewSafeDialer(
				anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, _ string) ([]netip.Addr, error) {
					return []netip.Addr{
						netip.MustParseAddr(publicIPv6),
						netip.MustParseAddr(publicIPv4),
					}, nil
				})),
				anansi.WithBaseDialer(func(_ context.Context, _, addr string) (net.Conn, error) {
					if strings.HasPrefix(addr, "["+publicIPv6+"]") {
						return nil, errors.New("network is unreachable")
					}
					c1, c2 := net.Pipe()
					_ = c2.Close()
					return c1, nil
				}),
			)

			start := time.Now()
			conn, err := sd.DialContext(context.Background(), "tcp", "fast-fail.example.com:443")
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("DialContext failed: %v", err)
			}
			_ = conn.Close()
			if elapsed != 0 {
				t.Fatalf("expected immediate fallback without waiting 300ms, got %v", elapsed)
			}
		})
	})

	t.Run("LosingLateConnectionIsClosedCleanly", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v6ConnClient, v6ConnServer := net.Pipe()
			defer v6ConnServer.Close()
			releaseV6 := make(chan struct{})
			v6Done := make(chan struct{})

			sd := anansi.NewSafeDialer(
				anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, _ string) ([]netip.Addr, error) {
					return []netip.Addr{
						netip.MustParseAddr(publicIPv6),
						netip.MustParseAddr(publicIPv4),
					}, nil
				})),
				anansi.WithBaseDialer(func(_ context.Context, _, addr string) (net.Conn, error) {
					if strings.HasPrefix(addr, "["+publicIPv6+"]") {
						<-releaseV6
						defer close(v6Done)
						return v6ConnClient, nil
					}
					c1, c2 := net.Pipe()
					_ = c2.Close()
					return c1, nil
				}),
			)

			conn, err := sd.DialContext(context.Background(), "tcp", "race-close.example.com:443")
			if err != nil {
				t.Fatalf("DialContext failed: %v", err)
			}
			_ = conn.Close()

			// Release late-arriving IPv6 connection after IPv4 already won -> must be closed.
			close(releaseV6)
			<-v6Done
			synctest.Wait()
			if _, writeErr := v6ConnServer.Write([]byte("ping")); writeErr == nil {
				t.Fatal("expected late-arriving losing IPv6 conn to be closed automatically")
			}
		})
	})

	t.Run("SSRFBlocksBeforeParallelDialIfAnyResolvedIPIsPrivate", func(t *testing.T) {
		var dialCalls atomic.Int32
		sd := anansi.NewSafeDialer(
			anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, _ string) ([]netip.Addr, error) {
				return []netip.Addr{
					netip.MustParseAddr(publicIPv6),
					netip.MustParseAddr("127.0.0.1"),
				}, nil
			})),
			anansi.WithBaseDialer(func(_ context.Context, _, _ string) (net.Conn, error) {
				dialCalls.Add(1)
				c1, c2 := net.Pipe()
				_ = c2.Close()
				return c1, nil
			}),
		)

		conn, err := sd.DialContext(context.Background(), "tcp", "mixed-ssrf.example.com:443")
		if conn != nil {
			_ = conn.Close()
		}
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("DialContext err = %v, want ErrBlockedAddress", err)
		}
		if dialCalls.Load() != 0 {
			t.Fatalf("baseDial called %d times despite blocked IPv4 record, want 0", dialCalls.Load())
		}
	})

	t.Run("RealLoopbackTCPFailover", func(t *testing.T) {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen tcp4: %v", err)
		}
		defer ln.Close()
		go func() {
			for {
				c, acceptErr := ln.Accept()
				if acceptErr != nil {
					return
				}
				_ = c.Close()
			}
		}()

		_, port, _ := net.SplitHostPort(ln.Addr().String())
		baseDialer := &net.Dialer{Timeout: 5 * time.Second}
		sd := anansi.NewSafeDialer(
			anansi.WithAllowLoopback(true),
			anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, _ string) ([]netip.Addr, error) {
				return []netip.Addr{
					netip.MustParseAddr("::1"),
					netip.MustParseAddr("127.0.0.1"),
				}, nil
			})),
			anansi.WithBaseDialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
				if strings.HasPrefix(addr, "[::1]:") {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return baseDialer.DialContext(ctx, network, addr)
			}),
		)

		start := time.Now()
		conn, err := sd.DialContext(context.Background(), "tcp", net.JoinHostPort("dual.local.test", port))
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("real DialContext failed: %v", err)
		}
		_ = conn.Close()
		if elapsed < 250*time.Millisecond || elapsed > 2*time.Second {
			t.Fatalf("real Happy Eyeballs failover elapsed = %v, want ~300ms (< 2s)", elapsed)
		}
	})
}
