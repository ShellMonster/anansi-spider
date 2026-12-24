package tls

import (
	"context"
	"net"
	"net/netip"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
	"golang.org/x/net/idna"
)

func isASCIIString(s string) bool {
	for i := range len(s) {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

// normalizeHost canonicalizes a hostname or bracketed IP literal via
// anansi.CanonicalHost and applies IDNA punycode normalization for non-ASCII
// labels (retained in ext/tls to keep root go.mod zero-dep per ADR-01).
func normalizeHost(host string) string {
	h := strings.TrimSpace(host)
	if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = strings.TrimSpace(h[1 : len(h)-1])
	}
	h = anansi.CanonicalHost(h)
	if !isASCIIString(h) {
		if ascii, err := idna.Lookup.ToASCII(h); err == nil && ascii != "" {
			h = anansi.CanonicalHost(ascii)
		}
	}
	return h
}

// normalizeTargetIP canonicalizes a TargetIP value (bare IPv4/IPv6, bracketed
// IPv6, hostname, or host:port) for deterministic client pool key isolation.
func normalizeTargetIP(targetIP string) string {
	s := strings.TrimSpace(targetIP)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]") {
		inner := strings.TrimSpace(s[1 : len(s)-1])
		if addr, err := netip.ParseAddr(inner); err == nil {
			return addr.String()
		}
		return normalizeHost(inner)
	}
	if addr, err := netip.ParseAddr(s); err == nil {
		return addr.String()
	}
	if host, port, err := net.SplitHostPort(s); err == nil {
		normHost := normalizeHost(host)
		if addr, parseErr := netip.ParseAddr(normHost); parseErr == nil {
			normHost = addr.String()
		}
		return net.JoinHostPort(normHost, strings.TrimSpace(port))
	}
	return normalizeHost(s)
}

func newBaseDialFunc(cfg Config) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if cfg.DialContext != nil {
		return cfg.DialContext
	}
	dialer := &net.Dialer{
		Timeout:   cfg.DialTimeout,
		KeepAlive: cfg.KeepAlive,
	}
	return dialer.DialContext
}

// resolveSafeDialer returns the effective *anansi.SafeDialer for cfg using the
// canonical root precedence in anansi.ResolveSafeDialer.
func resolveSafeDialer(cfg Config) *anansi.SafeDialer {
	return anansi.ResolveSafeDialer(cfg.SafeDialer, cfg.BlockPrivateIPs, newBaseDialFunc(cfg))
}

// newBoundTargetIPDialFunc wraps baseDial with an immutable per-client
// (boundHost -> boundIP) override. Only dials targeting boundHost are rewritten
// to boundIP; cross-host redirects and unrelated hosts resolve normally, and
// background HTTP/2 reconnects (which use context.Background()) remain pinned
// to this client's TargetIP without any shared global mutable registry.
func newBoundTargetIPDialFunc(
	baseDial func(ctx context.Context, network, addr string) (net.Conn, error),
	boundHost, boundIP string,
) func(ctx context.Context, network, addr string) (net.Conn, error) {
	normHost := normalizeHost(boundHost)
	normIP := strings.TrimSpace(boundIP)
	if normHost == "" || normIP == "" {
		return baseDial
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if dialHost, _, err := net.SplitHostPort(addr); err == nil {
			if normalizeHost(dialHost) == normHost {
				if rewritten, ok := anansi.OverrideDialAddr(addr, normIP); ok {
					addr = rewritten
				}
			}
		}
		return baseDial(ctx, network, addr)
	}
}
