package anansi

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"time"
)

// ErrBlockedAddress is returned when SafeDialer (or HTTPDownloader with
// BlockPrivateIPs enabled) blocks a destination IP address or hostname that
// resolves to a private, loopback, link-local, metadata, or otherwise blocked
// IP range.
var ErrBlockedAddress = errors.New("anansi: blocked destination address")

// SafeDNSResolver resolves hostnames into IP addresses for SafeDialer.
// The stdlib *net.Resolver satisfies this interface directly.
type SafeDNSResolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// SafeDNSResolverFunc adapts a function to SafeDNSResolver.
type SafeDNSResolverFunc func(ctx context.Context, network, host string) ([]netip.Addr, error)

// LookupNetIP implements SafeDNSResolver.
func (f SafeDNSResolverFunc) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	return f(ctx, network, host)
}

// SafeDialerOption configures a SafeDialer created by NewSafeDialer.
type SafeDialerOption func(*SafeDialer)

// WithAllowLoopback permits dialing loopback addresses (127.0.0.0/8 and ::1)
// unless overridden by WithBlockedCIDRs.
func WithAllowLoopback(allow bool) SafeDialerOption {
	return func(d *SafeDialer) {
		d.allowLoopback = allow
	}
}

// WithAllowPrivateIPs permits dialing RFC1918 (10/8, 172.16/12, 192.168/16),
// CGNAT (100.64/10), and IPv6 ULA (fc00::/7) addresses unless overridden by
// WithBlockedCIDRs. Link-local/cloud metadata, loopback, unspecified, and
// multicast ranges remain blocked unless explicitly permitted via
// WithAllowedCIDRs or WithAllowLoopback.
func WithAllowPrivateIPs(allow bool) SafeDialerOption {
	return func(d *SafeDialer) {
		d.allowPrivateIPs = allow
	}
}

// WithAllowedCIDRs explicitly allows destination IPs matching any of prefixes,
// overriding the default blocklist (but not WithBlockedCIDRs).
func WithAllowedCIDRs(prefixes ...netip.Prefix) SafeDialerOption {
	return func(d *SafeDialer) {
		for _, p := range prefixes {
			if norm, ok := normalizePrefix(p); ok {
				d.allowedCIDRs = append(d.allowedCIDRs, norm)
			}
		}
	}
}

// WithBlockedCIDRs explicitly blocks destination IPs matching any of prefixes
// with highest precedence over allow rules.
func WithBlockedCIDRs(prefixes ...netip.Prefix) SafeDialerOption {
	return func(d *SafeDialer) {
		for _, p := range prefixes {
			if norm, ok := normalizePrefix(p); ok {
				d.blockedCIDRs = append(d.blockedCIDRs, norm)
			}
		}
	}
}

// WithBaseDialer sets the underlying dial function invoked with validated IP
// literals after DNS resolution and IP policy checks succeed.
func WithBaseDialer(fn func(ctx context.Context, network, addr string) (net.Conn, error)) SafeDialerOption {
	return func(d *SafeDialer) {
		if fn != nil {
			d.baseDial = fn
		}
	}
}

// WithSafeDNSResolver sets the DNS resolver used to resolve hostnames prior to
// IP validation and dialing.
func WithSafeDNSResolver(resolver SafeDNSResolver) SafeDialerOption {
	return func(d *SafeDialer) {
		if resolver != nil {
			d.resolver = resolver
		}
	}
}

// WithBlockedHostSuffixes blocks hostnames matching any of suffixes BEFORE DNS
// resolution, returning an error wrapping ErrBlockedAddress. Suffixes are
// normalized to lowercase with an optional leading dot (e.g. ".local" or
// "local" matches "foo.local", "foo.local.", and bare "local", but not
// "notlocal"). IP literals are unaffected.
func WithBlockedHostSuffixes(suffixes ...string) SafeDialerOption {
	return func(d *SafeDialer) {
		for _, raw := range suffixes {
			if norm, ok := normalizeHostSuffix(raw); ok {
				d.blockedHostSuffixes = append(d.blockedHostSuffixes, norm)
			}
		}
	}
}

// WithBlockPrivateHostSuffixes enables or disables pre-DNS blocking for
// DefaultPrivateHostSuffixes() (.local, .internal, .lan, .localhost, .test,
// .example).
func WithBlockPrivateHostSuffixes(block bool) SafeDialerOption {
	return func(d *SafeDialer) {
		d.blockPrivateHostSuffixes = block
	}
}

// SafeDialer is an SSRF- and DNS-rebinding-resistant dialer. It resolves
// hostnames up front, validates EVERY resolved IP address against its policy
// (unwrapping IPv4-mapped IPv6 addresses), and dials validated IP literals
// directly to eliminate TOCTOU DNS rebinding races.
type SafeDialer struct {
	allowLoopback            bool
	allowPrivateIPs          bool
	blockPrivateHostSuffixes bool
	allowedCIDRs             []netip.Prefix
	blockedCIDRs             []netip.Prefix
	blockedHostSuffixes      []string
	resolver                 SafeDNSResolver
	baseDial                 func(ctx context.Context, network, addr string) (net.Conn, error)
	fallbackDelay            time.Duration
}

// NewSafeDialer creates a SafeDialer that blocks all private, loopback,
// link-local/cloud metadata, CGNAT, ULA, unspecified, multicast, broadcast,
// documentation, and benchmark IP ranges by default.
func NewSafeDialer(opts ...SafeDialerOption) *SafeDialer {
	base := &net.Dialer{
		Timeout:   defaultDialTimeout,
		KeepAlive: defaultKeepAlive,
	}
	d := &SafeDialer{
		resolver: net.DefaultResolver,
		baseDial: base.DialContext,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	return d
}

// CheckHost validates host against d's SSRF policy. If host is an IP literal
// (optionally bracketed and/or carrying an IPv6 zone), it is checked directly
// via CheckIP. Otherwise host is resolved via the configured DNS resolver and
// EVERY returned IP address is validated with CheckIP; any blocked IP returns
// an error wrapping ErrBlockedAddress.
func (d *SafeDialer) CheckHost(ctx context.Context, host string) error {
	if d == nil {
		d = defaultSafeDialer
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	h := strings.TrimSpace(host)
	if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = strings.TrimSpace(h[1 : len(h)-1])
	}
	if h == "" {
		return fmt.Errorf("%w: empty host", ErrBlockedAddress)
	}

	if ip, err := netip.ParseAddr(h); err == nil {
		return d.CheckIP(ip.WithZone(""))
	}
	if strings.Contains(h, "%") {
		return fmt.Errorf("%w: invalid percent-encoded or zoned host %q", ErrBlockedAddress, host)
	}

	if err := d.checkHostSuffix(h); err != nil {
		return err
	}
	h = canonicalHost(h)
	if h == "" {
		return fmt.Errorf("%w: empty host", ErrBlockedAddress)
	}

	resolver := d.resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	ips, err := resolver.LookupNetIP(ctx, "ip", h)
	if err != nil {
		return err
	}
	if len(ips) == 0 {
		return fmt.Errorf("anansi: safe dialer resolved zero addresses for %q", h)
	}
	for _, ip := range ips {
		if checkErr := d.CheckIP(ip); checkErr != nil {
			return fmt.Errorf("anansi: host %q resolved to blocked IP: %w", h, checkErr)
		}
	}
	return nil
}

// DialContext resolves addr (if a hostname), validates EVERY resolved IP with
// CheckIP, and dials the validated IP literal(s) directly using the configured
// base dialer.
func (d *SafeDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	if d == nil {
		d = defaultSafeDialer
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("anansi: safe dialer invalid address %q: %w", addr, err)
	}

	// Fast path: destination is already an IP literal.
	if ip, parseErr := netip.ParseAddr(host); parseErr == nil {
		if checkErr := d.CheckIP(ip); checkErr != nil {
			return nil, checkErr
		}
		target := net.JoinHostPort(ip.Unmap().String(), port)
		return d.baseDial(ctx, network, target)
	}
	if strings.Contains(host, "%") {
		return nil, fmt.Errorf("%w: invalid percent-encoded or zoned host %q", ErrBlockedAddress, host)
	}

	if suffixErr := d.checkHostSuffix(host); suffixErr != nil {
		return nil, suffixErr
	}
	host = canonicalHost(host)
	if host == "" {
		return nil, fmt.Errorf("%w: empty host", ErrBlockedAddress)
	}

	resolver := d.resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	lookupNet := lookupNetworkForDial(network)
	ips, err := resolver.LookupNetIP(ctx, lookupNet, host)
	if err != nil {
		return nil, err
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf("anansi: safe dialer resolved zero addresses for %q", host)
	}

	// Validate EVERY resolved IP before dialing ANY of them to prevent
	// multi-record DNS rebinding bypasses.
	for _, ip := range ips {
		if checkErr := d.CheckIP(ip); checkErr != nil {
			return nil, fmt.Errorf("anansi: host %q resolved to blocked IP: %w", host, checkErr)
		}
	}

	return d.dialValidatedIPs(ctx, network, port, ips)
}
