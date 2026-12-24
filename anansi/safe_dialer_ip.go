package anansi

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"time"
)

var (
	// RFC1918, CGNAT (RFC 6598), and IPv6 ULA (RFC 4193) private ranges.
	privateIPPrefixes = []netip.Prefix{
		netip.MustParsePrefix("10.0.0.0/8"),     // RFC 1918
		netip.MustParsePrefix("172.16.0.0/12"),  // RFC 1918
		netip.MustParsePrefix("192.168.0.0/16"), // RFC 1918
		netip.MustParsePrefix("100.64.0.0/10"),  // RFC 6598 CGNAT
		netip.MustParsePrefix("fc00::/7"),       // RFC 4193 IPv6 ULA
	}

	// Non-public special-purpose ranges (link-local/cloud metadata, unspecified,
	// multicast, broadcast/reserved, documentation, benchmark, discard, NAT64,
	// IPv4-compatible/SIIT/6to4/Teredo IPv6-embedded IPv4 ranges).
	specialBlockedPrefixes = []netip.Prefix{
		netip.MustParsePrefix("0.0.0.0/8"),       // RFC 1122 "this network" / unspecified
		netip.MustParsePrefix("::/96"),           // RFC 4291 IPv4-compatible IPv6 (also covers ::/128)
		netip.MustParsePrefix("::ffff:0:0:0/96"), // RFC 2765 SIIT IPv4-translated IPv6
		netip.MustParsePrefix("169.254.0.0/16"),  // RFC 3927 link-local & cloud IMDS
		netip.MustParsePrefix("fe80::/10"),       // RFC 4291 IPv6 link-local
		netip.MustParsePrefix("fec0::/10"),       // Deprecated IPv6 site-local
		netip.MustParsePrefix("224.0.0.0/4"),     // IPv4 multicast
		netip.MustParsePrefix("ff00::/8"),        // IPv6 multicast
		netip.MustParsePrefix("240.0.0.0/4"),     // RFC 1112 reserved & 255.255.255.255 broadcast
		netip.MustParsePrefix("192.0.0.0/24"),    // IETF protocol assignments
		netip.MustParsePrefix("192.0.2.0/24"),    // RFC 5737 TEST-NET-1 documentation
		netip.MustParsePrefix("192.88.99.0/24"),  // RFC 3068 / RFC 7526 6to4 relay anycast
		netip.MustParsePrefix("198.18.0.0/15"),   // RFC 2544 benchmarking
		netip.MustParsePrefix("198.51.100.0/24"), // RFC 5737 TEST-NET-2 documentation
		netip.MustParsePrefix("203.0.113.0/24"),  // RFC 5737 TEST-NET-3 documentation
		netip.MustParsePrefix("2001::/32"),       // RFC 4380 Teredo tunneling
		netip.MustParsePrefix("2001:2::/48"),     // RFC 5180 IPv6 benchmarking
		netip.MustParsePrefix("2001:20::/28"),    // RFC 7343 ORCHIDv2
		netip.MustParsePrefix("2001:db8::/32"),   // RFC 3849 IPv6 documentation
		netip.MustParsePrefix("2002::/16"),       // RFC 3056 6to4 IPv6-to-IPv4 tunneling
		netip.MustParsePrefix("100::/64"),        // RFC 6666 IPv6 discard-only
		netip.MustParsePrefix("64:ff9b::/96"),    // RFC 6052 NAT64 well-known
		netip.MustParsePrefix("64:ff9b:1::/48"),  // RFC 8215 NAT64 local-use
	}

	defaultPrivateHostSuffixes = []string{
		".local",
		".internal",
		".lan",
		".localhost",
		".test",
		".example",
	}

	defaultSafeDialer = NewSafeDialer()
)

// DefaultPrivateHostSuffixes returns a fresh copy of the default private/local
// host suffixes blocked when WithBlockPrivateHostSuffixes(true) is enabled.
func DefaultPrivateHostSuffixes() []string {
	out := make([]string, len(defaultPrivateHostSuffixes))
	copy(out, defaultPrivateHostSuffixes)
	return out
}

// IsBlockedIP reports whether ip is blocked under the default SafeDialer policy.
func IsBlockedIP(ip netip.Addr) bool {
	return defaultSafeDialer.CheckIP(ip) != nil
}

// CheckIP validates ip against d's SSRF policy, unwrapping IPv4-mapped IPv6
// addresses and stripping IPv6 zone identifiers before matching CIDR rules.
// Blocked addresses return an error wrapping ErrBlockedAddress.
func (d *SafeDialer) CheckIP(ip netip.Addr) error {
	if d == nil {
		d = defaultSafeDialer
	}
	if !ip.IsValid() {
		return fmt.Errorf("%w: invalid IP address", ErrBlockedAddress)
	}

	// Strip IPv6 zone (e.g. fe80::1%eth0) and unwrap IPv4-mapped IPv6
	// (e.g. ::ffff:127.0.0.1 -> 127.0.0.1) so Prefix.Contains always applies.
	norm := ip.WithZone("").Unmap()

	for _, p := range d.blockedCIDRs {
		if p.Contains(norm) {
			return fmt.Errorf("%w: %s matches blocked CIDR %s", ErrBlockedAddress, ip, p)
		}
	}

	for _, p := range d.allowedCIDRs {
		if p.Contains(norm) {
			return nil
		}
	}

	if norm.IsLoopback() {
		if d.allowLoopback {
			return nil
		}
		return fmt.Errorf("%w: loopback address %s", ErrBlockedAddress, ip)
	}

	for _, p := range privateIPPrefixes {
		if p.Contains(norm) {
			if d.allowPrivateIPs {
				return nil
			}
			return fmt.Errorf("%w: private address %s", ErrBlockedAddress, ip)
		}
	}

	if norm.IsUnspecified() || norm.IsMulticast() || norm.IsLinkLocalUnicast() || norm.IsLinkLocalMulticast() {
		return fmt.Errorf("%w: special-use address %s", ErrBlockedAddress, ip)
	}

	for _, p := range specialBlockedPrefixes {
		if p.Contains(norm) {
			return fmt.Errorf("%w: restricted range %s (%s)", ErrBlockedAddress, ip, p)
		}
	}

	return nil
}

func normalizeHostSuffix(raw string) (string, bool) {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimRight(s, ".")
	s = strings.TrimLeft(s, ".")
	if s == "" {
		return "", false
	}
	return "." + s, true
}

func (d *SafeDialer) checkHostSuffix(host string) error {
	if !d.blockPrivateHostSuffixes && len(d.blockedHostSuffixes) == 0 {
		return nil
	}
	norm := strings.ToLower(strings.TrimRight(strings.TrimSpace(host), "."))
	if norm == "" {
		return nil
	}
	if d.blockPrivateHostSuffixes {
		for _, suf := range defaultPrivateHostSuffixes {
			if hostMatchesSuffix(norm, suf) {
				return fmt.Errorf("%w: host %q matches blocked suffix %q", ErrBlockedAddress, host, suf)
			}
		}
	}
	for _, suf := range d.blockedHostSuffixes {
		if hostMatchesSuffix(norm, suf) {
			return fmt.Errorf("%w: host %q matches blocked suffix %q", ErrBlockedAddress, host, suf)
		}
	}
	return nil
}

func hostMatchesSuffix(normHost, dotSuffix string) bool {
	if normHost == "" || len(dotSuffix) <= 1 {
		return false
	}
	return normHost == dotSuffix[1:] || strings.HasSuffix(normHost, dotSuffix)
}

func normalizePrefix(p netip.Prefix) (netip.Prefix, bool) {
	if !p.IsValid() {
		return netip.Prefix{}, false
	}
	addr := p.Addr().WithZone("")
	bits := p.Bits()
	if addr.Is4In6() && bits >= 96 {
		addr = addr.Unmap()
		bits -= 96
	}
	return netip.PrefixFrom(addr, bits).Masked(), true
}

func lookupNetworkForDial(network string) string {
	switch strings.ToLower(strings.TrimSpace(network)) {
	case "tcp4", "udp4", "ip4":
		return "ip4"
	case "tcp6", "udp6", "ip6":
		return "ip6"
	default:
		return "ip"
	}
}

// extractTargetIPHost extracts the host portion (IP literal or hostname) from a
// TargetIP override value, accepting bare IPs, bracketed IPv6 literals,
// hostnames, or host:port strings.
func extractTargetIPHost(targetIP string) string {
	h, _ := ExtractTargetIPHost(targetIP)
	return h
}

const defaultHappyEyeballsFallbackDelay = 300 * time.Millisecond

// WithHappyEyeballsDelay configures the RFC 8305 Happy Eyeballs fallback delay
// used by SafeDialer.DialContext when DNS returns both IPv6 and IPv4 addresses.
// A zero value uses the default 300ms delay; a negative value disables parallel
// fallback and dials addresses serially.
func WithHappyEyeballsDelay(delay time.Duration) SafeDialerOption {
	return func(d *SafeDialer) {
		d.fallbackDelay = delay
	}
}

func (d *SafeDialer) effectiveFallbackDelay() time.Duration {
	if d.fallbackDelay == 0 {
		return defaultHappyEyeballsFallbackDelay
	}
	return d.fallbackDelay
}

func (d *SafeDialer) dialValidatedIPs(ctx context.Context, network, port string, ips []netip.Addr) (net.Conn, error) {
	delay := d.effectiveFallbackDelay()
	if delay < 0 || len(ips) <= 1 {
		return d.dialSerial(ctx, network, port, ips)
	}
	primaries, fallbacks := partitionIPsByFamily(ips)
	if len(fallbacks) == 0 {
		return d.dialSerial(ctx, network, port, primaries)
	}
	return d.dialParallel(ctx, network, port, primaries, fallbacks, delay)
}

func partitionIPsByFamily(ips []netip.Addr) (primaries, fallbacks []netip.Addr) {
	if len(ips) == 0 {
		return nil, nil
	}
	primaryIsV4 := ips[0].Unmap().Is4()
	primaries = make([]netip.Addr, 0, len(ips))
	for _, ip := range ips {
		norm := ip.Unmap()
		if norm.Is4() == primaryIsV4 {
			primaries = append(primaries, norm)
		} else {
			fallbacks = append(fallbacks, norm)
		}
	}
	return primaries, fallbacks
}

func (d *SafeDialer) dialSerial(ctx context.Context, network, port string, ips []netip.Addr) (net.Conn, error) {
	var lastErr error
	for _, ip := range ips {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		target := net.JoinHostPort(ip.Unmap().String(), port)
		conn, dialErr := d.baseDial(ctx, network, target)
		if dialErr == nil {
			return conn, nil
		}
		lastErr = dialErr
	}
	return nil, lastErr
}

type happyEyeballsResult struct {
	conn    net.Conn
	err     error
	primary bool
	done    bool
}

// dialParallel implements RFC 8305 Happy Eyeballs dual-stack connection racing.
// Primary addresses start immediately; fallback addresses start after
// fallbackDelay (or immediately if all primaries fail first). The losing racer
// has its context cancelled and any late-arriving losing net.Conn closed with
// zero goroutine leaks.
func (d *SafeDialer) dialParallel(
	ctx context.Context,
	network, port string,
	primaries, fallbacks []netip.Addr,
	fallbackDelay time.Duration,
) (net.Conn, error) {
	returned := make(chan struct{})
	defer close(returned)

	results := make(chan happyEyeballsResult)

	primaryCtx, cancelPrimary := context.WithCancel(ctx)
	defer cancelPrimary()
	fallbackCtx, cancelFallback := context.WithCancel(ctx)
	defer cancelFallback()

	startRacer := func(racerCtx context.Context, primary bool) {
		addrs := primaries
		if !primary {
			addrs = fallbacks
		}
		conn, err := d.dialSerial(racerCtx, network, port, addrs)
		select {
		case results <- happyEyeballsResult{conn: conn, err: err, primary: primary, done: true}:
		case <-returned:
			if conn != nil {
				_ = conn.Close()
			}
		}
	}

	go startRacer(primaryCtx, true)

	fallbackTimer := time.NewTimer(fallbackDelay)
	defer fallbackTimer.Stop()
	fallbackTimerCh := fallbackTimer.C

	var primary, fallback happyEyeballsResult
	fallbackStarted := false

	for {
		select {
		case <-fallbackTimerCh:
			fallbackTimerCh = nil
			if !fallbackStarted && ctx.Err() == nil {
				fallbackStarted = true
				go startRacer(fallbackCtx, false)
			}
		case res := <-results:
			if res.err == nil {
				return res.conn, nil
			}
			if res.primary {
				primary = res
			} else {
				fallback = res
			}
			if primary.done && !fallbackStarted {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				fallbackTimer.Stop()
				fallbackTimerCh = nil
				fallbackStarted = true
				go startRacer(fallbackCtx, false)
			}
			if primary.done && fallback.done {
				return nil, primary.err
			}
		}
	}
}
