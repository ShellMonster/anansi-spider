package anansi

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"
)

func FuzzSafeDialerCheckHost(f *testing.F) {
	seeds := []string{
		"",
		"   ",
		"127.0.0.1",
		"::1",
		"[::1]",
		"[::ffff:127.0.0.1]",
		"[fe80::1%25eth0]",
		"fe80::1%eth0",
		"169.254.169.254",
		"10.0.0.1",
		"192.168.1.1",
		"2002:7f00:1::",
		"service.local",
		"metadata.internal.",
		"LOCALHOST",
		"sub.localhost.",
		"public.example.com",
		"8.8.8.8",
		"93.184.216.34",
		"...",
		"[",
		"]",
		"host%zone",
		"a.b.c.d.e.f.test",
		"imds.public.org",
		"loop.public.org",
		"empty.public.org",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	// Deterministic offline resolver so fuzzing never performs real DNS lookups.
	offlineResolver := SafeDNSResolverFunc(func(_ context.Context, _, host string) ([]netip.Addr, error) {
		switch {
		case strings.Contains(host, "imds"):
			return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
		case strings.Contains(host, "loop"):
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		case strings.Contains(host, "empty"):
			return nil, nil
		default:
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		}
	})
	sd := NewSafeDialer(
		WithSafeDNSResolver(offlineResolver),
		WithBlockPrivateHostSuffixes(true),
	)
	privateSuffixes := DefaultPrivateHostSuffixes()

	f.Fuzz(func(t *testing.T, host string) {
		err := sd.CheckHost(context.Background(), host)

		h := strings.TrimSpace(host)
		if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
			h = strings.TrimSpace(h[1 : len(h)-1])
		}
		if h == "" {
			if !errors.Is(err, ErrBlockedAddress) {
				t.Fatalf("empty/whitespace host %q returned err=%v, want ErrBlockedAddress", host, err)
			}
			return
		}

		if ip, parseErr := netip.ParseAddr(h); parseErr == nil {
			if sd.CheckIP(ip) != nil && !errors.Is(err, ErrBlockedAddress) {
				t.Fatalf("blocked IP literal %q returned err=%v, want ErrBlockedAddress", host, err)
			}
			if sd.CheckIP(ip) == nil && err != nil {
				t.Fatalf("allowed IP literal %q returned unexpected err=%v", host, err)
			}
			return
		}
		if strings.Contains(h, "%") {
			if !errors.Is(err, ErrBlockedAddress) {
				t.Fatalf("non-IPv6 host with percent %q returned err=%v, want ErrBlockedAddress", host, err)
			}
			return
		}

		norm := strings.TrimRight(strings.ToLower(h), ".")
		if norm == "" {
			if !errors.Is(err, ErrBlockedAddress) {
				t.Fatalf("dot-only host %q returned err=%v, want ErrBlockedAddress", host, err)
			}
			return
		}
		for _, suf := range privateSuffixes {
			if norm == suf[1:] || strings.HasSuffix(norm, suf) {
				if !errors.Is(err, ErrBlockedAddress) {
					t.Fatalf("private suffix host %q (norm=%q, suf=%q) returned err=%v, want ErrBlockedAddress", host, norm, suf, err)
				}
				return
			}
		}

		switch {
		case strings.Contains(norm, "imds"), strings.Contains(norm, "loop"):
			if !errors.Is(err, ErrBlockedAddress) {
				t.Fatalf("blocked resolver target %q (norm=%q) returned err=%v, want ErrBlockedAddress", host, norm, err)
			}
		case strings.Contains(norm, "empty"):
			if err == nil {
				t.Fatalf("empty resolver target %q (norm=%q) returned nil error, want non-nil", host, norm)
			}
		default:
			if err != nil {
				t.Fatalf("public host %q (norm=%q) returned unexpected err=%v", host, norm, err)
			}
		}
	})
}

func FuzzSafeDialerCheckIP(f *testing.F) {
	seeds := []struct {
		rawStr string
		rawBin []byte
	}{
		{"127.0.0.1", []byte{127, 0, 0, 1}},
		{"::1", []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}},
		{"10.0.0.1", []byte{10, 0, 0, 1}},
		{"169.254.169.254", []byte{169, 254, 169, 254}},
		{"::ffff:127.0.0.1", []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 127, 0, 0, 1}},
		{"2002:7f00:1::", []byte{0x20, 0x02, 0x7f, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}},
		{"fe80::1%eth0", []byte{0xfe, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}},
		{"93.184.216.34", []byte{93, 184, 216, 34}},
		{"0.0.0.0", []byte{0, 0, 0, 0}},
		{"255.255.255.255", []byte{255, 255, 255, 255}},
		{"invalid", nil},
	}
	for _, s := range seeds {
		f.Add(s.rawStr, s.rawBin)
	}

	sd := NewSafeDialer()

	f.Fuzz(func(t *testing.T, rawStr string, rawBin []byte) {
		if ip, err := netip.ParseAddr(rawStr); err == nil {
			checkErr := sd.CheckIP(ip)
			if ip.WithZone("").Unmap().IsLoopback() && !errors.Is(checkErr, ErrBlockedAddress) {
				t.Fatalf("loopback IP %s was not blocked: err=%v", ip, checkErr)
			}
		}
		if ip, ok := netip.AddrFromSlice(rawBin); ok {
			checkErr := sd.CheckIP(ip)
			if ip.Unmap().IsLoopback() && !errors.Is(checkErr, ErrBlockedAddress) {
				t.Fatalf("loopback binary IP %s was not blocked: err=%v", ip, checkErr)
			}
		}
	})
}

func FuzzParseRetryAfter(f *testing.F) {
	seeds := []string{
		"",
		"0",
		"1",
		"120",
		"-5",
		"999999999999999999999999999999",
		"9223372036854775807",
		"-9223372036854775808",
		"Wed, 21 Oct 2015 07:28:00 GMT",
		"Wed, 21 Oct 2099 07:28:00 GMT",
		"Sunday, 06-Nov-94 08:49:37 GMT",
		"Sun Nov  6 08:49:37 1994",
		"NaN",
		"Inf",
		"   42  ",
		"1.5",
		"not-a-date",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	fixedNow := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	f.Fuzz(func(t *testing.T, val string) {
		h := http.Header{"Retry-After": []string{val}}
		d, ok := ParseRetryAfter(h, fixedNow)
		if ok && d < 0 {
			t.Fatalf("ParseRetryAfter(%q) returned negative duration %v", val, d)
		}
	})
}

func FuzzRequestFingerprint(f *testing.F) {
	seeds := []struct {
		method string
		rawURL string
		body   []byte
	}{
		{"GET", "https://example.com/path?b=2&a=1#frag", nil},
		{"get", "HTTPS://EXAMPLE.COM:443", nil},
		{"POST", "http://example.com:80/api?k=2&k=1", []byte(`{"id":1}`)},
		{"", "http://[::1]:8080/a/b", []byte("body")},
		{"DELETE", "://bad-url", nil},
		{"HEAD", "", nil},
		{"PUT", "https://user:pass@host.example.com:443/?z=1&a=2&a=1#sec", []byte{0, 1, 2}},
	}
	for _, s := range seeds {
		f.Add(s.method, s.rawURL, s.body)
	}

	f.Fuzz(func(t *testing.T, method, rawURL string, body []byte) {
		req := &Request{Method: method, URL: rawURL, Body: body}
		fp1, err := req.Fingerprint()
		if err != nil {
			return
		}
		if !strings.HasPrefix(fp1, "fp1:") || len(fp1) != 68 {
			t.Fatalf("malformed fingerprint %q (len=%d)", fp1, len(fp1))
		}
		fp2, err2 := req.Fingerprint()
		if err2 != nil || fp1 != fp2 {
			t.Fatalf("non-deterministic fingerprint: %q vs %q (err=%v)", fp1, fp2, err2)
		}
	})
}

func FuzzParseCanonicalFingerprint(f *testing.F) {
	seeds := []string{
		"https://example.com",
		"https://example.com/",
		"https://example.com/a/b/../c",
		"https://example.com/a/b/../",
		"https://example.com/a/b/..",
		"https://example.com/a/./b",
		"https://example.com/a//b/",
		"https://example.com/a/.hidden",
		"https://example.com/a%2Fb/../c",
		"https://example.com/a/%2e%2e/c",
		"http://EXAMPLE.COM:80/x/y/../z?b=2&a=1#frag",
		"https://example.com:443/clean/path",
		"http://example.com:8080/a/b",
		"://invalid",
		"",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, rawURL string) {
		appendSlash, fastOK := isCleanCanonicalHTTPURL(rawURL)
		canon, err := canonicalizeURLForFingerprint(rawURL)
		if fastOK {
			if err != nil {
				t.Fatalf("fast-path accepted %q but canonicalizeURLForFingerprint failed: %v", rawURL, err)
			}
			want := rawURL
			if appendSlash {
				want += "/"
			}
			if canon != want {
				t.Fatalf("fast-path/slow-path divergence for %q: fast=%q slow=%q", rawURL, want, canon)
			}
			fastFP := formatFingerprintDigest(hashFingerprintParts(http.MethodGet, rawURL, appendSlash, emptyBodySHA256))
			slowFP := formatFingerprintDigest(hashFingerprintParts(http.MethodGet, canon, false, emptyBodySHA256))
			if fastFP != slowFP {
				t.Fatalf("fp1 mismatch for %q: fast=%s slow=%s", rawURL, fastFP, slowFP)
			}
		}
		if err != nil {
			return
		}

		// Canonicalization must be idempotent for HTTP(S) URLs.
		if strings.HasPrefix(canon, "http://") || strings.HasPrefix(canon, "https://") {
			canon2, err2 := canonicalizeURLForFingerprint(canon)
			if err2 != nil {
				t.Fatalf("re-canonicalize(%q) failed: %v", canon, err2)
			}
			if canon2 != canon {
				t.Fatalf("non-idempotent canonicalize(%q): first=%q second=%q", rawURL, canon, canon2)
			}
			fpRaw, errRaw := NewRequest(rawURL).Fingerprint()
			fpCanon, errCanon := NewRequest(canon).Fingerprint()
			if errRaw != nil || errCanon != nil || fpRaw != fpCanon {
				t.Fatalf("Fingerprint(%q)=%q(err=%v) != Fingerprint(%q)=%q(err=%v)", rawURL, fpRaw, errRaw, canon, fpCanon, errCanon)
			}
		}
	})
}

func FuzzUnmarshalWire(f *testing.F) {
	reqBytes, _ := MarshalWire(NewRequest("https://example.com/wire", WithTimeout(5*time.Second)))
	acctBytes, _ := MarshalWire(Account{ID: "a1", ExclusiveTTL: 30 * time.Second})

	seeds := [][]byte{
		reqBytes,
		acctBytes,
		[]byte(`{}`),
		[]byte(`{"v":1,"p":{}}`),
		[]byte(`{"v":1,"p":{"timeout":"5s"}}`),
		[]byte(`{"v":1,"p":{"timeout":null}}`),
		[]byte(`{"v":1,"p":{"timeout":123456}}`),
		[]byte(`{"v":999,"p":{}}`),
		[]byte(`{"v":1,"p":[]}`),
		[]byte(`{"v":1,"p":"bad"}`),
		[]byte(`not json`),
		nil,
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if req, err := UnmarshalWire[Request](data); err == nil {
			if _, mErr := MarshalWire(req); mErr != nil {
				t.Fatalf("re-marshal Request failed after successful UnmarshalWire: %v", mErr)
			}
		}
		if acct, err := UnmarshalWire[Account](data); err == nil {
			if _, mErr := MarshalWire(acct); mErr != nil {
				t.Fatalf("re-marshal Account failed after successful UnmarshalWire: %v", mErr)
			}
		}
	})
}

func FuzzExtractAttrValues(f *testing.F) {
	seeds := []struct {
		body []byte
		tag  string
		attr string
	}{
		{[]byte(`<a href="/ok">x</a><A HREF='https://a.com/?x=1&amp;y=2'>y</A>`), "a", "href"},
		{[]byte(`<!-- <a href="/comment"> --><a disabled href=/unquoted>ok</a>`), "a", "href"},
		{[]byte(`<a href="unclosed quote`), "a", "href"},
		{[]byte(`<<<>>><<a=b href===>`), "a", "href"},
		{[]byte(`<!-- unclosed comment <a href="/x">`), "a", "href"},
		{[]byte(`<img src="1.png" data-src='2.png'/>`), "img", "data-src"},
		{[]byte(`<!DOCTYPE html><?xml version="1.0"?><a href=""></a>`), "a", "href"},
		{nil, "", ""},
	}
	for _, s := range seeds {
		f.Add(s.body, s.tag, s.attr)
	}

	f.Fuzz(func(t *testing.T, body []byte, tag, attr string) {
		resp := &Response{Body: body}
		out := ExtractAttrValues(resp, tag, attr)

		if len(body) == 0 || strings.TrimSpace(tag) == "" || strings.TrimSpace(attr) == "" {
			if len(out) != 0 {
				t.Fatalf("expected 0 results for empty body/tag/attr, got %d (%q)", len(out), out)
			}
			return
		}

		// Every extracted attribute requires at least one '<' in body and a distinct '=' token.
		if bytes.IndexByte(body, '<') < 0 && len(out) != 0 {
			t.Fatalf("extracted %d values from body without '<'", len(out))
		}
		if eqCount := bytes.Count(body, []byte{'='}); len(out) > eqCount {
			t.Fatalf("extracted %d values, exceeding '=' count %d", len(out), eqCount)
		}

		// Unclosed leading HTML comment suppresses the entire body.
		if bytes.HasPrefix(body, []byte("<!--")) && !bytes.Contains(body, []byte("-->")) && len(out) != 0 {
			t.Fatalf("extracted %d values inside unclosed leading comment", len(out))
		}

		// Extraction must be deterministic.
		if out2 := ExtractAttrValues(resp, tag, attr); !slices.Equal(out, out2) {
			t.Fatalf("non-deterministic ExtractAttrValues: %q vs %q", out, out2)
		}
	})
}

func FuzzHostBreakerNormalize(f *testing.F) {
	seeds := []string{
		"",
		"   ",
		"EXAMPLE.COM.",
		"https://API.Example.COM:8443/v1/items?a=1",
		"http://[::1]:8080/path",
		"[::1]:8080",
		"[2001:db8::1]",
		"host.example.com:443",
		"://broken-url",
		"a:b:c:d",
		"...",
		"host...",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, raw string) {
		norm := normalizeBreakerHost(raw)
		if norm != strings.ToLower(norm) {
			t.Fatalf("normalizeBreakerHost(%q) = %q is not lowercase", raw, norm)
		}
		if strings.HasSuffix(norm, ".") {
			t.Fatalf("normalizeBreakerHost(%q) = %q retains trailing dot", raw, norm)
		}
		// Exercise HostBreaker state transitions with arbitrary fuzz host inputs.
		b := NewHostBreaker(WithBreakerBase(time.Second), WithBreakerMax(time.Minute), WithBreakerMaxHosts(8))
		_ = b.Trip(raw)
		_, _ = b.Cooldown(raw)
		b.RecordSuccess(raw)
		b.Reset(raw)
	})
}
