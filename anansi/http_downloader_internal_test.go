package anansi

import (
	"net/http"
	"net/url"
	"testing"
)

func TestOverrideDialAddr(t *testing.T) {
	cases := []struct {
		name     string
		origAddr string
		targetIP string
		want     string
	}{
		{
			name:     "bare IPv4",
			origAddr: "example.com:443",
			targetIP: "127.0.0.1",
			want:     "127.0.0.1:443",
		},
		{
			name:     "bare IPv6",
			origAddr: "example.com:443",
			targetIP: "::1",
			want:     "[::1]:443",
		},
		{
			name:     "bracketed IPv6",
			origAddr: "example.com:443",
			targetIP: "[::1]",
			want:     "[::1]:443",
		},
		{
			name:     "bracketed IPv6 with whitespace",
			origAddr: "example.com:80",
			targetIP: "  [2001:db8::1]  ",
			want:     "[2001:db8::1]:80",
		},
		{
			name:     "explicit IPv6 host:port",
			origAddr: "example.com:443",
			targetIP: "[::1]:8443",
			want:     "[::1]:8443",
		},
		{
			name:     "explicit IPv4 host:port",
			origAddr: "example.com:443",
			targetIP: "127.0.0.1:8080",
			want:     "127.0.0.1:8080",
		},
		{
			name:     "empty brackets fallback",
			origAddr: "example.com:443",
			targetIP: "[]",
			want:     "example.com:443",
		},
		{
			name:     "empty target fallback",
			origAddr: "example.com:443",
			targetIP: "",
			want:     "example.com:443",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := overrideDialAddr(tc.origAddr, tc.targetIP); got != tc.want {
				t.Fatalf("overrideDialAddr(%q, %q) = %q, want %q", tc.origAddr, tc.targetIP, got, tc.want)
			}
		})
	}
}

func TestIsGzipResponseBodyless(t *testing.T) {
	gzipHeaders := http.Header{"Content-Encoding": []string{"gzip"}}

	cases := []struct {
		name string
		req  *http.Request
		resp *http.Response
		want bool
	}{
		{
			name: "HEAD with gzip",
			req:  &http.Request{Method: http.MethodHead},
			resp: &http.Response{StatusCode: http.StatusOK, ContentLength: 100, Header: gzipHeaders},
			want: false,
		},
		{
			name: "1xx informational with gzip",
			req:  &http.Request{Method: http.MethodGet},
			resp: &http.Response{StatusCode: http.StatusSwitchingProtocols, ContentLength: -1, Header: gzipHeaders},
			want: false,
		},
		{
			name: "204 with gzip",
			req:  &http.Request{Method: http.MethodGet},
			resp: &http.Response{StatusCode: http.StatusNoContent, ContentLength: -1, Header: gzipHeaders},
			want: false,
		},
		{
			name: "304 with gzip",
			req:  &http.Request{Method: http.MethodGet},
			resp: &http.Response{StatusCode: http.StatusNotModified, ContentLength: 100, Header: gzipHeaders},
			want: false,
		},
		{
			name: "Content-Length 0 with gzip",
			req:  &http.Request{Method: http.MethodGet},
			resp: &http.Response{StatusCode: http.StatusOK, ContentLength: 0, Header: gzipHeaders},
			want: false,
		},
		{
			name: "200 chunked with gzip",
			req:  &http.Request{Method: http.MethodGet},
			resp: &http.Response{StatusCode: http.StatusOK, ContentLength: -1, Header: gzipHeaders},
			want: true,
		},
		{
			name: "200 already uncompressed",
			req:  &http.Request{Method: http.MethodGet},
			resp: &http.Response{StatusCode: http.StatusOK, ContentLength: 10, Uncompressed: true, Header: gzipHeaders},
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isGzipResponse(tc.req, tc.resp); got != tc.want {
				t.Fatalf("isGzipResponse() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestHTTPDownloaderDefaultMaxConnsPerHostAndOverride(t *testing.T) {
	if got := DefaultHTTPDownloaderConfig().MaxConnsPerHost; got != 128 {
		t.Fatalf("DefaultHTTPDownloaderConfig().MaxConnsPerHost = %d, want 128", got)
	}

	dlDefault := NewHTTPDownloader()
	defer dlDefault.Close()
	if got := dlDefault.directTransport.MaxConnsPerHost; got != 128 {
		t.Fatalf("default directTransport.MaxConnsPerHost = %d, want 128", got)
	}

	dlZero := NewHTTPDownloaderWithConfig(HTTPDownloaderConfig{MaxConnsPerHost: 0})
	defer dlZero.Close()
	if got := dlZero.directTransport.MaxConnsPerHost; got != 128 {
		t.Fatalf("zero-config directTransport.MaxConnsPerHost = %d, want 128", got)
	}

	dlCustom := NewHTTPDownloader(WithHTTPMaxConnsPerHost(32))
	defer dlCustom.Close()
	if got := dlCustom.directTransport.MaxConnsPerHost; got != 32 {
		t.Fatalf("override directTransport.MaxConnsPerHost = %d, want 32", got)
	}
}

func TestShouldStripRedirectAuthHeadersDefaultPorts(t *testing.T) {
	mustReq := func(raw string) *http.Request {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("parse %q: %v", raw, err)
		}
		return &http.Request{URL: u}
	}

	cases := []struct {
		name  string
		orig  string
		via   []string
		next  string
		strip bool
	}{
		{
			name:  "https default port 443 explicit vs implicit preserved",
			orig:  "https://example.com/a",
			via:   []string{"https://example.com/a"},
			next:  "https://example.com:443/b",
			strip: false,
		},
		{
			name:  "http default port 80 explicit vs implicit preserved",
			orig:  "http://example.com:80/a",
			via:   []string{"http://example.com:80/a"},
			next:  "http://example.com/b",
			strip: false,
		},
		{
			name:  "same host different ports strips credentials",
			orig:  "https://example.com:8443/a",
			via:   []string{"https://example.com:8443/a"},
			next:  "https://example.com:9443/b",
			strip: true,
		},
		{
			name:  "non-default port to implicit default port strips credentials",
			orig:  "https://example.com:8443/a",
			via:   []string{"https://example.com:8443/a"},
			next:  "https://example.com/b",
			strip: true,
		},
		{
			name:  "cross-port bounce-back strips credentials",
			orig:  "https://example.com:8443/a",
			via:   []string{"https://example.com:8443/a", "https://example.com:9443/b"},
			next:  "https://example.com:8443/c",
			strip: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			origURL, err := url.Parse(tc.orig)
			if err != nil {
				t.Fatalf("parse orig: %v", err)
			}
			var viaReqs []*http.Request
			for _, v := range tc.via {
				viaReqs = append(viaReqs, mustReq(v))
			}
			got := shouldStripRedirectAuthHeaders(mustReq(tc.next), viaReqs, origURL)
			if got != tc.strip {
				t.Fatalf("shouldStripRedirectAuthHeaders(%s -> %s) = %v, want %v", tc.orig, tc.next, got, tc.strip)
			}
		})
	}
}

func TestFingerprintDotSegmentCanonicalizationAndFastPathParity(t *testing.T) {
	equivalences := [][2]string{
		{"https://example.com/a/b/../c", "https://example.com/a/c"},
		{"https://example.com/a/b/../", "https://example.com/a/"},
		{"https://example.com/a/b/..", "https://example.com/a/"},
		{"https://example.com/a/./b", "https://example.com/a/b"},
		{"https://example.com/a/b/./", "https://example.com/a/b/"},
		{"https://example.com/a/b/.", "https://example.com/a/b/"},
		{"https://example.com/a//b", "https://example.com/a/b"},
		{"https://example.com/a//b/", "https://example.com/a/b/"},
		{"https://example.com/../../a", "https://example.com/a"},
		{"https://example.com/./", "https://example.com/"},
		{"https://example.com/.", "https://example.com/"},
		{"https://example.com/..", "https://example.com/"},
		{"https://example.com/../", "https://example.com/"},
		{"https://example.com", "https://example.com/"},
		{"https://example.com/a%2Fb/../c", "https://example.com/c"},
		{"https://example.com/a/%2e%2e/c", "https://example.com/c"},
	}

	for _, pair := range equivalences {
		fpA, err := NewRequest(pair[0]).Fingerprint()
		if err != nil {
			t.Fatalf("Fingerprint(%q) err: %v", pair[0], err)
		}
		fpB, err := NewRequest(pair[1]).Fingerprint()
		if err != nil {
			t.Fatalf("Fingerprint(%q) err: %v", pair[1], err)
		}
		if fpA != fpB {
			t.Fatalf("expected identical fp1 for %q and %q, got %s vs %s", pair[0], pair[1], fpA, fpB)
		}
	}

	// Trailing slash meaning and hidden dotfile names must be preserved.
	distinctPairs := [][2]string{
		{"https://example.com/a/b/../", "https://example.com/a"},
		{"https://example.com/a/.hidden", "https://example.com/a/hidden"},
		{"https://example.com/a%2Fb/c", "https://example.com/a/b/c"},
	}
	for _, pair := range distinctPairs {
		fpA, err := NewRequest(pair[0]).Fingerprint()
		if err != nil {
			t.Fatalf("Fingerprint(%q) err: %v", pair[0], err)
		}
		fpB, err := NewRequest(pair[1]).Fingerprint()
		if err != nil {
			t.Fatalf("Fingerprint(%q) err: %v", pair[1], err)
		}
		if fpA == fpB {
			t.Fatalf("expected distinct fp1 for %q and %q, both gave %s", pair[0], pair[1], fpA)
		}
	}

	// Fast path MUST reject "/." and "//" so slow path canonicalizes them.
	for _, nonFast := range []string{
		"https://example.com/a/b/../c",
		"https://example.com/a/./b",
		"https://example.com/a//b",
		"https://example.com/.",
		"https://example.com/a/.hidden",
	} {
		if _, ok := isCleanCanonicalHTTPURL(nonFast); ok {
			t.Fatalf("isCleanCanonicalHTTPURL(%q) = true, want false", nonFast)
		}
	}
}
