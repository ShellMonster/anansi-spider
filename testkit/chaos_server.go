package testkit

import (
	"bytes"
	"compress/gzip"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
)

const (
	defaultChaosIndexCount    = 5
	defaultChaosThrottleLimit = 2
	defaultChaosAuthToken     = "anansi-chaos-secret"
	gzipBombExpandedBytes     = 3 << 20 // 3 MiB (> 2 MiB requirement)
)

// ChaosServer hosts deterministic local hostile web endpoints for conformance,
// security, fault-injection, and adversarial E2E testing with zero external
// dependencies.
type ChaosServer struct {
	srv      *httptest.Server
	isTLS    bool
	closedCh chan struct{}
	closeOne sync.Once

	wafOpen       atomic.Bool
	throttleLimit atomic.Int64
	indexCount    atomic.Int64

	proxyAuthLeaked atomic.Bool
	proxyAuthLeaks  atomic.Int64

	mu           sync.Mutex
	authToken    string
	lastAuthHdr  string
	hits         map[string]int64
	throttleHits map[string]int64

	gzipBombPayload    []byte
	chainedGzipPayload []byte
	gbkLargePayload    []byte
	largeHTMLPayload   []byte
}

// NewChaosServer starts a deterministic local HTTP ChaosServer and registers
// automatic teardown on t.Cleanup (when t is non-nil).
func NewChaosServer(t *testing.T) *ChaosServer {
	return newChaosServer(t, false)
}

// NewTLSChaosServer starts a deterministic local HTTPS ChaosServer using
// httptest's ephemeral TLS certificate and registers t.Cleanup teardown.
func NewTLSChaosServer(t *testing.T) *ChaosServer {
	return newChaosServer(t, true)
}

func newChaosServer(t *testing.T, useTLS bool) *ChaosServer {
	if t != nil {
		t.Helper()
	}
	cs := &ChaosServer{
		isTLS:              useTLS,
		closedCh:           make(chan struct{}),
		authToken:          defaultChaosAuthToken,
		hits:               make(map[string]int64),
		throttleHits:       make(map[string]int64),
		gzipBombPayload:    buildGzipBombPayload(gzipBombExpandedBytes),
		chainedGzipPayload: buildChainedGzipPayload([]byte("anansi-5-layer-gzip-payload"), 5),
		gbkLargePayload:    buildLargeGBKHTML(),
		largeHTMLPayload:   buildLargeHTML(),
	}
	cs.throttleLimit.Store(defaultChaosThrottleLimit)
	cs.indexCount.Store(defaultChaosIndexCount)

	mux := cs.buildMux()
	if useTLS {
		cs.srv = httptest.NewTLSServer(mux)
	} else {
		cs.srv = httptest.NewServer(mux)
	}
	if t != nil {
		t.Cleanup(cs.Close)
	}
	return cs
}

// URL returns the base URL of the running ChaosServer (without trailing slash).
func (s *ChaosServer) URL() string {
	return s.srv.URL
}

// Client returns an *http.Client pre-configured to trust this ChaosServer's
// ephemeral TLS certificate (when started with NewTLSChaosServer).
func (s *ChaosServer) Client() *http.Client {
	return s.srv.Client()
}

// TLSConfig returns a clone of the client *tls.Config trusting this TLS
// ChaosServer, or nil for plain HTTP servers.
func (s *ChaosServer) TLSConfig() *tls.Config {
	if !s.isTLS || s.srv == nil {
		return nil
	}
	c := s.srv.Client()
	if tr, ok := c.Transport.(*http.Transport); ok && tr.TLSClientConfig != nil {
		return tr.TLSClientConfig.Clone()
	}
	return &tls.Config{InsecureSkipVerify: true}
}

// Close stops the ChaosServer and unblocks any stalled stream handlers cleanly.
func (s *ChaosServer) Close() {
	s.closeOne.Do(func() {
		close(s.closedCh)
		if s.srv != nil {
			s.srv.CloseClientConnections()
			s.srv.Close()
		}
	})
}

// SetWAFOpen toggles whether /waf-403 returns 200 OK (true) or 403 Forbidden (false).
func (s *ChaosServer) SetWAFOpen(open bool) {
	s.wafOpen.Store(open)
}

// SetAuthToken configures the Bearer token required by /auth-401.
func (s *ChaosServer) SetAuthToken(token string) {
	s.mu.Lock()
	s.authToken = token
	s.mu.Unlock()
}

// AuthToken returns the currently configured Bearer token for /auth-401.
func (s *ChaosServer) AuthToken() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.authToken
}

// SetThrottleLimit sets how many initial hits per key to /throttle-429 return
// HTTP 429 + Retry-After: 1 before succeeding with HTTP 200.
func (s *ChaosServer) SetThrottleLimit(k int) {
	if k < 0 {
		k = 0
	}
	s.throttleLimit.Store(int64(k))
}

// SetIndexCount sets how many /article/{1..N} links /index renders by default.
func (s *ChaosServer) SetIndexCount(n int) {
	if n < 0 {
		n = 0
	}
	s.indexCount.Store(int64(n))
}

// ResetCounters resets all per-path hit counters, throttle counters, and auth
// leak flags.
func (s *ChaosServer) ResetCounters() {
	s.proxyAuthLeaked.Store(false)
	s.proxyAuthLeaks.Store(0)
	s.mu.Lock()
	clear(s.hits)
	clear(s.throttleHits)
	s.lastAuthHdr = ""
	s.mu.Unlock()
}

// HitCount returns the number of requests received for exact path.
func (s *ChaosServer) HitCount(path string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hits[path]
}

// ProxyAuthLeaked reports whether any request to /auth-401 carried a
// Proxy-Authorization header.
func (s *ChaosServer) ProxyAuthLeaked() bool {
	return s.proxyAuthLeaked.Load()
}

// ProxyAuthLeakCount returns how many /auth-401 requests carried a
// Proxy-Authorization header.
func (s *ChaosServer) ProxyAuthLeakCount() int64 {
	return s.proxyAuthLeaks.Load()
}

// LastAuthHeader returns the most recent Authorization header seen by /auth-401.
func (s *ChaosServer) LastAuthHeader() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastAuthHdr
}

func (s *ChaosServer) recordHit(path string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hits[path]++
	return s.hits[path]
}

func (s *ChaosServer) recordThrottleHit(key string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.throttleHits[key]++
	return s.throttleHits[key]
}

func buildGzipBombPayload(expandedBytes int) []byte {
	var buf bytes.Buffer
	gz, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		panic(err)
	}
	zeros := make([]byte, 32<<10)
	remaining := expandedBytes
	for remaining > 0 {
		chunk := min(remaining, len(zeros))
		if _, err := gz.Write(zeros[:chunk]); err != nil {
			panic(err)
		}
		remaining -= chunk
	}
	if err := gz.Close(); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func buildChainedGzipPayload(raw []byte, layers int) []byte {
	cur := raw
	for range layers {
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		if _, err := gz.Write(cur); err != nil {
			panic(err)
		}
		if err := gz.Close(); err != nil {
			panic(err)
		}
		cur = buf.Bytes()
	}
	return cur
}

// buildLargeGBKHTML constructs a >18 KiB headerless valid GBK-encoded Chinese
// HTML document (with no <meta charset> and no HTTP charset header) so charset
// sniffing must inspect past small prefix windows.
func buildLargeGBKHTML() []byte {
	// Valid GBK byte sequences (invalid UTF-8):
	// "测试标题" = B2 E2 CA D4 B1 EA CC E2
	// "中文内容测试数据" = D6 D0 CE C4 C4 DA C8 DD B2 E2 CA D4 CA FD BE DD
	gbkTitle := []byte{0xB2, 0xE2, 0xCA, 0xD4, 0xB1, 0xEA, 0xCC, 0xE2}
	gbkBody := []byte{0xD6, 0xD0, 0xCE, 0xC4, 0xC4, 0xDA, 0xC8, 0xDD, 0xB2, 0xE2, 0xCA, 0xD4, 0xCA, 0xFD, 0xBE, 0xDD}

	var buf bytes.Buffer
	buf.Grow(22 << 10)
	buf.WriteString("<!DOCTYPE html><html><head><title>")
	buf.Write(gbkTitle)
	buf.WriteString("</title></head><body>\n")
	// Pad with ASCII paragraphs before and after GBK chunks to exceed 18 KiB.
	for i := range 220 {
		buf.WriteString("<p class=\"row\">")
		if i%2 == 0 {
			buf.Write(gbkBody)
		}
		buf.WriteString(" anansi-gbk-padding-segment-0123456789abcdefghijklmnopqrstuvwxyz ")
		buf.Write(gbkBody)
		buf.WriteString("</p>\n")
	}
	buf.WriteString("</body></html>\n")
	return buf.Bytes()
}

// buildLargeHTML constructs a >200 KiB valid UTF-8 HTML document with
// interspersed multi-byte UTF-8 characters so browser DOM downloaders
// (such as ext/rod) can exercise MaxBodyBytes rejection and UTF-8-safe
// truncation.
func buildLargeHTML() []byte {
	var buf bytes.Buffer
	buf.Grow(240 << 10)
	buf.WriteString("<!DOCTYPE html><html><head><meta charset=\"utf-8\"><title>Large Chaos HTML</title></head><body>\n")
	for i := range 2400 {
		buf.WriteString(`<p class="chunk">anansi-large-html-segment-世界-0123456789abcdefghijklmnopqrstuvwxyz-`)
		buf.WriteString(strconv.Itoa(i))
		buf.WriteString("</p>\n")
	}
	buf.WriteString("</body></html>\n")
	return buf.Bytes()
}
