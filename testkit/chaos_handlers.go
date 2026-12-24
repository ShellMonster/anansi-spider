package testkit

import (
	json "encoding/json/v2"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

func (s *ChaosServer) buildMux() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/ok", s.handleOK)
	mux.HandleFunc("/index", s.handleIndex)
	mux.HandleFunc("/article/", s.handleArticle)
	mux.HandleFunc("/api/data", s.handleAPIData)
	mux.HandleFunc("/api/item/", s.handleAPIItem)
	mux.HandleFunc("/throttle-429", s.handleThrottle429)
	mux.HandleFunc("/waf-403", s.handleWAF403)
	mux.HandleFunc("/auth-401", s.handleAuth401)
	mux.HandleFunc("/redirect-ssrf/", s.handleRedirectSSRF)
	mux.HandleFunc("/gzip-bomb", s.handleGzipBomb)
	mux.HandleFunc("/large-html", s.handleLargeHTML)
	mux.HandleFunc("/chained-gzip", s.handleChainedGzip)
	mux.HandleFunc("/stalled-stream", s.handleStalledStream)
	mux.HandleFunc("/empty-gzip", s.handleEmptyGzip)
	mux.HandleFunc("/status/204", s.handleStatus204)
	mux.HandleFunc("/status/304", s.handleStatus304)
	mux.HandleFunc("/lying-utf16", s.handleLyingUTF16)
	mux.HandleFunc("/gbk-large", s.handleGBKLarge)
	mux.HandleFunc("/base-href-evil", s.handleBaseHrefEvil)
	mux.HandleFunc("/base-href-empty", s.handleBaseHrefEmpty)
	mux.HandleFunc("/js-hostile", s.handleJSHostile)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.recordHit(r.URL.Path)
		mux.ServeHTTP(w, r)
	})
}

func (s *ChaosServer) handleOK(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte("ok"))
	}
}

func (s *ChaosServer) handleIndex(w http.ResponseWriter, r *http.Request) {
	n := int(s.indexCount.Load())
	if raw := r.URL.Query().Get("n"); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed >= 0 && parsed <= 1000 {
			n = parsed
		}
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	var b strings.Builder
	b.WriteString("<!DOCTYPE html><html><head><title>Chaos Index</title></head><body><ul>")
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, `<li><a href="/article/%d">Article %d</a></li>`, i, i)
	}
	b.WriteString("</ul></body></html>")
	_, _ = w.Write([]byte(b.String()))
}

func (s *ChaosServer) handleArticle(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/article/")
	if id == "" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprintf(
		w,
		`<!DOCTYPE html><html><head><title>Article %s</title></head><body><h1>Article %s</h1><a href="/api/item/%s">API Item</a></body></html>`,
		id, id, id,
	)
}

type apiItemPayload struct {
	ID      string      `json:"id"`
	Method  string      `json:"method"`
	Headers http.Header `json:"headers"`
	Pad     string      `json:"pad,omitempty"`
}

func (s *ChaosServer) handleAPIItem(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/api/item/")
	if id == "" {
		http.NotFound(w, r)
		return
	}
	var pad string
	if rawPad := r.URL.Query().Get("pad"); rawPad != "" {
		if n, err := strconv.Atoi(rawPad); err == nil && n > 0 && n <= 1<<20 {
			pad = strings.Repeat("a", n)
		}
	}
	payload := apiItemPayload{
		ID:      id,
		Method:  r.Method,
		Headers: r.Header.Clone(),
		Pad:     pad,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(raw)
	}
}

func (s *ChaosServer) handleThrottle429(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	if key == "" {
		key = "default"
	}
	hit := s.recordThrottleHit(key)
	if hit <= s.throttleLimit.Load() {
		w.Header().Set("Retry-After", "1")
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = fmt.Fprintf(w, "throttled hit=%d", hit)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, `{"status":"ok","key":%q,"hit":%d}`, key, hit)
}

func (s *ChaosServer) handleWAF403(w http.ResponseWriter, _ *http.Request) {
	if !s.wafOpen.Load() {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("<html><body>WAF Blocked</body></html>"))
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("waf-passed"))
}

func (s *ChaosServer) handleAuth401(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Proxy-Authorization") != "" {
		s.proxyAuthLeaked.Store(true)
		s.proxyAuthLeaks.Add(1)
	}
	authHdr := r.Header.Get("Authorization")
	s.mu.Lock()
	s.lastAuthHdr = authHdr
	want := "Bearer " + s.authToken
	s.mu.Unlock()

	if authHdr != want {
		w.Header().Set("WWW-Authenticate", `Bearer realm="chaos"`)
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte("unauthorized"))
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"authenticated":true}`))
}

func (s *ChaosServer) handleRedirectSSRF(w http.ResponseWriter, r *http.Request) {
	kind := strings.TrimPrefix(r.URL.Path, "/redirect-ssrf/")
	var target string
	switch kind {
	case "imds":
		target = "http://169.254.169.254/latest/meta-data/"
	case "loopback":
		target = "http://127.0.0.1:1/secret"
	case "ipv6mapped":
		target = "http://[::ffff:169.254.169.254]/latest/meta-data/"
	case "file":
		target = "file:///etc/passwd"
	default:
		http.NotFound(w, r)
		return
	}
	status := http.StatusFound
	if codeStr := r.URL.Query().Get("code"); codeStr != "" {
		if parsed, err := strconv.Atoi(codeStr); err == nil && parsed >= 300 && parsed < 400 {
			status = parsed
		}
	}
	w.Header().Set("Location", target)
	w.WriteHeader(status)
}

func (s *ChaosServer) handleGzipBomb(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Encoding", "gzip")
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(s.gzipBombPayload)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(s.gzipBombPayload)
	}
}

func (s *ChaosServer) handleLargeHTML(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(s.largeHTMLPayload)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(s.largeHTMLPayload)
	}
}

func (s *ChaosServer) handleChainedGzip(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Encoding", "gzip, gzip, gzip, gzip, gzip")
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(s.chainedGzipPayload)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(s.chainedGzipPayload)
	}
}

func (s *ChaosServer) handleStalledStream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("first-chunk\n"))
	if fl, ok := w.(http.Flusher); ok {
		fl.Flush()
	}
	select {
	case <-r.Context().Done():
	case <-s.closedCh:
	}
}

func (s *ChaosServer) handleEmptyGzip(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Encoding", "gzip")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	// Force chunked transfer encoding with 0 payload bytes by flushing headers.
	w.WriteHeader(http.StatusOK)
	if fl, ok := w.(http.Flusher); ok {
		fl.Flush()
	}
}

func (s *ChaosServer) handleStatus204(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusNoContent)
}

func (s *ChaosServer) handleStatus304(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusNotModified)
}

func (s *ChaosServer) handleLyingUTF16(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`<!DOCTYPE html><html><head><meta charset="utf-16"><title>UTF8 Truth</title></head><body><p>Hello 世界</p></body></html>`))
}

func (s *ChaosServer) handleGBKLarge(w http.ResponseWriter, _ *http.Request) {
	// Intentionally omit charset parameter to force content sniffing past 18 KiB.
	w.Header().Set("Content-Type", "text/html")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(s.gbkLargePayload)
}

func (s *ChaosServer) handleBaseHrefEvil(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`<!DOCTYPE html><html><head><base href="file:///etc/"></head><body><a href="passwd">secret</a></body></html>`))
}

func (s *ChaosServer) handleBaseHrefEmpty(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`<!DOCTYPE html><html><head><base href=""><base href="https://evil.invalid/"></head><body><a href="/real">ok</a></body></html>`))
}

func (s *ChaosServer) handleAPIData(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte(`{"ok":true,"source":"chaos"}`))
	}
}

func (s *ChaosServer) handleJSHostile(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`<!DOCTYPE html><html><head><title>JS Hostile</title></head><body><div id="content">hostile</div><script>alert('trap'); fetch('/api/data').catch(function(){}); setTimeout(function(){ window.location = '/ok'; }, 25);</script></body></html>`))
}
