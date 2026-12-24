package main

import (
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// ChaosStats records the exact number of responses served per chaos fault mode.
type ChaosStats struct {
	TotalRequests  int64
	RateLimited429 int64
	WAFSoftBlocks  int64
	SlowDrips      int64
	ConnResets     int64
	Redirects      int64
	GzipResponses  int64
	PlainResponses int64
}

type chaosServer struct {
	server *httptest.Server

	slowDripDelay time.Duration

	total      atomic.Int64
	pageHits   atomic.Int64
	rate429    atomic.Int64
	wafBlocks  atomic.Int64
	slowDrips  atomic.Int64
	connResets atomic.Int64
	redirects  atomic.Int64
	gzipOK     atomic.Int64
	plainOK    atomic.Int64
}

func newChaosServer(slowDripDelay time.Duration) *chaosServer {
	if slowDripDelay <= 0 {
		slowDripDelay = 250 * time.Millisecond
	}
	cs := &chaosServer{slowDripDelay: slowDripDelay}
	cs.server = httptest.NewServer(http.HandlerFunc(cs.handle))
	return cs
}

func (cs *chaosServer) URL() string {
	return cs.server.URL
}

func (cs *chaosServer) Close() {
	cs.server.Close()
}

func (cs *chaosServer) Stats() ChaosStats {
	return ChaosStats{
		TotalRequests:  cs.total.Load(),
		RateLimited429: cs.rate429.Load(),
		WAFSoftBlocks:  cs.wafBlocks.Load(),
		SlowDrips:      cs.slowDrips.Load(),
		ConnResets:     cs.connResets.Load(),
		Redirects:      cs.redirects.Load(),
		GzipResponses:  cs.gzipOK.Load(),
		PlainResponses: cs.plainOK.Load(),
	}
}

func (cs *chaosServer) handle(w http.ResponseWriter, r *http.Request) {
	seq := cs.total.Add(1)
	path := r.URL.Path

	// 3xx redirect chain: /redirect/0 -> /redirect/1 -> /page/<id>
	if strings.HasPrefix(path, "/redirect/") {
		cs.redirects.Add(1)
		step, _ := strconv.Atoi(strings.TrimPrefix(path, "/redirect/"))
		id := r.URL.Query().Get("id")
		if id == "" {
			id = strconv.FormatInt(seq, 10)
		}
		if step < 2 {
			http.Redirect(w, r, fmt.Sprintf("/redirect/%d?id=%s", step+1, id), http.StatusFound)
			return
		}
		http.Redirect(w, r, fmt.Sprintf("/page/%s", id), http.StatusFound)
		return
	}

	// Deterministic fault injection mix on non-redirect origin hits so every
	// chaos category fires reliably even in a 2s smoke run before the 1s
	// Retry-After bucket cooldown pauses the host.
	pageSeq := cs.pageHits.Add(1)
	switch pageSeq % 10 {
	case 2:
		// HTTP 200 WAF soft-block interstitial triggering SoftBlockError + SessionPool retirement.
		cs.wafBlocks.Add(1)
		http.SetCookie(w, &http.Cookie{Name: "waf_token", Value: fmt.Sprintf("burned-%d", seq), Path: "/"})
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "<html><body>WAF CHALLENGE INTERSTITIAL: please verify human</body></html>")
		return

	case 4:
		// Abrupt TCP connection reset mid-response.
		cs.connResets.Add(1)
		if hj, ok := w.(http.Hijacker); ok {
			if conn, buf, err := hj.Hijack(); err == nil {
				_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 4096\r\n\r\npartial")
				_ = buf.Flush()
				_ = conn.Close()
				return
			}
		}
		w.WriteHeader(http.StatusBadGateway)
		return

	case 6:
		// Slow-drip tarpit that exceeds per-request timeout; exits immediately on client disconnect.
		cs.slowDrips.Add(1)
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "drip-0 ")
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		timer := time.NewTimer(cs.slowDripDelay)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			return
		case <-timer.C:
			_, _ = io.WriteString(w, "drip-end")
		}
		return

	case 8:
		// 429 storm with Retry-After header.
		cs.rate429.Add(1)
		w.Header().Set("Retry-After", "1")
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, "rate limit exceeded")
		return
	}

	pageID := strings.TrimPrefix(path, "/page/")
	if pageID == "" || pageID == path {
		pageID = strconv.FormatInt(seq, 10)
	}
	payload := fmt.Sprintf(`{"id":%q,"seq":%d,"title":"Chaos Soak Page %s"}`, pageID, seq, pageID)
	http.SetCookie(w, &http.Cookie{Name: "session_seen", Value: strconv.FormatInt(seq, 10), Path: "/"})

	// Alternate gzip-encoded and plain JSON responses.
	if seq%2 == 0 && strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		cs.gzipOK.Add(1)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		gz := gzip.NewWriter(w)
		_, _ = io.WriteString(gz, payload)
		_ = gz.Close()
		return
	}

	cs.plainOK.Add(1)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, payload)
}

type localForwardProxy struct {
	server    *httptest.Server
	transport *http.Transport
}

func newLocalForwardProxy() *localForwardProxy {
	tr := &http.Transport{
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     2 * time.Second,
		DisableCompression:  true,
	}
	p := &localForwardProxy{transport: tr}
	p.server = httptest.NewServer(http.HandlerFunc(p.handle))
	return p
}

func (p *localForwardProxy) URL() string {
	return p.server.URL
}

func (p *localForwardProxy) Close() {
	p.server.Close()
	p.transport.CloseIdleConnections()
}

func (p *localForwardProxy) handle(w http.ResponseWriter, r *http.Request) {
	outReq := r.Clone(r.Context())
	outReq.RequestURI = ""
	if outReq.URL.Scheme == "" {
		outReq.URL.Scheme = "http"
	}
	if outReq.URL.Host == "" {
		outReq.URL.Host = r.Host
	}

	resp, err := p.transport.RoundTrip(outReq)
	if err != nil {
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, hErr := hj.Hijack(); hErr == nil {
				_ = conn.Close()
				return
			}
		}
		http.Error(w, "upstream reset", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	dst := w.Header()
	for k, vals := range resp.Header {
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, io.LimitReader(resp.Body, 1<<20))
}
