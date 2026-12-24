package e2e_test

import (
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ephemeralForwardProxy is a local HTTP forward + CONNECT tunneling proxy used
// across unit and integration E2E tests. It tracks request/CONNECT counts,
// enforces optional Basic Proxy-Authorization, and tears down cleanly without
// leaking goroutines.
type ephemeralForwardProxy struct {
	server       *httptest.Server
	transport    *http.Transport
	httpRequests atomic.Int64
	connectReqs  atomic.Int64
	authFailures atomic.Int64
	closeOnce    sync.Once
}

func startEphemeralForwardProxy(t *testing.T, expectedUser, expectedPass string) *ephemeralForwardProxy {
	t.Helper()

	tr := &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
		MaxIdleConns:        16,
		IdleConnTimeout:     5 * time.Second,
		DisableKeepAlives:   true,
		TLSHandshakeTimeout: 5 * time.Second,
	}

	p := &ephemeralForwardProxy{transport: tr}

	checkAuth := func(r *http.Request) bool {
		if expectedUser == "" && expectedPass == "" {
			return true
		}
		raw := r.Header.Get("Proxy-Authorization")
		if !strings.HasPrefix(raw, "Basic ") {
			p.authFailures.Add(1)
			return false
		}
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(raw, "Basic "))
		if err != nil {
			p.authFailures.Add(1)
			return false
		}
		if string(decoded) != expectedUser+":"+expectedPass {
			p.authFailures.Add(1)
			return false
		}
		return true
	}

	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !checkAuth(r) {
			w.Header().Set("Proxy-Authenticate", `Basic realm="anansi-e2e-proxy"`)
			http.Error(w, "proxy authentication required", http.StatusProxyAuthRequired)
			return
		}

		if r.Method == http.MethodConnect {
			p.connectReqs.Add(1)
			upConn, err := net.DialTimeout("tcp", r.Host, 5*time.Second)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			hj, ok := w.(http.Hijacker)
			if !ok {
				_ = upConn.Close()
				http.Error(w, "hijacking unsupported", http.StatusInternalServerError)
				return
			}
			clientConn, _, err := hj.Hijack()
			if err != nil {
				_ = upConn.Close()
				return
			}
			_, _ = io.WriteString(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n")
			go func() {
				defer upConn.Close()
				defer clientConn.Close()
				done := make(chan struct{})
				go func() {
					_, _ = io.Copy(upConn, clientConn)
					close(done)
				}()
				_, _ = io.Copy(clientConn, upConn)
				<-done
			}()
			return
		}

		p.httpRequests.Add(1)
		outReq := r.Clone(r.Context())
		outReq.RequestURI = ""
		outReq.Header.Del("Proxy-Authorization")
		outReq.Header.Del("Proxy-Connection")
		outReq.Header.Del("Connection")
		outReq.Header.Del("Keep-Alive")
		outReq.Header.Del("TE")
		outReq.Header.Del("Trailer")
		outReq.Header.Del("Transfer-Encoding")
		outReq.Header.Del("Upgrade")

		resp, err := tr.RoundTrip(outReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()

		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, io.LimitReader(resp.Body, 16<<20))
	}))

	t.Cleanup(p.Close)
	return p
}

func (p *ephemeralForwardProxy) URL() string {
	return p.server.URL
}

func (p *ephemeralForwardProxy) AuthURL(user, pass string) string {
	return strings.Replace(p.server.URL, "http://", "http://"+user+":"+pass+"@", 1)
}

func (p *ephemeralForwardProxy) TotalRequests() int64 {
	return p.httpRequests.Load() + p.connectReqs.Load()
}

func (p *ephemeralForwardProxy) Close() {
	p.closeOnce.Do(func() {
		p.transport.CloseIdleConnections()
		p.server.CloseClientConnections()
		p.server.Close()
	})
}
