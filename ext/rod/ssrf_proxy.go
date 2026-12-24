package rod

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// ssrfGuardProxy is a per-session localhost HTTP/CONNECT/WebSocket forward
// proxy backed directly by anansi.SafeDialer. Routing a BrowserContext through
// ssrfGuardProxy with ProxyBypassList "<-loopback>" enforces single-resolution
// IP-pinned SafeDialer checks at the TCP socket layer for all pages, popups,
// iframes, Web Workers, SharedWorkers, ServiceWorkers, and WebSockets (B-01).
//
// Zero context.Context values are stored in this struct (ADR-05).
type ssrfGuardProxy struct {
	ln               net.Listener
	srv              *http.Server
	transport        *http.Transport
	safeDialer       *anansi.SafeDialer
	upstream         *proxyConfig
	handshakeTimeout time.Duration

	mu            sync.Mutex
	closed        bool
	conns         map[net.Conn]struct{}
	blockedByHost map[string]error
	lastBlock     error

	wg        sync.WaitGroup
	closeOnce sync.Once
}

func newSSRFGuardProxy(safeDialer *anansi.SafeDialer, upstream *proxyConfig) (*ssrfGuardProxy, error) {
	if safeDialer == nil {
		return nil, errors.New("rod: ssrfGuardProxy requires non-nil SafeDialer")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("rod: start SSRF guard proxy listener: %w", err)
	}

	p := &ssrfGuardProxy{
		ln:               ln,
		safeDialer:       safeDialer,
		upstream:         upstream,
		handshakeTimeout: defaultUpstreamHandshakeTimeout,
		conns:            make(map[net.Conn]struct{}),
		blockedByHost:    make(map[string]error),
	}

	tr := &http.Transport{
		DisableCompression:    true,
		ForceAttemptHTTP2:     false,
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   4,
		IdleConnTimeout:       30 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
	}
	if upstream == nil {
		tr.Proxy = nil
		tr.DialContext = p.safeDialDirect
	} else {
		upURL, err := url.Parse(upstream.Server)
		if err != nil {
			_ = ln.Close()
			return nil, fmt.Errorf("rod: parse upstream proxy %q: %w", anansi.RedactURL(upstream.Server), anansi.SanitizeURLError(err, upstream.Server))
		}
		if upstream.Username != "" || upstream.Password != "" {
			upURL.User = url.UserPassword(upstream.Username, upstream.Password)
		}
		switch strings.ToLower(upURL.Scheme) {
		case "http", "https":
			tr.Proxy = http.ProxyURL(upURL)
		case "socks5":
			tr.Proxy = nil
			tr.DialContext = func(ctx context.Context, _ string, addr string) (net.Conn, error) {
				return p.dialViaUpstreamSOCKS5(ctx, addr)
			}
		default:
			_ = ln.Close()
			return nil, fmt.Errorf("rod: unsupported upstream proxy scheme %q with SafeDialer", upURL.Scheme)
		}
	}
	p.transport = tr

	p.srv = &http.Server{
		Handler:           p,
		ReadHeaderTimeout: 15 * time.Second,
	}

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		_ = p.srv.Serve(ln)
	}()

	return p, nil
}

func (p *ssrfGuardProxy) Addr() string {
	return p.ln.Addr().String()
}

func (p *ssrfGuardProxy) Close() error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		active := make([]net.Conn, 0, len(p.conns))
		for c := range p.conns {
			active = append(active, c)
		}
		p.conns = nil
		p.mu.Unlock()

		for _, c := range active {
			_ = c.Close()
		}
		_ = p.srv.Close()
		_ = p.ln.Close()
		p.transport.CloseIdleConnections()
		p.wg.Wait()
	})
	return nil
}

func (p *ssrfGuardProxy) recordBlock(host string, err error) {
	if err == nil {
		return
	}
	norm := anansi.CanonicalHost(host)
	p.mu.Lock()
	if p.blockedByHost != nil && norm != "" {
		if _, exists := p.blockedByHost[norm]; !exists {
			p.blockedByHost[norm] = err
		}
	}
	if p.lastBlock == nil {
		p.lastBlock = err
	}
	p.mu.Unlock()
}

func (p *ssrfGuardProxy) blockErrForURL(rawURL string) error {
	if p == nil {
		return nil
	}
	host := ""
	if u, err := url.Parse(strings.TrimSpace(rawURL)); err == nil {
		host = anansi.CanonicalHost(u.Hostname())
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if host != "" {
		if err, ok := p.blockedByHost[host]; ok {
			return err
		}
	}
	return p.lastBlock
}

func (p *ssrfGuardProxy) trackConn(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *ssrfGuardProxy) untrackConn(c net.Conn) {
	p.mu.Lock()
	if p.conns != nil {
		delete(p.conns, c)
	}
	p.mu.Unlock()
}

func (p *ssrfGuardProxy) safeDialDirect(ctx context.Context, network, addr string) (net.Conn, error) {
	conn, err := p.safeDialer.DialContext(ctx, network, addr)
	if err != nil && errors.Is(err, anansi.ErrBlockedAddress) {
		host, _, splitErr := net.SplitHostPort(addr)
		if splitErr != nil {
			host = addr
		}
		p.recordBlock(host, err)
	}
	return conn, err
}

func (p *ssrfGuardProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect {
		p.handleConnect(w, r)
		return
	}
	p.handleHTTP(w, r)
}

func (p *ssrfGuardProxy) handleConnect(w http.ResponseWriter, r *http.Request) {
	host, port := splitHostPortDefault(r.Host, "443")
	if host == "" {
		http.Error(w, "bad host", http.StatusBadRequest)
		return
	}

	targetConn, err := p.dialTarget(r.Context(), host, port)
	if err != nil {
		if errors.Is(err, anansi.ErrBlockedAddress) {
			p.recordBlock(host, err)
			http.Error(w, "blocked", http.StatusForbidden)
			return
		}
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}

	hj, ok := w.(http.Hijacker)
	if !ok {
		_ = targetConn.Close()
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
		return
	}
	clientConn, clientBuf, err := hj.Hijack()
	if err != nil {
		_ = targetConn.Close()
		return
	}

	if !p.trackConn(clientConn) || !p.trackConn(targetConn) {
		p.untrackConn(clientConn)
		p.untrackConn(targetConn)
		_ = clientConn.Close()
		_ = targetConn.Close()
		return
	}

	if _, err := io.WriteString(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		p.untrackConn(clientConn)
		p.untrackConn(targetConn)
		_ = clientConn.Close()
		_ = targetConn.Close()
		return
	}

	var clientReader io.Reader = clientConn
	if clientBuf != nil && clientBuf.Reader.Buffered() > 0 {
		clientReader = io.MultiReader(clientBuf.Reader, clientConn)
	}

	p.relayTunnel(clientConn, clientReader, targetConn)
}

func (p *ssrfGuardProxy) handleHTTP(w http.ResponseWriter, r *http.Request) {
	scheme := strings.ToLower(r.URL.Scheme)
	if scheme == "" {
		scheme = "http"
	}
	if scheme != "http" && scheme != "https" {
		err := fmt.Errorf("rod: blocked non-HTTP(S) proxy scheme %q: %w", r.URL.Scheme, anansi.ErrBlockedAddress)
		p.recordBlock(r.URL.Hostname(), err)
		abortClientConn(w)
		return
	}

	host := r.URL.Hostname()
	if host == "" {
		host, _ = splitHostPortDefault(r.Host, "80")
	}
	if host == "" {
		abortClientConn(w)
		return
	}

	// Validate destination host before forwarding through an upstream proxy.
	// Direct mode validates and pins the IP atomically inside safeDialDirect.
	if p.upstream != nil {
		if err := p.safeDialer.CheckHost(r.Context(), host); err != nil {
			p.recordBlock(host, err)
			abortClientConn(w)
			return
		}
	}

	outReq := r.Clone(r.Context())
	outReq.RequestURI = ""
	outReq.URL.Scheme = scheme
	if outReq.URL.Host == "" {
		outReq.URL.Host = r.Host
	}
	stripHopByHopHeaders(outReq.Header)

	resp, err := p.transport.RoundTrip(outReq)
	if err != nil {
		if errors.Is(err, anansi.ErrBlockedAddress) {
			p.recordBlock(host, err)
			// Abort TCP connection so Chromium reports a network error and
			// in-page fetch()/Worker calls reject instead of resolving a 403.
			abortClientConn(w)
			return
		}
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	copyProxyResponseHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func (p *ssrfGuardProxy) relayTunnel(clientConn net.Conn, clientReader io.Reader, targetConn net.Conn) {
	defer func() {
		p.untrackConn(clientConn)
		p.untrackConn(targetConn)
		_ = clientConn.Close()
		_ = targetConn.Close()
	}()

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(targetConn, clientReader)
		_ = targetConn.Close()
	}()
	_, _ = io.Copy(clientConn, targetConn)
	_ = clientConn.Close()
	<-done
}
