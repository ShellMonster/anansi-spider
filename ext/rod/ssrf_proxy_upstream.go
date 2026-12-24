package rod

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const defaultUpstreamHandshakeTimeout = 15 * time.Second

func (p *ssrfGuardProxy) upstreamHandshakeTimeout() time.Duration {
	if p != nil && p.handshakeTimeout > 0 {
		return p.handshakeTimeout
	}
	return defaultUpstreamHandshakeTimeout
}

func upstreamHandshakeDeadline(ctx context.Context, timeout time.Duration) time.Time {
	if timeout <= 0 {
		timeout = defaultUpstreamHandshakeTimeout
	}
	fallback := time.Now().Add(timeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(fallback) {
		return dl
	}
	return fallback
}

func (p *ssrfGuardProxy) dialTarget(ctx context.Context, host, port string) (net.Conn, error) {
	addr := net.JoinHostPort(host, port)
	if p.upstream == nil {
		return p.safeDialDirect(ctx, "tcp", addr)
	}
	if err := p.safeDialer.CheckHost(ctx, host); err != nil {
		p.recordBlock(host, err)
		return nil, err
	}
	upURL, err := url.Parse(p.upstream.Server)
	if err != nil {
		return nil, err
	}
	switch strings.ToLower(upURL.Scheme) {
	case "http", "https":
		return p.dialViaUpstreamHTTPConnect(ctx, upURL, addr)
	case "socks5":
		return p.dialViaUpstreamSOCKS5(ctx, addr)
	default:
		return nil, fmt.Errorf("rod: unsupported upstream proxy scheme %q", upURL.Scheme)
	}
}

func (p *ssrfGuardProxy) dialViaUpstreamHTTPConnect(ctx context.Context, upURL *url.URL, targetAddr string) (net.Conn, error) {
	handshakeTimeout := p.upstreamHandshakeTimeout()
	dialer := &net.Dialer{Timeout: handshakeTimeout}
	upAddr := upURL.Host
	if _, _, err := net.SplitHostPort(upAddr); err != nil {
		if strings.EqualFold(upURL.Scheme, "https") {
			upAddr = net.JoinHostPort(upAddr, "443")
		} else {
			upAddr = net.JoinHostPort(upAddr, "80")
		}
	}
	rawConn, err := dialer.DialContext(ctx, "tcp", upAddr)
	if err != nil {
		return nil, err
	}
	if !p.trackConn(rawConn) {
		_ = rawConn.Close()
		return nil, errors.New("rod: SSRF guard proxy closed")
	}
	defer p.untrackConn(rawConn)

	stop := context.AfterFunc(ctx, func() { _ = rawConn.Close() })
	defer stop()

	if err := rawConn.SetDeadline(upstreamHandshakeDeadline(ctx, handshakeTimeout)); err != nil {
		_ = rawConn.Close()
		return nil, err
	}

	var conn net.Conn = rawConn
	if strings.EqualFold(upURL.Scheme, "https") {
		tlsConn := tls.Client(rawConn, &tls.Config{ServerName: upURL.Hostname()})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = rawConn.Close()
			return nil, err
		}
		conn = tlsConn
	}

	var reqBuf strings.Builder
	reqBuf.WriteString("CONNECT ")
	reqBuf.WriteString(targetAddr)
	reqBuf.WriteString(" HTTP/1.1\r\nHost: ")
	reqBuf.WriteString(targetAddr)
	reqBuf.WriteString("\r\n")
	if p.upstream.Username != "" || p.upstream.Password != "" {
		cred := base64.StdEncoding.EncodeToString([]byte(p.upstream.Username + ":" + p.upstream.Password))
		reqBuf.WriteString("Proxy-Authorization: Basic ")
		reqBuf.WriteString(cred)
		reqBuf.WriteString("\r\n")
	}
	reqBuf.WriteString("\r\n")

	if _, err := io.WriteString(conn, reqBuf.String()); err != nil {
		_ = conn.Close()
		return nil, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_ = conn.Close()
		return nil, fmt.Errorf("rod: upstream CONNECT failed with status %d", resp.StatusCode)
	}

	if !stop() {
		_ = conn.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, context.Canceled
	}
	if err := rawConn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return nil, err
	}

	if br.Buffered() > 0 {
		return &prefixedConn{Conn: conn, r: br}, nil
	}
	return conn, nil
}

func (p *ssrfGuardProxy) dialViaUpstreamSOCKS5(ctx context.Context, targetAddr string) (net.Conn, error) {
	host, portStr, err := net.SplitHostPort(targetAddr)
	if err != nil {
		return nil, err
	}
	if err := p.safeDialer.CheckHost(ctx, host); err != nil {
		p.recordBlock(host, err)
		return nil, err
	}
	portNum, err := strconv.Atoi(portStr)
	if err != nil || portNum < 1 || portNum > 65535 {
		return nil, fmt.Errorf("rod: invalid target port %q", portStr)
	}
	if len(host) > 255 {
		return nil, fmt.Errorf("rod: hostname too long for SOCKS5: %q", host)
	}

	upURL, err := url.Parse(p.upstream.Server)
	if err != nil {
		return nil, err
	}
	handshakeTimeout := p.upstreamHandshakeTimeout()
	dialer := &net.Dialer{Timeout: handshakeTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", upURL.Host)
	if err != nil {
		return nil, err
	}
	if !p.trackConn(conn) {
		_ = conn.Close()
		return nil, errors.New("rod: SSRF guard proxy closed")
	}
	defer p.untrackConn(conn)

	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	if err := conn.SetDeadline(upstreamHandshakeDeadline(ctx, handshakeTimeout)); err != nil {
		_ = conn.Close()
		return nil, err
	}

	// RFC 1928 no-auth greeting.
	if _, err := conn.Write([]byte{0x05, 0x01, 0x00}); err != nil {
		_ = conn.Close()
		return nil, err
	}
	var greet [2]byte
	if _, err := io.ReadFull(conn, greet[:]); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("rod: SOCKS5 greeting failed: %w", err)
	}
	if greet[0] != 0x05 || greet[1] != 0x00 {
		_ = conn.Close()
		return nil, errors.New("rod: SOCKS5 greeting rejected")
	}

	// RFC 1928 CONNECT request with domain name (ATYP=0x03).
	req := make([]byte, 0, 7+len(host))
	req = append(req, 0x05, 0x01, 0x00, 0x03, byte(len(host)))
	req = append(req, host...)
	req = binary.BigEndian.AppendUint16(req, uint16(portNum))
	if _, err := conn.Write(req); err != nil {
		_ = conn.Close()
		return nil, err
	}

	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("rod: SOCKS5 CONNECT response failed: %w", err)
	}
	if hdr[0] != 0x05 || hdr[1] != 0x00 {
		_ = conn.Close()
		return nil, fmt.Errorf("rod: SOCKS5 CONNECT rejected (rep=0x%02x)", hdr[1])
	}
	var skipLen int
	switch hdr[3] {
	case 0x01:
		skipLen = 4 + 2
	case 0x04:
		skipLen = 16 + 2
	case 0x03:
		var l [1]byte
		if _, err := io.ReadFull(conn, l[:]); err != nil {
			_ = conn.Close()
			return nil, err
		}
		skipLen = int(l[0]) + 2
	default:
		_ = conn.Close()
		return nil, errors.New("rod: SOCKS5 unknown address type")
	}
	if _, err := io.CopyN(io.Discard, conn, int64(skipLen)); err != nil {
		_ = conn.Close()
		return nil, err
	}

	if !stop() {
		_ = conn.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, context.Canceled
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

type prefixedConn struct {
	net.Conn
	r io.Reader
}

func (c *prefixedConn) Read(p []byte) (int, error) {
	return c.r.Read(p)
}

func abortClientConn(w http.ResponseWriter) {
	if hj, ok := w.(http.Hijacker); ok {
		if conn, _, err := hj.Hijack(); err == nil {
			_ = conn.Close()
			return
		}
	}
	http.Error(w, "blocked", http.StatusForbidden)
}

func splitHostPortDefault(hostPort, defaultPort string) (string, string) {
	trimmed := strings.TrimSpace(hostPort)
	if trimmed == "" {
		return "", ""
	}
	if h, p, err := net.SplitHostPort(trimmed); err == nil {
		if p == "" {
			p = defaultPort
		}
		return strings.Trim(h, "[]"), p
	}
	return strings.Trim(trimmed, "[]"), defaultPort
}

func stripHopByHopHeaders(h http.Header) {
	if connHdr := h.Get("Connection"); connHdr != "" {
		for _, f := range strings.Split(connHdr, ",") {
			if name := strings.TrimSpace(f); name != "" {
				h.Del(name)
			}
		}
	}
	for _, k := range []string{
		"Connection",
		"Keep-Alive",
		"Proxy-Authenticate",
		"Proxy-Authorization",
		"Proxy-Connection",
		"Te",
		"Trailers",
		"Transfer-Encoding",
		"Upgrade",
	} {
		h.Del(k)
	}
}

func copyProxyResponseHeaders(dst, src http.Header) {
	copyHTTPHeaders(dst, src, func(k string) bool {
		return strings.EqualFold(k, "Connection") ||
			strings.EqualFold(k, "Proxy-Connection") ||
			strings.EqualFold(k, "Keep-Alive")
	})
}
