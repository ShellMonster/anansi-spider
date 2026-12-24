package anansi

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/internal/pool"
)

// ErrBodyTooLarge is wrapped by *BodyTooLargeError when an HTTP response body
// exceeds the configured MaxBodyBytes limit and truncation is disabled.
var ErrBodyTooLarge = errors.New("anansi: response body exceeds max size")

// BodyTooLargeError reports that a response body exceeded MaxBodyBytes.
type BodyTooLargeError struct {
	Limit int64
	URL   string
}

func (e *BodyTooLargeError) Error() string {
	if e == nil {
		return ErrBodyTooLarge.Error()
	}
	return fmt.Sprintf("anansi: response body for %q exceeds max size %d bytes", e.URL, e.Limit)
}

func (e *BodyTooLargeError) Unwrap() error {
	return ErrBodyTooLarge
}

// HTTPDownloader is a zero-dependency stdlib net/http Downloader with tuned
// keep-alive pooling, per-ProxyID cached transports, TargetIP direct dialing,
// bounded body reading with drain-before-close, transparent gzip decoding, and
// optional streaming and cookie jar support.
type HTTPDownloader struct {
	cfg             HTTPDownloaderConfig
	safeDialer      *SafeDialer
	directTransport *http.Transport
	cookieJars      *scopedCookieJarCache

	mu               sync.RWMutex
	closed           bool
	proxyTransports  map[string]*cachedProxyTransport
	targetTransports map[string]*cachedTargetTransport
	lastSweep        atomic.Int64
}

// NewHTTPDownloader constructs an HTTPDownloader with DefaultHTTPDownloaderConfig
// customized by opts.
func NewHTTPDownloader(opts ...HTTPDownloaderOption) *HTTPDownloader {
	cfg := DefaultHTTPDownloaderConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return NewHTTPDownloaderWithConfig(cfg)
}

// NewHTTPDownloaderWithConfig constructs an HTTPDownloader from cfg.
func NewHTTPDownloaderWithConfig(cfg HTTPDownloaderConfig) *HTTPDownloader {
	cfg.normalize()
	d := &HTTPDownloader{
		cfg:              cfg,
		proxyTransports:  make(map[string]*cachedProxyTransport),
		targetTransports: make(map[string]*cachedTargetTransport),
	}
	if cfg.EnableCookies && cfg.CookieJar == nil {
		d.cookieJars = newScopedCookieJarCache(cfg.MaxProxyTransports)
	}
	baseDial := cfg.DialContext
	if baseDial == nil {
		dialer := &net.Dialer{
			Timeout:   cfg.DialTimeout,
			KeepAlive: cfg.KeepAlive,
		}
		baseDial = dialer.DialContext
	}
	d.safeDialer = ResolveSafeDialer(cfg.SafeDialer, cfg.BlockPrivateIPs, baseDial)
	d.directTransport = d.newTransport(nil, nil)
	d.lastSweep.Store(time.Now().UnixNano())
	return d
}

// Download executes attempt over HTTP/HTTPS and returns the resulting Response.
func (d *HTTPDownloader) Download(ctx context.Context, attempt *Attempt) (*Response, error) {
	if attempt == nil || attempt.Request == nil {
		return nil, errors.New("anansi: download attempt or request is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	d.mu.RLock()
	closed := d.closed
	d.mu.RUnlock()
	if closed {
		return nil, ErrDownloaderClosed
	}

	req := attempt.Request
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = d.cfg.RequestTimeout
	}

	reqCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, timeout)
	} else if req.BodyMode == BodyStream {
		reqCtx, cancel = context.WithCancel(ctx)
	}
	useProxy := attempt.Proxy != nil && strings.TrimSpace(attempt.Proxy.URL) != ""
	targetIP := strings.TrimSpace(attempt.TargetIP)

	httpReq, origHost, err := d.buildHTTPRequest(reqCtx, attempt, useProxy, targetIP)
	if err != nil {
		if cancel != nil {
			cancel()
		}
		return nil, err
	}

	tr := d.directTransport
	egressIP := ""
	jarProxyKey := ""
	if useProxy {
		var parsedHost string
		tr, parsedHost, jarProxyKey, err = d.getProxyTransport(attempt.Proxy)
		if err != nil {
			if cancel != nil {
				cancel()
			}
			return nil, err
		}
		egressIP = parsedHost
	} else if targetIP != "" && origHost != "" {
		tr, err = d.getTargetIPTransport(origHost, targetIP)
		if err != nil {
			if cancel != nil {
				cancel()
			}
			return nil, err
		}
	}

	client := http.Client{
		Transport:     tr,
		Jar:           d.cookieJarForAttempt(req, useProxy, jarProxyKey),
		CheckRedirect: d.buildCheckRedirect(req, httpReq.URL, useProxy, targetIP),
	}

	start := time.Now()
	httpResp, err := client.Do(httpReq)
	if err != nil {
		if cancel != nil {
			cancel()
		}
		return nil, err
	}
	elapsed := time.Since(start)

	finalURL := req.URL
	if httpResp.Request != nil && httpResp.Request != httpReq && httpResp.Request.URL != nil {
		finalURL = httpResp.Request.URL.String()
	}

	if ctErr := CheckResponseContentType(httpResp.StatusCode, httpResp.Header.Get("Content-Type"), d.cfg.AllowedContentTypes, d.cfg.BlockedContentTypes); ctErr != nil {
		if cancel != nil {
			cancel()
		}
		_ = httpResp.Body.Close()
		var disallowed *DisallowedContentTypeError
		if errors.As(ctErr, &disallowed) {
			disallowed.URL = finalURL
		}
		return nil, ctErr
	}

	respHeaders := httpResp.Header.Clone()
	needGzip := isGzipResponse(httpReq, httpResp)

	if req.BodyMode == BodyStream {
		return d.buildStreamResponse(req, attempt, httpResp, respHeaders, finalURL, egressIP, elapsed, needGzip, cancel)
	}

	return d.readBufferedResponse(req, attempt, httpReq, httpResp, respHeaders, finalURL, egressIP, elapsed, needGzip, cancel)
}

func (d *HTTPDownloader) readBufferedResponse(
	req *Request,
	attempt *Attempt,
	httpReq *http.Request,
	httpResp *http.Response,
	respHeaders http.Header,
	finalURL string,
	egressIP string,
	elapsed time.Duration,
	needGzip bool,
	cancel context.CancelFunc,
) (*Response, error) {
	// Buffered mode: on clean EOF close directly (or drain trailing bytes for
	// clean gzip EOF) before cancel so keep-alive connections are reused. On all
	// error/oversized/truncated paths, cancel FIRST and close immediately without
	// draining so a slow-drip tarpit can never hold a worker until timeout.
	bodyEOF := false
	drainForKeepAlive := false
	defer func() {
		if bodyEOF {
			_ = httpResp.Body.Close()
			if cancel != nil {
				cancel()
			}
			return
		}
		if drainForKeepAlive {
			_ = drainAndClose(httpResp.Body)
			if cancel != nil {
				cancel()
			}
			return
		}
		if cancel != nil {
			cancel()
		}
		_ = httpResp.Body.Close()
	}()

	maxBytes := d.cfg.MaxBodyBytes
	if maxBytes > math.MaxInt64-1 {
		maxBytes = math.MaxInt64 - 1
	}

	noBody := hasNoResponseBody(httpReq, httpResp)
	if !needGzip {
		if noBody {
			bodyEOF = true
			return &Response{
				Request:    req,
				StatusCode: httpResp.StatusCode,
				URL:        finalURL,
				Headers:    respHeaders,
				Body:       []byte{},
				Elapsed:    elapsed,
				EgressIP:   egressIP,
				TargetIP:   attempt.TargetIP,
			}, nil
		}
		if cl := httpResp.ContentLength; cl > maxBytes && !d.cfg.TruncateOnMaxBody {
			return nil, &BodyTooLargeError{
				Limit: maxBytes,
				URL:   finalURL,
			}
		} else if cl > 0 && cl <= maxBytes && cl <= directReadMaxPrealloc {
			body, eof, readErr := readExactBodyFast(httpResp.Body, cl, maxBytes, d.cfg.TruncateOnMaxBody, finalURL)
			if readErr != nil {
				return nil, readErr
			}
			if body != nil {
				bodyEOF = eof
				return &Response{
					Request:    req,
					StatusCode: httpResp.StatusCode,
					URL:        finalURL,
					Headers:    respHeaders,
					Body:       body,
					Elapsed:    elapsed,
					EgressIP:   egressIP,
					TargetIP:   attempt.TargetIP,
				}, nil
			}
		}
	}

	var src io.Reader = httpResp.Body
	if needGzip {
		gz, gzErr := gzip.NewReader(httpResp.Body)
		if gzErr != nil {
			if errors.Is(gzErr, io.EOF) {
				respHeaders.Del("Content-Encoding")
				respHeaders.Del("Content-Length")
				src = http.NoBody
				bodyEOF = true
			} else {
				return nil, fmt.Errorf("anansi: open gzip reader: %w", gzErr)
			}
		} else {
			defer gz.Close()
			respHeaders.Del("Content-Encoding")
			respHeaders.Del("Content-Length")
			src = gz
		}
	}

	sizeHint := pool.TierSmall
	if httpResp.ContentLength > 0 {
		cl := httpResp.ContentLength
		if cl > maxBytes {
			cl = maxBytes
		}
		if cl > int64(pool.DefaultMaxReturnCap) {
			cl = int64(pool.DefaultMaxReturnCap)
		}
		sizeHint = int(cl)
	}

	buf := d.cfg.bufferPool.Get(sizeHint)
	defer d.cfg.bufferPool.Put(buf)

	limited := io.LimitReader(src, maxBytes+1)
	if _, err := buf.ReadFrom(limited); err != nil {
		return nil, fmt.Errorf("anansi: read response body: %w", err)
	}

	exceeded := int64(buf.Len()) > maxBytes
	if !exceeded {
		if !needGzip {
			bodyEOF = true
		} else if !bodyEOF {
			drainForKeepAlive = true
		}
	}
	if exceeded && !d.cfg.TruncateOnMaxBody {
		return nil, &BodyTooLargeError{
			Limit: maxBytes,
			URL:   finalURL,
		}
	}

	rawBytes := buf.Bytes()
	if exceeded {
		rawBytes = rawBytes[:maxBytes]
	}

	body := make([]byte, len(rawBytes))
	copy(body, rawBytes)

	return &Response{
		Request:    req,
		StatusCode: httpResp.StatusCode,
		URL:        finalURL,
		Headers:    respHeaders,
		Body:       body,
		Elapsed:    elapsed,
		EgressIP:   egressIP,
		TargetIP:   attempt.TargetIP,
	}, nil
}
