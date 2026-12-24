package anansi

import (
	"bytes"
	"compress/gzip"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"strings"
	"sync"
	"time"
)

func (d *HTTPDownloader) buildHTTPRequest(
	reqCtx context.Context,
	attempt *Attempt,
	useProxy bool,
	targetIP string,
) (*http.Request, string, error) {
	req := attempt.Request
	method := strings.TrimSpace(req.Method)
	if method == "" {
		method = http.MethodGet
	}

	if _, err := ValidateHTTPURL(req.URL); err != nil {
		return nil, "", fmt.Errorf("anansi: invalid request URL: %w", err)
	}

	var bodyReader io.Reader
	if len(req.Body) > 0 {
		bodyReader = bytes.NewReader(req.Body)
	}

	httpReq, err := http.NewRequestWithContext(reqCtx, method, strings.TrimSpace(req.URL), bodyReader)
	if err != nil {
		return nil, "", fmt.Errorf("anansi: build http request: %w", err)
	}

	origHost := canonicalHost(httpReq.URL.Hostname())
	if len(d.cfg.AllowedHosts) > 0 {
		if checkErr := CheckAllowedHost(httpReq.URL.Hostname(), d.cfg.AllowedHosts); checkErr != nil {
			return nil, "", fmt.Errorf("anansi: disallowed destination host %q: %w", httpReq.URL.Hostname(), checkErr)
		}
	}

	if d.safeDialer != nil {
		if useProxy || targetIP == "" {
			if checkErr := d.safeDialer.CheckHost(reqCtx, httpReq.URL.Hostname()); checkErr != nil {
				return nil, "", fmt.Errorf("anansi: blocked destination host %q: %w", httpReq.URL.Hostname(), checkErr)
			}
		} else {
			if checkErr := d.safeDialer.checkHostSuffix(httpReq.URL.Hostname()); checkErr != nil {
				return nil, "", fmt.Errorf("anansi: blocked destination host %q: %w", httpReq.URL.Hostname(), checkErr)
			}
			targetHost := extractTargetIPHost(targetIP)
			if checkErr := d.safeDialer.CheckHost(reqCtx, targetHost); checkErr != nil {
				return nil, "", fmt.Errorf("anansi: blocked TargetIP %q: %w", attempt.TargetIP, checkErr)
			}
		}
	}

	var profileAcceptEncVals []string
	if len(req.Headers) > 0 {
		for k, vals := range req.Headers {
			if strings.EqualFold(k, "Host") {
				if len(vals) > 0 && vals[0] != "" {
					httpReq.Host = vals[0]
				}
				continue
			}
			if attempt.profileStampedAcceptEncoding && strings.EqualFold(k, "Accept-Encoding") {
				profileAcceptEncVals = append(profileAcceptEncVals, vals...)
				continue
			}
			for _, v := range vals {
				httpReq.Header.Add(k, v)
			}
		}
	}
	if len(profileAcceptEncVals) > 0 {
		if filtered, ok := filterSupportedAcceptEncoding(profileAcceptEncVals); ok {
			httpReq.Header.Set("Accept-Encoding", filtered)
		}
	}

	if httpReq.Host != "" {
		hostOverride := extractTargetIPHost(httpReq.Host)
		if canonicalHost(hostOverride) != origHost {
			if len(d.cfg.AllowedHosts) > 0 {
				if checkErr := CheckAllowedHost(hostOverride, d.cfg.AllowedHosts); checkErr != nil {
					return nil, "", fmt.Errorf("anansi: disallowed Host header %q: %w", httpReq.Host, checkErr)
				}
			}
			if d.safeDialer != nil {
				if checkErr := d.safeDialer.CheckHost(reqCtx, hostOverride); checkErr != nil {
					return nil, "", fmt.Errorf("anansi: blocked Host header %q: %w", httpReq.Host, checkErr)
				}
			}
		}
	}

	return httpReq, origHost, nil
}

func (d *HTTPDownloader) buildStreamResponse(
	req *Request,
	attempt *Attempt,
	httpResp *http.Response,
	respHeaders http.Header,
	finalURL string,
	egressIP string,
	elapsed time.Duration,
	needGzip bool,
	cancel context.CancelFunc,
) (*Response, error) {
	var stream io.ReadCloser
	if needGzip {
		gz, gzErr := gzip.NewReader(httpResp.Body)
		if gzErr != nil {
			if errors.Is(gzErr, io.EOF) {
				_ = httpResp.Body.Close()
				if cancel != nil {
					cancel()
				}
				respHeaders.Del("Content-Encoding")
				respHeaders.Del("Content-Length")
				stream = http.NoBody
			} else {
				if cancel != nil {
					cancel()
				}
				_ = httpResp.Body.Close()
				return nil, fmt.Errorf("anansi: open gzip stream: %w", gzErr)
			}
		} else {
			respHeaders.Del("Content-Encoding")
			respHeaders.Del("Content-Length")
			stream = &streamBodyCloser{
				reader:        gz,
				gz:            gz,
				rawBody:       httpResp.Body,
				cancel:        cancel,
				maxBodyBytes:  d.cfg.MaxBodyBytes,
				truncateOnMax: d.cfg.TruncateOnMaxBody,
				finalURL:      finalURL,
			}
		}
	} else {
		stream = &streamBodyCloser{
			reader:        httpResp.Body,
			rawBody:       httpResp.Body,
			cancel:        cancel,
			maxBodyBytes:  d.cfg.MaxBodyBytes,
			truncateOnMax: d.cfg.TruncateOnMaxBody,
			finalURL:      finalURL,
		}
	}

	resp := &Response{
		Request:    req,
		StatusCode: httpResp.StatusCode,
		URL:        finalURL,
		Headers:    respHeaders,
		BodyStream: stream,
		Elapsed:    elapsed,
		EgressIP:   egressIP,
		TargetIP:   attempt.TargetIP,
	}
	if d.cfg.MaxBodyBytes > 0 {
		resp.SetMaxJSONBytes(d.cfg.MaxBodyBytes)
	}
	return resp, nil
}

type cookieJarKey struct {
	accountID string
	sessionID string
	proxyKey  string
}

type cookieJarEntry struct {
	key cookieJarKey
	jar http.CookieJar
}

type scopedCookieJarCache struct {
	mu        sync.Mutex
	maxSize   int
	entries   map[cookieJarKey]*list.Element
	bySession map[string]map[cookieJarKey]*list.Element
	lru       *list.List
}

func newScopedCookieJarCache(maxSize int) *scopedCookieJarCache {
	if maxSize <= 0 {
		maxSize = defaultMaxProxyTransports
	}
	return &scopedCookieJarCache{
		maxSize:   maxSize,
		entries:   make(map[cookieJarKey]*list.Element),
		bySession: make(map[string]map[cookieJarKey]*list.Element),
		lru:       list.New(),
	}
}

func (c *scopedCookieJarCache) getOrCreate(key cookieJarKey) http.CookieJar {
	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.entries[key]; ok {
		c.lru.MoveToFront(elem)
		return elem.Value.(*cookieJarEntry).jar
	}

	jar, _ := cookiejar.New(nil)
	ent := &cookieJarEntry{
		key: key,
		jar: jar,
	}
	elem := c.lru.PushFront(ent)
	c.entries[key] = elem
	if key.sessionID != "" {
		bucket := c.bySession[key.sessionID]
		if bucket == nil {
			bucket = make(map[cookieJarKey]*list.Element)
			c.bySession[key.sessionID] = bucket
		}
		bucket[key] = elem
	}

	for len(c.entries) > c.maxSize {
		back := c.lru.Back()
		if back == nil {
			break
		}
		c.removeElemLocked(back)
	}
	return jar
}

func (c *scopedCookieJarCache) removeElemLocked(elem *list.Element) {
	if elem == nil {
		return
	}
	evicted := elem.Value.(*cookieJarEntry)
	c.lru.Remove(elem)
	delete(c.entries, evicted.key)
	if evicted.key.sessionID != "" {
		if bucket := c.bySession[evicted.key.sessionID]; bucket != nil {
			delete(bucket, evicted.key)
			if len(bucket) == 0 {
				delete(c.bySession, evicted.key.sessionID)
			}
		}
	}
}

func (c *scopedCookieJarCache) evictSession(sessionID string) {
	if sessionID == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	bucket := c.bySession[sessionID]
	if len(bucket) == 0 {
		return
	}
	for k, elem := range bucket {
		c.lru.Remove(elem)
		delete(c.entries, k)
	}
	delete(c.bySession, sessionID)
}

func (c *scopedCookieJarCache) len() int {
	c.mu.Lock()
	n := len(c.entries)
	c.mu.Unlock()
	return n
}

func (c *scopedCookieJarCache) clear() {
	c.mu.Lock()
	clear(c.entries)
	clear(c.bySession)
	c.lru.Init()
	c.mu.Unlock()
}

func (d *HTTPDownloader) cookieJarForAttempt(req *Request, useProxy bool, proxyKey string) http.CookieJar {
	if d.cfg.CookieJar != nil {
		return d.cfg.CookieJar
	}
	if !d.cfg.EnableCookies || d.cookieJars == nil {
		return nil
	}
	if !useProxy {
		proxyKey = ""
	}
	return d.cookieJars.getOrCreate(cookieJarKey{
		accountID: RequestAccountID(req),
		sessionID: RequestSessionID(req),
		proxyKey:  proxyKey,
	})
}

// EvictSession deletes all cached scoped cookie jars associated with sessionID
// (implementing SessionEvictor).
func (d *HTTPDownloader) EvictSession(sessionID string) {
	if d == nil || d.cookieJars == nil || sessionID == "" {
		return
	}
	d.cookieJars.evictSession(sessionID)
}

func (d *HTTPDownloader) cookieJarCount() int {
	if d.cookieJars == nil {
		return 0
	}
	return d.cookieJars.len()
}
