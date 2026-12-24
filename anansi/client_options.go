package anansi

import (
	json "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// SessionIDMetaKey stores an optional caller-assigned logical session ID on a
// Request (set via CallSessionID) for cookie-jar isolation, sticky browser
// identity selection, response-cache isolation, and custom middlewares.
var SessionIDMetaKey = NewMetaKey[string]("_anansi_session_id")

// RequestSessionID returns the logical session ID stamped on req via
// CallSessionID / SessionIDMetaKey, or "" if none.
func RequestSessionID(req *Request) string {
	if req == nil {
		return ""
	}
	id, _ := req.Meta(SessionIDMetaKey)
	return id
}

// proxyURLMetaKey stores an optional per-call proxy URL override on a Request
// (set via CallProxy).
var proxyURLMetaKey = NewMetaKey[string]("_anansi_proxy_url")

// ClientOption configures a standalone Client constructed by NewClient.
type ClientOption func(*clientConfig)

type clientConfig struct {
	downloader          Downloader
	middlewares         []Middleware
	planner             *EgressPlanner
	sessionPool         *SessionPool
	timeout             time.Duration
	maxRetries          int
	retryBackoff        time.Duration
	retryNonIdempotent  bool
	defaultHeaders      http.Header
	blockPrivateIPs     bool
	maxRequestBodyBytes int64
}

// WithClientDownloader sets the Downloader executed by Client. When provided,
// Client does NOT close d in Client.Close(). When omitted, Client creates and
// owns an internal HTTPDownloader that Client.Close() shuts down.
func WithClientDownloader(d Downloader) ClientOption {
	return func(c *clientConfig) {
		c.downloader = d
	}
}

// WithClientMiddlewares appends middlewares around the Client's Downloader
// (outermost first, e.g. IdentityMiddleware, RandomUAMiddleware, custom hooks).
func WithClientMiddlewares(mws ...Middleware) ClientOption {
	return func(c *clientConfig) {
		for _, mw := range mws {
			if mw != nil {
				c.middlewares = append(c.middlewares, mw)
			}
		}
	}
}

// WithClientEgressPlanner attaches an EgressPlanner so Client enforces
// two-phase GCRA pacing, TTL-leased concurrency slots strictly around
// Downloader.Download (Invariant 1), proxy selection, TargetIP resolution, and
// Observe telemetry feedback.
func WithClientEgressPlanner(p *EgressPlanner) ClientOption {
	return func(c *clientConfig) {
		c.planner = p
	}
}

// WithClientSessionPool attaches a SessionPool that coordinates sticky logical
// sessions across pre-plan proxy affinity, cookie jars, and browser identity
// profiles, atomically retiring and evicting burned sessions on soft-blocks.
func WithClientSessionPool(sp *SessionPool) ClientOption {
	return func(c *clientConfig) {
		c.sessionPool = sp
	}
}

// WithClientTimeout sets the default per-attempt request timeout. Defaults to 30s.
func WithClientTimeout(d time.Duration) ClientOption {
	return func(c *clientConfig) {
		c.timeout = d
	}
}

// WithClientMaxRetries configures the maximum number of retry attempts after an
// initial failed or throttled (429/503) attempt. Defaults to 0.
func WithClientMaxRetries(n int) ClientOption {
	return func(c *clientConfig) {
		c.maxRetries = n
	}
}

// WithClientRetryBackoff sets the base exponential backoff delay between retries
// when no Retry-After header or RetryError.After is present. Defaults to 200ms.
func WithClientRetryBackoff(d time.Duration) ClientOption {
	return func(c *clientConfig) {
		c.retryBackoff = d
	}
}

// WithClientRetryNonIdempotent controls whether non-idempotent HTTP methods
// (POST, PUT, PATCH, DELETE) may be retried when WithClientMaxRetries > 0.
// Defaults to false (only GET, HEAD, and OPTIONS are retried).
func WithClientRetryNonIdempotent(allow bool) ClientOption {
	return func(c *clientConfig) {
		c.retryNonIdempotent = allow
	}
}

// WithClientDefaultHeaders sets default headers merged onto every outgoing
// request when the request does not already specify that header key.
func WithClientDefaultHeaders(h http.Header) ClientOption {
	return func(c *clientConfig) {
		if h == nil {
			c.defaultHeaders = nil
			return
		}
		c.defaultHeaders = h.Clone()
	}
}

// WithClientBlockPrivateIPs wires SafeDialer into the Client's default
// HTTPDownloader to reject private, loopback, link-local/cloud metadata, and
// special-use destination IPs with ErrBlockedAddress. Combining
// WithClientBlockPrivateIPs(true) with WithClientDownloader returns an error
// from NewClient; configure SafeDialer on the injected downloader instead.
func WithClientBlockPrivateIPs(block bool) ClientOption {
	return func(c *clientConfig) {
		c.blockPrivateIPs = block
	}
}

// CallOption customizes a single request constructed by Client.Get, Head, Post,
// PostJSON, or PostForm.
type CallOption func(*callOptions)

type queryParam struct {
	key string
	val string
}

type callOptions struct {
	headers    http.Header
	timeout    time.Duration
	hasTimeout bool
	query      []queryParam
	proxyURL   string
	hasProxy   bool
	sessionID  string
	hasSession bool
	streamBody bool
	meta       map[string][]byte
	err        error
}

// CallHeader sets header k to v on the request.
func CallHeader(k, v string) CallOption {
	return func(o *callOptions) {
		if o.headers == nil {
			o.headers = make(http.Header)
		}
		o.headers.Set(k, v)
	}
}

// CallHeaders copies all headers from h onto the request.
func CallHeaders(h http.Header) CallOption {
	return func(o *callOptions) {
		if len(h) == 0 {
			return
		}
		if o.headers == nil {
			o.headers = make(http.Header, len(h))
		}
		for k, vals := range h {
			cp := make([]string, len(vals))
			copy(cp, vals)
			o.headers[http.CanonicalHeaderKey(k)] = cp
		}
	}
}

// CallTimeout overrides the per-attempt timeout for this call.
func CallTimeout(d time.Duration) CallOption {
	return func(o *callOptions) {
		o.timeout = d
		o.hasTimeout = true
	}
}

// CallQuery appends query parameter k=v to the request URL.
func CallQuery(k, v string) CallOption {
	return func(o *callOptions) {
		o.query = append(o.query, queryParam{key: k, val: v})
	}
}

// CallProxy sets a per-call proxy URL override (e.g. "http://user:pass@host:8080").
func CallProxy(proxyURL string) CallOption {
	return func(o *callOptions) {
		o.proxyURL = strings.TrimSpace(proxyURL)
		o.hasProxy = true
	}
}

// CallSessionID attaches a logical session identifier to the request metadata
// under SessionIDMetaKey.
func CallSessionID(id string) CallOption {
	return func(o *callOptions) {
		o.sessionID = id
		o.hasSession = true
	}
}

// CallStreamBody switches the request to BodyStream mode so the caller can
// consume Response.BodyStream without buffering the full body in memory.
func CallStreamBody() CallOption {
	return func(o *callOptions) {
		o.streamBody = true
	}
}

// CallMeta encodes v using JSONMarshalOptions() and stores it in Request.RawMeta
// under key k, readable via Request.Meta(NewMetaKey[T](k)).
func CallMeta(k string, v any) CallOption {
	return func(o *callOptions) {
		if o.err != nil {
			return
		}
		if k == "" {
			o.err = errors.New("anansi: call meta key must not be empty")
			return
		}
		data, err := json.Marshal(v, JSONMarshalOptions())
		if err != nil {
			o.err = fmt.Errorf("anansi: marshal call meta %q: %w", k, err)
			return
		}
		if o.meta == nil {
			o.meta = make(map[string][]byte)
		}
		o.meta[k] = data
	}
}

func buildCallRequest(method, rawURL, contentType string, body []byte, opts ...CallOption) (*Request, error) {
	var co callOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&co)
		}
	}
	if co.err != nil {
		return nil, co.err
	}

	finalURL := strings.TrimSpace(rawURL)
	if len(co.query) > 0 {
		u, err := url.Parse(finalURL)
		if err != nil {
			return nil, fmt.Errorf("anansi: parse request URL %q: %w", rawURL, err)
		}
		q := u.Query()
		for _, qp := range co.query {
			q.Add(qp.key, qp.val)
		}
		u.RawQuery = q.Encode()
		finalURL = u.String()
	}

	req := NewRequest(finalURL, WithMethod(method), WithFilterRepeat(false))
	if len(body) > 0 {
		req.Body = body
	}
	if len(co.headers) > 0 {
		req.Headers = co.headers.Clone()
	}
	if contentType != "" {
		if req.Headers == nil {
			req.Headers = make(http.Header)
		}
		if req.Headers.Get("Content-Type") == "" {
			req.Headers.Set("Content-Type", contentType)
		}
	}
	if co.hasTimeout {
		req.Timeout = co.timeout
	}
	if co.streamBody {
		req.BodyMode = BodyStream
	}
	if len(co.meta) > 0 {
		req.RawMeta = co.meta
	}
	if co.hasProxy && co.proxyURL != "" {
		if err := req.SetMeta(proxyURLMetaKey, co.proxyURL); err != nil {
			return nil, err
		}
	}
	if co.hasSession {
		if err := req.SetMeta(SessionIDMetaKey, co.sessionID); err != nil {
			return nil, err
		}
	}
	return req, nil
}
