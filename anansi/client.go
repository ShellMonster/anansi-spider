package anansi

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"
)

const (
	defaultClientTimeout             = 30 * time.Second
	defaultClientRetryBackoff        = 200 * time.Millisecond
	maxClientRetryBackoff            = 30 * time.Second
	defaultClientMaxRequestBodyBytes = defaultMaxBodyBytes
	minSlotPollInterval              = 5 * time.Millisecond
	maxSlotPollInterval              = 50 * time.Millisecond
)

// Client is a standalone, requests-style outbound HTTP client backed by
// anansi's Downloader, Middleware, SafeDialer, FallbackDownloader, and
// EgressPlanner ecosystem without requiring a Spider or Frontier.
type Client struct {
	downloader          Downloader
	ownsDownloader      bool
	downloadFn          DownloadFunc
	planner             *EgressPlanner
	sessionPool         *SessionPool
	timeout             time.Duration
	maxRetries          int
	retryBackoff        time.Duration
	retryNonIdempotent  bool
	defaultHeaders      http.Header
	maxRequestBodyBytes int64

	closed    atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

// NewClient constructs a standalone outbound Client customized by opts.
func NewClient(opts ...ClientOption) (*Client, error) {
	cfg := clientConfig{
		timeout:             defaultClientTimeout,
		retryBackoff:        defaultClientRetryBackoff,
		maxRequestBodyBytes: defaultClientMaxRequestBodyBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if cfg.timeout < 0 {
		return nil, errors.New("anansi: client timeout must be >= 0")
	}
	if cfg.maxRetries < 0 {
		return nil, errors.New("anansi: client max retries must be >= 0")
	}
	if cfg.retryBackoff < 0 {
		return nil, errors.New("anansi: client retry backoff must be >= 0")
	}
	if cfg.retryBackoff == 0 {
		cfg.retryBackoff = defaultClientRetryBackoff
	}
	if cfg.downloader != nil && cfg.blockPrivateIPs {
		return nil, errors.New("anansi: WithClientBlockPrivateIPs cannot be combined with WithClientDownloader; configure SafeDialer on the injected downloader")
	}

	ownsDownloader := false
	dl := cfg.downloader
	if dl == nil {
		dlOpts := []HTTPDownloaderOption{
			WithRequestTimeout(cfg.timeout),
		}
		if cfg.blockPrivateIPs {
			dlOpts = append(dlOpts, WithBlockPrivateIPs(true))
		}
		dl = NewHTTPDownloader(dlOpts...)
		ownsDownloader = true
	}

	downloadFn := Chain(dl.Download, cfg.middlewares...)
	if cfg.sessionPool != nil {
		if ev, ok := dl.(SessionEvictor); ok {
			cfg.sessionPool.RegisterEvictor(ev)
		}
	}

	return &Client{
		downloader:          dl,
		ownsDownloader:      ownsDownloader,
		downloadFn:          downloadFn,
		planner:             cfg.planner,
		sessionPool:         cfg.sessionPool,
		timeout:             cfg.timeout,
		maxRetries:          cfg.maxRetries,
		retryBackoff:        cfg.retryBackoff,
		retryNonIdempotent:  cfg.retryNonIdempotent,
		defaultHeaders:      cfg.defaultHeaders.Clone(),
		maxRequestBodyBytes: cfg.maxRequestBodyBytes,
	}, nil
}

// Do executes req through the Client's optional EgressPlanner, Middleware chain,
// Downloader, and retry policy. Do never mutates req.
func (c *Client) Do(ctx context.Context, req *Request) (*Response, error) {
	if c == nil {
		return nil, errors.New("anansi: client is nil")
	}
	if c.closed.Load() {
		return nil, ErrClientClosed
	}
	if req == nil {
		return nil, errors.New("anansi: request is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	baseReq := req.CloneForAttempt()
	if strings.TrimSpace(baseReq.ID) == "" {
		baseReq.ID = uuid.NewV7().String()
	}
	if strings.TrimSpace(baseReq.Method) == "" {
		baseReq.Method = http.MethodGet
	}
	if baseReq.Timeout <= 0 {
		baseReq.Timeout = c.timeout
	}
	if len(c.defaultHeaders) > 0 {
		if baseReq.Headers == nil {
			baseReq.Headers = make(http.Header, len(c.defaultHeaders))
		}
		for k, vals := range c.defaultHeaders {
			if baseReq.Headers.Get(k) == "" {
				for _, v := range vals {
					baseReq.Headers.Add(k, v)
				}
			}
		}
	}

	var overrideProxy *ProxyEndpoint
	if proxyURL, ok := baseReq.Meta(proxyURLMetaKey); ok && strings.TrimSpace(proxyURL) != "" {
		trimmed := strings.TrimSpace(proxyURL)
		overrideProxy = &ProxyEndpoint{ID: DeriveProxyID(trimmed), URL: trimmed}
	}

	maxRetries := c.maxRetries
	if !c.retryNonIdempotent && !isIdempotentMethod(baseReq.Method) {
		maxRetries = 0
	}

	explicitSession := RequestSessionID(baseReq) != ""
	host := extractHost(baseReq.URL)

	totalAttempts := maxRetries + 1
	for attemptNum := 1; attemptNum <= totalAttempts; attemptNum++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		attemptReq := baseReq
		var sessionID string
		managedSession := false
		if c.sessionPool != nil && !explicitSession {
			if sid, pinnedProxy := c.sessionPool.Acquire(host); sid != "" {
				sessionID = sid
				managedSession = true
				attemptReq = baseReq.CloneForAttempt()
				_ = attemptReq.SetMeta(SessionIDMetaKey, sid)
				if pinnedProxy != "" {
					_ = attemptReq.SetMeta(sessionProxyIDMetaKey, pinnedProxy)
				}
			}
		}

		// Run pacing under outer ctx so per-request download Timeout does not
		// expire during pacing waits and burn GCRA tokens across retries (F-11).
		plan, planErr := c.planWithPacing(ctx, attemptReq, overrideProxy)
		if planErr != nil {
			if attemptNum < totalAttempts && c.shouldRetryError(ctx, planErr) {
				delay := c.retryDelay(attemptNum, nil, planErr)
				if !sleepCtx(ctx, delay) {
					return nil, ctx.Err()
				}
				continue
			}
			return nil, planErr
		}
		if managedSession && overrideProxy == nil && plan.Proxy != nil && plan.Proxy.ID != "" {
			c.sessionPool.BindProxy(sessionID, plan.Proxy.ID)
		}

		resp, attemptCancel, dlErr := c.executeAttempt(ctx, attemptReq, plan, overrideProxy, attemptNum)

		if managedSession && !isNonEgressPoisonError(dlErr) {
			statusCode := 0
			if resp != nil {
				statusCode = resp.StatusCode
			} else if sb, ok := IsSoftBlock(dlErr); ok && sb.StatusCode > 0 {
				statusCode = sb.StatusCode
			}
			c.sessionPool.RecordOutcome(sessionID, statusCode, dlErr)
		}

		isLast := attemptNum == totalAttempts
		if dlErr != nil {
			if resp != nil {
				_ = resp.Close()
			}
			if attemptCancel != nil {
				attemptCancel()
			}
			if !isLast && c.shouldRetryError(ctx, dlErr) {
				delay := c.retryDelay(attemptNum, nil, dlErr)
				if !sleepCtx(ctx, delay) {
					return nil, ctx.Err()
				}
				continue
			}
			return nil, dlErr
		}

		if !isLast && shouldRetryStatus(resp) {
			delay := c.retryDelay(attemptNum, resp, nil)
			if resp != nil {
				_ = resp.Close()
			}
			if attemptCancel != nil {
				attemptCancel()
			}
			if !sleepCtx(ctx, delay) {
				return nil, ctx.Err()
			}
			continue
		}

		if attemptCancel != nil {
			if resp != nil && resp.BodyStream != nil {
				resp.BodyStream = &cancelOnCloseReadCloser{
					ReadCloser: resp.BodyStream,
					cancel:     attemptCancel,
				}
			} else {
				attemptCancel()
			}
		}
		return resp, nil
	}

	return nil, errors.New("anansi: client attempts exhausted")
}

// Get sends an HTTP GET request to rawURL.
func (c *Client) Get(ctx context.Context, rawURL string, opts ...CallOption) (*Response, error) {
	req, err := buildCallRequest(http.MethodGet, rawURL, "", nil, opts...)
	if err != nil {
		return nil, err
	}
	return c.Do(ctx, req)
}

// Head sends an HTTP HEAD request to rawURL.
func (c *Client) Head(ctx context.Context, rawURL string, opts ...CallOption) (*Response, error) {
	req, err := buildCallRequest(http.MethodHead, rawURL, "", nil, opts...)
	if err != nil {
		return nil, err
	}
	return c.Do(ctx, req)
}

// Post sends an HTTP POST request with contentType and body to rawURL.
func (c *Client) Post(ctx context.Context, rawURL, contentType string, body []byte, opts ...CallOption) (*Response, error) {
	req, err := buildCallRequest(http.MethodPost, rawURL, contentType, body, opts...)
	if err != nil {
		return nil, err
	}
	return c.Do(ctx, req)
}

// PostJSON marshals payload using Go 1.27 encoding/json/v2 with
// JSONMarshalOptions() and sends an HTTP POST request with Content-Type
// "application/json".
func (c *Client) PostJSON(ctx context.Context, rawURL string, payload any, opts ...CallOption) (*Response, error) {
	data, err := json.Marshal(payload, JSONMarshalOptions())
	if err != nil {
		return nil, fmt.Errorf("anansi: marshal JSON body: %w", err)
	}
	return c.Post(ctx, rawURL, "application/json", data, opts...)
}

// PostForm URL-encodes form and sends an HTTP POST request with Content-Type
// "application/x-www-form-urlencoded".
func (c *Client) PostForm(ctx context.Context, rawURL string, form url.Values, opts ...CallOption) (*Response, error) {
	var body []byte
	if form != nil {
		body = []byte(form.Encode())
	}
	return c.Post(ctx, rawURL, "application/x-www-form-urlencoded", body, opts...)
}

// RoundTripper returns a standard net/http.RoundTripper adapter backed by c.
func (c *Client) RoundTripper() http.RoundTripper {
	return &clientRoundTripper{client: c}
}

// HTTPClient returns a *http.Client whose Transport is c.RoundTripper().
func (c *Client) HTTPClient() *http.Client {
	return &http.Client{
		Transport: c.RoundTripper(),
	}
}

// Close marks the Client closed and closes its internal Downloader if owned by
// the Client. Caller-injected Downloaders and EgressPlanners are never closed.
// Calling Close multiple times is safe and idempotent.
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		if c.ownsDownloader && c.downloader != nil {
			c.closeErr = c.downloader.Close()
		}
	})
	return c.closeErr
}
