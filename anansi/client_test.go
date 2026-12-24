package anansi_test

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestClientVerbsAndCallOptions(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/get":
			w.Header().Set("X-Method", r.Method)
			w.Header().Set("X-Query", r.URL.RawQuery)
			w.Header().Set("X-Default", r.Header.Get("X-Default"))
			w.Header().Set("X-Call", r.Header.Get("X-Call"))
			w.Header().Set("X-Override", r.Header.Get("X-Override"))
			_, _ = w.Write([]byte("hello-get"))
		case "/head":
			w.Header().Set("X-Method", r.Method)
			w.WriteHeader(http.StatusNoContent)
		case "/post-json":
			body, _ := io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Req-CT", r.Header.Get("Content-Type"))
			_, _ = w.Write(body)
		case "/post-form":
			_ = r.ParseForm()
			w.Header().Set("X-Req-CT", r.Header.Get("Content-Type"))
			_, _ = w.Write([]byte(r.FormValue("name") + ":" + r.FormValue("role")))
		case "/stream":
			_, _ = w.Write([]byte("streamed-payload"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var observedSession, observedMeta string
	mw := func(next anansi.DownloadFunc) anansi.DownloadFunc {
		return func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			if sid, ok := attempt.Request.Meta(anansi.SessionIDMetaKey); ok {
				observedSession = sid
			}
			if trace, ok := attempt.Request.Meta(anansi.NewMetaKey[string]("trace_id")); ok {
				observedMeta = trace
			}
			return next(ctx, attempt)
		}
	}

	client, err := anansi.NewClient(
		anansi.WithClientDefaultHeaders(http.Header{
			"X-Default":  []string{"from-default"},
			"X-Override": []string{"default-val"},
		}),
		anansi.WithClientMiddlewares(mw, anansi.RandomUAMiddleware(anansi.CategoryChrome)),
		anansi.WithClientTimeout(5*time.Second),
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	t.Run("GetWithOptions", func(t *testing.T) {
		resp, err := client.Get(context.Background(), srv.URL+"/get?existing=1",
			anansi.CallQuery("page", "2"),
			anansi.CallHeader("X-Call", "call-val"),
			anansi.CallHeaders(http.Header{"X-Override": []string{"call-override"}}),
			anansi.CallTimeout(3*time.Second),
			anansi.CallSessionID("sess-42"),
			anansi.CallMeta("trace_id", "tr-99"),
		)
		if err != nil {
			t.Fatalf("Get failed: %v", err)
		}
		defer resp.Close()
		if resp.StatusCode != http.StatusOK || resp.Text() != "hello-get" {
			t.Fatalf("unexpected GET response: status=%d body=%q", resp.StatusCode, resp.Text())
		}
		if resp.Headers.Get("X-Default") != "from-default" {
			t.Fatalf("X-Default = %q, want from-default", resp.Headers.Get("X-Default"))
		}
		if resp.Headers.Get("X-Call") != "call-val" {
			t.Fatalf("X-Call = %q, want call-val", resp.Headers.Get("X-Call"))
		}
		if resp.Headers.Get("X-Override") != "call-override" {
			t.Fatalf("X-Override = %q, want call-override", resp.Headers.Get("X-Override"))
		}
		if !strings.Contains(resp.Headers.Get("X-Query"), "existing=1") || !strings.Contains(resp.Headers.Get("X-Query"), "page=2") {
			t.Fatalf("X-Query = %q, expected existing=1 and page=2", resp.Headers.Get("X-Query"))
		}
		if observedSession != "sess-42" || observedMeta != "tr-99" {
			t.Fatalf("observed meta = (session=%q, trace=%q), want (sess-42, tr-99)", observedSession, observedMeta)
		}
	})

	t.Run("Head", func(t *testing.T) {
		resp, err := client.Head(context.Background(), srv.URL+"/head")
		if err != nil {
			t.Fatalf("Head failed: %v", err)
		}
		defer resp.Close()
		if resp.StatusCode != http.StatusNoContent || resp.Headers.Get("X-Method") != http.MethodHead {
			t.Fatalf("unexpected HEAD response: status=%d method=%q", resp.StatusCode, resp.Headers.Get("X-Method"))
		}
	})

	t.Run("PostJSONWithDurationCodec", func(t *testing.T) {
		type payload struct {
			Name    string        `json:"name"`
			Timeout time.Duration `json:"timeout"`
		}
		in := payload{Name: "acme", Timeout: 1500 * time.Millisecond}
		resp, err := client.PostJSON(context.Background(), srv.URL+"/post-json", in)
		if err != nil {
			t.Fatalf("PostJSON failed: %v", err)
		}
		defer resp.Close()
		if resp.Headers.Get("X-Req-CT") != "application/json" {
			t.Fatalf("Content-Type = %q, want application/json", resp.Headers.Get("X-Req-CT"))
		}
		got, err := resp.JSON[payload]()
		if err != nil {
			t.Fatalf("resp.JSON failed: %v", err)
		}
		if got != in {
			t.Fatalf("round-tripped payload = %+v, want %+v", got, in)
		}
		// Verify duration was marshaled as integer nanoseconds via JSONMarshalOptions.
		var raw map[string]any
		if err := json.Unmarshal(resp.Body, &raw); err != nil {
			t.Fatalf("json.Unmarshal raw failed: %v", err)
		}
		if _, ok := raw["timeout"].(float64); !ok {
			t.Fatalf("expected numeric nanoseconds for timeout, got %T (%v)", raw["timeout"], raw["timeout"])
		}
	})

	t.Run("PostForm", func(t *testing.T) {
		form := url.Values{"name": {"alice"}, "role": {"founder"}}
		resp, err := client.PostForm(context.Background(), srv.URL+"/post-form", form)
		if err != nil {
			t.Fatalf("PostForm failed: %v", err)
		}
		defer resp.Close()
		if resp.Headers.Get("X-Req-CT") != "application/x-www-form-urlencoded" {
			t.Fatalf("Content-Type = %q, want application/x-www-form-urlencoded", resp.Headers.Get("X-Req-CT"))
		}
		if resp.Text() != "alice:founder" {
			t.Fatalf("body = %q, want alice:founder", resp.Text())
		}
	})

	t.Run("StreamBody", func(t *testing.T) {
		resp, err := client.Get(context.Background(), srv.URL+"/stream", anansi.CallStreamBody())
		if err != nil {
			t.Fatalf("Get StreamBody failed: %v", err)
		}
		defer resp.Close()
		if resp.BodyStream == nil {
			t.Fatal("expected non-nil BodyStream")
		}
		data, err := io.ReadAll(resp.BodyStream)
		if err != nil {
			t.Fatalf("read BodyStream failed: %v", err)
		}
		if string(data) != "streamed-payload" {
			t.Fatalf("streamed data = %q, want streamed-payload", string(data))
		}
	})
}

func TestClientCallProxyAndOwnership(t *testing.T) {
	var seenProxy string
	customDL := &mockFallbackDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
		if a.Proxy != nil {
			seenProxy = a.Proxy.URL
		}
		return &anansi.Response{Request: a.Request, StatusCode: 200, Body: []byte("proxied")}, nil
	}}

	client, err := anansi.NewClient(anansi.WithClientDownloader(customDL))
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	resp, err := client.Get(context.Background(), "https://example.com", anansi.CallProxy("http://proxy.internal:8080"))
	if err != nil {
		t.Fatalf("Get with CallProxy failed: %v", err)
	}
	if resp.Text() != "proxied" || seenProxy != "http://proxy.internal:8080" {
		t.Fatalf("unexpected proxy result: body=%q proxy=%q", resp.Text(), seenProxy)
	}

	// Closing Client MUST NOT close caller-injected Downloader, and Close is idempotent.
	_ = client.Close()
	_ = client.Close()
	if customDL.closed.Load() != 0 {
		t.Fatalf("caller-injected downloader closed %d times, want 0", customDL.closed.Load())
	}
	if _, err := client.Get(context.Background(), "https://example.com"); err == nil {
		t.Fatal("expected error calling Get on closed Client")
	}
}

func TestClientBlockPrivateIPs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("internal"))
	}))
	defer srv.Close()

	client, err := anansi.NewClient(anansi.WithClientBlockPrivateIPs(true))
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	_, err = client.Get(context.Background(), srv.URL)
	if !errors.Is(err, anansi.ErrBlockedAddress) {
		t.Fatalf("Get(%s) err = %v, want ErrBlockedAddress", srv.URL, err)
	}
}

func TestClientBlockPrivateIPsWithCustomDownloaderFailsClosed(t *testing.T) {
	customDL := &mockFallbackDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
		return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK}, nil
	}}

	if _, err := anansi.NewClient(
		anansi.WithClientDownloader(customDL),
		anansi.WithClientBlockPrivateIPs(true),
	); err == nil {
		t.Fatal("expected error when combining WithClientDownloader and WithClientBlockPrivateIPs(true)")
	}

	if _, err := anansi.NewClient(
		anansi.WithClientBlockPrivateIPs(true),
		anansi.WithClientDownloader(customDL),
	); err == nil {
		t.Fatal("expected error when combining WithClientBlockPrivateIPs(true) and WithClientDownloader")
	}

	c, err := anansi.NewClient(
		anansi.WithClientDownloader(customDL),
		anansi.WithClientBlockPrivateIPs(false),
	)
	if err != nil {
		t.Fatalf("expected WithClientDownloader + WithClientBlockPrivateIPs(false) to succeed, got %v", err)
	}
	_ = c.Close()
}

type recordingProxyPool struct {
	endpoint anansi.ProxyEndpoint
	reports  atomic.Int32
}

func (p *recordingProxyPool) SampleCandidates(_ context.Context, _ string, _ int) ([]anansi.ProxyEndpoint, error) {
	return []anansi.ProxyEndpoint{p.endpoint}, nil
}

func (p *recordingProxyPool) Report(_ context.Context, _ anansi.ProxyOutcome) {
	p.reports.Add(1)
}

func (p *recordingProxyPool) Close() error { return nil }

type recordingRateLimiter struct {
	mu           sync.Mutex
	lastFeedback anansi.RateFeedback
	observeCalls int
}

func (r *recordingRateLimiter) ReservePacing(_ context.Context, _ []anansi.RateConstraint) (anansi.PaceDecision, error) {
	return anansi.PaceDecision{Allowed: true}, nil
}

func (r *recordingRateLimiter) AcquireSlot(_ context.Context, _ []anansi.RateConstraint, _ time.Duration) (func(context.Context) error, error) {
	return func(context.Context) error { return nil }, nil
}

func (r *recordingRateLimiter) Observe(_ context.Context, feedback anansi.RateFeedback) error {
	r.mu.Lock()
	r.lastFeedback = feedback
	r.observeCalls++
	r.mu.Unlock()
	return nil
}

func (r *recordingRateLimiter) Close() error { return nil }

func TestClientCallProxyClearsObservedPoolProxyAndPropagatesErrRetryAfter(t *testing.T) {
	pool := &recordingProxyPool{
		endpoint: anansi.ProxyEndpoint{ID: "pool-proxy-1", URL: "http://pool-proxy.internal:8080"},
	}
	limiter := &recordingRateLimiter{}
	policy := anansi.NewPolicyRegistry().DomainRule("observe.example.com", anansi.RateRule{
		Rate:           100,
		Burst:          10,
		MaxConcurrency: 2,
	})
	planner := anansi.NewEgressPlanner(policy, limiter, anansi.WithPlannerProxyPool(pool))

	wantRetryAfter := 4 * time.Second
	var seenProxy string
	dl := &mockFallbackDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
		if a.Proxy != nil {
			seenProxy = a.Proxy.URL
		}
		return nil, anansi.Retry(errors.New("upstream throttled"), anansi.WithRetryAfter(wantRetryAfter))
	}}

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(dl),
		anansi.WithClientEgressPlanner(planner),
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	_, err = client.Get(context.Background(), "https://observe.example.com/item",
		anansi.CallProxy("http://override-proxy.internal:9090"),
	)
	if err == nil {
		t.Fatal("expected download error")
	}
	if seenProxy != "http://override-proxy.internal:9090" {
		t.Fatalf("downloader saw proxy %q, want override proxy", seenProxy)
	}
	if pool.reports.Load() != 0 {
		t.Fatalf("pool.Report called %d times when CallProxy overrode plan.Proxy, want 0", pool.reports.Load())
	}

	limiter.mu.Lock()
	gotCalls := limiter.observeCalls
	gotRetryAfter := limiter.lastFeedback.RetryAfter
	limiter.mu.Unlock()
	if gotCalls != 1 {
		t.Fatalf("limiter.Observe called %d times, want 1", gotCalls)
	}
	if gotRetryAfter != wantRetryAfter {
		t.Fatalf("limiter.Observe RetryAfter = %v, want %v", gotRetryAfter, wantRetryAfter)
	}
}

type clientTrackingReadCloser struct {
	io.Reader
	closed atomic.Int32
}

func (c *clientTrackingReadCloser) Close() error {
	c.closed.Add(1)
	return nil
}

func TestClientRoundTripGuardsNilClientAndClosesBodyOnError(t *testing.T) {
	t.Run("NilClientClosesBodyWithoutPanic", func(t *testing.T) {
		var nilClient *anansi.Client
		rt := nilClient.RoundTripper()

		body := &clientTrackingReadCloser{Reader: strings.NewReader("payload")}
		req, err := http.NewRequest(http.MethodPost, "http://example.com/test", body)
		if err != nil {
			t.Fatalf("http.NewRequest failed: %v", err)
		}

		if _, err := rt.RoundTrip(req); err == nil {
			t.Fatal("expected error from RoundTrip on nil client")
		}
		if body.closed.Load() != 1 {
			t.Fatalf("request body closed %d times, want 1", body.closed.Load())
		}
	})

	t.Run("NilURLStillClosesBody", func(t *testing.T) {
		client, err := anansi.NewClient()
		if err != nil {
			t.Fatalf("NewClient failed: %v", err)
		}
		defer client.Close()

		body := &clientTrackingReadCloser{Reader: strings.NewReader("payload")}
		req := &http.Request{
			Method: http.MethodPost,
			Body:   body,
		}

		if _, err := client.RoundTripper().RoundTrip(req); err == nil {
			t.Fatal("expected error from RoundTrip with nil URL")
		}
		if body.closed.Load() != 1 {
			t.Fatalf("request body closed %d times, want 1", body.closed.Load())
		}
	})
}

func TestClientRetryAndRetryAfterDeterministic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		dl := &mockFallbackDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			n := attempts.Add(1)
			switch n {
			case 1:
				return &anansi.Response{
					Request:    a.Request,
					StatusCode: http.StatusTooManyRequests,
					Headers:    http.Header{"Retry-After": []string{"1"}},
				}, nil
			case 2:
				return &anansi.Response{
					Request:    a.Request,
					StatusCode: http.StatusServiceUnavailable,
				}, nil
			default:
				return &anansi.Response{
					Request:    a.Request,
					StatusCode: http.StatusOK,
					Body:       []byte("recovered"),
				}, nil
			}
		}}

		client, err := anansi.NewClient(
			anansi.WithClientDownloader(dl),
			anansi.WithClientMaxRetries(3),
			anansi.WithClientRetryBackoff(250*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("NewClient failed: %v", err)
		}
		defer client.Close()

		start := time.Now()
		resp, err := client.Get(context.Background(), "https://example.com/retry")
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("Get with retries failed: %v", err)
		}
		if resp.StatusCode != http.StatusOK || resp.Text() != "recovered" {
			t.Fatalf("unexpected response: status=%d body=%q", resp.StatusCode, resp.Text())
		}
		if attempts.Load() != 3 {
			t.Fatalf("attempts = %d, want 3", attempts.Load())
		}
		// 1st retry waited 1s (Retry-After), 2nd retry waited 250ms<<1 = 500ms -> 1.5s total.
		if elapsed < 1500*time.Millisecond {
			t.Fatalf("elapsed = %v, want >= 1.5s (honoring Retry-After + backoff)", elapsed)
		}
	})
}

func TestClientRetryRespectsIdempotency(t *testing.T) {
	var calls atomic.Int32
	dl := &mockFallbackDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
		calls.Add(1)
		return nil, errors.New("temporary failure")
	}}

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(dl),
		anansi.WithClientMaxRetries(2),
		anansi.WithClientRetryBackoff(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	if _, err := client.Post(context.Background(), "https://example.com/mutate", "text/plain", []byte("x")); err == nil {
		t.Fatal("expected POST error")
	}
	if calls.Load() != 1 {
		t.Fatalf("POST calls = %d, want 1 (no retry without opt-in)", calls.Load())
	}

	calls.Store(0)
	clientOptIn, err := anansi.NewClient(
		anansi.WithClientDownloader(dl),
		anansi.WithClientMaxRetries(2),
		anansi.WithClientRetryBackoff(time.Millisecond),
		anansi.WithClientRetryNonIdempotent(true),
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer clientOptIn.Close()

	_, _ = clientOptIn.Post(context.Background(), "https://example.com/mutate", "text/plain", []byte("x"))
	if calls.Load() != 3 {
		t.Fatalf("POST opt-in calls = %d, want 3", calls.Load())
	}
}

func TestClientEgressPlannerEnforcesConcurrencySlotInvariant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := anansi.NewMemoryRateLimiter()
		defer limiter.Close()
		policy := anansi.NewPolicyRegistry().
			DomainRule("slot-test.example.com", anansi.RateRule{
				Rate:           1000,
				Burst:          100,
				MaxConcurrency: 1,
			})
		planner := anansi.NewEgressPlanner(policy, limiter)

		var inFlight atomic.Int32
		var maxInFlight atomic.Int32
		dl := &mockFallbackDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(50 * time.Millisecond)
			inFlight.Add(-1)
			return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK, Body: []byte("ok")}, nil
		}}

		client, err := anansi.NewClient(
			anansi.WithClientDownloader(dl),
			anansi.WithClientEgressPlanner(planner),
			anansi.WithClientTimeout(5*time.Second),
		)
		if err != nil {
			t.Fatalf("NewClient failed: %v", err)
		}
		defer client.Close()

		var wg sync.WaitGroup
		errs := make(chan error, 3)
		for range 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				resp, err := client.Get(context.Background(), "https://slot-test.example.com/a")
				if err != nil {
					errs <- err
					return
				}
				_ = resp.Close()
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("concurrent Get failed: %v", err)
		}
		if maxInFlight.Load() != 1 {
			t.Fatalf("maxInFlight = %d, want 1 (concurrency slot violated)", maxInFlight.Load())
		}
	})
}

func TestClientRoundTripperAndHTTPClientInterop(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("X-Echo-Header", r.Header.Get("X-Client-Header"))
		w.Header().Set("X-Echo-Method", r.Method)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("echo:" + string(body)))
	}))
	defer srv.Close()

	client, err := anansi.NewClient(
		anansi.WithClientDefaultHeaders(http.Header{"X-Client-Header": []string{"via-anansi"}}),
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	httpClient := client.HTTPClient()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/rt", strings.NewReader("payload-123"))
	if err != nil {
		t.Fatalf("http.NewRequestWithContext failed: %v", err)
	}

	httpResp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("httpClient.Do failed: %v", err)
	}
	defer httpResp.Body.Close()

	if httpResp.StatusCode != http.StatusCreated {
		t.Fatalf("StatusCode = %d, want %d", httpResp.StatusCode, http.StatusCreated)
	}
	if httpResp.Header.Get("X-Echo-Header") != "via-anansi" {
		t.Fatalf("X-Echo-Header = %q, want via-anansi", httpResp.Header.Get("X-Echo-Header"))
	}
	if httpResp.Header.Get("X-Echo-Method") != http.MethodPost {
		t.Fatalf("X-Echo-Method = %q, want POST", httpResp.Header.Get("X-Echo-Method"))
	}
	if httpResp.Request != req {
		t.Fatal("expected httpResp.Request to match original *http.Request")
	}
	raw, err := io.ReadAll(httpResp.Body)
	if err != nil {
		t.Fatalf("read httpResp.Body failed: %v", err)
	}
	if string(raw) != "echo:payload-123" {
		t.Fatalf("body = %q, want echo:payload-123", string(raw))
	}
}

func BenchmarkClientGet(b *testing.B) {
	payload := []byte(`{"id":"lead_123","company":"Acme Corp","status":"active"}`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	client, err := anansi.NewClient(anansi.WithClientTimeout(10 * time.Second))
	if err != nil {
		b.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		resp, err := client.Get(ctx, srv.URL)
		if err != nil {
			b.Fatalf("Client.Get failed: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			b.Fatalf("unexpected status %d", resp.StatusCode)
		}
		_ = resp.Close()
	}
}
