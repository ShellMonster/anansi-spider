package anansi_test

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestSoftBlockErrorContract(t *testing.T) {
	cause := errors.New("waf captcha html")
	err := anansi.SoftBlock(
		"interstitial",
		anansi.WithSoftBlockStatus(http.StatusOK),
		anansi.WithSoftBlockCooldown(3*time.Second),
		anansi.WithSoftBlockCause(cause),
	)

	sb, ok := anansi.IsSoftBlock(err)
	if !ok || sb == nil {
		t.Fatalf("expected IsSoftBlock=true, got %v", err)
	}
	if !sb.RetireSession {
		t.Fatal("expected SoftBlock default RetireSession=true")
	}
	if sb.Defer {
		t.Fatal("expected SoftBlock default Defer=false")
	}
	if sb.StatusCode != http.StatusOK || sb.Cooldown != 3*time.Second || sb.Reason != "interstitial" {
		t.Fatalf("unexpected SoftBlock fields: %+v", sb)
	}
	if !errors.Is(err, cause) {
		t.Fatal("expected errors.Is(err, cause) to be true")
	}
	var re *anansi.RetryError
	if !errors.As(err, &re) || re.After != 3*time.Second {
		t.Fatalf("expected SoftBlockError.Unwrap to expose *RetryError with After=3s, got %+v", re)
	}
	if !anansi.IsRetryable(err) {
		t.Fatal("expected IsRetryable(SoftBlock) to be true")
	}
	if anansi.IsNonFallbackError(err) {
		t.Fatal("expected SoftBlock NOT to be a non-fallback/policy rejection error")
	}
	if anansi.IsFatal(err) || anansi.IsDrop(err) {
		t.Fatal("expected SoftBlock not to be Fatal or Drop")
	}
	if got, ok := anansi.RetryAfter(err); !ok || got != 3*time.Second {
		t.Fatalf("RetryAfter = (%v, %v), want (3s, true)", got, ok)
	}

	wrapped := fmt.Errorf("validator failed: %w", err)
	if gotSB, ok := anansi.IsSoftBlock(wrapped); !ok || gotSB != sb {
		t.Fatalf("expected wrapped IsSoftBlock to unwrap original SoftBlockError, got (%v, %v)", gotSB, ok)
	}

	noRetire := anansi.SoftBlock("soft rate", anansi.WithSoftBlockRetireSession(false), anansi.WithSoftBlockDefer(true))
	if gotSB, ok := anansi.IsSoftBlock(noRetire); !ok || gotSB.RetireSession || !gotSB.Defer {
		t.Fatalf("expected RetireSession=false Defer=true, got %+v", gotSB)
	}
	if got, ok := anansi.RetryAfter(noRetire); ok || got != 0 {
		t.Fatalf("expected zero RetryAfter when Cooldown=0, got (%v, %v)", got, ok)
	}
}

type orderedTrace struct {
	mu     sync.Mutex
	events []string
}

func (tr *orderedTrace) add(ev string) {
	tr.mu.Lock()
	tr.events = append(tr.events, ev)
	tr.mu.Unlock()
}

func (tr *orderedTrace) snapshot() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	out := make([]string, len(tr.events))
	copy(out, tr.events)
	return out
}

type tracingRateLimiter struct {
	*anansi.MemoryRateLimiter
	trace     *orderedTrace
	slotHeld  atomic.Bool
	feedbacks []anansi.RateFeedback
	mu        sync.Mutex
}

func (r *tracingRateLimiter) AcquireSlot(ctx context.Context, constraints []anansi.RateConstraint, ttl time.Duration) (func(context.Context) error, error) {
	rel, err := r.MemoryRateLimiter.AcquireSlot(ctx, constraints, ttl)
	if err != nil {
		return nil, err
	}
	r.slotHeld.Store(true)
	r.trace.add("acquire_slot")
	return func(relCtx context.Context) error {
		r.slotHeld.Store(false)
		r.trace.add("release_slot")
		return rel(relCtx)
	}, nil
}

func (r *tracingRateLimiter) Observe(ctx context.Context, fb anansi.RateFeedback) error {
	r.mu.Lock()
	r.feedbacks = append(r.feedbacks, fb)
	r.mu.Unlock()
	r.trace.add("observe_ratelimit")
	return r.MemoryRateLimiter.Observe(ctx, fb)
}

type tracingProxyPool struct {
	*anansi.MemoryProxyPool
	trace    *orderedTrace
	mu       sync.Mutex
	outcomes []anansi.ProxyOutcome
}

func (p *tracingProxyPool) Report(ctx context.Context, outcome anansi.ProxyOutcome) {
	p.mu.Lock()
	p.outcomes = append(p.outcomes, outcome)
	p.mu.Unlock()
	p.trace.add("report_proxy")
	p.MemoryProxyPool.Report(ctx, outcome)
}

type tracingAccountPool struct {
	anansi.AccountPool
	mu       sync.Mutex
	outcomes []anansi.AccountOutcome
}

func (a *tracingAccountPool) Report(ctx context.Context, outcome anansi.AccountOutcome) error {
	a.mu.Lock()
	a.outcomes = append(a.outcomes, outcome)
	a.mu.Unlock()
	return a.AccountPool.Report(ctx, outcome)
}

type softBlockValidatingSpider struct {
	name     string
	seeds    []*anansi.Request
	validate func(ctx context.Context, resp *anansi.Response) error
	handle   anansi.HandlerFunc
}

func (s *softBlockValidatingSpider) Name() string { return s.name }
func (s *softBlockValidatingSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedRequests(s.seeds...)
}
func (s *softBlockValidatingSpider) Register(r *anansi.Router) { r.Default(s.handle) }
func (s *softBlockValidatingSpider) Validate(ctx context.Context, resp *anansi.Response) error {
	return s.validate(ctx, resp)
}

func TestEnginePostValidatorSoftBlockObserveOrderingAndInvariant1(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		trace := &orderedTrace{}

		policy := anansi.NewPolicyRegistry().
			DomainRule("target.example.com", anansi.RateRule{
				Rate:           10,
				Burst:          5,
				MaxConcurrency: 1,
				Adaptive: anansi.AdaptiveConfig{
					Enabled:      true,
					MinRate:      1,
					MaxRate:      20,
					Beta:         0.5,
					AdditiveStep: 1,
				},
			})

		memRL := anansi.NewMemoryRateLimiter(anansi.WithLimiterMaxInlineWait(5 * time.Second))
		defer memRL.Close()
		rl := &tracingRateLimiter{MemoryRateLimiter: memRL, trace: trace}

		memProxy := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
			{ID: "proxy-1", URL: "http://10.10.0.1:8080"},
			{ID: "proxy-2", URL: "http://10.10.0.2:8080"},
		}, anansi.WithProxyDefaultCooldown(10*time.Second))
		defer memProxy.Close()
		proxySpy := &tracingProxyPool{MemoryProxyPool: memProxy, trace: trace}

		memAcct := anansi.NewMemoryAccountPool([]anansi.Account{{ID: "acct-1"}})
		defer memAcct.Close()
		acctSpy := &tracingAccountPool{AccountPool: memAcct}

		var attempts atomic.Int32
		var firstProxyID string
		var secondProxyID string
		var handled atomic.Int32

		dl := &stubDownloader{fn: func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
			trace.add("download")
			n := attempts.Add(1)
			if n == 1 {
				if att.Proxy != nil {
					firstProxyID = att.Proxy.ID
				}
				return &anansi.Response{
					Request:    att.Request,
					StatusCode: http.StatusOK,
					Body:       []byte("WAF CHALLENGE INTERSTITIAL"),
				}, nil
			}
			if att.Proxy != nil {
				secondProxyID = att.Proxy.ID
			}
			return &anansi.Response{
				Request:    att.Request,
				StatusCode: http.StatusOK,
				Body:       []byte("OK REAL CONTENT"),
			}, nil
		}}

		var slotHeldInValidate atomic.Bool
		var observedBeforeValidate atomic.Bool
		var rateAfterSoftBlock float64

		spider := &softBlockValidatingSpider{
			name:  "softblock-order",
			seeds: []*anansi.Request{anansi.NewRequest("https://target.example.com/page")},
			validate: func(_ context.Context, resp *anansi.Response) error {
				if rl.slotHeld.Load() {
					slotHeldInValidate.Store(true)
				}
				rl.mu.Lock()
				obsCount := len(rl.feedbacks)
				rl.mu.Unlock()
				if attempts.Load() == 1 && obsCount > 0 {
					observedBeforeValidate.Store(true)
				}
				trace.add("validate")
				if strings.Contains(string(resp.Body), "WAF CHALLENGE") {
					return anansi.SoftBlock(
						"waf interstitial",
						anansi.WithSoftBlockStatus(http.StatusOK),
						anansi.WithSoftBlockCooldown(2*time.Second),
					)
				}
				return nil
			},
			handle: func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
				handled.Add(1)
				return nil
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(dl),
			anansi.WithPolicyProvider(policy),
			anansi.WithRateLimiter(rl),
			anansi.WithProxyPool(proxySpy),
			anansi.WithAccountPool(acctSpy),
			anansi.WithDefaultMaxRetries(2),
			anansi.WithRetryBackoff(10*time.Millisecond),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		defer eng.Close()

		// Snapshot rate right after first Observe runs by running Engine to completion.
		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}

		if slotHeldInValidate.Load() {
			t.Fatal("INVARIANT 1 VIOLATION: AcquireSlot was still held during Validator.Validate")
		}
		if observedBeforeValidate.Load() {
			t.Fatal("ORDERING BUG: EgressPlanner.Observe ran BEFORE Validator.Validate")
		}
		if handled.Load() != 1 || attempts.Load() != 2 {
			t.Fatalf("expected 2 attempts and 1 handled, got attempts=%d handled=%d", attempts.Load(), handled.Load())
		}

		events := trace.snapshot()
		wantPrefix := []string{"acquire_slot", "download", "release_slot", "validate", "observe_ratelimit", "report_proxy"}
		if len(events) < len(wantPrefix) {
			t.Fatalf("too few events: %v", events)
		}
		for i, want := range wantPrefix {
			if events[i] != want {
				t.Fatalf("event[%d] = %q, want %q (full trace: %v)", i, events[i], want, events)
			}
		}

		// Verify first attempt's HTTP 200 soft-block penalized ProxyPool & RateLimiter & AccountPool.
		if len(proxySpy.outcomes) != 2 {
			t.Fatalf("expected 2 proxy outcomes, got %d", len(proxySpy.outcomes))
		}
		if proxySpy.outcomes[0].Success {
			t.Fatalf("expected attempt 1 soft-block to report ProxyOutcome.Success=false, got %+v", proxySpy.outcomes[0])
		}
		if proxySpy.outcomes[0].Cooldown != 2*time.Second {
			t.Fatalf("expected attempt 1 proxy cooldown 2s, got %v", proxySpy.outcomes[0].Cooldown)
		}
		if !proxySpy.outcomes[1].Success {
			t.Fatalf("expected attempt 2 healthy response to report ProxyOutcome.Success=true, got %+v", proxySpy.outcomes[1])
		}
		if firstProxyID == "" || secondProxyID == "" || firstProxyID == secondProxyID {
			t.Fatalf("expected retry to route away from penalized proxy %q, got second=%q", firstProxyID, secondProxyID)
		}

		// Rate started at 10; attempt 1 soft-block cut it via Beta=0.5 to 5.0;
		// attempt 2 healthy increased it by AdditiveStep=1.0 to 6.0 (never boosted to 11.0!).
		if len(rl.feedbacks) != 2 || !rl.feedbacks[0].SoftBlock || rl.feedbacks[1].SoftBlock {
			t.Fatalf("unexpected rate feedbacks: %+v", rl.feedbacks)
		}
		rateAfterSoftBlock, ok := memRL.EffectiveRate(anansi.ScopeDomain, "target.example.com")
		if !ok || rateAfterSoftBlock != 6.0 {
			t.Fatalf("EffectiveRate = (%v, %v), want (6.0, true) [10 -> *0.5=5 -> +1=6]", rateAfterSoftBlock, ok)
		}

		if len(acctSpy.outcomes) != 2 || acctSpy.outcomes[0].Success || acctSpy.outcomes[0].Cooldown != 2*time.Second || !acctSpy.outcomes[1].Success {
			t.Fatalf("unexpected account outcomes: %+v", acctSpy.outcomes)
		}
	})
}

type closeTrackingBody struct {
	io.Reader
	closed atomic.Bool
}

func (c *closeTrackingBody) Close() error {
	c.closed.Store(true)
	return nil
}

func TestResponseClassifierMiddlewareEngineAndClient(t *testing.T) {
	classify := anansi.ResponseClassifierMiddleware(func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
		if strings.Contains(string(resp.Body), "BLOCKED") {
			return anansi.SoftBlock(
				"body marker",
				anansi.WithSoftBlockStatus(resp.StatusCode),
				anansi.WithSoftBlockCooldown(5*time.Millisecond),
			)
		}
		return nil
	})

	t.Run("ClientClosesRespAndPenalizesEgressOnSoftBlock", func(t *testing.T) {
		policy := anansi.NewPolicyRegistry().
			DomainRule("api.example.com", anansi.RateRule{
				Rate:  10,
				Burst: 5,
				Adaptive: anansi.AdaptiveConfig{
					Enabled:      true,
					MinRate:      1,
					MaxRate:      20,
					Beta:         0.5,
					AdditiveStep: 1,
				},
			})
		rl := anansi.NewMemoryRateLimiter(anansi.WithLimiterMaxInlineWait(time.Second))
		defer rl.Close()
		memProxy := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
			{ID: "p1", URL: "http://10.0.0.1:8080"},
			{ID: "p2", URL: "http://10.0.0.2:8080"},
		}, anansi.WithProxyDefaultCooldown(5*time.Second))
		defer memProxy.Close()
		proxySpy := &tracingProxyPool{MemoryProxyPool: memProxy, trace: &orderedTrace{}}
		planner := anansi.NewEgressPlanner(policy, rl, anansi.WithPlannerProxyPool(proxySpy))

		var calls atomic.Int32
		stream1 := &closeTrackingBody{Reader: strings.NewReader("ignored")}

		dl := &stubDownloader{fn: func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
			if calls.Add(1) == 1 {
				return &anansi.Response{
					Request:    att.Request,
					StatusCode: http.StatusOK,
					Body:       []byte("BLOCKED BY WAF"),
					BodyStream: stream1,
				}, nil
			}
			return &anansi.Response{
				Request:    att.Request,
				StatusCode: http.StatusOK,
				Body:       []byte("HEALTHY"),
			}, nil
		}}

		client, err := anansi.NewClient(
			anansi.WithClientDownloader(dl),
			anansi.WithClientMiddlewares(classify),
			anansi.WithClientEgressPlanner(planner),
			anansi.WithClientMaxRetries(2),
			anansi.WithClientRetryBackoff(time.Millisecond),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		resp, err := client.Get(context.Background(), "https://api.example.com/data")
		if err != nil {
			t.Fatalf("Client.Get failed: %v", err)
		}
		defer resp.Close()

		if string(resp.Body) != "HEALTHY" {
			t.Fatalf("got body %q, want HEALTHY", string(resp.Body))
		}
		if !stream1.closed.Load() {
			t.Fatal("expected ResponseClassifierMiddleware to close soft-blocked response cleanly")
		}
		if len(proxySpy.outcomes) != 2 || proxySpy.outcomes[0].Success || !proxySpy.outcomes[1].Success {
			t.Fatalf("unexpected proxy outcomes: %+v", proxySpy.outcomes)
		}
		rate, ok := rl.EffectiveRate(anansi.ScopeDomain, "api.example.com")
		if !ok || rate != 6.0 {
			t.Fatalf("EffectiveRate = (%v, %v), want (6.0, true)", rate, ok)
		}
	})

	t.Run("EngineRetriesSoftBlockFromClassifier", func(t *testing.T) {
		var calls atomic.Int32
		stream1 := &closeTrackingBody{Reader: strings.NewReader("ignored")}
		var gotBody string

		dl := &stubDownloader{fn: func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
			if calls.Add(1) == 1 {
				return &anansi.Response{
					Request:    att.Request,
					StatusCode: http.StatusOK,
					Body:       []byte("BLOCKED"),
					BodyStream: stream1,
				}, nil
			}
			return &anansi.Response{
				Request:    att.Request,
				StatusCode: http.StatusOK,
				Body:       []byte("GOOD"),
			}, nil
		}}

		spider := &funcSpider{
			name:  "classifier-engine",
			seeds: []*anansi.Request{anansi.NewRequest("https://example.com/item")},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
					gotBody = string(resp.Body)
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(dl),
			anansi.WithMiddleware(classify),
			anansi.WithDefaultMaxRetries(2),
			anansi.WithRetryBackoff(2*time.Millisecond),
			anansi.WithPollInterval(2*time.Millisecond),
		)
		defer eng.Close()

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}
		if !stream1.closed.Load() {
			t.Fatal("expected soft-blocked response to be closed by ResponseClassifierMiddleware")
		}
		if gotBody != "GOOD" || calls.Load() != 2 {
			t.Fatalf("gotBody=%q calls=%d, want GOOD / 2", gotBody, calls.Load())
		}
	})
}

func TestSessionPoolCoordinatedStickinessAndSoftBlockRetirement(t *testing.T) {
	// Spin up an HTTP origin server that sets a cookie on first request without
	// one and echoes back received Cookie + User-Agent headers.
	var cookieSeq atomic.Int64
	var triggerBlock atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/block" && triggerBlock.CompareAndSwap(true, false) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("SOFT_BLOCKED"))
			return
		}
		c, err := r.Cookie("session_tok")
		tok := ""
		if err != nil {
			tok = fmt.Sprintf("tok-%d", cookieSeq.Add(1))
			http.SetCookie(w, &http.Cookie{Name: "session_tok", Value: tok, Path: "/"})
		} else {
			tok = c.Value
		}
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "cookie=%s|ua=%s", tok, r.Header.Get("User-Agent"))
	}))
	defer srv.Close()

	// Spin up 2 local HTTP proxy servers forwarding to srv so real HTTPDownloader
	// exercises per-(session, proxy) cookie jars + pre-plan proxy affinity.
	newLocalProxy := func(name string, seen *[]string, mu *sync.Mutex) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			*seen = append(*seen, name)
			mu.Unlock()
			outReq, err := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			outReq.Header = r.Header.Clone()
			resp, err := http.DefaultTransport.RoundTrip(outReq)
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
			_, _ = io.Copy(w, resp.Body)
		}))
	}

	var proxyLogMu sync.Mutex
	var proxyLog []string
	proxySrvA := newLocalProxy("proxy-a", &proxyLog, &proxyLogMu)
	defer proxySrvA.Close()
	proxySrvB := newLocalProxy("proxy-b", &proxyLog, &proxyLogMu)
	defer proxySrvB.Close()

	dl := anansi.NewHTTPDownloader(anansi.WithCookies(true))
	defer dl.Close()

	customProfiles := []anansi.BrowserProfile{
		{Name: "prof-1", UA: "Agent-One/1.0", Weight: 1, Headers: map[string]string{"Accept": "*/*"}},
		{Name: "prof-2", UA: "Agent-Two/2.0", Weight: 1, Headers: map[string]string{"Accept": "*/*"}},
		{Name: "prof-3", UA: "Agent-Three/3.0", Weight: 1, Headers: map[string]string{"Accept": "*/*"}},
	}
	picker := anansi.NewProfilePicker(anansi.WithProfiles(customProfiles...))

	// Register picker explicitly; HTTPDownloader must be auto-registered by Engine!
	sp := anansi.NewSessionPool(anansi.WithSessionEvictors(picker))
	defer sp.Close()

	proxyPool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
		{ID: "proxy-a", URL: proxySrvA.URL},
		{ID: "proxy-b", URL: proxySrvB.URL},
	}, anansi.WithProxyDefaultCooldown(30*time.Second))
	defer proxyPool.Close()

	var sidLogMu sync.Mutex
	var sids []string
	captureSID := func(next anansi.DownloadFunc) anansi.DownloadFunc {
		return func(ctx context.Context, att *anansi.Attempt) (*anansi.Response, error) {
			sidLogMu.Lock()
			sids = append(sids, anansi.RequestSessionID(att.Request))
			sidLogMu.Unlock()
			return next(ctx, att)
		}
	}

	var results []string
	var jarCountAfterRetire int
	var profileCountAfterRetire int
	triggerBlock.Store(true)

	spider := &softBlockValidatingSpider{
		name: "session-stickiness",
		seeds: []*anansi.Request{
			anansi.NewRequest(srv.URL + "/1"),
		},
		validate: func(_ context.Context, resp *anansi.Response) error {
			if string(resp.Body) == "SOFT_BLOCKED" {
				return anansi.SoftBlock("waf block", anansi.WithSoftBlockStatus(http.StatusOK))
			}
			return nil
		},
		handle: func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
			results = append(results, string(resp.Body))
			switch {
			case strings.HasSuffix(resp.Request.URL, "/1"):
				return scope.EmitRequest(anansi.NewRequest(srv.URL + "/2"))
			case strings.HasSuffix(resp.Request.URL, "/2"):
				return scope.EmitRequest(anansi.NewRequest(srv.URL + "/block"))
			case strings.HasSuffix(resp.Request.URL, "/block"):
				jarCountAfterRetire = dl.CookieJarCount()
				profileCountAfterRetire = picker.SessionCount()
			}
			return nil
		},
	}

	eng := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithDownloader(dl),
		anansi.WithProxyPool(proxyPool),
		anansi.WithSessionPool(sp),
		anansi.WithMiddleware(captureSID, anansi.IdentityMiddleware(picker)),
		anansi.WithDefaultMaxRetries(2),
		anansi.WithRetryBackoff(5*time.Millisecond),
		anansi.WithPollInterval(5*time.Millisecond),
	)
	defer eng.Close()

	if err := eng.Run(context.Background(), spider); err != nil {
		t.Fatalf("Engine.Run failed: %v", err)
	}

	// Expected sequence of 4 attempts:
	// 1: /1 (healthy) -> establishes sid1, proxy1, tok-1, prof1
	// 2: /2 (healthy) -> reuses sid1, proxy1, tok-1, prof1
	// 3: /block (soft-block) -> uses sid1, proxy1 -> retires sid1 & evicts jar + profile & cools down proxy1
	// 4: /block retry (healthy) -> fresh sid2 != sid1, proxy2 != proxy1, fresh tok-2 != tok-1!
	if len(sids) != 4 || len(proxyLog) != 4 || len(results) != 3 {
		t.Fatalf("unexpected counts: sids=%v proxies=%v results=%v", sids, proxyLog, results)
	}
	if sids[0] == "" || sids[0] != sids[1] || sids[1] != sids[2] {
		t.Fatalf("expected healthy requests & pre-retire attempt to stick to same session ID, got %v", sids)
	}
	if sids[3] == "" || sids[3] == sids[0] {
		t.Fatalf("expected retry after soft-block to allocate a fresh session ID, got %v", sids)
	}
	if proxyLog[0] != proxyLog[1] || proxyLog[1] != proxyLog[2] {
		t.Fatalf("expected sticky proxy affinity across healthy session requests, got %v", proxyLog)
	}
	if proxyLog[3] == proxyLog[0] {
		t.Fatalf("expected retry after soft-block to switch to fresh healthy proxy, got %v", proxyLog)
	}
	// Request 1 and 2 must have identical cookie & UA; Request 3 (retried) must have a brand new cookie!
	if results[0] != results[1] {
		t.Fatalf("expected sticky cookie & UA across healthy requests: r0=%q r1=%q", results[0], results[1])
	}
	if strings.Split(results[2], "|")[0] == strings.Split(results[0], "|")[0] {
		t.Fatalf("expected evicted cookie jar and fresh cookie after soft-block retirement: r0=%q r2=%q", results[0], results[2])
	}
	// Old cookie jar & old sticky profile were evicted, leaving only the 1 fresh session's jar & profile!
	if jarCountAfterRetire != 1 {
		t.Fatalf("expected CookieJarCount=1 after old session evicted, got %d", jarCountAfterRetire)
	}
	if profileCountAfterRetire != 1 {
		t.Fatalf("expected ProfilePicker.SessionCount=1 after old session evicted, got %d", profileCountAfterRetire)
	}
}

func TestClientWithSessionPoolAndExplicitSessionPreservation(t *testing.T) {
	var attempts atomic.Int32
	var seenSIDs []string
	var seenProxies []string

	dl := &stubDownloader{fn: func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
		seenSIDs = append(seenSIDs, anansi.RequestSessionID(att.Request))
		if att.Proxy != nil {
			seenProxies = append(seenProxies, att.Proxy.ID)
		}
		if attempts.Add(1) == 2 {
			return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("WAF")}, nil
		}
		return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("OK")}, nil
	}}

	proxyPool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
		{ID: "p1", URL: "http://10.0.1.1:8080"},
		{ID: "p2", URL: "http://10.0.1.2:8080"},
	}, anansi.WithProxyDefaultCooldown(30*time.Second))
	defer proxyPool.Close()

	planner := anansi.NewEgressPlanner(nil, nil, anansi.WithPlannerProxyPool(proxyPool))
	var evicted []string
	evictor := sessionEvictorFunc(func(id string) { evicted = append(evicted, id) })
	sp := anansi.NewSessionPool(anansi.WithSessionEvictors(evictor))
	defer sp.Close()

	classify := anansi.ResponseClassifierMiddleware(func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
		if string(resp.Body) == "WAF" {
			return anansi.SoftBlock("waf", anansi.WithSoftBlockStatus(http.StatusOK))
		}
		return nil
	})

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(dl),
		anansi.WithClientEgressPlanner(planner),
		anansi.WithClientSessionPool(sp),
		anansi.WithClientMiddlewares(classify),
		anansi.WithClientMaxRetries(2),
		anansi.WithClientRetryBackoff(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	// Call 1 (healthy) establishes session & binds proxy; caller Request must not be mutated.
	origReq := anansi.NewRequest("https://shop.example.com/a")
	r1, err := client.Do(context.Background(), origReq)
	if err != nil {
		t.Fatalf("Do #1: %v", err)
	}
	_ = r1.Close()
	if anansi.RequestSessionID(origReq) != "" {
		t.Fatalf("Client.Do mutated caller Request SessionID: %q", anansi.RequestSessionID(origReq))
	}

	// Call 2 hits WAF on first attempt, retires session + evicts, retries on new session & new proxy!
	r2, err := client.Get(context.Background(), "https://shop.example.com/b")
	if err != nil {
		t.Fatalf("Get #2: %v", err)
	}
	_ = r2.Close()

	if len(seenSIDs) != 3 || len(seenProxies) != 3 {
		t.Fatalf("unexpected attempts: sids=%v proxies=%v", seenSIDs, seenProxies)
	}
	if seenSIDs[0] == "" || seenSIDs[0] != seenSIDs[1] || seenSIDs[2] == seenSIDs[0] {
		t.Fatalf("expected sid stickiness then rotation: %v", seenSIDs)
	}
	if seenProxies[0] != seenProxies[1] || seenProxies[2] == seenProxies[0] {
		t.Fatalf("expected proxy stickiness then rotation: %v", seenProxies)
	}
	if len(evicted) != 1 || evicted[0] != seenSIDs[0] {
		t.Fatalf("expected evicted=[%s], got %v", seenSIDs[0], evicted)
	}

	// Explicit caller CallSessionID must be preserved untouched.
	r3, err := client.Get(context.Background(), "https://shop.example.com/c", anansi.CallSessionID("manual-sid"))
	if err != nil {
		t.Fatalf("Get #3: %v", err)
	}
	_ = r3.Close()
	if seenSIDs[len(seenSIDs)-1] != "manual-sid" {
		t.Fatalf("expected explicit CallSessionID preserved, got %q", seenSIDs[len(seenSIDs)-1])
	}
}

type sessionEvictorFunc func(sessionID string)

func (f sessionEvictorFunc) EvictSession(sessionID string) { f(sessionID) }

func TestSessionPoolLifecycleAndConcurrentStress(t *testing.T) {
	t.Run("TTLMaxUsesMaxErrorsAndReentrantEvictor", func(t *testing.T) {
		now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
		clock := func() time.Time { return now }

		var evicted []string
		var sp *anansi.SessionPool
		// Evictor calls sp.Len() to prove EvictSession is invoked OUTSIDE internal mutex!
		reentrantEvictor := sessionEvictorFunc(func(id string) {
			_ = sp.Len()
			evicted = append(evicted, id)
		})

		sp = anansi.NewSessionPool(
			anansi.WithSessionMaxUses(3),
			anansi.WithSessionMaxErrors(2),
			anansi.WithSessionPoolTTL(10*time.Minute),
			anansi.WithSessionMaxActive(2),
			anansi.WithSessionClock(clock),
			anansi.WithSessionEvictors(reentrantEvictor),
		)

		// 1. MaxUses retirement.
		s1, _ := sp.Acquire("a.example.com")
		sp.BindProxy(s1, "p1")
		sp.RecordOutcome(s1, 200, nil)
		sp.RecordOutcome(s1, 200, nil)
		if gotSID, gotProxy := sp.Acquire("a.example.com"); gotSID != s1 || gotProxy != "p1" {
			t.Fatalf("expected active session (%s, p1), got (%s, %s)", s1, gotSID, gotProxy)
		}
		sp.RecordOutcome(s1, 200, nil) // 3rd use -> retires!
		if _, ok := sp.Get(s1); ok {
			t.Fatal("expected s1 retired after reaching MaxUses=3")
		}

		// 2. SoftBlock with RetireSession=false counts toward MaxErrors=2 without retiring on 1st error.
		s2, _ := sp.Acquire("a.example.com")
		sp.RecordOutcome(s2, 200, anansi.SoftBlock("mild", anansi.WithSoftBlockRetireSession(false)))
		if _, ok := sp.Get(s2); !ok {
			t.Fatal("expected s2 still active after 1st RetireSession=false soft-block")
		}
		sp.RecordOutcome(s2, 500, errors.New("server error")) // 2nd error -> retires!
		if _, ok := sp.Get(s2); ok {
			t.Fatal("expected s2 retired after reaching MaxErrors=2")
		}

		// 3. 401/403 immediate retirement.
		s3, _ := sp.Acquire("a.example.com")
		sp.RecordOutcome(s3, http.StatusForbidden, nil)
		if _, ok := sp.Get(s3); ok {
			t.Fatal("expected s3 immediately retired on 403")
		}

		// 4. TTL expiration on Acquire.
		s4, _ := sp.Acquire("a.example.com")
		now = now.Add(11 * time.Minute)
		s5, _ := sp.Acquire("a.example.com")
		if s5 == s4 {
			t.Fatal("expected expired s4 to rotate to fresh s5")
		}

		// 5. MaxActive=2 bounded LRU eviction.
		_, _ = sp.Acquire("b.example.com")
		_, _ = sp.Acquire("c.example.com") // evicts a.example.com (s5)
		if sp.Len() != 2 {
			t.Fatalf("expected bounded Len()=2, got %d", sp.Len())
		}
		if _, ok := sp.Get(s5); ok {
			t.Fatal("expected LRU session s5 evicted when MaxActive=2 exceeded")
		}

		// 6. Close retires all active sessions idempotently.
		evictedBeforeClose := len(evicted)
		if err := sp.Close(); err != nil {
			t.Fatalf("Close #1: %v", err)
		}
		if len(evicted) != evictedBeforeClose+2 || sp.Len() != 0 {
			t.Fatalf("expected Close to evict 2 remaining active sessions, got delta=%d len=%d", len(evicted)-evictedBeforeClose, sp.Len())
		}
		if err := sp.Close(); err != nil {
			t.Fatalf("Close #2: %v", err)
		}
		if len(evicted) != evictedBeforeClose+2 {
			t.Fatalf("expected second Close to be idempotent, got %d evictions", len(evicted))
		}
	})

	t.Run("ConcurrentRaceStressAndBoundedMaxActive", func(t *testing.T) {
		var evictions atomic.Int64
		sp := anansi.NewSessionPool(
			anansi.WithSessionMaxActive(16),
			anansi.WithSessionMaxUses(10),
			anansi.WithSessionMaxErrors(2),
			anansi.WithSessionEvictors(sessionEvictorFunc(func(_ string) {
				evictions.Add(1)
			})),
		)

		var wg sync.WaitGroup
		for g := range 16 {
			wg.Go(func() {
				for i := range 200 {
					host := fmt.Sprintf("host-%d.example.com", (g*7+i)%40)
					sid, _ := sp.Acquire(host)
					if sid == "" {
						continue
					}
					sp.BindProxy(sid, fmt.Sprintf("proxy-%d", i%5))
					if sp.Len() > 16 {
						t.Errorf("SessionPool.Len() exceeded MaxActive=16: %d", sp.Len())
					}
					switch i % 5 {
					case 0:
						sp.RecordOutcome(sid, 200, anansi.SoftBlock("waf"))
					case 1:
						sp.RecordOutcome(sid, 403, nil)
					case 2:
						sp.Retire(sid)
					default:
						sp.RecordOutcome(sid, 200, nil)
					}
					_, _ = sp.Get(sid)
				}
			})
		}
		wg.Wait()

		if err := sp.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if sp.Len() != 0 {
			t.Fatalf("expected Len()=0 after Close, got %d", sp.Len())
		}
		if evictions.Load() == 0 {
			t.Fatal("expected evictions > 0 during concurrent stress")
		}
	})
}

type softBlockSpyFrontier struct {
	*anansi.MemoryFrontier
	mu          sync.Mutex
	nacks       []anansi.NackDecision
	cooldowns   []string
	popFailures []int
}

func (f *softBlockSpyFrontier) PopBatch(ctx context.Context, params anansi.PopParams) ([]anansi.Lease, error) {
	leases, err := f.MemoryFrontier.PopBatch(ctx, params)
	if len(leases) > 0 {
		f.mu.Lock()
		for _, l := range leases {
			f.popFailures = append(f.popFailures, l.Failures)
		}
		f.mu.Unlock()
	}
	return leases, err
}

func (f *softBlockSpyFrontier) NackBatch(ctx context.Context, decisions []anansi.NackDecision) error {
	f.mu.Lock()
	f.nacks = append(f.nacks, decisions...)
	f.mu.Unlock()
	return f.MemoryFrontier.NackBatch(ctx, decisions)
}

func (f *softBlockSpyFrontier) CooldownBucket(ctx context.Context, bucketKey string, until time.Time) error {
	f.mu.Lock()
	f.cooldowns = append(f.cooldowns, bucketKey)
	f.mu.Unlock()
	return f.MemoryFrontier.CooldownBucket(ctx, bucketKey, until)
}

func TestEngineSoftBlockDeferSynctest(t *testing.T) {
	t.Run("DirectEgressPreservesFailureBudgetCoolsBucketAndPenalizesEgressAndSession", func(t *testing.T) {
		for _, via := range []string{"validator", "classifier"} {
			t.Run(via, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					policy := anansi.NewPolicyRegistry().
						DomainRule("waf.example.com", anansi.RateRule{
							Rate:  10,
							Burst: 5,
							Adaptive: anansi.AdaptiveConfig{
								Enabled:      true,
								MinRate:      1,
								MaxRate:      20,
								Beta:         0.5,
								AdditiveStep: 1,
							},
						})
					memRL := anansi.NewMemoryRateLimiter(anansi.WithLimiterMaxInlineWait(5 * time.Second))
					defer memRL.Close()
					rl := &tracingRateLimiter{MemoryRateLimiter: memRL, trace: &orderedTrace{}}

					var evicted []string
					var evictMu sync.Mutex
					sp := anansi.NewSessionPool(anansi.WithSessionEvictors(sessionEvictorFunc(func(id string) {
						evictMu.Lock()
						evicted = append(evicted, id)
						evictMu.Unlock()
					})))
					defer sp.Close()

					frontier := &softBlockSpyFrontier{MemoryFrontier: anansi.NewMemoryFrontier()}
					defer frontier.Close()

					var attempts atomic.Int32
					var handled atomic.Int32
					dl := &stubDownloader{fn: func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
						if attempts.Add(1) == 1 {
							return &anansi.Response{
								Request:    att.Request,
								StatusCode: http.StatusOK,
								Body:       []byte("WAF_CHALLENGE"),
							}, nil
						}
						return &anansi.Response{
							Request:    att.Request,
							StatusCode: http.StatusOK,
							Body:       []byte("OK"),
						}, nil
					}}

					makeSB := func() error {
						return anansi.SoftBlock(
							"waf defer",
							anansi.WithSoftBlockStatus(http.StatusOK),
							anansi.WithSoftBlockCooldown(2*time.Second),
							anansi.WithSoftBlockDefer(true),
						)
					}

					var opts []anansi.Option
					opts = append(opts,
						anansi.WithConcurrency(1),
						anansi.WithFrontier(frontier),
						anansi.WithDownloader(dl),
						anansi.WithPolicyProvider(policy),
						anansi.WithRateLimiter(rl),
						anansi.WithSessionPool(sp),
						anansi.WithDefaultMaxRetries(0), // 0 retry budget proves NackDefer is used!
						anansi.WithPollInterval(10*time.Millisecond),
					)

					var spider anansi.Spider
					if via == "classifier" {
						opts = append(opts, anansi.WithMiddleware(anansi.ResponseClassifierMiddleware(
							func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
								if string(resp.Body) == "WAF_CHALLENGE" {
									return makeSB()
								}
								return nil
							},
						)))
						spider = &funcSpider{
							name:  "sb-defer-classifier",
							seeds: []*anansi.Request{anansi.NewRequest("https://waf.example.com/a")},
							register: func(r *anansi.Router) {
								r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
									handled.Add(1)
									return nil
								})
							},
						}
					} else {
						spider = &softBlockValidatingSpider{
							name:  "sb-defer-validator",
							seeds: []*anansi.Request{anansi.NewRequest("https://waf.example.com/a")},
							validate: func(_ context.Context, resp *anansi.Response) error {
								if string(resp.Body) == "WAF_CHALLENGE" {
									return makeSB()
								}
								return nil
							},
							handle: func(context.Context, *anansi.Scope, *anansi.Response) error {
								handled.Add(1)
								return nil
							},
						}
					}

					eng := anansi.NewEngine(opts...)
					defer eng.Close()

					if err := eng.Run(context.Background(), spider); err != nil {
						t.Fatalf("Engine.Run failed: %v", err)
					}
					if attempts.Load() != 2 || handled.Load() != 1 {
						t.Fatalf("attempts=%d handled=%d, want 2/1", attempts.Load(), handled.Load())
					}

					frontier.mu.Lock()
					nacks := append([]anansi.NackDecision(nil), frontier.nacks...)
					cooldowns := append([]string(nil), frontier.cooldowns...)
					popFailures := append([]int(nil), frontier.popFailures...)
					frontier.mu.Unlock()

					if len(nacks) != 1 || nacks[0].Action != anansi.NackDefer || nacks[0].Delay != 2*time.Second {
						t.Fatalf("nacks = %+v, want single NackDefer(2s)", nacks)
					}
					for i, f := range popFailures {
						if f != 0 {
							t.Fatalf("pop[%d].Failures = %d, want 0 (Invariant 3)", i, f)
						}
					}
					if len(cooldowns) == 0 || cooldowns[0] != "waf.example.com" {
						t.Fatalf("cooldowns = %v, want waf.example.com", cooldowns)
					}

					if len(rl.feedbacks) != 2 || !rl.feedbacks[0].SoftBlock || rl.feedbacks[1].SoftBlock {
						t.Fatalf("rate feedbacks = %+v, want [SoftBlock=true, SoftBlock=false]", rl.feedbacks)
					}
					rate, ok := memRL.EffectiveRate(anansi.ScopeDomain, "waf.example.com")
					if !ok || rate != 6.0 {
						t.Fatalf("EffectiveRate = (%v, %v), want (6.0, true)", rate, ok)
					}

					evictMu.Lock()
					evictedCount := len(evicted)
					evictMu.Unlock()
					if evictedCount != 1 {
						t.Fatalf("evicted sessions = %d, want 1", evictedCount)
					}
				})
			})
		}
	})

	t.Run("ProxyEgressDefersImmediatelyToHealthyProxy", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			memProxy := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
				{ID: "p1", URL: "http://10.20.0.1:8080"},
				{ID: "p2", URL: "http://10.20.0.2:8080"},
			}, anansi.WithProxyDefaultCooldown(30*time.Second))
			defer memProxy.Close()
			proxySpy := &tracingProxyPool{MemoryProxyPool: memProxy, trace: &orderedTrace{}}

			frontier := &softBlockSpyFrontier{MemoryFrontier: anansi.NewMemoryFrontier()}
			defer frontier.Close()

			var attempts atomic.Int32
			var seenProxies []string
			var attemptTimes []time.Time
			dl := &stubDownloader{fn: func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
				attemptTimes = append(attemptTimes, time.Now())
				if att.Proxy != nil {
					seenProxies = append(seenProxies, att.Proxy.ID)
				}
				if attempts.Add(1) == 1 {
					return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("WAF")}, nil
				}
				return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("OK")}, nil
			}}

			spider := &softBlockValidatingSpider{
				name:  "sb-defer-proxy",
				seeds: []*anansi.Request{anansi.NewRequest("https://proxy-target.example.com/1")},
				validate: func(_ context.Context, resp *anansi.Response) error {
					if string(resp.Body) == "WAF" {
						return anansi.SoftBlock("waf", anansi.WithSoftBlockCooldown(10*time.Second), anansi.WithSoftBlockDefer(true))
					}
					return nil
				},
				handle: func(context.Context, *anansi.Scope, *anansi.Response) error { return nil },
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithProxyPool(proxySpy),
				anansi.WithDefaultMaxRetries(0),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			if len(seenProxies) != 2 || seenProxies[0] == seenProxies[1] {
				t.Fatalf("expected immediate failover to healthy proxy, got %v", seenProxies)
			}
			if attemptTimes[1].Sub(attemptTimes[0]) >= time.Second {
				t.Fatalf("expected immediate proxy deferral (delay=0), got gap %v", attemptTimes[1].Sub(attemptTimes[0]))
			}
			frontier.mu.Lock()
			defer frontier.mu.Unlock()
			if len(frontier.nacks) != 1 || frontier.nacks[0].Action != anansi.NackDefer || frontier.nacks[0].Delay != 0 {
				t.Fatalf("expected NackDefer(0), got %+v", frontier.nacks)
			}
			if len(frontier.cooldowns) != 0 {
				t.Fatalf("expected no bucket cooldown on proxy egress, got %v", frontier.cooldowns)
			}
		})
	})

	t.Run("MaxThrottleDefersExhaustedDeadLettersCleanly", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			dlq := anansi.NewMemoryDeadLetterSink(16)
			defer dlq.Close()

			var attempts atomic.Int32
			dl := &stubDownloader{fn: func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
				attempts.Add(1)
				return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("WAF")}, nil
			}}

			spider := &funcSpider{
				name:  "sb-defer-cap",
				seeds: []*anansi.Request{anansi.NewRequest("https://cap.example.com/1")},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithDownloader(dl),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithMaxThrottleDefers(2),
				anansi.WithMiddleware(anansi.ResponseClassifierMiddleware(
					func(_ context.Context, _ *anansi.Request, _ *anansi.Response) error {
						return anansi.SoftBlock("still blocked", anansi.WithSoftBlockCooldown(50*time.Millisecond), anansi.WithSoftBlockDefer(true))
					},
				)),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			// 2 defers allowed + 3rd hit exceeds MaxThrottleDefers(2) -> dead-letter.
			if attempts.Load() != 3 {
				t.Fatalf("attempts = %d, want 3", attempts.Load())
			}
			recs, err := dlq.ReadBatch(context.Background(), 10)
			if err != nil {
				t.Fatalf("dlq.ReadBatch: %v", err)
			}
			if len(recs) != 1 {
				t.Fatalf("dead letters = %d, want 1", len(recs))
			}
			if !strings.Contains(recs[0].Reason, "soft block deferrals exhausted") {
				t.Fatalf("unexpected dead-letter reason: %q", recs[0].Reason)
			}
		})
	})

	t.Run("DefaultDeferFalseStillConsumesRetryBudget", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := &softBlockSpyFrontier{MemoryFrontier: anansi.NewMemoryFrontier()}
			defer frontier.Close()
			dlq := anansi.NewMemoryDeadLetterSink(16)
			defer dlq.Close()

			var attempts atomic.Int32
			dl := &stubDownloader{fn: func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
				attempts.Add(1)
				return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("WAF")}, nil
			}}

			spider := &softBlockValidatingSpider{
				name:  "sb-default-retry",
				seeds: []*anansi.Request{anansi.NewRequest("https://retry.example.com/1")},
				validate: func(_ context.Context, _ *anansi.Response) error {
					return anansi.SoftBlock("waf", anansi.WithSoftBlockCooldown(10*time.Millisecond))
				},
				handle: func(context.Context, *anansi.Scope, *anansi.Response) error { return nil },
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithDefaultMaxRetries(1),
				anansi.WithMaxThrottleDefers(10),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			// Initial attempt + 1 retry = 2 attempts, then dead-letter.
			if attempts.Load() != 2 || dlq.Len() != 1 {
				t.Fatalf("attempts=%d dlq=%d, want 2/1", attempts.Load(), dlq.Len())
			}
			frontier.mu.Lock()
			defer frontier.mu.Unlock()
			if len(frontier.nacks) < 2 || frontier.nacks[0].Action != anansi.NackRetry || frontier.nacks[1].Action != anansi.NackDeadLetter {
				t.Fatalf("expected NackRetry then NackDeadLetter, got %+v", frontier.nacks)
			}
			if len(frontier.popFailures) != 2 || frontier.popFailures[0] != 0 || frontier.popFailures[1] != 1 {
				t.Fatalf("expected popFailures=[0, 1], got %v", frontier.popFailures)
			}
		})
	})

	t.Run("ZeroCooldownSoftBlockDeferCoolsProxyAccountAndRateLimiterBeforeDeferral", func(t *testing.T) {
		for _, via := range []string{"validator", "classifier"} {
			t.Run(via, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					const throttleCD = 2 * time.Second

					policy := anansi.NewPolicyRegistry().
						EgressIPRule(anansi.RateRule{
							Rate:  10,
							Burst: 5,
							Adaptive: anansi.AdaptiveConfig{
								Enabled:      true,
								MinRate:      1,
								MaxRate:      20,
								Beta:         0.5,
								AdditiveStep: 1,
							},
						})
					memRL := anansi.NewMemoryRateLimiter(anansi.WithLimiterMaxInlineWait(5 * time.Second))
					defer memRL.Close()
					rl := &tracingRateLimiter{MemoryRateLimiter: memRL, trace: &orderedTrace{}}

					// Intentionally omit WithProxyDefaultCooldown (default=0) and raise
					// MaxFailedTimes so proxy rotation MUST come from effective cooldown!
					memProxy := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
						{ID: "p1", URL: "http://10.30.0.1:8080"},
						{ID: "p2", URL: "http://10.30.0.2:8080"},
					}, anansi.WithMaxFailedTimes(10))
					defer memProxy.Close()
					proxySpy := &tracingProxyPool{MemoryProxyPool: memProxy, trace: &orderedTrace{}}

					memAcct := anansi.NewMemoryAccountPool([]anansi.Account{
						{ID: "acct-1", Headers: http.Header{"X-Acct": []string{"acct-1"}}},
						{ID: "acct-2", Headers: http.Header{"X-Acct": []string{"acct-2"}}},
					})
					defer memAcct.Close()
					acctSpy := &tracingAccountPool{AccountPool: memAcct}

					frontier := &softBlockSpyFrontier{MemoryFrontier: anansi.NewMemoryFrontier()}
					defer frontier.Close()

					var attempts atomic.Int32
					var handled atomic.Int32
					var seenProxies []string
					var seenAccts []string
					var attemptTimes []time.Time
					var eligibleOnSecond []anansi.ProxyEndpoint
					var acctAcquireErrOnSecond error

					dl := &stubDownloader{fn: func(ctx context.Context, att *anansi.Attempt) (*anansi.Response, error) {
						attemptTimes = append(attemptTimes, time.Now())
						if att.Proxy != nil {
							seenProxies = append(seenProxies, att.Proxy.ID)
						}
						seenAccts = append(seenAccts, att.Request.Headers.Get("X-Acct"))
						if attempts.Add(1) == 1 {
							return &anansi.Response{
								Request:    att.Request,
								StatusCode: http.StatusOK,
								Body:       []byte("WAF"),
							}, nil
						}
						// On attempt 2, the burned proxy must be actively cooled down in
						// MemoryProxyPool (only the healthy sibling remains eligible) and
						// the burned account must be cooled down in MemoryAccountPool.
						eligibleOnSecond, _ = memProxy.SampleCandidates(ctx, "zero-cd.example.com", 10)
						_, acctAcquireErrOnSecond = memAcct.Acquire(ctx, "zero-cd.example.com")
						return &anansi.Response{
							Request:    att.Request,
							StatusCode: http.StatusOK,
							Body:       []byte("OK"),
						}, nil
					}}

					makeZeroCooldownSB := func() error {
						return anansi.SoftBlock("waf", anansi.WithSoftBlockDefer(true))
					}

					opts := []anansi.Option{
						anansi.WithConcurrency(1),
						anansi.WithFrontier(frontier),
						anansi.WithDownloader(dl),
						anansi.WithPolicyProvider(policy),
						anansi.WithRateLimiter(rl),
						anansi.WithProxyPool(proxySpy),
						anansi.WithAccountPool(acctSpy),
						anansi.WithThrottleCooldown(throttleCD),
						anansi.WithDefaultMaxRetries(0),
						anansi.WithPollInterval(5 * time.Millisecond),
					}

					var spider anansi.Spider
					if via == "classifier" {
						opts = append(opts, anansi.WithMiddleware(anansi.ResponseClassifierMiddleware(
							func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
								if string(resp.Body) == "WAF" {
									return makeZeroCooldownSB()
								}
								return nil
							},
						)))
						spider = &funcSpider{
							name:  "sb-zero-cd-classifier",
							seeds: []*anansi.Request{anansi.NewRequest("https://zero-cd.example.com/1")},
							register: func(r *anansi.Router) {
								r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
									handled.Add(1)
									return nil
								})
							},
						}
					} else {
						spider = &softBlockValidatingSpider{
							name:  "sb-zero-cd-validator",
							seeds: []*anansi.Request{anansi.NewRequest("https://zero-cd.example.com/1")},
							validate: func(_ context.Context, resp *anansi.Response) error {
								if string(resp.Body) == "WAF" {
									return makeZeroCooldownSB()
								}
								return nil
							},
							handle: func(context.Context, *anansi.Scope, *anansi.Response) error {
								handled.Add(1)
								return nil
							},
						}
					}

					eng := anansi.NewEngine(opts...)
					defer eng.Close()

					if err := eng.Run(context.Background(), spider); err != nil {
						t.Fatalf("Engine.Run failed: %v", err)
					}

					if attempts.Load() != 2 || handled.Load() != 1 {
						t.Fatalf("attempts=%d handled=%d, want 2/1", attempts.Load(), handled.Load())
					}
					if len(seenProxies) != 2 || seenProxies[0] == "" || seenProxies[1] == "" || seenProxies[0] == seenProxies[1] {
						t.Fatalf("expected rotation away from burned proxy, got %v", seenProxies)
					}
					if len(eligibleOnSecond) != 1 || eligibleOnSecond[0].ID != seenProxies[1] {
						t.Fatalf("expected burned proxy %q cooled down in MemoryProxyPool on attempt 2, eligible=%+v", seenProxies[0], eligibleOnSecond)
					}
					if len(seenAccts) != 2 || seenAccts[0] == "" || seenAccts[1] == "" || seenAccts[0] == seenAccts[1] {
						t.Fatalf("expected rotation away from burned account, got %v", seenAccts)
					}
					var satErr *anansi.EgressSaturatedError
					if !errors.As(acctAcquireErrOnSecond, &satErr) || satErr.RetryAfter <= 0 {
						t.Fatalf("expected burned account %q cooled down in MemoryAccountPool during attempt 2, got acquire err=%v", seenAccts[0], acctAcquireErrOnSecond)
					}
					if attemptTimes[1].Sub(attemptTimes[0]) >= time.Second {
						t.Fatalf("expected immediate 0-delay proxy deferral, got gap %v", attemptTimes[1].Sub(attemptTimes[0]))
					}

					proxySpy.mu.Lock()
					pOutcomes := append([]anansi.ProxyOutcome(nil), proxySpy.outcomes...)
					proxySpy.mu.Unlock()
					if len(pOutcomes) != 2 || pOutcomes[0].Success || pOutcomes[0].Cooldown != throttleCD || !pOutcomes[1].Success {
						t.Fatalf("proxy outcomes = %+v, want attempt1 Cooldown=%v", pOutcomes, throttleCD)
					}

					acctSpy.mu.Lock()
					aOutcomes := append([]anansi.AccountOutcome(nil), acctSpy.outcomes...)
					acctSpy.mu.Unlock()
					if len(aOutcomes) != 2 || aOutcomes[0].Success || aOutcomes[0].Cooldown != throttleCD || !aOutcomes[1].Success {
						t.Fatalf("account outcomes = %+v, want attempt1 Cooldown=%v", aOutcomes, throttleCD)
					}

					rl.mu.Lock()
					fbs := append([]anansi.RateFeedback(nil), rl.feedbacks...)
					rl.mu.Unlock()
					if len(fbs) != 2 || !fbs[0].SoftBlock || fbs[0].RetryAfter != throttleCD || fbs[1].SoftBlock {
						t.Fatalf("rate feedbacks = %+v, want attempt1 RetryAfter=%v", fbs, throttleCD)
					}

					frontier.mu.Lock()
					nacks := append([]anansi.NackDecision(nil), frontier.nacks...)
					frontier.mu.Unlock()
					if len(nacks) != 1 || nacks[0].Action != anansi.NackDefer || nacks[0].Delay != 0 {
						t.Fatalf("nacks = %+v, want single NackDefer(0)", nacks)
					}
				})
			})
		}
	})

	t.Run("FatalDropAndLeaseLostPreemptSoftBlockDefer", func(t *testing.T) {
		for _, via := range []string{"validator", "classifier"} {
			t.Run(via, func(t *testing.T) {
				t.Run("FatalDeadLettersImmediately", func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						frontier := &softBlockSpyFrontier{MemoryFrontier: anansi.NewMemoryFrontier()}
						defer frontier.Close()
						dlq := anansi.NewMemoryDeadLetterSink(16)
						defer dlq.Close()

						var attempts atomic.Int32
						dl := &stubDownloader{fn: func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
							attempts.Add(1)
							return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("WAF")}, nil
						}}

						fatalSB := anansi.Fatal(anansi.SoftBlock("waf", anansi.WithSoftBlockDefer(true)))
						opts := []anansi.Option{
							anansi.WithConcurrency(1),
							anansi.WithFrontier(frontier),
							anansi.WithDownloader(dl),
							anansi.WithDeadLetterSink(dlq),
							anansi.WithDefaultMaxRetries(3),
							anansi.WithMaxThrottleDefers(5),
							anansi.WithPollInterval(5 * time.Millisecond),
						}
						var spider anansi.Spider
						if via == "classifier" {
							opts = append(opts, anansi.WithMiddleware(anansi.ResponseClassifierMiddleware(
								func(_ context.Context, _ *anansi.Request, _ *anansi.Response) error { return fatalSB },
							)))
							spider = &funcSpider{
								name:  "sb-fatal-classifier",
								seeds: []*anansi.Request{anansi.NewRequest("https://fatal.example.com/1")},
								register: func(r *anansi.Router) {
									r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
								},
							}
						} else {
							spider = &softBlockValidatingSpider{
								name:     "sb-fatal-validator",
								seeds:    []*anansi.Request{anansi.NewRequest("https://fatal.example.com/1")},
								validate: func(context.Context, *anansi.Response) error { return fatalSB },
								handle:   func(context.Context, *anansi.Scope, *anansi.Response) error { return nil },
							}
						}

						eng := anansi.NewEngine(opts...)
						defer eng.Close()
						if err := eng.Run(context.Background(), spider); err != nil {
							t.Fatalf("Engine.Run failed: %v", err)
						}

						if attempts.Load() != 1 {
							t.Fatalf("attempts = %d, want 1 (must not defer MaxThrottleDefers times)", attempts.Load())
						}
						if dlq.Len() != 1 {
							t.Fatalf("dlq.Len() = %d, want 1", dlq.Len())
						}
						frontier.mu.Lock()
						nacks := append([]anansi.NackDecision(nil), frontier.nacks...)
						frontier.mu.Unlock()
						if len(nacks) != 1 || nacks[0].Action != anansi.NackDeadLetter {
							t.Fatalf("nacks = %+v, want single NackDeadLetter", nacks)
						}
					})
				})

				t.Run("ErrDropAcksImmediately", func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						frontier := &softBlockSpyFrontier{MemoryFrontier: anansi.NewMemoryFrontier()}
						defer frontier.Close()
						dlq := anansi.NewMemoryDeadLetterSink(16)
						defer dlq.Close()

						var attempts atomic.Int32
						dl := &stubDownloader{fn: func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
							attempts.Add(1)
							return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("WAF")}, nil
						}}

						dropSB := errors.Join(anansi.ErrDrop, anansi.SoftBlock("waf", anansi.WithSoftBlockDefer(true)))
						opts := []anansi.Option{
							anansi.WithConcurrency(1),
							anansi.WithFrontier(frontier),
							anansi.WithDownloader(dl),
							anansi.WithDeadLetterSink(dlq),
							anansi.WithDefaultMaxRetries(3),
							anansi.WithMaxThrottleDefers(5),
							anansi.WithPollInterval(5 * time.Millisecond),
						}
						var spider anansi.Spider
						if via == "classifier" {
							opts = append(opts, anansi.WithMiddleware(anansi.ResponseClassifierMiddleware(
								func(_ context.Context, _ *anansi.Request, _ *anansi.Response) error { return dropSB },
							)))
							spider = &funcSpider{
								name:  "sb-drop-classifier",
								seeds: []*anansi.Request{anansi.NewRequest("https://drop.example.com/1")},
								register: func(r *anansi.Router) {
									r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
								},
							}
						} else {
							spider = &softBlockValidatingSpider{
								name:     "sb-drop-validator",
								seeds:    []*anansi.Request{anansi.NewRequest("https://drop.example.com/1")},
								validate: func(context.Context, *anansi.Response) error { return dropSB },
								handle:   func(context.Context, *anansi.Scope, *anansi.Response) error { return nil },
							}
						}

						eng := anansi.NewEngine(opts...)
						defer eng.Close()
						if err := eng.Run(context.Background(), spider); err != nil {
							t.Fatalf("Engine.Run failed: %v", err)
						}

						if attempts.Load() != 1 {
							t.Fatalf("attempts = %d, want 1 (ErrDrop must ack immediately, not defer)", attempts.Load())
						}
						if dlq.Len() != 0 {
							t.Fatalf("dlq.Len() = %d, want 0", dlq.Len())
						}
						frontier.mu.Lock()
						nacks := append([]anansi.NackDecision(nil), frontier.nacks...)
						frontier.mu.Unlock()
						if len(nacks) != 0 {
							t.Fatalf("nacks = %+v, want 0 (acked cleanly on ErrDrop)", nacks)
						}
					})
				})

				t.Run("ErrLeaseLostDoesNotDefer", func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						frontier := &softBlockSpyFrontier{MemoryFrontier: anansi.NewMemoryFrontier()}
						defer frontier.Close()
						dlq := anansi.NewMemoryDeadLetterSink(16)
						defer dlq.Close()

						var attempts atomic.Int32
						var handled atomic.Int32
						dl := &stubDownloader{fn: func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
							if attempts.Add(1) == 1 {
								return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("LOST")}, nil
							}
							return &anansi.Response{Request: att.Request, StatusCode: http.StatusOK, Body: []byte("OK")}, nil
						}}

						lostSB := errors.Join(anansi.ErrLeaseLost, anansi.SoftBlock("waf", anansi.WithSoftBlockDefer(true)))
						opts := []anansi.Option{
							anansi.WithConcurrency(1),
							anansi.WithFrontier(frontier),
							anansi.WithDownloader(dl),
							anansi.WithDeadLetterSink(dlq),
							anansi.WithLeaseTTL(50 * time.Millisecond),
							anansi.WithMaxThrottleDefers(5),
							anansi.WithPollInterval(5 * time.Millisecond),
						}
						var spider anansi.Spider
						if via == "classifier" {
							opts = append(opts, anansi.WithMiddleware(anansi.ResponseClassifierMiddleware(
								func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
									if string(resp.Body) == "LOST" {
										return lostSB
									}
									return nil
								},
							)))
							spider = &funcSpider{
								name:  "sb-lost-classifier",
								seeds: []*anansi.Request{anansi.NewRequest("https://lost.example.com/1")},
								register: func(r *anansi.Router) {
									r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
										handled.Add(1)
										return nil
									})
								},
							}
						} else {
							spider = &softBlockValidatingSpider{
								name:  "sb-lost-validator",
								seeds: []*anansi.Request{anansi.NewRequest("https://lost.example.com/1")},
								validate: func(_ context.Context, resp *anansi.Response) error {
									if string(resp.Body) == "LOST" {
										return lostSB
									}
									return nil
								},
								handle: func(context.Context, *anansi.Scope, *anansi.Response) error {
									handled.Add(1)
									return nil
								},
							}
						}

						eng := anansi.NewEngine(opts...)
						defer eng.Close()
						if err := eng.Run(context.Background(), spider); err != nil {
							t.Fatalf("Engine.Run failed: %v", err)
						}

						if attempts.Load() != 2 || handled.Load() != 1 {
							t.Fatalf("attempts=%d handled=%d, want 2/1", attempts.Load(), handled.Load())
						}
						if dlq.Len() != 0 {
							t.Fatalf("dlq.Len() = %d, want 0", dlq.Len())
						}
						frontier.mu.Lock()
						nacks := append([]anansi.NackDecision(nil), frontier.nacks...)
						frontier.mu.Unlock()
						if len(nacks) != 0 {
							t.Fatalf("nacks = %+v, want 0 (ErrLeaseLost must not invoke NackDefer)", nacks)
						}
					})
				})
			})
		}
	})
}

func TestWhiteBoxTestProbesHiddenFromProductionExport(t *testing.T) {
	probes := map[string]string{
		"http_downloader_jar.go":       "CookieJarCount",
		"http_downloader_transport.go": "ProxyTransportCount",
		"memory_ratelimit_observe.go":  "KeyCount",
		"identity_picker.go":           "SessionCount",
	}
	fset := token.NewFileSet()
	for file, forbidden := range probes {
		parsed, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if ok && fn.Name != nil && fn.Name.Name == forbidden {
				t.Fatalf("production file %s must NOT export test probe %s (keep it in export_test.go)", file, forbidden)
			}
		}
	}
}
