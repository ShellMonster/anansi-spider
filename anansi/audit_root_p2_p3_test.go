package anansi_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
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

// --- P2-1: Response.JSON[T]() bounded on BodyStream ---

func TestP2_1_ResponseJSONBoundedOnBodyStream(t *testing.T) {
	bigJSON := `{"data":"` + strings.Repeat("a", 4096) + `"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		gz := gzip.NewWriter(w)
		_, _ = io.WriteString(gz, bigJSON)
		_ = gz.Close()
	}))
	defer srv.Close()

	dl := anansi.NewHTTPDownloader(anansi.WithMaxBodyBytes(128))
	defer dl.Close()

	resp, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL, anansi.WithBodyMode(anansi.BodyStream), anansi.WithHeader("Accept-Encoding", "gzip")),
	})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	defer resp.Close()

	_, err = resp.JSON[map[string]any]()
	if !errors.Is(err, anansi.ErrBodyTooLarge) {
		t.Fatalf("expected ErrBodyTooLarge on oversized BodyStream JSON, got %v", err)
	}
}

// --- P2-2: MemoryResponseCacheMiddleware bounded LRU, safe methods/statuses, auth isolation ---

func TestP2_2_MemoryResponseCacheMiddlewareHardening(t *testing.T) {
	var calls atomic.Int32
	base := func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
		n := calls.Add(1)
		status := http.StatusOK
		if strings.Contains(a.Request.URL, "/429") {
			status = http.StatusTooManyRequests
		} else if strings.Contains(a.Request.URL, "/500") {
			status = http.StatusInternalServerError
		}
		hdr := http.Header{}
		if strings.Contains(a.Request.URL, "/set-cookie") {
			hdr.Set("Set-Cookie", "sid=secret")
		}
		return &anansi.Response{
			Request:    a.Request,
			StatusCode: status,
			Headers:    hdr,
			Body:       []byte(fmt.Sprintf("call-%d", n)),
		}, nil
	}

	mw := anansi.Chain(base, anansi.MemoryResponseCacheMiddleware(time.Minute, anansi.WithResponseCacheMaxEntries(3)))

	// 1. POST, 429, 500, Set-Cookie, Authorization, Cookie, AccountID must NOT be cached by default.
	nonCacheable := []*anansi.Request{
		anansi.NewRequest("https://example.com/post", anansi.WithMethod(http.MethodPost)),
		anansi.NewRequest("https://example.com/429"),
		anansi.NewRequest("https://example.com/500"),
		anansi.NewRequest("https://example.com/set-cookie"),
		anansi.NewRequest("https://example.com/auth", anansi.WithHeader("Authorization", "Bearer tok")),
		anansi.NewRequest("https://example.com/cookie", anansi.WithHeader("Cookie", "sid=1")),
	}
	acctReq := anansi.NewRequest("https://example.com/acct")
	_ = acctReq.SetMeta(anansi.AccountIDMetaKey, "acct-A")
	nonCacheable = append(nonCacheable, acctReq)

	for _, r := range nonCacheable {
		r1, _ := mw(context.Background(), &anansi.Attempt{Request: r.CloneForAttempt()})
		r2, _ := mw(context.Background(), &anansi.Attempt{Request: r.CloneForAttempt()})
		if r1.FromCache || r2.FromCache {
			t.Fatalf("request %s %s must not be cached by default", r.Method, r.URL)
		}
	}

	// 2. Bounded LRU eviction (maxEntries = 3): insert 1, 2, 3, touch 1, insert 4 -> 2 must be evicted.
	for _, u := range []string{"https://example.com/lru/1", "https://example.com/lru/2", "https://example.com/lru/3"} {
		_, _ = mw(context.Background(), &anansi.Attempt{Request: anansi.NewRequest(u)})
	}
	// Touch /1 so /2 becomes LRU.
	hit1, _ := mw(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://example.com/lru/1")})
	if !hit1.FromCache {
		t.Fatal("expected /lru/1 cache hit")
	}
	// Insert /4 -> evicts /2.
	_, _ = mw(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://example.com/lru/4")})

	miss2, _ := mw(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://example.com/lru/2")})
	if miss2.FromCache {
		t.Fatal("expected /lru/2 to be evicted by LRU bound")
	}

	// 3. Opt-in authenticated caching isolates different accounts / Authorization headers.
	authMW := anansi.Chain(base, anansi.MemoryResponseCacheMiddleware(time.Minute, anansi.WithResponseCacheAuthenticated(true)))
	reqA := anansi.NewRequest("https://example.com/me", anansi.WithHeader("Authorization", "Bearer A"))
	reqB := anansi.NewRequest("https://example.com/me", anansi.WithHeader("Authorization", "Bearer B"))
	respA1, _ := authMW(context.Background(), &anansi.Attempt{Request: reqA})
	respB1, _ := authMW(context.Background(), &anansi.Attempt{Request: reqB})
	if respB1.FromCache || respA1.Text() == respB1.Text() {
		t.Fatalf("cross-account cache poisoning detected: A=%q B=%q (fromCache=%v)", respA1.Text(), respB1.Text(), respB1.FromCache)
	}
	respA2, _ := authMW(context.Background(), &anansi.Attempt{Request: reqA})
	if !respA2.FromCache || respA2.Text() != respA1.Text() {
		t.Fatalf("expected isolated cache hit for Account A")
	}
}

// --- P2-3: Client per-call CallProxy override does not require/poison ProxyPool ---

func TestP2_3_ClientCallProxyDoesNotRequireOrPoisonProxyPool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 1. Saturated/empty ProxyPool with RequireProxy=true must NOT block CallProxy override.
		emptyPool := anansi.NewMemoryProxyPool(nil)
		defer emptyPool.Close()

		policy := anansi.NewPolicyRegistry().
			EgressIPRule(anansi.RateRule{Rate: 100, MaxConcurrency: 5})
		limiter := anansi.NewMemoryRateLimiter()
		defer limiter.Close()
		planner := anansi.NewEgressPlanner(policy, limiter, anansi.WithPlannerProxyPool(emptyPool), anansi.WithRequireProxy(true))

		var usedProxyURL string
		dl := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			if a.Proxy != nil {
				usedProxyURL = a.Proxy.URL
			}
			return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK}, nil
		}}

		client, err := anansi.NewClient(anansi.WithClientDownloader(dl), anansi.WithClientEgressPlanner(planner))
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		resp, err := client.Get(context.Background(), "https://example.com/ok", anansi.CallProxy("http://override:9999"))
		if err != nil {
			t.Fatalf("CallProxy failed when ProxyPool empty: %v", err)
		}
		_ = resp.Close()
		if usedProxyURL != "http://override:9999" {
			t.Fatalf("usedProxyURL = %q, want http://override:9999", usedProxyURL)
		}

		// 2. 429 Retry-After on CallProxy must NOT poison pool-proxy-1's RateLimiter constraints!
		poolWithProxy := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
			{ID: "pool-proxy-1", URL: "http://pool-1:8080"},
		})
		defer poolWithProxy.Close()
		limiter2 := anansi.NewMemoryRateLimiter()
		defer limiter2.Close()
		planner2 := anansi.NewEgressPlanner(policy, limiter2, anansi.WithPlannerProxyPool(poolWithProxy))

		dl429 := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			if a.Proxy != nil && a.Proxy.URL == "http://override:9999" {
				return &anansi.Response{
					Request:    a.Request,
					StatusCode: http.StatusTooManyRequests,
					Headers:    http.Header{"Retry-After": []string{"60"}},
				}, nil
			}
			return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK}, nil
		}}
		client2, err := anansi.NewClient(
			anansi.WithClientDownloader(dl429),
			anansi.WithClientEgressPlanner(planner2),
			anansi.WithClientMaxRetries(0),
		)
		if err != nil {
			t.Fatalf("NewClient 2: %v", err)
		}
		defer client2.Close()

		resp429, err := client2.Get(context.Background(), "https://example.com/limit", anansi.CallProxy("http://override:9999"))
		if err != nil || resp429.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("expected 429 on override proxy, got resp=%+v err=%v", resp429, err)
		}

		// Planning for pool-proxy-1 immediately must still be Allowed with 0 wait!
		plan, err := planner2.Plan(context.Background(), anansi.NewRequest("https://example.com/next"))
		if err != nil || !plan.Decision.Allowed || plan.Decision.Wait != 0 {
			t.Fatalf("CallProxy 429 poisoned pool-proxy-1: plan=%+v err=%v", plan, err)
		}
	})
}

// --- P2-4: NaN/Inf & numeric overflow hardening ---

func TestP2_4_NaNInfAndOverflowHardening(t *testing.T) {
	t.Run("MaxBodyBytesMaxInt64DoesNotTruncateToZero", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			_, _ = w.Write([]byte("echo:" + string(body)))
		}))
		defer srv.Close()

		dl := anansi.NewHTTPDownloader(anansi.WithMaxBodyBytes(math.MaxInt64))
		defer dl.Close()

		resp, err := dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL, anansi.WithMethod(http.MethodPost), anansi.WithBody([]byte("hello"))),
		})
		if err != nil {
			t.Fatalf("Download with MaxInt64 MaxBodyBytes failed: %v", err)
		}
		if resp.Text() != "echo:hello" {
			t.Fatalf("body = %q, want echo:hello (overflow truncated body!)", resp.Text())
		}

		client, err := anansi.NewClient(
			anansi.WithClientDownloader(dl),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()
		httpResp, err := client.HTTPClient().Post(srv.URL, "text/plain", bytes.NewBufferString("rt-hello"))
		if err != nil {
			t.Fatalf("RoundTripper Post failed: %v", err)
		}
		defer httpResp.Body.Close()
		got, _ := io.ReadAll(httpResp.Body)
		if string(got) != "echo:rt-hello" {
			t.Fatalf("RoundTripper body = %q, want echo:rt-hello", string(got))
		}
	})

	t.Run("LargeRetryBackoffSaturatesInsteadOfOverflowingNegative", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var attempts atomic.Int32
			dl := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
				if attempts.Add(1) == 1 {
					return nil, errors.New("transient")
				}
				return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK}, nil
			}}
			client, err := anansi.NewClient(
				anansi.WithClientDownloader(dl),
				anansi.WithClientMaxRetries(2),
				anansi.WithClientRetryBackoff(time.Duration(math.MaxInt64/2)),
			)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer client.Close()

			start := time.Now()
			resp, err := client.Get(context.Background(), "https://example.com/overflow")
			if err != nil {
				t.Fatalf("client.Get failed: %v", err)
			}
			_ = resp.Close()
			if elapsed := time.Since(start); elapsed < 25*time.Second || elapsed > 35*time.Second {
				t.Fatalf("expected saturated ~30s retry backoff, got %v", elapsed)
			}
		})
	})

	t.Run("MemoryBloomFilterRejectsNaNAndCapsShards", func(t *testing.T) {
		if _, err := anansi.NewMemoryBloomFilter(100, math.NaN()); err == nil {
			t.Fatal("expected error for NaN fpRate")
		}
		if _, err := anansi.NewMemoryBloomFilter(100, math.Inf(1)); err == nil {
			t.Fatal("expected error for +Inf fpRate")
		}
		bf, err := anansi.NewMemoryBloomFilter(100, 0.01, anansi.WithBloomShards(math.MaxInt))
		if err != nil {
			t.Fatalf("WithBloomShards(MaxInt) failed: %v", err)
		}
		defer bf.Close()
	})

	t.Run("MemoryRateLimiterHandlesNaNInfAndTinyRates", func(t *testing.T) {
		rl := anansi.NewMemoryRateLimiter()
		defer rl.Close()

		for _, rate := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), 1e-12} {
			dec, err := rl.ReservePacing(context.Background(), []anansi.RateConstraint{{
				Scope: anansi.ScopeDomain,
				Key:   fmt.Sprintf("host-%v", rate),
				Rule:  anansi.RateRule{Rate: rate, Burst: 1000000},
			}})
			if err != nil {
				t.Fatalf("ReservePacing(rate=%v) error: %v", rate, err)
			}
			if dec.Wait < 0 {
				t.Fatalf("ReservePacing(rate=%v) returned negative Wait: %v", rate, dec.Wait)
			}
		}
	})
}

// --- P2-6: MemoryFrontier reclaims expired leases on ExtendBatch/AckBatch/NackBatch/Stats ---

func TestP2_6_MemoryFrontierReclaimsExpiredLeasesOutsidePopBatch(t *testing.T) {
	var nowMu sync.Mutex
	curNow := time.Now()
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return curNow
	}

	f := anansi.NewMemoryFrontier(anansi.WithFrontierClock(clock))
	defer f.Close()

	ctx := context.Background()
	if err := f.PushBatch(ctx, []*anansi.Request{anansi.NewRequest("https://example.com/exp")}); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}
	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 50 * time.Millisecond, Now: clock()})
	if err != nil || len(leases) != 1 {
		t.Fatalf("PopBatch = (%d, %v)", len(leases), err)
	}

	// Advance clock well past LeaseTTL without calling PopBatch.
	nowMu.Lock()
	curNow = curNow.Add(5 * time.Second)
	nowMu.Unlock()

	stats, err := f.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.InFlight != 0 || stats.Ready != 1 {
		t.Fatalf("Stats after lease expiry = %+v, want InFlight=0 Ready=1", stats)
	}
	if err := f.ExtendBatch(ctx, leases, time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("ExtendBatch on expired lease = %v, want ErrLeaseLost", err)
	}
	if err := f.AckBatch(ctx, leases); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("AckBatch on expired lease = %v, want ErrLeaseLost", err)
	}
	if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: leases[0], Action: anansi.NackDeadLetter}}); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("NackBatch on expired lease = %v, want ErrLeaseLost", err)
	}
}

// --- P3-1: Engine.Stop() called concurrently during LifecycleHooks.OnStart ---

type onStartStopSpider struct {
	funcSpider
	onStartStarted chan struct{}
	releaseOnStart chan struct{}
	onStartCtxErr  atomic.Pointer[error]
	seedCalled     atomic.Bool
}

func (s *onStartStopSpider) OnStart(ctx context.Context) error {
	close(s.onStartStarted)
	<-s.releaseOnStart
	err := ctx.Err()
	s.onStartCtxErr.Store(&err)
	return nil
}

func (s *onStartStopSpider) OnEnd(_ context.Context) error { return nil }

func TestP3_1_EngineStopDuringOnStartIsNotLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var dlCalls atomic.Int32
		dl := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			dlCalls.Add(1)
			return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK}, nil
		}}

		sp := &onStartStopSpider{
			funcSpider: funcSpider{
				name:  "p3-1",
				seeds: []*anansi.Request{anansi.NewRequest("https://example.com/never")},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
				},
			},
			onStartStarted: make(chan struct{}),
			releaseOnStart: make(chan struct{}),
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(dl),
			anansi.WithPollInterval(10*time.Millisecond),
		)

		runDone := make(chan error, 1)
		go func() { runDone <- eng.Run(context.Background(), sp) }()

		<-sp.onStartStarted
		eng.Stop()
		close(sp.releaseOnStart)

		if err := <-runDone; err != nil {
			t.Fatalf("Engine.Run returned error on Stop() during OnStart: %v", err)
		}
		if p := sp.onStartCtxErr.Load(); p == nil || !errors.Is(*p, context.Canceled) {
			t.Fatalf("expected OnStart ctx canceled by concurrent Stop(), got %v", p)
		}
		if dlCalls.Load() != 0 {
			t.Fatalf("expected 0 downloads after Stop() during OnStart, got %d", dlCalls.Load())
		}
	})
}

// --- P3-2: execSubFetch bounds cleanup context with deadline ---

type deadlineCheckingRateLimiter struct {
	releaseHasDeadline atomic.Bool
	observeHasDeadline atomic.Bool
}

func (r *deadlineCheckingRateLimiter) ReservePacing(_ context.Context, _ []anansi.RateConstraint) (anansi.PaceDecision, error) {
	return anansi.PaceDecision{Allowed: true}, nil
}

func (r *deadlineCheckingRateLimiter) AcquireSlot(_ context.Context, _ []anansi.RateConstraint, _ time.Duration) (func(context.Context) error, error) {
	return func(relCtx context.Context) error {
		_, has := relCtx.Deadline()
		r.releaseHasDeadline.Store(has)
		return nil
	}, nil
}

func (r *deadlineCheckingRateLimiter) Observe(obsCtx context.Context, _ anansi.RateFeedback) error {
	_, has := obsCtx.Deadline()
	r.observeHasDeadline.Store(has)
	return nil
}

func (r *deadlineCheckingRateLimiter) Close() error { return nil }

func TestP3_2_SubFetchBoundsCleanupContextWithDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := &deadlineCheckingRateLimiter{}

		policy := anansi.NewPolicyRegistry().DefaultRule(anansi.RateRule{Rate: 100, MaxConcurrency: 2})
		dl := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK}, nil
		}}

		spider := &funcSpider{
			name:  "p3-2",
			seeds: []*anansi.Request{anansi.NewRequest("https://example.com/root")},
			register: func(r *anansi.Router) {
				r.Default(func(ctx context.Context, scope *anansi.Scope, _ *anansi.Response) error {
					subResp, err := scope.Fetch(ctx, anansi.NewRequest("https://example.com/sub"))
					if err != nil {
						return err
					}
					_ = subResp.Close()
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(dl),
			anansi.WithPolicyProvider(policy),
			anansi.WithRateLimiter(rl),
			anansi.WithPollInterval(5*time.Millisecond),
		)

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}
		if !rl.releaseHasDeadline.Load() || !rl.observeHasDeadline.Load() {
			t.Fatalf("expected execSubFetch cleanup ctx to carry a deadline: release=%v observe=%v",
				rl.releaseHasDeadline.Load(), rl.observeHasDeadline.Load())
		}
	})
}

// --- P3-3: Webhook Notifier SafeDialer / BlockPrivateIPs protection ---

func TestP3_3_WebhookNotifierBlockPrivateIPs(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	alert := anansi.Alert{
		Kind:     anansi.AlertInfo,
		Severity: anansi.SeverityInfo,
		Title:    "test",
		Message:  "hello",
	}

	notifiers := []struct {
		name string
		n    anansi.Notifier
	}{
		{"Webhook", anansi.WebhookNotifier(srv.URL, nil, anansi.WithNotifierBlockPrivateIPs(true))},
		{"Feishu", anansi.FeishuNotifier(srv.URL, "", anansi.WithNotifierBlockPrivateIPs(true))},
		{"DingTalk", anansi.DingTalkNotifier(srv.URL, "", anansi.WithNotifierBlockPrivateIPs(true))},
		{"WeCom", anansi.WeComNotifier(srv.URL, anansi.WithNotifierBlockPrivateIPs(true))},
	}

	for _, tc := range notifiers {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.n.Notify(context.Background(), alert)
			if !errors.Is(err, anansi.ErrBlockedAddress) {
				t.Fatalf("%s Notify(loopback) err = %v, want ErrBlockedAddress", tc.name, err)
			}
		})
	}
	if hits.Load() != 0 {
		t.Fatalf("loopback webhook server received %d hits, want 0", hits.Load())
	}
}
