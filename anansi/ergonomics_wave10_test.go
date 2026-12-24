package anansi_test

import (
	"context"
	"errors"
	"fmt"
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

func TestMemoryRateLimiterRandomIntervalPacing(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var jitterStep atomic.Int64
	limiter := anansi.NewMemoryRateLimiter(
		anansi.WithRateLimiterClock(func() time.Time { return now }),
		anansi.WithLimiterMaxInlineWait(500*time.Millisecond),
		anansi.WithJitterFunc(func(span time.Duration) time.Duration {
			switch jitterStep.Add(1) {
			case 1:
				return 0 // min bound
			case 2:
				return span // max bound
			default:
				return span / 2
			}
		}),
	)
	defer limiter.Close()

	// Rule using ONLY MinInterval/MaxInterval (no GCRA Rate) via PolicyRegistry.
	reg := anansi.NewPolicyRegistry().DomainRule("slow.example.com", anansi.RateRule{
		MinInterval: 100 * time.Millisecond,
		MaxInterval: 300 * time.Millisecond,
	})
	constraints := reg.ResolveConstraints(anansi.NewRequest("https://slow.example.com/1"), nil, "")
	if len(constraints) != 1 {
		t.Fatalf("expected 1 constraint from MinInterval/MaxInterval rule, got %d", len(constraints))
	}

	ctx := context.Background()

	// Call 1: immediate, commits nextReady = now + 100ms (min bound).
	d1, err := limiter.ReservePacing(ctx, constraints)
	if err != nil || !d1.Allowed || d1.Wait != 0 {
		t.Fatalf("call 1 = (%+v, %v), want Allowed=true Wait=0", d1, err)
	}

	// Peek sees 100ms wait without mutating state.
	peek, err := limiter.PeekPacing(ctx, constraints)
	if err != nil || !peek.Allowed || peek.Wait != 100*time.Millisecond {
		t.Fatalf("peek = (%+v, %v), want Allowed=true Wait=100ms", peek, err)
	}

	// Call 2 at t=0: waits 100ms, commits nextReady = (0+100ms) + 300ms = 400ms (max bound).
	d2, err := limiter.ReservePacing(ctx, constraints)
	if err != nil || !d2.Allowed || d2.Wait != 100*time.Millisecond {
		t.Fatalf("call 2 = (%+v, %v), want Allowed=true Wait=100ms", d2, err)
	}

	// Call 3 at t=0: waits 400ms (<= 500ms MaxInlineWait), commits nextReady = 400ms + 200ms = 600ms.
	d3, err := limiter.ReservePacing(ctx, constraints)
	if err != nil || !d3.Allowed || d3.Wait != 400*time.Millisecond {
		t.Fatalf("call 3 = (%+v, %v), want Allowed=true Wait=400ms", d3, err)
	}

	// Call 4 at t=0: 600ms > 500ms MaxInlineWait -> Allowed=false, dry-run must NOT advance nextReady!
	d4, err := limiter.ReservePacing(ctx, constraints)
	if err != nil || d4.Allowed || d4.Wait != 600*time.Millisecond {
		t.Fatalf("call 4 = (%+v, %v), want Allowed=false Wait=600ms", d4, err)
	}
	peekAfterDenied, err := limiter.PeekPacing(ctx, constraints)
	if err != nil || peekAfterDenied.Wait != 600*time.Millisecond {
		t.Fatalf("dry-run mutated nextReady: peek=%+v err=%v", peekAfterDenied, err)
	}

	// Clamping check: MaxInterval < MinInterval clamps to MinInterval.
	now = now.Add(2 * time.Second)
	clamped := []anansi.RateConstraint{{
		Scope: anansi.ScopeDomain,
		Key:   "clamped.example.com",
		Rule:  anansi.RateRule{MinInterval: 250 * time.Millisecond, MaxInterval: 50 * time.Millisecond},
	}}
	if _, err := limiter.ReservePacing(ctx, clamped); err != nil {
		t.Fatalf("clamped call 1: %v", err)
	}
	dc, err := limiter.PeekPacing(ctx, clamped)
	if err != nil || dc.Wait != 250*time.Millisecond {
		t.Fatalf("clamped wait = (%+v, %v), want 250ms", dc, err)
	}
}

type memCooldownStore struct {
	mu      sync.Mutex
	entries map[string]time.Time
	failErr error
}

func newMemCooldownStore() *memCooldownStore {
	return &memCooldownStore{entries: make(map[string]time.Time)}
}

func (s *memCooldownStore) GetCooldown(_ context.Context, host string) (time.Time, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil {
		return time.Time{}, false, s.failErr
	}
	u, ok := s.entries[host]
	return u, ok, nil
}

func (s *memCooldownStore) SetCooldown(_ context.Context, host string, until time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil {
		return s.failErr
	}
	s.entries[host] = until
	return nil
}

func (s *memCooldownStore) ClearCooldown(_ context.Context, host string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil {
		return s.failErr
	}
	delete(s.entries, host)
	return nil
}

func TestHostBreakerCooldownStorePersistenceAndFallback(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store := newMemCooldownStore()

	ctx := context.Background()

	// Instance A trips example.com and persists cooldown into store.
	bA := anansi.NewHostBreaker(
		anansi.WithBreakerBase(2*time.Minute),
		anansi.WithBreakerClock(clock),
		anansi.WithBreakerCooldownStore(store),
	)
	if d := bA.RecordFailureContext(ctx, "example.com"); d != 2*time.Minute {
		t.Fatalf("Trip = %v, want 2m", d)
	}

	// Instance B (simulating restart / another replica with empty local cache)
	// immediately observes cooldown via store.
	var storeErrOps []string
	var errMu sync.Mutex
	bB := anansi.NewHostBreaker(
		anansi.WithBreakerBase(2*time.Minute),
		anansi.WithBreakerClock(clock),
		anansi.WithBreakerCooldownStore(store),
		anansi.WithBreakerOnStoreError(func(op, host string, _ error) {
			errMu.Lock()
			storeErrOps = append(storeErrOps, op+":"+host)
			errMu.Unlock()
		}),
	)

	if bB.AllowContext(ctx, "example.com") {
		t.Fatal("expected replica B to observe persisted cooldown from store")
	}
	if rem, cooling := bB.CooldownContext(ctx, "example.com"); !cooling || rem != 2*time.Minute {
		t.Fatalf("replica B CooldownContext = (%v, %v), want (2m, true)", rem, cooling)
	}

	// Simulate store outage: replica B gracefully falls back to its synced local cache.
	store.mu.Lock()
	store.failErr = errors.New("redis down")
	store.mu.Unlock()

	if rem, cooling := bB.CooldownContext(ctx, "example.com"); !cooling || rem != 2*time.Minute {
		t.Fatalf("store-error fallback CooldownContext = (%v, %v), want (2m, true)", rem, cooling)
	}
	errMu.Lock()
	if len(storeErrOps) != 1 || storeErrOps[0] != "get:example.com" {
		t.Fatalf("storeErrOps = %v, want [get:example.com]", storeErrOps)
	}
	errMu.Unlock()

	// Store recovers; BreakerMiddleware RecordSuccessContext clears cooldown for all replicas.
	store.mu.Lock()
	store.failErr = nil
	store.mu.Unlock()

	bA.RecordSuccessContext(ctx, "example.com")
	if !bB.AllowContext(ctx, "example.com") {
		t.Fatal("expected replica B to allow example.com after store ClearCooldown")
	}

	// Verify BreakerMiddleware trips & short-circuits using CooldownStore.
	var hits atomic.Int32
	mw := anansi.BreakerMiddleware(bA)
	dl := mw(func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
		hits.Add(1)
		return &anansi.Response{StatusCode: 403}, nil
	})
	req := anansi.NewRequest("https://waf.example.com/page")
	if _, err := dl(ctx, &anansi.Attempt{Request: req}); err != nil {
		t.Fatalf("first 403 err = %v", err)
	}
	if bB.AllowContext(ctx, "waf.example.com") {
		t.Fatal("expected BreakerMiddleware 403 to persist cooldown in CooldownStore")
	}
	if _, err := dl(ctx, &anansi.Attempt{Request: req}); !errors.Is(err, anansi.ErrHostCoolingDown) {
		t.Fatalf("second call err = %v, want ErrHostCoolingDown", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("hits = %d, want 1", hits.Load())
	}
}

type poisonPopFrontier struct {
	anansi.Frontier
	poisonURL string
	poisoned  atomic.Bool
}

func (f *poisonPopFrontier) PopBatch(ctx context.Context, params anansi.PopParams) ([]anansi.Lease, error) {
	leases, err := f.Frontier.PopBatch(ctx, params)
	if err != nil || len(leases) == 0 {
		return leases, err
	}
	var healthy []anansi.Lease
	var poisonErr error
	for _, l := range leases {
		if l.Request != nil && l.Request.URL == f.poisonURL {
			// Simulate ext/redis quarantining and deleting a corrupt payload on pop.
			_ = f.Frontier.AckBatch(ctx, []anansi.Lease{l})
			f.poisoned.Store(true)
			poisonErr = fmt.Errorf("corrupt payload quarantined: %w", anansi.ErrLeaseLost)
			continue
		}
		healthy = append(healthy, l)
	}
	if len(healthy) == 0 && poisonErr != nil {
		return nil, poisonErr
	}
	return healthy, nil
}

type staticSeedSpider struct {
	urls   []string
	parsed atomic.Int32
}

func (s *staticSeedSpider) Name() string { return "poison-pill-test" }
func (s *staticSeedSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		for _, u := range s.urls {
			if !yield(anansi.NewRequest(u), nil) {
				return
			}
		}
	}
}
func (s *staticSeedSpider) Register(r *anansi.Router) {
	r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
		s.parsed.Add(1)
		return nil
	})
}

func TestEngineBoundedCrawlExitsOnQuarantinedPoisonPill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		baseFrontier := anansi.NewMemoryFrontier()
		pf := &poisonPopFrontier{
			Frontier:  baseFrontier,
			poisonURL: "https://example.com/corrupt",
		}
		spider := &staticSeedSpider{
			urls: []string{
				"https://example.com/corrupt",
				"https://example.com/healthy",
			},
		}
		dl := fnDownloader(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: 200,
				URL:        attempt.Request.URL,
				Body:       []byte("ok"),
			}, nil
		})

		eng := anansi.NewEngine(
			anansi.WithFrontier(pf),
			anansi.WithDownloader(dl),
			anansi.WithConcurrency(2),
			anansi.WithPollInterval(5*time.Millisecond),
			anansi.WithShutdownTimeout(time.Second),
		)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := eng.Run(ctx, spider); err != nil {
			t.Fatalf("Engine.Run hung or failed on quarantined poison pill: %v", err)
		}
		if !pf.poisoned.Load() {
			t.Fatal("expected poison pill to be quarantined during PopBatch")
		}
		if got := spider.parsed.Load(); got != 1 {
			t.Fatalf("healthy requests parsed = %d, want 1", got)
		}
	})
}

func TestPolicyRejectionsDoNotPoisonClientOrEnginePools(t *testing.T) {
	pngSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("png"))
	}))
	defer pngSrv.Close()

	// Dummy proxy server so HTTPDownloader using a proxy fails at SafeDialer /
	// AllowedHosts before dialing the proxy, and for Content-Type tests we use a
	// direct HTTP server + stub proxy that forwards to pngSrv.
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("png"))
	}))
	defer proxySrv.Close()

	makePlanner := func() (*anansi.EgressPlanner, *breakerSpyProxyPool) {
		basePool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
			{ID: "p1", URL: proxySrv.URL},
		})
		spyPool := &breakerSpyProxyPool{ProxyPool: basePool}
		planner := anansi.NewEgressPlanner(
			anansi.NewPolicyRegistry(),
			anansi.NewMemoryRateLimiter(),
			anansi.WithPlannerProxyPool(spyPool),
		)
		return planner, spyPool
	}

	type scenario struct {
		name       string
		url        string
		wantErr    error
		wantReason string
		buildDL    func() (anansi.Downloader, []anansi.Middleware, func())
	}

	scenarios := []scenario{
		{
			name:       "AllowedHostsMiddleware",
			url:        "https://blocked.example/item",
			wantErr:    anansi.ErrHostNotAllowed,
			wantReason: anansi.ErrHostNotAllowed.Error(),
			buildDL: func() (anansi.Downloader, []anansi.Middleware, func()) {
				dl := fnDownloader(func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
					return &anansi.Response{StatusCode: 200}, nil
				})
				return dl, []anansi.Middleware{anansi.AllowedHostsMiddleware("allowed.example")}, func() {}
			},
		},
		{
			name:       "WithHTTPAllowedHosts",
			url:        "https://blocked.example/item",
			wantErr:    anansi.ErrHostNotAllowed,
			wantReason: anansi.ErrHostNotAllowed.Error(),
			buildDL: func() (anansi.Downloader, []anansi.Middleware, func()) {
				dl := anansi.NewHTTPDownloader(anansi.WithHTTPAllowedHosts("allowed.example"))
				return dl, nil, func() { _ = dl.Close() }
			},
		},
		{
			name:       "WithAllowedContentTypes",
			url:        pngSrv.URL + "/logo.png",
			wantErr:    anansi.ErrDisallowedContentType,
			wantReason: `disallowed content type "image/png"`,
			buildDL: func() (anansi.Downloader, []anansi.Middleware, func()) {
				dl := anansi.NewHTTPDownloader(anansi.WithAllowedContentTypes("application/json"))
				return dl, nil, func() { _ = dl.Close() }
			},
		},
		{
			name:       "SafeDialer",
			url:        pngSrv.URL + "/ssrf",
			wantErr:    anansi.ErrBlockedAddress,
			wantReason: anansi.ErrBlockedAddress.Error(),
			buildDL: func() (anansi.Downloader, []anansi.Middleware, func()) {
				dl := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(true))
				return dl, nil, func() { _ = dl.Close() }
			},
		},
	}

	ctx := context.Background()

	t.Run("Client", func(t *testing.T) {
		for _, sc := range scenarios {
			t.Run(sc.name, func(t *testing.T) {
				planner, spyProxy := makePlanner()
				dl, mws, cleanup := sc.buildDL()
				defer cleanup()

				client, err := anansi.NewClient(
					anansi.WithClientDownloader(dl),
					anansi.WithClientMiddlewares(mws...),
					anansi.WithClientEgressPlanner(planner),
					anansi.WithClientMaxRetries(3),
					anansi.WithClientRetryBackoff(time.Millisecond),
				)
				if err != nil {
					t.Fatalf("NewClient: %v", err)
				}
				defer client.Close()

				_, err = client.Get(ctx, sc.url)
				if !errors.Is(err, sc.wantErr) {
					t.Fatalf("Client.Get(%s) err = %v, want %v", sc.name, err, sc.wantErr)
				}
				if reps := spyProxy.snapshotReports(); len(reps) != 0 {
					t.Fatalf("Client poisoned ProxyPool.Report on %s: got %d reports (%+v), want 0", sc.name, len(reps), reps)
				}
			})
		}
	})

	t.Run("Engine", func(t *testing.T) {
		for _, sc := range scenarios {
			t.Run(sc.name, func(t *testing.T) {
				planner, spyProxy := makePlanner()
				baseAcct := anansi.NewMemoryAccountPool([]anansi.Account{
					{ID: "acct-1", Headers: http.Header{"X-Acct": []string{"1"}}},
				})
				spyAcct := &breakerSpyAccountPool{AccountPool: baseAcct}
				dl, mws, cleanup := sc.buildDL()
				defer cleanup()

				deadLetter := anansi.NewMemoryDeadLetterSink(16)
				spider := &staticSeedSpider{urls: []string{sc.url}}

				engOpts := []anansi.Option{
					anansi.WithFrontier(anansi.NewMemoryFrontier()),
					anansi.WithDownloader(dl),
					anansi.WithEgressPlanner(planner),
					anansi.WithAccountPool(spyAcct),
					anansi.WithDeadLetterSink(deadLetter),
					anansi.WithDefaultMaxRetries(3),
					anansi.WithConcurrency(1),
					anansi.WithPollInterval(5 * time.Millisecond),
					anansi.WithShutdownTimeout(time.Second),
				}
				if len(mws) > 0 {
					engOpts = append(engOpts, anansi.WithMiddleware(mws...))
				}

				eng := anansi.NewEngine(engOpts...)
				runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if err := eng.Run(runCtx, spider); err != nil {
					t.Fatalf("Engine.Run(%s): %v", sc.name, err)
				}

				if reps := spyProxy.snapshotReports(); len(reps) != 0 {
					t.Fatalf("Engine poisoned ProxyPool.Report on %s: got %d reports (%+v), want 0", sc.name, len(reps), reps)
				}
				acctReps, releases := spyAcct.snapshot()
				if len(acctReps) != 0 {
					t.Fatalf("Engine poisoned AccountPool.Report on %s: got %d reports (%+v), want 0", sc.name, len(acctReps), acctReps)
				}
				if releases != 1 {
					t.Fatalf("Engine AccountPool.Release count on %s = %d, want 1 (no retries, clean release)", sc.name, releases)
				}
				dls, readErr := deadLetter.ReadBatch(ctx, 10)
				if readErr != nil {
					t.Fatalf("DeadLetter.ReadBatch(%s): %v", sc.name, readErr)
				}
				if len(dls) != 1 || dls[0].Deliveries != 1 || !strings.Contains(dls[0].Reason, sc.wantReason) {
					t.Fatalf("DeadLetter on %s = %+v, want 1 record on delivery 1 mentioning %q", sc.name, dls, sc.wantReason)
				}
			})
		}
	})
}
