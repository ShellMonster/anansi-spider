package anansi_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestHostBreakerBackoffAndEscalation(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	b := anansi.NewHostBreaker(
		anansi.WithBreakerBase(5*time.Minute),
		anansi.WithBreakerMax(30*time.Minute),
		anansi.WithBreakerClock(func() time.Time { return now }),
	)

	if rem, ok := b.Cooldown("Example.COM:443"); ok || rem != 0 {
		t.Fatalf("expected no initial cooldown, got (%v, %v)", rem, ok)
	}

	// 1st trip -> 5m
	if d := b.Trip("EXAMPLE.COM:443"); d != 5*time.Minute {
		t.Fatalf("1st trip = %v, want 5m", d)
	}
	if rem, ok := b.Cooldown("example.com"); !ok || rem != 5*time.Minute {
		t.Fatalf("cooldown after 1st trip = (%v, %v), want (5m, true)", rem, ok)
	}

	// Advance past cooldown -> Cooldown returns (0, false), but failure count retained!
	now = now.Add(6 * time.Minute)
	if rem, ok := b.Cooldown("example.com."); ok || rem != 0 {
		t.Fatalf("expected expired cooldown (0, false), got (%v, %v)", rem, ok)
	}
	if b.Len() != 1 {
		t.Fatalf("expected host retained for escalation, Len() = %d", b.Len())
	}

	// 2nd trip -> 10m (escalated!)
	if d := b.Trip("example.com"); d != 10*time.Minute {
		t.Fatalf("2nd trip = %v, want 10m", d)
	}
	// 3rd trip -> 20m
	if d := b.Trip("example.com"); d != 20*time.Minute {
		t.Fatalf("3rd trip = %v, want 20m", d)
	}
	// 4th trip -> capped at 30m
	if d := b.Trip("example.com"); d != 30*time.Minute {
		t.Fatalf("4th trip = %v, want 30m", d)
	}

	// Huge consecutive failure counts must never overflow int64 shifts.
	for range 100 {
		if d := b.Trip("example.com"); d != 30*time.Minute {
			t.Fatalf("overflowed/unexpected capped trip = %v, want 30m", d)
		}
	}

	// RecordSuccess clears state and resets escalation back to base.
	b.RecordSuccess("Example.Com:80")
	if b.Len() != 0 {
		t.Fatalf("expected Len() = 0 after RecordSuccess, got %d", b.Len())
	}
	if d := b.Trip("example.com"); d != 5*time.Minute {
		t.Fatalf("trip after RecordSuccess = %v, want 5m", d)
	}

	// Reset clears state.
	b.Reset("example.com")
	if b.Len() != 0 {
		t.Fatalf("expected Len() = 0 after Reset, got %d", b.Len())
	}
}

func TestHostBreakerBoundedEviction(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	b := anansi.NewHostBreaker(
		anansi.WithBreakerBase(1*time.Minute),
		anansi.WithBreakerMax(10*time.Minute),
		anansi.WithBreakerMaxHosts(3),
		anansi.WithBreakerClock(func() time.Time { return now }),
	)

	b.Trip("a.example.com")
	now = now.Add(30 * time.Second)
	b.Trip("b.example.com")
	b.Trip("c.example.com")

	// Advance so "a.example.com" has expired, while "b" and "c" are still active.
	now = now.Add(40 * time.Second)
	b.Trip("d.example.com")

	if b.Len() != 3 {
		t.Fatalf("Len() = %d, want 3", b.Len())
	}
	// "b", "c", and "d" should remain active.
	for _, h := range []string{"b.example.com", "c.example.com", "d.example.com"} {
		if _, ok := b.Cooldown(h); !ok {
			t.Fatalf("expected %s to remain cooling down", h)
		}
	}

	// Insert another host while all 3 are active -> oldest ("b") evicted, cap preserved.
	b.Trip("e.example.com")
	if b.Len() != 3 {
		t.Fatalf("Len() = %d, want 3", b.Len())
	}
	if _, ok := b.Cooldown("b.example.com"); ok {
		t.Fatal("expected oldest host b.example.com to be evicted")
	}
}

func TestHostCooldownErrorAndRetryAfter(t *testing.T) {
	err := &anansi.HostCooldownError{
		Host:      "blocked.example.com",
		Remaining: 42 * time.Second,
	}
	if !errors.Is(err, anansi.ErrHostCoolingDown) {
		t.Fatal("expected errors.Is(err, ErrHostCoolingDown) == true")
	}
	d, ok := anansi.RetryAfter(err)
	if !ok || d != 42*time.Second {
		t.Fatalf("anansi.RetryAfter(err) = (%v, %v), want (42s, true)", d, ok)
	}
	wrapped := fmt.Errorf("download failed: %w", err)
	d2, ok2 := anansi.RetryAfter(wrapped)
	if !ok2 || d2 != 42*time.Second {
		t.Fatalf("anansi.RetryAfter(wrapped) = (%v, %v), want (42s, true)", d2, ok2)
	}
}

func TestBreakerMiddlewareShortCircuitAndCustomPredicate(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	b := anansi.NewHostBreaker(
		anansi.WithBreakerBase(2*time.Minute),
		anansi.WithBreakerMax(10*time.Minute),
		anansi.WithBreakerClock(func() time.Time { return now }),
	)

	var calls atomic.Int32
	status := http.StatusForbidden
	base := func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		calls.Add(1)
		return &anansi.Response{
			Request:    attempt.Request,
			StatusCode: status,
			URL:        attempt.Request.URL,
		}, nil
	}

	fn := anansi.Chain(base, anansi.BreakerMiddleware(b))

	// First call hits network, gets 403 -> trips breaker.
	resp, err := fn(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://waf.example.com/p1")})
	if err != nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("first call = (%v, %v), want 403 nil", resp, err)
	}
	if calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1", calls.Load())
	}

	// Second call while cooling down MUST short-circuit without calling base.
	_, err = fn(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://WAF.EXAMPLE.COM:443/p2")})
	if !errors.Is(err, anansi.ErrHostCoolingDown) {
		t.Fatalf("expected ErrHostCoolingDown, got %v", err)
	}
	if ra, ok := anansi.RetryAfter(err); !ok || ra != 2*time.Minute {
		t.Fatalf("RetryAfter = (%v, %v), want (2m, true)", ra, ok)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected short-circuit with zero extra network calls, got %d", calls.Load())
	}

	// Advance past cooldown and return 200 -> clears breaker state.
	now = now.Add(3 * time.Minute)
	status = http.StatusOK
	resp, err = fn(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://waf.example.com/p3")})
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("recovery call = (%v, %v), want 200 nil", resp, err)
	}
	if b.Len() != 0 {
		t.Fatalf("expected Len() = 0 after 200 recovery, got %d", b.Len())
	}

	// Custom WithBreakerTripWhen predicate (e.g., tripping on soft-block 200 body).
	softFn := anansi.Chain(base, anansi.BreakerMiddleware(b, anansi.WithBreakerTripWhen(func(resp *anansi.Response, err error) bool {
		return err == nil && resp != nil && resp.StatusCode == http.StatusOK
	})))
	_, err = softFn(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://soft.example.com/captcha")})
	if err != nil {
		t.Fatalf("soft-block call err = %v", err)
	}
	if _, cooling := b.Cooldown("soft.example.com"); !cooling {
		t.Fatal("expected custom tripWhen predicate to trip soft.example.com")
	}
}

func TestHostBreakerConcurrentStress(t *testing.T) {
	b := anansi.NewHostBreaker(
		anansi.WithBreakerBase(10*time.Millisecond),
		anansi.WithBreakerMax(100*time.Millisecond),
		anansi.WithBreakerMaxHosts(32),
	)

	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := range 200 {
				host := fmt.Sprintf("host-%d.example.com", (g*7+i)%64)
				switch i % 4 {
				case 0:
					b.Trip(host)
				case 1:
					b.Cooldown(host)
				case 2:
					b.RecordSuccess(host)
				case 3:
					b.Reset(host)
				}
			}
		})
	}
	wg.Wait()

	if n := b.Len(); n > 32 {
		t.Fatalf("Len() = %d exceeded maxHosts=32", n)
	}
}

func TestHostBreakerOddNanosecondAndMalformedURL(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	// Odd-nanosecond maxDur: base=1ns, max=3ns must progress 1ns -> 2ns -> 3ns.
	b := anansi.NewHostBreaker(
		anansi.WithBreakerBase(1*time.Nanosecond),
		anansi.WithBreakerMax(3*time.Nanosecond),
		anansi.WithBreakerClock(func() time.Time { return now }),
	)
	if d := b.Trip("odd.example.com"); d != 1*time.Nanosecond {
		t.Fatalf("1st trip = %v, want 1ns", d)
	}
	if d := b.Trip("odd.example.com"); d != 2*time.Nanosecond {
		t.Fatalf("2nd trip = %v, want 2ns", d)
	}
	if d := b.Trip("odd.example.com"); d != 3*time.Nanosecond {
		t.Fatalf("3rd trip = %v, want 3ns", d)
	}

	// MaxInt64 cap must never overflow.
	bMax := anansi.NewHostBreaker(
		anansi.WithBreakerBase(time.Hour),
		anansi.WithBreakerMax(time.Duration(math.MaxInt64)),
		anansi.WithBreakerClock(func() time.Time { return now }),
	)
	for range 100 {
		d := bMax.Trip("max.example.com")
		if d <= 0 {
			t.Fatalf("expected positive backoff, got %v", d)
		}
	}

	// Malformed URL containing "://" must normalize to "" and be ignored.
	if d := b.Trip("http://[::1]:badport/path"); d != 0 {
		t.Fatalf("malformed URL Trip = %v, want 0", d)
	}
	if rem, ok := b.Cooldown("http://[::1]:badport/path"); ok || rem != 0 {
		t.Fatalf("malformed URL Cooldown = (%v, %v), want (0, false)", rem, ok)
	}
	if b.Len() != 1 {
		t.Fatalf("expected only odd.example.com tracked, Len() = %d", b.Len())
	}
}

type breakerSpyProxyPool struct {
	anansi.ProxyPool
	mu      sync.Mutex
	reports []anansi.ProxyOutcome
}

func (s *breakerSpyProxyPool) Report(ctx context.Context, outcome anansi.ProxyOutcome) {
	s.mu.Lock()
	s.reports = append(s.reports, outcome)
	s.mu.Unlock()
	s.ProxyPool.Report(ctx, outcome)
}

func (s *breakerSpyProxyPool) snapshotReports() []anansi.ProxyOutcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]anansi.ProxyOutcome, len(s.reports))
	copy(cp, s.reports)
	return cp
}

type breakerSpyAccountPool struct {
	anansi.AccountPool
	mu       sync.Mutex
	reports  []anansi.AccountOutcome
	releases int
}

func (s *breakerSpyAccountPool) Report(ctx context.Context, outcome anansi.AccountOutcome) error {
	s.mu.Lock()
	s.reports = append(s.reports, outcome)
	s.mu.Unlock()
	return s.AccountPool.Report(ctx, outcome)
}

func (s *breakerSpyAccountPool) Release(ctx context.Context, lease anansi.AccountLease) error {
	s.mu.Lock()
	s.releases++
	s.mu.Unlock()
	return s.AccountPool.Release(ctx, lease)
}

func (s *breakerSpyAccountPool) snapshot() ([]anansi.AccountOutcome, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]anansi.AccountOutcome, len(s.reports))
	copy(cp, s.reports)
	return cp, s.releases
}

type breakerSpyFrontier struct {
	*anansi.MemoryFrontier
	mu        sync.Mutex
	cooldowns []string
	nacks     []anansi.NackDecision
}

func (s *breakerSpyFrontier) CooldownBucket(ctx context.Context, bucketKey string, until time.Time) error {
	s.mu.Lock()
	s.cooldowns = append(s.cooldowns, bucketKey)
	s.mu.Unlock()
	return s.MemoryFrontier.CooldownBucket(ctx, bucketKey, until)
}

func (s *breakerSpyFrontier) NackBatch(ctx context.Context, decisions []anansi.NackDecision) error {
	s.mu.Lock()
	s.nacks = append(s.nacks, decisions...)
	s.mu.Unlock()
	return s.MemoryFrontier.NackBatch(ctx, decisions)
}

func (s *breakerSpyFrontier) snapshot() ([]string, []anansi.NackDecision) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cds := make([]string, len(s.cooldowns))
	copy(cds, s.cooldowns)
	nks := make([]anansi.NackDecision, len(s.nacks))
	copy(nks, s.nacks)
	return cds, nks
}

type breakerTestSpider struct {
	name        string
	reqs        []*anansi.Request
	onResp      func(ctx context.Context, scope *anansi.Scope, resp *anansi.Response) error
	onException func(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) (*anansi.Request, error)
}

func (s *breakerTestSpider) Name() string { return s.name }

func (s *breakerTestSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		for _, r := range s.reqs {
			if !yield(r, nil) {
				return
			}
		}
	}
}

func (s *breakerTestSpider) Register(r *anansi.Router) {
	r.Default(func(ctx context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		if s.onResp != nil {
			return s.onResp(ctx, scope, resp)
		}
		return nil
	})
}

func (s *breakerTestSpider) OnException(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) (*anansi.Request, error) {
	if s.onException != nil {
		return s.onException(ctx, req, resp, err)
	}
	return req, err
}

func TestHostBreakerEgressAndAccountIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		b := anansi.NewHostBreaker(
			anansi.WithBreakerBase(5*time.Minute),
			anansi.WithBreakerMax(2*time.Hour),
		)
		// Pre-trip blocked.example.com for 5 minutes.
		b.Trip("blocked.example.com")

		baseProxyPool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
			{ID: "proxy-1", URL: "http://127.0.0.1:8080"},
		})
		defer baseProxyPool.Close()
		spyProxy := &breakerSpyProxyPool{ProxyPool: baseProxyPool}

		baseAccountPool := anansi.NewMemoryAccountPool([]anansi.Account{
			{ID: "acct-1", Username: "u1"},
		})
		defer baseAccountPool.Close()
		spyAccount := &breakerSpyAccountPool{AccountPool: baseAccountPool}

		policy := anansi.NewPolicyRegistry().
			GlobalRule(anansi.RateRule{Rate: 100, Burst: 100, MaxConcurrency: 4})
		limiter := anansi.NewMemoryRateLimiter()
		defer limiter.Close()
		planner := anansi.NewEgressPlanner(policy, limiter, anansi.WithPlannerProxyPool(spyProxy))

		var shortCircuits atomic.Int32
		countCooldownMW := func(next anansi.DownloadFunc) anansi.DownloadFunc {
			return func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				resp, err := next(ctx, attempt)
				if errors.Is(err, anansi.ErrHostCoolingDown) {
					shortCircuits.Add(1)
				}
				return resp, err
			}
		}

		var healthyDoneAt time.Time
		var afterSubFetchDoneAt time.Time
		var blockedDoneAt time.Time
		var subFetchErr error

		spider := &breakerTestSpider{
			name: "breaker-egress-isolation",
			reqs: []*anansi.Request{
				anansi.NewRequest("https://blocked.example.com/item", anansi.WithPriority(0)),
				anansi.NewRequest("https://healthy.example.com/item", anansi.WithPriority(1)),
			},
			onResp: func(ctx context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				switch resp.Request.URL {
				case "https://healthy.example.com/item":
					healthyDoneAt = time.Now()
					// Verify Scope.Fetch (execSubFetch) also skips AccountPool.Report
					// and EgressPlanner.Observe on ErrHostCoolingDown while releasing account.
					_, subFetchErr = scope.Fetch(ctx, anansi.NewRequest("https://blocked.example.com/subfetch"))
					// Follow-up request to unrelated domain proves ScopeGlobal, ProxyPool,
					// and AccountPool remain completely unpoisoned after short-circuiting.
					scope.EmitRequest(anansi.NewRequest("https://healthy.example.com/after-subfetch"))
				case "https://healthy.example.com/after-subfetch":
					afterSubFetchDoneAt = time.Now()
				case "https://blocked.example.com/item":
					blockedDoneAt = time.Now()
				}
				return nil
			},
		}

		dl := funcDownloader{fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
			}, nil
		}}

		eng := anansi.NewEngine(
			anansi.WithDownloader(dl),
			anansi.WithMiddleware(countCooldownMW, anansi.BreakerMiddleware(b)),
			anansi.WithEgressPlanner(planner),
			anansi.WithAccountPool(spyAccount),
			anansi.WithConcurrency(1),
			anansi.WithPollInterval(10*time.Millisecond),
		)
		defer eng.Close()

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run err = %v", err)
		}

		if shortCircuits.Load() < 2 {
			t.Fatalf("expected at least 2 ErrHostCoolingDown short-circuits (frontier + Scope.Fetch), got %d", shortCircuits.Load())
		}
		// 1. Unrelated domain requests MUST NOT be frozen by ScopeGlobal/ProxyPool/AccountPool cooldown!
		if healthyDoneAt.IsZero() || healthyDoneAt.Sub(start) >= time.Minute {
			t.Fatalf("healthy.example.com/item completed at +%v; expected immediate completion without global freeze", healthyDoneAt.Sub(start))
		}
		if !errors.Is(subFetchErr, anansi.ErrHostCoolingDown) {
			t.Fatalf("Scope.Fetch to cooling host err = %v, want ErrHostCoolingDown", subFetchErr)
		}
		if afterSubFetchDoneAt.IsZero() || afterSubFetchDoneAt.Sub(start) >= time.Minute {
			t.Fatalf("healthy.example.com/after-subfetch completed at +%v; expected immediate completion after Scope.Fetch ErrHostCoolingDown", afterSubFetchDoneAt.Sub(start))
		}
		// 2. blocked.example.com completes once 5m cooldown expires.
		if blockedDoneAt.IsZero() || blockedDoneAt.Sub(start) < 5*time.Minute {
			t.Fatalf("blocked.example.com completed at +%v, want >= 5m", blockedDoneAt.Sub(start))
		}

		// 3. ZERO ProxyPool.Report failures for ErrHostCoolingDown.
		for _, rep := range spyProxy.snapshotReports() {
			if errors.Is(rep.Err, anansi.ErrHostCoolingDown) || !rep.Success {
				t.Fatalf("unexpected failed ProxyPool.Report on local breaker short-circuit: %+v", rep)
			}
		}

		// 4. ZERO AccountPool.Report failures for ErrHostCoolingDown, and leases cleanly released.
		acctReports, acctReleases := spyAccount.snapshot()
		for _, rep := range acctReports {
			if errors.Is(rep.Err, anansi.ErrHostCoolingDown) || !rep.Success {
				t.Fatalf("unexpected failed AccountPool.Report on local breaker short-circuit: %+v", rep)
			}
		}
		if acctReleases < 5 {
			t.Fatalf("expected account releases for short-circuited and completed attempts (>=5), got %d", acctReleases)
		}
	})
}

func TestFallbackDownloaderExcludesHostCooldown(t *testing.T) {
	if anansi.DefaultShouldFallback(nil, nil, &anansi.HostCooldownError{
		Host:      "waf.example.com",
		Remaining: time.Minute,
	}) {
		t.Fatal("DefaultShouldFallback must return false for ErrHostCoolingDown")
	}

	b := anansi.NewHostBreaker(anansi.WithBreakerBase(5 * time.Minute))
	b.Trip("waf.example.com")

	var primaryNetCalls atomic.Int32
	var secondaryCalls atomic.Int32

	primaryBase := func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		primaryNetCalls.Add(1)
		return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK, URL: attempt.Request.URL}, nil
	}
	primaryWithBreaker := funcDownloader{fn: anansi.Chain(primaryBase, anansi.BreakerMiddleware(b))}
	secondary := funcDownloader{fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		secondaryCalls.Add(1)
		return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK, URL: attempt.Request.URL}, nil
	}}

	fb, err := anansi.NewFallbackDownloader([]anansi.Downloader{primaryWithBreaker, secondary})
	if err != nil {
		t.Fatalf("NewFallbackDownloader err = %v", err)
	}
	defer fb.Close()

	_, err = fb.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://waf.example.com/page"),
	})
	if !errors.Is(err, anansi.ErrHostCoolingDown) {
		t.Fatalf("FallbackDownloader.Download err = %v, want ErrHostCoolingDown", err)
	}
	if ra, ok := anansi.RetryAfter(err); !ok || ra <= 0 {
		t.Fatalf("RetryAfter(err) = (%v, %v), want (>0, true)", ra, ok)
	}
	if primaryNetCalls.Load() != 0 {
		t.Fatalf("primary network calls = %d, want 0", primaryNetCalls.Load())
	}
	if secondaryCalls.Load() != 0 {
		t.Fatalf("secondary downloader was invoked %d times on ErrHostCoolingDown, want 0", secondaryCalls.Load())
	}
}

func TestEngineHostBreakerDeferAndCooldownBucket(t *testing.T) {
	t.Run("DefersWithoutConsumingFailuresAndRecovers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := anansi.NewHostBreaker(anansi.WithBreakerBase(10 * time.Second))
			spyFrontier := &breakerSpyFrontier{MemoryFrontier: anansi.NewMemoryFrontier()}
			defer spyFrontier.Close()

			dlq := anansi.NewMemoryDeadLetterSink(10)
			var onExceptionCalls atomic.Int32
			var dlCalls atomic.Int32
			var succeeded atomic.Int32

			dl := funcDownloader{fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				call := dlCalls.Add(1)
				if call == 1 {
					// 1st request gets 403 -> trips breaker for 10s.
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusForbidden,
						URL:        attempt.Request.URL,
					}, nil
				}
				return &anansi.Response{
					Request:    attempt.Request,
					StatusCode: http.StatusOK,
					URL:        attempt.Request.URL,
				}, nil
			}}

			spider := &breakerTestSpider{
				name: "breaker-engine-defer",
				reqs: []*anansi.Request{
					anansi.NewRequest("https://waf.example.com/p1", anansi.WithMaxRetries(-1)),
					anansi.NewRequest("https://waf.example.com/p2", anansi.WithMaxRetries(-1)),
					anansi.NewRequest("https://waf.example.com/p3", anansi.WithMaxRetries(-1)),
				},
				onResp: func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
					if resp.StatusCode == http.StatusOK {
						succeeded.Add(1)
					}
					return nil
				},
				onException: func(_ context.Context, req *anansi.Request, _ *anansi.Response, err error) (*anansi.Request, error) {
					onExceptionCalls.Add(1)
					return req, err
				},
			}

			eng := anansi.NewEngine(
				anansi.WithFrontier(spyFrontier),
				anansi.WithDownloader(dl),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithMiddleware(anansi.BreakerMiddleware(b)),
				anansi.WithDefaultMaxRetries(0),
				anansi.WithConcurrency(1),
				anansi.WithPollInterval(10*time.Millisecond),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run err = %v", err)
			}

			if onExceptionCalls.Load() != 0 {
				t.Fatalf("OnException called %d times on ErrHostCoolingDown, want 0", onExceptionCalls.Load())
			}
			if dlq.Len() != 0 {
				t.Fatalf("dead letters = %d, want 0", dlq.Len())
			}
			if succeeded.Load() != 2 {
				t.Fatalf("succeeded 200 responses = %d, want 2 (/p2 and /p3 after cooldown)", succeeded.Load())
			}

			cooldowns, nacks := spyFrontier.snapshot()
			if len(cooldowns) == 0 {
				t.Fatal("expected CooldownBucket to be called for cooled-down host")
			}
			foundBucket := false
			for _, bk := range cooldowns {
				if bk == "waf.example.com" {
					foundBucket = true
					break
				}
			}
			if !foundBucket {
				t.Fatalf("CooldownBucket buckets = %v, want waf.example.com", cooldowns)
			}

			foundDefer := false
			for _, nk := range nacks {
				if nk.Action != anansi.NackDefer {
					t.Fatalf("unexpected non-defer NackDecision: %+v", nk)
				}
				if nk.Lease.Failures != 0 {
					t.Fatalf("Invariant 3 violated: NackDefer saw Lease.Failures = %d, want 0", nk.Lease.Failures)
				}
				if nk.Reason == "host_cooling_down" {
					foundDefer = true
				}
			}
			if !foundDefer {
				t.Fatalf("expected NackDefer with reason host_cooling_down, got %+v", nacks)
			}
		})
	})

	t.Run("MaxThrottleDefersExhaustedDeadLetters", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			dlq := anansi.NewMemoryDeadLetterSink(10)
			alwaysCoolingMW := func(next anansi.DownloadFunc) anansi.DownloadFunc {
				return func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
					return nil, &anansi.HostCooldownError{
						Host:      "stuck.example.com",
						Remaining: 5 * time.Millisecond,
					}
				}
			}
			dl := funcDownloader{fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
			}}
			spider := &breakerTestSpider{
				name: "breaker-max-defers",
				reqs: []*anansi.Request{anansi.NewRequest("https://stuck.example.com/1")},
			}
			eng := anansi.NewEngine(
				anansi.WithDownloader(dl),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithMiddleware(alwaysCoolingMW),
				anansi.WithMaxThrottleDefers(2),
				anansi.WithConcurrency(1),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run err = %v", err)
			}
			if dlq.Len() != 1 {
				t.Fatalf("dead letters = %d, want 1 after maxThrottleDefers=2 exhausted", dlq.Len())
			}
		})
	})
}

func TestClientHostBreakerFailsFast(t *testing.T) {
	b := anansi.NewHostBreaker() // default 5m base
	b.Trip("blocked.example.com")

	baseProxyPool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
		{ID: "proxy-client-1", URL: "http://127.0.0.1:8080"},
	})
	defer baseProxyPool.Close()
	spyProxy := &breakerSpyProxyPool{ProxyPool: baseProxyPool}

	policy := anansi.NewPolicyRegistry().
		GlobalRule(anansi.RateRule{Rate: 100, Burst: 100, MaxConcurrency: 4})
	limiter := anansi.NewMemoryRateLimiter()
	defer limiter.Close()
	planner := anansi.NewEgressPlanner(policy, limiter, anansi.WithPlannerProxyPool(spyProxy))

	var dlCalls atomic.Int32
	dl := funcDownloader{fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		dlCalls.Add(1)
		return &anansi.Response{
			Request:    attempt.Request,
			StatusCode: http.StatusOK,
			URL:        attempt.Request.URL,
		}, nil
	}}

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(dl),
		anansi.WithClientEgressPlanner(planner),
		anansi.WithClientMiddlewares(anansi.BreakerMiddleware(b)),
		anansi.WithClientMaxRetries(3),
	)
	if err != nil {
		t.Fatalf("NewClient err = %v", err)
	}
	defer client.Close()

	start := time.Now()
	_, err = client.Get(context.Background(), "https://blocked.example.com/item")
	elapsed := time.Since(start)

	if elapsed >= 50*time.Millisecond {
		t.Fatalf("Client.Get blocked for %v on open breaker, want fail-fast < 50ms", elapsed)
	}
	if !errors.Is(err, anansi.ErrHostCoolingDown) {
		t.Fatalf("Client.Get err = %v, want ErrHostCoolingDown", err)
	}
	var hcErr *anansi.HostCooldownError
	if !errors.As(err, &hcErr) {
		t.Fatalf("expected *HostCooldownError, got %T", err)
	}
	if ra, ok := anansi.RetryAfter(err); !ok || ra <= 4*time.Minute {
		t.Fatalf("RetryAfter(err) = (%v, %v), want (>4m, true)", ra, ok)
	}
	if dlCalls.Load() != 0 {
		t.Fatalf("downloader called %d times on open breaker, want 0", dlCalls.Load())
	}
	if reps := spyProxy.snapshotReports(); len(reps) != 0 {
		t.Fatalf("ProxyPool.Report called %d times on Client ErrHostCoolingDown, want 0: %+v", len(reps), reps)
	}

	// Verify ScopeGlobal rate limiter was NOT poisoned: unrelated host succeeds immediately.
	resp, err := client.Get(context.Background(), "https://other.example.com/ok")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("unrelated host Client.Get = (%v, %v), want 200 nil", resp, err)
	}
	_ = resp.Close()
}
