package dns_test

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/internal/dns"
)

func TestResolverCoalescingAndTTLCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		gate := make(chan struct{})

		r := dns.NewResolver(
			dns.WithTTL(10*time.Second),
			dns.WithLookupFunc(func(ctx context.Context, host string) ([]netip.Addr, error) {
				calls.Add(1)
				select {
				case <-gate:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
			}),
		)

		const workers = 8
		results := make([]string, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				results[idx], errs[idx] = r.Resolve(context.Background(), "Example.COM:443")
			}(i)
		}

		// Wait until all workers are blocked on the single in-flight lookup.
		synctest.Wait()
		if got := calls.Load(); got != 1 {
			t.Fatalf("expected 1 coalesced lookup call, got %d", got)
		}

		close(gate)
		wg.Wait()

		for i := range workers {
			if errs[i] != nil {
				t.Fatalf("worker %d err: %v", i, errs[i])
			}
			if results[i] != "93.184.216.34" {
				t.Fatalf("worker %d got %q, want 93.184.216.34", i, results[i])
			}
		}

		// Cached lookup before TTL must NOT invoke upstream again.
		time.Sleep(9 * time.Second)
		ip, err := r.Resolve(context.Background(), "example.com")
		if err != nil || ip != "93.184.216.34" {
			t.Fatalf("cached resolve = (%q, %v)", ip, err)
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("expected cache hit (calls=1), got %d", got)
		}

		// After TTL expires, upstream is invoked once more.
		time.Sleep(1 * time.Second)
		ip, err = r.Resolve(context.Background(), "example.com")
		if err != nil || ip != "93.184.216.34" {
			t.Fatalf("post-TTL resolve = (%q, %v)", ip, err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("expected 2 lookup calls after TTL expiry, got %d", got)
		}
	})
}

func TestResolverIPLiteralAndLeaderCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		releaseLookup := make(chan struct{})

		r := dns.NewResolver(
			dns.WithTTL(5*time.Second),
			dns.WithLookupFunc(func(ctx context.Context, host string) ([]netip.Addr, error) {
				calls.Add(1)
				select {
				case <-releaseLookup:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return []netip.Addr{netip.MustParseAddr("198.51.100.7")}, nil
			}),
		)

		// IP literal skips DNS lookup completely.
		ip, err := r.Resolve(context.Background(), "[2001:db8::1]:443")
		if err != nil || ip != "2001:db8::1" {
			t.Fatalf("IP literal resolve = (%q, %v), want 2001:db8::1", ip, err)
		}
		if calls.Load() != 0 {
			t.Fatalf("IP literal unexpectedly called lookup")
		}

		// Leader cancels while a coalesced waiter remains live -> shared flight
		// stays alive without poisoning or restarting, and waiter succeeds cleanly.
		leaderCtx, cancelLeader := context.WithCancel(context.Background())
		var leaderErr, waiterErr error
		var waiterIP string
		var leaderWG, waiterWG sync.WaitGroup

		leaderWG.Add(1)
		go func() {
			defer leaderWG.Done()
			_, leaderErr = r.Resolve(leaderCtx, "cancel.example.com")
		}()
		synctest.Wait()

		waiterWG.Add(1)
		go func() {
			defer waiterWG.Done()
			waiterIP, waiterErr = r.Resolve(context.Background(), "cancel.example.com")
		}()
		synctest.Wait()

		cancelLeader()
		leaderWG.Wait()
		if !errors.Is(leaderErr, context.Canceled) {
			t.Fatalf("leaderErr = %v, want context.Canceled", leaderErr)
		}

		// Release the single shared flight; the live waiter completes cleanly.
		close(releaseLookup)
		waiterWG.Wait()

		if waiterErr != nil || waiterIP != "198.51.100.7" {
			t.Fatalf("waiter = (%q, %v), want (198.51.100.7, nil)", waiterIP, waiterErr)
		}
		if calls.Load() != 1 {
			t.Fatalf("expected 1 coalesced lookup call, got %d", calls.Load())
		}
	})
}

func TestResolverLeaderDeadlineExceededDoesNotPoisonWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		var lookupCanceled atomic.Bool

		r := dns.NewResolver(
			dns.WithTTL(5*time.Second),
			dns.WithLookupFunc(func(ctx context.Context, host string) ([]netip.Addr, error) {
				calls.Add(1)
				timer := time.NewTimer(500 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-timer.C:
					return []netip.Addr{netip.MustParseAddr("198.51.100.42")}, nil
				case <-ctx.Done():
					lookupCanceled.Store(true)
					return nil, ctx.Err()
				}
			}),
		)

		leaderCtx, cancelLeader := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancelLeader()
		waiterCtx, cancelWaiter := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelWaiter()

		var leaderErr, waiterErr error
		var waiterIP string
		var leaderWG, waiterWG sync.WaitGroup

		leaderWG.Add(1)
		go func() {
			defer leaderWG.Done()
			_, leaderErr = r.Resolve(leaderCtx, "deadline.example.com")
		}()
		synctest.Wait()

		waiterWG.Add(1)
		go func() {
			defer waiterWG.Done()
			waiterIP, waiterErr = r.Resolve(waiterCtx, "deadline.example.com")
		}()
		synctest.Wait()

		// Advance past leader's 100ms deadline while lookup is still in flight.
		time.Sleep(100 * time.Millisecond)
		leaderWG.Wait()
		if !errors.Is(leaderErr, context.DeadlineExceeded) {
			t.Fatalf("leaderErr = %v, want context.DeadlineExceeded", leaderErr)
		}
		if lookupCanceled.Load() {
			t.Fatalf("leader DeadlineExceeded unexpectedly canceled shared lookup while waiter is live")
		}

		// Waiter remains live until the 500ms lookup finishes and succeeds.
		waiterWG.Wait()
		if waiterErr != nil || waiterIP != "198.51.100.42" {
			t.Fatalf("waiter = (%q, %v), want (198.51.100.42, nil)", waiterIP, waiterErr)
		}
		if calls.Load() != 1 {
			t.Fatalf("expected 1 coalesced lookup call, got %d", calls.Load())
		}
		if lookupCanceled.Load() {
			t.Fatalf("shared lookup should not have been canceled while waiter was live")
		}
	})
}

func TestResolverAllWaitersAbandonCancelsFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		firstCanceled := make(chan struct{})

		r := dns.NewResolver(
			dns.WithTTL(5*time.Second),
			dns.WithLookupFunc(func(ctx context.Context, host string) ([]netip.Addr, error) {
				n := calls.Add(1)
				if n == 1 {
					<-ctx.Done()
					close(firstCanceled)
					return nil, ctx.Err()
				}
				return []netip.Addr{netip.MustParseAddr("203.0.113.9")}, nil
			}),
		)

		ctx1, cancel1 := context.WithCancel(context.Background())
		ctx2, cancel2 := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel2()

		var err1, err2 error
		var wg1, wg2 sync.WaitGroup

		wg1.Add(1)
		go func() {
			defer wg1.Done()
			_, err1 = r.Resolve(ctx1, "abandon.example.com")
		}()
		synctest.Wait()

		wg2.Add(1)
		go func() {
			defer wg2.Done()
			_, err2 = r.Resolve(ctx2, "abandon.example.com")
		}()
		synctest.Wait()

		// Canceling only the leader must NOT cancel the shared flight.
		cancel1()
		wg1.Wait()
		if !errors.Is(err1, context.Canceled) {
			t.Fatalf("err1 = %v, want context.Canceled", err1)
		}
		synctest.Wait()
		select {
		case <-firstCanceled:
			t.Fatalf("flight canceled prematurely while second waiter was still active")
		default:
		}

		// Once the last remaining waiter times out, the flight cancels promptly.
		time.Sleep(200 * time.Millisecond)
		wg2.Wait()
		if !errors.Is(err2, context.DeadlineExceeded) {
			t.Fatalf("err2 = %v, want context.DeadlineExceeded", err2)
		}
		<-firstCanceled

		// A fresh caller afterwards starts a new flight and succeeds.
		ip, err := r.Resolve(context.Background(), "abandon.example.com")
		if err != nil || ip != "203.0.113.9" {
			t.Fatalf("fresh resolve = (%q, %v), want (203.0.113.9, nil)", ip, err)
		}
		if calls.Load() != 2 {
			t.Fatalf("expected 2 lookup calls total, got %d", calls.Load())
		}
	})
}

func TestResolverWithLookupTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := dns.NewResolver(
			dns.WithLookupTimeout(250 * time.Millisecond),
			dns.WithLookupFunc(func(ctx context.Context, host string) ([]netip.Addr, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}),
		)

		var err1, err2 error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, err1 = r.Resolve(context.Background(), "hang.example.com")
		}()
		go func() {
			defer wg.Done()
			_, err2 = r.Resolve(context.Background(), "hang.example.com")
		}()

		wg.Wait()
		if !errors.Is(err1, context.DeadlineExceeded) || !errors.Is(err2, context.DeadlineExceeded) {
			t.Fatalf("expected both waiters to get DeadlineExceeded, got err1=%v err2=%v", err1, err2)
		}
	})
}

func TestResolverNegativeCachingNXDOMAINAndNoAddresses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var nxCalls atomic.Int32
		nxErr := &net.DNSError{Err: "no such host", Name: "missing.example.com", IsNotFound: true}

		r := dns.NewResolver(
			dns.WithTTL(60*time.Second),
			dns.WithLookupFunc(func(_ context.Context, host string) ([]netip.Addr, error) {
				switch host {
				case "missing.example.com":
					if nxCalls.Add(1) == 1 {
						return nil, nxErr
					}
					return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
				case "empty.example.com":
					nxCalls.Add(1)
					return nil, nil
				case "timeout.example.com":
					nxCalls.Add(1)
					return nil, &net.DNSError{Err: "i/o timeout", Name: host, IsTimeout: true}
				default:
					return nil, errors.New("unexpected host")
				}
			}),
		)

		ctx := context.Background()

		// 1. Default 30s negative TTL caches NXDOMAIN without hitting upstream again.
		_, err := r.Resolve(ctx, "missing.example.com")
		var dnsErr *net.DNSError
		if !errors.As(err, &dnsErr) || !dnsErr.IsNotFound {
			t.Fatalf("first NXDOMAIN err = %v, want IsNotFound", err)
		}
		time.Sleep(29 * time.Second)
		_, err = r.Resolve(ctx, "missing.example.com")
		if !errors.As(err, &dnsErr) || !dnsErr.IsNotFound {
			t.Fatalf("cached NXDOMAIN err = %v, want IsNotFound", err)
		}
		if got := nxCalls.Load(); got != 1 {
			t.Fatalf("expected 1 upstream call during 30s negative TTL, got %d", got)
		}

		// After 30s, negative entry expires and fresh lookup succeeds and caches positively.
		time.Sleep(1 * time.Second)
		ip, err := r.Resolve(ctx, "missing.example.com")
		if err != nil || ip != "93.184.216.34" {
			t.Fatalf("post-negative-TTL resolve = (%q, %v), want (93.184.216.34, nil)", ip, err)
		}
		if got := nxCalls.Load(); got != 2 {
			t.Fatalf("expected 2 upstream calls after negative TTL expiry, got %d", got)
		}

		// 2. ErrNoAddresses is also negatively cached.
		before := nxCalls.Load()
		_, err = r.Resolve(ctx, "empty.example.com")
		if !errors.Is(err, dns.ErrNoAddresses) {
			t.Fatalf("empty resolve err = %v, want ErrNoAddresses", err)
		}
		_, err = r.Resolve(ctx, "empty.example.com")
		if !errors.Is(err, dns.ErrNoAddresses) {
			t.Fatalf("cached empty resolve err = %v, want ErrNoAddresses", err)
		}
		if got := nxCalls.Load() - before; got != 1 {
			t.Fatalf("expected 1 upstream call for cached ErrNoAddresses, got %d", got)
		}

		// 3. Transient timeout errors MUST NOT be negatively cached.
		before = nxCalls.Load()
		_, err = r.Resolve(ctx, "timeout.example.com")
		if err == nil {
			t.Fatal("expected timeout error")
		}
		_, err = r.Resolve(ctx, "timeout.example.com")
		if err == nil {
			t.Fatal("expected second timeout error")
		}
		if got := nxCalls.Load() - before; got != 2 {
			t.Fatalf("expected transient DNS timeout NOT to be cached (2 calls), got %d", got)
		}

		// 4. Custom NegativeTTL and disabled NegativeTTL (<= 0).
		var customCalls atomic.Int32
		rShort := dns.NewResolver(
			dns.WithNegativeTTL(5*time.Second),
			dns.WithLookupFunc(func(_ context.Context, _ string) ([]netip.Addr, error) {
				customCalls.Add(1)
				return nil, nxErr
			}),
		)
		_, _ = rShort.Resolve(ctx, "short.example.com")
		time.Sleep(4 * time.Second)
		_, _ = rShort.Resolve(ctx, "short.example.com")
		if customCalls.Load() != 1 {
			t.Fatalf("expected 1 call within 5s NegativeTTL, got %d", customCalls.Load())
		}
		time.Sleep(1 * time.Second)
		_, _ = rShort.Resolve(ctx, "short.example.com")
		if customCalls.Load() != 2 {
			t.Fatalf("expected 2 calls after 5s NegativeTTL expiry, got %d", customCalls.Load())
		}

		var disabledCalls atomic.Int32
		rDisabled := dns.NewResolver(
			dns.WithNegativeTTL(0),
			dns.WithLookupFunc(func(_ context.Context, _ string) ([]netip.Addr, error) {
				disabledCalls.Add(1)
				return nil, nxErr
			}),
		)
		_, _ = rDisabled.Resolve(ctx, "nocache.example.com")
		_, _ = rDisabled.Resolve(ctx, "nocache.example.com")
		if disabledCalls.Load() != 2 {
			t.Fatalf("expected 2 calls when NegativeTTL=0, got %d", disabledCalls.Load())
		}
	})
}

func TestResolverDefaultLookupTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := dns.NewResolver(
			dns.WithLookupFunc(func(ctx context.Context, _ string) ([]netip.Addr, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}),
		)

		start := time.Now()
		_, err := r.Resolve(context.Background(), "blackhole.example.com")
		elapsed := time.Since(start)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Resolve err = %v, want context.DeadlineExceeded", err)
		}
		if elapsed != 5*time.Second {
			t.Fatalf("default lookup timeout elapsed = %v, want 5s", elapsed)
		}
	})
}
