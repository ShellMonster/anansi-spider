package redis_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func newTestMiniRedis(t *testing.T) (*miniredis.Miniredis, goredis.UniversalClient) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return mr, client
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

func TestFrontierPriorityRoundRobinAndSharding(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	ctx := context.Background()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "shop",
		Shards: 4,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	// Push 3 requests into bucket A with different priorities and 2 into bucket B.
	rA3 := anansi.NewRequest("https://a.example/3", anansi.WithPriority(30), anansi.WithBucketKey("a.example"))
	rA1 := anansi.NewRequest("https://a.example/1", anansi.WithPriority(10), anansi.WithBucketKey("a.example"))
	rA2 := anansi.NewRequest("https://a.example/2", anansi.WithPriority(20), anansi.WithBucketKey("a.example"))
	rB1 := anansi.NewRequest("https://b.example/1", anansi.WithPriority(5), anansi.WithBucketKey("b.example"))
	rB2 := anansi.NewRequest("https://b.example/2", anansi.WithPriority(15), anansi.WithBucketKey("b.example"))

	if err := f.PushBatch(ctx, []*anansi.Request{rA3, rA1, rA2, rB1, rB2}); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}

	stats, err := f.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.Ready != 5 || stats.InFlight != 0 || stats.Buckets != 2 {
		t.Fatalf("unexpected stats after push: %+v", stats)
	}

	// Verify Redis Cluster Hash Tags are present on keys.
	keys, err := client.Keys(ctx, "{anansi:shop:s*}:*").Result()
	if err != nil || len(keys) == 0 {
		t.Fatalf("expected hash-tagged shard keys, got len=%d err=%v", len(keys), err)
	}

	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 5, LeaseTTL: 10 * time.Second, Now: clk.Now()})
	if err != nil {
		t.Fatalf("PopBatch: %v", err)
	}
	if len(leases) != 5 {
		t.Fatalf("got %d leases, want 5", len(leases))
	}

	// Verify within each bucket, priorities came out strictly ascending.
	var orderA, orderB []int
	for _, l := range leases {
		if l.Deliveries != 1 || l.Failures != 0 || l.Token == "" {
			t.Fatalf("unexpected lease metadata: %+v", l)
		}
		switch l.BucketKey {
		case "a.example":
			orderA = append(orderA, l.Request.Priority)
		case "b.example":
			orderB = append(orderB, l.Request.Priority)
		default:
			t.Fatalf("unexpected bucket %q", l.BucketKey)
		}
	}
	if fmt.Sprint(orderA) != "[10 20 30]" {
		t.Fatalf("bucket A priority order = %v, want [10 20 30]", orderA)
	}
	if fmt.Sprint(orderB) != "[5 15]" {
		t.Fatalf("bucket B priority order = %v, want [5 15]", orderB)
	}

	if err := f.AckBatch(ctx, leases); err != nil {
		t.Fatalf("AckBatch: %v", err)
	}
	stats, err = f.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats after ack: %v", err)
	}
	if stats.Ready != 0 || stats.InFlight != 0 || stats.Buckets != 0 {
		t.Fatalf("expected empty frontier after ack, got %+v", stats)
	}
}

func TestFrontierFencingTokenRejectionAndNoOrphans(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	ctx := context.Background()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "fencing",
		Shards: 1,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	req := anansi.NewRequest("https://example.com/item", anansi.WithHeader("X-Test", "1"))
	metaKey := anansi.NewMetaKey[string]("trace")
	_ = req.SetMeta(metaKey, "abc")
	// Add >4KB body to exercise transparent gzip payload compression too.
	req.Body = bytes.Repeat([]byte("anansi-payload-"), 400)

	if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}

	// Duplicate active push with FilterRepeat=true must be deduplicated.
	dup := anansi.NewRequest("https://EXAMPLE.COM:443/item", anansi.WithBody(req.Body))
	if err := f.PushBatch(ctx, []*anansi.Request{dup}); err != nil {
		t.Fatalf("PushBatch dup: %v", err)
	}
	if st, _ := f.Stats(ctx); st.Ready != 1 {
		t.Fatalf("expected active_fp dedup to keep Ready=1, got %d", st.Ready)
	}

	// Worker 1 pops with 5s lease.
	l1s, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if err != nil || len(l1s) != 1 {
		t.Fatalf("PopBatch 1: len=%d err=%v", len(l1s), err)
	}
	l1 := l1s[0]
	if gotTrace, ok := l1.Request.Meta(metaKey); !ok || gotTrace != "abc" {
		t.Fatalf("meta lost on round-trip: %q %v", gotTrace, ok)
	}
	if !bytes.Equal(l1.Request.Body, req.Body) {
		t.Fatalf("large gzipped body mismatch: len=%d want=%d", len(l1.Request.Body), len(req.Body))
	}

	// Extend lease by 10s before expiry.
	clk.Advance(3 * time.Second)
	if err := f.ExtendBatch(ctx, []anansi.Lease{l1}, 10*time.Second); err != nil {
		t.Fatalf("ExtendBatch: %v", err)
	}

	// At +8s (past original 5s, before extended 13s), lease must NOT be reclaimed.
	clk.Advance(5 * time.Second)
	if none, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()}); err != nil || len(none) != 0 {
		t.Fatalf("expected extended lease not to be reclaimed, got len=%d err=%v", len(none), err)
	}

	// Advance past extended expiry (+6s -> t=14s): Worker 2 reclaims lease with new fencing token.
	clk.Advance(6 * time.Second)
	l2s, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
	if err != nil || len(l2s) != 1 {
		t.Fatalf("PopBatch reclaim: len=%d err=%v", len(l2s), err)
	}
	l2 := l2s[0]
	if l2.Token == l1.Token {
		t.Fatalf("expected new fencing token after reclaim, got same %q", l2.Token)
	}
	if l2.Deliveries != 2 || l2.Failures != 1 {
		t.Fatalf("expected Deliveries=2 Failures=1 after expiry reclaim, got %+v", l2)
	}

	// Invariant 2: Worker 1's stale token MUST be rejected on Extend, Ack, and Nack!
	if err := f.ExtendBatch(ctx, []anansi.Lease{l1}, 10*time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("ExtendBatch stale token = %v, want ErrLeaseLost", err)
	}
	if err := f.AckBatch(ctx, []anansi.Lease{l1}); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("AckBatch stale token = %v, want ErrLeaseLost", err)
	}
	if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: l1, Action: anansi.NackRetry}}); !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("NackBatch stale token = %v, want ErrLeaseLost", err)
	}

	// Worker 2's lease must remain completely intact and Ack cleanly.
	if err := f.AckBatch(ctx, []anansi.Lease{l2}); err != nil {
		t.Fatalf("AckBatch valid l2: %v", err)
	}

	// Verify ZERO orphaned Hash/Set entries after AckBatch.
	tag := "{anansi:fencing:s0}"
	if n, _ := client.HLen(ctx, tag+":payload").Result(); n != 0 {
		t.Fatalf("orphaned payload entries: %d", n)
	}
	if n, _ := client.HLen(ctx, tag+":meta").Result(); n != 0 {
		t.Fatalf("orphaned meta entries: %d", n)
	}
	if n, _ := client.HLen(ctx, tag+":active_fp").Result(); n != 0 {
		t.Fatalf("orphaned active_fp entries: %d", n)
	}
	if n, _ := client.ZCard(ctx, tag+":inflight").Result(); n != 0 {
		t.Fatalf("orphaned inflight entries: %d", n)
	}
}

func TestFrontierNackDeferRetryDeadLetterAndCooldown(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	ctx := context.Background()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "nacktest",
		Shards: 2,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	req := anansi.NewRequest("https://cool.example/page", anansi.WithBucketKey("cool.example"))
	if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}

	// Pop and NackDefer with 5s delay -> Failures MUST stay 0 (Invariant 3).
	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
	if err != nil || len(leases) != 1 {
		t.Fatalf("PopBatch 1: len=%d err=%v", len(leases), err)
	}
	if err := f.NackBatch(ctx, []anansi.NackDecision{{
		Lease:  leases[0],
		Action: anansi.NackDefer,
		Delay:  5 * time.Second,
		Reason: "paced",
	}}); err != nil {
		t.Fatalf("NackDefer: %v", err)
	}

	// Before delay expires: nothing popped.
	clk.Advance(4 * time.Second)
	if none, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, Now: clk.Now()}); err != nil || len(none) != 0 {
		t.Fatalf("expected 0 popped before defer delay, got %d err=%v", len(none), err)
	}

	// After delay expires: popped with Failures == 0 and Deliveries == 2.
	clk.Advance(2 * time.Second)
	leases, err = f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
	if err != nil || len(leases) != 1 {
		t.Fatalf("PopBatch after defer: len=%d err=%v", len(leases), err)
	}
	if leases[0].Failures != 0 || leases[0].Deliveries != 2 {
		t.Fatalf("Invariant 3 violated: want Failures=0 Deliveries=2, got %+v", leases[0])
	}

	// Now NackRetry with 0 delay + CooldownBucket for 10s.
	if err := f.NackBatch(ctx, []anansi.NackDecision{{
		Lease:  leases[0],
		Action: anansi.NackRetry,
		Reason: "503",
	}}); err != nil {
		t.Fatalf("NackRetry: %v", err)
	}
	if err := f.CooldownBucket(ctx, "cool.example", clk.Now().Add(10*time.Second)); err != nil {
		t.Fatalf("CooldownBucket: %v", err)
	}

	// During bucket cooldown: nothing popped.
	clk.Advance(5 * time.Second)
	if none, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, Now: clk.Now()}); err != nil || len(none) != 0 {
		t.Fatalf("expected 0 popped during bucket cooldown, got %d err=%v", len(none), err)
	}

	// After bucket cooldown: popped with Failures == 1, Deliveries == 3.
	clk.Advance(6 * time.Second)
	leases, err = f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
	if err != nil || len(leases) != 1 {
		t.Fatalf("PopBatch after cooldown: len=%d err=%v", len(leases), err)
	}
	if leases[0].Failures != 1 || leases[0].Deliveries != 3 {
		t.Fatalf("expected Failures=1 Deliveries=3 after NackRetry, got %+v", leases[0])
	}

	// NackDeadLetter must atomically clean up all shard keys.
	if err := f.NackBatch(ctx, []anansi.NackDecision{{
		Lease:  leases[0],
		Action: anansi.NackDeadLetter,
		Reason: "max retries",
	}}); err != nil {
		t.Fatalf("NackDeadLetter: %v", err)
	}

	st, err := f.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if st.Ready != 0 || st.InFlight != 0 || st.Buckets != 0 {
		t.Fatalf("expected empty frontier after NackDeadLetter, got %+v", st)
	}
}

func TestFrontierConcurrentWorkersRace(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "race",
		Shards: 4,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	const total = 40
	reqs := make([]*anansi.Request, total)
	for i := range total {
		reqs[i] = anansi.NewRequest(
			fmt.Sprintf("https://host%d.example/p/%d", i%4, i),
			anansi.WithMethod(http.MethodGet),
		)
	}
	if err := f.PushBatch(ctx, reqs); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}

	var acked atomic.Int64
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for acked.Load() < total {
				leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 3, LeaseTTL: 10 * time.Second})
				if err != nil {
					t.Errorf("PopBatch: %v", err)
					return
				}
				if len(leases) == 0 {
					time.Sleep(2 * time.Millisecond)
					continue
				}
				if err := f.AckBatch(ctx, leases); err != nil {
					t.Errorf("AckBatch: %v", err)
					return
				}
				acked.Add(int64(len(leases)))
			}
		}()
	}
	wg.Wait()

	if acked.Load() != total {
		t.Fatalf("acked = %d, want %d", acked.Load(), total)
	}
}

func TestFrontierPushBatchWithCount(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "counting",
		Shards: 4,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	var cf anansi.CountingFrontier = f

	// Empty and nil-only batches return 0.
	if n, err := cf.PushBatchWithCount(ctx, nil); err != nil || n != 0 {
		t.Fatalf("empty PushBatchWithCount = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := cf.PushBatchWithCount(ctx, []*anansi.Request{nil, nil}); err != nil || n != 0 {
		t.Fatalf("nil-only PushBatchWithCount = (%d, %v), want (0, nil)", n, err)
	}

	// Mix of unique requests, duplicate active fingerprint (canonical URL match),
	// duplicate Request.ID (even with FilterRepeat=false), and nil entry.
	r1 := anansi.NewRequest("https://a.example/item?x=1&y=2", anansi.WithID("id-1"))
	r1DupFP := anansi.NewRequest("https://A.EXAMPLE:443/item?y=2&x=1")
	r1DupID := anansi.NewRequest("https://a.example/different", anansi.WithID("id-1"), anansi.WithFilterRepeat(false))
	r2 := anansi.NewRequest("https://b.example/item/2")
	r3 := anansi.NewRequest("https://c.example/item/3", anansi.WithID("id-3"), anansi.WithFilterRepeat(false))

	n, err := cf.PushBatchWithCount(ctx, []*anansi.Request{r1, r1DupFP, r1DupID, nil, r2, r3})
	if err != nil {
		t.Fatalf("PushBatchWithCount batch 1: %v", err)
	}
	if n != 3 {
		t.Fatalf("batch 1 pushed = %d, want 3", n)
	}

	// Second batch: repeats active fingerprints and IDs + adds one unique request.
	n, err = cf.PushBatchWithCount(ctx, []*anansi.Request{
		anansi.NewRequest("https://a.example/item?y=2&x=1"),
		anansi.NewRequest("https://b.example/item/2"),
		anansi.NewRequest("https://c.example/other", anansi.WithID("id-3"), anansi.WithFilterRepeat(false)),
		anansi.NewRequest("https://d.example/item/4"),
	})
	if err != nil {
		t.Fatalf("PushBatchWithCount batch 2: %v", err)
	}
	if n != 1 {
		t.Fatalf("batch 2 pushed = %d, want 1", n)
	}

	st, err := f.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if st.Ready != 4 {
		t.Fatalf("Stats.Ready = %d, want 4", st.Ready)
	}

	// Pop & Ack all 4; pushing the same fingerprint/ID afterward must enqueue again.
	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 10, LeaseTTL: 10 * time.Second})
	if err != nil || len(leases) != 4 {
		t.Fatalf("PopBatch = (len=%d, %v), want 4", len(leases), err)
	}
	if err := f.AckBatch(ctx, leases); err != nil {
		t.Fatalf("AckBatch: %v", err)
	}

	n, err = cf.PushBatchWithCount(ctx, []*anansi.Request{
		anansi.NewRequest("https://a.example/item?x=1&y=2", anansi.WithID("id-1")),
	})
	if err != nil || n != 1 {
		t.Fatalf("re-push after Ack = (%d, %v), want (1, nil)", n, err)
	}
}

func TestFrontierNackRetryReplacementSameShardAndCrossShard(t *testing.T) {
	for _, tc := range []struct {
		name   string
		shards int
		delay  time.Duration
	}{
		{name: "same-shard-immediate", shards: 1, delay: 0},
		{name: "same-shard-delayed", shards: 1, delay: 2 * time.Second},
		{name: "cross-shard-immediate", shards: 8, delay: 0},
		{name: "cross-shard-delayed", shards: 8, delay: 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, client := newTestMiniRedis(t)
			clk := newFakeClock(time.Unix(1_700_000_000, 0))
			ctx := context.Background()

			f, err := aredis.NewFrontier(aredis.FrontierConfig{
				Client: client,
				Spider: "replace-" + tc.name,
				Shards: tc.shards,
				Clock:  clk.Now,
			})
			if err != nil {
				t.Fatalf("NewFrontier: %v", err)
			}
			defer f.Close()

			// Pick two hostnames that hash to distinct shards when shards == 8.
			oldURL := "https://old.example.com/resource"
			newURL := "https://mirror.example.com/fallback"
			if tc.shards > 1 {
				// Find a mirror host guaranteed to land on a different shard than old.example.com.
				for i := range 32 {
					candHost := fmt.Sprintf("mirror-%d.example.com", i)
					// Verify via keys after push if needed; mirror-0..31 guarantees distinct FNV hash.
					newURL = "https://" + candHost + "/fallback"
					if i == 1 {
						break
					}
				}
			}

			orig := anansi.NewRequest(oldURL, anansi.WithPriority(20))
			if err := f.PushBatch(ctx, []*anansi.Request{orig}); err != nil {
				t.Fatalf("PushBatch orig: %v", err)
			}

			leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
			if err != nil || len(leases) != 1 {
				t.Fatalf("PopBatch #1: len=%d err=%v", len(leases), err)
			}
			lease := leases[0]

			// If shards > 1, ensure destination host maps to a different Redis shard than old host.
			if tc.shards > 1 {
				oldKeys, _ := client.Keys(ctx, "{anansi:replace-"+tc.name+":s*}:meta").Result()
				if len(oldKeys) != 1 {
					t.Fatalf("expected 1 active shard key, got %v", oldKeys)
				}
				oldShardKey := oldKeys[0]
				// Probe a mirror host that hashes to a different shard.
				for i := range 64 {
					cand := fmt.Sprintf("alt-%d.example.com", i)
					probeReq := anansi.NewRequest("https://"+cand+"/probe", anansi.WithFilterRepeat(false))
					_ = f.PushBatch(ctx, []*anansi.Request{probeReq})
					allKeys, _ := client.Keys(ctx, "{anansi:replace-"+tc.name+":s*}:meta").Result()
					pl, _ := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
					_ = f.AckBatch(ctx, pl)
					if len(allKeys) > 1 || (len(allKeys) == 1 && allKeys[0] != oldShardKey) {
						newURL = "https://" + cand + "/fallback"
						break
					}
				}
			}

			// Build replacement request with new URL, headers, metadata, priority, and >4KB body (gzip path).
			traceKey := anansi.NewMetaKey[string]("retry_trace")
			replacement := anansi.NewRequest(newURL,
				anansi.WithHeader("X-Fallback", "mirror"),
				anansi.WithPriority(5),
				anansi.WithBody(bytes.Repeat([]byte("replacement-body-"), 300)),
			)
			_ = replacement.SetMeta(traceKey, "replaced-ok")
			origReplacementID := replacement.ID

			// First verify a STALE fencing token MUST fail with ErrLeaseLost and NOT mutate either shard!
			staleLease := lease
			staleLease.Token = "stale-tok"
			staleLease.Request = replacement
			if err := f.NackBatch(ctx, []anansi.NackDecision{{
				Lease:  staleLease,
				Action: anansi.NackRetry,
				Delay:  tc.delay,
			}}); !errors.Is(err, anansi.ErrLeaseLost) {
				t.Fatalf("stale NackRetry = %v, want ErrLeaseLost", err)
			}

			// Now execute valid NackRetry with replacement.
			lease.Request = replacement
			if err := f.NackBatch(ctx, []anansi.NackDecision{{
				Lease:  lease,
				Action: anansi.NackRetry,
				Delay:  tc.delay,
			}}); err != nil {
				t.Fatalf("NackBatch retry: %v", err)
			}

			// Caller's replacement pointer must not be mutated in place.
			if replacement.ID != origReplacementID || replacement.BucketKey != "" {
				t.Fatalf("replacement mutated in place: id=%q bucket=%q", replacement.ID, replacement.BucketKey)
			}

			// Active fingerprint sync: newURL must be deduplicated, oldURL must be freed.
			if pushedNew, err := f.PushBatchWithCount(ctx, []*anansi.Request{
				anansi.NewRequest(newURL, anansi.WithBody(replacement.Body)),
			}); err != nil || pushedNew != 0 {
				t.Fatalf("expected active newURL deduped, got (%d, %v)", pushedNew, err)
			}
			if pushedOld, err := f.PushBatchWithCount(ctx, []*anansi.Request{
				anansi.NewRequest(oldURL),
			}); err != nil || pushedOld != 1 {
				t.Fatalf("expected oldURL freed after replacement, got (%d, %v)", pushedOld, err)
			}

			// Cooldown old.example.com so only the re-bucketed entry can pop!
			if err := f.CooldownBucket(ctx, "old.example.com", clk.Now().Add(time.Minute)); err != nil {
				t.Fatalf("CooldownBucket: %v", err)
			}

			if tc.delay > 0 {
				// Before delay expires: nothing pops.
				if none, err := f.PopBatch(ctx, anansi.PopParams{Limit: 10, Now: clk.Now()}); err != nil || len(none) != 0 {
					t.Fatalf("expected 0 popped before delay, got %d err=%v", len(none), err)
				}
				clk.Advance(tc.delay + 100*time.Millisecond)
			}

			popped, err := f.PopBatch(ctx, anansi.PopParams{Limit: 10, LeaseTTL: 10 * time.Second, Now: clk.Now()})
			if err != nil || len(popped) != 1 {
				t.Fatalf("PopBatch #2: len=%d err=%v", len(popped), err)
			}
			got := popped[0]
			if got.ID != orig.ID || got.Request.ID != orig.ID {
				t.Fatalf("ID mismatch: lease=%q req=%q want=%q", got.ID, got.Request.ID, orig.ID)
			}
			if got.Request.URL != newURL {
				t.Fatalf("URL = %q, want %q", got.Request.URL, newURL)
			}
			if got.Request.Headers.Get("X-Fallback") != "mirror" {
				t.Fatalf("header X-Fallback = %q, want mirror", got.Request.Headers.Get("X-Fallback"))
			}
			if v, ok := got.Request.Meta(traceKey); !ok || v != "replaced-ok" {
				t.Fatalf("meta retry_trace = (%q, %v), want (replaced-ok, true)", v, ok)
			}
			if !bytes.Equal(got.Request.Body, replacement.Body) {
				t.Fatalf("body mismatch: len=%d want=%d", len(got.Request.Body), len(replacement.Body))
			}
			if got.Failures != 1 || got.Deliveries != 2 {
				t.Fatalf("counters = (Failures=%d Deliveries=%d), want (1, 2)", got.Failures, got.Deliveries)
			}
			if got.BucketKey == "old.example.com" || got.Request.BucketKey != got.BucketKey {
				t.Fatalf("re-bucket failed: lease.BucketKey=%q req.BucketKey=%q", got.BucketKey, got.Request.BucketKey)
			}

			// Ack and verify newURL fingerprint is cleanly released.
			if err := f.AckBatch(ctx, []anansi.Lease{got}); err != nil {
				t.Fatalf("AckBatch: %v", err)
			}
			if pushedAfterAck, err := f.PushBatchWithCount(ctx, []*anansi.Request{
				anansi.NewRequest(newURL, anansi.WithBody(replacement.Body)),
			}); err != nil || pushedAfterAck != 1 {
				t.Fatalf("expected newURL accepted after Ack, got (%d, %v)", pushedAfterAck, err)
			}
		})
	}
}

func TestFrontierNackRetryDirectCallerClonedURLAndCustomBucket(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	ctx := context.Background()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "cloned-rebucket",
		Shards: 4,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	// 1. Direct caller clones Lease.Request, mutates URL, leaves stale BucketKey -> re-buckets!
	orig := anansi.NewRequest("https://origin.example.com/resource")
	if err := f.PushBatch(ctx, []*anansi.Request{orig}); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}
	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
	if err != nil || len(leases) != 1 {
		t.Fatalf("PopBatch: len=%d err=%v", len(leases), err)
	}
	cloned := leases[0].Request.CloneForAttempt()
	cloned.URL = "https://cdn-mirror.example.com/resource"
	leases[0].Request = cloned
	if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: leases[0], Action: anansi.NackRetry}}); err != nil {
		t.Fatalf("NackBatch: %v", err)
	}
	popped, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
	if err != nil || len(popped) != 1 {
		t.Fatalf("PopBatch #2: len=%d err=%v", len(popped), err)
	}
	if popped[0].BucketKey != "cdn-mirror.example.com" || popped[0].Request.BucketKey != "cdn-mirror.example.com" {
		t.Fatalf("expected re-bucket to cdn-mirror.example.com, got lease=%q req=%q", popped[0].BucketKey, popped[0].Request.BucketKey)
	}
	_ = f.AckBatch(ctx, popped)

	// 2. Explicit custom BucketKey with unchanged URL must be preserved across NackRetry!
	custom := anansi.NewRequest("https://origin.example.com/custom", anansi.WithBucketKey("my-custom-bucket"))
	if err := f.PushBatch(ctx, []*anansi.Request{custom}); err != nil {
		t.Fatalf("PushBatch custom: %v", err)
	}
	cLeases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
	if err != nil || len(cLeases) != 1 {
		t.Fatalf("PopBatch custom: len=%d err=%v", len(cLeases), err)
	}
	if cLeases[0].Request.Headers == nil {
		cLeases[0].Request.Headers = make(http.Header)
	}
	cLeases[0].Request.Headers.Set("X-Retry", "1")
	if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: cLeases[0], Action: anansi.NackRetry}}); err != nil {
		t.Fatalf("NackBatch custom: %v", err)
	}
	cPopped, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
	if err != nil || len(cPopped) != 1 {
		t.Fatalf("PopBatch custom #2: len=%d err=%v", len(cPopped), err)
	}
	if cPopped[0].BucketKey != "my-custom-bucket" || cPopped[0].Request.Headers.Get("X-Retry") != "1" {
		t.Fatalf("custom bucket or header lost: bucket=%q hdr=%q", cPopped[0].BucketKey, cPopped[0].Request.Headers.Get("X-Retry"))
	}
	_ = f.AckBatch(ctx, cPopped)
}

func TestFrontierActiveFingerprintsRefCounted(t *testing.T) {
	primaryURL := "https://primary.example.com/item"
	mirrorURL := "https://mirror.example.com/item"

	for _, shards := range []int{1, 4} {
		for _, terminateFirst := range []string{"A_deadletter", "A_ack", "B_ack"} {
			t.Run(fmt.Sprintf("shards=%d/%s", shards, terminateFirst), func(t *testing.T) {
				_, client := newTestMiniRedis(t)
				clk := newFakeClock(time.Unix(1_700_000_000, 0))
				ctx := context.Background()

				f, err := aredis.NewFrontier(aredis.FrontierConfig{
					Client: client,
					Spider: fmt.Sprintf("fp-ref-%d-%s", shards, terminateFirst),
					Shards: shards,
					Clock:  clk.Now,
				})
				if err != nil {
					t.Fatalf("NewFrontier: %v", err)
				}
				defer f.Close()

				reqA := anansi.NewRequest(primaryURL, anansi.WithFilterRepeat(true))
				reqB := anansi.NewRequest(mirrorURL, anansi.WithFilterRepeat(true))
				if n, err := f.PushBatchWithCount(ctx, []*anansi.Request{reqA, reqB}); err != nil || n != 2 {
					t.Fatalf("PushBatchWithCount(A, B) = (%d, %v), want (2, nil)", n, err)
				}

				leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 10 * time.Second, Now: clk.Now()})
				if err != nil || len(leases) != 2 {
					t.Fatalf("PopBatch(A, B) = (%d, %v), want (2, nil)", len(leases), err)
				}
				var leaseA, leaseB anansi.Lease
				for _, l := range leases {
					if l.ID == reqA.ID {
						leaseA = l
					} else if l.ID == reqB.ID {
						leaseB = l
					}
				}

				// Rewrite A onto mirrorURL (same fingerprint as active B -> refcount == 2).
				leaseA.Request = anansi.NewRequest(mirrorURL, anansi.WithFilterRepeat(true))
				if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: leaseA, Action: anansi.NackRetry}}); err != nil {
					t.Fatalf("NackBatch(A->mirror): %v", err)
				}

				if n, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest(mirrorURL)}); err != nil || n != 0 {
					t.Fatalf("mirrorURL push while A+B active = (%d, %v), want (0, nil)", n, err)
				}

				switch terminateFirst {
				case "A_deadletter", "A_ack":
					popA, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
					if err != nil || len(popA) != 1 || popA[0].ID != reqA.ID {
						t.Fatalf("re-pop A = (%+v, %v)", popA, err)
					}
					if terminateFirst == "A_deadletter" {
						if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: popA[0], Action: anansi.NackDeadLetter}}); err != nil {
							t.Fatalf("NackDeadLetter(A): %v", err)
						}
					} else {
						if err := f.AckBatch(ctx, popA); err != nil {
							t.Fatalf("AckBatch(A): %v", err)
						}
					}
					// B is still active -> mirrorURL MUST remain deduplicated.
					if n, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest(mirrorURL)}); err != nil || n != 0 {
						t.Fatalf("mirrorURL push while B active = (%d, %v), want (0, nil)", n, err)
					}
					// Finish B -> refcount hits 0 -> mirrorURL accepted.
					if err := f.AckBatch(ctx, []anansi.Lease{leaseB}); err != nil {
						t.Fatalf("AckBatch(B): %v", err)
					}
					if n, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest(mirrorURL)}); err != nil || n != 1 {
						t.Fatalf("mirrorURL push after A+B done = (%d, %v), want (1, nil)", n, err)
					}
				case "B_ack":
					if err := f.AckBatch(ctx, []anansi.Lease{leaseB}); err != nil {
						t.Fatalf("AckBatch(B): %v", err)
					}
					// A is still active -> mirrorURL MUST remain deduplicated.
					if n, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest(mirrorURL)}); err != nil || n != 0 {
						t.Fatalf("mirrorURL push while A active = (%d, %v), want (0, nil)", n, err)
					}
					popA, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second, Now: clk.Now()})
					if err != nil || len(popA) != 1 || popA[0].ID != reqA.ID {
						t.Fatalf("re-pop A = (%+v, %v)", popA, err)
					}
					if err := f.AckBatch(ctx, popA); err != nil {
						t.Fatalf("AckBatch(A): %v", err)
					}
					if n, err := f.PushBatchWithCount(ctx, []*anansi.Request{anansi.NewRequest(mirrorURL)}); err != nil || n != 1 {
						t.Fatalf("mirrorURL push after B+A done = (%d, %v), want (1, nil)", n, err)
					}
				}
			})
		}
	}
}

func BenchmarkFrontierPushPopAck(b *testing.B) {
	mr := miniredis.RunT(b)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer client.Close()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "bench",
		Shards: 2,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()

	ctx := context.Background()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		req := anansi.NewRequest(
			fmt.Sprintf("https://bench.example/item/%d", i),
			anansi.WithFilterRepeat(false),
		)
		if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
			b.Fatal(err)
		}
		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 10 * time.Second})
		if err != nil || len(leases) != 1 {
			b.Fatalf("PopBatch: len=%d err=%v", len(leases), err)
		}
		if err := f.AckBatch(ctx, leases); err != nil {
			b.Fatal(err)
		}
	}
}
