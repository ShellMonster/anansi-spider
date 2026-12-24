//go:build integration

package redis_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

func newHookedRealRedis(t *testing.T) (goredis.UniversalClient, *auditHook) {
	t.Helper()
	client := newRealRedisClient(t)
	hook := &auditHook{}
	client.AddHook(hook)
	return client, hook
}

func TestIntegrationAuditFixesAll(t *testing.T) {
	ctx := context.Background()

	t.Run("P0-1_CrossShardNackRetryDurabilityAndIdempotency", func(t *testing.T) {
		client, hook := newHookedRealRedis(t)
		clk := newFakeClock(time.Unix(1_760_000_000, 0))
		bA, bB := findCrossShardBuckets(t, client, "int-p01", 8)

		f, err := aredis.NewFrontier(aredis.FrontierConfig{Client: client, Spider: "int-p01", Shards: 8, Clock: clk.Now})
		if err != nil {
			t.Fatalf("NewFrontier: %v", err)
		}
		defer f.Close()

		req := anansi.NewRequest("https://"+bA+"/1", anansi.WithBucketKey(bA), anansi.WithFilterRepeat(true))
		if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
			t.Fatalf("PushBatch: %v", err)
		}
		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
		if err != nil || len(leases) != 1 {
			t.Fatalf("PopBatch: len=%d err=%v", len(leases), err)
		}

		// Fail Phase 2 move-in -> request must survive in oldShard and reclaim cleanly.
		var failed atomic.Bool
		hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
			name := strings.ToUpper(cmd.Name())
			if (name == "EVALSHA" || name == "EVAL") && len(cmd.Args()) >= 3 {
				if numKeys, ok := cmd.Args()[2].(int); ok && numKeys == 7 && failed.CompareAndSwap(false, true) {
					return errors.New("injected move-in failure")
				}
			}
			return next(ctx, cmd)
		})
		retryLease := leases[0]
		retryLease.Request = leases[0].Request.CloneForAttempt()
		retryLease.Request.URL = "https://" + bB + "/moved"
		retryLease.Request.BucketKey = bB
		if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: retryLease, Action: anansi.NackRetry}}); err == nil {
			t.Fatalf("expected move-in error")
		}
		hook.SetProcess(nil)

		// Phase 1 move-grace (30s, R-01) keeps oldShard protected at +6s; reclaimable after +31s.
		clk.Advance(6 * time.Second)
		if early, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()}); err != nil || len(early) != 0 {
			t.Fatalf("expected move-grace protection at +6s, got (%+v, %v)", early, err)
		}
		clk.Advance(25 * time.Second)
		reclaimed, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
		if err != nil || len(reclaimed) != 1 || reclaimed[0].ID != req.ID {
			t.Fatalf("reclaim after Phase 2 failure: %+v err=%v", reclaimed, err)
		}

		// Fail Phase 3 once, then retry NackBatch to prove idempotent move-in + zero active_fp leak.
		var p3Failed atomic.Bool
		var nackCalls atomic.Int32
		hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
			name := strings.ToUpper(cmd.Name())
			if (name == "EVALSHA" || name == "EVAL") && len(cmd.Args()) >= 3 {
				if numKeys, ok := cmd.Args()[2].(int); ok && numKeys == 8 {
					if nackCalls.Add(1) == 2 && p3Failed.CompareAndSwap(false, true) {
						return errors.New("injected phase3 error")
					}
				}
			}
			return next(ctx, cmd)
		})
		retryLease2 := reclaimed[0]
		retryLease2.Request = reclaimed[0].Request.CloneForAttempt()
		retryLease2.Request.URL = "https://" + bB + "/moved"
		retryLease2.Request.BucketKey = bB
		if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: retryLease2, Action: anansi.NackRetry}}); err == nil {
			t.Fatalf("expected phase3 error")
		}
		hook.SetProcess(nil)

		if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: retryLease2, Action: anansi.NackRetry}}); err != nil {
			t.Fatalf("idempotent retry NackBatch: %v", err)
		}
		moved, err := f.PopBatch(ctx, anansi.PopParams{Limit: 4, LeaseTTL: 5 * time.Second, Now: clk.Now()})
		if err != nil || len(moved) != 1 || moved[0].BucketKey != bB {
			t.Fatalf("PopBatch moved: %+v err=%v", moved, err)
		}
		if err := f.AckBatch(ctx, moved); err != nil {
			t.Fatalf("AckBatch: %v", err)
		}
		fpKeys, _ := client.Keys(ctx, "{anansi:int-p01:s*}:active_fp").Result()
		for _, k := range fpKeys {
			if n, _ := client.HLen(ctx, k).Result(); n != 0 {
				t.Fatalf("leaked active_fp in %s: %d", k, n)
			}
		}
	})

	t.Run("P0-2_PayloadCapAndPoisonPillRecovery", func(t *testing.T) {
		client := newRealRedisClient(t)
		clk := newFakeClock(time.Unix(1_760_000_000, 0))

		f, err := aredis.NewFrontier(aredis.FrontierConfig{Client: client, Spider: "int-p02", Shards: 1, Clock: clk.Now})
		if err != nil {
			t.Fatalf("NewFrontier: %v", err)
		}
		defer f.Close()

		hugeReq := anansi.NewRequest("https://huge.test/1", anansi.WithBody(bytes.Repeat([]byte("A"), (64<<20)+1024)))
		if err := f.PushBatch(ctx, []*anansi.Request{hugeReq}); !errors.Is(err, aredis.ErrPayloadTooLarge) {
			t.Fatalf("PushBatch(>64MiB) = %v, want ErrPayloadTooLarge", err)
		}

		r1 := anansi.NewRequest("https://mix.test/1", anansi.WithBucketKey("mix.test"), anansi.WithPriority(1))
		r2 := anansi.NewRequest("https://mix.test/2", anansi.WithBucketKey("mix.test"), anansi.WithPriority(2))
		if err := f.PushBatch(ctx, []*anansi.Request{r1, r2}); err != nil {
			t.Fatalf("PushBatch: %v", err)
		}

		var gzBuf bytes.Buffer
		gw, _ := gzip.NewWriterLevel(&gzBuf, gzip.BestSpeed)
		chunk := bytes.Repeat([]byte("Z"), 1<<20)
		for range 65 {
			_, _ = gw.Write(chunk)
		}
		_ = gw.Close()
		if err := client.HSet(ctx, "{anansi:int-p02:s0}:payload", r1.ID, gzBuf.String()).Err(); err != nil {
			t.Fatalf("inject poison payload: %v", err)
		}

		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 5 * time.Second, Now: clk.Now()})
		if !errors.Is(err, aredis.ErrCorruptPayload) || !errors.Is(err, anansi.ErrLeaseLost) || len(leases) != 1 || leases[0].ID != r2.ID || leases[0].Failures != 0 {
			t.Fatalf("PopBatch with poison pill = (%+v, %v), want [r2 with Failures=0] + ErrCorruptPayload/ErrLeaseLost", leases, err)
		}
		if err := f.AckBatch(ctx, leases); err != nil {
			t.Fatalf("AckBatch: %v", err)
		}
		if st, _ := f.Stats(ctx); st.Ready != 0 || st.InFlight != 0 {
			t.Fatalf("poison pill not cleaned up: %+v", st)
		}

		dlq, err := aredis.NewDeadLetterSink(aredis.DeadLetterConfig{Client: client, Spider: "int-p02-dlq"})
		if err != nil {
			t.Fatalf("NewDeadLetterSink: %v", err)
		}
		defer dlq.Close()
		if err := client.XAdd(ctx, &goredis.XAddArgs{Stream: dlq.Key(), Values: map[string]any{"w": gzBuf.String()}}).Err(); err != nil {
			t.Fatalf("inject poison DLQ: %v", err)
		}
		if err := dlq.WriteBatch(ctx, []anansi.DeadLetterRecord{{ID: "ok-1", Reason: "err", Request: r2}}); err != nil {
			t.Fatalf("WriteBatch healthy DLQ: %v", err)
		}
		recs, err := dlq.ReadBatch(ctx, 1)
		if err != nil || len(recs) != 1 || recs[0].ID != "ok-1" {
			t.Fatalf("ReadBatch skipped poison = (%+v, %v), want [ok-1]", recs, err)
		}
	})

	t.Run("P1-5_Exact64BitPriorityAndNonWrappingFIFO", func(t *testing.T) {
		client := newRealRedisClient(t)
		clk := newFakeClock(time.Unix(1_760_000_000, 0))
		f, err := aredis.NewFrontier(aredis.FrontierConfig{Client: client, Spider: "int-p15", Shards: 1, Clock: clk.Now})
		if err != nil {
			t.Fatalf("NewFrontier: %v", err)
		}
		defer f.Close()

		if err := client.Set(ctx, "{anansi:int-p15:s0}:enq_seq", "999999999", 0).Err(); err != nil {
			t.Fatalf("seed enq_seq: %v", err)
		}
		reqs := []*anansi.Request{
			anansi.NewRequest("https://p.test/ns-hi", anansi.WithID("a-ns-hi"), anansi.WithBucketKey("p.test"), anansi.WithPriority(1750000000000000100)),
			anansi.NewRequest("https://p.test/ns-lo", anansi.WithID("z-ns-lo"), anansi.WithBucketKey("p.test"), anansi.WithPriority(1750000000000000001)),
			anansi.NewRequest("https://p.test/20m-1", anansi.WithID("z-first"), anansi.WithBucketKey("p.test"), anansi.WithPriority(20_000_000)),
			anansi.NewRequest("https://p.test/20m-2", anansi.WithID("a-second"), anansi.WithBucketKey("p.test"), anansi.WithPriority(20_000_000)),
			anansi.NewRequest("https://p.test/min", anansi.WithID("id-min"), anansi.WithBucketKey("p.test"), anansi.WithPriority(math.MinInt64)),
		}
		if err := f.PushBatch(ctx, reqs); err != nil {
			t.Fatalf("PushBatch: %v", err)
		}
		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: len(reqs), LeaseTTL: 5 * time.Second, Now: clk.Now()})
		if err != nil || len(leases) != len(reqs) {
			t.Fatalf("PopBatch: len=%d err=%v", len(leases), err)
		}
		var got []string
		for _, l := range leases {
			got = append(got, l.ID)
		}
		want := []string{"id-min", "z-first", "a-second", "z-ns-lo", "a-ns-hi"}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("real redis pop order = %v, want %v", got, want)
		}
	})

	t.Run("P1-6_P1-7_P3-2_AccountPoolAndProxyPool", func(t *testing.T) {
		client := newRealRedisClient(t)
		nyLoc, err := time.LoadLocation("America/New_York")
		if err != nil {
			t.Skipf("America/New_York tzdata unavailable: %v", err)
		}
		second0130 := time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC)
		clk := newFakeClock(second0130)

		started := make(chan struct{})
		proceed := make(chan struct{})
		ap, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
			Client:     client,
			Spider:     "int-p16-p17-p32",
			Clock:      clk.Now,
			Location:   nyLoc,
			ReloginTTL: 10 * time.Second,
			ReloginFunc: func(_ context.Context, acct anansi.Account) (anansi.Account, error) {
				close(started)
				<-proceed
				acct.Cookies = []*http.Cookie{{Name: "sid", Value: "stale-v1"}}
				return acct, nil
			},
		})
		if err != nil {
			t.Fatalf("NewAccountPool: %v", err)
		}
		defer ap.Close()

		// P3-2: DST fall-back repeated hour.
		if err := ap.Add(ctx, anansi.Account{ID: "dst", WorkHours: [2]int{2, 18}}); err != nil {
			t.Fatalf("Add dst: %v", err)
		}
		_, err = ap.Acquire(ctx, "dst.test")
		if wait, ok := anansi.RetryAfter(err); !ok || wait != 30*time.Minute {
			t.Fatalf("DST RetryAfter = (%v, %v), want (30m, true)", wait, ok)
		}
		_ = ap.Remove(ctx, "dst")

		// P1-6: Delimiter injection in AccountPool.
		if err := ap.Add(ctx, anansi.Account{ID: "brand"}, anansi.Account{ID: "brand|vip"}); err != nil {
			t.Fatalf("Add accounts: %v", err)
		}
		if err := ap.Report(ctx, anansi.AccountOutcome{AccountID: "brand|vip", Host: "shop|1.test", Cooldown: 10 * time.Minute}); err != nil {
			t.Fatalf("Report brand|vip: %v", err)
		}
		if err := ap.Remove(ctx, "brand"); err != nil {
			t.Fatalf("Remove brand: %v", err)
		}
		if _, err := ap.Acquire(ctx, "shop|1.test"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("brand|vip cooldown wiped by Remove(brand): err=%v", err)
		}

		// P1-7: Expired relogin lease must not clobber fresh credentials.
		done := make(chan error, 1)
		go func() {
			done <- ap.Report(ctx, anansi.AccountOutcome{AccountID: "brand|vip", NeedRelogin: true})
		}()
		<-started
		clk.Advance(15 * time.Second)
		if err := ap.Add(ctx, anansi.Account{ID: "brand|vip", Cookies: []*http.Cookie{{Name: "sid", Value: "v2"}}}); err != nil {
			t.Fatalf("Add v2: %v", err)
		}
		close(proceed)
		if err := <-done; err != nil {
			t.Fatalf("stalled Report: %v", err)
		}
		l, err := ap.Acquire(ctx, "fresh.test")
		if err != nil || len(l.Account.Cookies) != 1 || l.Account.Cookies[0].Value != "v2" {
			t.Fatalf("v2 credentials clobbered on real redis: %+v err=%v", l, err)
		}

		// P1-6: ProxyPool with '|' in ProxyID and Host.
		pp, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
			Client:         client,
			Spider:         "int-p16-proxy",
			DisableRefresh: true,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewProxyPool: %v", err)
		}
		defer pp.Close()
		if err := pp.Add(ctx,
			anansi.ProxyEndpoint{ID: "p", URL: "http://10.0.0.1:8080"},
			anansi.ProxyEndpoint{ID: "p|2", URL: "http://10.0.0.2:8080"},
		); err != nil {
			t.Fatalf("Add proxies: %v", err)
		}
		pp.Report(ctx, anansi.ProxyOutcome{ProxyID: "p|2", Host: "foo|bar.test", Success: false, Cooldown: 10 * time.Minute})
		if err := pp.RefreshSnapshot(ctx); err != nil {
			t.Fatalf("RefreshSnapshot: %v", err)
		}
		if err := pp.Remove(ctx, "p"); err != nil {
			t.Fatalf("Remove p: %v", err)
		}
		cands, err := pp.SampleCandidates(ctx, "foo|bar.test", 5)
		if err != nil || len(cands) != 0 {
			t.Fatalf("p|2 cooldown on foo|bar.test lost on real redis: %+v err=%v", cands, err)
		}
	})

	t.Run("P1-8_ProxyPoolRefreshVsReportNoResurrection", func(t *testing.T) {
		client, hook := newHookedRealRedis(t)
		clk := newFakeClock(time.Unix(1_760_000_000, 0))
		pp, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
			Client:         client,
			Spider:         "int-p18",
			DisableRefresh: true,
			MaxFailedTimes: 1,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewProxyPool: %v", err)
		}
		defer pp.Close()
		if err := pp.Add(ctx,
			anansi.ProxyEndpoint{ID: "p1", URL: "http://10.0.0.1:8080"},
			anansi.ProxyEndpoint{ID: "p2", URL: "http://10.0.0.2:8080"},
		); err != nil {
			t.Fatalf("Add: %v", err)
		}

		fetched := make(chan struct{})
		resume := make(chan struct{})
		var paused atomic.Bool
		hook.SetPipeline(func(ctx context.Context, cmds []goredis.Cmder, next goredis.ProcessPipelineHook) error {
			err := next(ctx, cmds)
			if len(cmds) == 4 && strings.EqualFold(cmds[0].Name(), "hgetall") && paused.CompareAndSwap(false, true) {
				close(fetched)
				<-resume
			}
			return err
		})
		done := make(chan error, 1)
		go func() { done <- pp.RefreshSnapshot(ctx) }()
		<-fetched

		pp.Report(ctx, anansi.ProxyOutcome{ProxyID: "p1", Host: "t.test", Success: false})
		pp.Report(ctx, anansi.ProxyOutcome{ProxyID: "p2", Host: "t.test", Success: true, Cooldown: 10 * time.Minute})
		close(resume)
		if err := <-done; err != nil {
			t.Fatalf("RefreshSnapshot: %v", err)
		}
		hook.SetPipeline(nil)

		if pp.Len() != 1 {
			t.Fatalf("evicted proxy resurrected on real redis: Len()=%d", pp.Len())
		}
		if cands, _ := pp.SampleCandidates(ctx, "t.test", 5); len(cands) != 0 {
			t.Fatalf("cooled proxy resurrected on real redis: %+v", cands)
		}
	})

	t.Run("P1-9_P2-3_P3-1_BloomRateLimiterAndSpiderBraces", func(t *testing.T) {
		client, hook := newHookedRealRedis(t)
		clk := newFakeClock(time.Unix(1_760_000_000, 0))

		// P1-9: NaN FPRate rejected + BF.RESERVE before meta pin.
		if _, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
			Client: client,
			Spider: "int-p19-nan",
			Mode:   anansi.BloomNative,
			FPRate: math.NaN(),
		}); err == nil {
			t.Fatalf("expected error on NaN FPRate")
		}
		var mu sync.Mutex
		var order []string
		hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
			switch strings.ToUpper(cmd.Name()) {
			case "BF.RESERVE":
				mu.Lock()
				order = append(order, "BF.RESERVE")
				mu.Unlock()
				return nil
			case "EVALSHA", "EVAL":
				mu.Lock()
				order = append(order, "PIN_META")
				mu.Unlock()
			}
			return next(ctx, cmd)
		})
		bf, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
			Client:          client,
			Spider:          "int-p19-stack",
			Mode:            anansi.BloomRedisStack,
			ExpectedItems:   25000,
			FPRate:          0.005,
			ProbeRedisBloom: func(context.Context) (bool, error) { return true, nil },
		})
		hook.SetProcess(nil)
		if err != nil {
			t.Fatalf("NewBloomFilter redis_stack: %v", err)
		}
		_ = bf.Close()
		if len(order) < 2 || order[0] != "PIN_META" || order[len(order)-1] != "BF.RESERVE" {
			t.Fatalf("expected PIN_META before BF.RESERVE on real redis (R-05), got %v", order)
		}

		// P2-3: NaN rejected and ultra-small rate PEXPIRE capped on real Redis.
		rl, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{Client: client, Spider: "int-p23", Clock: clk.Now})
		if err != nil {
			t.Fatalf("NewRateLimiter: %v", err)
		}
		defer rl.Close()
		if _, err := rl.ReservePacing(ctx, []anansi.RateConstraint{{
			Scope: anansi.ScopeDomain, Key: "x.test", Rule: anansi.RateRule{Rate: math.NaN(), Burst: 1},
		}}); err == nil {
			t.Fatalf("expected NaN rate error")
		}
		tiny := []anansi.RateConstraint{{
			Scope: anansi.ScopeDomain, Key: "tiny.test", Rule: anansi.RateRule{Rate: 1e-16, Burst: 1},
		}}
		if dec, err := rl.ReservePacing(ctx, tiny); err != nil || !dec.Allowed {
			t.Fatalf("ReservePacing(1e-16) on real redis = (%+v, %v)", dec, err)
		}
		if err := rl.Observe(ctx, anansi.RateFeedback{Constraints: tiny, StatusCode: 429, RetryAfter: 5 * time.Second}); err != nil {
			t.Fatalf("Observe(1e-16) on real redis: %v", err)
		}
		ttl, err := client.PTTL(ctx, "{anansi:int-p23:rl}:gcra:domain:tiny.test").Result()
		if err != nil || ttl <= 0 || ttl > 365*24*time.Hour {
			t.Fatalf("unexpected PTTL on real redis: %v err=%v", ttl, err)
		}

		// P3-1: Spider with '}' preserves shard tag in real Redis.
		f, err := aredis.NewFrontier(aredis.FrontierConfig{Client: client, Spider: "tenant}prod", Shards: 4, Clock: clk.Now})
		if err != nil {
			t.Fatalf("NewFrontier: %v", err)
		}
		defer f.Close()
		for i := range 12 {
			bk := fmt.Sprintf("h%d.test", i)
			if err := f.PushBatch(ctx, []*anansi.Request{anansi.NewRequest("https://"+bk+"/1", anansi.WithBucketKey(bk))}); err != nil {
				t.Fatalf("PushBatch: %v", err)
			}
		}
		keys, _ := client.Keys(ctx, "*tenant*:meta").Result()
		if len(keys) < 2 {
			t.Fatalf("expected multiple shard meta keys for tenant}prod, got %v", keys)
		}
		for _, k := range keys {
			closeIdx := strings.IndexByte(k, '}')
			if !strings.HasPrefix(k, "{") || closeIdx <= 0 || !strings.Contains(k[1:closeIdx], ":s") {
				t.Fatalf("collapsed hash tag in key %q", k)
			}
		}
	})
}
