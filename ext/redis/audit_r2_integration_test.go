//go:build integration

package redis_test

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
)

func TestAuditR2_Integration_RealRedis(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	t.Run("R01_R08_R09_FrontierCrossShardMoveDedupAndStats", func(t *testing.T) {
		client, hook := newHookedRealRedis(t)
		clk := newFakeClock(time.Unix(1_760_000_000, 0))
		bA, bB := findCrossShardBuckets(t, client, "int-r01", 8)

		f, err := aredis.NewFrontier(aredis.FrontierConfig{
			Client: client,
			Spider: "int-r01",
			Shards: 8,
			Clock:  clk.Now,
		})
		if err != nil {
			t.Fatalf("NewFrontier: %v", err)
		}
		defer f.Close()

		// R-08: Cross-shard intra-batch dedup by ID and Fingerprint on real Redis.
		r1 := anansi.NewRequest("https://r08.test/1", anansi.WithBucketKey(bA), anansi.WithFilterRepeat(true))
		r1.ID = "dup-id"
		r2 := anansi.NewRequest("https://r08.test/2", anansi.WithBucketKey(bB), anansi.WithFilterRepeat(true))
		r2.ID = "dup-id"
		r3 := anansi.NewRequest("https://r08.test/1", anansi.WithBucketKey(bB), anansi.WithFilterRepeat(true))
		n, err := f.PushBatchWithCount(ctx, []*anansi.Request{r1, r2, r3})
		if err != nil || n != 1 {
			t.Fatalf("R-08 PushBatchWithCount = (%d, %v), want (1, nil)", n, err)
		}

		// R-09: Stats excludes expired un-reclaimed leases from InFlight.
		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
		if err != nil || len(leases) != 1 {
			t.Fatalf("PopBatch: len=%d err=%v", len(leases), err)
		}
		clk.Advance(5 * time.Second)
		st, err := f.Stats(ctx)
		if err != nil || st.InFlight != 0 || st.Ready != 1 {
			t.Fatalf("R-09 Stats expired = (%+v, %v), want InFlight=0 Ready=1", st, err)
		}

		// R-01: Expired lease rejected by cross-shard NackRetry without mutating dstShard.
		movedExp := leases[0]
		movedExp.Request = leases[0].Request.CloneForAttempt()
		movedExp.Request.URL = "https://" + bB + "/never"
		movedExp.Request.BucketKey = bB
		if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: movedExp, Action: anansi.NackRetry}}); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("R-01 expired cross-shard NackRetry = %v, want ErrLeaseLost", err)
		}

		// Reclaim, then move across shards with a 10s clock advance + concurrent PopBatch mid-move.
		reclaimed, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
		if err != nil || len(reclaimed) != 1 || reclaimed[0].BucketKey != bA {
			t.Fatalf("reclaim = (%+v, %v)", reclaimed, err)
		}
		clk.Advance(4 * time.Second)
		var hookOnce atomic.Bool
		var stolen atomic.Int32
		hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
			name := strings.ToUpper(cmd.Name())
			if (name == "EVALSHA" || name == "EVAL") && len(cmd.Args()) >= 3 {
				if numKeys, ok := cmd.Args()[2].(int); ok && numKeys == 7 && hookOnce.CompareAndSwap(false, true) {
					clk.Advance(10 * time.Second)
					if got, perr := f.PopBatch(context.Background(), anansi.PopParams{Limit: 2, LeaseTTL: 5 * time.Second, Now: clk.Now()}); perr == nil {
						stolen.Add(int32(len(got)))
					}
				}
			}
			return next(ctx, cmd)
		})
		moved := reclaimed[0]
		moved.Request = reclaimed[0].Request.CloneForAttempt()
		moved.Request.URL = "https://" + bB + "/moved"
		moved.Request.BucketKey = bB
		err = f.NackBatch(ctx, []anansi.NackDecision{{Lease: moved, Action: anansi.NackRetry}})
		hook.SetProcess(nil)
		if err != nil {
			t.Fatalf("R-01 cross-shard NackRetry failed: %v", err)
		}
		if stolen.Load() != 0 {
			t.Fatalf("R-01 split-brain: concurrent PopBatch stole %d leases", stolen.Load())
		}
		popped, err := f.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 5 * time.Second, Now: clk.Now()})
		if err != nil || len(popped) != 1 || popped[0].BucketKey != bB {
			t.Fatalf("popped moved = (%+v, %v), want 1 on %s", popped, err, bB)
		}
		_ = f.AckBatch(ctx, popped)
	})

	t.Run("R04_VersionSkewAndCorruptPayloadRealRedis", func(t *testing.T) {
		client := newRealRedisClient(t)
		clk := newFakeClock(time.Unix(1_760_000_000, 0))
		dlq, err := aredis.NewDeadLetterSink(aredis.DeadLetterConfig{Client: client, Spider: "int-r04-dlq"})
		if err != nil {
			t.Fatalf("NewDeadLetterSink: %v", err)
		}
		defer dlq.Close()

		var cbCount atomic.Int32
		f, err := aredis.NewFrontier(aredis.FrontierConfig{
			Client:         client,
			Spider:         "int-r04",
			Shards:         1,
			Clock:          clk.Now,
			DeadLetterSink: dlq,
			OnCorruptPayload: func(context.Context, string, string, []byte, error) {
				cbCount.Add(1)
			},
		})
		if err != nil {
			t.Fatalf("NewFrontier: %v", err)
		}
		defer f.Close()

		reqV2 := anansi.NewRequest("https://v2.test/1")
		_ = f.PushBatch(ctx, []*anansi.Request{reqV2})
		_ = client.HSet(ctx, "{anansi:int-r04:s0}:payload", reqV2.ID, `{"v":2,"p":{}}`).Err()
		if _, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()}); !errors.Is(err, aredis.ErrUnsupportedWireVersion) {
			t.Fatalf("PopBatch v2 = %v, want ErrUnsupportedWireVersion", err)
		}
		if st, _ := f.Stats(ctx); st.Ready != 1 {
			t.Fatalf("v2 request not preserved: %+v", st)
		}

		reqBad := anansi.NewRequest("https://bad.test/1")
		_ = f.PushBatch(ctx, []*anansi.Request{reqBad})
		_ = client.HSet(ctx, "{anansi:int-r04:s0}:payload", reqBad.ID, `corrupt!`).Err()
		if _, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()}); !errors.Is(err, aredis.ErrCorruptPayload) || !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("PopBatch corrupt = %v, want ErrCorruptPayload + ErrLeaseLost", err)
		}
		if cbCount.Load() != 1 {
			t.Fatalf("OnCorruptPayload count = %d, want 1", cbCount.Load())
		}
		if n, _ := dlq.Len(ctx); n != 1 {
			t.Fatalf("DeadLetterSink Len = %d, want 1", n)
		}
	})

	t.Run("R02_R03_R07_AccountPoolAndPolicyRealRedis", func(t *testing.T) {
		client := newRealRedisClient(t)
		nyLoc, err := time.LoadLocation("America/New_York")
		if err != nil {
			t.Skipf("America/New_York tzdata unavailable: %v", err)
		}
		clk := newFakeClock(time.Date(2026, 3, 8, 6, 30, 0, 0, time.UTC)) // 01:30 EST spring-forward

		ap, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
			Client:   client,
			Spider:   "int-r0237",
			Clock:    clk.Now,
			Location: nyLoc,
			ReloginFunc: func(_ context.Context, _ anansi.Account) (anansi.Account, error) {
				return anansi.Account{}, errors.New("idp down")
			},
		})
		if err != nil {
			t.Fatalf("NewAccountPool: %v", err)
		}
		defer ap.Close()

		// R-07: Spring-forward DST wait = 6h30m.
		_ = ap.Add(ctx, anansi.Account{ID: "dst", WorkHours: [2]int{9, 17}})
		_, err = ap.Acquire(ctx, "shop.test")
		if wait, ok := anansi.RetryAfter(err); !ok || wait != 6*time.Hour+30*time.Minute {
			t.Fatalf("R-07 spring-forward RetryAfter = (%v, %v), want (6h30m, true)", wait, ok)
		}
		_ = ap.Remove(ctx, "dst")

		// R-02: Relogin failure applies 5s backoff, then R-03: Add clears it immediately.
		_ = ap.Add(ctx, anansi.Account{ID: "a1", Cookies: []*http.Cookie{{Name: "sid", Value: "v1"}}})
		_ = ap.Report(ctx, anansi.AccountOutcome{AccountID: "a1", StatusCode: 401, NeedRelogin: true})
		_, err = ap.Acquire(ctx, "shop.test")
		if wait, ok := anansi.RetryAfter(err); !ok || wait != 5*time.Second {
			t.Fatalf("R-02 failed relogin RetryAfter = (%v, %v), want (5s, true)", wait, ok)
		}
		_ = ap.Add(ctx, anansi.Account{ID: "a1", Cookies: []*http.Cookie{{Name: "sid", Value: "v2"}}})
		lease, err := ap.Acquire(ctx, "shop.test")
		if err != nil || len(lease.Account.Cookies) != 1 || lease.Account.Cookies[0].Value != "v2" {
			t.Fatalf("R-03 Acquire after Add = (%+v, %v), want v2", lease, err)
		}

		// R-07: RedisPolicyProvider account_domain rule on real Redis.
		pp, err := aredis.NewRedisPolicyProvider(ctx, aredis.PolicyProviderConfig{
			Client:        client,
			Spider:        "int-r07-pol",
			DisablePubSub: true,
		})
		if err != nil {
			t.Fatalf("NewRedisPolicyProvider: %v", err)
		}
		defer pp.Close()
		if err := pp.SetRule(ctx, "account_domain", anansi.RateRule{Rate: 3, Burst: 1}); err != nil {
			t.Fatalf("SetRule account_domain: %v", err)
		}
		if err := pp.Reload(ctx); err != nil {
			t.Fatalf("Reload: %v", err)
		}
		req := anansi.NewRequest("https://shop.test/items")
		req.SetMeta(anansi.AccountIDMetaKey, "a1")
		cs := pp.ResolveConstraints(req, nil, "")
		found := false
		for _, c := range cs {
			if c.Scope == anansi.ScopeAccountDomain && c.Key == "a1@shop.test" && c.Rule.Rate == 3 {
				found = true
			}
		}
		if !found {
			t.Fatalf("R-07 ScopeAccountDomain not resolved on real Redis: %+v", cs)
		}
	})

	t.Run("R05_R06_BloomNamespaceAndRateLimiterAIMDRealRedis", func(t *testing.T) {
		client, hook := newHookedRealRedis(t)
		clk := newFakeClock(time.Unix(1_760_000_000, 0))

		// R-05: Dedicated :bf:stack key pinned via HSETNX before BF.RESERVE.
		var sawKey string
		hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
			if strings.EqualFold(cmd.Name(), "BF.RESERVE") {
				sawKey, _ = cmd.Args()[1].(string)
				return nil
			}
			return next(ctx, cmd)
		})
		bf, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
			Client:          client,
			Spider:          "int-r05-bf",
			Mode:            anansi.BloomRedisStack,
			ExpectedItems:   10000,
			FPRate:          0.001,
			ProbeRedisBloom: func(context.Context) (bool, error) { return true, nil },
		})
		hook.SetProcess(nil)
		if err != nil {
			t.Fatalf("NewBloomFilter: %v", err)
		}
		_ = bf.Close()
		if sawKey != "{anansi:int-r05-bf:dedup}:bf:stack" {
			t.Fatalf("R-05 BF.RESERVE key = %q, want :bf:stack", sawKey)
		}

		// R-06: Sub-5e-7 AIMD precision & merged Adaptive clamping on real Redis.
		rl, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
			Client:       client,
			Spider:       "int-r06-rl",
			NoInlineWait: true,
			Clock:        clk.Now,
		})
		if err != nil {
			t.Fatalf("NewRateLimiter: %v", err)
		}
		defer rl.Close()

		subMicro := []anansi.RateConstraint{{
			Scope: anansi.ScopeDomain,
			Key:   "tiny-aimd.test",
			Rule: anansi.RateRule{
				Rate:  1e-6,
				Burst: 1,
				Adaptive: anansi.AdaptiveConfig{
					Enabled: true,
					MinRate: 1e-9,
					MaxRate: 1e-6,
					Beta:    0.1,
				},
			},
		}}
		if err := rl.Observe(ctx, anansi.RateFeedback{Constraints: subMicro, StatusCode: 429}); err != nil {
			t.Fatalf("Observe subMicro: %v", err)
		}
		eff, ok, err := rl.EffectiveRate(ctx, anansi.ScopeDomain, "tiny-aimd.test")
		if err != nil || !ok || math.Abs(eff-1e-7) > 1e-12 {
			t.Fatalf("R-06 real Redis EffectiveRate = (%g, %v, %v), want 1e-7", eff, ok, err)
		}
	})
}
