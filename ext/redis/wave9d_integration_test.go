//go:build integration

package redis_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
)

func TestWave9D_Integration_RealRedis(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("ProxyPoolCredentialFreeRedisKeys", func(t *testing.T) {
		client := newRealRedisClient(t)
		clk := newFakeClock(time.Unix(1_760_000_000, 0))

		pool, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
			Client:         client,
			Spider:         "int-w9d-proxy",
			DisableRefresh: true,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewProxyPool: %v", err)
		}
		defer pool.Close()

		u1 := "http://intUserA:intSecretA@10.10.0.1:8080"
		u2 := "http://intUserB:intSecretB@10.10.0.1:8080"
		if err := pool.Add(ctx, anansi.ProxyEndpoint{URL: u1}, anansi.ProxyEndpoint{URL: u2}); err != nil {
			t.Fatalf("Add: %v", err)
		}

		cands, err := pool.SampleCandidates(ctx, "real.example", 5)
		if err != nil || len(cands) != 2 {
			t.Fatalf("SampleCandidates = (len=%d, err=%v)", len(cands), err)
		}
		if cands[0].ID == cands[1].ID {
			t.Fatalf("expected distinct derived IDs, got %q", cands[0].ID)
		}
		pool.Report(ctx, anansi.ProxyOutcome{ProxyID: cands[0].ID, Host: "real.example", Success: false, Cooldown: time.Minute})

		tag := "{anansi:int-w9d-proxy:proxy}"
		for _, key := range []string{tag + ":pool", tag + ":meta", tag + ":host_cd", tag + ":host_score"} {
			fields, err := client.HKeys(ctx, key).Result()
			if err != nil {
				t.Fatalf("HKeys(%s): %v", key, err)
			}
			for _, f := range fields {
				for _, sec := range []string{"intUserA", "intSecretA", "intUserB", "intSecretB"} {
					if strings.Contains(f, sec) {
						t.Fatalf("real Redis hash %s key %q leaked %q", key, f, sec)
					}
				}
			}
		}
	})

	t.Run("FrontierExtendBatchMonotonicScoreAndPEXPIRE", func(t *testing.T) {
		client := newRealRedisClient(t)
		clk := newFakeClock(time.Unix(1_760_000_000, 0))

		f, err := aredis.NewFrontier(aredis.FrontierConfig{
			Client: client,
			Spider: "int-w9d-extend",
			Shards: 1,
			Clock:  clk.Now,
		})
		if err != nil {
			t.Fatalf("NewFrontier: %v", err)
		}
		defer f.Close()

		req := anansi.NewRequest("https://real.example/extend", anansi.WithBucketKey("real.example"))
		if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
			t.Fatalf("PushBatch: %v", err)
		}

		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 30 * time.Second, Now: clk.Now()})
		if err != nil || len(leases) != 1 {
			t.Fatalf("PopBatch: len=%d err=%v", len(leases), err)
		}
		lease := leases[0]

		inflightKey := "{anansi:int-w9d-extend:s0}:inflight"
		metaKey := "{anansi:int-w9d-extend:s0}:meta"
		want30s := float64(clk.Now().Add(30 * time.Second).UnixMilli())

		// Shorter ExtendBatch(5s) must never shrink 30s score on real Redis Lua.
		if err := f.ExtendBatch(ctx, []anansi.Lease{lease}, 5*time.Second); err != nil {
			t.Fatalf("ExtendBatch(5s): %v", err)
		}
		gotScore, err := client.ZScore(ctx, inflightKey, lease.ID).Result()
		if err != nil || gotScore != want30s {
			t.Fatalf("ZScore after 5s extend = %.0f (err=%v), want %.0f", gotScore, err, want30s)
		}

		// Monotonic PEXPIRE on real Redis when finite TTLs exist.
		client.PExpire(ctx, inflightKey, 5*time.Second)
		client.PExpire(ctx, metaKey, 120*time.Second)
		if err := f.ExtendBatch(ctx, []anansi.Lease{lease}, 45*time.Second); err != nil {
			t.Fatalf("ExtendBatch(45s): %v", err)
		}
		if ttl, err := client.PTTL(ctx, inflightKey).Result(); err != nil || ttl < 35*time.Second {
			t.Fatalf("real Redis inflightKey PTTL = %v (err=%v), want >= 35s", ttl, err)
		}
		if ttl, err := client.PTTL(ctx, metaKey).Result(); err != nil || ttl < 100*time.Second {
			t.Fatalf("real Redis metaKey PTTL = %v (err=%v), want >= 100s", ttl, err)
		}
	})
}
