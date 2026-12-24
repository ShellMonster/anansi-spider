//go:build integration

package e2e_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	"github.com/ShellMonster/anansi-spider/testkit"
)

func TestE2EConformance_RedisAllSPIs(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	client, closeClient := startEphemeralRedis(t)

	var seq atomic.Int64
	nextSpider := func(prefix string) string {
		return fmt.Sprintf("conf-%s-%d-%d", prefix, time.Now().UnixNano(), seq.Add(1))
	}

	t.Run("Frontier", func(t *testing.T) {
		testkit.RunFrontierConformance(t, func(t *testing.T) anansi.Frontier {
			f, err := aredis.NewFrontier(aredis.FrontierConfig{
				Client: client,
				Spider: nextSpider("frontier"),
				Shards: 4,
			})
			if err != nil {
				t.Fatalf("NewFrontier: %v", err)
			}
			return f
		})
	})

	t.Run("RateLimiter", func(t *testing.T) {
		testkit.RunRateLimiterConformance(t, func(t *testing.T) anansi.RateLimiter {
			rl, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
				Client: client,
				Spider: nextSpider("rl"),
			})
			if err != nil {
				t.Fatalf("NewRateLimiter: %v", err)
			}
			return rl
		})
	})

	t.Run("AccountPool", func(t *testing.T) {
		testkit.RunAccountPoolConformance(t, func(t *testing.T, relogin anansi.ReloginFunc) anansi.AccountPool {
			ap, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
				Client:      client,
				Spider:      nextSpider("acct"),
				ReloginFunc: relogin,
			})
			if err != nil {
				t.Fatalf("NewAccountPool: %v", err)
			}
			return ap
		})
	})

	t.Run("ProxyPool", func(t *testing.T) {
		testkit.RunProxyPoolConformance(t, func(t *testing.T) anansi.ProxyPool {
			pp, err := aredis.NewProxyPool(context.Background(), aredis.ProxyPoolConfig{
				Client:         client,
				Spider:         nextSpider("proxy"),
				MaxFailedTimes: 5,
				DisableRefresh: true,
			})
			if err != nil {
				t.Fatalf("NewProxyPool: %v", err)
			}
			return pp
		})
	})

	t.Run("Filter_BloomNative", func(t *testing.T) {
		testkit.RunFilterConformance(t, func(t *testing.T) anansi.Filter {
			bf, err := aredis.NewBloomFilter(context.Background(), aredis.BloomConfig{
				Client:        client,
				Spider:        nextSpider("bloom-native"),
				Mode:          anansi.BloomNative,
				ExpectedItems: 10_000,
				FPRate:        0.001,
			})
			if err != nil {
				t.Fatalf("NewBloomFilter(BloomNative): %v", err)
			}
			return bf
		})
	})

	t.Run("Filter_BloomAuto", func(t *testing.T) {
		testkit.RunFilterConformance(t, func(t *testing.T) anansi.Filter {
			bf, err := aredis.NewBloomFilter(context.Background(), aredis.BloomConfig{
				Client:        client,
				Spider:        nextSpider("bloom-auto"),
				Mode:          anansi.BloomAuto,
				ExpectedItems: 10_000,
				FPRate:        0.001,
			})
			if err != nil {
				t.Fatalf("NewBloomFilter(BloomAuto): %v", err)
			}
			return bf
		})
	})

	// Close Redis client pool before asserting zero leaked goroutines.
	closeClient()
	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}
