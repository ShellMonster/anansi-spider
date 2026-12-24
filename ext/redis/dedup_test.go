package redis_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
)

func TestBloomFilterDetectOnceAndPinNativeAndReload(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	// BloomAuto on server without RedisBloom must pin native in :dedup:meta.
	// Use small MaxShardBytes (1024 bytes = 8192 bits) to also exercise multi-shard routing.
	bf, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:        client,
		Spider:        "dedup1",
		Mode:          anansi.BloomAuto,
		ExpectedItems: 5000,
		FPRate:        0.001,
		MaxShardBytes: 1024,
	})
	if err != nil {
		t.Fatalf("NewBloomFilter: %v", err)
	}
	defer bf.Close()

	if bf.Backend() != anansi.BloomNative {
		t.Fatalf("Backend() = %v, want BloomNative", bf.Backend())
	}

	meta, err := client.HGetAll(ctx, bf.MetaKey()).Result()
	if err != nil {
		t.Fatalf("HGetAll meta: %v", err)
	}
	if meta["backend"] != "native" || meta["version"] != "1" {
		t.Fatalf("unexpected pinned meta: %+v", meta)
	}

	keys := make([]string, 100)
	for i := range keys {
		keys[i] = fmt.Sprintf("fp1:key-%04d", i)
	}

	// Initially all absent.
	res, err := bf.ContainsBatch(ctx, keys)
	if err != nil {
		t.Fatalf("ContainsBatch before add: %v", err)
	}
	for i, hit := range res {
		if hit {
			t.Fatalf("unexpected hit at index %d before AddBatch", i)
		}
	}

	// Add first 50 keys.
	if err := bf.AddBatch(ctx, keys[:50]); err != nil {
		t.Fatalf("AddBatch: %v", err)
	}

	// Re-open with BloomAuto (different config sizing) — must adopt pinned meta!
	bf2, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:        client,
		Spider:        "dedup1",
		Mode:          anansi.BloomAuto,
		ExpectedItems: 999999, // intentionally different; pinned meta MUST win
		FPRate:        0.05,
	})
	if err != nil {
		t.Fatalf("NewBloomFilter reopen: %v", err)
	}
	defer bf2.Close()

	res2, err := bf2.ContainsBatch(ctx, keys)
	if err != nil {
		t.Fatalf("ContainsBatch after reopen: %v", err)
	}
	for i := range 50 {
		if !res2[i] {
			t.Fatalf("false negative at index %d after reopen", i)
		}
	}
	falsePos := 0
	for i := 50; i < 100; i++ {
		if res2[i] {
			falsePos++
		}
	}
	if falsePos > 2 {
		t.Fatalf("unexpectedly high false positives: %d/50", falsePos)
	}
}

func TestBloomFilterFailFastOnMismatchAndUnavailableStack(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	// 1. Explicit BloomRedisStack when server lacks RedisBloom MUST fail fast.
	if _, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client: client,
		Spider: "failfast1",
		Mode:   anansi.BloomRedisStack,
	}); !errors.Is(err, aredis.ErrRedisBloomUnavailable) {
		t.Fatalf("BloomRedisStack without module = %v, want ErrRedisBloomUnavailable", err)
	}

	// 2. If :dedup:meta is already pinned to redis_stack, BloomAuto MUST fail fast
	// when RedisBloom is unavailable (NEVER silently downgrade to native!).
	metaKey := "{anansi:failfast2:dedup}:meta"
	if err := client.HSet(ctx, metaKey, "backend", "redis_stack", "version", "1").Err(); err != nil {
		t.Fatalf("HSet meta: %v", err)
	}
	if _, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client: client,
		Spider: "failfast2",
		Mode:   anansi.BloomAuto,
	}); !errors.Is(err, aredis.ErrRedisBloomUnavailable) {
		t.Fatalf("pinned redis_stack without module = %v, want ErrRedisBloomUnavailable", err)
	}

	// 3. If :dedup:meta is pinned to redis_stack and caller explicitly asks for
	// BloomNative, MUST fail fast with ErrBloomBackendMismatch.
	if _, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client: client,
		Spider: "failfast2",
		Mode:   anansi.BloomNative,
	}); !errors.Is(err, aredis.ErrBloomBackendMismatch) {
		t.Fatalf("mode mismatch = %v, want ErrBloomBackendMismatch", err)
	}

	// 4. Conversely, if pinned to native and caller asks for BloomRedisStack -> mismatch.
	bfNative, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client: client,
		Spider: "failfast3",
		Mode:   anansi.BloomNative,
	})
	if err != nil {
		t.Fatalf("NewBloomFilter native: %v", err)
	}
	_ = bfNative.Close()

	if _, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:          client,
		Spider:          "failfast3",
		Mode:            anansi.BloomRedisStack,
		ProbeRedisBloom: func(context.Context) (bool, error) { return true, nil },
	}); !errors.Is(err, aredis.ErrBloomBackendMismatch) {
		t.Fatalf("native pinned vs BloomRedisStack = %v, want ErrBloomBackendMismatch", err)
	}
}

func TestExpireFilterSlidingWindow(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	ctx := context.Background()

	ef, err := aredis.NewExpireFilter(aredis.ExpireFilterConfig{
		Client: client,
		Spider: "exp",
		TTL:    10 * time.Second,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewExpireFilter: %v", err)
	}
	defer ef.Close()

	if err := ef.AddBatch(ctx, []string{"k1", "k2"}); err != nil {
		t.Fatalf("AddBatch: %v", err)
	}

	clk.Advance(5 * time.Second)
	if err := ef.AddBatch(ctx, []string{"k3"}); err != nil {
		t.Fatalf("AddBatch k3: %v", err)
	}

	// At t=5s: k1, k2, k3 are all active.
	got, err := ef.ContainsBatch(ctx, []string{"k1", "k2", "k3", "k4"})
	if err != nil {
		t.Fatalf("ContainsBatch t=5s: %v", err)
	}
	if !got[0] || !got[1] || !got[2] || got[3] {
		t.Fatalf("t=5s got %v, want [true true true false]", got)
	}

	// At t=11s: k1 and k2 expired (>10s old), k3 still active (6s old).
	clk.Advance(6 * time.Second)
	got, err = ef.ContainsBatch(ctx, []string{"k1", "k2", "k3"})
	if err != nil {
		t.Fatalf("ContainsBatch t=11s: %v", err)
	}
	if got[0] || got[1] || !got[2] {
		t.Fatalf("t=11s got %v, want [false false true]", got)
	}
}
