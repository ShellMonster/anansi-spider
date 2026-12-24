package redis

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

const defaultExpireFilterTTL = 24 * time.Hour

// ExpireFilterConfig configures a Redis ZSET sliding-window ExpireFilter.
type ExpireFilterConfig struct {
	Client goredis.UniversalClient
	Spider string
	Key    string        // optional override; defaults to {anansi:<spider>:expire_dedup}:zset
	TTL    time.Duration // sliding expiration window; defaults to 24h
	Clock  func() time.Time
}

// ExpireFilter implements anansi.Filter using a Redis ZSET keyed by insertion
// timestamp (epoch ms), automatically pruning expired members on every operation.
type ExpireFilter struct {
	client goredis.UniversalClient
	key    string
	ttl    time.Duration
	clock  func() time.Time
	closed atomic.Bool
}

var _ anansi.Filter = (*ExpireFilter)(nil)

// NewExpireFilter constructs a Redis ZSET sliding-window ExpireFilter.
func NewExpireFilter(cfg ExpireFilterConfig) (*ExpireFilter, error) {
	if cfg.Client == nil {
		return nil, ErrNilClient
	}
	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = defaultExpireFilterTTL
	}
	key := cfg.Key
	if key == "" {
		key = featureTag(cfg.Spider, "expire_dedup") + ":zset"
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &ExpireFilter{
		client: cfg.Client,
		key:    key,
		ttl:    ttl,
		clock:  clock,
	}, nil
}

// ContainsBatch prunes expired entries and checks batch membership atomically.
func (f *ExpireFilter) ContainsBatch(ctx context.Context, keys []string) ([]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f.closed.Load() {
		return nil, anansi.ErrFilterClosed
	}
	if len(keys) == 0 {
		return nil, nil
	}

	cutoffMs := f.clock().Add(-f.ttl).UnixMilli()
	args := make([]any, 0, 1+len(keys))
	args = append(args, cutoffMs)
	for _, k := range keys {
		args = append(args, k)
	}

	res, err := expireContainsScript.Run(ctx, f.client, []string{f.key}, args...).Int64Slice()
	if err != nil {
		return nil, fmt.Errorf("anansi/redis: expire filter contains: %w", err)
	}
	if len(res) != len(keys) {
		return nil, fmt.Errorf("anansi/redis: expire filter contains len=%d want=%d", len(res), len(keys))
	}
	out := make([]bool, len(keys))
	for i, v := range res {
		out[i] = v == 1
	}
	return out, nil
}

// AddBatch prunes expired entries, inserts keys with current timestamp, and refreshes PEXPIRE.
func (f *ExpireFilter) AddBatch(ctx context.Context, keys []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.closed.Load() {
		return anansi.ErrFilterClosed
	}
	if len(keys) == 0 {
		return nil
	}

	now := f.clock()
	nowMs := now.UnixMilli()
	cutoffMs := now.Add(-f.ttl).UnixMilli()
	ttlMs := f.ttl.Milliseconds()
	if ttlMs <= 0 {
		ttlMs = 1
	}

	args := make([]any, 0, 3+len(keys))
	args = append(args, nowMs, cutoffMs, ttlMs)
	for _, k := range keys {
		args = append(args, k)
	}

	if err := expireAddScript.Run(ctx, f.client, []string{f.key}, args...).Err(); err != nil {
		return fmt.Errorf("anansi/redis: expire filter add: %w", err)
	}
	return nil
}

// Close marks the ExpireFilter closed. It does not close the caller-owned Redis client.
func (f *ExpireFilter) Close() error {
	f.closed.Store(true)
	return nil
}

// --- Native Bloom Filter Sizing & Hashing Helpers ---

func computeNativeBloomSizing(expected uint64, fpRate float64, maxBitsPerShard uint64) (shards, bitsPerShard, hashK uint64, err error) {
	ln2 := math.Ln2
	totalBitsFloat := -float64(expected) * math.Log(fpRate) / (ln2 * ln2)
	const maxExactTotalBits = float64(uint64(1) << 53)
	if math.IsNaN(totalBitsFloat) || math.IsInf(totalBitsFloat, 0) || totalBitsFloat <= 0 || totalBitsFloat >= maxExactTotalBits {
		return 0, 0, 0, fmt.Errorf("anansi/redis: bloom sizing out of range for expected=%d fp_rate=%g", expected, fpRate)
	}
	totalBits := uint64(math.Ceil(totalBitsFloat))
	if totalBits < minBloomShardBits {
		totalBits = minBloomShardBits
	}

	shards = (totalBits + maxBitsPerShard - 1) / maxBitsPerShard
	if shards < 1 {
		shards = 1
	}
	bitsPerShard = (totalBits + shards - 1) / shards
	if bitsPerShard < minBloomShardBits {
		bitsPerShard = minBloomShardBits
	}
	if bitsPerShard > maxBitsPerShard {
		bitsPerShard = maxBitsPerShard
	}
	// Align bitsPerShard to byte boundary (multiple of 8) without exceeding maxBitsPerShard.
	if rem := bitsPerShard % 8; rem != 0 && bitsPerShard+(8-rem) <= maxBitsPerShard {
		bitsPerShard += 8 - rem
	}

	perShardExpected := float64(expected) / float64(shards)
	if perShardExpected < 1 {
		perShardExpected = 1
	}
	kFloat := math.Round((float64(bitsPerShard) / perShardExpected) * ln2)
	hashK = uint64(kFloat)
	if hashK < 1 {
		hashK = 1
	}
	if hashK > maxBloomHashK {
		hashK = maxBloomHashK
	}
	return shards, bitsPerShard, hashK, nil
}

func bloomHashPair(key string) (h1, h2 uint64) {
	const (
		offset1 = 14695981039346656037
		offset2 = 0x6c62272e07bb0142
		prime64 = 1099511628211
	)
	a := uint64(offset1)
	b := uint64(offset2)
	for i := 0; i < len(key); i++ {
		c := uint64(key[i])
		a ^= c
		a *= prime64
		b ^= c ^ 0x55
		b *= prime64
	}
	h1 = splitmix64(a)
	h2 = splitmix64(b^uint64(len(key))) | 1
	return h1, h2
}

func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
