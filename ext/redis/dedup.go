package redis

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

const (
	defaultBloomExpectedItems uint64  = 1_000_000
	maxBloomExpectedItems     uint64  = 1 << 40 // 1 trillion items upper bound
	defaultBloomFPRate        float64 = 0.001
	maxBloomShardBytes        uint64  = 64 << 20               // 64 MiB hard cap per native bitmap shard (ADR-11)
	maxBloomShardBits         uint64  = maxBloomShardBytes * 8 // 536,870,912 bits
	minBloomShardBits         uint64  = 64
	maxBloomHashK             uint64  = 32
)

// BloomConfig configures the dual-mode Redis BloomFilter (ADR-11).
type BloomConfig struct {
	Client        goredis.UniversalClient
	Spider        string
	Mode          anansi.BloomMode // BloomAuto (default), BloomNative, or BloomRedisStack
	ExpectedItems uint64           // defaults to 1,000,000
	FPRate        float64          // defaults to 0.001
	MaxShardBytes uint64           // capped at 64 MiB (ADR-11)
	// ProbeRedisBloom optionally overrides COMMAND INFO BF.MADD probing (useful for tests).
	ProbeRedisBloom func(ctx context.Context) (bool, error)
}

// BloomFilter implements anansi.Filter using ADR-11's Detect-Once & Pin protocol:
//   - BloomAuto probes COMMAND INFO BF.MADD once and pins the selected backend in :dedup:meta.
//   - BloomNative uses 64MB-capped sharded SETBIT/GETBIT Lua scripts.
//   - BloomRedisStack uses RedisBloom BF.RESERVE / BF.MEXISTS / BF.MADD commands.
//
// Once pinned in :dedup:meta, subsequent startups strictly enforce the pinned
// backend and fail fast if unavailable (never silently downgrading).
type BloomFilter struct {
	client       goredis.UniversalClient
	spider       string
	tag          string
	metaKey      string
	backend      anansi.BloomMode
	shards       uint64
	bitsPerShard uint64
	hashK        uint64
	closed       atomic.Bool
}

var _ anansi.Filter = (*BloomFilter)(nil)

// NewBloomFilter initializes a dual-mode Redis BloomFilter using Detect-Once & Pin.
func NewBloomFilter(ctx context.Context, cfg BloomConfig) (*BloomFilter, error) {
	if cfg.Client == nil {
		return nil, ErrNilClient
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	expected, fpRate, err := validateBloomSizing(cfg.ExpectedItems, cfg.FPRate)
	if err != nil {
		return nil, err
	}
	maxBytes := cfg.MaxShardBytes
	if maxBytes == 0 || maxBytes > maxBloomShardBytes {
		maxBytes = maxBloomShardBytes
	}
	maxBitsPerShard := maxBytes * 8
	if maxBitsPerShard < minBloomShardBits {
		maxBitsPerShard = minBloomShardBits
	}

	probeFn := cfg.ProbeRedisBloom
	if probeFn == nil {
		probeFn = func(pCtx context.Context) (bool, error) {
			return defaultProbeRedisBloom(pCtx, cfg.Client), nil
		}
	}

	spider := normalizeSpider(cfg.Spider)
	tag := featureTag(spider, "dedup")
	metaKey := tag + ":meta"

	bf := &BloomFilter{
		client:  cfg.Client,
		spider:  spider,
		tag:     tag,
		metaKey: metaKey,
	}

	// Step 1: Check existing pinned metadata in {tag}:meta.
	meta, err := cfg.Client.HGetAll(ctx, metaKey).Result()
	if err != nil {
		return nil, fmt.Errorf("anansi/redis: read bloom meta %q: %w", metaKey, err)
	}
	if pinned, ok := meta["backend"]; ok && pinned != "" {
		if err := bf.adoptPinnedMeta(ctx, cfg.Mode, meta, probeFn); err != nil {
			return nil, err
		}
		return bf, nil
	}

	// Step 2: Unpinned — decide backend according to cfg.Mode.
	var chosen anansi.BloomMode
	switch cfg.Mode {
	case anansi.BloomNative:
		chosen = anansi.BloomNative
	case anansi.BloomRedisStack:
		supported, err := probeFn(ctx)
		if err != nil {
			return nil, fmt.Errorf("anansi/redis: probe redisbloom: %w", err)
		}
		if !supported {
			return nil, ErrRedisBloomUnavailable
		}
		chosen = anansi.BloomRedisStack
	case anansi.BloomAuto:
		supported, err := probeFn(ctx)
		if err != nil {
			return nil, fmt.Errorf("anansi/redis: probe redisbloom: %w", err)
		}
		if supported {
			chosen = anansi.BloomRedisStack
		} else {
			chosen = anansi.BloomNative
		}
	default:
		return nil, fmt.Errorf("anansi/redis: unsupported bloom mode %v", cfg.Mode)
	}

	shards, bitsPerShard, hashK, err := computeNativeBloomSizing(expected, fpRate, maxBitsPerShard)
	if err != nil {
		return nil, err
	}

	// Step 3: Atomically pin backend metadata via Lua HSETNX BEFORE BF.RESERVE (R-05)
	// so losing concurrent workers never create an orphan or mis-sized RedisBloom filter.
	pinnedNow, err := bloomPinMetaScript.Run(ctx, cfg.Client,
		[]string{metaKey},
		chosen.String(),
		1,
		shards,
		bitsPerShard,
		hashK,
		expected,
		strconv.FormatFloat(fpRate, 'g', -1, 64),
		time.Now().Unix(),
	).Int64()
	if err != nil {
		return nil, fmt.Errorf("anansi/redis: pin bloom meta: %w", err)
	}

	if pinnedNow == 0 {
		// Another worker won the race; load and validate their pinned metadata
		// (adoptPinnedMeta also runs BF.RESERVE with the pinned parameters before returning).
		meta, err = cfg.Client.HGetAll(ctx, metaKey).Result()
		if err != nil {
			return nil, fmt.Errorf("anansi/redis: reload bloom meta %q: %w", metaKey, err)
		}
		if err := bf.adoptPinnedMeta(ctx, cfg.Mode, meta, probeFn); err != nil {
			return nil, err
		}
		return bf, nil
	}

	// Reserve the dedicated RedisBloom key with the winning pinned (fpRate, expected)
	// before returning so BF.MADD can never auto-create a default capacity=100 filter.
	if chosen == anansi.BloomRedisStack {
		if err := bf.reserveRedisStack(ctx, fpRate, expected); err != nil {
			return nil, err
		}
	}

	bf.backend = chosen
	bf.shards = shards
	bf.bitsPerShard = bitsPerShard
	bf.hashK = hashK

	return bf, nil
}

func validateBloomSizing(expected uint64, fpRate float64) (uint64, float64, error) {
	if expected == 0 {
		expected = defaultBloomExpectedItems
	}
	if expected > maxBloomExpectedItems {
		return 0, 0, fmt.Errorf("anansi/redis: invalid bloom expected_items %d: exceeds maximum %d", expected, maxBloomExpectedItems)
	}
	if fpRate == 0 {
		fpRate = defaultBloomFPRate
	}
	if math.IsNaN(fpRate) || math.IsInf(fpRate, 0) || fpRate < 0 || fpRate >= 1 {
		return 0, 0, fmt.Errorf("anansi/redis: invalid bloom fp_rate %v: must be finite in (0, 1)", fpRate)
	}
	return expected, fpRate, nil
}

func (b *BloomFilter) adoptPinnedMeta(
	ctx context.Context,
	requestedMode anansi.BloomMode,
	meta map[string]string,
	probeFn func(context.Context) (bool, error),
) error {
	pinnedMode, err := parsePinnedBloomMode(meta["backend"])
	if err != nil {
		return err
	}
	if requestedMode != anansi.BloomAuto && requestedMode != pinnedMode {
		return fmt.Errorf("%w: requested=%s pinned=%s", ErrBloomBackendMismatch, requestedMode, pinnedMode)
	}
	if pinnedMode == anansi.BloomRedisStack {
		supported, err := probeFn(ctx)
		if err != nil {
			return fmt.Errorf("anansi/redis: verify pinned redisbloom: %w", err)
		}
		if !supported {
			return fmt.Errorf("%w: pinned backend is redis_stack", ErrRedisBloomUnavailable)
		}
		pinnedExpected := defaultBloomExpectedItems
		if rawExp := strings.TrimSpace(meta["expected_items"]); rawExp != "" {
			parsedExp, err := strconv.ParseUint(rawExp, 10, 64)
			if err != nil || parsedExp == 0 || parsedExp > maxBloomExpectedItems {
				return fmt.Errorf("anansi/redis: invalid pinned bloom expected_items %q", rawExp)
			}
			pinnedExpected = parsedExp
		}
		pinnedFPRate := defaultBloomFPRate
		if rawFP := strings.TrimSpace(meta["fp_rate"]); rawFP != "" {
			parsedFP, err := strconv.ParseFloat(rawFP, 64)
			if err != nil || math.IsNaN(parsedFP) || math.IsInf(parsedFP, 0) || parsedFP <= 0 || parsedFP >= 1 {
				return fmt.Errorf("anansi/redis: invalid pinned bloom fp_rate %q", rawFP)
			}
			pinnedFPRate = parsedFP
		}
		if err := b.reserveRedisStack(ctx, pinnedFPRate, pinnedExpected); err != nil {
			return err
		}
		b.backend = anansi.BloomRedisStack
		return nil
	}

	shards, err := strconv.ParseUint(meta["shards"], 10, 64)
	if err != nil || shards == 0 {
		return fmt.Errorf("anansi/redis: invalid pinned bloom shards %q", meta["shards"])
	}
	bitsPerShard, err := strconv.ParseUint(meta["bits_per_shard"], 10, 64)
	if err != nil || bitsPerShard == 0 || bitsPerShard > maxBloomShardBits {
		return fmt.Errorf("anansi/redis: invalid pinned bloom bits_per_shard %q", meta["bits_per_shard"])
	}
	hashK, err := strconv.ParseUint(meta["hash_k"], 10, 64)
	if err != nil || hashK == 0 || hashK > maxBloomHashK {
		return fmt.Errorf("anansi/redis: invalid pinned bloom hash_k %q", meta["hash_k"])
	}

	b.backend = anansi.BloomNative
	b.shards = shards
	b.bitsPerShard = bitsPerShard
	b.hashK = hashK
	return nil
}

func (b *BloomFilter) reserveRedisStack(ctx context.Context, fpRate float64, capacity uint64) error {
	err := b.client.Do(ctx, "BF.RESERVE", b.stackKey(), fpRate, capacity).Err()
	if err != nil {
		// Another worker may have already reserved the filter concurrently.
		if strings.Contains(strings.ToLower(err.Error()), "item exists") {
			return nil
		}
		return fmt.Errorf("anansi/redis: BF.RESERVE: %w", err)
	}
	return nil
}

// stackKey returns the dedicated RedisBloom key, isolated from native bitmap
// shards (:bf:<shard>) to prevent WRONGTYPE collisions (R-05).
func (b *BloomFilter) stackKey() string {
	return b.tag + ":bf:stack"
}

func (b *BloomFilter) shardKey(shard uint64) string {
	return b.tag + ":bf:" + strconv.FormatUint(shard, 10)
}

// Backend returns the pinned BloomMode (BloomNative or BloomRedisStack).
func (b *BloomFilter) Backend() anansi.BloomMode {
	return b.backend
}

// MetaKey returns the Redis Hash key holding pinned Bloom metadata.
func (b *BloomFilter) MetaKey() string {
	return b.metaKey
}

// ContainsBatch checks membership for each key in keys.
func (b *BloomFilter) ContainsBatch(ctx context.Context, keys []string) ([]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.closed.Load() {
		return nil, anansi.ErrFilterClosed
	}
	if len(keys) == 0 {
		return nil, nil
	}

	if b.backend == anansi.BloomRedisStack {
		return b.containsRedisStack(ctx, keys)
	}
	return b.containsNative(ctx, keys)
}

// AddBatch inserts all keys into the Bloom filter. Per Invariant 4 (ADR-06),
// callers MUST only invoke AddBatch after Frontier.AckBatch succeeds.
func (b *BloomFilter) AddBatch(ctx context.Context, keys []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.closed.Load() {
		return anansi.ErrFilterClosed
	}
	if len(keys) == 0 {
		return nil
	}

	if b.backend == anansi.BloomRedisStack {
		return b.addRedisStack(ctx, keys)
	}
	return b.addNative(ctx, keys)
}

// Close marks the BloomFilter closed. It does not close the caller-owned Redis client.
func (b *BloomFilter) Close() error {
	b.closed.Store(true)
	return nil
}
