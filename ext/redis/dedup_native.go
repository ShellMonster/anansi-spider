package redis

import (
	"context"
	"fmt"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

func (b *BloomFilter) containsNative(ctx context.Context, keys []string) ([]bool, error) {
	type shardQuery struct {
		indices []int
		offsets []any
	}
	byShard := make(map[uint64]*shardQuery)
	k := b.hashK
	for i, key := range keys {
		h1, h2 := bloomHashPair(key)
		shard := (h1 >> 32) % b.shards
		sq := byShard[shard]
		if sq == nil {
			sq = &shardQuery{
				offsets: []any{k, 0}, // placeholder for keyCount at index 1
			}
			byShard[shard] = sq
		}
		sq.indices = append(sq.indices, i)
		for j := uint64(0); j < k; j++ {
			sq.offsets = append(sq.offsets, (h1+j*h2)%b.bitsPerShard)
		}
	}

	out := make([]bool, len(keys))
	for shard, sq := range byShard {
		sq.offsets[1] = len(sq.indices)
		res, err := bloomNativeContainsScript.Run(ctx, b.client, []string{b.shardKey(shard)}, sq.offsets...).Int64Slice()
		if err != nil {
			return nil, fmt.Errorf("anansi/redis: native bloom contains shard %d: %w", shard, err)
		}
		if len(res) != len(sq.indices) {
			return nil, fmt.Errorf("anansi/redis: native bloom contains result len=%d want=%d", len(res), len(sq.indices))
		}
		for pos, origIdx := range sq.indices {
			out[origIdx] = res[pos] == 1
		}
	}
	return out, nil
}

func (b *BloomFilter) addNative(ctx context.Context, keys []string) error {
	byShard := make(map[uint64][]any)
	k := b.hashK
	for _, key := range keys {
		h1, h2 := bloomHashPair(key)
		shard := (h1 >> 32) % b.shards
		args := byShard[shard]
		for j := uint64(0); j < k; j++ {
			args = append(args, (h1+j*h2)%b.bitsPerShard)
		}
		byShard[shard] = args
	}

	for shard, offsets := range byShard {
		if err := bloomNativeAddScript.Run(ctx, b.client, []string{b.shardKey(shard)}, offsets...).Err(); err != nil {
			return fmt.Errorf("anansi/redis: native bloom add shard %d: %w", shard, err)
		}
	}
	return nil
}

func (b *BloomFilter) containsRedisStack(ctx context.Context, keys []string) ([]bool, error) {
	args := make([]any, 0, 2+len(keys))
	args = append(args, "BF.MEXISTS", b.stackKey())
	for _, k := range keys {
		args = append(args, k)
	}
	raw, err := b.client.Do(ctx, args...).Result()
	if err != nil {
		return nil, fmt.Errorf("anansi/redis: BF.MEXISTS: %w", err)
	}
	slice, ok := raw.([]any)
	if !ok || len(slice) != len(keys) {
		return nil, fmt.Errorf("anansi/redis: unexpected BF.MEXISTS response %T len=%d", raw, len(slice))
	}
	out := make([]bool, len(keys))
	for i, v := range slice {
		switch x := v.(type) {
		case int64:
			out[i] = x != 0
		case bool:
			out[i] = x
		}
	}
	return out, nil
}

func (b *BloomFilter) addRedisStack(ctx context.Context, keys []string) error {
	args := make([]any, 0, 2+len(keys))
	args = append(args, "BF.MADD", b.stackKey())
	for _, k := range keys {
		args = append(args, k)
	}
	if err := b.client.Do(ctx, args...).Err(); err != nil {
		return fmt.Errorf("anansi/redis: BF.MADD: %w", err)
	}
	return nil
}

func defaultProbeRedisBloom(ctx context.Context, client goredis.UniversalClient) bool {
	res, err := client.Do(ctx, "COMMAND", "INFO", "BF.MADD").Result()
	if err != nil {
		// Gracefully handle ACL restrictions or servers without COMMAND INFO.
		return false
	}
	arr, ok := res.([]any)
	if !ok || len(arr) == 0 || arr[0] == nil {
		return false
	}
	info, ok := arr[0].([]any)
	if !ok || len(info) == 0 {
		return false
	}
	name, ok := info[0].(string)
	return ok && strings.EqualFold(name, "BF.MADD")
}

func parsePinnedBloomMode(val string) (anansi.BloomMode, error) {
	switch strings.ToLower(strings.TrimSpace(val)) {
	case "native":
		return anansi.BloomNative, nil
	case "redis_stack", "redisbloom":
		return anansi.BloomRedisStack, nil
	default:
		return 0, fmt.Errorf("anansi/redis: unknown pinned bloom backend %q", val)
	}
}
