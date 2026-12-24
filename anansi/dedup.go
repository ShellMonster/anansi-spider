package anansi

import (
	"context"
	"hash/maphash"
	"sync"
	"sync/atomic"
)

// BloomMode selects the Redis BloomFilter backend strategy (ADR-11).
type BloomMode uint8

const (
	// BloomAuto probes COMMAND INFO BF.MADD once on first initialization and
	// pins the chosen backend in :dedup:meta. Subsequent startups fail fast if
	// the pinned backend is unavailable.
	BloomAuto BloomMode = iota

	// BloomNative forces the 64MB-capped sharded SETBIT/GETBIT Lua BloomFilter.
	BloomNative

	// BloomRedisStack forces RedisBloom module commands (BF.RESERVE, BF.MEXISTS,
	// BF.MADD) and fails fast if unavailable.
	BloomRedisStack
)

// String returns the canonical serialized name of BloomMode.
func (m BloomMode) String() string {
	switch m {
	case BloomAuto:
		return "auto"
	case BloomNative:
		return "native"
	case BloomRedisStack:
		return "redis_stack"
	default:
		return "unknown"
	}
}

// Filter provides batch request deduplication. AddBatch MUST ONLY be called
// after Frontier.AckBatch succeeds (Invariant 4, ADR-06).
type Filter interface {
	ContainsBatch(ctx context.Context, keys []string) ([]bool, error)
	AddBatch(ctx context.Context, keys []string) error
	Close() error
}

type setFilterShard struct {
	mu   sync.RWMutex
	keys map[string]struct{}
	_    [64]byte // cache-line padding to prevent false sharing
}

// MemorySetFilter is an exact 64-shard in-memory Filter backed by striped maps.
type MemorySetFilter struct {
	seed      maphash.Seed
	shards    [numDedupShards]setFilterShard
	closeOnce sync.Once
	closed    atomic.Bool
}

var _ Filter = (*MemorySetFilter)(nil)

// NewMemorySetFilter creates a new exact sharded in-memory Filter.
func NewMemorySetFilter() *MemorySetFilter {
	f := &MemorySetFilter{
		seed: maphash.MakeSeed(),
	}
	for i := range f.shards {
		f.shards[i].keys = make(map[string]struct{})
	}
	return f
}

// ContainsBatch checks whether each key in keys is present in the set.
func (f *MemorySetFilter) ContainsBatch(ctx context.Context, keys []string) ([]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f.closed.Load() {
		return nil, ErrFilterClosed
	}
	if len(keys) == 0 {
		return nil, nil
	}

	res := make([]bool, len(keys))
	for i, k := range keys {
		h1 := maphash.String(f.seed, k)
		shard := &f.shards[h1&(numDedupShards-1)]
		shard.mu.RLock()
		if f.closed.Load() || shard.keys == nil {
			shard.mu.RUnlock()
			return nil, ErrFilterClosed
		}
		_, res[i] = shard.keys[k]
		shard.mu.RUnlock()
	}
	return res, nil
}

// AddBatch inserts all keys into the set. Per Invariant 4, callers must only
// invoke AddBatch after Frontier.AckBatch succeeds.
func (f *MemorySetFilter) AddBatch(ctx context.Context, keys []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.closed.Load() {
		return ErrFilterClosed
	}
	if len(keys) == 0 {
		return nil
	}

	for _, k := range keys {
		h1 := maphash.String(f.seed, k)
		shard := &f.shards[h1&(numDedupShards-1)]
		shard.mu.Lock()
		if f.closed.Load() || shard.keys == nil {
			shard.mu.Unlock()
			return ErrFilterClosed
		}
		shard.keys[k] = struct{}{}
		shard.mu.Unlock()
	}
	return nil
}

// Len returns the total number of distinct keys currently stored.
func (f *MemorySetFilter) Len() int {
	total := 0
	for i := range f.shards {
		shard := &f.shards[i]
		shard.mu.RLock()
		total += len(shard.keys)
		shard.mu.RUnlock()
	}
	return total
}

// Close marks the filter closed and clears stored keys.
func (f *MemorySetFilter) Close() error {
	f.closeOnce.Do(func() {
		f.closed.Store(true)
		for i := range f.shards {
			shard := &f.shards[i]
			shard.mu.Lock()
			clear(shard.keys)
			shard.keys = nil
			shard.mu.Unlock()
		}
	})
	return nil
}
