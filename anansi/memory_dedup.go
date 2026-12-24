package anansi

import (
	"context"
	"errors"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
)

var (
	// ErrFilterClosed is returned when an operation is attempted on a closed Filter.
	ErrFilterClosed = errors.New("anansi: filter closed")
)

const (
	numDedupShards         = 64
	defaultBloomShards     = 64
	maxBloomShards         = 4096
	bloomTighteningRatio   = 0.5
	bloomGrowthFactor      = 2
	bloomMinBitsPerShard   = 64
	bloomMaxHashFunctions  = 32
	bloomShardHeadroomRate = 1.1
	// Guard bitset sizing against uint64 overflow and runaway heap allocations (F-10).
	maxBloomBitsPerShard = uint64(1) << 32 // 512 MiB per shard
	maxBloomTotalBits    = uint64(1) << 34 // 2 GiB total across all shards
)

// MemoryBloomOption configures a MemoryBloomFilter.
type MemoryBloomOption func(*bloomConfig)

type bloomConfig struct {
	shards   int
	scalable bool
}

// WithBloomShards sets the number of shards (rounded up to a power of two,
// capped at 4096). Defaults to 64.
func WithBloomShards(n int) MemoryBloomOption {
	return func(c *bloomConfig) {
		if n > 0 {
			if n > maxBloomShards {
				n = maxBloomShards
			}
			c.shards = nextPowerOfTwo(n)
		}
	}
}

// WithBloomScalable enables or disables automatic layer scaling when inserted
// elements exceed initial expectedItems. Defaults to true.
func WithBloomScalable(enabled bool) MemoryBloomOption {
	return func(c *bloomConfig) {
		c.scalable = enabled
	}
}

type bloomLayer struct {
	words    []uint64
	numBits  uint64
	k        uint64
	capacity uint64
	count    uint64
	fpRate   float64
	salt     uint64
}

func computeBloomLayerParams(capacity uint64, fpRate float64) (numBits, k uint64, err error) {
	if capacity < 1 {
		capacity = 1
	}
	if !(fpRate > 0 && fpRate < 1) || math.IsNaN(fpRate) {
		return 0, 0, errors.New("anansi: fpRate must be in (0, 1)")
	}

	ln2 := math.Ln2
	bitsFloat := -float64(capacity) * math.Log(fpRate) / (ln2 * ln2)
	if math.IsNaN(bitsFloat) || math.IsInf(bitsFloat, 0) || bitsFloat <= 0 || bitsFloat > float64(maxBloomBitsPerShard) {
		return 0, 0, errors.New("anansi: bloom filter bitset size overflows maximum capacity")
	}

	numBits = uint64(math.Ceil(bitsFloat))
	if numBits < bloomMinBitsPerShard {
		numBits = bloomMinBitsPerShard
	}
	words := (numBits + 63) / 64
	if words == 0 || words > maxBloomBitsPerShard/64 {
		return 0, 0, errors.New("anansi: bloom filter bitset size overflows maximum capacity")
	}
	numBits = words * 64

	kFloat := math.Round((float64(numBits) / float64(capacity)) * ln2)
	k = uint64(kFloat)
	if k < 1 {
		k = 1
	}
	if k > bloomMaxHashFunctions {
		k = bloomMaxHashFunctions
	}
	return numBits, k, nil
}

func initBloomLayer(words []uint64, numBits, k, capacity uint64, fpRate float64, layerIdx int) bloomLayer {
	var salt uint64
	if layerIdx > 0 {
		salt = splitmix64(uint64(layerIdx) * 0x9e3779b97f4a7c15)
	}
	return bloomLayer{
		words:    words,
		numBits:  numBits,
		k:        k,
		capacity: capacity,
		fpRate:   fpRate,
		salt:     salt,
	}
}

func newBloomLayerChecked(capacity uint64, fpRate float64, layerIdx int) (bloomLayer, error) {
	numBits, k, err := computeBloomLayerParams(capacity, fpRate)
	if err != nil {
		return bloomLayer{}, err
	}
	return initBloomLayer(make([]uint64, numBits/64), numBits, k, capacity, fpRate, layerIdx), nil
}

func (l *bloomLayer) contains(h1, h2 uint64) bool {
	if l.salt != 0 {
		h1 = splitmix64(h1 ^ l.salt)
		h2 = splitmix64(h2^l.salt) | 1
	}
	numBits := l.numBits
	words := l.words
	for i := uint64(0); i < l.k; i++ {
		pos, _ := bits.Mul64(h1+i*h2, numBits)
		if (words[pos>>6] & (uint64(1) << (pos & 63))) == 0 {
			return false
		}
	}
	return true
}

func (l *bloomLayer) add(h1, h2 uint64) bool {
	if l.salt != 0 {
		h1 = splitmix64(h1 ^ l.salt)
		h2 = splitmix64(h2^l.salt) | 1
	}
	numBits := l.numBits
	words := l.words
	changed := false
	for i := uint64(0); i < l.k; i++ {
		pos, _ := bits.Mul64(h1+i*h2, numBits)
		mask := uint64(1) << (pos & 63)
		w := &words[pos>>6]
		if (*w & mask) == 0 {
			*w |= mask
			changed = true
		}
	}
	if changed {
		l.count++
	}
	return changed
}

type bloomShard struct {
	mu     sync.RWMutex
	layers []bloomLayer
	_      [64]byte // cache-line padding to prevent false sharing
}

// MemoryBloomFilter is a pure-Go scalable, sharded Bloom filter implementing
// Filter and CheckpointFilter using portable double hashing and fast-range bit
// indexing.
type MemoryBloomFilter struct {
	state     atomic.Pointer[bloomState]
	importMu  sync.Mutex
	closeOnce sync.Once
	closed    atomic.Bool
}

var _ Filter = (*MemoryBloomFilter)(nil)

// NewMemoryBloomFilter creates a sharded pure-Go Bloom filter sized for
// expectedItems at target false-positive rate fpRate (0 < fpRate < 1).
func NewMemoryBloomFilter(expectedItems uint64, fpRate float64, opts ...MemoryBloomOption) (*MemoryBloomFilter, error) {
	if expectedItems == 0 {
		return nil, errors.New("anansi: expectedItems must be > 0")
	}
	if !(fpRate > 0 && fpRate < 1) || math.IsNaN(fpRate) {
		return nil, errors.New("anansi: fpRate must be in (0, 1)")
	}

	cfg := bloomConfig{
		shards:   defaultBloomShards,
		scalable: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	perShardFloat := math.Ceil(float64(expectedItems) / float64(cfg.shards) * bloomShardHeadroomRate)
	if math.IsNaN(perShardFloat) || math.IsInf(perShardFloat, 0) || perShardFloat > float64(maxBloomBitsPerShard) {
		return nil, errors.New("anansi: bloom filter expectedItems overflows maximum capacity")
	}
	perShardCap := uint64(perShardFloat)
	if perShardCap < 16 {
		perShardCap = 16
	}

	// For scalable mode, tighten layer-0 slightly (fpRate * (1 - r) tightens
	// by 0.5x for infinite series, keeping aggregate FP strictly <= fpRate
	// across growth layers while remaining compact).
	initialFP := fpRate
	if cfg.scalable {
		initialFP = fpRate * (1.0 - bloomTighteningRatio)
	}

	numBits, k, err := computeBloomLayerParams(perShardCap, initialFP)
	if err != nil {
		return nil, err
	}
	if numBits > maxBloomTotalBits/uint64(cfg.shards) {
		return nil, errors.New("anansi: bloom filter total bitset size exceeds maximum capacity")
	}

	wordsPerShard := int(numBits / 64)
	wordSlab := make([]uint64, cfg.shards*wordsPerShard)
	layerSlab := make([]bloomLayer, cfg.shards)
	shards := make([]bloomShard, cfg.shards)
	for i := range shards {
		wStart := i * wordsPerShard
		wEnd := wStart + wordsPerShard
		layerSlab[i] = initBloomLayer(wordSlab[wStart:wEnd:wEnd], numBits, k, perShardCap, initialFP, 0)
		shards[i].layers = layerSlab[i : i+1 : i+1]
	}

	bf := &MemoryBloomFilter{}
	bf.state.Store(&bloomState{
		seed1:     defaultBloomSeed1,
		seed2:     defaultBloomSeed2,
		shards:    shards,
		shardMask: uint64(cfg.shards - 1),
		scalable:  cfg.scalable,
	})
	return bf, nil
}

// ContainsBatch tests membership for each key in keys. Returns true if the key
// may have been added (subject to false-positive rate), and false if definitely absent.
func (f *MemoryBloomFilter) ContainsBatch(ctx context.Context, keys []string) ([]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f.closed.Load() {
		return nil, ErrFilterClosed
	}
	if len(keys) == 0 {
		return nil, nil
	}

	st := f.state.Load()
	if st == nil {
		return nil, ErrFilterClosed
	}

	res := make([]bool, len(keys))
	for i, k := range keys {
		h1, h2 := st.hashPair(k)
		shard := &st.shards[(h1>>32)&st.shardMask]
		shard.mu.RLock()
		if f.closed.Load() || len(shard.layers) == 0 {
			shard.mu.RUnlock()
			return nil, ErrFilterClosed
		}
		for li := range shard.layers {
			if shard.layers[li].contains(h1, h2) {
				res[i] = true
				break
			}
		}
		shard.mu.RUnlock()
	}
	return res, nil
}

// AddBatch inserts all keys into the Bloom filter. Per Invariant 4, callers must
// only invoke AddBatch after Frontier.AckBatch succeeds.
func (f *MemoryBloomFilter) AddBatch(ctx context.Context, keys []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.closed.Load() {
		return ErrFilterClosed
	}
	if len(keys) == 0 {
		return nil
	}

	st := f.state.Load()
	if st == nil {
		return ErrFilterClosed
	}

	for _, k := range keys {
		h1, h2 := st.hashPair(k)
		shard := &st.shards[(h1>>32)&st.shardMask]
		shard.mu.Lock()
		if f.closed.Load() || len(shard.layers) == 0 {
			shard.mu.Unlock()
			return ErrFilterClosed
		}

		// Fast path: single active layer with headroom probes k bits once
		// instead of running contains() followed by add().
		if len(shard.layers) == 1 {
			active := &shard.layers[0]
			if !st.scalable || active.count < active.capacity {
				active.add(h1, h2)
				shard.mu.Unlock()
				continue
			}
		}

		// Multi-layer or full scalable layer: check existing layers before growing.
		present := false
		for li := range shard.layers {
			if shard.layers[li].contains(h1, h2) {
				present = true
				break
			}
		}
		if !present {
			lastIdx := len(shard.layers) - 1
			active := &shard.layers[lastIdx]
			if st.scalable && active.count >= active.capacity && active.capacity <= math.MaxUint64/bloomGrowthFactor {
				nextCap := active.capacity * bloomGrowthFactor
				nextFP := active.fpRate * bloomTighteningRatio
				if nextLayer, err := newBloomLayerChecked(nextCap, nextFP, len(shard.layers)); err == nil {
					shard.layers = append(shard.layers, nextLayer)
					active = &shard.layers[len(shard.layers)-1]
				}
			}
			active.add(h1, h2)
		}

		shard.mu.Unlock()
	}
	return nil
}

// Close marks the Bloom filter closed and releases underlying bitsets.
func (f *MemoryBloomFilter) Close() error {
	f.closeOnce.Do(func() {
		f.importMu.Lock()
		f.closed.Store(true)
		if st := f.state.Load(); st != nil {
			for i := range st.shards {
				shard := &st.shards[i]
				shard.mu.Lock()
				shard.layers = nil
				shard.mu.Unlock()
			}
		}
		f.importMu.Unlock()
	})
	return nil
}

func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func nextPowerOfTwo(n int) int {
	if n <= 1 {
		return 1
	}
	if n > maxBloomShards {
		return maxBloomShards
	}
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}
