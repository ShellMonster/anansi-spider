package anansi

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"encoding/binary"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"slices"
)

var (
	_ CheckpointFrontier         = (*MemoryFrontier)(nil)
	_ CheckpointCooldownFrontier = (*MemoryFrontier)(nil)
	_ CheckpointFilter           = (*MemorySetFilter)(nil)
	_ CheckpointFilter           = (*MemoryBloomFilter)(nil)
)

// ExportPending implements CheckpointFrontier, returning priority-ordered
// clones of all queued (ready, delayed, and in-flight) requests currently held
// by MemoryFrontier.
func (f *MemoryFrontier) ExportPending() ([]*Request, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.closed {
		return nil, ErrFrontierClosed
	}

	entries := make([]*frontierEntry, 0, int(f.readyCount)+len(f.inflight))
	for _, b := range f.buckets {
		entries = append(entries, b.readyHeap...)
		entries = append(entries, b.delayedHeap...)
	}
	for _, inf := range f.inflight {
		if inf != nil && inf.entry != nil {
			entries = append(entries, inf.entry)
		}
	}

	slices.SortFunc(entries, func(a, b *frontierEntry) int {
		if c := cmp.Compare(a.req.Priority, b.req.Priority); c != 0 {
			return c
		}
		return cmp.Compare(a.seq, b.seq)
	})

	out := make([]*Request, 0, len(entries))
	for _, ent := range entries {
		if ent.req != nil {
			out = append(out, ent.req.CloneForAttempt())
		}
	}
	return out, nil
}

type setFilterCheckpoint struct {
	Kind string   `json:"kind"`
	Keys []string `json:"keys"`
}

// ExportCheckpoints implements CheckpointFilter, returning a deterministic
// serialized snapshot of all seen keys stored in MemorySetFilter.
func (f *MemorySetFilter) ExportCheckpoints() ([]byte, error) {
	if f.closed.Load() {
		return nil, ErrFilterClosed
	}

	var keys []string
	for i := range f.shards {
		shard := &f.shards[i]
		shard.mu.RLock()
		if f.closed.Load() || shard.keys == nil {
			shard.mu.RUnlock()
			return nil, ErrFilterClosed
		}
		for k := range shard.keys {
			keys = append(keys, k)
		}
		shard.mu.RUnlock()
	}
	slices.Sort(keys)

	data, err := json.Marshal(setFilterCheckpoint{
		Kind: "set",
		Keys: keys,
	}, jsonMarshalOpts)
	if err != nil {
		return nil, fmt.Errorf("anansi: encode set filter checkpoint: %w", err)
	}
	return data, nil
}

// ImportCheckpoints implements CheckpointFilter, merging keys from a previously
// exported MemorySetFilter checkpoint snapshot.
func (f *MemorySetFilter) ImportCheckpoints(data []byte) error {
	if f.closed.Load() {
		return ErrFilterClosed
	}
	if len(data) == 0 {
		return nil
	}

	var payload setFilterCheckpoint
	if err := json.Unmarshal(data, &payload, jsonUnmarshalOpts); err != nil {
		return fmt.Errorf("anansi: decode set filter checkpoint: %w", err)
	}
	if payload.Kind != "set" {
		return fmt.Errorf("anansi: incompatible filter checkpoint kind %q (want %q)", payload.Kind, "set")
	}
	if len(payload.Keys) == 0 {
		return nil
	}
	return f.AddBatch(context.Background(), payload.Keys)
}

var bloomCheckpointMagic = [8]byte{'A', 'N', 'B', 'L', 'O', 'O', 'M', 1}

const (
	defaultBloomSeed1 uint64 = 0x243f6a8885a308d3
	defaultBloomSeed2 uint64 = 0x13198a2e03707344

	maxBloomCheckpointRawBytes = 64 << 20 // 64 MiB decompressed cap
	maxBloomCheckpointLayers   = 32
)

type bloomState struct {
	seed1     uint64
	seed2     uint64
	shards    []bloomShard
	shardMask uint64
	scalable  bool
}

func (s *bloomState) hashPair(key string) (h1, h2 uint64) {
	h1 = bloomHash64(s.seed1, key)
	h2 = bloomHash64(s.seed2, key) | 1
	return h1, h2
}

// bloomHash64 computes a portable, zero-allocation deterministic 64-bit hash
// over s seeded by seed so MemoryBloomFilter bitsets remain valid across
// process restarts and fresh Engine instances after checkpoint restore.
func bloomHash64(seed uint64, s string) uint64 {
	const (
		prime1 = 0x9e3779b185ebca87
		prime2 = 0xc2b2ae3d27d4eb4f
		prime3 = 0x165667b19e3779f9
	)
	h := seed ^ uint64(len(s))*prime1
	i := 0
	for i+8 <= len(s) {
		v := uint64(s[i]) |
			uint64(s[i+1])<<8 |
			uint64(s[i+2])<<16 |
			uint64(s[i+3])<<24 |
			uint64(s[i+4])<<32 |
			uint64(s[i+5])<<40 |
			uint64(s[i+6])<<48 |
			uint64(s[i+7])<<56
		hi, lo := bits.Mul64(h^v, prime2)
		h = hi ^ lo
		i += 8
	}
	var tail uint64
	for shift := uint(0); i < len(s); i, shift = i+1, shift+8 {
		tail |= uint64(s[i]) << shift
	}
	if tail != 0 || len(s) == 0 {
		hi, lo := bits.Mul64(h^tail, prime3)
		h = hi ^ lo
	}
	return splitmix64(h)
}

// ExportCheckpoints implements CheckpointFilter, serializing all shards,
// scalable layers, and portable hash seeds of MemoryBloomFilter into a
// gzip-compressed binary snapshot.
func (f *MemoryBloomFilter) ExportCheckpoints() ([]byte, error) {
	f.importMu.Lock()
	defer f.importMu.Unlock()

	if f.closed.Load() {
		return nil, ErrFilterClosed
	}
	st := f.state.Load()
	if st == nil {
		return nil, ErrFilterClosed
	}

	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)

	var hdr [29]byte
	copy(hdr[0:8], bloomCheckpointMagic[:])
	binary.LittleEndian.PutUint64(hdr[8:16], st.seed1)
	binary.LittleEndian.PutUint64(hdr[16:24], st.seed2)
	if st.scalable {
		hdr[24] = 1
	}
	binary.LittleEndian.PutUint32(hdr[25:29], uint32(len(st.shards)))
	if _, err := gz.Write(hdr[:]); err != nil {
		_ = gz.Close()
		return nil, fmt.Errorf("anansi: encode bloom checkpoint header: %w", err)
	}

	var u32 [4]byte
	var layerHdr [48]byte
	var wordBuf [8]byte

	for i := range st.shards {
		shard := &st.shards[i]
		shard.mu.RLock()
		if f.closed.Load() || len(shard.layers) == 0 {
			shard.mu.RUnlock()
			_ = gz.Close()
			return nil, ErrFilterClosed
		}
		layers := make([]bloomLayer, len(shard.layers))
		for li, l := range shard.layers {
			l.words = slices.Clone(l.words)
			layers[li] = l
		}
		shard.mu.RUnlock()

		binary.LittleEndian.PutUint32(u32[:], uint32(len(layers)))
		if _, err := gz.Write(u32[:]); err != nil {
			_ = gz.Close()
			return nil, fmt.Errorf("anansi: encode bloom shard: %w", err)
		}
		for _, l := range layers {
			binary.LittleEndian.PutUint64(layerHdr[0:8], l.numBits)
			binary.LittleEndian.PutUint64(layerHdr[8:16], l.k)
			binary.LittleEndian.PutUint64(layerHdr[16:24], l.capacity)
			binary.LittleEndian.PutUint64(layerHdr[24:32], l.count)
			binary.LittleEndian.PutUint64(layerHdr[32:40], math.Float64bits(l.fpRate))
			binary.LittleEndian.PutUint64(layerHdr[40:48], l.salt)
			if _, err := gz.Write(layerHdr[:]); err != nil {
				_ = gz.Close()
				return nil, fmt.Errorf("anansi: encode bloom layer header: %w", err)
			}
			for _, w := range l.words {
				binary.LittleEndian.PutUint64(wordBuf[:], w)
				if _, err := gz.Write(wordBuf[:]); err != nil {
					_ = gz.Close()
					return nil, fmt.Errorf("anansi: encode bloom layer words: %w", err)
				}
			}
		}
	}

	if err := gz.Close(); err != nil {
		return nil, fmt.Errorf("anansi: finalize bloom checkpoint: %w", err)
	}
	return buf.Bytes(), nil
}

// ImportCheckpoints implements CheckpointFilter, validating and atomically
// restoring a gzip-compressed MemoryBloomFilter snapshot.
func (f *MemoryBloomFilter) ImportCheckpoints(data []byte) error {
	if f.closed.Load() {
		return ErrFilterClosed
	}
	if len(data) == 0 {
		return nil
	}

	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("anansi: open bloom checkpoint gzip: %w", err)
	}
	defer gz.Close()

	lr := io.LimitReader(gz, maxBloomCheckpointRawBytes+1)
	raw, err := io.ReadAll(lr)
	if err != nil {
		return fmt.Errorf("anansi: read bloom checkpoint: %w", err)
	}
	if int64(len(raw)) > maxBloomCheckpointRawBytes {
		return fmt.Errorf("anansi: bloom checkpoint exceeds %d-byte limit", maxBloomCheckpointRawBytes)
	}

	st, err := decodeBloomState(raw)
	if err != nil {
		return err
	}

	f.importMu.Lock()
	defer f.importMu.Unlock()
	if f.closed.Load() {
		return ErrFilterClosed
	}
	f.state.Store(st)
	return nil
}

func decodeBloomState(raw []byte) (*bloomState, error) {
	if len(raw) < 29 || !bytes.Equal(raw[0:8], bloomCheckpointMagic[:]) {
		return nil, errors.New("anansi: invalid bloom checkpoint header")
	}

	seed1 := binary.LittleEndian.Uint64(raw[8:16])
	seed2 := binary.LittleEndian.Uint64(raw[16:24])
	scalable := raw[24] != 0
	numShards := int(binary.LittleEndian.Uint32(raw[25:29]))
	if numShards <= 0 || numShards > maxBloomShards || (numShards&(numShards-1)) != 0 {
		return nil, fmt.Errorf("anansi: invalid bloom checkpoint shard count %d", numShards)
	}

	pos := 29
	shards := make([]bloomShard, numShards)
	var totalBits uint64

	for si := range numShards {
		if pos+4 > len(raw) {
			return nil, errors.New("anansi: truncated bloom checkpoint shard header")
		}
		numLayers := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if numLayers <= 0 || numLayers > maxBloomCheckpointLayers {
			return nil, fmt.Errorf("anansi: invalid bloom checkpoint layer count %d", numLayers)
		}

		layers := make([]bloomLayer, numLayers)
		for li := range numLayers {
			if pos+48 > len(raw) {
				return nil, errors.New("anansi: truncated bloom checkpoint layer header")
			}
			numBits := binary.LittleEndian.Uint64(raw[pos : pos+8])
			k := binary.LittleEndian.Uint64(raw[pos+8 : pos+16])
			capacity := binary.LittleEndian.Uint64(raw[pos+16 : pos+24])
			count := binary.LittleEndian.Uint64(raw[pos+24 : pos+32])
			fpRate := math.Float64frombits(binary.LittleEndian.Uint64(raw[pos+32 : pos+40]))
			salt := binary.LittleEndian.Uint64(raw[pos+40 : pos+48])
			pos += 48

			if numBits == 0 || numBits%64 != 0 || numBits > maxBloomBitsPerShard {
				return nil, fmt.Errorf("anansi: invalid bloom checkpoint numBits %d", numBits)
			}
			if k == 0 || k > bloomMaxHashFunctions {
				return nil, fmt.Errorf("anansi: invalid bloom checkpoint k %d", k)
			}
			if totalBits > maxBloomTotalBits-numBits {
				return nil, errors.New("anansi: bloom checkpoint exceeds maximum bitset capacity")
			}
			totalBits += numBits

			numWords := int(numBits / 64)
			byteLen := numWords * 8
			if pos+byteLen > len(raw) {
				return nil, errors.New("anansi: truncated bloom checkpoint layer words")
			}
			words := make([]uint64, numWords)
			for wi := range numWords {
				words[wi] = binary.LittleEndian.Uint64(raw[pos : pos+8])
				pos += 8
			}
			layers[li] = bloomLayer{
				words:    words,
				numBits:  numBits,
				k:        k,
				capacity: capacity,
				count:    count,
				fpRate:   fpRate,
				salt:     salt,
			}
		}
		shards[si].layers = layers
	}

	if pos != len(raw) {
		return nil, errors.New("anansi: trailing bytes in bloom checkpoint")
	}

	return &bloomState{
		seed1:     seed1,
		seed2:     seed2,
		shards:    shards,
		shardMask: uint64(numShards - 1),
		scalable:  scalable,
	}, nil
}
