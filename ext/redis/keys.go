package redis

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	// ErrNilClient is returned when a Redis backend is constructed without a Redis client.
	ErrNilClient = errors.New("anansi/redis: nil redis client")

	// ErrClosed is returned when an operation is attempted on a closed Redis component.
	ErrClosed = errors.New("anansi/redis: component closed")

	// ErrBloomBackendMismatch is returned when the requested BloomMode conflicts
	// with the backend already pinned in Redis :dedup:meta (ADR-11).
	ErrBloomBackendMismatch = errors.New("anansi/redis: bloom backend mismatch with pinned metadata")

	// ErrRedisBloomUnavailable is returned when RedisBloom (BF.*) commands are
	// required (explicitly or via pinned metadata) but unavailable on the server.
	ErrRedisBloomUnavailable = errors.New("anansi/redis: redisbloom module unavailable")

	// ErrPayloadTooLarge is returned when a serialized request or dead-letter
	// payload exceeds the 64 MiB safety limit on encode or decode.
	ErrPayloadTooLarge = errors.New("anansi/redis: payload exceeds maximum size")

	// ErrCorruptPayload is returned when Frontier.PopBatch encounters an
	// undecodable or corrupt payload and quarantines it out of the queue.
	ErrCorruptPayload = errors.New("anansi/redis: corrupt payload quarantined")

	// ErrUnsupportedWireVersion is returned when Frontier.PopBatch encounters a
	// payload with a newer WireVersion than supported and defers it.
	ErrUnsupportedWireVersion = errors.New("anansi/redis: unsupported newer wire version")
)

const (
	defaultSpiderName        = "default"
	defaultCompressThreshold = 4096
	maxDecompressedPayload   = 64 << 20 // 64 MiB safety cap on decompressed payloads
)

var spiderTagReplacer = strings.NewReplacer(
	"%", "%25",
	"{", "%7B",
	"}", "%7D",
)

// normalizeSpider returns a non-empty spider namespace segment with Redis
// Cluster hash-tag delimiters ('{' and '}') losslessly escaped so a spider name
// can never truncate {anansi:<spider>:s<shard>} and collapse cluster shards.
func normalizeSpider(spider string) string {
	s := strings.TrimSpace(spider)
	if s == "" {
		return defaultSpiderName
	}
	if !strings.ContainsAny(s, "%{}") {
		return s
	}
	return spiderTagReplacer.Replace(s)
}

// encodePriorityKey maps any signed 64-bit priority into a 16-character
// lowercase hexadecimal string whose lexicographical byte order matches
// ascending signed integer order without IEEE-754 53-bit precision loss.
func encodePriorityKey(priority int) string {
	ordered := uint64(int64(priority)) ^ (uint64(1) << 63)
	return fmt.Sprintf("%016x", ordered)
}

// shardTag builds the Redis Cluster Hash Tag {anansi:<spider>:s<shard>} (ADR-02).
func shardTag(spider string, shard int) string {
	return "{anansi:" + normalizeSpider(spider) + ":s" + strconv.Itoa(shard) + "}"
}

// featureTag builds a Redis Cluster Hash Tag {anansi:<spider>:<feature>}.
func featureTag(spider, feature string) string {
	return "{anansi:" + normalizeSpider(spider) + ":" + feature + "}"
}

// fnv64a computes an allocation-free 64-bit FNV-1a hash of s.
func fnv64a(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

// shardForBucket routes bucketKey deterministically to [0, shards).
func shardForBucket(bucketKey string, shards int) int {
	if shards <= 1 {
		return 0
	}
	return int(fnv64a(bucketKey) % uint64(shards))
}

var gzipWriterPool = sync.Pool{
	New: func() any {
		w, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
		return w
	},
}

// encodePayload validates the 64 MiB payload cap and optionally gzip-compresses
// raw bytes when len(raw) >= threshold > 0. Uncompressed WireEnvelope JSON
// always begins with '{', whereas gzip streams begin with 0x1f 0x8b.
func encodePayload(raw []byte, threshold int) ([]byte, error) {
	if len(raw) > maxDecompressedPayload {
		return nil, fmt.Errorf("%w: %d > %d bytes", ErrPayloadTooLarge, len(raw), maxDecompressedPayload)
	}
	if threshold <= 0 || len(raw) < threshold {
		return raw, nil
	}
	var buf bytes.Buffer
	buf.Grow(len(raw) / 2)
	gw := gzipWriterPool.Get().(*gzip.Writer)
	gw.Reset(&buf)
	_, wErr := gw.Write(raw)
	cErr := gw.Close()
	if wErr != nil {
		return nil, fmt.Errorf("anansi/redis: gzip payload write: %w", wErr)
	}
	if cErr != nil {
		return nil, fmt.Errorf("anansi/redis: gzip payload close: %w", cErr)
	}
	gw.Reset(io.Discard)
	gzipWriterPool.Put(gw)
	// Only keep compressed form if it actually saves space.
	if buf.Len() >= len(raw) {
		return raw, nil
	}
	return buf.Bytes(), nil
}

// decodePayload transparently decompresses gzip payloads while enforcing the
// 64 MiB safety cap on both compressed and uncompressed payloads.
func decodePayload(raw []byte) ([]byte, error) {
	if len(raw) < 2 || raw[0] != 0x1f || raw[1] != 0x8b {
		if len(raw) > maxDecompressedPayload {
			return nil, fmt.Errorf("%w: %d > %d bytes", ErrPayloadTooLarge, len(raw), maxDecompressedPayload)
		}
		return raw, nil
	}
	gr, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("anansi/redis: gzip reader: %w", err)
	}
	defer gr.Close()
	out, err := io.ReadAll(io.LimitReader(gr, maxDecompressedPayload+1))
	if err != nil {
		return nil, fmt.Errorf("anansi/redis: gzip decompress: %w", err)
	}
	if len(out) > maxDecompressedPayload {
		return nil, fmt.Errorf("%w: decompressed payload exceeds %d bytes", ErrPayloadTooLarge, maxDecompressedPayload)
	}
	return out, nil
}

func nowOrClock(clock func() time.Time) time.Time {
	if clock != nil {
		return clock()
	}
	return time.Now()
}
