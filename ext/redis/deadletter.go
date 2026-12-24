package redis

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

const dlqWireField = "w"

var errDeadLetterClosed = fmt.Errorf("%w: %w", ErrClosed, anansi.ErrDeadLetterSinkClosed)

// DeadLetterConfig configures the Redis Stream-backed DeadLetterSink.
type DeadLetterConfig struct {
	Client            goredis.UniversalClient
	Spider            string
	Key               string // optional override; defaults to {anansi:<spider>:dlq}:stream
	MaxLen            int64  // optional max retained records (0 = unbounded)
	CompressThreshold int    // bytes; defaults to 4096 when 0; negative disables compression
}

// DeadLetterSink implements anansi.DeadLetterSink backed by a Redis Stream
// storing WireEnvelope-encoded anansi.DeadLetterRecord entries (ADR-08).
type DeadLetterSink struct {
	client            goredis.UniversalClient
	key               string
	maxLen            int64
	compressThreshold int
	closed            atomic.Bool
}

var _ anansi.DeadLetterSink = (*DeadLetterSink)(nil)

// NewDeadLetterSink constructs a Redis Stream DeadLetterSink.
func NewDeadLetterSink(cfg DeadLetterConfig) (*DeadLetterSink, error) {
	if cfg.Client == nil {
		return nil, ErrNilClient
	}
	key := cfg.Key
	if key == "" {
		key = featureTag(cfg.Spider, "dlq") + ":stream"
	}
	threshold := cfg.CompressThreshold
	if threshold == 0 {
		threshold = defaultCompressThreshold
	}
	return &DeadLetterSink{
		client:            cfg.Client,
		key:               key,
		maxLen:            max(cfg.MaxLen, 0),
		compressThreshold: threshold,
	}, nil
}

// Key returns the underlying Redis Stream key.
func (s *DeadLetterSink) Key() string { return s.key }

// WriteBatch appends WireEnvelope-encoded DeadLetterRecords to the Redis Stream.
func (s *DeadLetterSink) WriteBatch(ctx context.Context, records []anansi.DeadLetterRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return errDeadLetterClosed
	}
	if len(records) == 0 {
		return nil
	}

	pipe := s.client.Pipeline()
	for i := range records {
		wireBytes, err := anansi.MarshalWire(records[i])
		if err != nil {
			return fmt.Errorf("anansi/redis: marshal deadletter record %d: %w", i, err)
		}
		stored, err := encodePayload(wireBytes, s.compressThreshold)
		if err != nil {
			return err
		}
		xargs := &goredis.XAddArgs{
			Stream: s.key,
			Values: map[string]any{dlqWireField: string(stored)},
		}
		if s.maxLen > 0 {
			xargs.MaxLen = s.maxLen
			xargs.Approx = false
		}
		pipe.XAdd(ctx, xargs)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("anansi/redis: write deadletter batch: %w", err)
	}
	return nil
}

// ReadBatch returns up to limit DeadLetterRecords in oldest-first order.
// If limit <= 0, all retained records in the stream are returned.
// Corrupt or oversized stream entries are skipped so a single poison-pill
// entry cannot wedge reading healthy records; if only corrupt entries exist,
// the first decode error is returned.
func (s *DeadLetterSink) ReadBatch(ctx context.Context, limit int) ([]anansi.DeadLetterRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.closed.Load() {
		return nil, errDeadLetterClosed
	}

	var (
		out      []anansi.DeadLetterRecord
		firstErr error
	)
	decodeMsg := func(msg goredis.XMessage) {
		rawVal, ok := msg.Values[dlqWireField]
		if !ok {
			return
		}
		wireBytes, err := decodePayload([]byte(asString(rawVal)))
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("anansi/redis: decode deadletter entry %q: %w", msg.ID, err)
			}
			return
		}
		rec, err := anansi.UnmarshalWire[anansi.DeadLetterRecord](wireBytes)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("anansi/redis: unmarshal deadletter entry %q: %w", msg.ID, err)
			}
			return
		}
		out = append(out, rec)
	}

	if limit <= 0 {
		msgs, err := s.client.XRange(ctx, s.key, "-", "+").Result()
		if err != nil {
			return nil, fmt.Errorf("anansi/redis: read deadletter stream: %w", err)
		}
		out = make([]anansi.DeadLetterRecord, 0, len(msgs))
		for _, msg := range msgs {
			decodeMsg(msg)
		}
	} else {
		out = make([]anansi.DeadLetterRecord, 0, limit)
		start := "-"
		for len(out) < limit {
			fetch := int64(limit - len(out))
			if start != "-" {
				fetch++
			}
			msgs, err := s.client.XRangeN(ctx, s.key, start, "+", fetch).Result()
			if err != nil {
				if len(out) > 0 {
					return out, nil
				}
				return nil, fmt.Errorf("anansi/redis: read deadletter stream: %w", err)
			}
			for _, msg := range msgs {
				if start != "-" && msg.ID == start {
					continue
				}
				decodeMsg(msg)
				if len(out) >= limit {
					break
				}
			}
			if int64(len(msgs)) < fetch || len(msgs) == 0 {
				break
			}
			start = msgs[len(msgs)-1].ID
		}
	}

	if len(out) == 0 && firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

// Len returns the number of entries currently stored in the dead-letter stream.
func (s *DeadLetterSink) Len(ctx context.Context) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.closed.Load() {
		return 0, errDeadLetterClosed
	}
	n, err := s.client.XLen(ctx, s.key).Result()
	if err != nil {
		return 0, fmt.Errorf("anansi/redis: deadletter len: %w", err)
	}
	return n, nil
}

// Clear deletes the dead-letter stream key.
func (s *DeadLetterSink) Clear(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return errDeadLetterClosed
	}
	if err := s.client.Del(ctx, s.key).Err(); err != nil {
		return fmt.Errorf("anansi/redis: clear deadletter stream: %w", err)
	}
	return nil
}

// Close marks the DeadLetterSink closed. It does not close the caller-owned Redis client.
func (s *DeadLetterSink) Close() error {
	s.closed.Store(true)
	return nil
}
