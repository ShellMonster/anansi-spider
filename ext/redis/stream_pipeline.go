package redis

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

const (
	defaultStreamMaxLen    int64 = 100_000
	defaultStreamChunkSize       = 256
	streamWireField              = "w"
)

// StreamPipelineConfig configures a Redis Streams columnar ItemBatch Pipeline.
type StreamPipelineConfig struct {
	Client    goredis.UniversalClient
	Spider    string
	StreamKey string // optional fixed stream key override; defaults to {anansi:<spider>:items}:<tableName>
	MaxLen    int64  // approximate MAXLEN (~) cap; 0 defaults to 100_000; < 0 disables trimming
	ChunkSize int    // max XADD commands per Redis pipeline round-trip; defaults to 256
}

// StreamPipelineOption configures optional behavior on StreamPipeline.
type StreamPipelineOption func(*StreamPipelineConfig)

// WithStreamKey overrides the Redis Stream key for all batches written by
// StreamPipeline. When empty, batches route to
// {anansi:<escapedSpider>:items}:<tableName>.
func WithStreamKey(key string) StreamPipelineOption {
	return func(cfg *StreamPipelineConfig) {
		cfg.StreamKey = strings.TrimSpace(key)
	}
}

// WithStreamMaxLen sets the approximate MAXLEN (~) retention cap applied to
// XADD commands. Values > 0 enable O(1) approximate trimming (default 100,000);
// values < 0 disable trimming.
func WithStreamMaxLen(maxLen int64) StreamPipelineOption {
	return func(cfg *StreamPipelineConfig) {
		cfg.MaxLen = maxLen
	}
}

// WithStreamChunkSize sets the maximum number of XADD commands batched per
// Redis pipeline round-trip (default 256).
func WithStreamChunkSize(chunkSize int) StreamPipelineOption {
	return func(cfg *StreamPipelineConfig) {
		if chunkSize > 0 {
			cfg.ChunkSize = chunkSize
		}
	}
}

// StreamRecord is the WireEnvelope-encoded per-row payload stored under field
// "w" in Redis Streams by StreamPipeline. Parallel Columns and Values slices
// preserve exact schema order and avoid []map[string]any allocations (ADR-07).
type StreamRecord struct {
	Table      string   `json:"table"`
	Op         string   `json:"op"`
	Columns    []string `json:"columns"`
	Values     []any    `json:"values"`
	UniqueKeys []string `json:"unique_keys,omitempty"`
	UpdateCols []string `json:"update_cols,omitempty"`
}

// StreamPipeline implements anansi.Pipeline backed by Redis Streams (XADD with
// pipelined chunking and O(1) MAXLEN ~ trimming).
//
// Close is idempotent and non-owning (never closes the caller-injected Redis
// client); subsequent WriteBatch calls return anansi.ErrPipelineClosed.
type StreamPipeline struct {
	client    goredis.UniversalClient
	prefix    string
	streamKey string
	maxLen    int64
	chunkSize int
	closed    atomic.Bool
}

var _ anansi.Pipeline = (*StreamPipeline)(nil)

// NewStreamPipeline constructs a Redis Streams columnar ItemBatch Pipeline.
func NewStreamPipeline(cfg StreamPipelineConfig, opts ...StreamPipelineOption) (*StreamPipeline, error) {
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.Client == nil {
		return nil, ErrNilClient
	}
	maxLen := cfg.MaxLen
	if maxLen == 0 {
		maxLen = defaultStreamMaxLen
	} else if maxLen < 0 {
		maxLen = 0
	}
	chunkSize := cfg.ChunkSize
	if chunkSize <= 0 {
		chunkSize = defaultStreamChunkSize
	}
	return &StreamPipeline{
		client:    cfg.Client,
		prefix:    featureTag(cfg.Spider, "items"),
		streamKey: strings.TrimSpace(cfg.StreamKey),
		maxLen:    maxLen,
		chunkSize: chunkSize,
	}, nil
}

// StreamKeyFor returns the target Redis Stream key for table.
func (p *StreamPipeline) StreamKeyFor(table string) string {
	if p.streamKey != "" {
		return p.streamKey
	}
	t := strings.TrimSpace(table)
	if t == "" {
		t = "items"
	}
	return p.prefix + ":" + t
}

// WriteBatch validates batch via anansi.ValidateItemBatch, marshals each row
// into a versioned WireEnvelope StreamRecord, and pipelines XADD in bounded
// chunks with approximate MAXLEN (~) trimming.
func (p *StreamPipeline) WriteBatch(ctx context.Context, batch *anansi.ItemBatch) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.closed.Load() {
		return anansi.ErrPipelineClosed
	}
	if batch == nil || batch.RowCount == 0 {
		return nil
	}
	if _, err := anansi.ValidateItemBatch(batch, nil); err != nil {
		return err
	}

	streamKey := p.StreamKeyFor(batch.Table)
	opName := streamWriteOpName(batch.Op)
	numCols := len(batch.Columns)
	rowValues := make([]any, numCols)

	for start := 0; start < batch.RowCount; start += p.chunkSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(start+p.chunkSize, batch.RowCount)
		pipe := p.client.Pipeline()

		for r := start; r < end; r++ {
			for c := range numCols {
				rowValues[c] = batch.Values[c][r]
			}
			rec := StreamRecord{
				Table:      batch.Table,
				Op:         opName,
				Columns:    batch.Columns,
				Values:     rowValues,
				UniqueKeys: batch.UniqueKeys,
				UpdateCols: batch.UpdateCols,
			}
			wireBytes, err := anansi.MarshalWire(rec)
			if err != nil {
				return fmt.Errorf("anansi/redis: marshal stream row %d: %w", r, err)
			}
			if len(wireBytes) > maxDecompressedPayload {
				return fmt.Errorf("%w: stream row %d (%d > %d bytes)", ErrPayloadTooLarge, r, len(wireBytes), maxDecompressedPayload)
			}
			xargs := &goredis.XAddArgs{
				Stream: streamKey,
				Values: []any{
					"table", batch.Table,
					"op", opName,
					streamWireField, string(wireBytes),
				},
			}
			if p.maxLen > 0 {
				xargs.MaxLen = p.maxLen
				xargs.Approx = true
			}
			pipe.XAdd(ctx, xargs)
		}

		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("anansi/redis: stream pipeline write chunk [%d:%d]: %w", start, end, err)
		}
	}

	return nil
}

// Close marks StreamPipeline closed idempotently without closing the
// caller-injected Redis client.
func (p *StreamPipeline) Close() error {
	p.closed.Store(true)
	return nil
}

func streamWriteOpName(op anansi.WriteOp) string {
	switch op {
	case anansi.OpSave:
		return "save"
	case anansi.OpUpdate:
		return "update"
	default:
		return fmt.Sprintf("op(%d)", op)
	}
}
