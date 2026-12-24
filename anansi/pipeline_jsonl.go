package anansi

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"fmt"
	"sync"
)

// JSONLPipelineOption customizes a JSONLPipeline created by NewJSONLPipeline.
type JSONLPipelineOption func(*JSONLPipeline)

// WithJSONLMaxOpenFiles sets the maximum number of simultaneously open
// per-table JSONL file handles before LRU eviction closes idle handles
// (defaults to 64).
func WithJSONLMaxOpenFiles(n int) JSONLPipelineOption {
	return func(p *JSONLPipeline) {
		p.pool.setMaxOpen(n)
	}
}

// WithJSONLMaxFileBytes enables size-based file rotation when adding the next
// JSONL line would exceed n bytes, rotating to <stem>.001.jsonl[.gz],
// <stem>.002.jsonl[.gz]. Values <= 0 disable rotation.
func WithJSONLMaxFileBytes(n int64) JSONLPipelineOption {
	return func(p *JSONLPipeline) {
		p.pool.setMaxFileBytes(n)
	}
}

// WithJSONLGzip enables transparent gzip compression with a .jsonl.gz
// extension, finalizing gzip trailers cleanly on rotation, LRU eviction, and Close.
func WithJSONLGzip(enabled bool) JSONLPipelineOption {
	return func(p *JSONLPipeline) {
		p.pool.setGzip(enabled)
	}
}

// JSONLPipeline persists columnar ItemBatches as per-table JSON Lines (.jsonl)
// files using Go 1.27 encoding/json/v2 and jsontext.Encoder with zero
// map[string]any allocations, atomic per-row buffering (no torn JSON lines on
// mid-row marshal failure), optional size-based rotation and gzip compression,
// and LRU-bounded open file descriptors (F-09).
type JSONLPipeline struct {
	dir string

	mu     sync.Mutex
	closed bool
	pool   lruTableWriterPool[*rotatingFileSink]
	rowBuf bytes.Buffer
}

// NewJSONLPipeline constructs a JSONLPipeline writing <dir>/<table>.jsonl[.gz] files.
func NewJSONLPipeline(dir string, opts ...JSONLPipelineOption) *JSONLPipeline {
	p := &JSONLPipeline{
		dir:  dir,
		pool: newLRUTableWriterPool[*rotatingFileSink](dir, "jsonl", defaultMaxOpenPipelineFiles),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p
}

// WriteBatch encodes each row in batch into a scratch buffer first so mid-row
// marshal failures (e.g. NaN/+Inf) never leave torn JSON prefixes in the file,
// rotates parts when WithJSONLMaxFileBytes is exceeded, writes completed lines,
// and flushes.
func (p *JSONLPipeline) WriteBatch(ctx context.Context, batch *ItemBatch) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if batch == nil || batch.RowCount == 0 {
		return nil
	}
	if len(batch.Columns) > 0 {
		if err := validateBatchShape(batch); err != nil {
			return err
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrPipelineClosed
	}

	fileStem, sink, err := p.getWriterLocked(batch.Table)
	if err != nil {
		return err
	}

	writeBufferedRow := func(label string, idx int) error {
		if p.pool.shouldRotateLocked(fileStem, int64(p.rowBuf.Len())) {
			var rotErr error
			sink, rotErr = p.rotateWriterLocked(fileStem)
			if rotErr != nil {
				return rotErr
			}
		}
		if err := sink.writeRecord(p.rowBuf.Bytes(), true); err != nil {
			return fmt.Errorf("anansi: jsonl write %s %d for %q: %w", label, idx, batch.Table, err)
		}
		return nil
	}

	numCols := len(batch.Columns)
	if numCols > 0 {
		for r := range batch.RowCount {
			p.rowBuf.Reset()
			enc := jsontext.NewEncoder(&p.rowBuf)
			if err := enc.WriteToken(jsontext.BeginObject); err != nil {
				return fmt.Errorf("anansi: jsonl begin row %d: %w", r, err)
			}
			for c := range numCols {
				if err := enc.WriteToken(jsontext.String(batch.Columns[c])); err != nil {
					return fmt.Errorf("anansi: jsonl write key %q: %w", batch.Columns[c], err)
				}
				if err := json.MarshalEncode(enc, batch.Values[c][r], jsonMarshalOpts); err != nil {
					return fmt.Errorf("anansi: jsonl write col %q row %d: %w", batch.Columns[c], r, err)
				}
			}
			if err := enc.WriteToken(jsontext.EndObject); err != nil {
				return fmt.Errorf("anansi: jsonl end row %d: %w", r, err)
			}
			if err := writeBufferedRow("row", r); err != nil {
				return err
			}
		}
	} else {
		for r, raw := range batch.RawItems {
			p.rowBuf.Reset()
			enc := jsontext.NewEncoder(&p.rowBuf)
			if err := json.MarshalEncode(enc, raw, jsonMarshalOpts); err != nil {
				return fmt.Errorf("anansi: jsonl write raw item %d: %w", r, err)
			}
			if err := writeBufferedRow("raw item", r); err != nil {
				return err
			}
		}
	}

	// Prevent retaining an unusually large row buffer across calls.
	if p.rowBuf.Cap() > 256<<10 {
		p.rowBuf = bytes.Buffer{}
	}

	if err := sink.Flush(); err != nil {
		return fmt.Errorf("anansi: jsonl flush for %q: %w", batch.Table, err)
	}
	return nil
}

func (p *JSONLPipeline) openSinkLocked(fileStem string, state *tablePartState) (*rotatingFileSink, error) {
	sink, _, err := openRotatingFileSink(p.dir, fileStem, "jsonl", p.pool.gzipEnabled, state)
	return sink, err
}

func (p *JSONLPipeline) getWriterLocked(table string) (string, *rotatingFileSink, error) {
	return p.pool.getOrOpenLocked(table, p.openSinkLocked)
}

func (p *JSONLPipeline) rotateWriterLocked(fileStem string) (*rotatingFileSink, error) {
	return p.pool.rotateLocked(fileStem, p.openSinkLocked)
}

// Close flushes and closes all open per-table JSONL files.
func (p *JSONLPipeline) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil
	}
	p.closed = true
	return p.pool.closeAllLocked()
}
