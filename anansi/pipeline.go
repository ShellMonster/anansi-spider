package anansi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/ShellMonster/anansi-spider/internal/schema"
)

// TableNamer may be implemented by item structs to declare their target table
// or collection name explicitly (ADR-07).
type TableNamer interface {
	TableName() string
}

// WriteOp specifies the persistence semantics for an ItemBatch.
type WriteOp uint8

const (
	// OpSave persists full items (built-in DB pipelines default to idempotent
	// Upsert/Ignore per Invariant 5).
	OpSave WriteOp = iota

	// OpUpdate updates existing records on UniqueKeys for UpdateCols.
	OpUpdate
)

// ItemBatch carries a columnar batch of items destined for a single Table
// (ADR-07). Values is column-major: len(Values) == len(Columns) and each
// Values[i] slice has length RowCount. RawItems retains the original emitted
// Go values for custom non-SQL pipelines.
type ItemBatch struct {
	Table      string
	Op         WriteOp
	Columns    []string
	UniqueKeys []string
	UpdateCols []string
	RowCount   int
	Values     [][]any
	RawItems   []any
}

// Pipeline durably persists columnar ItemBatches emitted by handlers.
type Pipeline interface {
	WriteBatch(ctx context.Context, batch *ItemBatch) error
	Close() error
}

// ErrPipelineClosed is returned when WriteBatch is called on a closed pipeline.
var ErrPipelineClosed = errors.New("anansi: pipeline is closed")

const defaultMaxOpenPipelineFiles = 64

// ConsolePipeline logs structured batch metadata (table, op, row count, columns)
// using log/slog.
type ConsolePipeline struct {
	logger *slog.Logger
}

// NewConsolePipeline constructs a ConsolePipeline backed by logger. If logger
// is nil, slog.Default() is used.
func NewConsolePipeline(logger *slog.Logger) *ConsolePipeline {
	if logger == nil {
		logger = slog.Default()
	}
	return &ConsolePipeline{logger: logger}
}

// WriteBatch emits a structured slog Info record describing batch.
func (p *ConsolePipeline) WriteBatch(ctx context.Context, batch *ItemBatch) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if batch == nil || batch.RowCount == 0 {
		return nil
	}
	logger := p.logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.InfoContext(ctx, "item batch written",
		slog.String("table", batch.Table),
		slog.String("op", writeOpName(batch.Op)),
		slog.Int("rows", batch.RowCount),
		slog.Int("columns", len(batch.Columns)),
	)
	return nil
}

// Close is a no-op for ConsolePipeline.
func (p *ConsolePipeline) Close() error {
	return nil
}

func writeOpName(op WriteOp) string {
	switch op {
	case OpSave:
		return "save"
	case OpUpdate:
		return "update"
	default:
		return fmt.Sprintf("op(%d)", op)
	}
}

// ColLookup maps ItemBatch column names to their indices in batch.Columns.
// For the common <= 16 column case it uses a zero-allocation linear scan over
// the slice, switching to an O(1) map for wider schemas (ADR-12).
type ColLookup struct {
	cols []string
	m    map[string]int
}

// NewColLookup builds a ColLookup for cols.
func NewColLookup(cols []string) ColLookup {
	if len(cols) <= 16 {
		return ColLookup{cols: cols}
	}
	m := make(map[string]int, len(cols))
	for i, c := range cols {
		m[c] = i
	}
	return ColLookup{cols: cols, m: m}
}

// Index returns the index of col in the underlying column slice, or (-1, false).
func (l ColLookup) Index(col string) (int, bool) {
	if l.m != nil {
		idx, ok := l.m[col]
		return idx, ok
	}
	for i, c := range l.cols {
		if c == col {
			return i, true
		}
	}
	return -1, false
}

// ValidateItemBatch validates columnar ItemBatch invariants (non-nil batch,
// non-negative RowCount, non-empty Columns, matching Values matrix shape, no
// duplicate column names, and UniqueKeys/UpdateCols membership in Columns) and
// optionally runs checkCol on every column, unique key, and update column name.
// It returns a ColLookup mapping each column name to its index in batch.Columns.
func ValidateItemBatch(batch *ItemBatch, checkCol func(string) error) (ColLookup, error) {
	if batch == nil {
		return ColLookup{}, errors.New("anansi: malformed ItemBatch: nil batch")
	}
	if batch.RowCount < 0 {
		return ColLookup{}, fmt.Errorf("anansi: malformed ItemBatch %q: negative RowCount %d", batch.Table, batch.RowCount)
	}
	if len(batch.Columns) == 0 {
		return ColLookup{}, fmt.Errorf("anansi: malformed ItemBatch %q: empty Columns", batch.Table)
	}
	if len(batch.Values) != len(batch.Columns) {
		return ColLookup{}, fmt.Errorf("anansi: malformed ItemBatch %q: len(Values)=%d != len(Columns)=%d",
			batch.Table, len(batch.Values), len(batch.Columns))
	}

	var lookup ColLookup
	if len(batch.Columns) <= 16 {
		for i, col := range batch.Columns {
			if checkCol != nil {
				if err := checkCol(col); err != nil {
					return ColLookup{}, err
				}
			}
			for j := range i {
				if batch.Columns[j] == col {
					return ColLookup{}, fmt.Errorf("anansi: malformed ItemBatch %q: duplicate column %q", batch.Table, col)
				}
			}
			if len(batch.Values[i]) != batch.RowCount {
				return ColLookup{}, fmt.Errorf("anansi: malformed ItemBatch %q: column %q has %d values, want %d",
					batch.Table, col, len(batch.Values[i]), batch.RowCount)
			}
		}
		lookup = ColLookup{cols: batch.Columns}
	} else {
		colIndex := make(map[string]int, len(batch.Columns))
		for i, col := range batch.Columns {
			if checkCol != nil {
				if err := checkCol(col); err != nil {
					return ColLookup{}, err
				}
			}
			if _, dup := colIndex[col]; dup {
				return ColLookup{}, fmt.Errorf("anansi: malformed ItemBatch %q: duplicate column %q", batch.Table, col)
			}
			if len(batch.Values[i]) != batch.RowCount {
				return ColLookup{}, fmt.Errorf("anansi: malformed ItemBatch %q: column %q has %d values, want %d",
					batch.Table, col, len(batch.Values[i]), batch.RowCount)
			}
			colIndex[col] = i
		}
		lookup = ColLookup{cols: batch.Columns, m: colIndex}
	}

	for _, uk := range batch.UniqueKeys {
		if checkCol != nil {
			if err := checkCol(uk); err != nil {
				return ColLookup{}, err
			}
		}
		if _, ok := lookup.Index(uk); !ok {
			return ColLookup{}, fmt.Errorf("anansi: malformed ItemBatch %q: unique key %q not in Columns", batch.Table, uk)
		}
	}

	for _, uc := range batch.UpdateCols {
		if checkCol != nil {
			if err := checkCol(uc); err != nil {
				return ColLookup{}, err
			}
		}
		if _, ok := lookup.Index(uc); !ok {
			return ColLookup{}, fmt.Errorf("anansi: malformed ItemBatch %q: update column %q not in Columns", batch.Table, uc)
		}
	}

	return lookup, nil
}

func validateBatchShape(batch *ItemBatch) error {
	if len(batch.Values) != len(batch.Columns) {
		return fmt.Errorf("anansi: malformed ItemBatch %q: len(Values)=%d != len(Columns)=%d",
			batch.Table, len(batch.Values), len(batch.Columns))
	}
	for c, colVals := range batch.Values {
		if len(colVals) != batch.RowCount {
			return fmt.Errorf("anansi: malformed ItemBatch %q: column %q has %d values, want %d",
				batch.Table, batch.Columns[c], len(colVals), batch.RowCount)
		}
	}
	return nil
}

func sanitizeTableFileName(table string) string {
	table = strings.TrimSpace(table)
	if table == "" {
		return "items"
	}
	var b strings.Builder
	b.Grow(len(table))
	for i := range len(table) {
		c := table[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), "_")
	if out == "" {
		return "items"
	}
	return out
}

func disambiguateTableFileName(rawTable, safeName string) string {
	sum := sha256.Sum256([]byte(rawTable))
	return safeName + "_" + hex.EncodeToString(sum[:4])
}

// BuildItemBatch extracts a typed slice of structs (or *structs) into a
// columnar *ItemBatch using the compiled schema cache (ADR-07, ADR-12).
// If updateCols is non-empty, it overrides the schema's default UpdateCols.
func BuildItemBatch[T any](op WriteOp, items []T, updateCols ...string) (*ItemBatch, error) {
	cb, err := schema.Extract(items)
	if err != nil {
		return nil, err
	}
	return columnarToItemBatch(op, cb, updateCols), nil
}

// BuildItemBatchAny extracts an untyped slice of homogeneous structs (or
// *structs) into a columnar *ItemBatch using the compiled schema cache.
func BuildItemBatchAny(op WriteOp, items []any, updateCols ...string) (*ItemBatch, error) {
	cb, err := schema.ExtractAny(items)
	if err != nil {
		return nil, err
	}
	return columnarToItemBatch(op, cb, updateCols), nil
}

// ItemFingerprint computes a deterministic "fp1:" SHA-256 fingerprint for item
// based on its UniqueKeys (or all non-zero columns if none are tagged unique).
func ItemFingerprint(item any) (string, error) {
	return schema.Fingerprint(item)
}

func columnarToItemBatch(op WriteOp, cb *schema.ColumnarBatch, overrideUpdateCols []string) *ItemBatch {
	upd := cb.UpdateCols
	if len(overrideUpdateCols) > 0 {
		upd = slices.Clone(overrideUpdateCols)
	}
	return &ItemBatch{
		Table:      cb.Table,
		Op:         op,
		Columns:    cb.Columns,
		UniqueKeys: cb.UniqueKeys,
		UpdateCols: upd,
		RowCount:   cb.RowCount,
		Values:     cb.Values,
		RawItems:   cb.RawItems,
	}
}
