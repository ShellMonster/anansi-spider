package anansi

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// CSVPipelineOption customizes a CSVPipeline created by NewCSVPipeline.
type CSVPipelineOption func(*CSVPipeline)

// WithCSVEscapeFormulas controls whether string and []byte cells starting with
// spreadsheet formula-trigger characters ('=', '+', '-', '@', '\t', '\r') are
// prefixed with "'" to prevent CSV/DDE formula injection (F-09). Defaults to true.
func WithCSVEscapeFormulas(enabled bool) CSVPipelineOption {
	return func(p *CSVPipeline) {
		p.escapeFormulas = enabled
	}
}

// WithCSVMaxOpenFiles sets the maximum number of simultaneously open per-table
// CSV file handles before LRU eviction closes idle handles (defaults to 64).
func WithCSVMaxOpenFiles(n int) CSVPipelineOption {
	return func(p *CSVPipeline) {
		p.pool.setMaxOpen(n)
	}
}

// WithCSVMaxFileBytes enables size-based file rotation when adding the next
// record would exceed n bytes, rotating to <stem>.001.csv[.gz], <stem>.002.csv[.gz],
// and re-writing the CSV header on every newly rotated part. Values <= 0 disable rotation.
func WithCSVMaxFileBytes(n int64) CSVPipelineOption {
	return func(p *CSVPipeline) {
		p.pool.setMaxFileBytes(n)
	}
}

// WithCSVGzip enables transparent gzip compression with a .csv.gz extension,
// finalizing gzip trailers cleanly on rotation, LRU eviction, and Close.
func WithCSVGzip(enabled bool) CSVPipelineOption {
	return func(p *CSVPipeline) {
		p.pool.setGzip(enabled)
	}
}

// CSVPipeline persists columnar ItemBatches as per-table CSV files under a
// target directory. Each table writer is mutex-guarded, verifies column schema
// consistency, disambiguates colliding sanitized table names, escapes
// spreadsheet formula prefixes by default, supports size-based rotation and
// gzip compression, bounds open FDs via LRU, and flushes on WriteBatch/Close.
type CSVPipeline struct {
	dir            string
	escapeFormulas bool

	mu        sync.Mutex
	closed    bool
	pool      lruTableWriterPool[*tableCSVWriter]
	tableMeta map[string]*csvTableMeta // fileStem -> header/schema state
	rowBuf    bytes.Buffer
	hdrBuf    bytes.Buffer
}

type csvTableMeta struct {
	rawTable      string
	columns       []string
	headerWritten bool
}

type tableCSVWriter struct {
	sink *rotatingFileSink
	meta *csvTableMeta
}

func (tw *tableCSVWriter) Close() error {
	return tw.sink.Close()
}

// NewCSVPipeline constructs a CSVPipeline writing <dir>/<table>.csv[.gz] files.
func NewCSVPipeline(dir string, opts ...CSVPipelineOption) *CSVPipeline {
	p := &CSVPipeline{
		dir:            dir,
		escapeFormulas: true,
		pool:           newLRUTableWriterPool[*tableCSVWriter](dir, "csv", defaultMaxOpenPipelineFiles),
		tableMeta:      make(map[string]*csvTableMeta),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p
}

// WriteBatch writes all rows in batch to <dir>/<table>.csv[.gz] (rotating parts
// when WithCSVMaxFileBytes is configured) and flushes.
func (p *CSVPipeline) WriteBatch(ctx context.Context, batch *ItemBatch) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if batch == nil || batch.RowCount == 0 {
		return nil
	}
	if err := validateBatchShape(batch); err != nil {
		return err
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrPipelineClosed
	}

	fileStem, tw, err := p.getWriterLocked(batch.Table)
	if err != nil {
		return err
	}

	if tw.meta.headerWritten && len(tw.meta.columns) > 0 && !slices.Equal(tw.meta.columns, batch.Columns) {
		return fmt.Errorf("anansi: csv schema mismatch for table %q: got columns %v, want %v",
			batch.Table, batch.Columns, tw.meta.columns)
	}

	if !tw.meta.headerWritten && len(batch.Columns) > 0 {
		if err := encodeCSVRecord(&p.hdrBuf, batch.Columns); err != nil {
			return fmt.Errorf("anansi: csv encode header for %q: %w", batch.Table, err)
		}
		if err := tw.sink.writeRecord(p.hdrBuf.Bytes(), false); err != nil {
			return fmt.Errorf("anansi: csv write header for %q: %w", batch.Table, err)
		}
		tw.meta.headerWritten = true
		tw.meta.columns = slices.Clone(batch.Columns)
	}

	numCols := len(batch.Columns)
	cells := make([]string, numCols)
	for r := range batch.RowCount {
		for c := range numCols {
			cells[c] = formatCSVCell(batch.Values[c][r], p.escapeFormulas)
		}
		if err := encodeCSVRecord(&p.rowBuf, cells); err != nil {
			return fmt.Errorf("anansi: csv encode row %d for %q: %w", r, batch.Table, err)
		}
		if p.pool.shouldRotateLocked(fileStem, int64(p.rowBuf.Len())) {
			tw, err = p.rotateWriterLocked(fileStem, batch.Table)
			if err != nil {
				return err
			}
			cols := tw.meta.columns
			if len(cols) == 0 {
				cols = batch.Columns
			}
			if tw.sink.initialSize == 0 && len(cols) > 0 {
				if err := encodeCSVRecord(&p.hdrBuf, cols); err != nil {
					return fmt.Errorf("anansi: csv encode rotated header for %q: %w", batch.Table, err)
				}
				if err := tw.sink.writeRecord(p.hdrBuf.Bytes(), false); err != nil {
					return fmt.Errorf("anansi: csv write rotated header for %q: %w", batch.Table, err)
				}
			}
		}
		if err := tw.sink.writeRecord(p.rowBuf.Bytes(), true); err != nil {
			return fmt.Errorf("anansi: csv write row %d for %q: %w", r, batch.Table, err)
		}
	}

	if p.rowBuf.Cap() > 256<<10 {
		p.rowBuf = bytes.Buffer{}
	}
	if p.hdrBuf.Cap() > 64<<10 {
		p.hdrBuf = bytes.Buffer{}
	}

	if err := tw.sink.Flush(); err != nil {
		return fmt.Errorf("anansi: csv flush for %q: %w", batch.Table, err)
	}
	return nil
}

func (p *CSVPipeline) openWriterLocked(table, fileStem string, state *tablePartState) (*tableCSVWriter, error) {
	sink, initialSize, err := openRotatingFileSink(p.dir, fileStem, "csv", p.pool.gzipEnabled, state)
	if err != nil {
		return nil, err
	}

	meta := p.tableMeta[fileStem]
	if meta == nil {
		headerWritten := initialSize > 0
		var existingCols []string
		if headerWritten {
			existingCols = readExistingCSVHeader(sink.path, p.pool.gzipEnabled)
		}
		meta = &csvTableMeta{
			rawTable:      strings.TrimSpace(table),
			columns:       existingCols,
			headerWritten: headerWritten,
		}
		p.tableMeta[fileStem] = meta
	}

	return &tableCSVWriter{
		sink: sink,
		meta: meta,
	}, nil
}

func (p *CSVPipeline) getWriterLocked(table string) (string, *tableCSVWriter, error) {
	return p.pool.getOrOpenLocked(table, func(fileStem string, state *tablePartState) (*tableCSVWriter, error) {
		return p.openWriterLocked(table, fileStem, state)
	})
}

func (p *CSVPipeline) rotateWriterLocked(fileStem, table string) (*tableCSVWriter, error) {
	return p.pool.rotateLocked(fileStem, func(stem string, state *tablePartState) (*tableCSVWriter, error) {
		return p.openWriterLocked(table, stem, state)
	})
}

func encodeCSVRecord(buf *bytes.Buffer, rec []string) error {
	buf.Reset()
	cw := csv.NewWriter(buf)
	if err := cw.Write(rec); err != nil {
		return err
	}
	cw.Flush()
	return cw.Error()
}

func readExistingCSVHeader(path string, gzipEnabled bool) []string {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()

	var r io.Reader = f
	if gzipEnabled {
		gz, err := gzip.NewReader(f)
		if err != nil {
			return nil
		}
		defer gz.Close()
		r = gz
	}
	rec, err := csv.NewReader(r).Read()
	if err != nil || len(rec) == 0 {
		return nil
	}
	return rec
}

// Close flushes and closes all open per-table CSV files.
func (p *CSVPipeline) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil
	}
	p.closed = true
	return p.pool.closeAllLocked()
}

func escapeCSVFormula(s string) string {
	if len(s) == 0 {
		return s
	}
	switch s[0] {
	case '=', '+', '-', '@', '\t', '\r':
		return "'" + s
	default:
		return s
	}
}

func formatCSVCell(v any, escapeFormulas bool) string {
	if v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		if escapeFormulas {
			return escapeCSVFormula(x)
		}
		return x
	case []byte:
		s := string(x)
		if escapeFormulas {
			return escapeCSVFormula(s)
		}
		return s
	case bool:
		return strconv.FormatBool(x)
	case int:
		return strconv.Itoa(x)
	case int8:
		return strconv.FormatInt(int64(x), 10)
	case int16:
		return strconv.FormatInt(int64(x), 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint:
		return strconv.FormatUint(uint64(x), 10)
	case uint8:
		return strconv.FormatUint(uint64(x), 10)
	case uint16:
		return strconv.FormatUint(uint64(x), 10)
	case uint32:
		return strconv.FormatUint(uint64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float32:
		return strconv.FormatFloat(float64(x), 'g', -1, 32)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case time.Time:
		if x.IsZero() {
			return ""
		}
		return x.Format(time.RFC3339Nano)
	case time.Duration:
		return x.String()
	case fmt.Stringer:
		rv := reflect.ValueOf(v)
		if rv.Kind() == reflect.Pointer && rv.IsNil() {
			return ""
		}
		s := x.String()
		if escapeFormulas {
			return escapeCSVFormula(s)
		}
		return s
	default:
		rv := reflect.ValueOf(v)
		if rv.Kind() == reflect.Pointer {
			if rv.IsNil() {
				return ""
			}
			return formatCSVCell(rv.Elem().Interface(), escapeFormulas)
		}
		return fmt.Sprint(v)
	}
}
