package sql

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DefaultPostgresMaxRowsPerChunk caps the number of rows sent in a single
// PostgreSQL UNNEST statement when PostgresPipelineConfig.MaxRowsPerChunk <= 0.
const DefaultPostgresMaxRowsPerChunk = 5000

// PGExecutor is the minimal execution contract required by PostgresPipeline
// and EnsurePostgresSchema. *pgxpool.Pool, *pgx.Conn, and pgx.Tx all satisfy
// this interface natively.
type PGExecutor interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

// PGQueryExecutor extends PGExecutor with query capabilities needed by
// PostgresTaskStore and PostgresBatchStore. *pgxpool.Pool, *pgx.Conn, and
// pgx.Tx all satisfy this interface natively.
type PGQueryExecutor interface {
	PGExecutor
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// PGTxBeginner is optionally implemented by PGExecutor values (such as
// *pgxpool.Pool and *pgx.Conn) so multi-chunk batches run atomically inside a
// single PostgreSQL transaction.
type PGTxBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// PostgresPipelineConfig configures a PostgresPipeline.
type PostgresPipelineConfig struct {
	// ConflictPolicy controls OpSave conflict behavior. Defaults to
	// ConflictUpsert (Invariant 5).
	ConflictPolicy ConflictPolicy

	// MaxRowsPerChunk splits large batches into chunks of at most this many
	// rows. Defaults to DefaultPostgresMaxRowsPerChunk (5000).
	MaxRowsPerChunk int

	// ColumnTypes overrides inferred PostgreSQL array element types per column.
	// Keys may be "table.column" (higher precedence) or "column". Values are
	// scalar PostgreSQL type names such as "uuid", "jsonb", "numeric", or
	// "inet" (validated against SQL injection).
	ColumnTypes map[string]string

	// CloseExecutor closes the underlying executor on Close() if it implements
	// either Close() or Close() error. Defaults to false.
	CloseExecutor bool
}

// PostgresPipeline implements anansi.Pipeline using constant-shape PostgreSQL
// UNNEST columnar batch statements over pgx/v5 (ADR-07, ADR-12, Invariant 5).
type PostgresPipeline struct {
	exec   PGExecutor
	cfg    PostgresPipelineConfig
	closed atomic.Bool

	// Bounded cache of constant-shape UNNEST SQL statements keyed by
	// schema+types signature.
	stmtCache      sync.Map
	stmtCacheCount atomic.Int64
}

var _ anansi.Pipeline = (*PostgresPipeline)(nil)

// NewPostgresPipeline constructs a PostgresPipeline backed by exec.
func NewPostgresPipeline(exec PGExecutor, cfg PostgresPipelineConfig) (*PostgresPipeline, error) {
	if exec == nil {
		return nil, fmt.Errorf("anansi/sql: nil PostgreSQL executor")
	}
	if cfg.MaxRowsPerChunk <= 0 {
		cfg.MaxRowsPerChunk = DefaultPostgresMaxRowsPerChunk
	}
	var validatedTypes map[string]string
	if len(cfg.ColumnTypes) > 0 {
		validatedTypes = make(map[string]string, len(cfg.ColumnTypes))
		for k, v := range cfg.ColumnTypes {
			norm, err := ValidatePGType(v)
			if err != nil {
				return nil, fmt.Errorf("anansi/sql: column type override %q: %w", k, err)
			}
			validatedTypes[k] = norm
		}
		cfg.ColumnTypes = validatedTypes
	}
	return &PostgresPipeline{
		exec: exec,
		cfg:  cfg,
	}, nil
}

// WriteBatch persists batch to PostgreSQL using columnar UNNEST arrays.
func (p *PostgresPipeline) WriteBatch(ctx context.Context, batch *anansi.ItemBatch) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.closed.Load() {
		return ErrPipelineClosed
	}
	if batch == nil || batch.RowCount == 0 {
		return nil
	}

	colIndex, err := validateBatch(batch)
	if err != nil {
		return err
	}

	switch batch.Op {
	case anansi.OpSave:
		return p.writeSave(ctx, batch, colIndex)
	case anansi.OpUpdate:
		return p.writeUpdate(ctx, batch, colIndex)
	default:
		return fmt.Errorf("%w: %d", ErrUnsupportedOp, batch.Op)
	}
}

// Close marks the pipeline closed and optionally closes the underlying executor.
func (p *PostgresPipeline) Close() error {
	if p.closed.Swap(true) {
		return nil
	}
	if !p.cfg.CloseExecutor {
		return nil
	}
	return closeExecutor(p.exec)
}

func (p *PostgresPipeline) writeSave(ctx context.Context, batch *anansi.ItemBatch, colIndex anansi.ColLookup) error {
	numCols := len(batch.Columns)
	colTypes := make([]string, numCols)
	for c, col := range batch.Columns {
		colTypes[c] = p.resolveColumnType(batch.Table, col, batch.Values[c])
	}

	query, err := p.buildSaveSQL(batch.Table, batch.Columns, batch.UniqueKeys, batch.UpdateCols, colTypes)
	if err != nil {
		return err
	}

	var keyIdxs []int
	if len(batch.UniqueKeys) > 0 {
		dedupKeys := dedupeStrings(batch.UniqueKeys)
		keyIdxs = make([]int, len(dedupKeys))
		for i, k := range dedupKeys {
			keyIdxs[i], _ = colIndex.Index(k)
		}
	}

	return p.execChunked(ctx, batch.RowCount, func(ctx context.Context, exec PGExecutor, start, end int) error {
		args, err := encodePGSaveChunk(batch, colTypes, keyIdxs, p.cfg.ConflictPolicy, start, end)
		if err != nil {
			return err
		}
		if _, err := exec.Exec(ctx, query, args...); err != nil {
			return fmt.Errorf("anansi/sql: postgres save %q [%d:%d]: %w", batch.Table, start, end, err)
		}
		return nil
	})
}

func (p *PostgresPipeline) writeUpdate(ctx context.Context, batch *anansi.ItemBatch, colIndex anansi.ColLookup) error {
	if len(batch.UniqueKeys) == 0 {
		return ErrMissingUniqueKeys
	}
	uniqueKeys := dedupeStrings(batch.UniqueKeys)
	updateCols := resolveNonKeyUpdateCols(batch.Columns, uniqueKeys, batch.UpdateCols)
	if len(updateCols) == 0 {
		return ErrNoUpdateColumns
	}

	// Only bind UniqueKeys + non-key UpdateCols in UNNEST.
	boundCols := make([]string, 0, len(uniqueKeys)+len(updateCols))
	boundCols = append(boundCols, uniqueKeys...)
	boundCols = append(boundCols, updateCols...)

	colTypes := make([]string, len(boundCols))
	boundIdxs := make([]int, len(boundCols))
	for i, col := range boundCols {
		idx, _ := colIndex.Index(col)
		boundIdxs[i] = idx
		colTypes[i] = p.resolveColumnType(batch.Table, col, batch.Values[idx])
	}

	query, err := p.buildUpdateSQL(batch.Table, uniqueKeys, updateCols, boundCols, colTypes)
	if err != nil {
		return err
	}

	numKeys := len(uniqueKeys)
	return p.execChunked(ctx, batch.RowCount, func(ctx context.Context, exec PGExecutor, start, end int) error {
		args, err := encodePGUpdateChunk(batch, boundCols, boundIdxs, colTypes, numKeys, start, end)
		if err != nil {
			return err
		}
		if _, err := exec.Exec(ctx, query, args...); err != nil {
			return fmt.Errorf("anansi/sql: postgres update %q [%d:%d]: %w", batch.Table, start, end, err)
		}
		return nil
	})
}

func (p *PostgresPipeline) execChunked(
	ctx context.Context,
	rowCount int,
	fn func(ctx context.Context, exec PGExecutor, start, end int) error,
) error {
	chunkSize := p.cfg.MaxRowsPerChunk
	if rowCount <= chunkSize {
		return fn(ctx, p.exec, 0, rowCount)
	}

	// Multi-chunk write: run atomically in a transaction when supported.
	if beginner, ok := p.exec.(PGTxBeginner); ok {
		tx, err := beginner.Begin(ctx)
		if err != nil {
			return fmt.Errorf("anansi/sql: begin postgres tx: %w", err)
		}
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback(context.WithoutCancel(ctx))
			}
		}()

		for start := 0; start < rowCount; start += chunkSize {
			if err := ctx.Err(); err != nil {
				return err
			}
			end := min(start+chunkSize, rowCount)
			if err := fn(ctx, tx, start, end); err != nil {
				return err
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("anansi/sql: commit postgres tx: %w", err)
		}
		committed = true
		return nil
	}

	for start := 0; start < rowCount; start += chunkSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(start+chunkSize, rowCount)
		if err := fn(ctx, p.exec, start, end); err != nil {
			return err
		}
	}
	return nil
}

func (p *PostgresPipeline) resolveColumnType(table, col string, vals []any) string {
	if len(p.cfg.ColumnTypes) > 0 {
		if t, ok := p.cfg.ColumnTypes[table+"."+col]; ok {
			return t
		}
		if t, ok := p.cfg.ColumnTypes[col]; ok {
			return t
		}
	}
	return inferPGColumnType(vals)
}
