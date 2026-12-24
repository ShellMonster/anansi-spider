package sql

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	_ "github.com/go-sql-driver/mysql" // register mysql database/sql driver
)

const (
	// MySQLMaxBindParams is the hard MySQL protocol placeholder limit (uint16).
	MySQLMaxBindParams = 65535

	// DefaultMySQLMaxRowsPerChunk is the default row cap per multi-row statement.
	DefaultMySQLMaxRowsPerChunk = 1000

	// DefaultMySQLMaxPacketBytes is the conservative default max_allowed_packet
	// guard (4 MiB) used to split oversized multi-row statements.
	DefaultMySQLMaxPacketBytes = 4 << 20
)

// SQLExecutor is the minimal database/sql execution contract satisfied by
// *sql.DB, *sql.Conn, and *sql.Tx.
type SQLExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) (stdsql.Result, error)
}

// SQLQueryExecutor extends SQLExecutor with query methods needed by
// MySQLTaskStore and MySQLBatchStore. *sql.DB, *sql.Conn, and *sql.Tx all
// satisfy this interface natively.
type SQLQueryExecutor interface {
	SQLExecutor
	QueryContext(ctx context.Context, query string, args ...any) (*stdsql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *stdsql.Row
}

// SQLRows abstracts *sql.Rows so unit tests can use lightweight fake drivers
// without requiring a live MySQL instance.
type SQLRows interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
	Close() error
}

// SQLRow abstracts *sql.Row for fakeable single-row scans.
type SQLRow interface {
	Scan(dest ...any) error
}

// SQLTx abstracts a database/sql transaction for both *sql.Tx and fake test
// transactions.
type SQLTx interface {
	SQLExecutor
	QueryRows(ctx context.Context, query string, args ...any) (SQLRows, error)
	QuerySingleRow(ctx context.Context, query string, args ...any) SQLRow
	Commit() error
	Rollback() error
}

// SQLTxStarter is optionally implemented by custom fake executors in tests to
// return a SQLTx without needing a real *sql.DB.
type SQLTxStarter interface {
	BeginSQLTx(ctx context.Context) (SQLTx, error)
}

type stdSQLTxAdapter struct {
	tx *stdsql.Tx
}

func (a *stdSQLTxAdapter) ExecContext(ctx context.Context, query string, args ...any) (stdsql.Result, error) {
	return a.tx.ExecContext(ctx, query, args...)
}

func (a *stdSQLTxAdapter) QueryRows(ctx context.Context, query string, args ...any) (SQLRows, error) {
	return a.tx.QueryContext(ctx, query, args...)
}

func (a *stdSQLTxAdapter) QuerySingleRow(ctx context.Context, query string, args ...any) SQLRow {
	return a.tx.QueryRowContext(ctx, query, args...)
}

func (a *stdSQLTxAdapter) Commit() error   { return a.tx.Commit() }
func (a *stdSQLTxAdapter) Rollback() error { return a.tx.Rollback() }

type stdSQLDBBeginner interface {
	BeginTx(ctx context.Context, opts *stdsql.TxOptions) (*stdsql.Tx, error)
}

func supportsSQLTx(exec any) bool {
	if _, ok := exec.(SQLTxStarter); ok {
		return true
	}
	_, ok := exec.(stdSQLDBBeginner)
	return ok
}

func beginSQLTx(ctx context.Context, exec any) (SQLTx, bool, error) {
	if starter, ok := exec.(SQLTxStarter); ok {
		tx, err := starter.BeginSQLTx(ctx)
		return tx, true, err
	}
	if db, ok := exec.(stdSQLDBBeginner); ok {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return nil, true, err
		}
		return &stdSQLTxAdapter{tx: tx}, true, nil
	}
	return nil, false, nil
}

// MySQLPipelineConfig configures a MySQLPipeline.
type MySQLPipelineConfig struct {
	// ConflictPolicy controls OpSave conflict behavior. Defaults to
	// ConflictUpsert (ON DUPLICATE KEY UPDATE, Invariant 5).
	ConflictPolicy ConflictPolicy

	// MaxRowsPerChunk limits rows per multi-row statement. Defaults to 1000.
	MaxRowsPerChunk int

	// MaxParamsPerQuery caps bind placeholders per statement. Clamped to
	// MySQLMaxBindParams (65535).
	MaxParamsPerQuery int

	// MaxPacketBytes guards estimated SQL + parameter bytes per statement.
	// Defaults to DefaultMySQLMaxPacketBytes (4 MiB).
	MaxPacketBytes int

	// UseRowAlias uses MySQL 8.0.19+ row alias syntax (`AS _anansi_new ON
	// DUPLICATE KEY UPDATE col = _anansi_new.col`) instead of legacy
	// `VALUES(col)`. Defaults to false for broad MySQL 5.7/8.x/MariaDB support.
	UseRowAlias bool

	// CloseExecutor closes the underlying executor on Close() if it implements
	// Close() error. Defaults to false.
	CloseExecutor bool

	// MaxDeadlockRetries caps transient retries on MySQL InnoDB deadlock
	// (Error 1213 / SQLSTATE 40001) and lock-wait timeout (Error 1205).
	// Defaults to DefaultMySQLMaxDeadlockRetries (3); negative disables retries.
	MaxDeadlockRetries int

	// DeadlockBaseBackoff is the base delay for jittered exponential backoff
	// between deadlock retries. Defaults to DefaultMySQLDeadlockBaseBackoff (15ms).
	DeadlockBaseBackoff time.Duration
}

// MySQLPipeline implements anansi.Pipeline using chunked multi-row MySQL
// Upsert/Ignore statements with strict 65,535 bind-parameter and packet-size
// chunking (ADR-07, ADR-12, Invariant 5).
type MySQLPipeline struct {
	exec   SQLExecutor
	cfg    MySQLPipelineConfig
	closed atomic.Bool

	tplCache      sync.Map
	tplCacheCount atomic.Int64
}

var _ anansi.Pipeline = (*MySQLPipeline)(nil)

// NewMySQLPipeline constructs a MySQLPipeline backed by exec (e.g. *sql.DB).
func NewMySQLPipeline(exec SQLExecutor, cfg MySQLPipelineConfig) (*MySQLPipeline, error) {
	if exec == nil {
		return nil, fmt.Errorf("anansi/sql: nil MySQL executor")
	}
	if cfg.MaxRowsPerChunk <= 0 {
		cfg.MaxRowsPerChunk = DefaultMySQLMaxRowsPerChunk
	}
	if cfg.MaxParamsPerQuery <= 0 || cfg.MaxParamsPerQuery > MySQLMaxBindParams {
		cfg.MaxParamsPerQuery = MySQLMaxBindParams
	}
	if cfg.MaxPacketBytes <= 0 {
		cfg.MaxPacketBytes = DefaultMySQLMaxPacketBytes
	}
	if cfg.MaxDeadlockRetries == 0 {
		cfg.MaxDeadlockRetries = DefaultMySQLMaxDeadlockRetries
	} else if cfg.MaxDeadlockRetries < 0 {
		cfg.MaxDeadlockRetries = 0
	}
	if cfg.DeadlockBaseBackoff <= 0 {
		cfg.DeadlockBaseBackoff = DefaultMySQLDeadlockBaseBackoff
	}
	return &MySQLPipeline{
		exec: exec,
		cfg:  cfg,
	}, nil
}

// WriteBatch persists batch to MySQL in chunked parameterized statements.
func (p *MySQLPipeline) WriteBatch(ctx context.Context, batch *anansi.ItemBatch) error {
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
func (p *MySQLPipeline) Close() error {
	if p.closed.Swap(true) {
		return nil
	}
	if !p.cfg.CloseExecutor {
		return nil
	}
	return closeExecutor(p.exec)
}
