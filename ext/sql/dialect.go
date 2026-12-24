package sql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// Dialect identifies the target SQL database engine.
type Dialect uint8

const (
	// DialectPostgres targets PostgreSQL (double-quoted identifiers, $N placeholders).
	DialectPostgres Dialect = iota
	// DialectMySQL targets MySQL / MariaDB (backtick-quoted identifiers, ? placeholders).
	DialectMySQL
)

// String returns a human-readable dialect name.
func (d Dialect) String() string {
	switch d {
	case DialectPostgres:
		return "postgres"
	case DialectMySQL:
		return "mysql"
	default:
		return fmt.Sprintf("dialect(%d)", d)
	}
}

// ConflictPolicy controls how OpSave handles unique key / primary key
// collisions. Per System Invariant 5, all built-in SQL pipelines default to
// ConflictUpsert (idempotent Upsert).
type ConflictPolicy uint8

const (
	// ConflictUpsert updates existing rows on conflict (ON CONFLICT DO UPDATE /
	// ON DUPLICATE KEY UPDATE). This is the zero-value default.
	ConflictUpsert ConflictPolicy = iota
	// ConflictIgnore ignores conflicting rows (ON CONFLICT DO NOTHING / INSERT IGNORE).
	ConflictIgnore
)

// Common sentinel errors returned by ext/sql pipelines and stores.
var (
	ErrInvalidIdentifier    = errors.New("anansi/sql: invalid SQL identifier")
	ErrInvalidColumnType    = errors.New("anansi/sql: invalid PostgreSQL column type")
	ErrMalformedBatch       = errors.New("anansi/sql: malformed ItemBatch")
	ErrMissingUniqueKeys    = errors.New("anansi/sql: OpUpdate requires non-empty UniqueKeys")
	ErrNoUpdateColumns      = errors.New("anansi/sql: OpUpdate requires at least one non-key UpdateCol")
	ErrPipelineClosed       = anansi.ErrPipelineClosed
	ErrStoreClosed          = errors.New("anansi/sql: store is closed")
	ErrBatchNotFound        = errors.New("anansi/sql: batch not found")
	ErrBatchVersionConflict = errors.New("anansi/sql: batch version conflict")
	ErrTaskNotRunning       = errors.New("anansi/sql: task not running or lease expired")
	ErrUnsupportedOp        = errors.New("anansi/sql: unsupported write operation")
)

const (
	// maxIdentifierLen enforces a strict length upper bound compatible with
	// MySQL (64) and PostgreSQL (63).
	maxIdentifierLen = 64

	// maxPooledBuilderCap caps strings.Builder capacity returned to the pool
	// (ADR-12) to avoid retaining oversized buffers after unusually large queries.
	maxPooledBuilderCap = 256 << 10

	// maxTemplateCacheEntries bounds per-pipeline cached SQL template entries.
	maxTemplateCacheEntries = 1024
)

var sqlBuilderPool = sync.Pool{
	New: func() any {
		b := &strings.Builder{}
		b.Grow(512)
		return b
	},
}

func getSQLBuilder(growHint int) *strings.Builder {
	b := sqlBuilderPool.Get().(*strings.Builder)
	b.Reset()
	if growHint > 0 && b.Cap() < growHint {
		b.Grow(growHint)
	}
	return b
}

func putSQLBuilder(b *strings.Builder) {
	if b == nil {
		return
	}
	if b.Cap() > maxPooledBuilderCap {
		return
	}
	b.Reset()
	sqlBuilderPool.Put(b)
}

// ValidateIdentifier validates a single unqualified SQL identifier (column,
// table, or schema name). Only ASCII letters, digits, and underscores are
// allowed, starting with a letter or underscore, preventing SQL injection.
func ValidateIdentifier(ident string) error {
	if len(ident) == 0 || len(ident) > maxIdentifierLen {
		return fmt.Errorf("%w: %q", ErrInvalidIdentifier, ident)
	}
	c0 := ident[0]
	if !((c0 >= 'a' && c0 <= 'z') || (c0 >= 'A' && c0 <= 'Z') || c0 == '_') {
		return fmt.Errorf("%w: %q", ErrInvalidIdentifier, ident)
	}
	for i := 1; i < len(ident); i++ {
		c := ident[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') {
			return fmt.Errorf("%w: %q", ErrInvalidIdentifier, ident)
		}
	}
	return nil
}

// ValidateTableIdentifier validates a table name, allowing either "table" or
// schema-qualified "schema.table".
func ValidateTableIdentifier(table string) error {
	if table == "" {
		return fmt.Errorf("%w: empty table name", ErrInvalidIdentifier)
	}
	schemaPart, tablePart, hasDot := strings.Cut(table, ".")
	if !hasDot {
		return ValidateIdentifier(table)
	}
	if strings.ContainsRune(tablePart, '.') {
		return fmt.Errorf("%w: %q", ErrInvalidIdentifier, table)
	}
	if err := ValidateIdentifier(schemaPart); err != nil {
		return err
	}
	return ValidateIdentifier(tablePart)
}

// QuoteIdentifier validates and quotes a single SQL identifier for dialect.
func QuoteIdentifier(dialect Dialect, ident string) (string, error) {
	if err := ValidateIdentifier(ident); err != nil {
		return "", err
	}
	return quoteValidatedIdent(dialect, ident), nil
}

// QuoteTable validates and quotes a table name (or schema.table) for dialect.
func QuoteTable(dialect Dialect, table string) (string, error) {
	if err := ValidateTableIdentifier(table); err != nil {
		return "", err
	}
	schemaPart, tablePart, hasDot := strings.Cut(table, ".")
	if !hasDot {
		return quoteValidatedIdent(dialect, table), nil
	}
	return quoteValidatedIdent(dialect, schemaPart) + "." + quoteValidatedIdent(dialect, tablePart), nil
}

func quoteValidatedIdent(dialect Dialect, ident string) string {
	switch dialect {
	case DialectMySQL:
		return "`" + ident + "`"
	default:
		return `"` + ident + `"`
	}
}

func writeQuotedIdent(b *strings.Builder, dialect Dialect, ident string) {
	if dialect == DialectMySQL {
		b.WriteByte('`')
		b.WriteString(ident)
		b.WriteByte('`')
		return
	}
	b.WriteByte('"')
	b.WriteString(ident)
	b.WriteByte('"')
}

// ValidatePGType validates a PostgreSQL scalar type name used for UNNEST casts
// (e.g., "text", "bigint", "double precision", "uuid", "jsonb", "timestamptz").
// Trailing "[]" is stripped before validation if provided.
func ValidatePGType(pgType string) (string, error) {
	t := strings.TrimSpace(pgType)
	t = strings.TrimSuffix(t, "[]")
	t = strings.TrimSpace(t)
	if len(t) == 0 || len(t) > 64 {
		return "", fmt.Errorf("%w: %q", ErrInvalidColumnType, pgType)
	}
	// Normalize multiple spaces and lowercase type tokens so downstream
	// encoders match regardless of caller casing (e.g., "JSONB" -> "jsonb").
	parts := strings.Fields(t)
	if len(parts) == 0 || len(parts) > 4 {
		return "", fmt.Errorf("%w: %q", ErrInvalidColumnType, pgType)
	}
	for i, p := range parts {
		if err := ValidateIdentifier(p); err != nil {
			return "", fmt.Errorf("%w: %q", ErrInvalidColumnType, pgType)
		}
		parts[i] = strings.ToLower(p)
	}
	return strings.Join(parts, " "), nil
}

// validateBatch validates ItemBatch invariants via anansi.ValidateItemBatch
// and SQL identifier guards, returning an anansi.ColLookup mapping column names
// to their indices in batch.Columns.
func validateBatch(batch *anansi.ItemBatch) (anansi.ColLookup, error) {
	if batch == nil {
		return anansi.ColLookup{}, fmt.Errorf("%w: nil batch", ErrMalformedBatch)
	}
	if err := ValidateTableIdentifier(batch.Table); err != nil {
		return anansi.ColLookup{}, err
	}
	lookup, err := anansi.ValidateItemBatch(batch, ValidateIdentifier)
	if err != nil {
		if errors.Is(err, ErrInvalidIdentifier) {
			return anansi.ColLookup{}, err
		}
		return anansi.ColLookup{}, fmt.Errorf("%w: %w", ErrMalformedBatch, err)
	}
	return lookup, nil
}

// closeExecutor closes an optional PostgreSQL or MySQL executor supporting
// either Close() error (e.g. *sql.DB) or Close() (e.g. *pgxpool.Pool).
func closeExecutor(exec any) error {
	switch c := exec.(type) {
	case interface{ Close() error }:
		return c.Close()
	case interface{ Close() }:
		c.Close()
	}
	return nil
}

var sqlTimeLayouts = []string{
	"2006-01-02 15:04:05.999999999",
	"2006-01-02 15:04:05",
	time.RFC3339Nano,
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02T15:04:05.999999999",
	time.DateOnly,
}

// parseSQLTimeString parses ISO-8601 and SQL date/time strings consistently
// across PostgreSQL and MySQL (including ISO "T" timestamps without timezone).
func parseSQLTimeString(s string) (time.Time, error) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return time.Time{}, fmt.Errorf("anansi/sql: empty time/date string")
	}
	for _, layout := range sqlTimeLayouts {
		if t, err := time.ParseInLocation(layout, trimmed, time.UTC); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("anansi/sql: cannot parse date/time string %q", s)
}

func resolveStoreTableAndClock(dialect Dialect, table, defaultTable string, nowFn func() time.Time) (string, func() time.Time, error) {
	if table == "" {
		table = defaultTable
	}
	quotedTable, err := QuoteTable(dialect, table)
	if err != nil {
		return "", nil, err
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	return quotedTable, nowFn, nil
}

func checkStoreContext(ctx context.Context, closed *atomic.Bool) (context.Context, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ctx, err
	}
	if closed.Load() {
		return ctx, ErrStoreClosed
	}
	return ctx, nil
}

func normalizeSeedTaskDefaults(t anansi.SeedTask, now time.Time) (maxAttempts int, createdAt, updatedAt time.Time, leaseUntil *time.Time) {
	if !t.LeaseUntil.IsZero() {
		lu := t.LeaseUntil.UTC()
		leaseUntil = &lu
	}
	maxAttempts = t.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}
	createdAt = t.CreatedAt
	if createdAt.IsZero() {
		createdAt = now
	}
	updatedAt = t.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = createdAt
	}
	return maxAttempts, createdAt.UTC(), updatedAt.UTC(), leaseUntil
}

func validateClaimBatchArgs(spider, owner string, leaseTTL time.Duration) error {
	if spider == "" || owner == "" {
		return fmt.Errorf("anansi/sql: ClaimBatch requires non-empty spider and owner")
	}
	if leaseTTL <= 0 {
		return fmt.Errorf("anansi/sql: ClaimBatch requires positive leaseTTL")
	}
	return nil
}

func validateAdvanceBatchArgs(spider string, prevVersion int64) error {
	if spider == "" {
		return fmt.Errorf("anansi/sql: AdvanceBatch requires non-empty spider")
	}
	if prevVersion < 0 {
		return fmt.Errorf("anansi/sql: AdvanceBatch requires non-negative prevVersion")
	}
	return nil
}

func validateUpdateProgressArgs(spider string, version int64) error {
	if spider == "" {
		return fmt.Errorf("anansi/sql: UpdateProgress requires non-empty spider")
	}
	if version <= 0 {
		return fmt.Errorf("anansi/sql: UpdateProgress requires positive version")
	}
	return nil
}

// resolveNonKeyUpdateCols returns the deduplicated list of columns to update
// excluding any column that appears in uniqueKeys.
func resolveNonKeyUpdateCols(columns, uniqueKeys, updateCols []string) []string {
	ukSet := make(map[string]struct{}, len(uniqueKeys))
	for _, k := range uniqueKeys {
		ukSet[k] = struct{}{}
	}

	source := updateCols
	if len(source) == 0 {
		source = columns
	}

	seen := make(map[string]struct{}, len(source))
	out := make([]string, 0, len(source))
	for _, col := range source {
		if _, isKey := ukSet[col]; isKey {
			continue
		}
		if _, dup := seen[col]; dup {
			continue
		}
		seen[col] = struct{}{}
		out = append(out, col)
	}
	return out
}

// dedupeStrings preserves order while removing duplicates.
func dedupeStrings(in []string) []string {
	if len(in) <= 1 {
		return in
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}
