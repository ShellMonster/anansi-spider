package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/jackc/pgx/v5"
)

// ErrCooldownStoreClosed is returned when an operation is attempted on a closed
// SQL CooldownStore.
var ErrCooldownStoreClosed = errors.New("anansi/sql: cooldown store is closed")

// CooldownStoreOption configures PostgresCooldownStore and MySQLCooldownStore.
type CooldownStoreOption func(*cooldownStoreConfig)

type cooldownStoreConfig struct {
	table string
	nowFn func() time.Time
}

// WithCooldownTable overrides DefaultCooldownsTable ("anansi_host_cooldowns").
// Table identifiers are validated against SQL injection via QuoteTable.
func WithCooldownTable(table string) CooldownStoreOption {
	return func(c *cooldownStoreConfig) {
		c.table = table
	}
}

// WithCooldownClock overrides the clock used for expiry checks and timestamps.
// Defaults to time.Now.
func WithCooldownClock(fn func() time.Time) CooldownStoreOption {
	return func(c *cooldownStoreConfig) {
		if fn != nil {
			c.nowFn = fn
		}
	}
}

func resolveCooldownConfig(dialect Dialect, spider string, opts ...CooldownStoreOption) (string, string, func() time.Time, error) {
	var cfg cooldownStoreConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	quotedTable, nowFn, err := resolveStoreTableAndClock(dialect, cfg.table, DefaultCooldownsTable, cfg.nowFn)
	if err != nil {
		return "", "", nil, err
	}
	return normalizeSpiderName(spider), quotedTable, nowFn, nil
}

func normalizeSpiderName(spider string) string {
	s := strings.TrimSpace(spider)
	if s == "" {
		return "default"
	}
	return s
}

func normalizeCooldownHost(host string) string {
	return anansi.CanonicalHost(host)
}

func checkClosedContext(ctx context.Context, closed *atomic.Bool, closedErr error) (context.Context, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ctx, err
	}
	if closed.Load() {
		return ctx, closedErr
	}
	return ctx, nil
}

func supportsMySQLSingleRowQuery(exec SQLExecutor) bool {
	if _, ok := exec.(SQLSingleRowQuerier); ok {
		return true
	}
	_, ok := exec.(SQLQueryExecutor)
	return ok
}

func queryMySQLSingleRow(ctx context.Context, exec SQLExecutor, query string, args ...any) (SQLRow, error) {
	switch q := exec.(type) {
	case SQLSingleRowQuerier:
		return q.QuerySingleRow(ctx, query, args...), nil
	case SQLQueryExecutor:
		return q.QueryRowContext(ctx, query, args...), nil
	default:
		return nil, fmt.Errorf("anansi/sql: mysql executor does not support single-row queries")
	}
}

// PostgresCooldownStore implements anansi.CooldownStore backed by PostgreSQL
// with monotonic GREATEST deadline updates.
type PostgresCooldownStore struct {
	exec   PGQueryExecutor
	spider string
	nowFn  func() time.Time
	closed atomic.Bool

	getSQL   string
	setSQL   string
	clearSQL string
}

var _ anansi.CooldownStore = (*PostgresCooldownStore)(nil)

// NewPostgresCooldownStore constructs a PostgreSQL-backed anansi.CooldownStore
// scoped to spider. It does not take ownership of exec.
func NewPostgresCooldownStore(exec PGQueryExecutor, spider string, opts ...CooldownStoreOption) (*PostgresCooldownStore, error) {
	if exec == nil {
		return nil, fmt.Errorf("anansi/sql: nil PostgreSQL query executor")
	}
	normSpider, quotedTable, nowFn, err := resolveCooldownConfig(DialectPostgres, spider, opts...)
	if err != nil {
		return nil, err
	}
	return &PostgresCooldownStore{
		exec:   exec,
		spider: normSpider,
		nowFn:  nowFn,
		getSQL: fmt.Sprintf(
			`SELECT "cooldown_until" FROM %s WHERE "spider" = $1 AND "host" = $2`,
			quotedTable,
		),
		setSQL: fmt.Sprintf(
			`INSERT INTO %s AS t ("spider", "host", "cooldown_until", "updated_at") `+
				`VALUES ($1, $2, $3, $4) `+
				`ON CONFLICT ("spider", "host") DO UPDATE `+
				`SET "cooldown_until" = GREATEST(t."cooldown_until", EXCLUDED."cooldown_until"), `+
				`"updated_at" = EXCLUDED."updated_at" `+
				`WHERE EXCLUDED."cooldown_until" > t."cooldown_until"`,
			quotedTable,
		),
		clearSQL: fmt.Sprintf(
			`DELETE FROM %s WHERE "spider" = $1 AND "host" = $2`,
			quotedTable,
		),
	}, nil
}

// GetCooldown returns the active cooldown deadline for host, or (zero, false, nil)
// when absent, expired, or host is empty.
func (s *PostgresCooldownStore) GetCooldown(ctx context.Context, host string) (time.Time, bool, error) {
	var err error
	if ctx, err = checkClosedContext(ctx, &s.closed, ErrCooldownStoreClosed); err != nil {
		return time.Time{}, false, err
	}
	normHost := normalizeCooldownHost(host)
	if normHost == "" {
		return time.Time{}, false, nil
	}

	var until time.Time
	if err := s.exec.QueryRow(ctx, s.getSQL, s.spider, normHost).Scan(&until); err != nil {
		if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, stdsql.ErrNoRows) {
			return time.Time{}, false, nil
		}
		return time.Time{}, false, fmt.Errorf("anansi/sql: postgres get cooldown %q: %w", normHost, err)
	}
	now := s.nowFn().UTC()
	until = until.UTC()
	if !until.After(now) {
		return time.Time{}, false, nil
	}
	return until, true, nil
}

// SetCooldown monotonically extends the cooldown deadline for host to at least
// until. Empty hosts and non-future deadlines are safe no-ops.
func (s *PostgresCooldownStore) SetCooldown(ctx context.Context, host string, until time.Time) error {
	var err error
	if ctx, err = checkClosedContext(ctx, &s.closed, ErrCooldownStoreClosed); err != nil {
		return err
	}
	normHost := normalizeCooldownHost(host)
	if normHost == "" {
		return nil
	}
	now := s.nowFn().UTC()
	until = until.UTC()
	if !until.After(now) {
		return nil
	}
	until = ceilToMicrosecond(until)
	if _, err := s.exec.Exec(ctx, s.setSQL, s.spider, normHost, until, now); err != nil {
		return fmt.Errorf("anansi/sql: postgres set cooldown %q: %w", normHost, err)
	}
	return nil
}

// ClearCooldown removes any persisted cooldown deadline for host.
func (s *PostgresCooldownStore) ClearCooldown(ctx context.Context, host string) error {
	var err error
	if ctx, err = checkClosedContext(ctx, &s.closed, ErrCooldownStoreClosed); err != nil {
		return err
	}
	normHost := normalizeCooldownHost(host)
	if normHost == "" {
		return nil
	}
	if _, err := s.exec.Exec(ctx, s.clearSQL, s.spider, normHost); err != nil {
		return fmt.Errorf("anansi/sql: postgres clear cooldown %q: %w", normHost, err)
	}
	return nil
}

// Close marks the store closed. It is idempotent and does not close the
// caller-owned PostgreSQL executor.
func (s *PostgresCooldownStore) Close() error {
	s.closed.Store(true)
	return nil
}

// MySQLCooldownStore implements anansi.CooldownStore backed by MySQL 8+ with
// monotonic GREATEST deadline updates.
type MySQLCooldownStore struct {
	exec   SQLExecutor
	spider string
	nowFn  func() time.Time
	closed atomic.Bool

	getSQL   string
	setSQL   string
	clearSQL string
}

var _ anansi.CooldownStore = (*MySQLCooldownStore)(nil)

// NewMySQLCooldownStore constructs a MySQL 8+-backed anansi.CooldownStore
// scoped to spider. It does not take ownership of exec.
func NewMySQLCooldownStore(exec SQLExecutor, spider string, opts ...CooldownStoreOption) (*MySQLCooldownStore, error) {
	if exec == nil {
		return nil, fmt.Errorf("anansi/sql: nil MySQL executor")
	}
	if !supportsMySQLSingleRowQuery(exec) {
		return nil, fmt.Errorf("anansi/sql: mysql cooldown store executor does not support queries")
	}
	normSpider, quotedTable, nowFn, err := resolveCooldownConfig(DialectMySQL, spider, opts...)
	if err != nil {
		return nil, err
	}
	return &MySQLCooldownStore{
		exec:   exec,
		spider: normSpider,
		nowFn:  nowFn,
		getSQL: fmt.Sprintf(
			"SELECT `cooldown_until` FROM %s WHERE `spider` = ? AND `host` = ?",
			quotedTable,
		),
		// Assign updated_at before cooldown_until because MySQL evaluates
		// ON DUPLICATE KEY UPDATE assignments left-to-right. Parameterized
		// CAST(? AS DATETIME(6)) avoids both MySQL 8.0.19+ AS alias and
		// deprecated VALUES() across MySQL 8.0+, MariaDB 10.6+, and TiDB.
		setSQL: fmt.Sprintf(
			"INSERT INTO %s (`spider`, `host`, `cooldown_until`, `updated_at`) "+
				"VALUES (?, ?, ?, ?) "+
				"ON DUPLICATE KEY UPDATE "+
				"`updated_at` = IF(CAST(? AS DATETIME(6)) > `cooldown_until`, CAST(? AS DATETIME(6)), `updated_at`), "+
				"`cooldown_until` = GREATEST(`cooldown_until`, CAST(? AS DATETIME(6)))",
			quotedTable,
		),
		clearSQL: fmt.Sprintf(
			"DELETE FROM %s WHERE `spider` = ? AND `host` = ?",
			quotedTable,
		),
	}, nil
}

// GetCooldown returns the active cooldown deadline for host, or (zero, false, nil)
// when absent, expired, or host is empty.
func (s *MySQLCooldownStore) GetCooldown(ctx context.Context, host string) (time.Time, bool, error) {
	var err error
	if ctx, err = checkClosedContext(ctx, &s.closed, ErrCooldownStoreClosed); err != nil {
		return time.Time{}, false, err
	}
	normHost := normalizeCooldownHost(host)
	if normHost == "" {
		return time.Time{}, false, nil
	}

	row, err := queryMySQLSingleRow(ctx, s.exec, s.getSQL, s.spider, normHost)
	if err != nil {
		return time.Time{}, false, err
	}
	var until mysqlTime
	if err := row.Scan(&until); err != nil {
		if errors.Is(err, stdsql.ErrNoRows) {
			return time.Time{}, false, nil
		}
		return time.Time{}, false, fmt.Errorf("anansi/sql: mysql get cooldown %q: %w", normHost, err)
	}
	now := s.nowFn().UTC()
	deadline := until.Time.UTC()
	if !deadline.After(now) {
		return time.Time{}, false, nil
	}
	return deadline, true, nil
}

// SetCooldown monotonically extends the cooldown deadline for host to at least
// until. Empty hosts and non-future deadlines are safe no-ops.
func (s *MySQLCooldownStore) SetCooldown(ctx context.Context, host string, until time.Time) error {
	var err error
	if ctx, err = checkClosedContext(ctx, &s.closed, ErrCooldownStoreClosed); err != nil {
		return err
	}
	normHost := normalizeCooldownHost(host)
	if normHost == "" {
		return nil
	}
	now := s.nowFn().UTC()
	until = until.UTC()
	if !until.After(now) {
		return nil
	}
	until = ceilToMicrosecond(until)
	if err := retryDefaultMySQLDeadlock(ctx, func() error {
		_, execErr := s.exec.ExecContext(ctx, s.setSQL, s.spider, normHost, until, now, until, now, until)
		return execErr
	}); err != nil {
		return fmt.Errorf("anansi/sql: mysql set cooldown %q: %w", normHost, err)
	}
	return nil
}

// ClearCooldown removes any persisted cooldown deadline for host.
func (s *MySQLCooldownStore) ClearCooldown(ctx context.Context, host string) error {
	var err error
	if ctx, err = checkClosedContext(ctx, &s.closed, ErrCooldownStoreClosed); err != nil {
		return err
	}
	normHost := normalizeCooldownHost(host)
	if normHost == "" {
		return nil
	}
	if err := retryDefaultMySQLDeadlock(ctx, func() error {
		_, execErr := s.exec.ExecContext(ctx, s.clearSQL, s.spider, normHost)
		return execErr
	}); err != nil {
		return fmt.Errorf("anansi/sql: mysql clear cooldown %q: %w", normHost, err)
	}
	return nil
}

// Close marks the store closed. It is idempotent and does not close the
// caller-owned MySQL executor.
func (s *MySQLCooldownStore) Close() error {
	s.closed.Store(true)
	return nil
}
