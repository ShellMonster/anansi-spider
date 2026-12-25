package sql

import (
	"context"
	"fmt"
)

// DefaultCooldownsTable is the default SQL table storing per-host breaker
// cooldown deadlines.
const DefaultCooldownsTable = "anansi_host_cooldowns"

// PostgreSQL DDL statement for anansi_host_cooldowns.
const PostgresCooldownTableDDL = `CREATE TABLE IF NOT EXISTS "anansi_host_cooldowns" (
	"spider"         TEXT        NOT NULL,
	"host"           TEXT        NOT NULL,
	"cooldown_until" TIMESTAMPTZ NOT NULL,
	"updated_at"     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	PRIMARY KEY ("spider", "host")
)`

// MySQL 8+ DDL statement for anansi_host_cooldowns.
const MySQLCooldownTableDDL = "CREATE TABLE IF NOT EXISTS `anansi_host_cooldowns` (\n" +
	"\t`spider`         VARCHAR(128) NOT NULL,\n" +
	"\t`host`           VARCHAR(255) NOT NULL,\n" +
	"\t`cooldown_until` DATETIME(6)  NOT NULL,\n" +
	"\t`updated_at`     DATETIME(6)  NOT NULL,\n" +
	"\tPRIMARY KEY (`spider`, `host`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"

// PostgresCooldownSchemaStatements lists all DDL statements required to
// initialize the host cooldown table in PostgreSQL.
var PostgresCooldownSchemaStatements = []string{
	PostgresCooldownTableDDL,
}

// MySQLCooldownSchemaStatements lists all DDL statements required to
// initialize the host cooldown table in MySQL 8+.
var MySQLCooldownSchemaStatements = []string{
	MySQLCooldownTableDDL,
}

// EnsurePostgresCooldownSchema idempotently creates the host cooldown table in
// PostgreSQL.
func EnsurePostgresCooldownSchema(ctx context.Context, exec PGExecutor) error {
	if exec == nil {
		return fmt.Errorf("anansi/sql: nil PostgreSQL executor")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for i, stmt := range PostgresCooldownSchemaStatements {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := exec.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("anansi/sql: ensure postgres cooldown schema step %d: %w", i, err)
		}
	}
	return nil
}

// EnsureMySQLCooldownSchema idempotently creates the host cooldown table in
// MySQL 8+.
func EnsureMySQLCooldownSchema(ctx context.Context, exec SQLExecutor) error {
	if exec == nil {
		return fmt.Errorf("anansi/sql: nil MySQL executor")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for i, stmt := range MySQLCooldownSchemaStatements {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := exec.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("anansi/sql: ensure mysql cooldown schema step %d: %w", i, err)
		}
	}
	return nil
}
