package sql

import (
	"context"
	"fmt"
)

const (
	// DefaultTasksTable is the default Control Plane table for SeedTask rows.
	DefaultTasksTable = "anansi_seed_tasks"

	// DefaultBatchesTable is the default Control Plane table for BatchRecord rows.
	DefaultBatchesTable = "anansi_batches"
)

// PostgreSQL Control Plane DDL statements for anansi_seed_tasks and anansi_batches.
const (
	PostgresTasksTableDDL = `CREATE TABLE IF NOT EXISTS "anansi_seed_tasks" (
	"id"            TEXT        PRIMARY KEY,
	"spider"        TEXT        NOT NULL,
	"batch_version" BIGINT      NOT NULL DEFAULT 0,
	"state"         SMALLINT    NOT NULL DEFAULT 0,
	"payload"       BYTEA,
	"lease_owner"   TEXT        NOT NULL DEFAULT '',
	"lease_until"   TIMESTAMPTZ,
	"attempts"      INTEGER     NOT NULL DEFAULT 0,
	"max_attempts"  INTEGER     NOT NULL DEFAULT 3,
	"last_error"    TEXT        NOT NULL DEFAULT '',
	"created_at"    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	"updated_at"    TIMESTAMPTZ NOT NULL DEFAULT NOW()
)`

	PostgresTasksIndexDDL = `CREATE INDEX IF NOT EXISTS "idx_anansi_seed_tasks_spider_state_lease"
	ON "anansi_seed_tasks" ("spider", "state", "lease_until")`

	PostgresBatchesTableDDL = `CREATE TABLE IF NOT EXISTS "anansi_batches" (
	"spider"       TEXT        NOT NULL,
	"version"      BIGINT      NOT NULL,
	"started_at"   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	"finished_at"  TIMESTAMPTZ,
	"total_tasks"  BIGINT      NOT NULL DEFAULT 0,
	"done_tasks"   BIGINT      NOT NULL DEFAULT 0,
	"failed_tasks" BIGINT      NOT NULL DEFAULT 0,
	PRIMARY KEY ("spider", "version")
)`

	PostgresBatchesIndexDDL = `CREATE INDEX IF NOT EXISTS "idx_anansi_batches_spider_version"
	ON "anansi_batches" ("spider", "version" DESC)`
)

// MySQL 8+ Control Plane DDL statements for anansi_seed_tasks and anansi_batches.
const (
	MySQLTasksTableDDL = "CREATE TABLE IF NOT EXISTS `anansi_seed_tasks` (\n" +
		"\t`id`            VARCHAR(128)     NOT NULL,\n" +
		"\t`spider`        VARCHAR(128)     NOT NULL,\n" +
		"\t`batch_version` BIGINT           NOT NULL DEFAULT 0,\n" +
		"\t`state`         TINYINT UNSIGNED NOT NULL DEFAULT 0,\n" +
		"\t`payload`       LONGBLOB,\n" +
		"\t`lease_owner`   VARCHAR(128)     NOT NULL DEFAULT '',\n" +
		"\t`lease_until`   DATETIME(6)      NULL,\n" +
		"\t`attempts`      INT              NOT NULL DEFAULT 0,\n" +
		"\t`max_attempts`  INT              NOT NULL DEFAULT 3,\n" +
		"\t`last_error`    TEXT             NULL,\n" +
		"\t`created_at`    DATETIME(6)      NOT NULL,\n" +
		"\t`updated_at`    DATETIME(6)      NOT NULL,\n" +
		"\tPRIMARY KEY (`id`),\n" +
		"\tINDEX `idx_anansi_seed_tasks_spider_state_lease` (`spider`, `state`, `lease_until`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"

	MySQLBatchesTableDDL = "CREATE TABLE IF NOT EXISTS `anansi_batches` (\n" +
		"\t`spider`       VARCHAR(128) NOT NULL,\n" +
		"\t`version`      BIGINT       NOT NULL,\n" +
		"\t`started_at`   DATETIME(6)  NOT NULL,\n" +
		"\t`finished_at`  DATETIME(6)  NULL,\n" +
		"\t`total_tasks`  BIGINT       NOT NULL DEFAULT 0,\n" +
		"\t`done_tasks`   BIGINT       NOT NULL DEFAULT 0,\n" +
		"\t`failed_tasks` BIGINT       NOT NULL DEFAULT 0,\n" +
		"\tPRIMARY KEY (`spider`, `version`),\n" +
		"\tINDEX `idx_anansi_batches_spider_version` (`spider`, `version`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
)

// PostgresSchemaStatements lists all DDL statements required to initialize
// Control Plane tables and indexes in PostgreSQL.
var PostgresSchemaStatements = []string{
	PostgresTasksTableDDL,
	PostgresTasksIndexDDL,
	PostgresBatchesTableDDL,
	PostgresBatchesIndexDDL,
}

// MySQLSchemaStatements lists all DDL statements required to initialize
// Control Plane tables and indexes in MySQL 8+.
var MySQLSchemaStatements = []string{
	MySQLTasksTableDDL,
	MySQLBatchesTableDDL,
}

// EnsurePostgresSchema idempotently creates Control Plane tables and indexes
// in PostgreSQL.
func EnsurePostgresSchema(ctx context.Context, exec PGExecutor) error {
	if exec == nil {
		return fmt.Errorf("anansi/sql: nil PostgreSQL executor")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for i, stmt := range PostgresSchemaStatements {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := exec.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("anansi/sql: ensure postgres schema step %d: %w", i, err)
		}
	}
	return nil
}

// EnsureMySQLSchema idempotently creates Control Plane tables and indexes
// in MySQL 8+.
func EnsureMySQLSchema(ctx context.Context, exec SQLExecutor) error {
	if exec == nil {
		return fmt.Errorf("anansi/sql: nil MySQL executor")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for i, stmt := range MySQLSchemaStatements {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := exec.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("anansi/sql: ensure mysql schema step %d: %w", i, err)
		}
	}
	return nil
}
