package sql

import (
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type postgresBatchQueries struct {
	currentSQL  string
	advanceSQL  string
	progressSQL string
}

func newPostgresBatchQueries(quotedTable string) postgresBatchQueries {
	return postgresBatchQueries{
		currentSQL: fmt.Sprintf(
			`SELECT "spider", "version", "started_at", "finished_at", "total_tasks", "done_tasks", "failed_tasks" `+
				`FROM %s WHERE "spider" = $1 ORDER BY "version" DESC LIMIT 1`,
			quotedTable,
		),
		// Atomic CAS advance: inserts version = prevVersion + 1 ONLY if the
		// current MAX(version) equals prevVersion and the unique (spider, version)
		// constraint is satisfied, while sealing finished_at on prevVersion.
		advanceSQL: fmt.Sprintf(
			`WITH inserted AS (`+
				`INSERT INTO %s ("spider", "version", "started_at", "total_tasks", "done_tasks", "failed_tasks") `+
				`SELECT $1::text, ($2::bigint + 1), $3::timestamptz, 0, 0, 0 `+
				`WHERE COALESCE((SELECT MAX("version") FROM %s WHERE "spider" = $1::text), 0) = $2::bigint `+
				`ON CONFLICT ("spider", "version") DO NOTHING `+
				`RETURNING "spider", "version", "started_at", "finished_at", "total_tasks", "done_tasks", "failed_tasks"`+
				`), closed_prev AS (`+
				`UPDATE %s SET "finished_at" = COALESCE("finished_at", $3::timestamptz) `+
				`WHERE "spider" = $1::text AND "version" = $2::bigint AND EXISTS (SELECT 1 FROM inserted)`+
				`) `+
				`SELECT "spider", "version", "started_at", "finished_at", "total_tasks", "done_tasks", "failed_tasks" FROM inserted`,
			quotedTable, quotedTable, quotedTable,
		),
		progressSQL: fmt.Sprintf(
			`UPDATE %s SET "done_tasks" = "done_tasks" + $1, "failed_tasks" = "failed_tasks" + $2 `+
				`WHERE "spider" = $3 AND "version" = $4`,
			quotedTable,
		),
	}
}

type mysqlBatchQueries struct {
	currentSQL        string
	maxVersionSQL     string
	maxVersionReadSQL string
	insertBatchSQL    string
	closePrevSQL      string
	progressSQL       string
}

func newMySQLBatchQueries(quotedTable string) mysqlBatchQueries {
	return mysqlBatchQueries{
		currentSQL: fmt.Sprintf(
			"SELECT `spider`, `version`, `started_at`, `finished_at`, `total_tasks`, `done_tasks`, `failed_tasks` "+
				"FROM %s WHERE `spider` = ? ORDER BY `version` DESC LIMIT 1",
			quotedTable,
		),
		maxVersionSQL: fmt.Sprintf(
			"SELECT COALESCE(MAX(`version`), 0) FROM %s WHERE `spider` = ? FOR UPDATE",
			quotedTable,
		),
		maxVersionReadSQL: fmt.Sprintf(
			"SELECT COALESCE(MAX(`version`), 0) FROM %s WHERE `spider` = ?",
			quotedTable,
		),
		insertBatchSQL: fmt.Sprintf(
			"INSERT IGNORE INTO %s (`spider`, `version`, `started_at`, `total_tasks`, `done_tasks`, `failed_tasks`) "+
				"VALUES (?, ?, ?, 0, 0, 0)",
			quotedTable,
		),
		closePrevSQL: fmt.Sprintf(
			"UPDATE %s SET `finished_at` = COALESCE(`finished_at`, ?) WHERE `spider` = ? AND `version` = ?",
			quotedTable,
		),
		progressSQL: fmt.Sprintf(
			"UPDATE %s SET `done_tasks` = `done_tasks` + ?, `failed_tasks` = `failed_tasks` + ? "+
				"WHERE `spider` = ? AND `version` = ?",
			quotedTable,
		),
	}
}

// scanBatchRecord scans a BatchRecord row from either PostgreSQL (native
// time.Time) or MySQL (with or without parseTime=true).
func scanBatchRecord(scan func(dest ...any) error) (*anansi.BatchRecord, error) {
	var (
		rec        anansi.BatchRecord
		startedAt  mysqlTime
		finishedAt mysqlNullTime
	)
	err := scan(
		&rec.Spider,
		&rec.Version,
		&startedAt,
		&finishedAt,
		&rec.TotalTasks,
		&rec.DoneTasks,
		&rec.FailedTasks,
	)
	if err != nil {
		return nil, err
	}
	rec.StartedAt = startedAt.Time
	if finishedAt.Valid {
		rec.FinishedAt = finishedAt.Time
	}
	return &rec, nil
}
