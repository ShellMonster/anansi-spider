package sql

import (
	stdsql "database/sql"
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type postgresTaskQueries struct {
	claimSQL   string
	doneSQL    string
	failedSQL  string
	reclaimSQL string
	insertSQL  string
}

func newPostgresTaskQueries(quotedTable string) postgresTaskQueries {
	return postgresTaskQueries{
		claimSQL: fmt.Sprintf(
			`WITH picked AS (`+
				`SELECT "id" FROM %s WHERE "spider" = $1 AND "state" = $2 `+
				`ORDER BY "created_at" ASC, "id" ASC LIMIT $3 FOR UPDATE SKIP LOCKED`+
				`) `+
				`UPDATE %s AS t SET "state" = $4, "lease_owner" = $5, "lease_until" = $6, `+
				`"attempts" = t."attempts" + 1, "updated_at" = $7 `+
				`FROM picked WHERE t."id" = picked."id" `+
				`RETURNING t."id", t."spider", t."batch_version", t."state", t."payload", `+
				`t."lease_owner", t."lease_until", t."attempts", t."max_attempts", `+
				`t."last_error", t."created_at", t."updated_at"`,
			quotedTable, quotedTable,
		),
		doneSQL: fmt.Sprintf(
			`UPDATE %s SET "state" = $1, "lease_owner" = '', "lease_until" = NULL, "updated_at" = $2 `+
				`WHERE "id" = $3 AND "state" = $4 AND ("lease_until" IS NULL OR "lease_until" > $2)`,
			quotedTable,
		),
		failedSQL: fmt.Sprintf(
			`UPDATE %s SET "state" = $1, "lease_owner" = '', "lease_until" = NULL, "last_error" = $2, "updated_at" = $3 `+
				`WHERE "id" = $4 AND "state" = $5 AND ("lease_until" IS NULL OR "lease_until" > $3)`,
			quotedTable,
		),
		reclaimSQL: fmt.Sprintf(
			`UPDATE %s SET `+
				`"state" = CASE WHEN "max_attempts" > 0 AND "attempts" >= "max_attempts" THEN $1 ELSE $2 END, `+
				`"lease_owner" = '', `+
				`"lease_until" = NULL, `+
				`"last_error" = CASE WHEN "max_attempts" > 0 AND "attempts" >= "max_attempts" AND "last_error" = '' THEN 'lease expired after max attempts' ELSE "last_error" END, `+
				`"updated_at" = $3 `+
				`WHERE "spider" = $4 AND "state" = $5 AND "lease_until" IS NOT NULL AND "lease_until" <= $6`,
			quotedTable,
		),
		insertSQL: fmt.Sprintf(
			`INSERT INTO %s ("id", "spider", "batch_version", "state", "payload", "lease_owner", "lease_until", "attempts", "max_attempts", "last_error", "created_at", "updated_at") `+
				`SELECT * FROM UNNEST($1::text[], $2::text[], $3::bigint[], $4::smallint[], $5::bytea[], $6::text[], $7::timestamptz[], $8::integer[], $9::integer[], $10::text[], $11::timestamptz[], $12::timestamptz[]) `+
				`ON CONFLICT ("id") DO NOTHING`,
			quotedTable,
		),
	}
}

type mysqlTaskQueries struct {
	selectClaimSQL string
	updateClaimPfx string
	doneSQL        string
	failedSQL      string
	reclaimSQL     string
	insertPfx      string
}

func newMySQLTaskQueries(quotedTable string) mysqlTaskQueries {
	return mysqlTaskQueries{
		selectClaimSQL: fmt.Sprintf(
			"SELECT `id`, `spider`, `batch_version`, `state`, `payload`, `lease_owner`, `lease_until`, "+
				"`attempts`, `max_attempts`, `last_error`, `created_at`, `updated_at` "+
				"FROM %s WHERE `spider` = ? AND `state` = ? "+
				"ORDER BY `created_at` ASC, `id` ASC LIMIT ? FOR UPDATE SKIP LOCKED",
			quotedTable,
		),
		updateClaimPfx: fmt.Sprintf(
			"UPDATE %s SET `state` = ?, `lease_owner` = ?, `lease_until` = ?, "+
				"`attempts` = `attempts` + 1, `updated_at` = ? WHERE `id` IN (",
			quotedTable,
		),
		doneSQL: fmt.Sprintf(
			"UPDATE %s SET `state` = ?, `lease_owner` = '', `lease_until` = NULL, `updated_at` = ? "+
				"WHERE `id` = ? AND `state` = ? AND (`lease_until` IS NULL OR `lease_until` > ?)",
			quotedTable,
		),
		failedSQL: fmt.Sprintf(
			"UPDATE %s SET `state` = ?, `lease_owner` = '', `lease_until` = NULL, `last_error` = ?, `updated_at` = ? "+
				"WHERE `id` = ? AND `state` = ? AND (`lease_until` IS NULL OR `lease_until` > ?)",
			quotedTable,
		),
		reclaimSQL: fmt.Sprintf(
			"UPDATE %s SET "+
				"`state` = CASE WHEN `max_attempts` > 0 AND `attempts` >= `max_attempts` THEN ? ELSE ? END, "+
				"`lease_owner` = '', "+
				"`lease_until` = NULL, "+
				"`last_error` = CASE WHEN `max_attempts` > 0 AND `attempts` >= `max_attempts` AND COALESCE(`last_error`, '') = '' THEN 'lease expired after max attempts' ELSE `last_error` END, "+
				"`updated_at` = ? "+
				"WHERE `spider` = ? AND `state` = ? AND `lease_until` IS NOT NULL AND `lease_until` <= ?",
			quotedTable,
		),
		insertPfx: fmt.Sprintf(
			"INSERT IGNORE INTO %s (`id`, `spider`, `batch_version`, `state`, `payload`, `lease_owner`, `lease_until`, `attempts`, `max_attempts`, `last_error`, `created_at`, `updated_at`) VALUES ",
			quotedTable,
		),
	}
}

// scanSeedTask scans a SeedTask row from either PostgreSQL (native time.Time)
// or MySQL (with or without parseTime=true).
func scanSeedTask(scan func(dest ...any) error) (anansi.SeedTask, error) {
	var (
		t          anansi.SeedTask
		stateVal   int16
		leaseOwner stdsql.NullString
		leaseUntil mysqlNullTime
		lastError  stdsql.NullString
		createdAt  mysqlTime
		updatedAt  mysqlTime
	)
	err := scan(
		&t.ID,
		&t.Spider,
		&t.BatchVersion,
		&stateVal,
		&t.Payload,
		&leaseOwner,
		&leaseUntil,
		&t.Attempts,
		&t.MaxAttempts,
		&lastError,
		&createdAt,
		&updatedAt,
	)
	if err != nil {
		return anansi.SeedTask{}, err
	}
	t.State = anansi.TaskState(stateVal)
	if leaseOwner.Valid {
		t.LeaseOwner = leaseOwner.String
	}
	if leaseUntil.Valid {
		t.LeaseUntil = leaseUntil.Time
	}
	if lastError.Valid {
		t.LastError = lastError.String
	}
	t.CreatedAt = createdAt.Time
	t.UpdatedAt = updatedAt.Time
	return t, nil
}
