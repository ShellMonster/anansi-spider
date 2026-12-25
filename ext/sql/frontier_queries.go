package sql

import "fmt"

type postgresFrontierQueries struct {
	pushSQL           string
	popSelectSQL      string
	popUpdateSQL      string
	extendSQL         string
	ackSQL            string
	loadPayloadSQL    string
	nackDeferSQL      string
	nackRetrySQL      string
	nackRetryReqSQL   string
	nackDeadLetterSQL string
	cooldownSQL       string
	statsSQL          string
}

func newPostgresFrontierQueries(reqT, bktT string) postgresFrontierQueries {
	return postgresFrontierQueries{
		pushSQL: fmt.Sprintf(
			`INSERT INTO %s ("spider", "req_id", "bucket_key", "fingerprint", "priority", "state", "ready_at", "lease_token", "lease_until", "deliveries", "failures", "payload", "created_at", "updated_at") `+
				`SELECT $1, u."req_id", u."bucket_key", u."fingerprint", u."priority", 0, $2, '', NULL, 0, 0, u."payload", $3, $3 `+
				`FROM UNNEST($4::text[], $5::text[], $6::text[], $7::bigint[], $8::bytea[]) AS u("req_id", "bucket_key", "fingerprint", "priority", "payload") `+
				`WHERE u."fingerprint" = '' OR NOT EXISTS (`+
				`SELECT 1 FROM %s AS e WHERE e."spider" = $1 AND e."fingerprint" = u."fingerprint"`+
				`) `+
				`ON CONFLICT ("spider", "req_id") DO NOTHING`,
			reqT, reqT,
		),
		popSelectSQL: fmt.Sprintf(
			`SELECT r."req_id", r."bucket_key", r."state", r."deliveries", r."failures", r."payload" `+
				`FROM %s AS r `+
				`WHERE r."spider" = $1 `+
				`AND ((r."state" = 0 AND r."ready_at" <= $2) OR (r."state" = 1 AND r."lease_until" <= $2)) `+
				`AND NOT EXISTS (`+
				`SELECT 1 FROM %s AS b `+
				`WHERE b."spider" = r."spider" AND b."bucket_key" = r."bucket_key" AND b."cooldown_until" > $2`+
				`) `+
				`ORDER BY r."priority" ASC, r."ready_at" ASC, r."seq" ASC `+
				`LIMIT $3 FOR UPDATE SKIP LOCKED`,
			reqT, bktT,
		),
		popUpdateSQL: fmt.Sprintf(
			`UPDATE %s AS r `+
				`SET "state" = 1, "lease_token" = v."lease_token", "lease_until" = $1, `+
				`"deliveries" = r."deliveries" + 1, `+
				`"failures" = CASE WHEN r."state" = 1 THEN r."failures" + 1 ELSE r."failures" END, `+
				`"updated_at" = $2 `+
				`FROM UNNEST($3::text[], $4::text[]) AS v("req_id", "lease_token") `+
				`WHERE r."spider" = $5 AND r."req_id" = v."req_id"`,
			reqT,
		),
		extendSQL: fmt.Sprintf(
			`UPDATE %s SET "lease_until" = GREATEST(COALESCE("lease_until", $1), $1), "updated_at" = $2 `+
				`WHERE "spider" = $3 AND "req_id" = $4 AND "state" = 1 AND "lease_token" = $5`,
			reqT,
		),
		ackSQL: fmt.Sprintf(
			`DELETE FROM %s WHERE "spider" = $1 AND "req_id" = $2 AND "state" = 1 AND "lease_token" = $3`,
			reqT,
		),
		loadPayloadSQL: fmt.Sprintf(
			`SELECT "payload" FROM %s WHERE "spider" = $1 AND "req_id" = $2 AND "state" = 1 AND "lease_token" = $3`,
			reqT,
		),
		nackDeferSQL: fmt.Sprintf(
			`UPDATE %s SET "state" = 0, "ready_at" = $1, "lease_token" = '', "lease_until" = NULL, "updated_at" = $2 `+
				`WHERE "spider" = $3 AND "req_id" = $4 AND "state" = 1 AND "lease_token" = $5`,
			reqT,
		),
		nackRetrySQL: fmt.Sprintf(
			`UPDATE %s SET "state" = 0, "ready_at" = $1, "failures" = "failures" + 1, "lease_token" = '', "lease_until" = NULL, "updated_at" = $2 `+
				`WHERE "spider" = $3 AND "req_id" = $4 AND "state" = 1 AND "lease_token" = $5`,
			reqT,
		),
		nackRetryReqSQL: fmt.Sprintf(
			`UPDATE %s SET "state" = 0, "ready_at" = $1, "failures" = "failures" + 1, "lease_token" = '', "lease_until" = NULL, `+
				`"bucket_key" = $2, "fingerprint" = $3, "priority" = $4, "payload" = $5, "updated_at" = $6 `+
				`WHERE "spider" = $7 AND "req_id" = $8 AND "state" = 1 AND "lease_token" = $9`,
			reqT,
		),
		nackDeadLetterSQL: fmt.Sprintf(
			`DELETE FROM %s WHERE "spider" = $1 AND "req_id" = $2 AND "state" = 1 AND "lease_token" = $3`,
			reqT,
		),
		cooldownSQL: fmt.Sprintf(
			`INSERT INTO %s AS b ("spider", "bucket_key", "cooldown_until", "updated_at") `+
				`VALUES ($1, $2, $3, $4) `+
				`ON CONFLICT ("spider", "bucket_key") DO UPDATE `+
				`SET "cooldown_until" = GREATEST(b."cooldown_until", EXCLUDED."cooldown_until"), `+
				`"updated_at" = EXCLUDED."updated_at" `+
				`WHERE EXCLUDED."cooldown_until" > b."cooldown_until"`,
			bktT,
		),
		statsSQL: fmt.Sprintf(
			`SELECT `+
				`COALESCE(SUM(CASE WHEN "state" = 0 OR ("state" = 1 AND ("lease_until" IS NULL OR "lease_until" <= $2)) THEN 1 ELSE 0 END), 0), `+
				`COALESCE(SUM(CASE WHEN "state" = 1 AND "lease_until" > $2 THEN 1 ELSE 0 END), 0), `+
				`COUNT(DISTINCT CASE WHEN "state" = 0 OR ("state" = 1 AND ("lease_until" IS NULL OR "lease_until" <= $2)) THEN "bucket_key" END) `+
				`FROM %s WHERE "spider" = $1`,
			reqT,
		),
	}
}

type mysqlFrontierQueries struct {
	pushPfx           string
	selectActiveFPPfx string
	popSelectSQL      string
	popUpdateSQL      string
	extendSQL         string
	extendCheckSQL    string
	ackSQL            string
	loadPayloadSQL    string
	nackDeferSQL      string
	nackRetrySQL      string
	nackRetryReqSQL   string
	nackDeadLetterSQL string
	cooldownSQL       string
	statsSQL          string
}

func newMySQLFrontierQueries(reqT, bktT string) mysqlFrontierQueries {
	return mysqlFrontierQueries{
		pushPfx: fmt.Sprintf(
			"INSERT IGNORE INTO %s (`spider`, `req_id`, `bucket_key`, `fingerprint`, `priority`, `state`, `ready_at`, `lease_token`, `lease_until`, `deliveries`, `failures`, `payload`, `created_at`, `updated_at`) VALUES ",
			reqT,
		),
		selectActiveFPPfx: fmt.Sprintf(
			"SELECT `fingerprint` FROM %s WHERE `spider` = ? AND `fingerprint` IN (",
			reqT,
		),
		popSelectSQL: fmt.Sprintf(
			"SELECT r.`req_id`, r.`bucket_key`, r.`state`, r.`deliveries`, r.`failures`, r.`payload` "+
				"FROM %s AS r "+
				"WHERE r.`spider` = ? "+
				"AND ((r.`state` = 0 AND r.`ready_at` <= ?) OR (r.`state` = 1 AND r.`lease_until` <= ?)) "+
				"AND NOT EXISTS ("+
				"SELECT 1 FROM %s AS b "+
				"WHERE b.`spider` = r.`spider` AND b.`bucket_key` = r.`bucket_key` AND b.`cooldown_until` > ?"+
				") "+
				"ORDER BY r.`priority` ASC, r.`ready_at` ASC, r.`seq` ASC "+
				"LIMIT ? FOR UPDATE SKIP LOCKED",
			reqT, bktT,
		),
		// Evaluate failures BEFORE setting state = 1 because MySQL evaluates
		// UPDATE SET assignments left-to-right.
		popUpdateSQL: fmt.Sprintf(
			"UPDATE %s SET `failures` = CASE WHEN `state` = 1 THEN `failures` + 1 ELSE `failures` END, "+
				"`state` = 1, `lease_token` = ?, `lease_until` = ?, "+
				"`deliveries` = `deliveries` + 1, `updated_at` = ? "+
				"WHERE `spider` = ? AND `req_id` = ?",
			reqT,
		),
		extendSQL: fmt.Sprintf(
			"UPDATE %s SET `lease_until` = GREATEST(COALESCE(`lease_until`, CAST(? AS DATETIME(6))), CAST(? AS DATETIME(6))), `updated_at` = ? "+
				"WHERE `spider` = ? AND `req_id` = ? AND `state` = 1 AND `lease_token` = ?",
			reqT,
		),
		extendCheckSQL: fmt.Sprintf(
			"SELECT 1 FROM %s WHERE `spider` = ? AND `req_id` = ? AND `state` = 1 AND `lease_token` = ?",
			reqT,
		),
		ackSQL: fmt.Sprintf(
			"DELETE FROM %s WHERE `spider` = ? AND `req_id` = ? AND `state` = 1 AND `lease_token` = ?",
			reqT,
		),
		loadPayloadSQL: fmt.Sprintf(
			"SELECT `payload` FROM %s WHERE `spider` = ? AND `req_id` = ? AND `state` = 1 AND `lease_token` = ?",
			reqT,
		),
		nackDeferSQL: fmt.Sprintf(
			"UPDATE %s SET `state` = 0, `ready_at` = ?, `lease_token` = '', `lease_until` = NULL, `updated_at` = ? "+
				"WHERE `spider` = ? AND `req_id` = ? AND `state` = 1 AND `lease_token` = ?",
			reqT,
		),
		nackRetrySQL: fmt.Sprintf(
			"UPDATE %s SET `state` = 0, `ready_at` = ?, `failures` = `failures` + 1, `lease_token` = '', `lease_until` = NULL, `updated_at` = ? "+
				"WHERE `spider` = ? AND `req_id` = ? AND `state` = 1 AND `lease_token` = ?",
			reqT,
		),
		nackRetryReqSQL: fmt.Sprintf(
			"UPDATE %s SET `state` = 0, `ready_at` = ?, `failures` = `failures` + 1, `lease_token` = '', `lease_until` = NULL, "+
				"`bucket_key` = ?, `fingerprint` = ?, `priority` = ?, `payload` = ?, `updated_at` = ? "+
				"WHERE `spider` = ? AND `req_id` = ? AND `state` = 1 AND `lease_token` = ?",
			reqT,
		),
		nackDeadLetterSQL: fmt.Sprintf(
			"DELETE FROM %s WHERE `spider` = ? AND `req_id` = ? AND `state` = 1 AND `lease_token` = ?",
			reqT,
		),
		cooldownSQL: fmt.Sprintf(
			"INSERT INTO %s (`spider`, `bucket_key`, `cooldown_until`, `updated_at`) "+
				"VALUES (?, ?, ?, ?) "+
				"ON DUPLICATE KEY UPDATE "+
				"`updated_at` = IF(CAST(? AS DATETIME(6)) > `cooldown_until`, CAST(? AS DATETIME(6)), `updated_at`), "+
				"`cooldown_until` = GREATEST(`cooldown_until`, CAST(? AS DATETIME(6)))",
			bktT,
		),
		statsSQL: fmt.Sprintf(
			"SELECT "+
				"COALESCE(SUM(CASE WHEN `state` = 0 OR (`state` = 1 AND (`lease_until` IS NULL OR `lease_until` <= ?)) THEN 1 ELSE 0 END), 0), "+
				"COALESCE(SUM(CASE WHEN `state` = 1 AND `lease_until` > ? THEN 1 ELSE 0 END), 0), "+
				"COUNT(DISTINCT CASE WHEN `state` = 0 OR (`state` = 1 AND (`lease_until` IS NULL OR `lease_until` <= ?)) THEN `bucket_key` END) "+
				"FROM %s WHERE `spider` = ?",
			reqT,
		),
	}
}
