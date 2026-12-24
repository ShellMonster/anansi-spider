package sql

import "sync/atomic"

type mysqlCachedSQL struct {
	rows int
	sql  string
}

type mysqlSaveTemplate struct {
	prefix     string
	rowTuple   string
	suffix     string
	fixedBytes int
	lastSQL    atomic.Pointer[mysqlCachedSQL]
}

func (p *MySQLPipeline) getSaveTemplate(table string, columns, uniqueKeys, updateCols []string) (*mysqlSaveTemplate, error) {
	key := mysqlTemplateKey(p.cfg.ConflictPolicy, p.cfg.UseRowAlias, table, columns, uniqueKeys, updateCols)
	if cached, ok := p.tplCache.Load(key); ok {
		return cached.(*mysqlSaveTemplate), nil
	}

	quotedTable, err := QuoteTable(DialectMySQL, table)
	if err != nil {
		return nil, err
	}

	dedupKeys := dedupeStrings(uniqueKeys)
	nonKeyUpdates := resolveNonKeyUpdateCols(columns, dedupKeys, updateCols)
	useIgnore := p.cfg.ConflictPolicy == ConflictIgnore || (len(dedupKeys) > 0 && len(nonKeyUpdates) == 0)

	pb := getSQLBuilder(64 + len(columns)*16)
	if useIgnore {
		pb.WriteString("INSERT IGNORE INTO ")
	} else {
		pb.WriteString("INSERT INTO ")
	}
	pb.WriteString(quotedTable)
	pb.WriteString(" (")
	for i, col := range columns {
		if i > 0 {
			pb.WriteString(", ")
		}
		writeQuotedIdent(pb, DialectMySQL, col)
	}
	pb.WriteString(") VALUES ")
	prefix := pb.String()
	putSQLBuilder(pb)

	tb := getSQLBuilder(len(columns)*2 + 2)
	tb.WriteByte('(')
	for i := range columns {
		if i > 0 {
			tb.WriteByte(',')
		}
		tb.WriteByte('?')
	}
	tb.WriteByte(')')
	rowTuple := tb.String()
	putSQLBuilder(tb)

	var suffix string
	if !useIgnore {
		// Invariant 5: default to ON DUPLICATE KEY UPDATE.
		targetCols := nonKeyUpdates
		if len(targetCols) == 0 {
			targetCols = columns
		}
		sb := getSQLBuilder(48 + len(targetCols)*28)
		if p.cfg.UseRowAlias {
			sb.WriteString(" AS `_anansi_new` ON DUPLICATE KEY UPDATE ")
			for i, col := range targetCols {
				if i > 0 {
					sb.WriteString(", ")
				}
				writeQuotedIdent(sb, DialectMySQL, col)
				sb.WriteString(" = `_anansi_new`.")
				writeQuotedIdent(sb, DialectMySQL, col)
			}
		} else {
			sb.WriteString(" ON DUPLICATE KEY UPDATE ")
			for i, col := range targetCols {
				if i > 0 {
					sb.WriteString(", ")
				}
				writeQuotedIdent(sb, DialectMySQL, col)
				sb.WriteString(" = VALUES(")
				writeQuotedIdent(sb, DialectMySQL, col)
				sb.WriteByte(')')
			}
		}
		suffix = sb.String()
		putSQLBuilder(sb)
	}

	tpl := &mysqlSaveTemplate{
		prefix:     prefix,
		rowTuple:   rowTuple,
		suffix:     suffix,
		fixedBytes: len(prefix) + len(suffix),
	}
	if p.tplCacheCount.Load() < maxTemplateCacheEntries {
		if _, loaded := p.tplCache.LoadOrStore(key, tpl); !loaded {
			p.tplCacheCount.Add(1)
		}
	}
	return tpl, nil
}

func buildMySQLSaveQuery(tpl *mysqlSaveTemplate, rows int) string {
	if cached := tpl.lastSQL.Load(); cached != nil && cached.rows == rows {
		return cached.sql
	}

	totalLen := len(tpl.prefix) + len(tpl.suffix) + rows*len(tpl.rowTuple)
	if rows > 1 {
		totalLen += rows - 1
	}
	b := getSQLBuilder(totalLen)
	defer putSQLBuilder(b)

	b.WriteString(tpl.prefix)
	for r := range rows {
		if r > 0 {
			b.WriteByte(',')
		}
		b.WriteString(tpl.rowTuple)
	}
	b.WriteString(tpl.suffix)
	sqlStr := b.String()
	tpl.lastSQL.Store(&mysqlCachedSQL{rows: rows, sql: sqlStr})
	return sqlStr
}

func buildMySQLSingleUpdateQuery(quotedTable string, uniqueKeys, updateCols []string) string {
	b := getSQLBuilder(64 + len(quotedTable) + (len(uniqueKeys)+len(updateCols))*16)
	defer putSQLBuilder(b)

	b.WriteString("UPDATE ")
	b.WriteString(quotedTable)
	b.WriteString(" SET ")
	for i, uc := range updateCols {
		if i > 0 {
			b.WriteString(", ")
		}
		writeQuotedIdent(b, DialectMySQL, uc)
		b.WriteString(" = ?")
	}
	b.WriteString(" WHERE ")
	for i, uk := range uniqueKeys {
		if i > 0 {
			b.WriteString(" AND ")
		}
		writeQuotedIdent(b, DialectMySQL, uk)
		b.WriteString(" = ?")
	}
	return b.String()
}

func buildMySQLBatchUpdateQuery(
	quotedTable string,
	uniqueKeys, updateCols, boundCols []string,
	rows int,
) string {
	b := getSQLBuilder(128 + len(quotedTable) + rows*(18+len(boundCols)*2))
	defer putSQLBuilder(b)

	b.WriteString("UPDATE ")
	b.WriteString(quotedTable)
	b.WriteString(" AS `_t` JOIN (SELECT ")
	for i, col := range boundCols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString("? AS ")
		writeQuotedIdent(b, DialectMySQL, col)
	}
	for r := 1; r < rows; r++ {
		b.WriteString(" UNION ALL SELECT ")
		for i := range boundCols {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteByte('?')
		}
	}
	b.WriteString(") AS `_v` ON ")
	for i, uk := range uniqueKeys {
		if i > 0 {
			b.WriteString(" AND ")
		}
		b.WriteString("`_t`.")
		writeQuotedIdent(b, DialectMySQL, uk)
		b.WriteString(" = `_v`.")
		writeQuotedIdent(b, DialectMySQL, uk)
	}
	b.WriteString(" SET ")
	for i, uc := range updateCols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString("`_t`.")
		writeQuotedIdent(b, DialectMySQL, uc)
		b.WriteString(" = `_v`.")
		writeQuotedIdent(b, DialectMySQL, uc)
	}
	return b.String()
}

func mysqlTemplateKey(policy ConflictPolicy, useRowAlias bool, table string, cols, keys, updates []string) string {
	b := getSQLBuilder(128)
	defer putSQLBuilder(b)
	b.WriteByte(byte('0' + policy))
	if useRowAlias {
		b.WriteByte('A')
	} else {
		b.WriteByte('V')
	}
	b.WriteByte('|')
	b.WriteString(table)
	b.WriteByte('|')
	for i, c := range cols {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(c)
	}
	b.WriteByte('|')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
	}
	b.WriteByte('|')
	for i, u := range updates {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(u)
	}
	return b.String()
}
