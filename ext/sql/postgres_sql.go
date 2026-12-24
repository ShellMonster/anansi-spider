package sql

import "strconv"

func (p *PostgresPipeline) buildSaveSQL(
	table string,
	columns, uniqueKeys, updateCols, colTypes []string,
) (string, error) {
	cacheKey := pgStmtCacheKey("S", p.cfg.ConflictPolicy, table, columns, uniqueKeys, updateCols, colTypes)
	if cached, ok := p.stmtCache.Load(cacheKey); ok {
		return cached.(string), nil
	}

	quotedTable, err := QuoteTable(DialectPostgres, table)
	if err != nil {
		return "", err
	}

	b := getSQLBuilder(128 + len(columns)*32)
	defer putSQLBuilder(b)

	b.WriteString("INSERT INTO ")
	b.WriteString(quotedTable)
	b.WriteString(" (")
	for i, col := range columns {
		if i > 0 {
			b.WriteString(", ")
		}
		writeQuotedIdent(b, DialectPostgres, col)
	}
	b.WriteString(") SELECT * FROM UNNEST(")
	for i, typ := range colTypes {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('$')
		b.WriteString(strconv.Itoa(i + 1))
		b.WriteString("::")
		b.WriteString(typ)
		b.WriteString("[]")
	}
	b.WriteByte(')')

	dedupKeys := dedupeStrings(uniqueKeys)
	if len(dedupKeys) == 0 {
		// Invariant 5: idempotent default even without explicit unique keys.
		b.WriteString(" ON CONFLICT DO NOTHING")
	} else {
		b.WriteString(" ON CONFLICT (")
		for i, k := range dedupKeys {
			if i > 0 {
				b.WriteString(", ")
			}
			writeQuotedIdent(b, DialectPostgres, k)
		}
		b.WriteByte(')')

		if p.cfg.ConflictPolicy == ConflictIgnore {
			b.WriteString(" DO NOTHING")
		} else {
			nonKeyUpdates := resolveNonKeyUpdateCols(columns, dedupKeys, updateCols)
			if len(nonKeyUpdates) == 0 {
				b.WriteString(" DO NOTHING")
			} else {
				b.WriteString(" DO UPDATE SET ")
				for i, uc := range nonKeyUpdates {
					if i > 0 {
						b.WriteString(", ")
					}
					writeQuotedIdent(b, DialectPostgres, uc)
					b.WriteString(" = EXCLUDED.")
					writeQuotedIdent(b, DialectPostgres, uc)
				}
			}
		}
	}

	sqlStr := b.String()
	p.cacheStmt(cacheKey, sqlStr)
	return sqlStr, nil
}

func (p *PostgresPipeline) buildUpdateSQL(
	table string,
	uniqueKeys, updateCols, boundCols, colTypes []string,
) (string, error) {
	cacheKey := pgStmtCacheKey("U", p.cfg.ConflictPolicy, table, boundCols, uniqueKeys, updateCols, colTypes)
	if cached, ok := p.stmtCache.Load(cacheKey); ok {
		return cached.(string), nil
	}

	quotedTable, err := QuoteTable(DialectPostgres, table)
	if err != nil {
		return "", err
	}

	b := getSQLBuilder(160 + len(boundCols)*36)
	defer putSQLBuilder(b)

	b.WriteString("UPDATE ")
	b.WriteString(quotedTable)
	b.WriteString(" AS _t SET ")
	for i, uc := range updateCols {
		if i > 0 {
			b.WriteString(", ")
		}
		writeQuotedIdent(b, DialectPostgres, uc)
		b.WriteString(" = _v.")
		writeQuotedIdent(b, DialectPostgres, uc)
	}
	b.WriteString(" FROM UNNEST(")
	for i, typ := range colTypes {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('$')
		b.WriteString(strconv.Itoa(i + 1))
		b.WriteString("::")
		b.WriteString(typ)
		b.WriteString("[]")
	}
	b.WriteString(") AS _v(")
	for i, col := range boundCols {
		if i > 0 {
			b.WriteString(", ")
		}
		writeQuotedIdent(b, DialectPostgres, col)
	}
	b.WriteString(") WHERE ")
	for i, uk := range uniqueKeys {
		if i > 0 {
			b.WriteString(" AND ")
		}
		b.WriteString("_t.")
		writeQuotedIdent(b, DialectPostgres, uk)
		b.WriteString(" = _v.")
		writeQuotedIdent(b, DialectPostgres, uk)
	}

	sqlStr := b.String()
	p.cacheStmt(cacheKey, sqlStr)
	return sqlStr, nil
}

func (p *PostgresPipeline) cacheStmt(key, sqlStr string) {
	if p.stmtCacheCount.Load() >= maxTemplateCacheEntries {
		return
	}
	if _, loaded := p.stmtCache.LoadOrStore(key, sqlStr); !loaded {
		p.stmtCacheCount.Add(1)
	}
}

func pgStmtCacheKey(op string, policy ConflictPolicy, table string, cols, keys, updates, types []string) string {
	b := getSQLBuilder(128)
	defer putSQLBuilder(b)
	b.WriteString(op)
	b.WriteByte('|')
	b.WriteByte(byte('0' + policy))
	b.WriteByte('|')
	b.WriteString(table)
	b.WriteByte('|')
	for i, c := range cols {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(c)
		b.WriteByte(':')
		b.WriteString(types[i])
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
