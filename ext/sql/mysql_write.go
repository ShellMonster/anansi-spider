package sql

import (
	"context"
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type chunkSpan struct {
	start int
	end   int
}

func (p *MySQLPipeline) planChunksRowMajor(
	normArgs []any,
	paramsPerRow int,
	rowCount int,
	fixedBytes int,
	perRowSQLBytes int,
) ([]chunkSpan, error) {
	if paramsPerRow == 0 {
		return nil, fmt.Errorf("%w: zero parameters per row", ErrMalformedBatch)
	}
	maxByParams := p.cfg.MaxParamsPerQuery / paramsPerRow
	if maxByParams < 1 {
		return nil, fmt.Errorf("%w: %d columns exceeds MySQL max bind params %d",
			ErrMalformedBatch, paramsPerRow, p.cfg.MaxParamsPerQuery)
	}
	rowLimit := min(p.cfg.MaxRowsPerChunk, maxByParams)
	maxPacket := p.cfg.MaxPacketBytes

	var spans []chunkSpan
	start := 0
	for start < rowCount {
		end := start
		estBytes := fixedBytes
		for end < rowCount && (end-start) < rowLimit {
			rowBytes := perRowSQLBytes
			base := end * paramsPerRow
			for c := range paramsPerRow {
				rowBytes += estimateMySQLArgBytes(normArgs[base+c])
			}
			if end > start && estBytes+rowBytes > maxPacket {
				break
			}
			estBytes += rowBytes
			end++
		}
		spans = append(spans, chunkSpan{start: start, end: end})
		start = end
	}
	return spans, nil
}

func (p *MySQLPipeline) writeSave(ctx context.Context, batch *anansi.ItemBatch, colIndex anansi.ColLookup) error {
	tpl, err := p.getSaveTemplate(batch.Table, batch.Columns, batch.UniqueKeys, batch.UpdateCols)
	if err != nil {
		return err
	}

	numCols := len(batch.Columns)
	normArgs := make([]any, batch.RowCount*numCols)
	for r := range batch.RowCount {
		base := r * numCols
		for c := range numCols {
			arg, err := normalizeMySQLValue(batch.Values[c][r])
			if err != nil {
				return fmt.Errorf("anansi/sql: mysql normalize col %q row %d: %w", batch.Columns[c], r, err)
			}
			normArgs[base+c] = arg
		}
	}

	if len(batch.UniqueKeys) > 0 && batch.RowCount > 1 {
		var keyColsBuf [4]int
		var keyCols []int
		if len(batch.UniqueKeys) == 1 {
			idx, _ := colIndex.Index(batch.UniqueKeys[0])
			keyColsBuf[0] = idx
			keyCols = keyColsBuf[:1]
		} else {
			uniqueKeys := dedupeStrings(batch.UniqueKeys)
			if len(uniqueKeys) <= len(keyColsBuf) {
				keyCols = keyColsBuf[:len(uniqueKeys)]
			} else {
				keyCols = make([]int, len(uniqueKeys))
			}
			for i, uk := range uniqueKeys {
				keyCols[i], _ = colIndex.Index(uk)
			}
		}
		normArgs = sortMySQLRowsByKeys(normArgs, numCols, batch.RowCount, keyCols)
	}

	spans, err := p.planChunksRowMajor(normArgs, numCols, batch.RowCount, tpl.fixedBytes, len(tpl.rowTuple)+1)
	if err != nil {
		return err
	}

	return p.execSpans(ctx, spans, func(ctx context.Context, exec SQLExecutor, sp chunkSpan) error {
		rows := sp.end - sp.start
		query := buildMySQLSaveQuery(tpl, rows)
		args := normArgs[sp.start*numCols : sp.end*numCols]
		if _, err := exec.ExecContext(ctx, query, args...); err != nil {
			return fmt.Errorf("anansi/sql: mysql save %q [%d:%d]: %w", batch.Table, sp.start, sp.end, err)
		}
		return nil
	})
}

func (p *MySQLPipeline) writeUpdate(ctx context.Context, batch *anansi.ItemBatch, colIndex anansi.ColLookup) error {
	if len(batch.UniqueKeys) == 0 {
		return ErrMissingUniqueKeys
	}
	uniqueKeys := dedupeStrings(batch.UniqueKeys)
	updateCols := resolveNonKeyUpdateCols(batch.Columns, uniqueKeys, batch.UpdateCols)
	if len(updateCols) == 0 {
		return ErrNoUpdateColumns
	}

	quotedTable, err := QuoteTable(DialectMySQL, batch.Table)
	if err != nil {
		return err
	}

	boundCols := make([]string, 0, len(uniqueKeys)+len(updateCols))
	boundCols = append(boundCols, uniqueKeys...)
	boundCols = append(boundCols, updateCols...)

	numBound := len(boundCols)
	boundIndices := make([]int, numBound)
	for i, col := range boundCols {
		boundIndices[i], _ = colIndex.Index(col)
	}

	normArgs := make([]any, batch.RowCount*numBound)
	for r := range batch.RowCount {
		base := r * numBound
		for i, col := range boundCols {
			arg, err := normalizeMySQLValue(batch.Values[boundIndices[i]][r])
			if err != nil {
				return fmt.Errorf("anansi/sql: mysql normalize col %q row %d: %w", col, r, err)
			}
			normArgs[base+i] = arg
		}
	}

	numKeys := len(uniqueKeys)
	normArgs, rowCount := dedupMySQLUpdateRows(normArgs, numBound, numKeys, batch.RowCount)
	if rowCount > 1 && numKeys > 0 {
		var keyColsBuf [4]int
		var keyCols []int
		if numKeys <= len(keyColsBuf) {
			keyCols = keyColsBuf[:numKeys]
		} else {
			keyCols = make([]int, numKeys)
		}
		for i := range numKeys {
			keyCols[i] = i
		}
		normArgs = sortMySQLRowsByKeys(normArgs, numBound, rowCount, keyCols)
	}

	// Estimate overhead for UNION ALL rows (" UNION ALL SELECT ?,?").
	perRowSQL := 18 + numBound*2
	fixedBytes := 64 + len(quotedTable) + numBound*24
	spans, err := p.planChunksRowMajor(normArgs, numBound, rowCount, fixedBytes, perRowSQL)
	if err != nil {
		return err
	}

	return p.execSpans(ctx, spans, func(ctx context.Context, exec SQLExecutor, sp chunkSpan) error {
		rows := sp.end - sp.start
		if rows == 1 {
			query := buildMySQLSingleUpdateQuery(quotedTable, uniqueKeys, updateCols)
			rowSlice := normArgs[sp.start*numBound : sp.end*numBound]
			args := make([]any, 0, numBound)
			args = append(args, rowSlice[numKeys:]...)
			args = append(args, rowSlice[:numKeys]...)
			if _, err := exec.ExecContext(ctx, query, args...); err != nil {
				return fmt.Errorf("anansi/sql: mysql update %q [%d:%d]: %w", batch.Table, sp.start, sp.end, err)
			}
			return nil
		}

		query := buildMySQLBatchUpdateQuery(quotedTable, uniqueKeys, updateCols, boundCols, rows)
		args := normArgs[sp.start*numBound : sp.end*numBound]
		if _, err := exec.ExecContext(ctx, query, args...); err != nil {
			return fmt.Errorf("anansi/sql: mysql update %q [%d:%d]: %w", batch.Table, sp.start, sp.end, err)
		}
		return nil
	})
}

func (p *MySQLPipeline) execSpans(
	ctx context.Context,
	spans []chunkSpan,
	fn func(ctx context.Context, exec SQLExecutor, sp chunkSpan) error,
) error {
	if len(spans) == 1 {
		return p.retryMySQLDeadlock(ctx, func() error {
			return fn(ctx, p.exec, spans[0])
		})
	}

	if supportsSQLTx(p.exec) {
		return p.retryMySQLDeadlock(ctx, func() error {
			tx, _, err := beginSQLTx(ctx, p.exec)
			if err != nil {
				return fmt.Errorf("anansi/sql: begin mysql tx: %w", err)
			}
			committed := false
			defer func() {
				if !committed {
					_ = tx.Rollback()
				}
			}()
			for _, sp := range spans {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := fn(ctx, tx, sp); err != nil {
					return err
				}
			}
			if err := tx.Commit(); err != nil {
				return fmt.Errorf("anansi/sql: commit mysql tx: %w", err)
			}
			committed = true
			return nil
		})
	}

	for _, sp := range spans {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := p.retryMySQLDeadlock(ctx, func() error {
			return fn(ctx, p.exec, sp)
		}); err != nil {
			return err
		}
	}
	return nil
}
