package sql

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type noopPGExec struct{}

func (noopPGExec) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

type noopSQLExec struct{}

func (noopSQLExec) ExecContext(context.Context, string, ...any) (stdsql.Result, error) {
	return fakeSQLResult{affected: 1}, nil
}

func TestMySQLPipeline_OpSaveUpsertIgnoreAndRowAlias(t *testing.T) {
	ctx := context.Background()
	batch, err := anansi.BuildItemBatch(anansi.OpSave, []sampleProduct{
		{ID: 101, Title: "Widget", Price: 19.99},
		{ID: 102, Title: "Gadget", Price: 49.50},
	})
	if err != nil {
		t.Fatalf("BuildItemBatch: %v", err)
	}

	// Default ConflictUpsert (Invariant 5).
	myExec := &fakeSQLExec{affected: 2}
	pipe, err := NewMySQLPipeline(myExec, MySQLPipelineConfig{})
	if err != nil {
		t.Fatalf("NewMySQLPipeline: %v", err)
	}
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch Upsert: %v", err)
	}
	if len(myExec.execs) != 1 {
		t.Fatalf("exec count = %d, want 1", len(myExec.execs))
	}
	wantUpsert := "INSERT INTO `products` (`id`, `title`, `price`) VALUES (?,?,?),(?,?,?) ON DUPLICATE KEY UPDATE `title` = VALUES(`title`), `price` = VALUES(`price`)"
	if myExec.execs[0].SQL != wantUpsert {
		t.Fatalf("Upsert SQL mismatch:\ngot:  %s\nwant: %s", myExec.execs[0].SQL, wantUpsert)
	}
	wantArgs := []any{int64(101), "Widget", 19.99, int64(102), "Gadget", 49.50}
	if !reflect.DeepEqual(myExec.execs[0].Args, wantArgs) {
		t.Fatalf("Upsert args mismatch:\ngot:  %#v\nwant: %#v", myExec.execs[0].Args, wantArgs)
	}

	// ConflictIgnore mode.
	myIgnore := &fakeSQLExec{affected: 2}
	ignorePipe, _ := NewMySQLPipeline(myIgnore, MySQLPipelineConfig{ConflictPolicy: ConflictIgnore})
	if err := ignorePipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch Ignore: %v", err)
	}
	wantIgnore := "INSERT IGNORE INTO `products` (`id`, `title`, `price`) VALUES (?,?,?),(?,?,?)"
	if myIgnore.execs[0].SQL != wantIgnore {
		t.Fatalf("Ignore SQL mismatch:\ngot:  %s\nwant: %s", myIgnore.execs[0].SQL, wantIgnore)
	}

	// Row alias mode (MySQL 8.0.19+).
	myAlias := &fakeSQLExec{affected: 2}
	aliasPipe, _ := NewMySQLPipeline(myAlias, MySQLPipelineConfig{UseRowAlias: true})
	if err := aliasPipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch RowAlias: %v", err)
	}
	wantAlias := "INSERT INTO `products` (`id`, `title`, `price`) VALUES (?,?,?),(?,?,?) AS `_anansi_new` ON DUPLICATE KEY UPDATE `title` = `_anansi_new`.`title`, `price` = `_anansi_new`.`price`"
	if myAlias.execs[0].SQL != wantAlias {
		t.Fatalf("RowAlias SQL mismatch:\ngot:  %s\nwant: %s", myAlias.execs[0].SQL, wantAlias)
	}
}

func TestMySQLPipeline_AutoChunkOver65535Params(t *testing.T) {
	ctx := context.Background()
	// 10 columns x 15,000 rows = 150,000 bind parameters (> 65,535).
	const (
		cols = 10
		rows = 15000
	)
	colNames := make([]string, cols)
	values := make([][]any, cols)
	for c := range cols {
		colNames[c] = "c" + string(rune('a'+c))
		colSlice := make([]any, rows)
		for r := range rows {
			colSlice[r] = r*cols + c
		}
		values[c] = colSlice
	}
	batch := &anansi.ItemBatch{
		Table:      "wide_table",
		Op:         anansi.OpSave,
		Columns:    colNames,
		UniqueKeys: []string{"ca"},
		RowCount:   rows,
		Values:     values,
	}

	myExec := &fakeSQLExec{affected: 1}
	pipe, err := NewMySQLPipeline(myExec, MySQLPipelineConfig{
		MaxRowsPerChunk: 20000, // Deliberately higher than 65535/10 = 6553!
		MaxPacketBytes:  64 << 20,
	})
	if err != nil {
		t.Fatalf("NewMySQLPipeline: %v", err)
	}
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch >65535 params: %v", err)
	}

	// 15,000 rows / 6,553 rows per chunk = 3 chunks (6553 + 6553 + 1894).
	if len(myExec.execs) != 3 {
		t.Fatalf("chunk count = %d, want 3", len(myExec.execs))
	}
	if myExec.txCount != 1 || myExec.committed != 1 || myExec.rolledBack != 0 {
		t.Fatalf("tx stats = (begin=%d commit=%d rollback=%d), want (1, 1, 0)",
			myExec.txCount, myExec.committed, myExec.rolledBack)
	}

	totalParams := 0
	for i, ex := range myExec.execs {
		if !ex.InTx {
			t.Errorf("chunk %d not executed in tx", i)
		}
		if len(ex.Args) > MySQLMaxBindParams {
			t.Errorf("chunk %d has %d params, exceeds MySQL limit %d", i, len(ex.Args), MySQLMaxBindParams)
		}
		qMarks := strings.Count(ex.SQL, "?")
		if qMarks != len(ex.Args) {
			t.Errorf("chunk %d placeholder count %d != arg count %d", i, qMarks, len(ex.Args))
		}
		totalParams += len(ex.Args)
	}
	if totalParams != rows*cols {
		t.Fatalf("total bound params = %d, want %d", totalParams, rows*cols)
	}
}

func TestMySQLPipeline_MaxPacketBytesChunkingAndRollback(t *testing.T) {
	ctx := context.Background()
	big := strings.Repeat("x", 400)
	batch := &anansi.ItemBatch{
		Table:      "docs",
		Op:         anansi.OpSave,
		Columns:    []string{"id", "body"},
		UniqueKeys: []string{"id"},
		RowCount:   5,
		Values: [][]any{
			{1, 2, 3, 4, 5},
			{big, big, big, big, big},
		},
	}

	myExec := &fakeSQLExec{affected: 1}
	pipe, err := NewMySQLPipeline(myExec, MySQLPipelineConfig{
		MaxRowsPerChunk: 100,
		MaxPacketBytes:  1024, // Fits ~2 rows per chunk.
	})
	if err != nil {
		t.Fatalf("NewMySQLPipeline: %v", err)
	}
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch packet chunking: %v", err)
	}
	if len(myExec.execs) < 3 {
		t.Fatalf("expected >= 3 chunks for 1024-byte packet cap, got %d", len(myExec.execs))
	}

	// Verify rollback on mid-chunk error.
	failExec := &fakeSQLExec{execErr: errors.New("deadlock"), execErrAt: 2}
	failPipe, _ := NewMySQLPipeline(failExec, MySQLPipelineConfig{MaxRowsPerChunk: 2})
	if err := failPipe.WriteBatch(ctx, batch); err == nil {
		t.Fatalf("expected error on chunk 2")
	}
	if failExec.committed != 0 || failExec.rolledBack != 1 {
		t.Fatalf("rollback stats = (commit=%d rollback=%d), want (0, 1)", failExec.committed, failExec.rolledBack)
	}
}

func TestMySQLPipeline_OpUpdateSingleAndMultiRow(t *testing.T) {
	ctx := context.Background()
	myExec := &fakeSQLExec{affected: 1}
	pipe, err := NewMySQLPipeline(myExec, MySQLPipelineConfig{})
	if err != nil {
		t.Fatalf("NewMySQLPipeline: %v", err)
	}

	// Single-row OpUpdate.
	single := &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpUpdate,
		Columns:    []string{"tenant_id", "sku", "title", "price"},
		UniqueKeys: []string{"tenant_id", "sku"},
		UpdateCols: []string{"price"},
		RowCount:   1,
		Values:     [][]any{{10}, {"SKU-1"}, {"Ignored"}, {29.99}},
	}
	if err := pipe.WriteBatch(ctx, single); err != nil {
		t.Fatalf("single OpUpdate: %v", err)
	}
	wantSingle := "UPDATE `products` SET `price` = ? WHERE `tenant_id` = ? AND `sku` = ?"
	if myExec.execs[0].SQL != wantSingle {
		t.Fatalf("single OpUpdate SQL mismatch:\ngot:  %s\nwant: %s", myExec.execs[0].SQL, wantSingle)
	}
	if !reflect.DeepEqual(myExec.execs[0].Args, []any{29.99, 10, "SKU-1"}) {
		t.Fatalf("single OpUpdate args = %#v", myExec.execs[0].Args)
	}

	// Multi-row OpUpdate.
	multi := &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpUpdate,
		Columns:    []string{"tenant_id", "sku", "title", "price"},
		UniqueKeys: []string{"tenant_id", "sku"},
		UpdateCols: []string{"price"},
		RowCount:   2,
		Values: [][]any{
			{10, 20},
			{"SKU-1", "SKU-2"},
			{"Ignored1", "Ignored2"},
			{29.99, 39.99},
		},
	}
	if err := pipe.WriteBatch(ctx, multi); err != nil {
		t.Fatalf("multi OpUpdate: %v", err)
	}
	wantMulti := "UPDATE `products` AS `_t` JOIN (SELECT ? AS `tenant_id`, ? AS `sku`, ? AS `price` UNION ALL SELECT ?, ?, ?) AS `_v` ON `_t`.`tenant_id` = `_v`.`tenant_id` AND `_t`.`sku` = `_v`.`sku` SET `_t`.`price` = `_v`.`price`"
	if myExec.execs[1].SQL != wantMulti {
		t.Fatalf("multi OpUpdate SQL mismatch:\ngot:  %s\nwant: %s", myExec.execs[1].SQL, wantMulti)
	}
	wantMultiArgs := []any{10, "SKU-1", 29.99, 20, "SKU-2", 39.99}
	if !reflect.DeepEqual(myExec.execs[1].Args, wantMultiArgs) {
		t.Fatalf("multi OpUpdate args mismatch:\ngot:  %#v\nwant: %#v", myExec.execs[1].Args, wantMultiArgs)
	}

	// Missing unique keys rejected.
	if err := pipe.WriteBatch(ctx, &anansi.ItemBatch{
		Table: "products", Op: anansi.OpUpdate, Columns: []string{"price"}, RowCount: 1, Values: [][]any{{1.0}},
	}); !errors.Is(err, ErrMissingUniqueKeys) {
		t.Fatalf("missing unique keys err = %v, want ErrMissingUniqueKeys", err)
	}
}

func TestMySQLPipeline_SafetyCloseAndConcurrency(t *testing.T) {
	myExec := &fakeSQLExec{affected: 1}
	pipe, err := NewMySQLPipeline(myExec, MySQLPipelineConfig{CloseExecutor: true})
	if err != nil {
		t.Fatalf("NewMySQLPipeline: %v", err)
	}

	if err := pipe.WriteBatch(context.Background(), &anansi.ItemBatch{
		Table:    "products`; DROP TABLE users;--",
		Op:       anansi.OpSave,
		Columns:  []string{"id"},
		RowCount: 1,
		Values:   [][]any{{1}},
	}); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("malicious table err = %v, want ErrInvalidIdentifier", err)
	}

	batch, _ := anansi.BuildItemBatch(anansi.OpSave, []sampleProduct{
		{ID: 1, Title: "A", Price: 1.5},
		{ID: 2, Title: "B", Price: 2.5},
	})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 10 {
				if err := pipe.WriteBatch(context.Background(), batch); err != nil {
					t.Errorf("concurrent WriteBatch: %v", err)
				}
			}
		})
	}
	wg.Wait()

	if err := pipe.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !myExec.closed {
		t.Fatalf("expected executor closed")
	}
	if err := pipe.WriteBatch(context.Background(), batch); !errors.Is(err, ErrPipelineClosed) {
		t.Fatalf("WriteBatch after Close err = %v, want ErrPipelineClosed", err)
	}
}

type textMarshalerUUID [16]byte

func (u textMarshalerUUID) MarshalText() ([]byte, error) {
	return []byte(uuid.UUID(u).String()), nil
}

func TestMySQLPipeline_UUIDDriverValuerAndNilRawMessage(t *testing.T) {
	ctx := context.Background()
	u := uuid.MustParse("550e8400-e29b-41d4-a716-446655440042")
	wantUUIDStr := "550e8400-e29b-41d4-a716-446655440042"
	tmUUID := textMarshalerUUID(u)
	raw16 := [16]byte(u)
	pgU := pgtype.UUID{Bytes: raw16, Valid: true}
	ts := time.Date(2026, 12, 23, 18, 0, 0, 0, time.FixedZone("CST", 8*3600))

	batch := &anansi.ItemBatch{
		Table:      "events",
		Op:         anansi.OpSave,
		Columns:    []string{"id", "tm_id", "raw16_id", "pg_id", "note", "cnt", "at", "meta", "blob"},
		UniqueKeys: []string{"id"},
		RowCount:   2,
		Values: [][]any{
			{u, &u},
			{tmUUID, nil},
			{raw16, nil},
			{pgU, pgtype.UUID{Valid: false}},
			{stdsql.NullString{String: "ok", Valid: true}, stdsql.NullString{Valid: false}},
			{stdsql.NullInt64{Int64: 7, Valid: true}, stdsql.NullInt64{Valid: false}},
			{stdsql.NullTime{Time: ts, Valid: true}, stdsql.NullTime{Valid: false}},
			{json.RawMessage(`{"x":1}`), json.RawMessage(nil)},
			{namedByteSlice("raw"), namedByteSlice(nil)},
		},
	}

	myExec := &fakeSQLExec{affected: 2}
	pipe, err := NewMySQLPipeline(myExec, MySQLPipelineConfig{})
	if err != nil {
		t.Fatalf("NewMySQLPipeline: %v", err)
	}
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	wantArgs := []any{
		// Row 0
		wantUUIDStr,
		wantUUIDStr,
		wantUUIDStr,
		wantUUIDStr,
		"ok",
		int64(7),
		ts.UTC(),
		[]byte(`{"x":1}`),
		[]byte("raw"),
		// Row 1
		wantUUIDStr,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
	}
	if !reflect.DeepEqual(myExec.execs[0].Args, wantArgs) {
		t.Fatalf("MySQL normalized args mismatch:\ngot:  %#v\nwant: %#v", myExec.execs[0].Args, wantArgs)
	}
}

func TestMySQLPipeline_LargeRawMessagePacketSizing(t *testing.T) {
	ctx := context.Background()
	bigJSON := json.RawMessage(`{"data":"` + strings.Repeat("a", 500) + `"}`)
	bigNamed := namedByteSlice(strings.Repeat("b", 500))
	rawPtr := []byte(strings.Repeat("c", 500))

	if got := estimateMySQLArgBytes(bigJSON); got < 500 {
		t.Fatalf("estimateMySQLArgBytes(json.RawMessage) = %d, want >= 500", got)
	}
	if got := estimateMySQLArgBytes(&bigJSON); got < 500 {
		t.Fatalf("estimateMySQLArgBytes(*json.RawMessage) = %d, want >= 500", got)
	}
	if got := estimateMySQLArgBytes(bigNamed); got < 500 {
		t.Fatalf("estimateMySQLArgBytes(namedByteSlice) = %d, want >= 500", got)
	}
	if got := estimateMySQLArgBytes(&rawPtr); got < 500 {
		t.Fatalf("estimateMySQLArgBytes(*[]byte) = %d, want >= 500", got)
	}

	batch := &anansi.ItemBatch{
		Table:      "json_docs",
		Op:         anansi.OpSave,
		Columns:    []string{"id", "payload"},
		UniqueKeys: []string{"id"},
		RowCount:   5,
		Values: [][]any{
			{1, 2, 3, 4, 5},
			{bigJSON, bigJSON, bigJSON, bigJSON, bigJSON},
		},
	}

	myExec := &fakeSQLExec{affected: 1}
	pipe, err := NewMySQLPipeline(myExec, MySQLPipelineConfig{
		MaxRowsPerChunk: 100,
		MaxPacketBytes:  1024, // Each ~515-byte json.RawMessage forces <= 1-2 rows per chunk.
	})
	if err != nil {
		t.Fatalf("NewMySQLPipeline: %v", err)
	}
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch large json.RawMessage: %v", err)
	}
	if len(myExec.execs) < 3 {
		t.Fatalf("expected >= 3 chunks for 5x 515B json.RawMessage under 1024B packet cap, got %d", len(myExec.execs))
	}
}

func BenchmarkMySQLPipeline_WriteBatchChunked(b *testing.B) {
	const rows = 500
	items := make([]sampleProduct, rows)
	for i := range rows {
		items[i] = sampleProduct{
			ID:    int64(i + 1),
			Title: "Product Title Sample",
			Price: float64(i) * 1.25,
		}
	}
	batch, err := anansi.BuildItemBatch(anansi.OpSave, items)
	if err != nil {
		b.Fatalf("BuildItemBatch: %v", err)
	}

	pipe, err := NewMySQLPipeline(noopSQLExec{}, MySQLPipelineConfig{})
	if err != nil {
		b.Fatalf("NewMySQLPipeline: %v", err)
	}
	ctx := context.Background()

	// Warm template cache.
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := pipe.WriteBatch(ctx, batch); err != nil {
			b.Fatalf("WriteBatch: %v", err)
		}
	}
}
