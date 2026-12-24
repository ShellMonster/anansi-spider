package sql

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/jackc/pgx/v5/pgtype"
)

type sampleProduct struct {
	ID    int64   `anansi:"id,unique"`
	Title string  `anansi:"title"`
	Price float64 `anansi:"price"`
}

func (sampleProduct) TableName() string { return "products" }

func TestPostgresPipeline_OpSaveUpsertAndIgnore(t *testing.T) {
	ctx := context.Background()
	batch, err := anansi.BuildItemBatch(anansi.OpSave, []sampleProduct{
		{ID: 101, Title: "Widget", Price: 19.99},
		{ID: 102, Title: "Gadget", Price: 49.50},
	})
	if err != nil {
		t.Fatalf("BuildItemBatch: %v", err)
	}

	// Default ConflictUpsert (Invariant 5).
	pgExec := &fakePGExec{}
	pipe, err := NewPostgresPipeline(pgExec, PostgresPipelineConfig{})
	if err != nil {
		t.Fatalf("NewPostgresPipeline: %v", err)
	}
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch Upsert: %v", err)
	}
	if len(pgExec.execs) != 1 {
		t.Fatalf("exec count = %d, want 1", len(pgExec.execs))
	}
	wantUpsert := `INSERT INTO "products" ("id", "title", "price") SELECT * FROM UNNEST($1::bigint[], $2::text[], $3::double precision[]) ON CONFLICT ("id") DO UPDATE SET "title" = EXCLUDED."title", "price" = EXCLUDED."price"`
	if pgExec.execs[0].SQL != wantUpsert {
		t.Fatalf("SQL mismatch:\ngot:  %s\nwant: %s", pgExec.execs[0].SQL, wantUpsert)
	}
	wantArgs := []any{
		[]int64{101, 102},
		[]string{"Widget", "Gadget"},
		[]float64{19.99, 49.50},
	}
	if !reflect.DeepEqual(pgExec.execs[0].Args, wantArgs) {
		t.Fatalf("args mismatch:\ngot:  %#v\nwant: %#v", pgExec.execs[0].Args, wantArgs)
	}

	// ConflictIgnore mode.
	pgIgnore := &fakePGExec{}
	ignorePipe, err := NewPostgresPipeline(pgIgnore, PostgresPipelineConfig{
		ConflictPolicy: ConflictIgnore,
	})
	if err != nil {
		t.Fatalf("NewPostgresPipeline ignore: %v", err)
	}
	if err := ignorePipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch Ignore: %v", err)
	}
	wantIgnore := `INSERT INTO "products" ("id", "title", "price") SELECT * FROM UNNEST($1::bigint[], $2::text[], $3::double precision[]) ON CONFLICT ("id") DO NOTHING`
	if pgIgnore.execs[0].SQL != wantIgnore {
		t.Fatalf("Ignore SQL mismatch:\ngot:  %s\nwant: %s", pgIgnore.execs[0].SQL, wantIgnore)
	}

	// No UniqueKeys defaults to idempotent ON CONFLICT DO NOTHING (Invariant 5).
	noKeyBatch := &anansi.ItemBatch{
		Table:    "public.events",
		Op:       anansi.OpSave,
		Columns:  []string{"id", "kind"},
		RowCount: 1,
		Values:   [][]any{{int64(1)}, {"click"}},
	}
	pgNoKey := &fakePGExec{}
	noKeyPipe, _ := NewPostgresPipeline(pgNoKey, PostgresPipelineConfig{})
	if err := noKeyPipe.WriteBatch(ctx, noKeyBatch); err != nil {
		t.Fatalf("WriteBatch noKey: %v", err)
	}
	wantNoKey := `INSERT INTO "public"."events" ("id", "kind") SELECT * FROM UNNEST($1::bigint[], $2::text[]) ON CONFLICT DO NOTHING`
	if pgNoKey.execs[0].SQL != wantNoKey {
		t.Fatalf("noKey SQL mismatch:\ngot:  %s\nwant: %s", pgNoKey.execs[0].SQL, wantNoKey)
	}
}

func TestPostgresPipeline_OpUpdate(t *testing.T) {
	ctx := context.Background()
	batch := &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpUpdate,
		Columns:    []string{"tenant_id", "sku", "title", "price", "untouched"},
		UniqueKeys: []string{"tenant_id", "sku"},
		UpdateCols: []string{"price"},
		RowCount:   2,
		Values: [][]any{
			{int64(1), int64(2)},
			{"SKU-A", "SKU-B"},
			{"Ignored1", "Ignored2"},
			{9.99, 14.50},
			{"x", "y"},
		},
	}

	pgExec := &fakePGExec{}
	pipe, err := NewPostgresPipeline(pgExec, PostgresPipelineConfig{})
	if err != nil {
		t.Fatalf("NewPostgresPipeline: %v", err)
	}
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch OpUpdate: %v", err)
	}

	wantSQL := `UPDATE "products" AS _t SET "price" = _v."price" FROM UNNEST($1::bigint[], $2::text[], $3::double precision[]) AS _v("tenant_id", "sku", "price") WHERE _t."tenant_id" = _v."tenant_id" AND _t."sku" = _v."sku"`
	if pgExec.execs[0].SQL != wantSQL {
		t.Fatalf("OpUpdate SQL mismatch:\ngot:  %s\nwant: %s", pgExec.execs[0].SQL, wantSQL)
	}
	// Only bound columns (tenant_id, sku, price) should be sent.
	wantArgs := []any{
		[]int64{1, 2},
		[]string{"SKU-A", "SKU-B"},
		[]float64{9.99, 14.50},
	}
	if !reflect.DeepEqual(pgExec.execs[0].Args, wantArgs) {
		t.Fatalf("OpUpdate args mismatch:\ngot:  %#v\nwant: %#v", pgExec.execs[0].Args, wantArgs)
	}

	// Missing unique keys rejected.
	if err := pipe.WriteBatch(ctx, &anansi.ItemBatch{
		Table: "products", Op: anansi.OpUpdate, Columns: []string{"price"}, RowCount: 1, Values: [][]any{{1.0}},
	}); !errors.Is(err, ErrMissingUniqueKeys) {
		t.Fatalf("missing unique keys err = %v, want ErrMissingUniqueKeys", err)
	}

	// All update cols are unique keys -> ErrNoUpdateColumns.
	if err := pipe.WriteBatch(ctx, &anansi.ItemBatch{
		Table: "products", Op: anansi.OpUpdate, Columns: []string{"id"}, UniqueKeys: []string{"id"}, UpdateCols: []string{"id"}, RowCount: 1, Values: [][]any{{1}},
	}); !errors.Is(err, ErrNoUpdateColumns) {
		t.Fatalf("no non-key update cols err = %v, want ErrNoUpdateColumns", err)
	}
}

func TestPostgresPipeline_PGXArrayWireEncoding(t *testing.T) {
	// Verify every encoded UNNEST column slice is accepted by pgx/v5's real
	// pgtype.Map codec in both binary and text wire formats!
	m := pgtype.NewMap()
	now := time.Date(2026, 6, 15, 12, 30, 0, 0, time.UTC)
	strVal := "hello"
	intVal := int64(42)

	cases := []struct {
		name   string
		pgType string
		oid    uint32
		vals   []any
	}{
		{"text", "text", pgtype.TextArrayOID, []any{"a", "b"}},
		{"text_null", "text", pgtype.TextArrayOID, []any{&strVal, nil, "c"}},
		{"bigint", "bigint", pgtype.Int8ArrayOID, []any{1, int32(2), int64(3)}},
		{"bigint_null", "bigint", pgtype.Int8ArrayOID, []any{&intVal, nil}},
		{"integer", "integer", pgtype.Int4ArrayOID, []any{10, 20}},
		{"integer_null", "integer", pgtype.Int4ArrayOID, []any{10, nil}},
		{"smallint", "smallint", pgtype.Int2ArrayOID, []any{1, 2}},
		{"float8", "double precision", pgtype.Float8ArrayOID, []any{1.5, float32(2.25)}},
		{"float8_null", "double precision", pgtype.Float8ArrayOID, []any{1.5, nil}},
		{"float4", "real", pgtype.Float4ArrayOID, []any{float32(1.5), float32(2.5)}},
		{"bool", "boolean", pgtype.BoolArrayOID, []any{true, false}},
		{"bool_null", "boolean", pgtype.BoolArrayOID, []any{true, nil}},
		{"timestamptz", "timestamptz", pgtype.TimestamptzArrayOID, []any{now, now.Add(time.Hour)}},
		{"timestamptz_null", "timestamptz", pgtype.TimestamptzArrayOID, []any{&now, nil}},
		{"bytea", "bytea", pgtype.ByteaArrayOID, []any{[]byte("abc"), nil, []byte{0, 1, 2}}},
		{"jsonb", "jsonb", pgtype.JSONBArrayOID, []any{map[string]any{"k": "v"}, nil, `{"x":1}`}},
		{"uuid", "uuid", pgtype.UUIDArrayOID, []any{"550e8400-e29b-41d4-a716-446655440000", nil}},
		{"numeric", "numeric", pgtype.NumericArrayOID, []any{uint64(18446744073709551615), nil}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := encodePGColumnSlice(tc.vals, tc.pgType)
			if err != nil {
				t.Fatalf("encodePGColumnSlice(%s): %v", tc.pgType, err)
			}
			for _, format := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
				buf, err := m.Encode(tc.oid, format, encoded, nil)
				if err != nil {
					t.Errorf("pgtype.Map.Encode(oid=%d, format=%d, type=%T): %v", tc.oid, format, encoded, err)
				}
				if len(buf) == 0 {
					t.Errorf("pgtype.Map.Encode(oid=%d, format=%d) returned empty buffer", tc.oid, format)
				}
			}
		})
	}
}

func TestPostgresPipeline_ChunkingTransactionsAndOverrides(t *testing.T) {
	ctx := context.Background()
	pgExec := &fakePGExec{}
	pipe, err := NewPostgresPipeline(pgExec, PostgresPipelineConfig{
		MaxRowsPerChunk: 2,
		ColumnTypes: map[string]string{
			"id":            "uuid",
			"items.payload": "jsonb",
		},
	})
	if err != nil {
		t.Fatalf("NewPostgresPipeline: %v", err)
	}

	batch := &anansi.ItemBatch{
		Table:      "items",
		Op:         anansi.OpSave,
		Columns:    []string{"id", "payload"},
		UniqueKeys: []string{"id"},
		RowCount:   5,
		Values: [][]any{
			{
				"550e8400-e29b-41d4-a716-446655440001",
				"550e8400-e29b-41d4-a716-446655440002",
				"550e8400-e29b-41d4-a716-446655440003",
				"550e8400-e29b-41d4-a716-446655440004",
				"550e8400-e29b-41d4-a716-446655440005",
			},
			{`{"a":1}`, `{"a":2}`, `{"a":3}`, `{"a":4}`, `{"a":5}`},
		},
	}

	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch chunked: %v", err)
	}
	if pgExec.txCount != 1 || pgExec.committed != 1 || pgExec.rolledBack != 0 {
		t.Fatalf("tx stats = (begin=%d commit=%d rollback=%d), want (1, 1, 0)",
			pgExec.txCount, pgExec.committed, pgExec.rolledBack)
	}
	if len(pgExec.execs) != 3 {
		t.Fatalf("chunk count = %d, want 3 (2+2+1)", len(pgExec.execs))
	}
	wantSQL := `INSERT INTO "items" ("id", "payload") SELECT * FROM UNNEST($1::uuid[], $2::jsonb[]) ON CONFLICT ("id") DO UPDATE SET "payload" = EXCLUDED."payload"`
	for i, ex := range pgExec.execs {
		if !ex.InTx {
			t.Errorf("chunk %d was not executed in tx", i)
		}
		if ex.SQL != wantSQL {
			t.Errorf("chunk %d SQL mismatch:\ngot:  %s\nwant: %s", i, ex.SQL, wantSQL)
		}
	}

	// Verify rollback on mid-batch error.
	failExec := &fakePGExec{execErr: errors.New("boom"), execErrAt: 2}
	failPipe, _ := NewPostgresPipeline(failExec, PostgresPipelineConfig{MaxRowsPerChunk: 2})
	if err := failPipe.WriteBatch(ctx, batch); err == nil {
		t.Fatalf("expected error on chunk 2")
	}
	if failExec.committed != 0 || failExec.rolledBack != 1 {
		t.Fatalf("rollback stats = (commit=%d rollback=%d), want (0, 1)", failExec.committed, failExec.rolledBack)
	}
}

func TestPostgresPipeline_SafetyCloseAndConcurrency(t *testing.T) {
	// Reject SQL injection in ColumnTypes at construction time.
	if _, err := NewPostgresPipeline(&fakePGExec{}, PostgresPipelineConfig{
		ColumnTypes: map[string]string{"id": "text; DROP TABLE users"},
	}); !errors.Is(err, ErrInvalidColumnType) {
		t.Fatalf("malicious ColumnTypes err = %v, want ErrInvalidColumnType", err)
	}

	pgExec := &fakePGExec{}
	pipe, err := NewPostgresPipeline(pgExec, PostgresPipelineConfig{CloseExecutor: true})
	if err != nil {
		t.Fatalf("NewPostgresPipeline: %v", err)
	}

	// Reject SQL injection in table and columns.
	if err := pipe.WriteBatch(context.Background(), &anansi.ItemBatch{
		Table:    `products"; DROP TABLE users;--`,
		Op:       anansi.OpSave,
		Columns:  []string{"id"},
		RowCount: 1,
		Values:   [][]any{{1}},
	}); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("malicious table err = %v, want ErrInvalidIdentifier", err)
	}

	// Concurrent WriteBatch calls under -race.
	var wg sync.WaitGroup
	batch, _ := anansi.BuildItemBatch(anansi.OpSave, []sampleProduct{
		{ID: 1, Title: "A", Price: 1.5},
	})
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
	if !pgExec.closed {
		t.Fatalf("expected underlying executor to be closed")
	}
	if err := pipe.WriteBatch(context.Background(), batch); !errors.Is(err, ErrPipelineClosed) {
		t.Fatalf("WriteBatch after Close err = %v, want ErrPipelineClosed", err)
	}
}

type bareUUID16 [16]byte
type namedByteSlice []byte

type customPGValuer struct {
	val any
	err error
}

func (c customPGValuer) Value() (driver.Value, error) {
	return c.val, c.err
}

func TestPostgresPipeline_UUIDAndDriverValuer(t *testing.T) {
	ctx := context.Background()
	u1 := uuid.MustParse("550e8400-e29b-41d4-a716-446655440001")
	u2 := uuid.MustParse("550e8400-e29b-41d4-a716-446655440002")
	bare := bareUUID16(u1)
	raw16 := [16]byte(u2)
	pgU1 := pgtype.UUID{Bytes: [16]byte(u1), Valid: true}
	pgUNil := pgtype.UUID{Valid: false}
	ts := time.Date(2026, 12, 23, 10, 20, 30, 0, time.UTC)

	batch := &anansi.ItemBatch{
		Table:      "records",
		Op:         anansi.OpSave,
		Columns:    []string{"std_id", "bare_id", "raw16_id", "pg_id", "note", "count", "seen_at", "custom_v"},
		UniqueKeys: []string{"std_id"},
		RowCount:   2,
		Values: [][]any{
			{u1, u2},
			{bare, nil},
			{raw16, nil},
			{pgU1, pgUNil},
			{stdsql.NullString{String: "hello", Valid: true}, stdsql.NullString{Valid: false}},
			{stdsql.NullInt64{Int64: 42, Valid: true}, stdsql.NullInt64{Valid: false}},
			{stdsql.NullTime{Time: ts, Valid: true}, stdsql.NullTime{Valid: false}},
			{customPGValuer{val: int64(99)}, customPGValuer{val: nil}},
		},
	}

	pgExec := &fakePGExec{}
	pipe, err := NewPostgresPipeline(pgExec, PostgresPipelineConfig{})
	if err != nil {
		t.Fatalf("NewPostgresPipeline: %v", err)
	}
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	gotSQL := pgExec.execs[0].SQL
	wantCastSubstr := `UNNEST($1::uuid[], $2::uuid[], $3::uuid[], $4::uuid[], $5::text[], $6::bigint[], $7::timestamptz[], $8::bigint[])`
	if !strings.Contains(gotSQL, wantCastSubstr) {
		t.Fatalf("SQL casts mismatch:\ngot:  %s\nwant substring: %s", gotSQL, wantCastSubstr)
	}

	args := pgExec.execs[0].Args
	// std_id
	wantStd := []pgtype.UUID{{Bytes: [16]byte(u1), Valid: true}, {Bytes: [16]byte(u2), Valid: true}}
	if !reflect.DeepEqual(args[0], wantStd) {
		t.Fatalf("std_id = %#v, want %#v", args[0], wantStd)
	}
	// bare_id (defined [16]byte without fmt.Stringer)
	wantBare := []pgtype.UUID{{Bytes: [16]byte(u1), Valid: true}, {Valid: false}}
	if !reflect.DeepEqual(args[1], wantBare) {
		t.Fatalf("bare_id = %#v, want %#v", args[1], wantBare)
	}
	// raw16_id ([16]byte)
	wantRaw16 := []pgtype.UUID{{Bytes: [16]byte(u2), Valid: true}, {Valid: false}}
	if !reflect.DeepEqual(args[2], wantRaw16) {
		t.Fatalf("raw16_id = %#v, want %#v", args[2], wantRaw16)
	}
	// pg_id
	wantPG := []pgtype.UUID{pgU1, {Valid: false}}
	if !reflect.DeepEqual(args[3], wantPG) {
		t.Fatalf("pg_id = %#v, want %#v", args[3], wantPG)
	}
	// note (sql.NullString -> []*string)
	sHello := "hello"
	if !reflect.DeepEqual(args[4], []*string{&sHello, nil}) {
		t.Fatalf("note = %#v, want [&hello, nil]", args[4])
	}
	// count (sql.NullInt64 -> []*int64)
	i42 := int64(42)
	if !reflect.DeepEqual(args[5], []*int64{&i42, nil}) {
		t.Fatalf("count = %#v, want [&42, nil]", args[5])
	}
	// seen_at (sql.NullTime -> []*time.Time)
	if !reflect.DeepEqual(args[6], []*time.Time{&ts, nil}) {
		t.Fatalf("seen_at = %#v, want [&ts, nil]", args[6])
	}
	// custom_v (driver.Valuer -> []*int64)
	i99 := int64(99)
	if !reflect.DeepEqual(args[7], []*int64{&i99, nil}) {
		t.Fatalf("custom_v = %#v, want [&99, nil]", args[7])
	}
}

func TestPostgresPipeline_AllNilTypedColumnsInferExactTypes(t *testing.T) {
	ctx := context.Background()
	m := pgtype.NewMap()

	cases := []struct {
		name     string
		vals     []any
		wantType string
		oid      uint32
	}{
		{"int64_ptr", []any{(*int64)(nil), (*int64)(nil)}, "bigint", pgtype.Int8ArrayOID},
		{"int32_ptr", []any{(*int32)(nil)}, "integer", pgtype.Int4ArrayOID},
		{"float64_ptr", []any{(*float64)(nil)}, "double precision", pgtype.Float8ArrayOID},
		{"bool_ptr", []any{(*bool)(nil)}, "boolean", pgtype.BoolArrayOID},
		{"time_ptr", []any{(*time.Time)(nil)}, "timestamptz", pgtype.TimestamptzArrayOID},
		{"uuid_ptr", []any{(*uuid.UUID)(nil)}, "uuid", pgtype.UUIDArrayOID},
		{"bare_uuid_ptr", []any{(*bareUUID16)(nil)}, "uuid", pgtype.UUIDArrayOID},
		{"pgtype_uuid_invalid", []any{pgtype.UUID{Valid: false}}, "uuid", pgtype.UUIDArrayOID},
		{"bytes_nil", []any{([]byte)(nil)}, "bytea", pgtype.ByteaArrayOID},
		{"raw_json_ptr", []any{(*json.RawMessage)(nil)}, "jsonb", pgtype.JSONBArrayOID},
		{"raw_json_nil", []any{json.RawMessage(nil)}, "jsonb", pgtype.JSONBArrayOID},
		{"sql_null_int64", []any{stdsql.NullInt64{Valid: false}}, "bigint", pgtype.Int8ArrayOID},
		{"untyped_nil", []any{nil, nil}, "text", pgtype.TextArrayOID},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotType := inferPGColumnType(tc.vals)
			if gotType != tc.wantType {
				t.Fatalf("inferPGColumnType(%s) = %q, want %q", tc.name, gotType, tc.wantType)
			}
			encoded, err := encodePGColumnSlice(tc.vals, gotType)
			if err != nil {
				t.Fatalf("encodePGColumnSlice(%s, %s): %v", tc.name, gotType, err)
			}
			for _, format := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
				if _, err := m.Encode(tc.oid, format, encoded, nil); err != nil {
					t.Errorf("pgtype.Map.Encode(oid=%d, format=%d, type=%T): %v", tc.oid, format, encoded, err)
				}
			}
		})
	}

	// End-to-end WriteBatch with all-nil typed columns produces exact UNNEST casts.
	pgExec := &fakePGExec{}
	pipe, _ := NewPostgresPipeline(pgExec, PostgresPipelineConfig{})
	batch := &anansi.ItemBatch{
		Table:      "nullable_tbl",
		Op:         anansi.OpSave,
		Columns:    []string{"id", "c_i64", "c_i32", "c_f64", "c_bool", "c_ts", "c_uid", "c_bin", "c_json", "c_untyped"},
		UniqueKeys: []string{"id"},
		RowCount:   1,
		Values: [][]any{
			{int64(1)},
			{(*int64)(nil)},
			{(*int32)(nil)},
			{(*float64)(nil)},
			{(*bool)(nil)},
			{(*time.Time)(nil)},
			{(*uuid.UUID)(nil)},
			{([]byte)(nil)},
			{(*json.RawMessage)(nil)},
			{nil},
		},
	}
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch all-nil typed: %v", err)
	}
	wantCasts := `UNNEST($1::bigint[], $2::bigint[], $3::integer[], $4::double precision[], $5::boolean[], $6::timestamptz[], $7::uuid[], $8::bytea[], $9::jsonb[], $10::text[])`
	if !strings.Contains(pgExec.execs[0].SQL, wantCasts) {
		t.Fatalf("all-nil typed casts mismatch:\ngot:  %s\nwant: %s", pgExec.execs[0].SQL, wantCasts)
	}
}

func TestPostgresPipeline_JSONBStringSliceNilRawMessageAndUppercaseColumnTypes(t *testing.T) {
	ctx := context.Background()
	m := pgtype.NewMap()

	// 1. Non-null jsonb encodes to []string (safe for QueryExecModeExec / SimpleProtocol).
	nonNullJSON, err := encodePGJSONSlice([]any{json.RawMessage(`{"a":1}`), map[string]any{"b": 2}})
	if err != nil {
		t.Fatalf("encodePGJSONSlice non-null: %v", err)
	}
	gotStrings, ok := nonNullJSON.([]string)
	if !ok {
		t.Fatalf("encodePGJSONSlice non-null returned %T, want []string", nonNullJSON)
	}
	wantStrings := []string{`{"a":1}`, `{"b":2}`}
	if !reflect.DeepEqual(gotStrings, wantStrings) {
		t.Fatalf("non-null jsonb = %#v, want %#v", gotStrings, wantStrings)
	}
	for _, oid := range []uint32{pgtype.JSONBArrayOID, pgtype.TextArrayOID} {
		for _, fmtCode := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
			if _, err := m.Encode(oid, fmtCode, gotStrings, nil); err != nil {
				t.Errorf("pgtype.Map.Encode(oid=%d, fmt=%d, []string): %v", oid, fmtCode, err)
			}
		}
	}

	// 2. json.RawMessage(nil) encodes as SQL NULL (*string == nil), NOT "null".
	nullableJSON, err := encodePGJSONSlice([]any{json.RawMessage(`{"k":"v"}`), json.RawMessage(nil)})
	if err != nil {
		t.Fatalf("encodePGJSONSlice nullable: %v", err)
	}
	gotPtrs, ok := nullableJSON.([]*string)
	if !ok {
		t.Fatalf("encodePGJSONSlice nullable returned %T, want []*string", nullableJSON)
	}
	if len(gotPtrs) != 2 || gotPtrs[0] == nil || *gotPtrs[0] != `{"k":"v"}` || gotPtrs[1] != nil {
		t.Fatalf("nullable jsonb = %#v, want [&{\"k\":\"v\"}, nil]", gotPtrs)
	}
	for _, oid := range []uint32{pgtype.JSONBArrayOID, pgtype.TextArrayOID} {
		for _, fmtCode := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
			if _, err := m.Encode(oid, fmtCode, gotPtrs, nil); err != nil {
				t.Errorf("pgtype.Map.Encode(oid=%d, fmt=%d, []*string): %v", oid, fmtCode, err)
			}
		}
	}

	// 3. Uppercase ColumnTypes ("JSONB", "BYTEA", "UUID", "TIMESTAMPTZ") normalize
	//    to lowercase and route to the proper typed encoders (including named []byte).
	pgExec := &fakePGExec{}
	pipe, err := NewPostgresPipeline(pgExec, PostgresPipelineConfig{
		ColumnTypes: map[string]string{
			"doc":  "JSONB",
			"blob": "BYTEA",
			"uid":  "UUID",
		},
	})
	if err != nil {
		t.Fatalf("NewPostgresPipeline uppercase ColumnTypes: %v", err)
	}
	u1 := uuid.MustParse("550e8400-e29b-41d4-a716-446655440099")
	u2 := uuid.MustParse("550e8400-e29b-41d4-a716-446655440100")
	batch := &anansi.ItemBatch{
		Table:      "docs",
		Op:         anansi.OpSave,
		Columns:    []string{"uid", "doc", "blob"},
		UniqueKeys: []string{"uid"},
		RowCount:   2,
		Values: [][]any{
			{u1, u2},
			{json.RawMessage(`{"ok":true}`), json.RawMessage(nil)},
			{namedByteSlice("bin-data"), namedByteSlice(nil)},
		},
	}
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch uppercase ColumnTypes: %v", err)
	}
	wantCasts := `UNNEST($1::uuid[], $2::jsonb[], $3::bytea[])`
	if !strings.Contains(pgExec.execs[0].SQL, wantCasts) {
		t.Fatalf("SQL casts = %s, want %s", pgExec.execs[0].SQL, wantCasts)
	}
	if _, ok := pgExec.execs[0].Args[0].([]pgtype.UUID); !ok {
		t.Fatalf("uid arg = %T, want []pgtype.UUID", pgExec.execs[0].Args[0])
	}
	docArg, ok := pgExec.execs[0].Args[1].([]*string)
	if !ok || len(docArg) != 2 || docArg[0] == nil || *docArg[0] != `{"ok":true}` || docArg[1] != nil {
		t.Fatalf("doc arg = %#v, want []*string{&{\"ok\":true}, nil}", pgExec.execs[0].Args[1])
	}
	blobArg, ok := pgExec.execs[0].Args[2].([][]byte)
	if !ok || len(blobArg) != 2 || string(blobArg[0]) != "bin-data" || blobArg[1] != nil {
		t.Fatalf("blob arg = %#v, want [][]byte{[]byte(\"bin-data\"), nil}", pgExec.execs[0].Args[2])
	}
}

func BenchmarkPostgresPipeline_WriteBatchUNNEST(b *testing.B) {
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

	pgExec := &noopPGExec{}
	pipe, err := NewPostgresPipeline(pgExec, PostgresPipelineConfig{})
	if err != nil {
		b.Fatalf("NewPostgresPipeline: %v", err)
	}
	ctx := context.Background()

	// Warm statement cache.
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
