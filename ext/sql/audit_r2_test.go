package sql

import (
	"context"
	stdsql "database/sql"
	"encoding/json/jsontext"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/jackc/pgx/v5/pgtype"
)

// M5: Strictly-monotonic zero-alloc dedupComparableSlice fast path, lazy keep
// allocation, <=16-col linear lookup in validateBatch, and cached steady-state
// SQL string on mysqlSaveTemplate.
func TestSQLPipelines_M5_DedupValidateAndMySQLTemplateCache(t *testing.T) {
	t.Run("dedupComparableSlice strictly increasing and decreasing are zero-alloc", func(t *testing.T) {
		inc := make([]int64, 500)
		dec := make([]int64, 500)
		for i := range 500 {
			inc[i] = int64(i + 1)
			dec[i] = int64(500 - i)
		}

		allocsInc := testing.AllocsPerRun(50, func() {
			keep, changed := dedupComparableSlice(inc, ConflictUpsert)
			if changed || keep != nil {
				t.Fatalf("inc: keep=%v changed=%v, want nil/false", keep, changed)
			}
		})
		if allocsInc != 0 {
			t.Fatalf("strictly increasing allocs = %.1f, want 0", allocsInc)
		}

		allocsDec := testing.AllocsPerRun(50, func() {
			keep, changed := dedupComparableSlice(dec, ConflictUpsert)
			if changed || keep != nil {
				t.Fatalf("dec: keep=%v changed=%v, want nil/false", keep, changed)
			}
		})
		if allocsDec != 0 {
			t.Fatalf("strictly decreasing allocs = %.1f, want 0", allocsDec)
		}
	})

	t.Run("dedupComparableSlice edge cases: non-monotonic unique, leading/middle duplicates", func(t *testing.T) {
		if keep, changed := dedupComparableSlice([]int64{10, 30, 20, 40}, ConflictUpsert); changed || keep != nil {
			t.Fatalf("non-monotonic unique: keep=%v changed=%v, want nil/false", keep, changed)
		}

		keepUp, changedUp := dedupComparableSlice([]int64{1, 1, 2, 3, 2}, ConflictUpsert)
		if !changedUp || !reflect.DeepEqual(keepUp, []int{1, 4, 3}) {
			t.Fatalf("upsert dup: keep=%v changed=%v, want [1 4 3]/true", keepUp, changedUp)
		}

		keepIg, changedIg := dedupComparableSlice([]int64{1, 1, 2, 3, 2}, ConflictIgnore)
		if !changedIg || !reflect.DeepEqual(keepIg, []int{0, 2, 3}) {
			t.Fatalf("ignore dup: keep=%v changed=%v, want [0 2 3]/true", keepIg, changedIg)
		}

		// Strictly increasing strings also zero-alloc.
		keepStr, changedStr := dedupComparableSlice([]string{"a", "b", "c"}, ConflictUpsert)
		if changedStr || keepStr != nil {
			t.Fatalf("strictly increasing strings: keep=%v changed=%v", keepStr, changedStr)
		}
	})

	t.Run("validateBatch small <=16 and wide >16 schemas", func(t *testing.T) {
		small := &anansi.ItemBatch{
			Table:      "items",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "title", "price"},
			UniqueKeys: []string{"id"},
			UpdateCols: []string{"price"},
			RowCount:   1,
			Values:     [][]any{{int64(1)}, {"x"}, {1.5}},
		}
		allocs := testing.AllocsPerRun(50, func() {
			lu, err := validateBatch(small)
			if err != nil {
				t.Fatalf("validateBatch small: %v", err)
			}
			if idx, ok := lu.Index("price"); !ok || idx != 2 {
				t.Fatalf("Index(price) = (%d, %v), want (2, true)", idx, ok)
			}
		})
		if allocs != 0 {
			t.Fatalf("validateBatch <=16 cols allocs = %.1f, want 0", allocs)
		}

		// Wide schema (>16 cols) still validates duplicates and lookup accurately.
		const nCols = 20
		cols := make([]string, nCols)
		vals := make([][]any, nCols)
		for i := range nCols {
			cols[i] = fmt.Sprintf("c_%02d", i)
			vals[i] = []any{i}
		}
		wide := &anansi.ItemBatch{
			Table:      "wide_tbl",
			Op:         anansi.OpSave,
			Columns:    cols,
			UniqueKeys: []string{"c_00"},
			UpdateCols: []string{"c_19"},
			RowCount:   1,
			Values:     vals,
		}
		lu, err := validateBatch(wide)
		if err != nil {
			t.Fatalf("validateBatch wide: %v", err)
		}
		if idx, ok := lu.Index("c_19"); !ok || idx != 19 {
			t.Fatalf("wide Index(c_19) = (%d, %v), want (19, true)", idx, ok)
		}

		// Duplicate in >16 cols rejected.
		cols[19] = "c_00"
		if _, err := validateBatch(wide); err == nil {
			t.Fatal("expected duplicate column error in wide schema")
		}
	})

	t.Run("mysqlSaveTemplate caches steady-state SQL under concurrent access", func(t *testing.T) {
		pipe, err := NewMySQLPipeline(noopSQLExec{}, MySQLPipelineConfig{})
		if err != nil {
			t.Fatalf("NewMySQLPipeline: %v", err)
		}
		tpl, err := pipe.getSaveTemplate("products", []string{"id", "title"}, []string{"id"}, nil)
		if err != nil {
			t.Fatalf("getSaveTemplate: %v", err)
		}

		first := buildMySQLSaveQuery(tpl, 50)
		allocs := testing.AllocsPerRun(50, func() {
			got := buildMySQLSaveQuery(tpl, 50)
			if got != first {
				t.Fatalf("cached SQL mismatch")
			}
		})
		if allocs != 0 {
			t.Fatalf("cached buildMySQLSaveQuery allocs = %.1f, want 0", allocs)
		}

		// Concurrent varying row sizes stay race-free and exact.
		var wg sync.WaitGroup
		for _, rows := range []int{1, 10, 50, 100} {
			wg.Go(func() {
				for range 50 {
					q := buildMySQLSaveQuery(tpl, rows)
					if gotTuples := strings.Count(q, "(?,?)"); gotTuples != rows {
						t.Errorf("rows=%d tuple count=%d", rows, gotTuples)
					}
				}
			})
		}
		wg.Wait()
	})
}

// S-01: Generic sql.Null[T] with Valid==true must accurately infer and encode
// uuid.UUID, uint64 > MaxInt64, jsontext.Value, and JSON structs/slices/maps
// in both PostgresPipeline and MySQLPipeline.
func TestSQLPipelines_S01_GenericSQLNullValidTypes(t *testing.T) {
	ctx := context.Background()
	u := uuid.MustParse("550e8400-e29b-41d4-a716-446655440099")
	highU64 := uint64(1<<63) + 42
	rawJSON := jsontext.Value(`{"k":"v"}`)

	type payloadStruct struct {
		Name string `json:"name"`
	}

	nullUUIDPtr := &stdsql.Null[uuid.UUID]{V: u, Valid: true}

	batch := &anansi.ItemBatch{
		Table: "generic_nulls",
		Op:    anansi.OpSave,
		Columns: []string{
			"id", "uid", "uid_ptr", "big_u64", "raw_json", "obj_struct", "arr_slice", "obj_map",
		},
		UniqueKeys: []string{"id"},
		RowCount:   2,
		Values: [][]any{
			{int64(1), int64(2)},
			{stdsql.Null[uuid.UUID]{V: u, Valid: true}, stdsql.Null[uuid.UUID]{Valid: false}},
			{nullUUIDPtr, (*stdsql.Null[uuid.UUID])(nil)},
			{stdsql.Null[uint64]{V: highU64, Valid: true}, stdsql.Null[uint64]{Valid: false}},
			{stdsql.Null[jsontext.Value]{V: rawJSON, Valid: true}, stdsql.Null[jsontext.Value]{Valid: false}},
			{stdsql.Null[payloadStruct]{V: payloadStruct{Name: "alpha"}, Valid: true}, stdsql.Null[payloadStruct]{Valid: false}},
			{stdsql.Null[[]string]{V: []string{"a", "b"}, Valid: true}, stdsql.Null[[]string]{Valid: false}},
			{stdsql.Null[map[string]any]{V: map[string]any{"x": 1}, Valid: true}, stdsql.Null[map[string]any]{Valid: false}},
		},
	}

	t.Run("PostgresPipeline infers exact types and pgx wire-encodes", func(t *testing.T) {
		pgExec := &fakePGExec{}
		pipe, err := NewPostgresPipeline(pgExec, PostgresPipelineConfig{})
		if err != nil {
			t.Fatalf("NewPostgresPipeline: %v", err)
		}
		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("Postgres WriteBatch: %v", err)
		}

		sqlStr := pgExec.execs[0].SQL
		for _, wantCast := range []string{
			"$1::bigint[]",
			"$2::uuid[]",
			"$3::uuid[]",
			"$4::numeric[]",
			"$5::jsonb[]",
			"$6::jsonb[]",
			"$7::jsonb[]",
			"$8::jsonb[]",
		} {
			if !strings.Contains(sqlStr, wantCast) {
				t.Errorf("SQL missing %s: %s", wantCast, sqlStr)
			}
		}

		args := pgExec.execs[0].Args
		m := pgtype.NewMap()
		oids := []uint32{
			pgtype.Int8ArrayOID,
			pgtype.UUIDArrayOID,
			pgtype.UUIDArrayOID,
			pgtype.NumericArrayOID,
			pgtype.JSONBArrayOID,
			pgtype.JSONBArrayOID,
			pgtype.JSONBArrayOID,
			pgtype.JSONBArrayOID,
		}
		for i, oid := range oids {
			for _, fmtCode := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
				if _, err := m.Encode(oid, fmtCode, args[i], nil); err != nil {
					t.Errorf("col %d pgtype.Map.Encode(oid=%d, fmt=%d, %T): %v", i, oid, fmtCode, args[i], err)
				}
			}
		}

		uuids := args[1].([]pgtype.UUID)
		if !uuids[0].Valid || uuids[0].Bytes != [16]byte(u) || uuids[1].Valid {
			t.Fatalf("uid arg = %#v", uuids)
		}
		nums := args[3].([]pgtype.Numeric)
		numVal, err := nums[0].Value()
		if err != nil || !nums[0].Valid || numVal != fmt.Sprint(highU64) || nums[1].Valid {
			t.Fatalf("big_u64 arg = %#v (val=%v err=%v)", nums, numVal, err)
		}
		rawJ := args[4].([]*string)
		if rawJ[0] == nil || *rawJ[0] != `{"k":"v"}` || rawJ[1] != nil {
			t.Fatalf("raw_json arg = %#v", rawJ)
		}
	})

	t.Run("MySQLPipeline normalizes generic sql.Null[T] cleanly", func(t *testing.T) {
		myExec := &fakeSQLExec{affected: 2}
		pipe, err := NewMySQLPipeline(myExec, MySQLPipelineConfig{})
		if err != nil {
			t.Fatalf("NewMySQLPipeline: %v", err)
		}
		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("MySQL WriteBatch: %v", err)
		}

		got := myExec.execs[0].Args
		want := []any{
			int64(1), u.String(), u.String(), highU64,
			[]byte(`{"k":"v"}`), []byte(`{"name":"alpha"}`), []byte(`["a","b"]`), []byte(`{"x":1}`),
			int64(2), nil, nil, nil, nil, nil, nil, nil,
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("MySQL args mismatch:\ngot:  %#v\nwant: %#v", got, want)
		}
		if got[3].(uint64) <= math.MaxInt64 {
			t.Fatalf("high bit lost on uint64: %v", got[3])
		}
	})
}

// S-02: OpUpdate (writeUpdate) deduplicates intra-chunk UniqueKeys using
// last-write-wins semantics in both PostgresPipeline and MySQLPipeline, while
// preserving SQL NULL != NULL rows.
func TestSQLPipelines_S02_OpUpdateIntraChunkDeduplication(t *testing.T) {
	ctx := context.Background()

	t.Run("PostgresPipeline OpUpdate single & composite UniqueKeys last-write-wins", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpUpdate,
			Columns:    []string{"sku", "price", "note"},
			UniqueKeys: []string{"sku"},
			UpdateCols: []string{"price", "note"},
			RowCount:   4,
			Values: [][]any{
				{"A", "B", "A", "B"},
				{10.0, 20.0, 15.0, 25.0},
				{"a1", "b1", "a2-last", "b2-last"},
			},
		}
		pgExec := &fakePGExec{}
		pipe, _ := NewPostgresPipeline(pgExec, PostgresPipelineConfig{})
		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("Postgres OpUpdate: %v", err)
		}
		wantArgs := []any{
			[]string{"A", "B"},
			[]float64{15.0, 25.0},
			[]string{"a2-last", "b2-last"},
		}
		if !reflect.DeepEqual(pgExec.execs[0].Args, wantArgs) {
			t.Fatalf("Postgres OpUpdate args = %#v, want %#v", pgExec.execs[0].Args, wantArgs)
		}

		// NULL unique keys are preserved.
		nullBatch := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpUpdate,
			Columns:    []string{"sku", "price"},
			UniqueKeys: []string{"sku"},
			UpdateCols: []string{"price"},
			RowCount:   3,
			Values: [][]any{
				{nil, "A", nil},
				{1.0, 2.0, 3.0},
			},
		}
		pgNull := &fakePGExec{}
		pipeNull, _ := NewPostgresPipeline(pgNull, PostgresPipelineConfig{})
		if err := pipeNull.WriteBatch(ctx, nullBatch); err != nil {
			t.Fatalf("Postgres OpUpdate null keys: %v", err)
		}
		gotPrices := pgNull.execs[0].Args[1].([]float64)
		if !reflect.DeepEqual(gotPrices, []float64{1.0, 2.0, 3.0}) {
			t.Fatalf("null-key prices = %#v, want [1 2 3]", gotPrices)
		}
	})

	t.Run("MySQLPipeline OpUpdate deduplicates to last-write-wins (multi-row & collapsed single-row)", func(t *testing.T) {
		// Collapses 2 duplicate rows -> 1 single-row UPDATE with last value.
		batchCollapse := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpUpdate,
			Columns:    []string{"sku", "price"},
			UniqueKeys: []string{"sku"},
			UpdateCols: []string{"price"},
			RowCount:   2,
			Values: [][]any{
				{"A", "A"},
				{10.0, 20.0},
			},
		}
		mySingle := &fakeSQLExec{affected: 1}
		pipeSingle, _ := NewMySQLPipeline(mySingle, MySQLPipelineConfig{})
		if err := pipeSingle.WriteBatch(ctx, batchCollapse); err != nil {
			t.Fatalf("MySQL OpUpdate collapse: %v", err)
		}
		if !strings.HasPrefix(mySingle.execs[0].SQL, "UPDATE `products` SET `price` = ? WHERE `sku` = ?") {
			t.Fatalf("collapsed SQL = %s", mySingle.execs[0].SQL)
		}
		if !reflect.DeepEqual(mySingle.execs[0].Args, []any{20.0, "A"}) {
			t.Fatalf("collapsed args = %#v, want [20 A]", mySingle.execs[0].Args)
		}

		// Multi-row batch with composite key + mixed int/int64 widths + NULL key preserved.
		batchMulti := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpUpdate,
			Columns:    []string{"tenant_id", "sku", "price"},
			UniqueKeys: []string{"tenant_id", "sku"},
			UpdateCols: []string{"price"},
			RowCount:   5,
			Values: [][]any{
				{int(1), int64(2), int64(1), nil, nil},
				{"A", "B", "A", "N", "N"},
				{10.0, 20.0, 30.0, 40.0, 50.0},
			},
		}
		myMulti := &fakeSQLExec{affected: 4}
		pipeMulti, _ := NewMySQLPipeline(myMulti, MySQLPipelineConfig{})
		if err := pipeMulti.WriteBatch(ctx, batchMulti); err != nil {
			t.Fatalf("MySQL OpUpdate multi: %v", err)
		}
		wantArgs := []any{
			int64(1), "A", 30.0,
			int64(2), "B", 20.0,
			nil, "N", 40.0,
			nil, "N", 50.0,
		}
		if !reflect.DeepEqual(myMulti.execs[0].Args, wantArgs) {
			t.Fatalf("MySQL multi OpUpdate args = %#v, want %#v", myMulti.execs[0].Args, wantArgs)
		}
	})
}

// S-03: PostgresPipeline all-NULL pgtype.* inference, ColumnTypes "date" ISO
// date string support, and single/composite jsonb UniqueKey canonicalization.
func TestPostgresPipeline_S03_PGTypeInferenceDateStringsAndJSONBDedup(t *testing.T) {
	ctx := context.Background()
	m := pgtype.NewMap()

	t.Run("all-NULL and valid pgtype.* columns infer exact PostgreSQL types", func(t *testing.T) {
		now := time.Date(2026, 12, 24, 1, 20, 31, 0, time.UTC)
		cases := []struct {
			name     string
			vals     []any
			wantType string
			oid      uint32
		}{
			{"Date_null", []any{pgtype.Date{Valid: false}}, "date", pgtype.DateArrayOID},
			{"Date_valid", []any{pgtype.Date{Time: now, Valid: true}}, "date", pgtype.DateArrayOID},
			{"Timestamptz_null", []any{pgtype.Timestamptz{Valid: false}}, "timestamptz", pgtype.TimestamptzArrayOID},
			{"Timestamptz_valid", []any{pgtype.Timestamptz{Time: now, Valid: true}}, "timestamptz", pgtype.TimestamptzArrayOID},
			{"Timestamp_null", []any{pgtype.Timestamp{Valid: false}}, "timestamp", pgtype.TimestampArrayOID},
			{"Timestamp_valid", []any{pgtype.Timestamp{Time: now, Valid: true}}, "timestamp", pgtype.TimestampArrayOID},
			{"Int8_null", []any{pgtype.Int8{Valid: false}}, "bigint", pgtype.Int8ArrayOID},
			{"Int8_valid", []any{pgtype.Int8{Int64: 99, Valid: true}}, "bigint", pgtype.Int8ArrayOID},
			{"Int4_null", []any{pgtype.Int4{Valid: false}}, "integer", pgtype.Int4ArrayOID},
			{"Int4_valid", []any{pgtype.Int4{Int32: 42, Valid: true}}, "integer", pgtype.Int4ArrayOID},
			{"Int2_null", []any{pgtype.Int2{Valid: false}}, "smallint", pgtype.Int2ArrayOID},
			{"Int2_valid", []any{pgtype.Int2{Int16: 7, Valid: true}}, "smallint", pgtype.Int2ArrayOID},
			{"Float8_null", []any{pgtype.Float8{Valid: false}}, "double precision", pgtype.Float8ArrayOID},
			{"Float8_valid", []any{pgtype.Float8{Float64: 3.14, Valid: true}}, "double precision", pgtype.Float8ArrayOID},
			{"Float4_null", []any{pgtype.Float4{Valid: false}}, "real", pgtype.Float4ArrayOID},
			{"Float4_valid", []any{pgtype.Float4{Float32: 1.5, Valid: true}}, "real", pgtype.Float4ArrayOID},
			{"Bool_null", []any{pgtype.Bool{Valid: false}}, "boolean", pgtype.BoolArrayOID},
			{"Bool_valid", []any{pgtype.Bool{Bool: true, Valid: true}}, "boolean", pgtype.BoolArrayOID},
			{"Text_null", []any{pgtype.Text{Valid: false}}, "text", pgtype.TextArrayOID},
			{"Text_valid", []any{pgtype.Text{String: "ok", Valid: true}}, "text", pgtype.TextArrayOID},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				gotType := inferPGColumnType(tc.vals)
				if gotType != tc.wantType {
					t.Fatalf("inferPGColumnType = %q, want %q", gotType, tc.wantType)
				}
				enc, err := encodePGColumnSlice(tc.vals, gotType)
				if err != nil {
					t.Fatalf("encodePGColumnSlice: %v", err)
				}
				for _, fmtCode := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
					if _, err := m.Encode(tc.oid, fmtCode, enc, nil); err != nil {
						t.Errorf("pgtype.Map.Encode(fmt=%d, %T): %v", fmtCode, enc, err)
					}
				}
			})
		}
	})

	t.Run("ColumnTypes date supports ISO date strings, pgtype.Date, and rejects invalid dates", func(t *testing.T) {
		pgExec := &fakePGExec{}
		pipe, err := NewPostgresPipeline(pgExec, PostgresPipelineConfig{
			ColumnTypes: map[string]string{"d": "date"},
		})
		if err != nil {
			t.Fatalf("NewPostgresPipeline: %v", err)
		}

		batch := &anansi.ItemBatch{
			Table:      "calendar",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "d"},
			UniqueKeys: []string{"id"},
			RowCount:   3,
			Values: [][]any{
				{int64(1), int64(2), int64(3)},
				{"2026-12-24", nil, pgtype.Date{Time: time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC), Valid: true}},
			},
		}
		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch date strings: %v", err)
		}
		if !strings.Contains(pgExec.execs[0].SQL, "$2::date[]") {
			t.Fatalf("SQL missing $2::date[]: %s", pgExec.execs[0].SQL)
		}
		dates := pgExec.execs[0].Args[1].([]*time.Time)
		if dates[0] == nil || dates[0].Format(time.DateOnly) != "2026-12-24" || dates[1] != nil || dates[2] == nil || dates[2].Format(time.DateOnly) != "2026-12-25" {
			t.Fatalf("encoded dates = %#v", dates)
		}
		for _, fmtCode := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
			if _, err := m.Encode(pgtype.DateArrayOID, fmtCode, dates, nil); err != nil {
				t.Errorf("pgtype.Map.Encode DateArrayOID (fmt=%d): %v", fmtCode, err)
			}
		}

		badBatch := &anansi.ItemBatch{
			Table:      "calendar",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "d"},
			UniqueKeys: []string{"id"},
			RowCount:   1,
			Values:     [][]any{{int64(1)}, {"not-a-date"}},
		}
		if err := pipe.WriteBatch(ctx, badBatch); err == nil {
			t.Fatal("expected error for invalid ISO date string")
		}
	})

	t.Run("single jsonb UniqueKey canonicalizes key order, whitespace, and floats without losing int64 precision", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "json_docs",
			Op:         anansi.OpSave,
			Columns:    []string{"key_doc", "val"},
			UniqueKeys: []string{"key_doc"},
			RowCount:   4,
			Values: [][]any{
				{
					jsontext.Value(`{"a": 1, "b": 2}`),
					jsontext.Value(`{"id":9007199254740993}`),
					jsontext.Value(`{"b":2,"a":1.0}`),
					jsontext.Value(`{"id":9007199254740992}`),
				},
				{"first", "big-odd", "second-wins", "big-even"},
			},
		}

		// ConflictUpsert: row 0 and row 2 are equivalent jsonb keys -> row 2 wins;
		// rows 1 and 3 (>2^53 ints) remain distinct!
		pgUpsert := &fakePGExec{}
		upPipe, _ := NewPostgresPipeline(pgUpsert, PostgresPipelineConfig{ConflictPolicy: ConflictUpsert})
		if err := upPipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("jsonb Upsert WriteBatch: %v", err)
		}
		gotUpsertVals := pgUpsert.execs[0].Args[1].([]string)
		wantUpsertVals := []string{"second-wins", "big-odd", "big-even"}
		if !reflect.DeepEqual(gotUpsertVals, wantUpsertVals) {
			t.Fatalf("jsonb Upsert vals = %#v, want %#v", gotUpsertVals, wantUpsertVals)
		}

		// ConflictIgnore: first-write-wins.
		pgIgnore := &fakePGExec{}
		igPipe, _ := NewPostgresPipeline(pgIgnore, PostgresPipelineConfig{ConflictPolicy: ConflictIgnore})
		if err := igPipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("jsonb Ignore WriteBatch: %v", err)
		}
		gotIgnoreVals := pgIgnore.execs[0].Args[1].([]string)
		wantIgnoreVals := []string{"first", "big-odd", "big-even"}
		if !reflect.DeepEqual(gotIgnoreVals, wantIgnoreVals) {
			t.Fatalf("jsonb Ignore vals = %#v, want %#v", gotIgnoreVals, wantIgnoreVals)
		}
	})
}
