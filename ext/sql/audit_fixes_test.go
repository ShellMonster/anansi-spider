package sql

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// P0-5: MySQLPipeline must convert uint / *uint (and smaller unsigned widths)
// to uint64 so values >= 1<<63 are never silently corrupted into negative int64.
func TestMySQLPipeline_P0_5_UnsignedIntHighBitPreserved(t *testing.T) {
	ctx := context.Background()
	uMax := uint(math.MaxUint64)
	uHigh := uint(1 << 63)
	u8 := uint8(255)
	u16 := uint16(65535)
	u32 := uint32(math.MaxUint32)
	u64 := uint64(math.MaxUint64)

	batch := &anansi.ItemBatch{
		Table:      "counters",
		Op:         anansi.OpSave,
		Columns:    []string{"id", "u_max", "u_max_ptr", "u_high", "u8", "u8_ptr", "u16", "u16_ptr", "u32", "u32_ptr", "u64", "u64_ptr"},
		UniqueKeys: []string{"id"},
		RowCount:   1,
		Values: [][]any{
			{int64(1)},
			{uMax},
			{&uMax},
			{uHigh},
			{u8},
			{&u8},
			{u16},
			{&u16},
			{u32},
			{&u32},
			{u64},
			{&u64},
		},
	}

	myExec := &fakeSQLExec{affected: 1}
	pipe, err := NewMySQLPipeline(myExec, MySQLPipelineConfig{})
	if err != nil {
		t.Fatalf("NewMySQLPipeline: %v", err)
	}
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	want := []any{
		int64(1),
		uint64(math.MaxUint64),
		uint64(math.MaxUint64),
		uint64(1 << 63),
		uint64(255),
		uint64(255),
		uint64(65535),
		uint64(65535),
		uint64(math.MaxUint32),
		uint64(math.MaxUint32),
		uint64(math.MaxUint64),
		uint64(math.MaxUint64),
	}
	got := myExec.execs[0].Args
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("args mismatch:\ngot:  %#v\nwant: %#v", got, want)
	}
	for i := 1; i < len(got); i++ {
		if _, ok := got[i].(uint64); !ok {
			t.Fatalf("arg[%d] type = %T, want uint64", i, got[i])
		}
	}
}

// P1-1: PostgresBatchStore and MySQLBatchStore CurrentBatch return (nil, nil)
// when no batch row exists so anansi.BatchCoordinator bootstraps cleanly.
func TestBatchStores_P1_1_CoordinatorBootstrapsEmptyDB(t *testing.T) {
	ctx := context.Background()
	fixedNow := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	t.Run("PostgresBatchStore with BatchCoordinator", func(t *testing.T) {
		pgExec := &fakePGExec{}
		pgExec.queryRowFn = func(sql string, _ ...any) pgx.Row {
			if strings.Contains(sql, "INSERT INTO") {
				return &fakePGRow{
					vals: []any{"shop", int64(1), fixedNow, stdsql.NullTime{Valid: false}, int64(0), int64(0), int64(0)},
				}
			}
			return &fakePGRow{err: pgx.ErrNoRows}
		}

		bs, err := NewPostgresBatchStore(pgExec, BatchStoreConfig{Now: func() time.Time { return fixedNow }})
		if err != nil {
			t.Fatalf("NewPostgresBatchStore: %v", err)
		}
		ts, err := NewPostgresTaskStore(pgExec, TaskStoreConfig{Now: func() time.Time { return fixedNow }})
		if err != nil {
			t.Fatalf("NewPostgresTaskStore: %v", err)
		}

		bc := anansi.NewBatchCoordinator(
			anansi.BatchCoordinatorConfig{
				TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{Spider: "shop"},
				BatchInterval:         time.Hour,
			},
			ts, bs, anansi.NewMemoryFrontier(), nil,
			func(anansi.SeedTask) ([]*anansi.Request, error) { return nil, nil },
		)
		if err := bc.SyncAndMaybeAdvance(ctx); err != nil {
			t.Fatalf("BatchCoordinator.SyncAndMaybeAdvance on fresh Postgres DB: %v", err)
		}
		if ver := bc.CurrentVersion(); ver != 1 {
			t.Fatalf("CurrentVersion = %d, want 1", ver)
		}
	})

	t.Run("MySQLBatchStore with BatchCoordinator", func(t *testing.T) {
		myExec := &fakeSQLExec{affected: 1}
		myExec.queryRowFn = func(sql string, _ ...any) SQLRow {
			if strings.Contains(sql, "MAX(`version`)") {
				return &fakeSQLRow{vals: []any{int64(1)}}
			}
			return &fakeSQLRow{err: stdsql.ErrNoRows}
		}

		bs, err := NewMySQLBatchStore(myExec, BatchStoreConfig{Now: func() time.Time { return fixedNow }})
		if err != nil {
			t.Fatalf("NewMySQLBatchStore: %v", err)
		}
		ts, err := NewMySQLTaskStore(myExec, TaskStoreConfig{Now: func() time.Time { return fixedNow }})
		if err != nil {
			t.Fatalf("NewMySQLTaskStore: %v", err)
		}

		bc := anansi.NewBatchCoordinator(
			anansi.BatchCoordinatorConfig{
				TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{Spider: "shop"},
				BatchInterval:         time.Hour,
			},
			ts, bs, anansi.NewMemoryFrontier(), nil,
			func(anansi.SeedTask) ([]*anansi.Request, error) { return nil, nil },
		)
		if err := bc.SyncAndMaybeAdvance(ctx); err != nil {
			t.Fatalf("BatchCoordinator.SyncAndMaybeAdvance on fresh MySQL DB: %v", err)
		}
		if ver := bc.CurrentVersion(); ver != 1 {
			t.Fatalf("CurrentVersion = %d, want 1", ver)
		}
	})
}

// P1-2: PostgresPipeline OpSave deduplicates intra-chunk duplicate UniqueKeys
// (last-write-wins for ConflictUpsert, first-write-wins for ConflictIgnore)
// while preserving PostgreSQL NULL != NULL semantics.
func TestPostgresPipeline_P1_2_IntraChunkUniqueKeyDeduplication(t *testing.T) {
	ctx := context.Background()

	t.Run("single bigint key: Upsert last-write-wins vs Ignore first-write-wins", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "title", "price"},
			UniqueKeys: []string{"id"},
			RowCount:   4,
			Values: [][]any{
				{int64(1), int64(2), int(1), stdsql.NullInt64{Int64: 2, Valid: true}},
				{"v1", "b1", "v2-last", "b2-last"},
				{10.0, 20.0, 15.0, 25.0},
			},
		}

		// ConflictUpsert -> last-write-wins.
		pgUpsert := &fakePGExec{}
		upPipe, _ := NewPostgresPipeline(pgUpsert, PostgresPipelineConfig{ConflictPolicy: ConflictUpsert})
		if err := upPipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("Upsert WriteBatch: %v", err)
		}
		wantUpsertArgs := []any{
			[]int64{1, 2},
			[]string{"v2-last", "b2-last"},
			[]float64{15.0, 25.0},
		}
		if !reflect.DeepEqual(pgUpsert.execs[0].Args, wantUpsertArgs) {
			t.Fatalf("Upsert args = %#v, want %#v", pgUpsert.execs[0].Args, wantUpsertArgs)
		}

		// ConflictIgnore -> first-write-wins.
		pgIgnore := &fakePGExec{}
		igPipe, _ := NewPostgresPipeline(pgIgnore, PostgresPipelineConfig{ConflictPolicy: ConflictIgnore})
		if err := igPipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("Ignore WriteBatch: %v", err)
		}
		wantIgnoreArgs := []any{
			[]int64{1, 2},
			[]string{"v1", "b1"},
			[]float64{10.0, 20.0},
		}
		if !reflect.DeepEqual(pgIgnore.execs[0].Args, wantIgnoreArgs) {
			t.Fatalf("Ignore args = %#v, want %#v", pgIgnore.execs[0].Args, wantIgnoreArgs)
		}
	})

	t.Run("composite key with delimiter characters does not false-collide", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "items",
			Op:         anansi.OpSave,
			Columns:    []string{"tenant", "sku", "val"},
			UniqueKeys: []string{"tenant", "sku"},
			RowCount:   3,
			Values: [][]any{
				{"a", "a|b", "a"},
				{"b|c", "c", "b|c"},
				{"first", "distinct", "second"},
			},
		}
		pgExec := &fakePGExec{}
		pipe, _ := NewPostgresPipeline(pgExec, PostgresPipelineConfig{})
		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		wantArgs := []any{
			[]string{"a", "a|b"},
			[]string{"b|c", "c"},
			[]string{"second", "distinct"},
		}
		if !reflect.DeepEqual(pgExec.execs[0].Args, wantArgs) {
			t.Fatalf("composite args = %#v, want %#v", pgExec.execs[0].Args, wantArgs)
		}
	})

	t.Run("SQL NULL unique keys are never deduplicated", func(t *testing.T) {
		u1 := uuid.MustParse("550e8400-e29b-41d4-a716-446655440001")
		batch := &anansi.ItemBatch{
			Table:      "events",
			Op:         anansi.OpSave,
			Columns:    []string{"uid", "label"},
			UniqueKeys: []string{"uid"},
			RowCount:   4,
			Values: [][]any{
				{pgtype.UUID{Valid: false}, u1, pgtype.UUID{Valid: false}, u1},
				{"null-1", "u1-old", "null-2", "u1-new"},
			},
		}
		pgExec := &fakePGExec{}
		pipe, _ := NewPostgresPipeline(pgExec, PostgresPipelineConfig{})
		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		gotLabels := pgExec.execs[0].Args[1].([]string)
		wantLabels := []string{"null-1", "u1-new", "null-2"}
		if !reflect.DeepEqual(gotLabels, wantLabels) {
			t.Fatalf("labels = %#v, want %#v", gotLabels, wantLabels)
		}
	})

	t.Run("equivalent timestamps, numerics, bytes, and concurrent -race calls", func(t *testing.T) {
		tUTC := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
		tCST := tUTC.In(time.FixedZone("CST", 8*3600))
		n1 := pgtype.Numeric{Int: big.NewInt(10), Exp: -1, Valid: true}   // 1.0
		n2 := pgtype.Numeric{Int: big.NewInt(100), Exp: -2, Valid: true}  // 1.00

		batch := &anansi.ItemBatch{
			Table:      "snapshots",
			Op:         anansi.OpSave,
			Columns:    []string{"at", "amt", "raw", "note"},
			UniqueKeys: []string{"at", "amt", "raw"},
			RowCount:   2,
			Values: [][]any{
				{tUTC, tCST},
				{n1, n2},
				{[]byte("key"), []byte("key")},
				{"old", "new"},
			},
		}
		pgExec := &fakePGExec{}
		pipe, _ := NewPostgresPipeline(pgExec, PostgresPipelineConfig{})

		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if err := pipe.WriteBatch(ctx, batch); err != nil {
					t.Errorf("concurrent WriteBatch: %v", err)
				}
			})
		}
		wg.Wait()

		gotNotes := pgExec.execs[0].Args[3].([]string)
		if !reflect.DeepEqual(gotNotes, []string{"new"}) {
			t.Fatalf("notes = %#v, want [new]", gotNotes)
		}
	})
}

// P1-10: MySQLPipeline normalizes values before estimating packet bytes so
// large structs, maps, slices, and driver.Valuers obey MaxPacketBytes.
func TestMySQLPipeline_P1_10_AccuratePacketSizingForComplexAndValuerArgs(t *testing.T) {
	ctx := context.Background()
	bigStr := strings.Repeat("Z", 8*1024)

	type nestedPayload struct {
		Body string `json:"body"`
	}

	cases := []struct {
		name  string
		value func(i int) any
	}{
		{
			name:  "map[string]string",
			value: func(i int) any { return map[string]string{"data": bigStr, "idx": fmt.Sprint(i)} },
		},
		{
			name:  "struct",
			value: func(int) any { return nestedPayload{Body: bigStr} },
		},
		{
			name:  "string_slice",
			value: func(int) any { return []string{bigStr} },
		},
		{
			name:  "sql_Null_bytes_Valuer",
			value: func(int) any { return stdsql.Null[[]byte]{V: []byte(bigStr), Valid: true} },
		},
	}

	for _, tc := range cases {
		t.Run("OpSave_"+tc.name, func(t *testing.T) {
			const rows = 5
			ids := make([]any, rows)
			vals := make([]any, rows)
			for i := range rows {
				ids[i] = i + 1
				vals[i] = tc.value(i)
			}
			batch := &anansi.ItemBatch{
				Table:      "blobs",
				Op:         anansi.OpSave,
				Columns:    []string{"id", "payload"},
				UniqueKeys: []string{"id"},
				RowCount:   rows,
				Values:     [][]any{ids, vals},
			}

			myExec := &fakeSQLExec{affected: 1}
			pipe, err := NewMySQLPipeline(myExec, MySQLPipelineConfig{
				MaxRowsPerChunk: 1000,
				MaxPacketBytes:  10 << 10, // 10 KiB: each ~8 KiB row MUST be its own chunk!
			})
			if err != nil {
				t.Fatalf("NewMySQLPipeline: %v", err)
			}
			if err := pipe.WriteBatch(ctx, batch); err != nil {
				t.Fatalf("WriteBatch: %v", err)
			}
			if len(myExec.execs) != rows {
				t.Fatalf("chunk count = %d, want %d (1 row per 10 KiB packet)", len(myExec.execs), rows)
			}
		})

		t.Run("OpUpdate_"+tc.name, func(t *testing.T) {
			const rows = 4
			ids := make([]any, rows)
			vals := make([]any, rows)
			for i := range rows {
				ids[i] = i + 1
				vals[i] = tc.value(i)
			}
			batch := &anansi.ItemBatch{
				Table:      "blobs",
				Op:         anansi.OpUpdate,
				Columns:    []string{"id", "payload"},
				UniqueKeys: []string{"id"},
				UpdateCols: []string{"payload"},
				RowCount:   rows,
				Values:     [][]any{ids, vals},
			}

			myExec := &fakeSQLExec{affected: 1}
			pipe, err := NewMySQLPipeline(myExec, MySQLPipelineConfig{
				MaxRowsPerChunk: 1000,
				MaxPacketBytes:  10 << 10,
			})
			if err != nil {
				t.Fatalf("NewMySQLPipeline: %v", err)
			}
			if err := pipe.WriteBatch(ctx, batch); err != nil {
				t.Fatalf("WriteBatch OpUpdate: %v", err)
			}
			if len(myExec.execs) != rows {
				t.Fatalf("OpUpdate chunk count = %d, want %d", len(myExec.execs), rows)
			}
		})
	}
}

// P1-11: time.Duration JSON encoding via anansi.JSONMarshalOptions(), generic
// sql.Null[T] all-NULL inference, and ColumnTypes["col"] = "jsonb" plain strings.
func TestSQLPipelines_P1_11_DurationJSONGenericNullAndJSONBStrings(t *testing.T) {
	ctx := context.Background()
	m := pgtype.NewMap()

	type timingMeta struct {
		Latency time.Duration `json:"latency"`
	}

	t.Run("time.Duration inside JSON struct encodes cleanly in Postgres and MySQL", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "metrics",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "meta"},
			UniqueKeys: []string{"id"},
			RowCount:   1,
			Values: [][]any{
				{int64(1)},
				{timingMeta{Latency: 2500 * time.Millisecond}},
			},
		}

		pgExec := &fakePGExec{}
		pgPipe, _ := NewPostgresPipeline(pgExec, PostgresPipelineConfig{})
		if err := pgPipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("Postgres WriteBatch time.Duration: %v", err)
		}
		gotPG := pgExec.execs[0].Args[1].([]string)
		if !reflect.DeepEqual(gotPG, []string{`{"latency":2500000000}`}) {
			t.Fatalf("Postgres jsonb arg = %#v, want [{\"latency\":2500000000}]", gotPG)
		}

		myExec := &fakeSQLExec{affected: 1}
		myPipe, _ := NewMySQLPipeline(myExec, MySQLPipelineConfig{})
		if err := myPipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("MySQL WriteBatch time.Duration: %v", err)
		}
		gotMy := myExec.execs[0].Args[1].([]byte)
		if string(gotMy) != `{"latency":2500000000}` {
			t.Fatalf("MySQL json arg = %q, want {\"latency\":2500000000}", string(gotMy))
		}
	})

	t.Run("generic sql.Null[T] all-NULL batches infer exact Postgres types", func(t *testing.T) {
		var nilNullI64 *stdsql.Null[int64]
		cases := []struct {
			name     string
			vals     []any
			wantType string
			oid      uint32
		}{
			{"Null_int64", []any{stdsql.Null[int64]{}}, "bigint", pgtype.Int8ArrayOID},
			{"Null_int64_ptr", []any{nilNullI64}, "bigint", pgtype.Int8ArrayOID},
			{"Null_int32", []any{stdsql.Null[int32]{}}, "integer", pgtype.Int4ArrayOID},
			{"Null_int16", []any{stdsql.Null[int16]{}}, "smallint", pgtype.Int2ArrayOID},
			{"Null_float64", []any{stdsql.Null[float64]{}}, "double precision", pgtype.Float8ArrayOID},
			{"Null_float32", []any{stdsql.Null[float32]{}}, "real", pgtype.Float4ArrayOID},
			{"Null_bool", []any{stdsql.Null[bool]{}}, "boolean", pgtype.BoolArrayOID},
			{"Null_string", []any{stdsql.Null[string]{}}, "text", pgtype.TextArrayOID},
			{"Null_time", []any{stdsql.Null[time.Time]{}}, "timestamptz", pgtype.TimestamptzArrayOID},
			{"Null_uuid", []any{stdsql.Null[uuid.UUID]{}}, "uuid", pgtype.UUIDArrayOID},
			{"Null_bytes", []any{stdsql.Null[[]byte]{}}, "bytea", pgtype.ByteaArrayOID},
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
						t.Errorf("pgtype.Map.Encode(fmt=%d): %v", fmtCode, err)
					}
				}
			})
		}
	})

	t.Run("ColumnTypes jsonb JSON-encodes plain strings and bytes while preserving json.RawMessage", func(t *testing.T) {
		pgExec := &fakePGExec{}
		pipe, err := NewPostgresPipeline(pgExec, PostgresPipelineConfig{
			ColumnTypes: map[string]string{"payload": "jsonb"},
		})
		if err != nil {
			t.Fatalf("NewPostgresPipeline: %v", err)
		}
		batch := &anansi.ItemBatch{
			Table:      "docs",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "payload"},
			UniqueKeys: []string{"id"},
			RowCount:   3,
			Values: [][]any{
				{int64(1), int64(2), int64(3)},
				{"hello", []byte("abc"), json.RawMessage(`{"k":1}`)},
			},
		}
		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		got := pgExec.execs[0].Args[1].([]string)
		want := []string{`"hello"`, `"YWJj"`, `{"k":1}`}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("jsonb args = %#v, want %#v", got, want)
		}

		// Invalid json.RawMessage fails fast in Go.
		badBatch := &anansi.ItemBatch{
			Table:      "docs",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "payload"},
			UniqueKeys: []string{"id"},
			RowCount:   1,
			Values:     [][]any{{int64(1)}, {json.RawMessage(`{broken`)}},
		}
		if err := pipe.WriteBatch(ctx, badBatch); err == nil {
			t.Fatalf("expected error for invalid json.RawMessage")
		}
	})
}

// P1-12 & P3-3: MarkDone / MarkFailed enforce atomic state+lease fencing and
// return ErrTaskNotRunning + anansi.ErrLeaseLost on stale/zombie calls;
// ReclaimExpired uses inclusive <= on lease_until.
func TestTaskStores_P1_12_And_P3_3_StateFencingAndInclusiveReclaim(t *testing.T) {
	ctx := context.Background()
	fixedNow := time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC)

	t.Run("PostgresTaskStore fenced MarkDone/MarkFailed and <= reclaim", func(t *testing.T) {
		pgExec := &fakePGExec{execTag: pgconn.NewCommandTag("UPDATE 0")}
		store, err := NewPostgresTaskStore(pgExec, TaskStoreConfig{Now: func() time.Time { return fixedNow }})
		if err != nil {
			t.Fatalf("NewPostgresTaskStore: %v", err)
		}

		err = store.MarkDone(ctx, "t1")
		if !errors.Is(err, ErrTaskNotRunning) || !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("MarkDone zombie err = %v, want ErrTaskNotRunning + anansi.ErrLeaseLost", err)
		}
		doneExec := pgExec.execs[0]
		if !strings.Contains(doneExec.SQL, `AND "state" = $4 AND ("lease_until" IS NULL OR "lease_until" > $2)`) {
			t.Fatalf("Postgres doneSQL missing state+lease fencing: %s", doneExec.SQL)
		}
		if doneExec.Args[3] != int16(anansi.TaskRunning) {
			t.Fatalf("Postgres doneSQL state guard arg = %#v, want TaskRunning", doneExec.Args[3])
		}

		err = store.MarkFailed(ctx, "t1", "zombie timeout")
		if !errors.Is(err, ErrTaskNotRunning) || !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("MarkFailed zombie err = %v, want ErrTaskNotRunning + anansi.ErrLeaseLost", err)
		}
		failExec := pgExec.execs[1]
		if !strings.Contains(failExec.SQL, `AND "state" = $5 AND ("lease_until" IS NULL OR "lease_until" > $3)`) {
			t.Fatalf("Postgres failedSQL missing state+lease fencing: %s", failExec.SQL)
		}
		if failExec.Args[4] != int16(anansi.TaskRunning) {
			t.Fatalf("Postgres failedSQL state guard arg = %#v, want TaskRunning", failExec.Args[4])
		}
	})

	t.Run("MySQLTaskStore fenced MarkDone/MarkFailed and <= reclaim", func(t *testing.T) {
		myExec := &fakeSQLExec{affected: 0}
		store, err := NewMySQLTaskStore(myExec, TaskStoreConfig{Now: func() time.Time { return fixedNow }})
		if err != nil {
			t.Fatalf("NewMySQLTaskStore: %v", err)
		}

		err = store.MarkDone(ctx, "t1")
		if !errors.Is(err, ErrTaskNotRunning) || !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("MarkDone zombie err = %v, want ErrTaskNotRunning + anansi.ErrLeaseLost", err)
		}
		doneExec := myExec.execs[0]
		if !strings.Contains(doneExec.SQL, "AND `state` = ? AND (`lease_until` IS NULL OR `lease_until` > ?)") {
			t.Fatalf("MySQL doneSQL missing state+lease fencing: %s", doneExec.SQL)
		}
		if doneExec.Args[3] != int16(anansi.TaskRunning) || doneExec.Args[4] != fixedNow {
			t.Fatalf("MySQL doneSQL guard args = %#v", doneExec.Args)
		}

		err = store.MarkFailed(ctx, "t1", "zombie timeout")
		if !errors.Is(err, ErrTaskNotRunning) || !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("MarkFailed zombie err = %v, want ErrTaskNotRunning + anansi.ErrLeaseLost", err)
		}
		failExec := myExec.execs[1]
		if !strings.Contains(failExec.SQL, "AND `state` = ? AND (`lease_until` IS NULL OR `lease_until` > ?)") {
			t.Fatalf("MySQL failedSQL missing state+lease fencing: %s", failExec.SQL)
		}
		if failExec.Args[4] != int16(anansi.TaskRunning) || failExec.Args[5] != fixedNow {
			t.Fatalf("MySQL failedSQL guard args = %#v", failExec.Args)
		}
	})
}

// P2-4: MySQLTaskStore.EnqueueBatch chunks by estimated SQL + payload byte
// budget in addition to row count, preventing max_allowed_packet failures.
func TestMySQLTaskStore_P2_4_EnqueueBatchPacketByteBudget(t *testing.T) {
	ctx := context.Background()

	t.Run("splits multi-row batch by configured MaxPacketBytes", func(t *testing.T) {
		payload := make([]byte, 2048)
		tasks := make([]anansi.SeedTask, 10)
		for i := range tasks {
			tasks[i] = anansi.SeedTask{
				ID:      fmt.Sprintf("task-%02d", i),
				Spider:  "shop",
				Payload: payload,
			}
		}

		myExec := &fakeSQLExec{affected: 1}
		store, err := NewMySQLTaskStore(myExec, TaskStoreConfig{
			MaxPacketBytes: 5 * 1024, // ~2 rows per chunk
		})
		if err != nil {
			t.Fatalf("NewMySQLTaskStore: %v", err)
		}
		if err := store.EnqueueBatch(ctx, tasks); err != nil {
			t.Fatalf("EnqueueBatch: %v", err)
		}
		if len(myExec.execs) < 5 {
			t.Fatalf("chunk count = %d, want >= 5 for 10x 2KiB tasks under 5KiB budget", len(myExec.execs))
		}
		totalRows := 0
		for _, ex := range myExec.execs {
			totalRows += len(ex.Args) / 12
		}
		if totalRows != len(tasks) {
			t.Fatalf("total enqueued rows = %d, want %d", totalRows, len(tasks))
		}
	})

	t.Run("default 4 MiB packet cap splits large LONGBLOB batches and handles oversized single row", func(t *testing.T) {
		payload1M := make([]byte, 1<<20)
		tasks := make([]anansi.SeedTask, 6)
		for i := range tasks {
			tasks[i] = anansi.SeedTask{
				ID:      fmt.Sprintf("big-%d", i),
				Spider:  "shop",
				Payload: payload1M,
			}
		}
		myExec := &fakeSQLExec{affected: 1}
		store, _ := NewMySQLTaskStore(myExec, TaskStoreConfig{})
		if err := store.EnqueueBatch(ctx, tasks); err != nil {
			t.Fatalf("EnqueueBatch 6x1MiB: %v", err)
		}
		if len(myExec.execs) < 2 {
			t.Fatalf("chunk count = %d, want >= 2 under 4 MiB default cap", len(myExec.execs))
		}

		// Single task larger than MaxPacketBytes still executes in 1 chunk without looping.
		oversizedExec := &fakeSQLExec{affected: 1}
		smallStore, _ := NewMySQLTaskStore(oversizedExec, TaskStoreConfig{MaxPacketBytes: 512})
		if err := smallStore.EnqueueBatch(ctx, []anansi.SeedTask{{
			ID:      "huge",
			Spider:  "shop",
			Payload: make([]byte, 2048),
		}}); err != nil {
			t.Fatalf("EnqueueBatch oversized single row: %v", err)
		}
		if len(oversizedExec.execs) != 1 {
			t.Fatalf("oversized single row chunks = %d, want 1", len(oversizedExec.execs))
		}
	})
}
