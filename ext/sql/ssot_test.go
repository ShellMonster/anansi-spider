package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type voidCloseSQLExec struct {
	closed bool
}

func (e *voidCloseSQLExec) ExecContext(context.Context, string, ...any) (stdsql.Result, error) {
	return nil, nil
}

func (e *voidCloseSQLExec) Close() { e.closed = true }

type errCloseExec struct {
	err    error
	closed bool
}

func (e *errCloseExec) Close() error {
	e.closed = true
	return e.err
}

func TestSSOT_ErrPipelineClosedMatchesRootSentinel(t *testing.T) {
	if !errors.Is(ErrPipelineClosed, anansi.ErrPipelineClosed) {
		t.Fatalf("ext/sql.ErrPipelineClosed does not match anansi.ErrPipelineClosed")
	}

	pgPipe, err := NewPostgresPipeline(&fakePGExec{}, PostgresPipelineConfig{})
	if err != nil {
		t.Fatalf("NewPostgresPipeline: %v", err)
	}
	_ = pgPipe.Close()
	if err := pgPipe.WriteBatch(context.Background(), &anansi.ItemBatch{
		Table: "items", Op: anansi.OpSave, Columns: []string{"id"}, RowCount: 1, Values: [][]any{{1}},
	}); !errors.Is(err, anansi.ErrPipelineClosed) {
		t.Fatalf("PostgresPipeline closed err = %v, want anansi.ErrPipelineClosed", err)
	}

	myPipe, err := NewMySQLPipeline(&voidCloseSQLExec{}, MySQLPipelineConfig{})
	if err != nil {
		t.Fatalf("NewMySQLPipeline: %v", err)
	}
	_ = myPipe.Close()
	if err := myPipe.WriteBatch(context.Background(), &anansi.ItemBatch{
		Table: "items", Op: anansi.OpSave, Columns: []string{"id"}, RowCount: 1, Values: [][]any{{1}},
	}); !errors.Is(err, anansi.ErrPipelineClosed) {
		t.Fatalf("MySQLPipeline closed err = %v, want anansi.ErrPipelineClosed", err)
	}
}

func TestSSOT_EncodePGNullableSliceFastAndNilUpgradePaths(t *testing.T) {
	// All non-nil -> returns []int64 fast path.
	fast, err := encodePGNullableSlice([]any{int64(10), 20, int32(30)}, toInt64)
	if err != nil {
		t.Fatalf("encodePGNullableSlice fast: %v", err)
	}
	ints, ok := fast.([]int64)
	if !ok || len(ints) != 3 || ints[0] != 10 || ints[1] != 20 || ints[2] != 30 {
		t.Fatalf("fast path = (%T) %#v, want []int64{10,20,30}", fast, fast)
	}

	// Nil in middle -> upgrades previous elements and subsequent elements into []*int64.
	midNil, err := encodePGNullableSlice([]any{1, 2, nil, 4}, toInt64)
	if err != nil {
		t.Fatalf("encodePGNullableSlice midNil: %v", err)
	}
	ptrs, ok := midNil.([]*int64)
	if !ok || len(ptrs) != 4 {
		t.Fatalf("midNil = (%T) %#v, want []*int64 len 4", midNil, midNil)
	}
	if ptrs[0] == nil || *ptrs[0] != 1 || ptrs[1] == nil || *ptrs[1] != 2 || ptrs[2] != nil || ptrs[3] == nil || *ptrs[3] != 4 {
		t.Fatalf("midNil values mismatch: %#v", ptrs)
	}

	// Nil at start -> []*string with first nil.
	leadNil, err := encodePGNullableSlice([]any{nil, "b"}, toString)
	if err != nil {
		t.Fatalf("encodePGNullableSlice leadNil: %v", err)
	}
	sPtrs, ok := leadNil.([]*string)
	if !ok || len(sPtrs) != 2 || sPtrs[0] != nil || sPtrs[1] == nil || *sPtrs[1] != "b" {
		t.Fatalf("leadNil = (%T) %#v", leadNil, leadNil)
	}
}

func TestSSOT_ParseSQLTimeStringUnified(t *testing.T) {
	cases := []struct {
		in   string
		want time.Time
	}{
		{"2026-04-01T12:34:56.789", time.Date(2026, 4, 1, 12, 34, 56, 789_000_000, time.UTC)},
		{"2026-04-01 12:34:56", time.Date(2026, 4, 1, 12, 34, 56, 0, time.UTC)},
		{"2026-04-01", time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)},
		{"2026-04-01T12:34:56Z", time.Date(2026, 4, 1, 12, 34, 56, 0, time.UTC)},
	}
	for _, tc := range cases {
		got, err := parseSQLTimeString(tc.in)
		if err != nil || !got.Equal(tc.want) {
			t.Errorf("parseSQLTimeString(%q) = (%v, %v), want %v", tc.in, got, err, tc.want)
		}
		var mt mysqlTime
		if err := mt.Scan(tc.in); err != nil || !mt.Time.Equal(tc.want) {
			t.Errorf("mysqlTime.Scan(%q) = (%v, %v), want %v", tc.in, mt.Time, err, tc.want)
		}
	}
	if _, err := parseSQLTimeString("   "); err == nil {
		t.Fatal("expected error for empty time string")
	}
}

func TestSSOT_CloseExecutor(t *testing.T) {
	vc := &voidCloseSQLExec{}
	if err := closeExecutor(vc); err != nil || !vc.closed {
		t.Fatalf("closeExecutor(void) = %v, closed=%v", err, vc.closed)
	}

	wantErr := errors.New("boom")
	ec := &errCloseExec{err: wantErr}
	if err := closeExecutor(ec); !errors.Is(err, wantErr) || !ec.closed {
		t.Fatalf("closeExecutor(err) = %v, closed=%v", err, ec.closed)
	}

	// MySQLPipeline.Close now also supports void Close() executors.
	vcPipe := &voidCloseSQLExec{}
	pipe, err := NewMySQLPipeline(vcPipe, MySQLPipelineConfig{CloseExecutor: true})
	if err != nil {
		t.Fatalf("NewMySQLPipeline: %v", err)
	}
	if err := pipe.Close(); err != nil || !vcPipe.closed {
		t.Fatalf("MySQLPipeline.Close(void exec) = %v, closed=%v", err, vcPipe.closed)
	}
}
