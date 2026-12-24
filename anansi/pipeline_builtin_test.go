package anansi_test

import (
	"bytes"
	"context"
	"encoding/csv"
	json "encoding/json/v2"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type articleItem struct {
	ID        int64     `anansi:"id,unique"`
	Title     string    `anansi:"title,update"`
	Score     float64   `anansi:"score,update"`
	Published bool      `anansi:"published"`
	CreatedAt time.Time `anansi:"created_at"`
	Skip      string    `anansi:"-"`
}

func (articleItem) TableName() string { return "articles" }

func TestBuildItemBatchAndFingerprintBridge(t *testing.T) {
	now := time.Date(2026, 12, 23, 14, 30, 0, 0, time.UTC)
	items := []articleItem{
		{ID: 1, Title: "First", Score: 9.5, Published: true, CreatedAt: now},
		{ID: 2, Title: "Second", Score: 8.0, Published: false, CreatedAt: now},
	}

	batch, err := anansi.BuildItemBatch(anansi.OpSave, items)
	if err != nil {
		t.Fatalf("BuildItemBatch failed: %v", err)
	}
	if batch.Table != "articles" || batch.Op != anansi.OpSave || batch.RowCount != 2 {
		t.Fatalf("unexpected batch header: %+v", batch)
	}
	wantCols := []string{"id", "title", "score", "published", "created_at"}
	if !slices.Equal(batch.Columns, wantCols) {
		t.Fatalf("Columns = %v, want %v", batch.Columns, wantCols)
	}
	if !slices.Equal(batch.UniqueKeys, []string{"id"}) {
		t.Fatalf("UniqueKeys = %v, want [id]", batch.UniqueKeys)
	}
	if !slices.Equal(batch.UpdateCols, []string{"title", "score"}) {
		t.Fatalf("UpdateCols = %v, want [title score]", batch.UpdateCols)
	}

	// Override updateCols for OpUpdate.
	updBatch, err := anansi.BuildItemBatchAny(anansi.OpUpdate, []any{&items[0]}, "title")
	if err != nil {
		t.Fatalf("BuildItemBatchAny failed: %v", err)
	}
	if updBatch.Op != anansi.OpUpdate || !slices.Equal(updBatch.UpdateCols, []string{"title"}) {
		t.Fatalf("unexpected override batch: op=%v updateCols=%v", updBatch.Op, updBatch.UpdateCols)
	}

	fp, err := anansi.ItemFingerprint(items[0])
	if err != nil || !strings.HasPrefix(fp, "fp1:") {
		t.Fatalf("ItemFingerprint = (%q, %v)", fp, err)
	}
}

func TestConsolePipeline(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	p := anansi.NewConsolePipeline(logger)
	defer p.Close()

	batch, err := anansi.BuildItemBatch(anansi.OpSave, []articleItem{
		{ID: 1, Title: "Hello", Score: 5.0, Published: true},
		{ID: 2, Title: "World", Score: 6.0, Published: false},
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := p.WriteBatch(context.Background(), batch); err != nil {
		t.Fatalf("ConsolePipeline.WriteBatch failed: %v", err)
	}

	var logObj struct {
		Msg     string `json:"msg"`
		Table   string `json:"table"`
		Op      string `json:"op"`
		Rows    int    `json:"rows"`
		Columns int    `json:"columns"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &logObj); err != nil {
		t.Fatalf("decode slog JSON failed (%q): %v", buf.String(), err)
	}
	if logObj.Table != "articles" || logObj.Op != "save" || logObj.Rows != 2 || logObj.Columns != 5 {
		t.Fatalf("unexpected console log record: %+v", logObj)
	}

	// Context cancellation.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.WriteBatch(canceled, batch); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestCSVPipelineWriteConcurrentAndReopen(t *testing.T) {
	dir := t.TempDir()
	p := anansi.NewCSVPipeline(dir)

	now := time.Date(2026, 12, 23, 15, 0, 0, 0, time.UTC)

	// Concurrent writes to the same table and a second table.
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			batch, err := anansi.BuildItemBatch(anansi.OpSave, []articleItem{
				{ID: int64(id*10 + 1), Title: "Row, with comma", Score: 4.25, Published: true, CreatedAt: now},
				{ID: int64(id*10 + 2), Title: "Row \"quoted\"", Score: 7.5, Published: false, CreatedAt: now},
			})
			if err != nil {
				t.Errorf("BuildItemBatch error: %v", err)
				return
			}
			if err := p.WriteBatch(context.Background(), batch); err != nil {
				t.Errorf("WriteBatch error: %v", err)
			}
		}(g)
	}
	wg.Wait()

	// Write to another table with unsafe characters to verify sanitization.
	otherBatch := &anansi.ItemBatch{
		Table:    "../weird/table",
		Op:       anansi.OpSave,
		Columns:  []string{"k", "v"},
		RowCount: 1,
		Values:   [][]any{{"a"}, {nil}},
	}
	if err := p.WriteBatch(context.Background(), otherBatch); err != nil {
		t.Fatalf("otherBatch WriteBatch failed: %v", err)
	}

	if err := p.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	// Second Close is idempotent.
	if err := p.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
	// Write after Close fails.
	if err := p.WriteBatch(context.Background(), otherBatch); !errors.Is(err, anansi.ErrPipelineClosed) {
		t.Fatalf("expected ErrPipelineClosed, got %v", err)
	}

	// Reopen a new CSVPipeline on the same dir and append 1 row: header must NOT duplicate.
	p2 := anansi.NewCSVPipeline(dir)
	moreBatch, err := anansi.BuildItemBatch(anansi.OpSave, []articleItem{
		{ID: 99, Title: "Appended", Score: 10.0, Published: true, CreatedAt: now},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := p2.WriteBatch(context.Background(), moreBatch); err != nil {
		t.Fatalf("p2.WriteBatch failed: %v", err)
	}
	if err := p2.Close(); err != nil {
		t.Fatalf("p2.Close failed: %v", err)
	}

	raw, err := os.ReadFile(filepath.Join(dir, "articles.csv"))
	if err != nil {
		t.Fatalf("read articles.csv failed: %v", err)
	}
	records, err := csv.NewReader(bytes.NewReader(raw)).ReadAll()
	if err != nil {
		t.Fatalf("parse articles.csv failed: %v", err)
	}
	// 1 header + 8 concurrent rows + 1 appended row = 10 records.
	if len(records) != 10 {
		t.Fatalf("expected 10 CSV rows (1 header + 9 data), got %d", len(records))
	}
	wantHeader := []string{"id", "title", "score", "published", "created_at"}
	if !slices.Equal(records[0], wantHeader) {
		t.Fatalf("CSV header = %v, want %v", records[0], wantHeader)
	}
	last := records[len(records)-1]
	if last[0] != "99" || last[1] != "Appended" || last[2] != "10" || last[3] != "true" {
		t.Fatalf("unexpected last CSV row: %v", last)
	}

	// Sanitized file stays inside dir.
	if _, err := os.Stat(filepath.Join(dir, "weird_table.csv")); err != nil {
		t.Fatalf("expected sanitized CSV file weird_table.csv: %v", err)
	}
}

func TestJSONLPipelineWriteAndDecode(t *testing.T) {
	dir := t.TempDir()
	p := anansi.NewJSONLPipeline(dir)

	now := time.Date(2026, 12, 23, 16, 0, 0, 0, time.UTC)
	b1, err := anansi.BuildItemBatch(anansi.OpSave, []articleItem{
		{ID: 1, Title: "Go 1.27", Score: 9.8, Published: true, CreatedAt: now},
		{ID: 2, Title: "Anansi", Score: 9.9, Published: false, CreatedAt: now},
	})
	if err != nil {
		t.Fatal(err)
	}
	b2, err := anansi.BuildItemBatch(anansi.OpSave, []articleItem{
		{ID: 3, Title: "Columnar", Score: 10.0, Published: true, CreatedAt: now},
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := p.WriteBatch(context.Background(), b1); err != nil {
		t.Fatalf("WriteBatch b1 failed: %v", err)
	}
	if err := p.WriteBatch(context.Background(), b2); err != nil {
		t.Fatalf("WriteBatch b2 failed: %v", err)
	}

	// Data must already be flushed before Close.
	rawBeforeClose, err := os.ReadFile(filepath.Join(dir, "articles.jsonl"))
	if err != nil {
		t.Fatalf("read articles.jsonl before close failed: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(string(rawBeforeClose), "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 JSONL lines, got %d:\n%s", len(lines), string(rawBeforeClose))
	}

	type decodedRow struct {
		ID        int64     `json:"id"`
		Title     string    `json:"title"`
		Score     float64   `json:"score"`
		Published bool      `json:"published"`
		CreatedAt time.Time `json:"created_at"`
	}
	var rows []decodedRow
	for i, line := range lines {
		var r decodedRow
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("unmarshal line %d (%q) failed: %v", i, line, err)
		}
		rows = append(rows, r)
	}
	if rows[0].ID != 1 || rows[0].Title != "Go 1.27" || !rows[0].Published || !rows[0].CreatedAt.Equal(now) {
		t.Fatalf("unexpected row 0: %+v", rows[0])
	}
	if rows[2].ID != 3 || rows[2].Title != "Columnar" {
		t.Fatalf("unexpected row 2: %+v", rows[2])
	}

	if err := p.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := p.WriteBatch(context.Background(), b1); !errors.Is(err, anansi.ErrPipelineClosed) {
		t.Fatalf("expected ErrPipelineClosed after Close, got %v", err)
	}
}

func TestMemoryDeadLetterSink(t *testing.T) {
	sink := anansi.NewMemoryDeadLetterSink(3)
	ctx := context.Background()

	req1 := anansi.NewRequest("https://example.com/1", anansi.WithHeader("X-Test", "orig"))
	now := time.Date(2026, 12, 23, 17, 0, 0, 0, time.UTC)

	err := sink.WriteBatch(ctx, []anansi.DeadLetterRecord{
		{ID: "dlq-1", Spider: "shop", BucketKey: "example.com", Request: req1, Reason: "503", Failures: 3, Deliveries: 3, FailedAt: now},
		{ID: "dlq-2", Spider: "shop", BucketKey: "example.com", Request: anansi.NewRequest("https://example.com/2"), Reason: "timeout", Failures: 3, Deliveries: 4, FailedAt: now},
	})
	if err != nil {
		t.Fatalf("WriteBatch 1 failed: %v", err)
	}

	// Mutating req1 after WriteBatch must not affect stored record.
	req1.Headers.Set("X-Test", "mutated")

	// Ring eviction: writing 2 more exceeds maxSize=3 -> dlq-1 evicted, retaining dlq-2, dlq-3, dlq-4.
	err = sink.WriteBatch(ctx, []anansi.DeadLetterRecord{
		{ID: "dlq-3", Spider: "shop", Request: anansi.NewRequest("https://example.com/3"), Reason: "fatal", Failures: 1, Deliveries: 1, FailedAt: now},
		{ID: "dlq-4", Spider: "shop", Request: anansi.NewRequest("https://example.com/4"), Reason: "404", Failures: 1, Deliveries: 1, FailedAt: now},
	})
	if err != nil {
		t.Fatalf("WriteBatch 2 failed: %v", err)
	}
	if sink.Len() != 3 {
		t.Fatalf("Len() = %d, want 3", sink.Len())
	}

	top2, err := sink.ReadBatch(ctx, 2)
	if err != nil {
		t.Fatalf("ReadBatch(2) failed: %v", err)
	}
	if len(top2) != 2 || top2[0].ID != "dlq-2" || top2[1].ID != "dlq-3" {
		t.Fatalf("unexpected ReadBatch(2): %+v", top2)
	}

	all, err := sink.ReadBatch(ctx, 0)
	if err != nil {
		t.Fatalf("ReadBatch(0) failed: %v", err)
	}
	if len(all) != 3 || all[2].ID != "dlq-4" {
		t.Fatalf("unexpected ReadBatch(0): %+v", all)
	}

	// Concurrent safety under -race.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_ = sink.WriteBatch(ctx, []anansi.DeadLetterRecord{
				{ID: "concurrent", Spider: "s", Request: anansi.NewRequest("https://example.com/c"), Failures: id},
			})
			_, _ = sink.ReadBatch(ctx, 2)
		}(i)
	}
	wg.Wait()

	sink.Reset()
	if sink.Len() != 0 {
		t.Fatalf("expected Len()==0 after Reset, got %d", sink.Len())
	}

	if err := sink.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := sink.WriteBatch(ctx, []anansi.DeadLetterRecord{{ID: "after-close"}}); err == nil {
		t.Fatal("expected error writing to closed sink")
	}
}
