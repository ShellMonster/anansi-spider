package anansi_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/csv"
	json "encoding/json/v2"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type rotItem struct {
	ID    int64  `anansi:"id,unique" json:"id"`
	Title string `anansi:"title" json:"title"`
}

func (rotItem) TableName() string { return "products" }

func readMaybeGzip(t *testing.T, path string, gz bool) []byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	if !gz {
		b, err := io.ReadAll(f)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		return b
	}
	gr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("gzip.NewReader(%s): %v", path, err)
	}
	b, err := io.ReadAll(gr)
	if err != nil {
		t.Fatalf("gzip read %s: %v", path, err)
	}
	if err := gr.Close(); err != nil {
		t.Fatalf("gzip close %s: %v", path, err)
	}
	return b
}

func TestCSVPipelineRotationPlainAndGzip(t *testing.T) {
	t.Parallel()

	for _, gz := range []bool{false, true} {
		name := "Plain"
		ext := "csv"
		if gz {
			name = "Gzip"
			ext = "csv.gz"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			p := anansi.NewCSVPipeline(
				dir,
				anansi.WithCSVMaxFileBytes(90),
				anansi.WithCSVGzip(gz),
			)

			const totalRows = 12
			items := make([]rotItem, totalRows)
			for i := range totalRows {
				items[i] = rotItem{ID: int64(i + 1), Title: fmt.Sprintf("product-item-number-%03d", i+1)}
			}
			batch, err := anansi.BuildItemBatch(anansi.OpSave, items)
			if err != nil {
				t.Fatal(err)
			}
			if err := p.WriteBatch(context.Background(), batch); err != nil {
				t.Fatalf("WriteBatch failed: %v", err)
			}
			if err := p.Close(); err != nil {
				t.Fatalf("Close failed: %v", err)
			}

			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) < 3 {
				t.Fatalf("expected >= 3 rotated parts, got %d", len(entries))
			}

			// Verify canonical naming: products.<ext>, products.001.<ext>, products.002.<ext>, ...
			wantNames := make([]string, len(entries))
			wantNames[0] = "products." + ext
			for i := 1; i < len(entries); i++ {
				wantNames[i] = fmt.Sprintf("products.%03d.%s", i, ext)
			}

			var gotIDs []string
			for _, fname := range wantNames {
				raw := readMaybeGzip(t, filepath.Join(dir, fname), gz)
				recs, err := csv.NewReader(bytes.NewReader(raw)).ReadAll()
				if err != nil {
					t.Fatalf("parse CSV %s: %v", fname, err)
				}
				if len(recs) < 2 {
					t.Fatalf("part %s has %d CSV lines, want header + >=1 data row", fname, len(recs))
				}
				if !slices.Equal(recs[0], []string{"id", "title"}) {
					t.Fatalf("part %s header = %v, want [id title]", fname, recs[0])
				}
				for _, row := range recs[1:] {
					gotIDs = append(gotIDs, row[0])
				}
			}

			if len(gotIDs) != totalRows {
				t.Fatalf("total rows across rotated parts = %d, want %d", len(gotIDs), totalRows)
			}
			for i := range totalRows {
				want := fmt.Sprintf("%d", i+1)
				if gotIDs[i] != want {
					t.Fatalf("row %d id = %q, want %q", i, gotIDs[i], want)
				}
			}
		})
	}
}

func TestCSVPipelineGzipLRUEvictionAndReopen(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	p := anansi.NewCSVPipeline(
		dir,
		anansi.WithCSVGzip(true),
		anansi.WithCSVMaxOpenFiles(2),
	)

	// Write across 4 tables to trigger LRU eviction while gzip is active, then
	// write again to evicted table t1 to verify multi-member gzip append works
	// without duplicating the CSV header.
	for round := range 2 {
		for tbl := 1; tbl <= 4; tbl++ {
			b := &anansi.ItemBatch{
				Table:    fmt.Sprintf("tbl_%d", tbl),
				Op:       anansi.OpSave,
				Columns:  []string{"k", "v"},
				RowCount: 1,
				Values:   [][]any{{fmt.Sprintf("r%d", round)}, {tbl}},
			}
			if err := p.WriteBatch(context.Background(), b); err != nil {
				t.Fatalf("WriteBatch round=%d tbl=%d: %v", round, tbl, err)
			}
		}
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen in a fresh CSVPipeline and append a 3rd row to tbl_1: header must not duplicate.
	p2 := anansi.NewCSVPipeline(dir, anansi.WithCSVGzip(true))
	b3 := &anansi.ItemBatch{
		Table:    "tbl_1",
		Op:       anansi.OpSave,
		Columns:  []string{"k", "v"},
		RowCount: 1,
		Values:   [][]any{{"r2"}, {1}},
	}
	if err := p2.WriteBatch(context.Background(), b3); err != nil {
		t.Fatalf("reopen WriteBatch failed: %v", err)
	}
	if err := p2.Close(); err != nil {
		t.Fatalf("p2.Close failed: %v", err)
	}

	for tbl := 1; tbl <= 4; tbl++ {
		raw := readMaybeGzip(t, filepath.Join(dir, fmt.Sprintf("tbl_%d.csv.gz", tbl)), true)
		recs, err := csv.NewReader(bytes.NewReader(raw)).ReadAll()
		if err != nil {
			t.Fatalf("parse tbl_%d.csv.gz: %v", tbl, err)
		}
		wantRows := 3 // 1 header + 2 rows
		if tbl == 1 {
			wantRows = 4 // 1 header + 3 rows
		}
		if len(recs) != wantRows {
			t.Fatalf("tbl_%d.csv.gz has %d rows, want %d: %v", tbl, len(recs), wantRows, recs)
		}
		if !slices.Equal(recs[0], []string{"k", "v"}) {
			t.Fatalf("tbl_%d header = %v", tbl, recs[0])
		}
	}
}

func TestJSONLPipelineRotationPlainGzipAndLRUEviction(t *testing.T) {
	t.Parallel()

	for _, gz := range []bool{false, true} {
		name := "Plain"
		ext := "jsonl"
		if gz {
			name = "Gzip"
			ext = "jsonl.gz"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			p := anansi.NewJSONLPipeline(
				dir,
				anansi.WithJSONLMaxFileBytes(100),
				anansi.WithJSONLGzip(gz),
				anansi.WithJSONLMaxOpenFiles(2),
			)

			const totalRows = 10
			items := make([]rotItem, totalRows)
			for i := range totalRows {
				items[i] = rotItem{ID: int64(i + 1), Title: fmt.Sprintf("jsonl-entry-payload-%03d", i+1)}
			}
			batch, err := anansi.BuildItemBatch(anansi.OpSave, items)
			if err != nil {
				t.Fatal(err)
			}
			if err := p.WriteBatch(context.Background(), batch); err != nil {
				t.Fatalf("WriteBatch failed: %v", err)
			}

			// Also exercise LRU eviction across extra tables + RawItems mode.
			for _, extra := range []string{"aux_a", "aux_b"} {
				rawBatch := &anansi.ItemBatch{
					Table:    extra,
					Op:       anansi.OpSave,
					RowCount: 1,
					RawItems: []any{map[string]string{"src": extra}},
				}
				if err := p.WriteBatch(context.Background(), rawBatch); err != nil {
					t.Fatalf("WriteBatch %s failed: %v", extra, err)
				}
			}

			if err := p.Close(); err != nil {
				t.Fatalf("Close failed: %v", err)
			}

			// Collect and verify all rotated parts of "products".
			matches, err := filepath.Glob(filepath.Join(dir, "products*."+ext))
			if err != nil {
				t.Fatal(err)
			}
			if len(matches) < 3 {
				t.Fatalf("expected >= 3 rotated JSONL parts, got %d (%v)", len(matches), matches)
			}

			wantNames := make([]string, len(matches))
			wantNames[0] = "products." + ext
			for i := 1; i < len(matches); i++ {
				wantNames[i] = fmt.Sprintf("products.%03d.%s", i, ext)
			}

			var decoded []rotItem
			for _, fname := range wantNames {
				raw := readMaybeGzip(t, filepath.Join(dir, fname), gz)
				lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
				if len(lines) == 0 || lines[0] == "" {
					t.Fatalf("empty rotated part %s", fname)
				}
				for _, line := range lines {
					var it rotItem
					if err := json.Unmarshal([]byte(line), &it); err != nil {
						t.Fatalf("invalid JSON line in %s (%q): %v", fname, line, err)
					}
					decoded = append(decoded, it)
				}
			}
			if len(decoded) != totalRows {
				t.Fatalf("decoded %d items across parts, want %d", len(decoded), totalRows)
			}
			for i, it := range decoded {
				if it.ID != int64(i+1) {
					t.Fatalf("item %d id = %d, want %d", i, it.ID, i+1)
				}
			}

			// Verify evicted auxiliary tables are valid archives too.
			for _, extra := range []string{"aux_a", "aux_b"} {
				raw := readMaybeGzip(t, filepath.Join(dir, extra+"."+ext), gz)
				if !strings.Contains(string(raw), extra) {
					t.Fatalf("expected %q in %s.%s, got %q", extra, extra, ext, string(raw))
				}
			}
		})
	}
}

func TestPipelineRotationOversizedSingleRecord(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	// MaxFileBytes smaller than a single record must still write the record
	// without producing empty/header-only parts, then rotate on the next record.
	csvPipe := anansi.NewCSVPipeline(dir, anansi.WithCSVMaxFileBytes(10))
	b := &anansi.ItemBatch{
		Table:    "huge",
		Op:       anansi.OpSave,
		Columns:  []string{"val"},
		RowCount: 2,
		Values:   [][]any{{"a-very-long-cell-value-1", "a-very-long-cell-value-2"}},
	}
	if err := csvPipe.WriteBatch(context.Background(), b); err != nil {
		t.Fatalf("WriteBatch failed: %v", err)
	}
	if err := csvPipe.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	for i, fname := range []string{"huge.csv", "huge.001.csv"} {
		raw := readMaybeGzip(t, filepath.Join(dir, fname), false)
		recs, err := csv.NewReader(bytes.NewReader(raw)).ReadAll()
		if err != nil {
			t.Fatalf("parse %s: %v", fname, err)
		}
		if len(recs) != 2 || recs[0][0] != "val" || recs[1][0] != fmt.Sprintf("a-very-long-cell-value-%d", i+1) {
			t.Fatalf("unexpected records in %s: %v", fname, recs)
		}
	}
}

func TestPipelineRotationReopenPreservesExistingPartsGzip(t *testing.T) {
	t.Parallel()

	t.Run("CSVPipeline", func(t *testing.T) {
		dir := t.TempDir()
		p1 := anansi.NewCSVPipeline(dir, anansi.WithCSVMaxFileBytes(35), anansi.WithCSVGzip(true))

		makeBatch := func(startID, count int) *anansi.ItemBatch {
			items := make([]rotItem, count)
			for i := range count {
				items[i] = rotItem{
					ID:    int64(startID + i),
					Title: fmt.Sprintf("reopen-csv-item-%03d", startID+i),
				}
			}
			b, err := anansi.BuildItemBatch(anansi.OpSave, items)
			if err != nil {
				t.Fatal(err)
			}
			return b
		}

		// Write 3 rows so parts products.csv.gz, products.001.csv.gz, products.002.csv.gz are created.
		if err := p1.WriteBatch(context.Background(), makeBatch(1, 3)); err != nil {
			t.Fatalf("p1.WriteBatch: %v", err)
		}
		if err := p1.Close(); err != nil {
			t.Fatalf("p1.Close: %v", err)
		}

		for _, fname := range []string{"products.csv.gz", "products.001.csv.gz", "products.002.csv.gz"} {
			if _, err := os.Stat(filepath.Join(dir, fname)); err != nil {
				t.Fatalf("expected initial part %s to exist: %v", fname, err)
			}
		}
		// Snapshot raw bytes of .001 and .002 before reopen to prove they are never modified.
		orig001, err := os.ReadFile(filepath.Join(dir, "products.001.csv.gz"))
		if err != nil {
			t.Fatal(err)
		}
		orig002, err := os.ReadFile(filepath.Join(dir, "products.002.csv.gz"))
		if err != nil {
			t.Fatal(err)
		}

		// Reopen brand-new CSVPipeline on the same directory and write 2 more rows.
		p2 := anansi.NewCSVPipeline(dir, anansi.WithCSVMaxFileBytes(35), anansi.WithCSVGzip(true))
		if err := p2.WriteBatch(context.Background(), makeBatch(4, 2)); err != nil {
			t.Fatalf("p2.WriteBatch: %v", err)
		}
		if err := p2.Close(); err != nil {
			t.Fatalf("p2.Close: %v", err)
		}

		// Verify .001 and .002 are byte-for-byte untouched.
		after001, err := os.ReadFile(filepath.Join(dir, "products.001.csv.gz"))
		if err != nil {
			t.Fatal(err)
		}
		after002, err := os.ReadFile(filepath.Join(dir, "products.002.csv.gz"))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(orig001, after001) {
			t.Fatal("products.001.csv.gz was modified after reopen")
		}
		if !bytes.Equal(orig002, after002) {
			t.Fatal("products.002.csv.gz was modified after reopen")
		}

		// New rows must land starting at .003.csv.gz, every part decompresses cleanly,
		// and zero duplicate CSV headers appear mid-file.
		if _, err := os.Stat(filepath.Join(dir, "products.003.csv.gz")); err != nil {
			t.Fatalf("expected reopened rows to land in products.003.csv.gz: %v", err)
		}

		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		ordered := make([]string, len(entries))
		ordered[0] = "products.csv.gz"
		for i := 1; i < len(entries); i++ {
			ordered[i] = fmt.Sprintf("products.%03d.csv.gz", i)
		}
		var gotIDs []string
		for _, fname := range ordered {
			raw := readMaybeGzip(t, filepath.Join(dir, fname), true)
			recs, err := csv.NewReader(bytes.NewReader(raw)).ReadAll()
			if err != nil {
				t.Fatalf("parse %s: %v", fname, err)
			}
			if len(recs) < 2 || !slices.Equal(recs[0], []string{"id", "title"}) {
				t.Fatalf("invalid header/rows in %s: %v", fname, recs)
			}
			for _, row := range recs[1:] {
				if slices.Equal(row, []string{"id", "title"}) {
					t.Fatalf("duplicate CSV header mid-file in %s: %v", fname, recs)
				}
				gotIDs = append(gotIDs, row[0])
			}
		}
		if !slices.Equal(gotIDs, []string{"1", "2", "3", "4", "5"}) {
			t.Fatalf("all rows across reopened parts = %v, want [1 2 3 4 5]", gotIDs)
		}
	})

	t.Run("JSONLPipeline", func(t *testing.T) {
		dir := t.TempDir()
		p1 := anansi.NewJSONLPipeline(dir, anansi.WithJSONLMaxFileBytes(55), anansi.WithJSONLGzip(true))

		makeBatch := func(startID, count int) *anansi.ItemBatch {
			items := make([]rotItem, count)
			for i := range count {
				items[i] = rotItem{
					ID:    int64(startID + i),
					Title: fmt.Sprintf("reopen-jsonl-item-%03d", startID+i),
				}
			}
			b, err := anansi.BuildItemBatch(anansi.OpSave, items)
			if err != nil {
				t.Fatal(err)
			}
			return b
		}

		if err := p1.WriteBatch(context.Background(), makeBatch(1, 3)); err != nil {
			t.Fatalf("p1.WriteBatch: %v", err)
		}
		if err := p1.Close(); err != nil {
			t.Fatalf("p1.Close: %v", err)
		}

		for _, fname := range []string{"products.jsonl.gz", "products.001.jsonl.gz", "products.002.jsonl.gz"} {
			if _, err := os.Stat(filepath.Join(dir, fname)); err != nil {
				t.Fatalf("expected initial part %s to exist: %v", fname, err)
			}
		}
		orig001, err := os.ReadFile(filepath.Join(dir, "products.001.jsonl.gz"))
		if err != nil {
			t.Fatal(err)
		}
		orig002, err := os.ReadFile(filepath.Join(dir, "products.002.jsonl.gz"))
		if err != nil {
			t.Fatal(err)
		}

		p2 := anansi.NewJSONLPipeline(dir, anansi.WithJSONLMaxFileBytes(55), anansi.WithJSONLGzip(true))
		if err := p2.WriteBatch(context.Background(), makeBatch(4, 2)); err != nil {
			t.Fatalf("p2.WriteBatch: %v", err)
		}
		if err := p2.Close(); err != nil {
			t.Fatalf("p2.Close: %v", err)
		}

		after001, err := os.ReadFile(filepath.Join(dir, "products.001.jsonl.gz"))
		if err != nil {
			t.Fatal(err)
		}
		after002, err := os.ReadFile(filepath.Join(dir, "products.002.jsonl.gz"))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(orig001, after001) {
			t.Fatal("products.001.jsonl.gz was modified after reopen")
		}
		if !bytes.Equal(orig002, after002) {
			t.Fatal("products.002.jsonl.gz was modified after reopen")
		}
		if _, err := os.Stat(filepath.Join(dir, "products.003.jsonl.gz")); err != nil {
			t.Fatalf("expected reopened rows to land in products.003.jsonl.gz: %v", err)
		}

		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		ordered := make([]string, len(entries))
		ordered[0] = "products.jsonl.gz"
		for i := 1; i < len(entries); i++ {
			ordered[i] = fmt.Sprintf("products.%03d.jsonl.gz", i)
		}
		var gotIDs []int64
		for _, fname := range ordered {
			raw := readMaybeGzip(t, filepath.Join(dir, fname), true)
			lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
			for _, line := range lines {
				var it rotItem
				if err := json.Unmarshal([]byte(line), &it); err != nil {
					t.Fatalf("invalid JSON in %s (%q): %v", fname, line, err)
				}
				gotIDs = append(gotIDs, it.ID)
			}
		}
		if !slices.Equal(gotIDs, []int64{1, 2, 3, 4, 5}) {
			t.Fatalf("all JSONL IDs across reopened parts = %v, want [1 2 3 4 5]", gotIDs)
		}
	})

	t.Run("RotateSkipsPreExistingNonEmptyPart", func(t *testing.T) {
		dir := t.TempDir()
		p := anansi.NewCSVPipeline(dir, anansi.WithCSVMaxFileBytes(20))
		b1 := &anansi.ItemBatch{
			Table:    "skip",
			Op:       anansi.OpSave,
			Columns:  []string{"v"},
			RowCount: 1,
			Values:   [][]any{{"row-0-long-enough-to-fill"}},
		}
		if err := p.WriteBatch(context.Background(), b1); err != nil {
			t.Fatal(err)
		}
		// Pre-create a non-empty skip.001.csv on disk before rotation triggers.
		sentinel := []byte("v\npreexisting-sentinel\n")
		if err := os.WriteFile(filepath.Join(dir, "skip.001.csv"), sentinel, 0o644); err != nil {
			t.Fatal(err)
		}
		b2 := &anansi.ItemBatch{
			Table:    "skip",
			Op:       anansi.OpSave,
			Columns:  []string{"v"},
			RowCount: 1,
			Values:   [][]any{{"row-1-lands-in-002"}},
		}
		if err := p.WriteBatch(context.Background(), b2); err != nil {
			t.Fatal(err)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}

		got001, err := os.ReadFile(filepath.Join(dir, "skip.001.csv"))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got001, sentinel) {
			t.Fatalf("skip.001.csv was corrupted: got %q, want %q", got001, sentinel)
		}
		got002, err := os.ReadFile(filepath.Join(dir, "skip.002.csv"))
		if err != nil {
			t.Fatalf("expected rotation to skip to skip.002.csv: %v", err)
		}
		recs, err := csv.NewReader(bytes.NewReader(got002)).ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		if len(recs) != 2 || recs[0][0] != "v" || recs[1][0] != "row-1-lands-in-002" {
			t.Fatalf("unexpected skip.002.csv records: %v", recs)
		}
	})
}
