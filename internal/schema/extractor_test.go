package schema_test

import (
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/internal/schema"
)

type productItem struct {
	ID        int64     `anansi:"id,unique"`
	SKU       string    `anansi:"sku,unique"`
	Title     string    `anansi:"title,update"`
	Price     float64   `anansi:"price,update"`
	CreatedAt time.Time `anansi:"created_at"`
	Ignored   string    `anansi:"-"`
	secret    string
}

func (productItem) TableName() string { return "products" }

type defaultNamedItem struct {
	UserID     int64
	HTTPStatus int
	Active     bool
	Note       string
}

type embeddedBase struct {
	BaseID int64 `anansi:"base_id,unique"`
	Shadow string
}

type embeddedChild struct {
	embeddedBase
	Shadow string `anansi:"shadow_col,update"`
}

type ptrTableItem struct {
	ID   int64 `anansi:"id,unique"`
	Name string
}

func (*ptrTableItem) TableName() string { return "ptr_items" }

func TestCompileAndExtractValueAndPointerSlices(t *testing.T) {
	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	items := []productItem{
		{ID: 1, SKU: "A-1", Title: "Alpha", Price: 19.5, CreatedAt: now, Ignored: "skip", secret: "hidden"},
		{ID: 2, SKU: "B-2", Title: "Beta", Price: 29.0, CreatedAt: now.Add(time.Minute), Ignored: "skip2"},
	}

	batch, err := schema.Extract(items)
	if err != nil {
		t.Fatalf("Extract value slice failed: %v", err)
	}
	if batch.Table != "products" {
		t.Fatalf("Table = %q, want %q", batch.Table, "products")
	}
	wantCols := []string{"id", "sku", "title", "price", "created_at"}
	if !slices.Equal(batch.Columns, wantCols) {
		t.Fatalf("Columns = %v, want %v", batch.Columns, wantCols)
	}
	wantUnique := []string{"id", "sku"}
	if !slices.Equal(batch.UniqueKeys, wantUnique) {
		t.Fatalf("UniqueKeys = %v, want %v", batch.UniqueKeys, wantUnique)
	}
	wantUpdate := []string{"title", "price"}
	if !slices.Equal(batch.UpdateCols, wantUpdate) {
		t.Fatalf("UpdateCols = %v, want %v", batch.UpdateCols, wantUpdate)
	}
	if batch.RowCount != 2 || len(batch.Values) != len(wantCols) || len(batch.RawItems) != 2 {
		t.Fatalf("unexpected batch shape: rows=%d vals=%d raw=%d", batch.RowCount, len(batch.Values), len(batch.RawItems))
	}
	if batch.Values[0][0] != int64(1) || batch.Values[0][1] != int64(2) {
		t.Fatalf("id column mismatch: %v", batch.Values[0])
	}
	if batch.Values[2][0] != "Alpha" || batch.Values[2][1] != "Beta" {
		t.Fatalf("title column mismatch: %v", batch.Values[2])
	}

	// Pointer slice.
	ptrItems := []*productItem{&items[0], &items[1]}
	ptrBatch, err := schema.Extract(ptrItems)
	if err != nil {
		t.Fatalf("Extract pointer slice failed: %v", err)
	}
	if ptrBatch.Table != "products" || ptrBatch.RowCount != 2 || ptrBatch.Values[1][1] != "B-2" {
		t.Fatalf("unexpected pointer batch: %+v", ptrBatch)
	}

	// Untyped []any mixing value and pointer of same struct type.
	anyBatch, err := schema.ExtractAny([]any{items[0], &items[1]})
	if err != nil {
		t.Fatalf("ExtractAny failed: %v", err)
	}
	if anyBatch.RowCount != 2 || anyBatch.Values[2][1] != "Beta" {
		t.Fatalf("unexpected anyBatch: %+v", anyBatch)
	}

	// Pointer-receiver TableNamer.
	pBatch, err := schema.Extract([]ptrTableItem{{ID: 9, Name: "p"}})
	if err != nil {
		t.Fatalf("Extract ptrTableItem failed: %v", err)
	}
	if pBatch.Table != "ptr_items" {
		t.Fatalf("ptrTableItem Table = %q, want %q", pBatch.Table, "ptr_items")
	}
}

func TestSnakeCaseAndEmbeddedStruct(t *testing.T) {
	b, err := schema.Extract([]defaultNamedItem{{UserID: 7, HTTPStatus: 200, Active: true, Note: "ok"}})
	if err != nil {
		t.Fatalf("Extract defaultNamedItem failed: %v", err)
	}
	if b.Table != "default_named_item" {
		t.Fatalf("Table = %q, want default_named_item", b.Table)
	}
	wantCols := []string{"user_id", "http_status", "active", "note"}
	if !slices.Equal(b.Columns, wantCols) {
		t.Fatalf("Columns = %v, want %v", b.Columns, wantCols)
	}
	if len(b.UniqueKeys) != 0 {
		t.Fatalf("expected no unique keys, got %v", b.UniqueKeys)
	}
	if !slices.Equal(b.UpdateCols, wantCols) {
		t.Fatalf("UpdateCols = %v, want %v", b.UpdateCols, wantCols)
	}

	eb, err := schema.Extract([]embeddedChild{{embeddedBase: embeddedBase{BaseID: 42, Shadow: "inner"}, Shadow: "outer"}})
	if err != nil {
		t.Fatalf("Extract embeddedChild failed: %v", err)
	}
	wantEmbCols := []string{"shadow_col", "base_id"}
	if !slices.Equal(eb.Columns, wantEmbCols) {
		t.Fatalf("embedded Columns = %v, want %v", eb.Columns, wantEmbCols)
	}
	if eb.Values[0][0] != "outer" || eb.Values[1][0] != int64(42) {
		t.Fatalf("embedded Values = %v, want [outer 42]", eb.Values)
	}
}

func TestRejectsInvalidTypesAndNilItems(t *testing.T) {
	if _, err := schema.Compile(nil); err == nil {
		t.Fatal("expected error compiling nil type")
	}
	if _, err := schema.Compile(reflect.TypeFor[int]()); err == nil {
		t.Fatal("expected error compiling int")
	}
	if _, err := schema.Compile(reflect.TypeFor[map[string]any]()); err == nil {
		t.Fatal("expected error compiling map")
	}
	if _, err := schema.Extract([]string{"not-a-struct"}); err == nil {
		t.Fatal("expected error extracting []string")
	}
	if _, err := schema.Extract([]*productItem{nil}); err == nil {
		t.Fatal("expected error for nil pointer in slice")
	}
	if _, err := schema.ExtractAny(nil); err == nil {
		t.Fatal("expected error for empty []any")
	}
	if _, err := schema.ExtractAny([]any{productItem{ID: 1}, defaultNamedItem{UserID: 1}}); err == nil {
		t.Fatal("expected error for mismatched struct types in []any")
	}
	if _, err := schema.Fingerprint("not-a-struct"); err == nil {
		t.Fatal("expected error fingerprinting non-struct")
	}
	var nilPtr *productItem
	if _, err := schema.Fingerprint(nilPtr); err == nil {
		t.Fatal("expected error fingerprinting nil pointer")
	}
}

func TestFingerprintDeterminism(t *testing.T) {
	// With UniqueKeys: non-unique fields must NOT affect fingerprint.
	a := productItem{ID: 10, SKU: "SKU-1", Title: "Title A", Price: 1.0}
	b := productItem{ID: 10, SKU: "SKU-1", Title: "Title B", Price: 99.0}
	c := productItem{ID: 10, SKU: "SKU-2", Title: "Title A", Price: 1.0}

	fpA, err := schema.Fingerprint(a)
	if err != nil {
		t.Fatalf("Fingerprint(a) error: %v", err)
	}
	if !strings.HasPrefix(fpA, "fp1:") || len(fpA) != len("fp1:")+64 {
		t.Fatalf("unexpected fingerprint format: %q", fpA)
	}
	fpAPtr, err := schema.Fingerprint(&a)
	if err != nil {
		t.Fatalf("Fingerprint(&a) error: %v", err)
	}
	if fpA != fpAPtr {
		t.Fatalf("value and pointer fingerprints differ: %q vs %q", fpA, fpAPtr)
	}
	fpB, err := schema.Fingerprint(b)
	if err != nil {
		t.Fatalf("Fingerprint(b) error: %v", err)
	}
	if fpA != fpB {
		t.Fatalf("items with same UniqueKeys must produce identical fingerprint: %q != %q", fpA, fpB)
	}
	fpC, err := schema.Fingerprint(c)
	if err != nil {
		t.Fatalf("Fingerprint(c) error: %v", err)
	}
	if fpA == fpC {
		t.Fatal("items with different UniqueKeys must produce different fingerprints")
	}

	// Without UniqueKeys: uses all non-zero columns.
	d1 := defaultNamedItem{UserID: 1, Note: "hello"}
	d2 := defaultNamedItem{UserID: 1, Note: "hello"}
	d3 := defaultNamedItem{UserID: 1, Note: "hello", Active: true}

	fpD1, err := schema.Fingerprint(d1)
	if err != nil {
		t.Fatalf("Fingerprint(d1) error: %v", err)
	}
	fpD2, err := schema.Fingerprint(d2)
	if err != nil {
		t.Fatalf("Fingerprint(d2) error: %v", err)
	}
	fpD3, err := schema.Fingerprint(d3)
	if err != nil {
		t.Fatalf("Fingerprint(d3) error: %v", err)
	}
	if fpD1 != fpD2 {
		t.Fatalf("identical items must match: %q != %q", fpD1, fpD2)
	}
	if fpD1 == fpD3 {
		t.Fatal("changing non-zero field must change fingerprint when no UniqueKeys")
	}
}

func TestSchemaCacheConcurrentCompile(t *testing.T) {
	var wg sync.WaitGroup
	schemas := make([]*schema.Schema, 16)
	for i := range 16 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			s, err := schema.Compile(reflect.TypeFor[productItem]())
			if err != nil {
				t.Errorf("Compile error: %v", err)
				return
			}
			schemas[idx] = s
		}(i)
	}
	wg.Wait()
	for i := 1; i < len(schemas); i++ {
		if schemas[i] != schemas[0] {
			t.Fatal("expected cached schema pointer to be identical across goroutines")
		}
	}
}

func BenchmarkSchemaExtract(b *testing.B) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	items := make([]productItem, 100)
	for i := range items {
		items[i] = productItem{
			ID:        int64(i + 1),
			SKU:       "SKU-BENCH",
			Title:     "Benchmark Product Item",
			Price:     49.99,
			CreatedAt: now,
		}
	}
	// Warm up schema cache.
	if _, err := schema.Extract(items); err != nil {
		b.Fatal(err)
	}

	b.Run("TypedBatch100", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			batch, err := schema.Extract(items)
			if err != nil || batch.RowCount != 100 {
				b.Fatalf("unexpected result: batch=%v err=%v", batch, err)
			}
		}
	})

	anyItems := make([]any, len(items))
	for i := range items {
		anyItems[i] = &items[i]
	}
	b.Run("AnyPtrBatch100", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			batch, err := schema.ExtractAny(anyItems)
			if err != nil || batch.RowCount != 100 {
				b.Fatalf("unexpected result: batch=%v err=%v", batch, err)
			}
		}
	})

	b.Run("Fingerprint", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := schema.Fingerprint(&items[0]); err != nil {
				b.Fatal(err)
			}
		}
	})
}
