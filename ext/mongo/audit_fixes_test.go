package mongo

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
)

// P0-3: ConflictIgnore with WithOrdered(true) must execute unordered on keyed
// OpSave so an E11000 collision at index 0 never drops trailing operations.
func TestMongoPipeline_P0_3_ConflictIgnoreForcesUnorderedKeyed(t *testing.T) {
	ctx := context.Background()
	batch := &anansi.ItemBatch{
		Table:      "items",
		Op:         anansi.OpSave,
		Columns:    []string{"sku", "title"},
		UniqueKeys: []string{"sku"},
		RowCount:   3,
		Values: [][]any{
			{"sku-1", "sku-2", "sku-3"},
			{"One", "Two", "Three"},
		},
	}

	t.Run("keyed ConflictIgnore forces Ordered=false even when WithOrdered(true)", func(t *testing.T) {
		db := &fakeDatabase{
			bulkErrFn: func(int, []mongodrv.WriteModel) error {
				return mongodrv.BulkWriteException{
					WriteErrors: []mongodrv.BulkWriteError{
						{WriteError: mongodrv.WriteError{Index: 0, Code: 11000, Message: "E11000 dup"}},
					},
				}
			},
		}
		pipe := mustNewFakePipeline(t, db, WithConflictPolicy(ConflictIgnore), WithOrdered(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		if len(db.bulkCalls) != 1 {
			t.Fatalf("bulkCalls = %d, want 1", len(db.bulkCalls))
		}
		if db.bulkCalls[0].opts.Ordered == nil || *db.bulkCalls[0].opts.Ordered {
			t.Fatalf("Ordered = %v, want false for ConflictIgnore", db.bulkCalls[0].opts.Ordered)
		}
	})

	t.Run("keyed ConflictUpsert and OpUpdate still honor WithOrdered(true)", func(t *testing.T) {
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithConflictPolicy(ConflictUpsert), WithOrdered(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("OpSave Upsert: %v", err)
		}
		if db.bulkCalls[0].opts.Ordered == nil || !*db.bulkCalls[0].opts.Ordered {
			t.Fatalf("Upsert Ordered = %v, want true", db.bulkCalls[0].opts.Ordered)
		}

		updBatch := &anansi.ItemBatch{
			Table:      "items",
			Op:         anansi.OpUpdate,
			Columns:    []string{"sku", "title"},
			UniqueKeys: []string{"sku"},
			UpdateCols: []string{"title"},
			RowCount:   1,
			Values:     [][]any{{"sku-1"}, {"Updated"}},
		}
		if err := pipe.WriteBatch(ctx, updBatch); err != nil {
			t.Fatalf("OpUpdate: %v", err)
		}
		if db.bulkCalls[1].opts.Ordered == nil || !*db.bulkCalls[1].opts.Ordered {
			t.Fatalf("OpUpdate Ordered = %v, want true", db.bulkCalls[1].opts.Ordered)
		}
	})
}

// P0-4: WithUseRawItems(true) honors anansi:"-" exclusions, validates all BSON
// keys recursively, and translates standard anansi tags + snake_case field names.
func TestMongoPipeline_P0_4_UseRawItemsSecurityAndAnansiTags(t *testing.T) {
	ctx := context.Background()

	type embeddedMeta struct {
		SourceHost string `anansi:"source_host"`
	}
	type anansiOnlyProduct struct {
		embeddedMeta
		ProductSKU   string  `anansi:"product_sku,unique"`
		UnitPrice    float64 // untagged multi-word -> unit_price
		SecretToken  string  `anansi:"-"`
		SecretTagged string  `anansi:"-" bson:"secret_tagged"`
	}

	t.Run("strips anansi:- fields and translates anansi/snake_case names on keyed and keyless OpSave", func(t *testing.T) {
		item := anansiOnlyProduct{
			embeddedMeta: embeddedMeta{SourceHost: "shop.test"},
			ProductSKU:   "SKU-42",
			UnitPrice:    19.95,
			SecretToken:  "SUPER_SECRET_TOKEN",
			SecretTagged: "ALSO_SECRET",
		}

		// Keyed OpSave via anansi.BuildItemBatch (standard anansi workflow).
		keyedBatch, err := anansi.BuildItemBatch(anansi.OpSave, []anansiOnlyProduct{item})
		if err != nil {
			t.Fatalf("BuildItemBatch: %v", err)
		}
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, keyedBatch); err != nil {
			t.Fatalf("keyed WriteBatch: %v", err)
		}
		um := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		wantFilter := bson.D{{Key: "product_sku", Value: "SKU-42"}}
		if !reflect.DeepEqual(um.Filter, wantFilter) {
			t.Fatalf("Filter = %#v, want %#v", um.Filter, wantFilter)
		}
		rawUpdate, err := bson.Marshal(um.Update)
		if err != nil {
			t.Fatalf("bson.Marshal(Update): %v", err)
		}
		if containsBytes(rawUpdate, "SUPER_SECRET_TOKEN") || containsBytes(rawUpdate, "ALSO_SECRET") ||
			containsBytes(rawUpdate, "secret_token") || containsBytes(rawUpdate, "secret_tagged") {
			t.Fatalf("excluded anansi:\"-\" field leaked into BSON update: %#v", um.Update)
		}
		wantUpdate := bson.D{
			{Key: "$set", Value: bson.D{
				{Key: "unit_price", Value: 19.95},
				{Key: "source_host", Value: "shop.test"},
			}},
			{Key: "$setOnInsert", Value: bson.D{
				{Key: "product_sku", Value: "SKU-42"},
			}},
		}
		if !reflect.DeepEqual(um.Update, wantUpdate) {
			t.Fatalf("Update = %#v, want %#v", um.Update, wantUpdate)
		}

		// Keyless OpSave also strips anansi:"-" and uses anansi/snake_case names.
		keylessBatch := &anansi.ItemBatch{
			Table:    "raw_items",
			Op:       anansi.OpSave,
			RowCount: 1,
			RawItems: []any{item},
		}
		if err := pipe.WriteBatch(ctx, keylessBatch); err != nil {
			t.Fatalf("keyless WriteBatch: %v", err)
		}
		im := db.bulkCalls[1].models[0].(*mongodrv.InsertOneModel)
		wantDoc := bson.D{
			{Key: "product_sku", Value: "SKU-42"},
			{Key: "unit_price", Value: 19.95},
			{Key: "source_host", Value: "shop.test"},
		}
		if got := mustBSONDoc(t, im.Document); !reflect.DeepEqual(got, wantDoc) {
			t.Fatalf("InsertOne Document = %#v, want %#v", got, wantDoc)
		}
	})

	t.Run("rejects malicious BSON keys and invalid UpdateCols in RawItems", func(t *testing.T) {
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true))
		defer pipe.Close()

		badBatches := []struct {
			name  string
			batch *anansi.ItemBatch
		}{
			{
				name: "top-level $-operator key in map",
				batch: &anansi.ItemBatch{
					Table:    "items",
					Op:       anansi.OpSave,
					RowCount: 1,
					RawItems: []any{map[string]any{"$set": "evil"}},
				},
			},
			{
				name: "nested $-operator key in map",
				batch: &anansi.ItemBatch{
					Table:    "items",
					Op:       anansi.OpSave,
					RowCount: 1,
					RawItems: []any{map[string]any{"meta": map[string]any{"$gt": 1}}},
				},
			},
			{
				name: "NUL byte key in bson.D",
				batch: &anansi.ItemBatch{
					Table:      "items",
					Op:         anansi.OpSave,
					UniqueKeys: []string{"id"},
					RowCount:   1,
					RawItems:   []any{bson.D{{Key: "id", Value: 1}, {Key: "bad\x00key", Value: "x"}}},
				},
			},
			{
				name: "malformed dot key in bson.D",
				batch: &anansi.ItemBatch{
					Table:    "items",
					Op:       anansi.OpSave,
					RowCount: 1,
					RawItems: []any{bson.D{{Key: "a..b", Value: 1}}},
				},
			},
			{
				name: "invalid UpdateCols in raw mode",
				batch: &anansi.ItemBatch{
					Table:      "items",
					Op:         anansi.OpSave,
					UniqueKeys: []string{"id"},
					UpdateCols: []string{"$where"},
					RowCount:   1,
					RawItems:   []any{bson.D{{Key: "id", Value: 1}, {Key: "name", Value: "ok"}}},
				},
			},
		}

		for _, tc := range badBatches {
			if err := pipe.WriteBatch(ctx, tc.batch); !errors.Is(err, ErrInvalidFieldName) {
				t.Errorf("%s: err = %v, want ErrInvalidFieldName", tc.name, err)
			}
		}
		if len(db.bulkCalls) != 0 {
			t.Fatalf("expected 0 bulkCalls for rejected batches, got %d", len(db.bulkCalls))
		}
	})
}

// P1-3: OpSave (ConflictUpsert) honors batch.UpdateCols in both columnar and
// raw modes so immutable/insert-only columns go into $setOnInsert instead of $set.
func TestMongoPipeline_P1_3_OpSaveHonorsUpdateCols(t *testing.T) {
	ctx := context.Background()
	created := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)

	type product struct {
		SKU       string    `anansi:"sku,unique"`
		Price     float64   `anansi:"price,update"`
		CreatedAt time.Time `anansi:"created_at"`
	}

	batch, err := anansi.BuildItemBatch(anansi.OpSave, []product{
		{SKU: "SKU-1", Price: 29.99, CreatedAt: created},
	})
	if err != nil {
		t.Fatalf("BuildItemBatch: %v", err)
	}

	for _, useRaw := range []bool{false, true} {
		mode := "columnar"
		if useRaw {
			mode = "raw"
		}
		t.Run(mode, func(t *testing.T) {
			db := &fakeDatabase{}
			pipe := mustNewFakePipeline(t, db, WithUseRawItems(useRaw))
			defer pipe.Close()

			if err := pipe.WriteBatch(ctx, batch); err != nil {
				t.Fatalf("WriteBatch: %v", err)
			}
			um := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
			upd := mustBSONDoc(t, um.Update)
			if len(upd) != 2 || upd[0].Key != "$set" || upd[1].Key != "$setOnInsert" {
				t.Fatalf("Update = %#v, want $set + $setOnInsert", upd)
			}
			wantSet := bson.D{{Key: "price", Value: 29.99}}
			if !reflect.DeepEqual(upd[0].Value, wantSet) {
				t.Fatalf("$set = %#v, want %#v", upd[0].Value, wantSet)
			}
			insDoc := upd[1].Value.(bson.D)
			if len(insDoc) != 2 || insDoc[0].Key != "sku" || insDoc[0].Value != "SKU-1" || insDoc[1].Key != "created_at" {
				t.Fatalf("$setOnInsert = %#v, want [sku, created_at]", insDoc)
			}
		})
	}

	t.Run("UpdateCols containing only unique keys emits $setOnInsert only (no empty $set)", func(t *testing.T) {
		b := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpSave,
			Columns:    []string{"sku", "created_at"},
			UniqueKeys: []string{"sku"},
			UpdateCols: []string{"sku"},
			RowCount:   1,
			Values:     [][]any{{"SKU-1"}, {created}},
		}
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db)
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, b); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		um := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		want := bson.D{{Key: "$setOnInsert", Value: bson.D{
			{Key: "sku", Value: "SKU-1"},
			{Key: "created_at", Value: created},
		}}}
		if got := mustBSONDoc(t, um.Update); !reflect.DeepEqual(got, want) {
			t.Fatalf("Update = %#v, want %#v", got, want)
		}
	})
}

// P1-4: Prevent MongoDB Error 40 (ConflictingUpdateOperators) on dotted
// UniqueKeys / UpdateCols with WithUseRawItems(true) and overlapping paths.
func TestMongoPipeline_P1_4_DottedPathsNoConflictingOperators(t *testing.T) {
	ctx := context.Background()

	t.Run("raw dotted UniqueKey flattens parent subdoc to avoid Error 40", func(t *testing.T) {
		type nestedDoc struct {
			Meta struct {
				SKU   string `bson:"sku"`
				Label string `bson:"label"`
			} `bson:"meta"`
			Title string `bson:"title"`
		}
		var item nestedDoc
		item.Meta.SKU = "nested-42"
		item.Meta.Label = "featured"
		item.Title = "Widget"

		batch := &anansi.ItemBatch{
			Table:      "catalog",
			Op:         anansi.OpSave,
			UniqueKeys: []string{"meta.sku"},
			RowCount:   1,
			RawItems:   []any{item},
		}
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		um := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		wantFilter := bson.D{{Key: "meta.sku", Value: "nested-42"}}
		wantUpdate := bson.D{
			{Key: "$set", Value: bson.D{
				{Key: "meta.label", Value: "featured"},
				{Key: "title", Value: "Widget"},
			}},
			{Key: "$setOnInsert", Value: bson.D{
				{Key: "meta.sku", Value: "nested-42"},
			}},
		}
		if !reflect.DeepEqual(um.Filter, wantFilter) {
			t.Fatalf("Filter = %#v, want %#v", um.Filter, wantFilter)
		}
		if !reflect.DeepEqual(um.Update, wantUpdate) {
			t.Fatalf("Update = %#v, want %#v", um.Update, wantUpdate)
		}
	})

	t.Run("raw composite _id dotted UniqueKey avoids Error 40 and Error 66", func(t *testing.T) {
		type compositeIDDoc struct {
			ID struct {
				Tenant string `bson:"tenant"`
				Seq    int64  `bson:"seq"`
			} `bson:"_id"`
			Title string `bson:"title"`
		}
		var item compositeIDDoc
		item.ID.Tenant = "acme"
		item.ID.Seq = 7
		item.Title = "Doc"

		for _, policy := range []ConflictPolicy{ConflictUpsert, ConflictIgnore} {
			db := &fakeDatabase{}
			pipe := mustNewFakePipeline(t, db, WithUseRawItems(true), WithConflictPolicy(policy))
			batch := &anansi.ItemBatch{
				Table:      "docs",
				Op:         anansi.OpSave,
				UniqueKeys: []string{"_id.tenant"},
				RowCount:   1,
				RawItems:   []any{item},
			}
			if err := pipe.WriteBatch(ctx, batch); err != nil {
				t.Fatalf("policy=%s WriteBatch: %v", policy, err)
			}
			um := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
			upd := um.Update.(bson.D)
			for _, op := range upd {
				sub := op.Value.(bson.D)
				for _, e := range sub {
					if e.Key == "_id" {
						t.Fatalf("policy=%s emitted parent _id alongside _id.tenant Filter (Error 40): %#v", policy, upd)
					}
					if op.Key == "$set" && isIDField(e.Key) {
						t.Fatalf("policy=%s emitted %q in $set (Error 66): %#v", policy, e.Key, upd)
					}
				}
			}
			_ = pipe.Close()
		}
	})

	t.Run("rejects overlapping ancestor/descendant field paths in columnar and raw modes", func(t *testing.T) {
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true))
		defer pipe.Close()

		cases := []*anansi.ItemBatch{
			{
				Table:      "docs",
				Op:         anansi.OpSave,
				Columns:    []string{"meta", "meta.slug"},
				UniqueKeys: []string{"meta.slug"},
				RowCount:   1,
				Values:     [][]any{{bson.D{{Key: "slug", Value: "a"}}}, {"a"}},
			},
			{
				Table:      "docs",
				Op:         anansi.OpSave,
				Columns:    []string{"_id", "_id.tenant", "title"},
				UniqueKeys: []string{"_id.tenant"},
				RowCount:   1,
				Values:     [][]any{{bson.D{}}, {"acme"}, {"T"}},
			},
			{
				Table:      "docs",
				Op:         anansi.OpSave,
				UniqueKeys: []string{"meta.sku"},
				UpdateCols: []string{"meta"},
				RowCount:   1,
				RawItems:   []any{bson.D{{Key: "meta", Value: bson.D{{Key: "sku", Value: "1"}}}}},
			},
			{
				Table:    "docs",
				Op:       anansi.OpSave,
				RowCount: 1,
				RawItems: []any{bson.D{
					{Key: "meta", Value: bson.D{{Key: "sku", Value: "1"}}},
					{Key: "meta.sku", Value: "2"},
				}},
			},
		}
		for i, b := range cases {
			if err := pipe.WriteBatch(ctx, b); !errors.Is(err, ErrInvalidFieldName) {
				t.Errorf("case %d err = %v, want ErrInvalidFieldName", i, err)
			}
		}
	})
}

// P2-1: Explicit scalar _id primary keys (0, "", false) must NEVER be stripped
// on keyed OpSave, while nil / zero ObjectID / custom [12]byte zero IDs are omitted.
func TestMongoPipeline_P2_1_PreservesScalarZeroIDs(t *testing.T) {
	ctx := context.Background()

	type customOID [12]byte
	var nilIntPtr *int64

	batch := &anansi.ItemBatch{
		Table:      "blocks",
		Op:         anansi.OpSave,
		Columns:    []string{"_id", "hash", "label"},
		UniqueKeys: []string{"hash"},
		RowCount:   6,
		Values: [][]any{
			{int64(0), "", false, nil, nilIntPtr, customOID{}},
			{"h0", "h1", "h2", "h3", "h4", "h5"},
			{"genesis", "empty-str", "bool-false", "nil", "nil-ptr", "zero-oid12"},
		},
	}

	for _, policy := range []ConflictPolicy{ConflictUpsert, ConflictIgnore} {
		t.Run(policy.String(), func(t *testing.T) {
			db := &fakeDatabase{}
			pipe := mustNewFakePipeline(t, db, WithConflictPolicy(policy))
			defer pipe.Close()

			if err := pipe.WriteBatch(ctx, batch); err != nil {
				t.Fatalf("WriteBatch: %v", err)
			}
			models := db.bulkCalls[0].models
			wantPreserved := []any{int64(0), "", false}
			for i, wantID := range wantPreserved {
				um := models[i].(*mongodrv.UpdateOneModel)
				insDoc := findUpdateOpDoc(t, mustBSONDoc(t, um.Update), "$setOnInsert")
				gotID, ok := lookupBSONPath(insDoc, "_id")
				if !ok || !reflect.DeepEqual(gotID, wantID) {
					t.Fatalf("row %d $setOnInsert _id = (%#v, %v), want (%#v, true)", i, gotID, ok, wantID)
				}
			}
			for _, i := range []int{3, 4, 5} {
				um := models[i].(*mongodrv.UpdateOneModel)
				insDoc := findUpdateOpDoc(t, mustBSONDoc(t, um.Update), "$setOnInsert")
				if gotID, ok := lookupBSONPath(insDoc, "_id"); ok {
					t.Fatalf("row %d expected auto-ID omitted, got _id=%#v", i, gotID)
				}
			}
		})
	}
}

// P2-2: WithAutoEnsureUniqueIndex(true) handles MongoDB Error 85
// (IndexOptionsConflict) cleanly when an equivalent unique index already exists
// under a custom name, and rejects non-unique or partial conflicting indexes.
func TestMongoPipeline_P2_2_EnsureUniqueIndexError85Handling(t *testing.T) {
	ctx := context.Background()
	err85 := mongodrv.CommandError{Code: 85, Name: "IndexOptionsConflict", Message: "Index already exists with a different name: uq_products_sku"}

	batch := &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpSave,
		Columns:    []string{"tenant", "sku", "title"},
		UniqueKeys: []string{"tenant", "sku"},
		RowCount:   1,
		Values:     [][]any{{"acme"}, {"sku-1"}, {"Widget"}},
	}

	t.Run("accepts and caches equivalent custom-named unique index on Error 85 concurrently", func(t *testing.T) {
		db := &fakeDatabase{
			indexErrFn: func(int, mongodrv.IndexModel) error { return err85 },
			indexSpecs: []bson.D{
				{
					{Key: "name", Value: "_id_"},
					{Key: "key", Value: bson.D{{Key: "_id", Value: int32(1)}}},
				},
				{
					{Key: "name", Value: "uq_products_tenant_sku"},
					{Key: "unique", Value: true},
					{Key: "key", Value: bson.D{{Key: "tenant", Value: int32(1)}, {Key: "sku", Value: float64(1)}}},
				},
			},
		}
		pipe := mustNewFakePipeline(t, db, WithAutoEnsureUniqueIndex(true))
		defer pipe.Close()

		name, err := pipe.EnsureUniqueIndex(ctx, "products", []string{"tenant", "sku"})
		if err != nil {
			t.Fatalf("EnsureUniqueIndex: %v", err)
		}
		if name != "uq_products_tenant_sku" {
			t.Fatalf("index name = %q, want %q", name, "uq_products_tenant_sku")
		}

		// Concurrent WriteBatch calls succeed and reuse cached index check.
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if err := pipe.WriteBatch(ctx, batch); err != nil {
					t.Errorf("concurrent WriteBatch: %v", err)
				}
			})
		}
		wg.Wait()
	})

	t.Run("rejects Error 85 when existing index is non-unique, partial, or different key order", func(t *testing.T) {
		cases := []struct {
			name  string
			specs []bson.D
		}{
			{
				name: "non-unique index",
				specs: []bson.D{
					{
						{Key: "name", Value: "idx_non_unique"},
						{Key: "key", Value: bson.D{{Key: "tenant", Value: int32(1)}, {Key: "sku", Value: int32(1)}}},
					},
				},
			},
			{
				name: "partial unique index",
				specs: []bson.D{
					{
						{Key: "name", Value: "idx_partial"},
						{Key: "unique", Value: true},
						{Key: "partialFilterExpression", Value: bson.D{{Key: "active", Value: true}}},
						{Key: "key", Value: bson.D{{Key: "tenant", Value: int32(1)}, {Key: "sku", Value: int32(1)}}},
					},
				},
			},
			{
				name: "reversed key order",
				specs: []bson.D{
					{
						{Key: "name", Value: "idx_reversed"},
						{Key: "unique", Value: true},
						{Key: "key", Value: bson.D{{Key: "sku", Value: int32(1)}, {Key: "tenant", Value: int32(1)}}},
					},
				},
			},
		}

		for _, tc := range cases {
			db := &fakeDatabase{
				indexErrFn: func(int, mongodrv.IndexModel) error { return err85 },
				indexSpecs: tc.specs,
			}
			pipe := mustNewFakePipeline(t, db, WithAutoEnsureUniqueIndex(true))
			if err := pipe.WriteBatch(ctx, batch); err == nil {
				t.Errorf("%s: expected Error 85 to propagate", tc.name)
			}
			_ = pipe.Close()
		}
	})
}

func mustBSONDoc(t *testing.T, v any) bson.D {
	t.Helper()
	switch d := v.(type) {
	case bson.D:
		return normalizeBSONDoc(d)
	case *bson.D:
		if d == nil {
			t.Fatalf("nil *bson.D")
		}
		return normalizeBSONDoc(*d)
	default:
		t.Fatalf("expected bson.D or *bson.D, got %T", v)
		return nil
	}
}

func normalizeBSONDoc(d bson.D) bson.D {
	out := make(bson.D, len(d))
	for i, e := range d {
		switch sub := e.Value.(type) {
		case bson.D:
			out[i] = bson.E{Key: e.Key, Value: normalizeBSONDoc(sub)}
		case *bson.D:
			if sub != nil {
				out[i] = bson.E{Key: e.Key, Value: normalizeBSONDoc(*sub)}
			} else {
				out[i] = e
			}
		default:
			out[i] = e
		}
	}
	return out
}

func findUpdateOpDoc(t *testing.T, upd bson.D, op string) bson.D {
	t.Helper()
	for _, e := range upd {
		if e.Key == op {
			return e.Value.(bson.D)
		}
	}
	t.Fatalf("operator %q not found in %#v", op, upd)
	return nil
}

func containsBytes(haystack []byte, needle string) bool {
	return len(needle) > 0 && len(haystack) >= len(needle) &&
		reflect.DeepEqual(findSubslice(haystack, []byte(needle)), true)
}

func findSubslice(b, sub []byte) bool {
	for i := 0; i+len(sub) <= len(b); i++ {
		if reflect.DeepEqual(b[i:i+len(sub)], sub) {
			return true
		}
	}
	return false
}
