package mongo

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/ShellMonster/anansi-spider/anansi"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
)

// M4: Verify *bson.D slab pointers marshal byte-for-byte identically to bson.D
// across all BulkWrite builders and stay <= 10 allocs for 500 rows.
func TestMongoPipeline_M4_SlabPointerBSONRoundTripAndAllocs(t *testing.T) {
	ctx := context.Background()

	t.Run("byte-for-byte identical BSON encoding vs bson.D", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "title", "price"},
			UniqueKeys: []string{"id"},
			RowCount:   2,
			Values: [][]any{
				{int64(1), int64(2)},
				{"Alpha", "Beta"},
				{9.99, 19.99},
			},
		}

		for _, policy := range []ConflictPolicy{ConflictUpsert, ConflictIgnore} {
			db := &fakeDatabase{}
			pipe := mustNewFakePipeline(t, db, WithConflictPolicy(policy))
			if err := pipe.WriteBatch(ctx, batch); err != nil {
				t.Fatalf("policy=%s WriteBatch: %v", policy, err)
			}
			for i, wm := range db.bulkCalls[0].models {
				um := wm.(*mongodrv.UpdateOneModel)
				ptrFilterBytes, err := bson.Marshal(um.Filter)
				if err != nil {
					t.Fatalf("marshal *bson.D filter[%d]: %v", i, err)
				}
				valFilterBytes, err := bson.Marshal(mustBSONDoc(t, um.Filter))
				if err != nil {
					t.Fatalf("marshal bson.D filter[%d]: %v", i, err)
				}
				if !bytes.Equal(ptrFilterBytes, valFilterBytes) {
					t.Fatalf("policy=%s row %d filter BSON mismatch", policy, i)
				}

				ptrUpdBytes, err := bson.Marshal(um.Update)
				if err != nil {
					t.Fatalf("marshal *bson.D update[%d]: %v", i, err)
				}
				valUpdBytes, err := bson.Marshal(mustBSONDoc(t, um.Update))
				if err != nil {
					t.Fatalf("marshal bson.D update[%d]: %v", i, err)
				}
				if !bytes.Equal(ptrUpdBytes, valUpdBytes) {
					t.Fatalf("policy=%s row %d update BSON mismatch", policy, i)
				}
			}
			_ = pipe.Close()
		}

		// Also verify OpUpdate and keyless InsertOneModel.
		updBatch := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpUpdate,
			Columns:    []string{"id", "price"},
			UniqueKeys: []string{"id"},
			UpdateCols: []string{"price"},
			RowCount:   1,
			Values:     [][]any{{int64(1)}, {14.50}},
		}
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db)
		defer pipe.Close()
		if err := pipe.WriteBatch(ctx, updBatch); err != nil {
			t.Fatalf("OpUpdate WriteBatch: %v", err)
		}
		um := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		b1, _ := bson.Marshal(um.Update)
		b2, _ := bson.Marshal(mustBSONDoc(t, um.Update))
		if !bytes.Equal(b1, b2) {
			t.Fatalf("OpUpdate BSON mismatch between *bson.D and bson.D")
		}
	})

	t.Run("500-row columnar builder stays under 10 allocations", func(t *testing.T) {
		batch := makeBenchmarkBatch(500)
		pipe, err := newMongoPipeline(DefaultConfig(), noopDatabase{})
		if err != nil {
			t.Fatalf("newMongoPipeline: %v", err)
		}
		plan, err := pipe.validateAndPlan(batch)
		if err != nil {
			t.Fatalf("validateAndPlan: %v", err)
		}
		allocs := testing.AllocsPerRun(50, func() {
			models, err := buildSaveKeyedModels(batch, plan, ConflictUpsert, 0, batch.RowCount)
			if err != nil || len(models) != 500 {
				t.Fatalf("buildSaveKeyedModels: len=%d err=%v", len(models), err)
			}
		})
		if allocs > 10 {
			t.Fatalf("allocs/op = %.1f, want <= 10", allocs)
		}
	})
}

// M-01: Recursive bson:",inline" pointer structs must terminate without OOM,
// and same-depth embedded Go fields with distinct explicit tags must not shadow.
func TestMongoPipeline_M01_RecursiveInlineAndDepthShadowing(t *testing.T) {
	ctx := context.Background()

	t.Run("self-recursive inline pointer struct terminates cleanly", func(t *testing.T) {
		type Category struct {
			Slug   string    `anansi:"slug,unique"`
			Parent *Category `bson:",inline"`
		}

		items := []any{
			Category{Slug: "electronics", Parent: nil},
			Category{Slug: "laptops", Parent: &Category{Slug: "computers"}},
		}
		batch := &anansi.ItemBatch{
			Table:      "categories",
			Op:         anansi.OpSave,
			UniqueKeys: []string{"slug"},
			RowCount:   len(items),
			RawItems:   items,
		}
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch recursive Category: %v", err)
		}
		um0 := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		if got := mustBSONDoc(t, um0.Filter); !reflect.DeepEqual(got, bson.D{{Key: "slug", Value: "electronics"}}) {
			t.Fatalf("Filter[0] = %#v", got)
		}
		um1 := db.bulkCalls[0].models[1].(*mongodrv.UpdateOneModel)
		if got := mustBSONDoc(t, um1.Filter); !reflect.DeepEqual(got, bson.D{{Key: "slug", Value: "laptops"}}) {
			t.Fatalf("Filter[1] = %#v", got)
		}
	})

	t.Run("mutually recursive inline pointer structs terminate and preserve fields", func(t *testing.T) {
		type NodeB struct {
			Y int64  `bson:"y"`
			A *any   // placeholder; real mutual recursion defined via named types below
		}
		_ = NodeB{}
		type MutualA struct {
			X string `bson:"x"`
			B *struct {
				Y string   `bson:"y"`
				A *MutualA `bson:",inline"`
			} `bson:",inline"`
		}

		// Direct mutual recursion using package-level-like named types via helper.
		doc, err := marshalRawItemToDoc(mutualInlineA{
			X: "from-a",
			B: &mutualInlineB{Y: "from-b", A: &mutualInlineA{X: "nested-a"}},
		}, 0)
		if err != nil {
			t.Fatalf("marshalRawItemToDoc mutual recursion: %v", err)
		}
		want := bson.D{{Key: "x", Value: "from-a"}, {Key: "y", Value: "from-b"}}
		if !reflect.DeepEqual(doc, want) {
			t.Fatalf("doc = %#v, want %#v", doc, want)
		}
		_ = MutualA{}
	})

	t.Run("same-depth embedded fields with distinct explicit tags are both preserved", func(t *testing.T) {
		type EmbA struct {
			Value string `bson:"val_a"`
		}
		type EmbB struct {
			Value string `bson:"val_b"`
		}
		type Combined struct {
			EmbA `bson:",inline"`
			EmbB `bson:",inline"`
		}

		doc, err := marshalRawItemToDoc(Combined{
			EmbA: EmbA{Value: "alpha"},
			EmbB: EmbB{Value: "beta"},
		}, 0)
		if err != nil {
			t.Fatalf("marshalRawItemToDoc: %v", err)
		}
		want := bson.D{{Key: "val_a", Value: "alpha"}, {Key: "val_b", Value: "beta"}}
		if !reflect.DeepEqual(doc, want) {
			t.Fatalf("doc = %#v, want %#v", doc, want)
		}
	})

	t.Run("outer Go field shadows deeper untagged embedded Go field", func(t *testing.T) {
		type Inner struct {
			BaseID int64
			Shadow string
		}
		type Outer struct {
			Inner
			Shadow string `anansi:"shadow_col"`
		}

		doc, err := marshalRawItemToDoc(Outer{
			Inner:  Inner{BaseID: 42, Shadow: "inner"},
			Shadow: "outer",
		}, 0)
		if err != nil {
			t.Fatalf("marshalRawItemToDoc: %v", err)
		}
		want := bson.D{{Key: "shadow_col", Value: "outer"}, {Key: "base_id", Value: int64(42)}}
		if !reflect.DeepEqual(doc, want) {
			t.Fatalf("doc = %#v, want %#v", doc, want)
		}
	})
}

type mutualInlineA struct {
	X string         `bson:"x"`
	B *mutualInlineB `bson:",inline"`
}

type mutualInlineB struct {
	Y string         `bson:"y"`
	A *mutualInlineA `bson:",inline"`
}

// M-02: Keyless OpSave omits zero bson.ObjectID{} / nil _id fields while
// preserving explicit scalar zero _id values (0, "", false).
func TestMongoPipeline_M02_KeylessOpSaveOmitsAutoIDs(t *testing.T) {
	ctx := context.Background()
	oid := bson.NewObjectID()
	var nilOIDPtr *bson.ObjectID
	type customOID [12]byte

	t.Run("columnar ConflictIgnore omits auto-IDs and keeps scalar zero IDs", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:    "logs",
			Op:       anansi.OpSave,
			Columns:  []string{"_id", "url"},
			RowCount: 8,
			Values: [][]any{
				{bson.ObjectID{}, nil, nilOIDPtr, customOID{}, oid, int64(0), "", false},
				{"u0", "u1", "u2", "u3", "u4", "u5", "u6", "u7"},
			},
		}
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithConflictPolicy(ConflictIgnore))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		models := db.bulkCalls[0].models
		for _, idx := range []int{0, 1, 2, 3} {
			im := models[idx].(*mongodrv.InsertOneModel)
			doc := mustBSONDoc(t, im.Document)
			if _, ok := lookupBSONPath(doc, "_id"); ok {
				t.Fatalf("row %d expected auto-ID omitted, got %#v", idx, doc)
			}
		}
		wantPreserved := map[int]any{4: oid, 5: int64(0), 6: "", 7: false}
		for idx, wantID := range wantPreserved {
			im := models[idx].(*mongodrv.InsertOneModel)
			doc := mustBSONDoc(t, im.Document)
			gotID, ok := lookupBSONPath(doc, "_id")
			if !ok || !reflect.DeepEqual(gotID, wantID) {
				t.Fatalf("row %d _id = (%#v, %v), want (%#v, true)", idx, gotID, ok, wantID)
			}
		}
	})

	t.Run("raw keyless OpSave omits zero ObjectID without bson omitempty", func(t *testing.T) {
		type LogItem struct {
			ID  bson.ObjectID `anansi:"_id"`
			URL string        `anansi:"url"`
		}
		batch := &anansi.ItemBatch{
			Table:    "logs",
			Op:       anansi.OpSave,
			RowCount: 2,
			RawItems: []any{
				LogItem{URL: "https://a.test"},
				LogItem{ID: oid, URL: "https://b.test"},
			},
		}

		// ConflictIgnore -> both InsertOne, row 0 omits _id, row 1 preserves oid.
		dbIg := &fakeDatabase{}
		pipeIg := mustNewFakePipeline(t, dbIg, WithUseRawItems(true), WithConflictPolicy(ConflictIgnore))
		defer pipeIg.Close()
		if err := pipeIg.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("ConflictIgnore WriteBatch: %v", err)
		}
		doc0 := mustBSONDoc(t, dbIg.bulkCalls[0].models[0].(*mongodrv.InsertOneModel).Document)
		if !reflect.DeepEqual(doc0, bson.D{{Key: "url", Value: "https://a.test"}}) {
			t.Fatalf("row 0 doc = %#v, want url only", doc0)
		}
		doc1 := mustBSONDoc(t, dbIg.bulkCalls[0].models[1].(*mongodrv.InsertOneModel).Document)
		if !reflect.DeepEqual(doc1, bson.D{{Key: "_id", Value: oid}, {Key: "url", Value: "https://b.test"}}) {
			t.Fatalf("row 1 doc = %#v, want _id + url", doc1)
		}

		// ConflictUpsert -> row 0 (omitted _id) is InsertOne without _id; row 1 (explicit oid) is UpdateOne upsert on _id.
		dbUp := &fakeDatabase{}
		pipeUp := mustNewFakePipeline(t, dbUp, WithUseRawItems(true), WithConflictPolicy(ConflictUpsert))
		defer pipeUp.Close()
		if err := pipeUp.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("ConflictUpsert WriteBatch: %v", err)
		}
		upDoc0 := mustBSONDoc(t, dbUp.bulkCalls[0].models[0].(*mongodrv.InsertOneModel).Document)
		if !reflect.DeepEqual(upDoc0, bson.D{{Key: "url", Value: "https://a.test"}}) {
			t.Fatalf("upsert row 0 doc = %#v, want url only", upDoc0)
		}
		um1 := dbUp.bulkCalls[0].models[1].(*mongodrv.UpdateOneModel)
		if got := mustBSONDoc(t, um1.Filter); !reflect.DeepEqual(got, bson.D{{Key: "_id", Value: oid}}) {
			t.Fatalf("upsert row 1 filter = %#v, want _id=%v", got, oid)
		}
		if got := mustBSONDoc(t, um1.Update); !reflect.DeepEqual(got, bson.D{{Key: "$set", Value: bson.D{{Key: "url", Value: "https://b.test"}}}}) {
			t.Fatalf("upsert row 1 update = %#v", got)
		}
	})
}

// M-03: Default ConflictUpsert satisfies Invariant 5 on keyless redelivery and
// retries E11000-failed models once on concurrent keyed upsert races (SERVER-14322).
func TestMongoPipeline_M03_ConflictUpsertIdempotencyAndRaceRetry(t *testing.T) {
	ctx := context.Background()

	t.Run("keyless ConflictUpsert without _id ignores pure E11000 and surfaces mixed errors", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:    "pages",
			Op:       anansi.OpSave,
			Columns:  []string{"url", "title"},
			RowCount: 2,
			Values:   [][]any{{"u1", "u2"}, {"t1", "t2"}},
		}

		dbPure := &fakeDatabase{
			bulkErrFn: func(int, []mongodrv.WriteModel) error {
				return mongodrv.BulkWriteException{
					WriteErrors: []mongodrv.BulkWriteError{
						{WriteError: mongodrv.WriteError{Index: 0, Code: 11000, Message: "E11000"}},
					},
				}
			},
		}
		pipePure := mustNewFakePipeline(t, dbPure)
		defer pipePure.Close()
		if err := pipePure.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("expected pure E11000 ignored on keyless ConflictUpsert, got %v", err)
		}

		dbMixed := &fakeDatabase{
			bulkErrFn: func(int, []mongodrv.WriteModel) error {
				return mongodrv.BulkWriteException{
					WriteErrors: []mongodrv.BulkWriteError{
						{WriteError: mongodrv.WriteError{Index: 0, Code: 11000, Message: "E11000"}},
						{WriteError: mongodrv.WriteError{Index: 1, Code: 121, Message: "validation failed"}},
					},
				}
			},
		}
		pipeMixed := mustNewFakePipeline(t, dbMixed)
		defer pipeMixed.Close()
		if err := pipeMixed.WriteBatch(ctx, batch); err == nil {
			t.Fatal("expected mixed E11000+121 error to surface")
		}
	})

	t.Run("keyed ConflictUpsert unordered retries only E11000-failed models once (SERVER-14322)", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpSave,
			Columns:    []string{"sku", "title"},
			UniqueKeys: []string{"sku"},
			RowCount:   3,
			Values:     [][]any{{"s0", "s1", "s2"}, {"A", "B", "C"}},
		}
		calls := 0
		db := &fakeDatabase{
			bulkErrFn: func(int, []mongodrv.WriteModel) error {
				calls++
				if calls == 1 {
					return mongodrv.BulkWriteException{
						WriteErrors: []mongodrv.BulkWriteError{
							{WriteError: mongodrv.WriteError{Index: 1, Code: 11000, Message: "race on s1"}},
						},
					}
				}
				return nil
			},
		}
		pipe := mustNewFakePipeline(t, db, WithConflictPolicy(ConflictUpsert))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		if len(db.bulkCalls) != 2 {
			t.Fatalf("bulkCalls = %d, want 2", len(db.bulkCalls))
		}
		if len(db.bulkCalls[1].models) != 1 {
			t.Fatalf("retry model count = %d, want 1", len(db.bulkCalls[1].models))
		}
		um := db.bulkCalls[1].models[0].(*mongodrv.UpdateOneModel)
		if got := mustBSONDoc(t, um.Filter); !reflect.DeepEqual(got, bson.D{{Key: "sku", Value: "s1"}}) {
			t.Fatalf("retried filter = %#v, want sku=s1", got)
		}
	})

	t.Run("keyed ConflictUpsert ordered retries tail from earliest failing index", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpSave,
			Columns:    []string{"sku", "title"},
			UniqueKeys: []string{"sku"},
			RowCount:   4,
			Values:     [][]any{{"s0", "s1", "s2", "s3"}, {"A", "B", "C", "D"}},
		}
		calls := 0
		db := &fakeDatabase{
			bulkErrFn: func(int, []mongodrv.WriteModel) error {
				calls++
				if calls == 1 {
					return mongodrv.BulkWriteException{
						WriteErrors: []mongodrv.BulkWriteError{
							{WriteError: mongodrv.WriteError{Index: 1, Code: 11000, Message: "race on s1"}},
						},
					}
				}
				return nil
			},
		}
		pipe := mustNewFakePipeline(t, db, WithConflictPolicy(ConflictUpsert), WithOrdered(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch ordered: %v", err)
		}
		if len(db.bulkCalls) != 2 {
			t.Fatalf("bulkCalls = %d, want 2", len(db.bulkCalls))
		}
		// Ordered abort at index 1 must retry [1, 2, 3] so s2 & s3 are never dropped.
		if len(db.bulkCalls[1].models) != 3 {
			t.Fatalf("ordered retry model count = %d, want 3 (tail s1..s3)", len(db.bulkCalls[1].models))
		}
		for i, wantSKU := range []string{"s1", "s2", "s3"} {
			um := db.bulkCalls[1].models[i].(*mongodrv.UpdateOneModel)
			if got := mustBSONDoc(t, um.Filter); !reflect.DeepEqual(got, bson.D{{Key: "sku", Value: wantSKU}}) {
				t.Fatalf("retry[%d] filter = %#v, want sku=%s", i, got, wantSKU)
			}
		}
	})

	t.Run("keyed ConflictUpsert surfaces persistent E11000 after single retry and never retries mixed errors", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpSave,
			Columns:    []string{"sku", "title"},
			UniqueKeys: []string{"sku"},
			RowCount:   2,
			Values:     [][]any{{"s0", "s1"}, {"A", "B"}},
		}

		// Persistent E11000 -> fails after 2 calls total (initial + 1 retry).
		dbPersist := &fakeDatabase{
			bulkErrFn: func(int, []mongodrv.WriteModel) error {
				return mongodrv.BulkWriteException{
					WriteErrors: []mongodrv.BulkWriteError{
						{WriteError: mongodrv.WriteError{Index: 0, Code: 11000, Message: "secondary unique conflict"}},
					},
				}
			},
		}
		pipePersist := mustNewFakePipeline(t, dbPersist)
		defer pipePersist.Close()
		if err := pipePersist.WriteBatch(ctx, batch); err == nil {
			t.Fatal("expected persistent E11000 error after retry")
		}
		if len(dbPersist.bulkCalls) != 2 {
			t.Fatalf("bulkCalls = %d, want 2 (1 initial + 1 retry)", len(dbPersist.bulkCalls))
		}

		// Mixed error -> 0 retries (1 call total).
		dbMixed := &fakeDatabase{
			bulkErrFn: func(int, []mongodrv.WriteModel) error {
				return mongodrv.BulkWriteException{
					WriteErrors: []mongodrv.BulkWriteError{
						{WriteError: mongodrv.WriteError{Index: 0, Code: 11000, Message: "dup"}},
						{WriteError: mongodrv.WriteError{Index: 1, Code: 121, Message: "validation"}},
					},
				}
			},
		}
		pipeMixed := mustNewFakePipeline(t, dbMixed)
		defer pipeMixed.Close()
		if err := pipeMixed.WriteBatch(ctx, batch); err == nil {
			t.Fatal("expected mixed error to fail without retry")
		}
		if len(dbMixed.bulkCalls) != 1 {
			t.Fatalf("mixed bulkCalls = %d, want 1 (no retry)", len(dbMixed.bulkCalls))
		}
	})
}

// M-04: EnsureUniqueIndex rejects sparse, TTL (expireAfterSeconds), collation,
// hidden, and wildcardProjection indexes, and handles both Error 85 and Error 86.
func TestMongoPipeline_M04_EnsureUniqueIndexOptionsAndError86(t *testing.T) {
	ctx := context.Background()
	err85 := mongodrv.CommandError{Code: 85, Name: "IndexOptionsConflict", Message: "conflict"}
	err86 := mongodrv.CommandError{Code: 86, Name: "IndexKeySpecsConflict", Message: "same name different spec"}

	t.Run("accepts equivalent unique index on Error 86 and explicit sparse=false/hidden=false", func(t *testing.T) {
		db := &fakeDatabase{
			indexErrFn: func(int, mongodrv.IndexModel) error { return err86 },
			indexSpecs: []bson.D{
				{
					{Key: "name", Value: "uq_custom"},
					{Key: "unique", Value: true},
					{Key: "sparse", Value: false},
					{Key: "hidden", Value: false},
					{Key: "key", Value: bson.D{{Key: "sku", Value: int32(1)}}},
				},
			},
		}
		pipe := mustNewFakePipeline(t, db)
		defer pipe.Close()

		name, err := pipe.EnsureUniqueIndex(ctx, "products", []string{"sku"})
		if err != nil {
			t.Fatalf("EnsureUniqueIndex on Error 86: %v", err)
		}
		if name != "uq_custom" {
			t.Fatalf("index name = %q, want uq_custom", name)
		}
	})

	t.Run("rejects incompatible existing unique indexes on Error 85 and Error 86", func(t *testing.T) {
		incompatibleSpecs := []struct {
			name string
			spec bson.D
		}{
			{
				name: "sparse unique index",
				spec: bson.D{
					{Key: "name", Value: "uq_sparse"},
					{Key: "unique", Value: true},
					{Key: "sparse", Value: true},
					{Key: "key", Value: bson.D{{Key: "sku", Value: int32(1)}}},
				},
			},
			{
				name: "TTL expireAfterSeconds=0 unique index",
				spec: bson.D{
					{Key: "name", Value: "uq_ttl"},
					{Key: "unique", Value: true},
					{Key: "expireAfterSeconds", Value: int32(0)},
					{Key: "key", Value: bson.D{{Key: "sku", Value: int32(1)}}},
				},
			},
			{
				name: "collation unique index",
				spec: bson.D{
					{Key: "name", Value: "uq_coll"},
					{Key: "unique", Value: true},
					{Key: "collation", Value: bson.D{{Key: "locale", Value: "en"}, {Key: "strength", Value: int32(2)}}},
					{Key: "key", Value: bson.D{{Key: "sku", Value: int32(1)}}},
				},
			},
			{
				name: "hidden unique index",
				spec: bson.D{
					{Key: "name", Value: "uq_hidden"},
					{Key: "unique", Value: true},
					{Key: "hidden", Value: true},
					{Key: "key", Value: bson.D{{Key: "sku", Value: int32(1)}}},
				},
			},
			{
				name: "wildcardProjection unique index",
				spec: bson.D{
					{Key: "name", Value: "uq_wild"},
					{Key: "unique", Value: true},
					{Key: "wildcardProjection", Value: bson.D{{Key: "sku", Value: int32(1)}}},
					{Key: "key", Value: bson.D{{Key: "sku", Value: int32(1)}}},
				},
			},
		}

		for _, srvErr := range []mongodrv.CommandError{err85, err86} {
			for _, tc := range incompatibleSpecs {
				db := &fakeDatabase{
					indexErrFn: func(int, mongodrv.IndexModel) error { return srvErr },
					indexSpecs: []bson.D{tc.spec},
				}
				pipe := mustNewFakePipeline(t, db)
				_, err := pipe.EnsureUniqueIndex(ctx, "products", []string{"sku"})
				var gotCmd mongodrv.CommandError
				if !errors.As(err, &gotCmd) || gotCmd.Code != srvErr.Code {
					t.Errorf("code=%d case=%s: got %v, want CommandError code %d", srvErr.Code, tc.name, err, srvErr.Code)
				}
				_ = pipe.Close()
			}
		}
	})
}
