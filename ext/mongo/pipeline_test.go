package mongo

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"
)

type sampleProduct struct {
	ID    int64   `anansi:"id,unique" bson:"id"`
	Title string  `anansi:"title" bson:"title"`
	Price float64 `anansi:"price" bson:"price"`
}

func (sampleProduct) TableName() string { return "products" }

type bulkCall struct {
	collection string
	models     []mongodrv.WriteModel
	opts       mongoopts.BulkWriteOptions
}

type indexCall struct {
	collection string
	model      mongodrv.IndexModel
	opts       mongoopts.IndexOptions
}

type fakeCollectionWriter struct {
	name string
	db   *fakeDatabase

	bulkErrFn  func(callIdx int, models []mongodrv.WriteModel) error
	indexErrFn func(callIdx int, model mongodrv.IndexModel) error
}

func (w *fakeCollectionWriter) BulkWrite(
	ctx context.Context,
	models []mongodrv.WriteModel,
	opts ...mongoopts.Lister[mongoopts.BulkWriteOptions],
) (*mongodrv.BulkWriteResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var resolved mongoopts.BulkWriteOptions
	for _, lister := range opts {
		if lister == nil {
			continue
		}
		for _, fn := range lister.List() {
			if err := fn(&resolved); err != nil {
				return nil, err
			}
		}
	}

	modelsCopy := make([]mongodrv.WriteModel, len(models))
	copy(modelsCopy, models)

	w.db.mu.Lock()
	idx := len(w.db.bulkCalls)
	w.db.bulkCalls = append(w.db.bulkCalls, bulkCall{
		collection: w.name,
		models:     modelsCopy,
		opts:       resolved,
	})
	fn := w.bulkErrFn
	if fn == nil {
		fn = w.db.bulkErrFn
	}
	w.db.mu.Unlock()

	if fn != nil {
		if err := fn(idx, modelsCopy); err != nil {
			return nil, err
		}
	}
	return &mongodrv.BulkWriteResult{}, nil
}

func (w *fakeCollectionWriter) CreateIndex(ctx context.Context, model mongodrv.IndexModel) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var resolved mongoopts.IndexOptions
	if model.Options != nil {
		for _, fn := range model.Options.List() {
			if err := fn(&resolved); err != nil {
				return "", err
			}
		}
	}

	w.db.mu.Lock()
	idx := len(w.db.indexCalls)
	w.db.indexCalls = append(w.db.indexCalls, indexCall{
		collection: w.name,
		model:      model,
		opts:       resolved,
	})
	fn := w.indexErrFn
	if fn == nil {
		fn = w.db.indexErrFn
	}
	w.db.mu.Unlock()

	if fn != nil {
		if err := fn(idx, model); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("idx_%s_%d", w.name, idx), nil
}

func (w *fakeCollectionWriter) ListIndexes(ctx context.Context) ([]bson.D, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w.db.mu.Lock()
	fn := w.db.listIndexesFn
	specs := w.db.indexSpecs
	w.db.mu.Unlock()
	if fn != nil {
		return fn(w.name)
	}
	return specs, nil
}

type fakeDatabase struct {
	mu            sync.Mutex
	bulkCalls     []bulkCall
	indexCalls    []indexCall
	disconnects   atomic.Int64
	disconnectErr error
	bulkErrFn     func(callIdx int, models []mongodrv.WriteModel) error
	indexErrFn    func(callIdx int, model mongodrv.IndexModel) error
	listIndexesFn func(collection string) ([]bson.D, error)
	indexSpecs    []bson.D
	nilCollection bool
}

func (d *fakeDatabase) Collection(name string) collectionWriter {
	if d.nilCollection {
		var typedNil *fakeCollectionWriter
		return typedNil
	}
	return &fakeCollectionWriter{name: name, db: d}
}

func (d *fakeDatabase) Disconnect(ctx context.Context) error {
	d.disconnects.Add(1)
	if err := ctx.Err(); err != nil {
		return err
	}
	return d.disconnectErr
}

type noopDatabase struct{}

func (noopDatabase) Collection(string) collectionWriter { return noopCollectionWriter{} }
func (noopDatabase) Disconnect(context.Context) error   { return nil }

type noopCollectionWriter struct{}

func (noopCollectionWriter) BulkWrite(
	context.Context,
	[]mongodrv.WriteModel,
	...mongoopts.Lister[mongoopts.BulkWriteOptions],
) (*mongodrv.BulkWriteResult, error) {
	return &mongodrv.BulkWriteResult{}, nil
}

func (noopCollectionWriter) CreateIndex(context.Context, mongodrv.IndexModel) (string, error) {
	return "idx", nil
}

func (noopCollectionWriter) ListIndexes(context.Context) ([]bson.D, error) {
	return nil, nil
}

func mustNewFakePipeline(t *testing.T, db databaseHandle, opts ...Option) *MongoPipeline {
	t.Helper()
	cfg := DefaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	p, err := newMongoPipeline(cfg, db)
	if err != nil {
		t.Fatalf("newMongoPipeline: %v", err)
	}
	return p
}

func TestMongoPipeline_OpSaveUpsertDefault(t *testing.T) {
	ctx := context.Background()
	batch, err := anansi.BuildItemBatch(anansi.OpSave, []sampleProduct{
		{ID: 101, Title: "Widget", Price: 19.99},
		{ID: 102, Title: "Gadget", Price: 49.50},
	})
	if err != nil {
		t.Fatalf("BuildItemBatch: %v", err)
	}

	db := &fakeDatabase{}
	pipe := mustNewFakePipeline(t, db)
	defer pipe.Close()

	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	if len(db.bulkCalls) != 1 {
		t.Fatalf("bulk call count = %d, want 1", len(db.bulkCalls))
	}
	call := db.bulkCalls[0]
	if call.collection != "products" {
		t.Fatalf("collection = %q, want %q", call.collection, "products")
	}
	if call.opts.Ordered == nil || *call.opts.Ordered {
		t.Fatalf("Ordered = %v, want false", call.opts.Ordered)
	}
	if len(call.models) != 2 {
		t.Fatalf("model count = %d, want 2", len(call.models))
	}

	wantFilters := []bson.D{
		{{Key: "id", Value: int64(101)}},
		{{Key: "id", Value: int64(102)}},
	}
	wantSetDocs := []bson.D{
		{{Key: "title", Value: "Widget"}, {Key: "price", Value: 19.99}},
		{{Key: "title", Value: "Gadget"}, {Key: "price", Value: 49.50}},
	}
	wantInsDocs := []bson.D{
		{{Key: "id", Value: int64(101)}},
		{{Key: "id", Value: int64(102)}},
	}

	for i, wm := range call.models {
		um, ok := wm.(*mongodrv.UpdateOneModel)
		if !ok {
			t.Fatalf("model[%d] type = %T, want *mongo.UpdateOneModel", i, wm)
		}
		if um.Upsert == nil || !*um.Upsert {
			t.Fatalf("model[%d] Upsert = %v, want true", i, um.Upsert)
		}
		if got := mustBSONDoc(t, um.Filter); !reflect.DeepEqual(got, wantFilters[i]) {
			t.Fatalf("model[%d] Filter = %#v, want %#v", i, got, wantFilters[i])
		}
		wantUpdate := bson.D{
			{Key: "$set", Value: wantSetDocs[i]},
			{Key: "$setOnInsert", Value: wantInsDocs[i]},
		}
		if got := mustBSONDoc(t, um.Update); !reflect.DeepEqual(got, wantUpdate) {
			t.Fatalf("model[%d] Update = %#v, want %#v", i, got, wantUpdate)
		}
		if _, err := bson.Marshal(um.Filter); err != nil {
			t.Fatalf("model[%d] Filter bson.Marshal: %v", i, err)
		}
		if _, err := bson.Marshal(um.Update); err != nil {
			t.Fatalf("model[%d] Update bson.Marshal: %v", i, err)
		}
	}
}

func TestMongoPipeline_OpSaveIgnoreWithUniqueKeys(t *testing.T) {
	ctx := context.Background()
	batch := &anansi.ItemBatch{
		Table:      "articles",
		Op:         anansi.OpSave,
		Columns:    []string{"tenant", "slug", "title"},
		UniqueKeys: []string{"tenant", "slug", "tenant"}, // includes duplicate key to test dedup
		RowCount:   2,
		Values: [][]any{
			{"acme", "acme"},
			{"hello", "world"},
			{"Hello", "World"},
		},
	}

	db := &fakeDatabase{}
	pipe := mustNewFakePipeline(t, db, WithConflictPolicy(ConflictIgnore))
	defer pipe.Close()

	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if len(db.bulkCalls) != 1 || len(db.bulkCalls[0].models) != 2 {
		t.Fatalf("unexpected bulkCalls: %+v", db.bulkCalls)
	}

	um := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
	wantFilter := bson.D{{Key: "tenant", Value: "acme"}, {Key: "slug", Value: "hello"}}
	wantDoc := bson.D{{Key: "tenant", Value: "acme"}, {Key: "slug", Value: "hello"}, {Key: "title", Value: "Hello"}}
	wantUpdate := bson.D{{Key: "$setOnInsert", Value: wantDoc}}

	if um.Upsert == nil || !*um.Upsert {
		t.Fatalf("Upsert = %v, want true", um.Upsert)
	}
	if got := mustBSONDoc(t, um.Filter); !reflect.DeepEqual(got, wantFilter) {
		t.Fatalf("Filter = %#v, want %#v", got, wantFilter)
	}
	if got := mustBSONDoc(t, um.Update); !reflect.DeepEqual(got, wantUpdate) {
		t.Fatalf("Update = %#v, want %#v", got, wantUpdate)
	}
}

func TestMongoPipeline_OpSaveWithoutUniqueKeysAndDuplicateKeyHandling(t *testing.T) {
	ctx := context.Background()
	batch := &anansi.ItemBatch{
		Table:    "events",
		Op:       anansi.OpSave,
		Columns:  []string{"_id", "kind"},
		RowCount: 2,
		Values: [][]any{
			{"evt-1", "evt-2"},
			{"click", "view"},
		},
	}

	t.Run("unordered InsertOneModel and ignore pure duplicate key errors", func(t *testing.T) {
		db := &fakeDatabase{
			bulkErrFn: func(int, []mongodrv.WriteModel) error {
				return mongodrv.BulkWriteException{
					WriteErrors: []mongodrv.BulkWriteError{
						{WriteError: mongodrv.WriteError{Index: 0, Code: 11000, Message: "E11000 duplicate key"}},
						{WriteError: mongodrv.WriteError{Index: 1, Code: 11001, Message: "E11001 duplicate key"}},
					},
				}
			},
		}
		// Even with WithOrdered(true), OpSave without UniqueKeys forces SetOrdered(false).
		pipe := mustNewFakePipeline(t, db, WithConflictPolicy(ConflictIgnore), WithOrdered(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("expected pure duplicate key error to be ignored, got: %v", err)
		}
		if len(db.bulkCalls) != 1 {
			t.Fatalf("bulk call count = %d, want 1", len(db.bulkCalls))
		}
		call := db.bulkCalls[0]
		if call.opts.Ordered == nil || *call.opts.Ordered {
			t.Fatalf("Ordered = %v, want false for keyless insert", call.opts.Ordered)
		}
		im, ok := call.models[0].(*mongodrv.InsertOneModel)
		if !ok {
			t.Fatalf("model[0] type = %T, want *mongo.InsertOneModel", call.models[0])
		}
		wantDoc := bson.D{{Key: "_id", Value: "evt-1"}, {Key: "kind", Value: "click"}}
		if got := mustBSONDoc(t, im.Document); !reflect.DeepEqual(got, wantDoc) {
			t.Fatalf("Document = %#v, want %#v", got, wantDoc)
		}
	})

	t.Run("surface mixed duplicate and non-duplicate errors in ignore mode", func(t *testing.T) {
		db := &fakeDatabase{
			bulkErrFn: func(int, []mongodrv.WriteModel) error {
				return mongodrv.BulkWriteException{
					WriteErrors: []mongodrv.BulkWriteError{
						{WriteError: mongodrv.WriteError{Index: 0, Code: 11000, Message: "duplicate key"}},
						{WriteError: mongodrv.WriteError{Index: 1, Code: 121, Message: "document validation failed"}},
					},
				}
			},
		}
		pipe := mustNewFakePipeline(t, db, WithConflictPolicy(ConflictIgnore))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err == nil {
			t.Fatal("expected mixed BulkWriteException to be surfaced, got nil")
		}
	})

	t.Run("surface write concern error alongside duplicate key in ignore mode", func(t *testing.T) {
		db := &fakeDatabase{
			bulkErrFn: func(int, []mongodrv.WriteModel) error {
				return mongodrv.BulkWriteException{
					WriteConcernError: &mongodrv.WriteConcernError{Code: 64, Message: "waiting for replication timed out"},
					WriteErrors: []mongodrv.BulkWriteError{
						{WriteError: mongodrv.WriteError{Index: 0, Code: 11000, Message: "duplicate key"}},
					},
				}
			},
		}
		pipe := mustNewFakePipeline(t, db, WithConflictPolicy(ConflictIgnore))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err == nil {
			t.Fatal("expected WriteConcernError to be surfaced, got nil")
		}
	})

	t.Run("surface non-duplicate errors in ignore mode", func(t *testing.T) {
		sentinel := errors.New("network timeout")
		db := &fakeDatabase{
			bulkErrFn: func(int, []mongodrv.WriteModel) error { return sentinel },
		}
		pipe := mustNewFakePipeline(t, db, WithConflictPolicy(ConflictIgnore))
		defer pipe.Close()

		err := pipe.WriteBatch(ctx, batch)
		if !errors.Is(err, sentinel) {
			t.Fatalf("err = %v, want errors.Is(_, sentinel)", err)
		}
	})

	t.Run("default ConflictUpsert keyless with explicit _id upserts idempotently (M-03)", func(t *testing.T) {
		calls := 0
		db := &fakeDatabase{
			bulkErrFn: func(int, []mongodrv.WriteModel) error {
				calls++
				if calls == 1 {
					return mongodrv.BulkWriteException{
						WriteErrors: []mongodrv.BulkWriteError{
							{WriteError: mongodrv.WriteError{Index: 0, Code: 11000, Message: "duplicate key"}},
						},
					}
				}
				return nil
			},
		}
		pipe := mustNewFakePipeline(t, db)
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("expected idempotent upsert/retry in ConflictUpsert keyless mode, got: %v", err)
		}
		if len(db.bulkCalls) != 2 {
			t.Fatalf("bulkCalls = %d, want 2 (initial + 1 E11000 retry)", len(db.bulkCalls))
		}
		um, ok := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		if !ok {
			t.Fatalf("model[0] type = %T, want *mongo.UpdateOneModel", db.bulkCalls[0].models[0])
		}
		if got := mustBSONDoc(t, um.Filter); !reflect.DeepEqual(got, bson.D{{Key: "_id", Value: "evt-1"}}) {
			t.Fatalf("Filter = %#v, want _id=evt-1", got)
		}
	})
}

func TestMongoPipeline_OpSaveUseRawItems(t *testing.T) {
	ctx := context.Background()
	items := []sampleProduct{
		{ID: 1, Title: "Alpha", Price: 12.5},
		{ID: 2, Title: "Beta", Price: 25.0},
	}

	t.Run("keyed upsert marshals native struct to BSON $set", func(t *testing.T) {
		batch, err := anansi.BuildItemBatch(anansi.OpSave, items)
		if err != nil {
			t.Fatalf("BuildItemBatch: %v", err)
		}

		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		um := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		wantFilter := bson.D{{Key: "id", Value: int64(1)}}
		if !reflect.DeepEqual(um.Filter, wantFilter) {
			t.Fatalf("Filter = %#v, want %#v", um.Filter, wantFilter)
		}
		upd := um.Update.(bson.D)
		wantUpdate := bson.D{
			{Key: "$set", Value: bson.D{
				{Key: "title", Value: "Alpha"},
				{Key: "price", Value: 12.5},
			}},
			{Key: "$setOnInsert", Value: bson.D{
				{Key: "id", Value: int64(1)},
			}},
		}
		if !reflect.DeepEqual(upd, wantUpdate) {
			t.Fatalf("Update = %#v, want %#v", upd, wantUpdate)
		}
		// Verify native BSON round-trip decoding works cleanly.
		rawBSON, err := bson.Marshal(um.Update)
		if err != nil {
			t.Fatalf("bson.Marshal(Update): %v", err)
		}
		var decoded struct {
			Set         sampleProduct `bson:"$set"`
			SetOnInsert sampleProduct `bson:"$setOnInsert"`
		}
		if err := bson.Unmarshal(rawBSON, &decoded); err != nil {
			t.Fatalf("bson.Unmarshal: %v", err)
		}
		if decoded.SetOnInsert.ID != items[0].ID || decoded.Set.Title != items[0].Title || decoded.Set.Price != items[0].Price {
			t.Fatalf("round-trip decoded = (%+v, %+v), want %+v", decoded.SetOnInsert, decoded.Set, items[0])
		}
	})

	t.Run("raw-only keyless insert works without Columns/Values", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:    "raw_products",
			Op:       anansi.OpSave,
			RowCount: 2,
			RawItems: []any{items[0], items[1]},
		}
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		im := db.bulkCalls[0].models[1].(*mongodrv.InsertOneModel)
		wantDoc := bson.D{
			{Key: "id", Value: int64(2)},
			{Key: "title", Value: "Beta"},
			{Key: "price", Value: 25.0},
		}
		if got := mustBSONDoc(t, im.Document); !reflect.DeepEqual(got, wantDoc) {
			t.Fatalf("Document = %#v, want %#v", got, wantDoc)
		}
	})

	t.Run("fallback to columnar bson.D when RawItems is empty", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:    "products",
			Op:       anansi.OpSave,
			Columns:  []string{"id", "title"},
			RowCount: 1,
			Values:   [][]any{{int64(7)}, {"Fallback"}},
		}
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		im := db.bulkCalls[0].models[0].(*mongodrv.InsertOneModel)
		want := bson.D{{Key: "id", Value: int64(7)}, {Key: "title", Value: "Fallback"}}
		if got := mustBSONDoc(t, im.Document); !reflect.DeepEqual(got, want) {
			t.Fatalf("Document = %#v, want %#v", got, want)
		}
	})

	t.Run("rejects typed-nil RawItem", func(t *testing.T) {
		var nilProd *sampleProduct
		batch := &anansi.ItemBatch{
			Table:    "raw_products",
			Op:       anansi.OpSave,
			RowCount: 1,
			RawItems: []any{nilProd},
		}
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true))
		defer pipe.Close()

		err := pipe.WriteBatch(ctx, batch)
		if !errors.Is(err, ErrMalformedBatch) {
			t.Fatalf("err = %v, want ErrMalformedBatch", err)
		}
	})
}

func TestMongoPipeline_OpUpdatePartialSetExcludingUniqueKeys(t *testing.T) {
	ctx := context.Background()

	t.Run("explicit UpdateCols excludes UniqueKeys and defaults Upsert false", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpUpdate,
			Columns:    []string{"id", "title", "price", "stock"},
			UniqueKeys: []string{"id"},
			UpdateCols: []string{"id", "price", "price"}, // key + duplicate should be stripped
			RowCount:   2,
			Values: [][]any{
				{int64(10), int64(20)},
				{"IgnoredA", "IgnoredB"},
				{99.95, 149.00},
				{5, 8},
			},
		}

		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db)
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		if len(db.bulkCalls) != 1 || len(db.bulkCalls[0].models) != 2 {
			t.Fatalf("unexpected bulkCalls: %+v", db.bulkCalls)
		}

		um := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		if um.Upsert == nil || *um.Upsert {
			t.Fatalf("Upsert = %v, want false", um.Upsert)
		}
		wantFilter := bson.D{{Key: "id", Value: int64(10)}}
		wantUpdate := bson.D{{Key: "$set", Value: bson.D{{Key: "price", Value: 99.95}}}}
		if got := mustBSONDoc(t, um.Filter); !reflect.DeepEqual(got, wantFilter) {
			t.Fatalf("Filter = %#v, want %#v", got, wantFilter)
		}
		if got := mustBSONDoc(t, um.Update); !reflect.DeepEqual(got, wantUpdate) {
			t.Fatalf("Update = %#v, want %#v", got, wantUpdate)
		}
	})

	t.Run("empty UpdateCols updates all non-key columns and honors UpsertOnUpdate", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpUpdate,
			Columns:    []string{"tenant", "id", "title", "price"},
			UniqueKeys: []string{"tenant", "id"},
			RowCount:   1,
			Values: [][]any{
				{"acme"},
				{int64(42)},
				{"NewTitle"},
				{12.34},
			},
		}

		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUpsertOnUpdate(true), WithBypassDocumentValidation(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		call := db.bulkCalls[0]
		if call.opts.BypassDocumentValidation == nil || !*call.opts.BypassDocumentValidation {
			t.Fatalf("BypassDocumentValidation = %v, want true", call.opts.BypassDocumentValidation)
		}
		um := call.models[0].(*mongodrv.UpdateOneModel)
		if um.Upsert == nil || !*um.Upsert {
			t.Fatalf("Upsert = %v, want true", um.Upsert)
		}
		wantFilter := bson.D{{Key: "tenant", Value: "acme"}, {Key: "id", Value: int64(42)}}
		wantUpdate := bson.D{{Key: "$set", Value: bson.D{
			{Key: "title", Value: "NewTitle"},
			{Key: "price", Value: 12.34},
		}}}
		if got := mustBSONDoc(t, um.Filter); !reflect.DeepEqual(got, wantFilter) {
			t.Fatalf("Filter = %#v, want %#v", got, wantFilter)
		}
		if got := mustBSONDoc(t, um.Update); !reflect.DeepEqual(got, wantUpdate) {
			t.Fatalf("Update = %#v, want %#v", got, wantUpdate)
		}
	})

	t.Run("missing UniqueKeys returns ErrMissingUniqueKeys", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:    "products",
			Op:       anansi.OpUpdate,
			Columns:  []string{"id", "title"},
			RowCount: 1,
			Values:   [][]any{{int64(1)}, {"x"}},
		}
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db)
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); !errors.Is(err, ErrMissingUniqueKeys) {
			t.Fatalf("err = %v, want ErrMissingUniqueKeys", err)
		}
	})

	t.Run("all columns in UniqueKeys returns ErrNoUpdateColumns", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpUpdate,
			Columns:    []string{"id"},
			UniqueKeys: []string{"id"},
			RowCount:   1,
			Values:     [][]any{{int64(1)}},
		}
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db)
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); !errors.Is(err, ErrNoUpdateColumns) {
			t.Fatalf("err = %v, want ErrNoUpdateColumns", err)
		}
	})
}

func TestMongoPipeline_AutoChunkingOver1000Rows(t *testing.T) {
	ctx := context.Background()
	const totalRows = 2505

	ids := make([]any, totalRows)
	titles := make([]any, totalRows)
	for i := range totalRows {
		ids[i] = int64(i + 1)
		titles[i] = fmt.Sprintf("item-%d", i+1)
	}
	batch := &anansi.ItemBatch{
		Table:      "catalog",
		Op:         anansi.OpSave,
		Columns:    []string{"id", "title"},
		UniqueKeys: []string{"id"},
		RowCount:   totalRows,
		Values:     [][]any{ids, titles},
	}

	db := &fakeDatabase{}
	pipe := mustNewFakePipeline(t, db) // DefaultMaxModelsPerBulk = 1000
	defer pipe.Close()

	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	wantChunkSizes := []int{1000, 1000, 505}
	if len(db.bulkCalls) != len(wantChunkSizes) {
		t.Fatalf("chunk count = %d, want %d", len(db.bulkCalls), len(wantChunkSizes))
	}

	seen := 0
	for i, wantSize := range wantChunkSizes {
		gotSize := len(db.bulkCalls[i].models)
		if gotSize != wantSize {
			t.Fatalf("chunk[%d] size = %d, want %d", i, gotSize, wantSize)
		}
		first := db.bulkCalls[i].models[0].(*mongodrv.UpdateOneModel)
		last := db.bulkCalls[i].models[gotSize-1].(*mongodrv.UpdateOneModel)
		wantFirstID := int64(seen + 1)
		wantLastID := int64(seen + gotSize)
		if got := mustBSONDoc(t, first.Filter)[0].Value; got != wantFirstID {
			t.Fatalf("chunk[%d] first id = %v, want %d", i, got, wantFirstID)
		}
		if got := mustBSONDoc(t, last.Filter)[0].Value; got != wantLastID {
			t.Fatalf("chunk[%d] last id = %v, want %d", i, got, wantLastID)
		}
		seen += gotSize
	}
	if seen != totalRows {
		t.Fatalf("total rows written = %d, want %d", seen, totalRows)
	}
}

func TestMongoPipeline_ChunkingStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	batch := &anansi.ItemBatch{
		Table:    "items",
		Op:       anansi.OpSave,
		Columns:  []string{"id"},
		RowCount: 5,
		Values:   [][]any{{1, 2, 3, 4, 5}},
	}

	db := &fakeDatabase{
		bulkErrFn: func(callIdx int, _ []mongodrv.WriteModel) error {
			if callIdx == 0 {
				cancel()
			}
			return nil
		},
	}
	pipe := mustNewFakePipeline(t, db, WithMaxModelsPerBulk(2))
	defer pipe.Close()

	err := pipe.WriteBatch(ctx, batch)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if len(db.bulkCalls) != 1 {
		t.Fatalf("bulk call count = %d, want 1", len(db.bulkCalls))
	}
}

func TestValidateCollectionNameAndFields(t *testing.T) {
	validCollections := []string{
		"products",
		"crawl.products",
		"items_v2",
		"items-2026",
		"a",
		strings.Repeat("a", 255),
	}
	for _, name := range validCollections {
		if err := ValidateCollectionName(name); err != nil {
			t.Errorf("ValidateCollectionName(%q) unexpected error: %v", name, err)
		}
	}

	invalidCollections := []string{
		"",
		" ",
		" products",
		"products ",
		"system.users",
		"system.indexes",
		"bad$name",
		"bad\x00name",
		"bad\nname",
		".leading",
		"trailing.",
		"double..dot",
		strings.Repeat("a", 256),
	}
	for _, name := range invalidCollections {
		if err := ValidateCollectionName(name); !errors.Is(err, ErrInvalidCollection) {
			t.Errorf("ValidateCollectionName(%q) = %v, want ErrInvalidCollection", name, err)
		}
	}

	invalidFields := []string{
		"",
		"$set",
		"nested.$gt",
		".lead",
		"trail.",
		"a..b",
		"has\x00null",
	}
	db := &fakeDatabase{}
	pipe := mustNewFakePipeline(t, db)
	defer pipe.Close()

	for _, col := range invalidFields {
		err := pipe.WriteBatch(context.Background(), &anansi.ItemBatch{
			Table:    "ok_coll",
			Op:       anansi.OpSave,
			Columns:  []string{col},
			RowCount: 1,
			Values:   [][]any{{"v"}},
		})
		if !errors.Is(err, ErrInvalidFieldName) {
			t.Errorf("WriteBatch field %q = %v, want ErrInvalidFieldName", col, err)
		}
	}
}

func TestMongoPipeline_TypedNilAndEmptyBatchHandling(t *testing.T) {
	if _, err := NewMongoPipeline(nil); !errors.Is(err, ErrNilDatabase) {
		t.Fatalf("NewMongoPipeline(nil) = %v, want ErrNilDatabase", err)
	}
	if _, err := NewMongoPipelineWithConfig(nil, DefaultConfig()); !errors.Is(err, ErrNilDatabase) {
		t.Fatalf("NewMongoPipelineWithConfig(nil) = %v, want ErrNilDatabase", err)
	}

	var typedNilDB *fakeDatabase
	if _, err := newMongoPipeline(DefaultConfig(), typedNilDB); !errors.Is(err, ErrNilDatabase) {
		t.Fatalf("newMongoPipeline(typedNilDB) = %v, want ErrNilDatabase", err)
	}

	// Invalid ConflictPolicy rejected.
	if _, err := newMongoPipeline(Config{ConflictPolicy: ConflictPolicy(99)}, &fakeDatabase{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("invalid ConflictPolicy err = %v, want ErrInvalidConfig", err)
	}

	// Typed-nil collectionWriter rejected on WriteBatch and EnsureUniqueIndex.
	nilCollPipe := mustNewFakePipeline(t, &fakeDatabase{nilCollection: true})
	err := nilCollPipe.WriteBatch(context.Background(), &anansi.ItemBatch{
		Table:    "products",
		Op:       anansi.OpSave,
		Columns:  []string{"id"},
		RowCount: 1,
		Values:   [][]any{{1}},
	})
	if !errors.Is(err, ErrNilCollection) {
		t.Fatalf("WriteBatch typed-nil collection = %v, want ErrNilCollection", err)
	}
	if _, err := nilCollPipe.EnsureUniqueIndex(context.Background(), "products", []string{"id"}); !errors.Is(err, ErrNilCollection) {
		t.Fatalf("EnsureUniqueIndex typed-nil collection = %v, want ErrNilCollection", err)
	}
	if _, err := EnsureUniqueIndex(context.Background(), nil, []string{"id"}); !errors.Is(err, ErrNilCollection) {
		t.Fatalf("package EnsureUniqueIndex(nil) = %v, want ErrNilCollection", err)
	}

	db := &fakeDatabase{}
	pipe := mustNewFakePipeline(t, db)
	defer pipe.Close()

	// Nil and empty batches are no-ops.
	if err := pipe.WriteBatch(nil, nil); err != nil {
		t.Fatalf("WriteBatch(nil, nil) = %v, want nil", err)
	}
	var typedNilBatch *anansi.ItemBatch
	if err := pipe.WriteBatch(context.Background(), typedNilBatch); err != nil {
		t.Fatalf("WriteBatch(typedNilBatch) = %v, want nil", err)
	}
	if err := pipe.WriteBatch(context.Background(), &anansi.ItemBatch{Table: "products", RowCount: 0}); err != nil {
		t.Fatalf("WriteBatch(empty) = %v, want nil", err)
	}
	if len(db.bulkCalls) != 0 {
		t.Fatalf("expected 0 bulk calls for empty/nil batches, got %d", len(db.bulkCalls))
	}

	// Typed-nil pointer column value marshals cleanly as BSON null.
	var nilStr *string
	if err := pipe.WriteBatch(context.Background(), &anansi.ItemBatch{
		Table:    "products",
		Op:       anansi.OpSave,
		Columns:  []string{"id", "note"},
		RowCount: 1,
		Values:   [][]any{{int64(1)}, {nilStr}},
	}); err != nil {
		t.Fatalf("WriteBatch with typed-nil column value: %v", err)
	}
	im := db.bulkCalls[0].models[0].(*mongodrv.InsertOneModel)
	if _, err := bson.Marshal(im.Document); err != nil {
		t.Fatalf("bson.Marshal doc with typed-nil pointer: %v", err)
	}

	// Negative RowCount and unsupported WriteOp rejected.
	if err := pipe.WriteBatch(context.Background(), &anansi.ItemBatch{Table: "products", RowCount: -1}); !errors.Is(err, ErrMalformedBatch) {
		t.Fatalf("negative RowCount err = %v, want ErrMalformedBatch", err)
	}
	if err := pipe.WriteBatch(context.Background(), &anansi.ItemBatch{
		Table:    "products",
		Op:       anansi.WriteOp(99),
		Columns:  []string{"id"},
		RowCount: 1,
		Values:   [][]any{{1}},
	}); !errors.Is(err, ErrUnsupportedOp) {
		t.Fatalf("unsupported Op err = %v, want ErrUnsupportedOp", err)
	}
}

func TestMongoPipeline_CloseIdempotencyAndConcurrency(t *testing.T) {
	t.Run("default Close does not disconnect client", func(t *testing.T) {
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db)
		if err := pipe.Close(); err != nil {
			t.Fatalf("Close #1: %v", err)
		}
		if err := pipe.Close(); err != nil {
			t.Fatalf("Close #2: %v", err)
		}
		if db.disconnects.Load() != 0 {
			t.Fatalf("disconnects = %d, want 0", db.disconnects.Load())
		}
		err := pipe.WriteBatch(context.Background(), &anansi.ItemBatch{
			Table:    "products",
			Op:       anansi.OpSave,
			Columns:  []string{"id"},
			RowCount: 1,
			Values:   [][]any{{1}},
		})
		if !errors.Is(err, ErrPipelineClosed) {
			t.Fatalf("WriteBatch after Close = %v, want ErrPipelineClosed", err)
		}
		if _, err := pipe.EnsureUniqueIndex(context.Background(), "products", []string{"id"}); !errors.Is(err, ErrPipelineClosed) {
			t.Fatalf("EnsureUniqueIndex after Close = %v, want ErrPipelineClosed", err)
		}
	})

	t.Run("CloseClient disconnects exactly once across concurrent Close calls", func(t *testing.T) {
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithCloseClient(true), WithCloseTimeout(time.Second))

		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if err := pipe.Close(); err != nil {
					t.Errorf("concurrent Close: %v", err)
				}
			})
		}
		wg.Wait()

		if got := db.disconnects.Load(); got != 1 {
			t.Fatalf("disconnects = %d, want 1", got)
		}
	})
}

func TestMongoPipeline_EnsureUniqueIndexAndAutoEnsure(t *testing.T) {
	ctx := context.Background()
	db := &fakeDatabase{}
	pipe := mustNewFakePipeline(t, db, WithAutoEnsureUniqueIndex(true))
	defer pipe.Close()

	// Explicit EnsureUniqueIndex skips built-in _id index.
	name, err := pipe.EnsureUniqueIndex(ctx, "products", []string{"_id"})
	if err != nil {
		t.Fatalf("EnsureUniqueIndex(_id): %v", err)
	}
	if name != "_id_" {
		t.Fatalf("name = %q, want %q", name, "_id_")
	}
	if len(db.indexCalls) != 0 {
		t.Fatalf("expected 0 index calls for _id, got %d", len(db.indexCalls))
	}

	// AutoEnsureUniqueIndex creates the unique index once per (collection, keys).
	batch := &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpSave,
		Columns:    []string{"tenant", "sku", "title"},
		UniqueKeys: []string{"tenant", "sku"},
		RowCount:   1,
		Values:     [][]any{{"acme"}, {"sku-1"}, {"Widget"}},
	}
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch #1: %v", err)
	}
	if err := pipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("WriteBatch #2: %v", err)
	}
	if len(db.indexCalls) != 1 {
		t.Fatalf("index call count = %d, want 1", len(db.indexCalls))
	}
	ic := db.indexCalls[0]
	wantKeys := bson.D{{Key: "tenant", Value: int32(1)}, {Key: "sku", Value: int32(1)}}
	if !reflect.DeepEqual(ic.model.Keys, wantKeys) {
		t.Fatalf("index keys = %#v, want %#v", ic.model.Keys, wantKeys)
	}
	if ic.opts.Unique == nil || !*ic.opts.Unique {
		t.Fatalf("index Unique = %v, want true", ic.opts.Unique)
	}

	// Transient EnsureUniqueIndex failure must not be cached.
	var failOnce atomic.Bool
	failOnce.Store(true)
	flakyDB := &fakeDatabase{
		indexErrFn: func(int, mongodrv.IndexModel) error {
			if failOnce.Swap(false) {
				return errors.New("transient index error")
			}
			return nil
		},
	}
	flakyPipe := mustNewFakePipeline(t, flakyDB, WithAutoEnsureUniqueIndex(true))
	defer flakyPipe.Close()

	if err := flakyPipe.WriteBatch(ctx, batch); err == nil {
		t.Fatal("expected transient index error on first WriteBatch")
	}
	if err := flakyPipe.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("expected retry WriteBatch to succeed, got: %v", err)
	}
	if len(flakyDB.indexCalls) != 2 {
		t.Fatalf("flaky index call count = %d, want 2", len(flakyDB.indexCalls))
	}
}

func TestMongoPipeline_WideSchemaMalformedBatchesAndErrorHelpers(t *testing.T) {
	ctx := context.Background()

	// ConflictPolicy.String and MaxModelsPerBulk clamping.
	if ConflictUpsert.String() != "upsert" || ConflictIgnore.String() != "ignore" || !strings.Contains(ConflictPolicy(7).String(), "7") {
		t.Fatalf("unexpected ConflictPolicy.String() outputs")
	}
	clamped := mustNewFakePipeline(t, &fakeDatabase{}, WithMaxModelsPerBulk(MongoMaxModelsPerBulk+500))
	if clamped.cfg.MaxModelsPerBulk != MongoMaxModelsPerBulk {
		t.Fatalf("clamped MaxModelsPerBulk = %d, want %d", clamped.cfg.MaxModelsPerBulk, MongoMaxModelsPerBulk)
	}

	// Wide schema (>16 columns) exercises map-backed colLookup.
	const numCols = 20
	cols := make([]string, numCols)
	vals := make([][]any, numCols)
	for i := range numCols {
		cols[i] = fmt.Sprintf("col_%02d", i)
		vals[i] = []any{i}
	}
	db := &fakeDatabase{}
	pipe := mustNewFakePipeline(t, db)
	defer pipe.Close()

	wideBatch := &anansi.ItemBatch{
		Table:      "wide",
		Op:         anansi.OpUpdate,
		Columns:    cols,
		UniqueKeys: []string{"col_00"},
		UpdateCols: []string{"col_19"},
		RowCount:   1,
		Values:     vals,
	}
	if err := pipe.WriteBatch(ctx, wideBatch); err != nil {
		t.Fatalf("wide batch WriteBatch: %v", err)
	}

	// Malformed batch cases.
	malformed := []struct {
		name  string
		batch *anansi.ItemBatch
	}{
		{
			name:  "empty columns",
			batch: &anansi.ItemBatch{Table: "t", Op: anansi.OpSave, RowCount: 1},
		},
		{
			name:  "values length mismatch",
			batch: &anansi.ItemBatch{Table: "t", Op: anansi.OpSave, Columns: []string{"a", "b"}, RowCount: 1, Values: [][]any{{1}}},
		},
		{
			name:  "column slice row count mismatch",
			batch: &anansi.ItemBatch{Table: "t", Op: anansi.OpSave, Columns: []string{"a"}, RowCount: 2, Values: [][]any{{1}}},
		},
		{
			name:  "duplicate column",
			batch: &anansi.ItemBatch{Table: "t", Op: anansi.OpSave, Columns: []string{"a", "a"}, RowCount: 1, Values: [][]any{{1}, {2}}},
		},
		{
			name:  "unique key not in columns",
			batch: &anansi.ItemBatch{Table: "t", Op: anansi.OpSave, Columns: []string{"a"}, UniqueKeys: []string{"missing"}, RowCount: 1, Values: [][]any{{1}}},
		},
		{
			name:  "update col not in columns",
			batch: &anansi.ItemBatch{Table: "t", Op: anansi.OpUpdate, Columns: []string{"a"}, UniqueKeys: []string{"a"}, UpdateCols: []string{"missing"}, RowCount: 1, Values: [][]any{{1}}},
		},
	}
	for _, tc := range malformed {
		if err := pipe.WriteBatch(ctx, tc.batch); !errors.Is(err, ErrMalformedBatch) {
			t.Errorf("%s: err = %v, want ErrMalformedBatch", tc.name, err)
		}
	}

	// Duplicate key helper covers WriteException, pointer types, and CommandError edge cases.
	if !isOnlyDuplicateKeyError(mongodrv.WriteException{WriteErrors: mongodrv.WriteErrors{{Code: 11000}}}) {
		t.Fatal("expected pure duplicate WriteException to return true")
	}
	if !isOnlyDuplicateKeyError(&mongodrv.WriteException{WriteErrors: mongodrv.WriteErrors{{Code: 11000}}}) {
		t.Fatal("expected pure duplicate *WriteException to return true")
	}
	if isOnlyDuplicateKeyError(&mongodrv.WriteException{
		WriteConcernError: &mongodrv.WriteConcernError{Code: 64},
		WriteErrors:       mongodrv.WriteErrors{{Code: 11000}},
	}) {
		t.Fatal("expected *WriteException with WriteConcernError to return false")
	}
	if isOnlyDuplicateKeyError(&mongodrv.WriteException{WriteErrors: mongodrv.WriteErrors{{Code: 11000}, {Code: 121}}}) {
		t.Fatal("expected mixed *WriteException to return false")
	}
	var nilWE *mongodrv.WriteException
	if isOnlyDuplicateKeyError(nilWE) {
		t.Fatal("expected typed-nil *WriteException to return false")
	}
	if !isOnlyDuplicateKeyError(&mongodrv.BulkWriteException{
		WriteErrors: []mongodrv.BulkWriteError{{WriteError: mongodrv.WriteError{Code: 11000}}},
	}) {
		t.Fatal("expected pure duplicate *BulkWriteException to return true")
	}
	if isOnlyDuplicateKeyError(&mongodrv.BulkWriteException{
		WriteErrors: []mongodrv.BulkWriteError{
			{WriteError: mongodrv.WriteError{Code: 11000}},
			{WriteError: mongodrv.WriteError{Code: 121}},
		},
	}) {
		t.Fatal("expected mixed *BulkWriteException to return false")
	}
	if isOnlyDuplicateKeyError(&mongodrv.BulkWriteException{
		WriteConcernError: &mongodrv.WriteConcernError{Code: 64},
		WriteErrors:       []mongodrv.BulkWriteError{{WriteError: mongodrv.WriteError{Code: 11000}}},
	}) {
		t.Fatal("expected *BulkWriteException with WriteConcernError to return false")
	}
	var nilBWE *mongodrv.BulkWriteException
	if isOnlyDuplicateKeyError(nilBWE) {
		t.Fatal("expected typed-nil *BulkWriteException to return false")
	}
	if isOnlyDuplicateKeyError(mongodrv.WriteException{
		WriteConcernError: &mongodrv.WriteConcernError{Code: 64},
		WriteErrors:       mongodrv.WriteErrors{{Code: 11000}},
	}) {
		t.Fatal("expected WriteException with WriteConcernError to return false")
	}
	if isOnlyDuplicateKeyError(mongodrv.WriteException{WriteErrors: mongodrv.WriteErrors{{Code: 11000}, {Code: 121}}}) {
		t.Fatal("expected mixed WriteException to return false")
	}
	if !isOnlyDuplicateKeyError(mongodrv.CommandError{Code: 11000, Message: "E11000"}) {
		t.Fatal("expected duplicate CommandError to return true")
	}
	if isOnlyDuplicateKeyError(mongodrv.CommandError{Code: 13, Message: "unauthorized"}) {
		t.Fatal("expected non-duplicate CommandError to return false")
	}
}

func TestMongoPipeline_OpSaveUpsertExcludesIDAndPreventsEmptySet(t *testing.T) {
	ctx := context.Background()

	t.Run("business UniqueKey moves non-zero _id to $setOnInsert and omits zero ObjectID/nil _id while preserving explicit scalar _id", func(t *testing.T) {
		oid := bson.NewObjectID()
		var typedNilOID *bson.ObjectID
		batch := &anansi.ItemBatch{
			Table:      "pages",
			Op:         anansi.OpSave,
			Columns:    []string{"_id", "url", "title"},
			UniqueKeys: []string{"url"},
			RowCount:   5,
			Values: [][]any{
				{oid, bson.ObjectID{}, nil, "", typedNilOID},
				{"https://a.test", "https://b.test", "https://c.test", "https://d.test", "https://e.test"},
				{"A", "B", "C", "D", "E"},
			},
		}

		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db)
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		if len(db.bulkCalls) != 1 || len(db.bulkCalls[0].models) != 5 {
			t.Fatalf("unexpected bulkCalls: %+v", db.bulkCalls)
		}

		// Row 0: non-zero _id goes to $setOnInsert alongside UniqueKey, NEVER $set.
		um0 := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		wantFilter0 := bson.D{{Key: "url", Value: "https://a.test"}}
		wantUpdate0 := bson.D{
			{Key: "$set", Value: bson.D{{Key: "title", Value: "A"}}},
			{Key: "$setOnInsert", Value: bson.D{{Key: "_id", Value: oid}, {Key: "url", Value: "https://a.test"}}},
		}
		if got := mustBSONDoc(t, um0.Filter); !reflect.DeepEqual(got, wantFilter0) {
			t.Fatalf("row 0 Filter = %#v, want %#v", got, wantFilter0)
		}
		if got := mustBSONDoc(t, um0.Update); !reflect.DeepEqual(got, wantUpdate0) {
			t.Fatalf("row 0 Update = %#v, want %#v", got, wantUpdate0)
		}

		// Rows 1, 2, 4: zero ObjectID, nil, typed-nil pointer -> omit _id from $setOnInsert.
		for _, idx := range []int{1, 2, 4} {
			um := db.bulkCalls[0].models[idx].(*mongodrv.UpdateOneModel)
			urlVal := batch.Values[1][idx].(string)
			titleVal := batch.Values[2][idx].(string)
			wantFilter := bson.D{{Key: "url", Value: urlVal}}
			wantUpdate := bson.D{
				{Key: "$set", Value: bson.D{{Key: "title", Value: titleVal}}},
				{Key: "$setOnInsert", Value: bson.D{{Key: "url", Value: urlVal}}},
			}
			if got := mustBSONDoc(t, um.Filter); !reflect.DeepEqual(got, wantFilter) {
				t.Fatalf("row %d Filter = %#v, want %#v", idx, got, wantFilter)
			}
			if got := mustBSONDoc(t, um.Update); !reflect.DeepEqual(got, wantUpdate) {
				t.Fatalf("row %d Update = %#v, want %#v", idx, got, wantUpdate)
			}
			if _, err := bson.Marshal(um.Update); err != nil {
				t.Fatalf("row %d bson.Marshal(Update): %v", idx, err)
			}
		}

		// Row 3: explicit empty string "" _id is preserved in $setOnInsert (P2-1).
		um3 := db.bulkCalls[0].models[3].(*mongodrv.UpdateOneModel)
		wantUpdate3 := bson.D{
			{Key: "$set", Value: bson.D{{Key: "title", Value: "D"}}},
			{Key: "$setOnInsert", Value: bson.D{{Key: "_id", Value: ""}, {Key: "url", Value: "https://d.test"}}},
		}
		if got := mustBSONDoc(t, um3.Update); !reflect.DeepEqual(got, wantUpdate3) {
			t.Fatalf("row 3 Update = %#v, want %#v", got, wantUpdate3)
		}
	})

	t.Run("_id in UniqueKeys with other columns omits _id from $set", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "pages",
			Op:         anansi.OpSave,
			Columns:    []string{"_id", "title"},
			UniqueKeys: []string{"_id"},
			RowCount:   1,
			Values:     [][]any{{"doc-1"}, {"Hello"}},
		}

		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db)
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		um := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		wantFilter := bson.D{{Key: "_id", Value: "doc-1"}}
		wantUpdate := bson.D{{Key: "$set", Value: bson.D{{Key: "title", Value: "Hello"}}}}
		if got := mustBSONDoc(t, um.Filter); !reflect.DeepEqual(got, wantFilter) {
			t.Fatalf("Filter = %#v, want %#v", got, wantFilter)
		}
		if got := mustBSONDoc(t, um.Update); !reflect.DeepEqual(got, wantUpdate) {
			t.Fatalf("Update = %#v, want %#v", got, wantUpdate)
		}
	})

	t.Run("only _id column never emits empty $set", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "seen_ids",
			Op:         anansi.OpSave,
			Columns:    []string{"_id"},
			UniqueKeys: []string{"_id"},
			RowCount:   2,
			Values:     [][]any{{"id-1", "id-2"}},
		}

		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db)
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		for i, wantID := range []string{"id-1", "id-2"} {
			um := db.bulkCalls[0].models[i].(*mongodrv.UpdateOneModel)
			wantFilter := bson.D{{Key: "_id", Value: wantID}}
			wantUpdate := bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "_id", Value: wantID}}}}
			if um.Upsert == nil || !*um.Upsert {
				t.Fatalf("row %d Upsert = %v, want true", i, um.Upsert)
			}
			if got := mustBSONDoc(t, um.Filter); !reflect.DeepEqual(got, wantFilter) {
				t.Fatalf("row %d Filter = %#v, want %#v", i, got, wantFilter)
			}
			if got := mustBSONDoc(t, um.Update); !reflect.DeepEqual(got, wantUpdate) {
				t.Fatalf("row %d Update = %#v, want %#v", i, got, wantUpdate)
			}
			if _, err := bson.Marshal(um.Update); err != nil {
				t.Fatalf("row %d bson.Marshal(Update): %v", i, err)
			}
		}
	})

	t.Run("ConflictIgnore omits zero non-key _id from $setOnInsert", func(t *testing.T) {
		oid := bson.NewObjectID()
		batch := &anansi.ItemBatch{
			Table:      "pages",
			Op:         anansi.OpSave,
			Columns:    []string{"_id", "url", "title"},
			UniqueKeys: []string{"url"},
			RowCount:   2,
			Values: [][]any{
				{oid, bson.ObjectID{}},
				{"https://a.test", "https://b.test"},
				{"A", "B"},
			},
		}

		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithConflictPolicy(ConflictIgnore))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		um0 := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		want0 := bson.D{{Key: "$setOnInsert", Value: bson.D{
			{Key: "_id", Value: oid},
			{Key: "url", Value: "https://a.test"},
			{Key: "title", Value: "A"},
		}}}
		if got := mustBSONDoc(t, um0.Update); !reflect.DeepEqual(got, want0) {
			t.Fatalf("row 0 Update = %#v, want %#v", got, want0)
		}
		um1 := db.bulkCalls[0].models[1].(*mongodrv.UpdateOneModel)
		want1 := bson.D{{Key: "$setOnInsert", Value: bson.D{
			{Key: "url", Value: "https://b.test"},
			{Key: "title", Value: "B"},
		}}}
		if got := mustBSONDoc(t, um1.Update); !reflect.DeepEqual(got, want1) {
			t.Fatalf("row 1 Update = %#v, want %#v", got, want1)
		}
	})
}

func TestMongoPipeline_OpUpdateExcludesID(t *testing.T) {
	ctx := context.Background()

	t.Run("strips _id from implicit and explicit UpdateCols", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			updateCols []string
		}{
			{name: "implicit UpdateCols", updateCols: nil},
			{name: "explicit UpdateCols with _id", updateCols: []string{"_id", "title"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				batch := &anansi.ItemBatch{
					Table:      "pages",
					Op:         anansi.OpUpdate,
					Columns:    []string{"_id", "url", "title"},
					UniqueKeys: []string{"url"},
					UpdateCols: tc.updateCols,
					RowCount:   1,
					Values:     [][]any{{bson.NewObjectID()}, {"https://a.test"}, {"Updated"}},
				}

				db := &fakeDatabase{}
				pipe := mustNewFakePipeline(t, db)
				defer pipe.Close()

				if err := pipe.WriteBatch(ctx, batch); err != nil {
					t.Fatalf("WriteBatch: %v", err)
				}
				um := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
				wantFilter := bson.D{{Key: "url", Value: "https://a.test"}}
				wantUpdate := bson.D{{Key: "$set", Value: bson.D{{Key: "title", Value: "Updated"}}}}
				if got := mustBSONDoc(t, um.Filter); !reflect.DeepEqual(got, wantFilter) {
					t.Fatalf("Filter = %#v, want %#v", got, wantFilter)
				}
				if got := mustBSONDoc(t, um.Update); !reflect.DeepEqual(got, wantUpdate) {
					t.Fatalf("Update = %#v, want %#v", got, wantUpdate)
				}
			})
		}
	})

	t.Run("returns ErrNoUpdateColumns when only _id and UniqueKeys exist", func(t *testing.T) {
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db)
		defer pipe.Close()

		cases := []*anansi.ItemBatch{
			{
				Table:      "pages",
				Op:         anansi.OpUpdate,
				Columns:    []string{"_id", "url"},
				UniqueKeys: []string{"url"},
				RowCount:   1,
				Values:     [][]any{{bson.NewObjectID()}, {"https://a.test"}},
			},
			{
				Table:      "pages",
				Op:         anansi.OpUpdate,
				Columns:    []string{"_id", "url", "title"},
				UniqueKeys: []string{"url"},
				UpdateCols: []string{"_id"},
				RowCount:   1,
				Values:     [][]any{{bson.NewObjectID()}, {"https://a.test"}, {"Ignored"}},
			},
		}
		for i, batch := range cases {
			if err := pipe.WriteBatch(ctx, batch); !errors.Is(err, ErrNoUpdateColumns) {
				t.Fatalf("case %d err = %v, want ErrNoUpdateColumns", i, err)
			}
		}
	})
}

func TestMongoPipeline_UseRawItemsKeyedUpsertBSONAndIDHandling(t *testing.T) {
	ctx := context.Background()

	type rawCatalogItem struct {
		ID        bson.ObjectID `bson:"_id,omitempty"`
		ProductID string        `bson:"product_id"`
		Title     string        `bson:"title,omitempty"`
	}

	type rawStrictIDItem struct {
		ID        bson.ObjectID `bson:"_id"`
		ProductID string        `bson:"product_id"`
	}

	type rawIDOnlyItem struct {
		ID    bson.ObjectID `bson:"_id"`
		Title string        `bson:"title,omitempty"`
	}

	type rawAllEmptyItem struct {
		ID        bson.ObjectID `bson:"_id,omitempty"`
		ProductID string        `bson:"product_id,omitempty"`
	}

	type rawNestedItem struct {
		ID   bson.ObjectID `bson:"_id,omitempty"`
		Meta struct {
			SKU string `bson:"sku"`
		} `bson:"meta"`
		Title string `bson:"title"`
	}

	t.Run("raw-only keyed batch with empty Columns/Values extracts BSON Filter and strips _id from $set", func(t *testing.T) {
		oid := bson.NewObjectID()
		batch := &anansi.ItemBatch{
			Table:      "catalog",
			Op:         anansi.OpSave,
			UniqueKeys: []string{"product_id"},
			RowCount:   2,
			RawItems: []any{
				rawCatalogItem{ID: oid, ProductID: "sku-1", Title: "Widget"},
				rawCatalogItem{ProductID: "sku-2", Title: "Gadget"},
			},
		}

		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		if len(db.bulkCalls) != 1 || len(db.bulkCalls[0].models) != 2 {
			t.Fatalf("unexpected bulkCalls: %+v", db.bulkCalls)
		}

		// Row 0: non-zero _id and UniqueKey moved to $setOnInsert, Filter uses BSON "product_id", _id not in $set.
		um0 := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		wantFilter0 := bson.D{{Key: "product_id", Value: "sku-1"}}
		wantUpdate0 := bson.D{
			{Key: "$set", Value: bson.D{{Key: "title", Value: "Widget"}}},
			{Key: "$setOnInsert", Value: bson.D{{Key: "_id", Value: oid}, {Key: "product_id", Value: "sku-1"}}},
		}
		if !reflect.DeepEqual(um0.Filter, wantFilter0) {
			t.Fatalf("row 0 Filter = %#v, want %#v", um0.Filter, wantFilter0)
		}
		if !reflect.DeepEqual(um0.Update, wantUpdate0) {
			t.Fatalf("row 0 Update = %#v, want %#v", um0.Update, wantUpdate0)
		}

		// Row 1: zero _id omitted by omitempty -> UniqueKey in $setOnInsert, _id not in $set.
		um1 := db.bulkCalls[0].models[1].(*mongodrv.UpdateOneModel)
		wantFilter1 := bson.D{{Key: "product_id", Value: "sku-2"}}
		wantUpdate1 := bson.D{
			{Key: "$set", Value: bson.D{{Key: "title", Value: "Gadget"}}},
			{Key: "$setOnInsert", Value: bson.D{{Key: "product_id", Value: "sku-2"}}},
		}
		if !reflect.DeepEqual(um1.Filter, wantFilter1) {
			t.Fatalf("row 1 Filter = %#v, want %#v", um1.Filter, wantFilter1)
		}
		if !reflect.DeepEqual(um1.Update, wantUpdate1) {
			t.Fatalf("row 1 Update = %#v, want %#v", um1.Update, wantUpdate1)
		}
	})

	t.Run("zero non-omitempty _id in raw struct is stripped from both $set and $setOnInsert", func(t *testing.T) {
		batch := &anansi.ItemBatch{
			Table:      "catalog",
			Op:         anansi.OpSave,
			UniqueKeys: []string{"product_id"},
			RowCount:   1,
			RawItems:   []any{rawStrictIDItem{ProductID: "sku-zero"}},
		}

		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		um := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		wantUpdate := bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "product_id", Value: "sku-zero"}}}}
		if !reflect.DeepEqual(um.Update, wantUpdate) {
			t.Fatalf("Update = %#v, want %#v", um.Update, wantUpdate)
		}
	})

	t.Run("all-_id raw struct emits $setOnInsert instead of empty $set", func(t *testing.T) {
		oid := bson.NewObjectID()
		batch := &anansi.ItemBatch{
			Table:      "seen",
			Op:         anansi.OpSave,
			UniqueKeys: []string{"_id"},
			RowCount:   1,
			RawItems:   []any{rawIDOnlyItem{ID: oid}},
		}

		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		um := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		wantFilter := bson.D{{Key: "_id", Value: oid}}
		wantUpdate := bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "_id", Value: oid}}}}
		if !reflect.DeepEqual(um.Filter, wantFilter) {
			t.Fatalf("Filter = %#v, want %#v", um.Filter, wantFilter)
		}
		if !reflect.DeepEqual(um.Update, wantUpdate) {
			t.Fatalf("Update = %#v, want %#v", um.Update, wantUpdate)
		}
		if _, err := bson.Marshal(um.Update); err != nil {
			t.Fatalf("bson.Marshal(Update): %v", err)
		}
	})

	t.Run("all-empty raw struct missing UniqueKey returns ErrMalformedBatch and never emits empty $set", func(t *testing.T) {
		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true))
		defer pipe.Close()

		for _, uks := range [][]string{{"product_id"}, {"_id"}} {
			batch := &anansi.ItemBatch{
				Table:      "catalog",
				Op:         anansi.OpSave,
				UniqueKeys: uks,
				RowCount:   1,
				RawItems:   []any{rawAllEmptyItem{}},
			}
			err := pipe.WriteBatch(ctx, batch)
			if !errors.Is(err, ErrMalformedBatch) {
				t.Fatalf("UniqueKeys=%v err = %v, want ErrMalformedBatch", uks, err)
			}
		}
		if len(db.bulkCalls) != 0 {
			t.Fatalf("expected 0 bulk calls on missing unique keys, got %d", len(db.bulkCalls))
		}
	})

	t.Run("nested BSON UniqueKey path extraction", func(t *testing.T) {
		var item rawNestedItem
		item.Meta.SKU = "nested-42"
		item.Title = "Nested"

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
		if !reflect.DeepEqual(um.Filter, wantFilter) {
			t.Fatalf("Filter = %#v, want %#v", um.Filter, wantFilter)
		}
	})

	t.Run("ConflictIgnore with raw items strips zero non-key _id", func(t *testing.T) {
		oid := bson.NewObjectID()
		batch := &anansi.ItemBatch{
			Table:      "catalog",
			Op:         anansi.OpSave,
			UniqueKeys: []string{"product_id"},
			RowCount:   2,
			RawItems: []any{
				rawStrictIDItem{ID: oid, ProductID: "sku-1"},
				rawStrictIDItem{ProductID: "sku-2"},
			},
		}

		db := &fakeDatabase{}
		pipe := mustNewFakePipeline(t, db, WithUseRawItems(true), WithConflictPolicy(ConflictIgnore))
		defer pipe.Close()

		if err := pipe.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		um0 := db.bulkCalls[0].models[0].(*mongodrv.UpdateOneModel)
		want0 := bson.D{{Key: "$setOnInsert", Value: bson.D{
			{Key: "_id", Value: oid},
			{Key: "product_id", Value: "sku-1"},
		}}}
		if !reflect.DeepEqual(um0.Update, want0) {
			t.Fatalf("row 0 Update = %#v, want %#v", um0.Update, want0)
		}
		um1 := db.bulkCalls[0].models[1].(*mongodrv.UpdateOneModel)
		want1 := bson.D{{Key: "$setOnInsert", Value: bson.D{
			{Key: "product_id", Value: "sku-2"},
		}}}
		if !reflect.DeepEqual(um1.Update, want1) {
			t.Fatalf("row 1 Update = %#v, want %#v", um1.Update, want1)
		}
	})
}

func makeBenchmarkBatch(rows int) *anansi.ItemBatch {
	ids := make([]any, rows)
	skus := make([]any, rows)
	titles := make([]any, rows)
	prices := make([]any, rows)
	active := make([]any, rows)
	for i := range rows {
		ids[i] = int64(i + 1)
		skus[i] = "SKU-00001"
		titles[i] = "High-Performance Crawler Widget"
		prices[i] = 29.99
		active[i] = true
	}
	return &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpSave,
		Columns:    []string{"id", "sku", "title", "price", "active"},
		UniqueKeys: []string{"id"},
		RowCount:   rows,
		Values:     [][]any{ids, skus, titles, prices, active},
	}
}

func BenchmarkBuildBulkWriteModels_500Rows(b *testing.B) {
	batch := makeBenchmarkBatch(500)
	pipe, err := newMongoPipeline(DefaultConfig(), noopDatabase{})
	if err != nil {
		b.Fatalf("newMongoPipeline: %v", err)
	}
	plan, err := pipe.validateAndPlan(batch)
	if err != nil {
		b.Fatalf("validateAndPlan: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		models, err := buildSaveKeyedModels(batch, plan, ConflictUpsert, 0, batch.RowCount)
		if err != nil {
			b.Fatal(err)
		}
		if len(models) != 500 {
			b.Fatalf("len(models) = %d, want 500", len(models))
		}
	}
}

func BenchmarkMongoPipeline_WriteBatch_500Rows(b *testing.B) {
	ctx := context.Background()
	batch := makeBenchmarkBatch(500)
	pipe, err := newMongoPipeline(DefaultConfig(), noopDatabase{})
	if err != nil {
		b.Fatalf("newMongoPipeline: %v", err)
	}
	defer pipe.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := pipe.WriteBatch(ctx, batch); err != nil {
			b.Fatal(err)
		}
	}
}
