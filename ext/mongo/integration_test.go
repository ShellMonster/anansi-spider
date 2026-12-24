//go:build integration

package mongo

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"
)

type itProduct struct {
	ID    int64   `anansi:"id,unique" bson:"id"`
	Title string  `anansi:"title" bson:"title"`
	Price float64 `anansi:"price" bson:"price"`
}

func TestMongoIntegration_PipelineCRUDAndIdempotency(t *testing.T) {
	uri := os.Getenv("ANANSI_TEST_MONGO_URI")
	if uri == "" {
		t.Skip("ANANSI_TEST_MONGO_URI not set; skipping MongoDB integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := mongodrv.Connect(mongoopts.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("mongo.Connect: %v", err)
	}
	defer func() {
		dCtx, dCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer dCancel()
		_ = client.Disconnect(dCtx)
	}()

	if err := client.Ping(ctx, nil); err != nil {
		t.Fatalf("client.Ping: %v", err)
	}

	dbName := os.Getenv("ANANSI_TEST_MONGO_DB")
	if dbName == "" {
		dbName = "anansi_spider_test"
	}
	db := client.Database(dbName)

	collName := fmt.Sprintf("anansi_it_products_%d", time.Now().UnixNano())
	coll := db.Collection(collName)
	defer func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer dropCancel()
		_ = coll.Drop(dropCtx)
	}()

	pipe, err := NewMongoPipeline(db, WithMaxModelsPerBulk(2))
	if err != nil {
		t.Fatalf("NewMongoPipeline: %v", err)
	}
	defer pipe.Close()

	if _, err := pipe.EnsureUniqueIndex(ctx, collName, []string{"id"}); err != nil {
		t.Fatalf("EnsureUniqueIndex: %v", err)
	}

	// 1. Initial OpSave (chunked: 2 + 1).
	saveBatch := &anansi.ItemBatch{
		Table:      collName,
		Op:         anansi.OpSave,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		RowCount:   3,
		Values: [][]any{
			{int64(1), int64(2), int64(3)},
			{"A", "B", "C"},
			{10.0, 20.0, 30.0},
		},
	}
	if err := pipe.WriteBatch(ctx, saveBatch); err != nil {
		t.Fatalf("initial OpSave: %v", err)
	}

	// 2. Idempotent Upsert updates id=1 and inserts id=4.
	upsertBatch := &anansi.ItemBatch{
		Table:      collName,
		Op:         anansi.OpSave,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		RowCount:   2,
		Values: [][]any{
			{int64(1), int64(4)},
			{"A-v2", "D"},
			{15.5, 40.0},
		},
	}
	if err := pipe.WriteBatch(ctx, upsertBatch); err != nil {
		t.Fatalf("upsert OpSave: %v", err)
	}

	// 3. ConflictIgnore preserves existing id=2 while inserting id=5.
	ignorePipe, err := NewMongoPipeline(db, WithConflictPolicy(ConflictIgnore))
	if err != nil {
		t.Fatalf("NewMongoPipeline(ConflictIgnore): %v", err)
	}
	defer ignorePipe.Close()

	ignoreBatch := &anansi.ItemBatch{
		Table:      collName,
		Op:         anansi.OpSave,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		RowCount:   2,
		Values: [][]any{
			{int64(2), int64(5)},
			{"B-ignored", "E"},
			{999.0, 50.0},
		},
	}
	if err := ignorePipe.WriteBatch(ctx, ignoreBatch); err != nil {
		t.Fatalf("ignore OpSave: %v", err)
	}

	// 4. Keyless OpSave with ConflictIgnore ignores duplicate id=2 and inserts id=6.
	keylessIgnoreBatch := &anansi.ItemBatch{
		Table:    collName,
		Op:       anansi.OpSave,
		Columns:  []string{"id", "title", "price"},
		RowCount: 2,
		Values: [][]any{
			{int64(2), int64(6)},
			{"B-dup", "F"},
			{888.0, 60.0},
		},
	}
	if err := ignorePipe.WriteBatch(ctx, keylessIgnoreBatch); err != nil {
		t.Fatalf("keyless ignore OpSave: %v", err)
	}

	// 5. OpUpdate modifies only price on id=2.
	updBatch := &anansi.ItemBatch{
		Table:      collName,
		Op:         anansi.OpUpdate,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		UpdateCols: []string{"price"},
		RowCount:   1,
		Values:     [][]any{{int64(2)}, {"Ignored"}, {99.5}},
	}
	if err := pipe.WriteBatch(ctx, updBatch); err != nil {
		t.Fatalf("OpUpdate: %v", err)
	}

	checkDoc := func(id int64, wantTitle string, wantPrice float64) {
		t.Helper()
		var got itProduct
		if err := coll.FindOne(ctx, bson.D{{Key: "id", Value: id}}).Decode(&got); err != nil {
			t.Fatalf("FindOne id=%d: %v", id, err)
		}
		if got.Title != wantTitle || got.Price != wantPrice {
			t.Fatalf("id=%d = (%q, %v), want (%q, %v)", id, got.Title, got.Price, wantTitle, wantPrice)
		}
	}

	checkDoc(1, "A-v2", 15.5)
	checkDoc(2, "B", 99.5)
	checkDoc(3, "C", 30.0)
	checkDoc(4, "D", 40.0)
	checkDoc(5, "E", 50.0)
	checkDoc(6, "F", 60.0)
}
