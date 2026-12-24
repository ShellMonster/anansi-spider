package mongo

import (
	"context"
	"errors"
	"testing"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/internal/schema"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
)

func TestSSOT_ErrPipelineClosedMatchesRootSentinel(t *testing.T) {
	if !errors.Is(ErrPipelineClosed, anansi.ErrPipelineClosed) {
		t.Fatalf("ext/mongo.ErrPipelineClosed does not match anansi.ErrPipelineClosed")
	}

	db := &fakeDatabase{}
	p, err := newMongoPipeline(DefaultConfig(), db)
	if err != nil {
		t.Fatalf("newMongoPipeline: %v", err)
	}
	_ = p.Close()

	batch := &anansi.ItemBatch{
		Table:    "items",
		Op:       anansi.OpSave,
		Columns:  []string{"id"},
		RowCount: 1,
		Values:   [][]any{{1}},
	}
	if err := p.WriteBatch(context.Background(), batch); !errors.Is(err, anansi.ErrPipelineClosed) {
		t.Fatalf("WriteBatch after Close err = %v, want anansi.ErrPipelineClosed", err)
	}
	if _, err := p.EnsureUniqueIndex(context.Background(), "items", []string{"id"}); !errors.Is(err, anansi.ErrPipelineClosed) {
		t.Fatalf("EnsureUniqueIndex after Close err = %v, want anansi.ErrPipelineClosed", err)
	}
}

func TestSSOT_RawItemSchemaTagAndSnakeCaseParity(t *testing.T) {
	type parityItem struct {
		UserID     string `anansi:",unique"`
		HTTPStatus int
		CustomCol  string `anansi:"custom_name,update"`
		Secret     string `anansi:"-"`
	}

	item := parityItem{
		UserID:     "u-42",
		HTTPStatus: 200,
		CustomCol:  "ok",
		Secret:     "hidden",
	}

	colBatch, err := schema.Extract([]parityItem{item})
	if err != nil {
		t.Fatalf("schema.Extract: %v", err)
	}
	doc, err := marshalRawItemToDoc(item, 0)
	if err != nil {
		t.Fatalf("marshalRawItemToDoc: %v", err)
	}

	if len(doc) != len(colBatch.Columns) {
		t.Fatalf("raw BSON field count = %d (%v), columnar count = %d (%v)", len(doc), doc, len(colBatch.Columns), colBatch.Columns)
	}
	for i, col := range colBatch.Columns {
		if doc[i].Key != col {
			t.Fatalf("field[%d] key = %q, want %q (matching internal/schema)", i, doc[i].Key, col)
		}
	}
	for _, e := range doc {
		if e.Key == "secret" || e.Key == "Secret" {
			t.Fatalf("anansi:\"-\" field leaked into raw BSON doc: %v", doc)
		}
	}
}

func TestSSOT_ValidateAndDedupeFieldsAndBulkWriteExceptionUnwrap(t *testing.T) {
	got, err := validateAndDedupeFields([]string{"a", "b", "a", "c.d", "b"})
	if err != nil {
		t.Fatalf("validateAndDedupeFields: %v", err)
	}
	if len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "c.d" {
		t.Fatalf("got = %v, want [a b c.d]", got)
	}
	if _, err := validateAndDedupeFields([]string{"a", "$bad"}); !errors.Is(err, ErrInvalidFieldName) {
		t.Fatalf("expected ErrInvalidFieldName, got %v", err)
	}

	bweVal := mongodrv.BulkWriteException{
		WriteErrors: []mongodrv.BulkWriteError{{WriteError: mongodrv.WriteError{Index: 0, Code: 11000}}},
	}
	if !isOnlyDuplicateKeyError(bweVal) || !isOnlyDuplicateKeyError(&bweVal) {
		t.Fatal("expected both value and pointer BulkWriteException to match isOnlyDuplicateKeyError")
	}
	if errs, ok := extractBulkWriteErrors(&bweVal); !ok || len(errs) != 1 {
		t.Fatalf("extractBulkWriteErrors(ptr) = (%v, %v), want 1 error", errs, ok)
	}
	if errs, ok := extractBulkWriteErrors(bweVal); !ok || len(errs) != 1 {
		t.Fatalf("extractBulkWriteErrors(val) = (%v, %v), want 1 error", errs, ok)
	}
}
