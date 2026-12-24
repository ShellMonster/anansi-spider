package mongo

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/ShellMonster/anansi-spider/anansi"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"
)

// collectionWriter wraps the narrow subset of *mongo.Collection used by
// MongoPipeline so unit tests can inspect exact []mongo.WriteModel slices and
// index specifications without a live MongoDB server.
type collectionWriter interface {
	BulkWrite(
		ctx context.Context,
		models []mongodrv.WriteModel,
		opts ...mongoopts.Lister[mongoopts.BulkWriteOptions],
	) (*mongodrv.BulkWriteResult, error)
	CreateIndex(ctx context.Context, model mongodrv.IndexModel) (string, error)
	ListIndexes(ctx context.Context) ([]bson.D, error)
}

// databaseHandle resolves per-collection writers and optionally disconnects
// the backing MongoDB client.
type databaseHandle interface {
	Collection(name string) collectionWriter
	Disconnect(ctx context.Context) error
}

type mongoDatabaseHandle struct {
	db *mongodrv.Database
}

func (h *mongoDatabaseHandle) Collection(name string) collectionWriter {
	return &mongoCollectionWriter{coll: h.db.Collection(name)}
}

func (h *mongoDatabaseHandle) Disconnect(ctx context.Context) error {
	if h.db == nil {
		return nil
	}
	client := h.db.Client()
	if client == nil {
		return nil
	}
	return client.Disconnect(ctx)
}

type mongoCollectionWriter struct {
	coll *mongodrv.Collection
}

func (w *mongoCollectionWriter) BulkWrite(
	ctx context.Context,
	models []mongodrv.WriteModel,
	opts ...mongoopts.Lister[mongoopts.BulkWriteOptions],
) (*mongodrv.BulkWriteResult, error) {
	return w.coll.BulkWrite(ctx, models, opts...)
}

func (w *mongoCollectionWriter) CreateIndex(ctx context.Context, model mongodrv.IndexModel) (string, error) {
	return w.coll.Indexes().CreateOne(ctx, model)
}

func (w *mongoCollectionWriter) ListIndexes(ctx context.Context) ([]bson.D, error) {
	cur, err := w.coll.Indexes().List(ctx)
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	var specs []bson.D
	if err := cur.All(ctx, &specs); err != nil {
		return nil, err
	}
	return specs, nil
}

// MongoPipeline implements anansi.Pipeline using chunked MongoDB v2 BulkWrite
// operations built directly from columnar ItemBatch slices (ordered bson.D,
// zero []map[string]any overhead) or native RawItems (ADR-07, ADR-12,
// Invariant 5).
type MongoPipeline struct {
	db     databaseHandle
	cfg    Config
	closed atomic.Bool

	ensuredIndexes      sync.Map
	ensuredIndexesCount atomic.Int64
}

var _ anansi.Pipeline = (*MongoPipeline)(nil)

// NewMongoPipeline constructs a MongoPipeline backed by db with functional
// options.
func NewMongoPipeline(db *mongodrv.Database, opts ...Option) (*MongoPipeline, error) {
	if db == nil {
		return nil, ErrNilDatabase
	}
	cfg := DefaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return newMongoPipeline(cfg, &mongoDatabaseHandle{db: db})
}

// NewMongoPipelineWithConfig constructs a MongoPipeline backed by db using an
// explicit Config struct.
func NewMongoPipelineWithConfig(db *mongodrv.Database, cfg Config) (*MongoPipeline, error) {
	if db == nil {
		return nil, ErrNilDatabase
	}
	return newMongoPipeline(cfg, &mongoDatabaseHandle{db: db})
}

func newMongoPipeline(cfg Config, handle databaseHandle) (*MongoPipeline, error) {
	if isNilValue(handle) {
		return nil, ErrNilDatabase
	}
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	return &MongoPipeline{
		db:  handle,
		cfg: cfg,
	}, nil
}

// WriteBatch persists batch to MongoDB using chunked BulkWrite calls.
func (p *MongoPipeline) WriteBatch(ctx context.Context, batch *anansi.ItemBatch) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.closed.Load() {
		return ErrPipelineClosed
	}
	if batch == nil || batch.RowCount == 0 {
		return nil
	}

	plan, err := p.validateAndPlan(batch)
	if err != nil {
		return err
	}

	if p.cfg.AutoEnsureUniqueIndex && len(plan.keyCols) > 0 {
		if err := p.ensureUniqueIndexCached(ctx, batch.Table, plan.keyCols); err != nil {
			return err
		}
	}

	cw := p.db.Collection(batch.Table)
	if isNilValue(cw) {
		return ErrNilCollection
	}

	switch batch.Op {
	case anansi.OpSave:
		if len(plan.keyCols) > 0 {
			return p.writeSaveKeyed(ctx, cw, batch, plan)
		}
		return p.writeSaveInsert(ctx, cw, batch, plan)
	case anansi.OpUpdate:
		return p.writeUpdate(ctx, cw, batch, plan)
	default:
		return fmt.Errorf("%w: %d", ErrUnsupportedOp, batch.Op)
	}
}

// Close marks the pipeline closed and optionally disconnects the underlying
// MongoDB client if WithCloseClient(true) was configured. Close is idempotent.
func (p *MongoPipeline) Close() error {
	if p.closed.Swap(true) {
		return nil
	}
	if !p.cfg.CloseClient || isNilValue(p.db) {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), p.cfg.CloseTimeout)
	defer cancel()
	return p.db.Disconnect(ctx)
}

func (p *MongoPipeline) bulkWriteOpts(ordered bool) *mongoopts.BulkWriteOptionsBuilder {
	opts := mongoopts.BulkWrite().SetOrdered(ordered)
	if p.cfg.BypassDocumentValidation {
		opts.SetBypassDocumentValidation(true)
	}
	return opts
}

func (p *MongoPipeline) writeSaveKeyed(
	ctx context.Context,
	cw collectionWriter,
	batch *anansi.ItemBatch,
	plan batchPlan,
) error {
	// ConflictIgnore always executes unordered so a duplicate-key collision
	// (e.g., concurrent upsert race or secondary unique index) never halts
	// remaining models in the same BulkWrite chunk.
	ordered := p.cfg.Ordered && p.cfg.ConflictPolicy != ConflictIgnore
	opts := p.bulkWriteOpts(ordered)
	chunkSize := p.cfg.MaxModelsPerBulk

	for start := 0; start < batch.RowCount; start += chunkSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(start+chunkSize, batch.RowCount)
		models, err := buildSaveKeyedModels(batch, plan, p.cfg.ConflictPolicy, start, end)
		if err != nil {
			return err
		}
		if _, err := cw.BulkWrite(ctx, models, opts); err != nil {
			if p.cfg.ConflictPolicy == ConflictIgnore && isOnlyDuplicateKeyError(err) {
				continue
			}
			// Concurrent keyed upserts on a new unique key can race in MongoDB
			// (SERVER-14322) and return E11000 for the losing upsert; retry the
			// E11000-failed models (or remaining tail when ordered) once.
			if p.cfg.ConflictPolicy == ConflictUpsert {
				if retryModels, ok := extractDupRetryModels(models, err, ordered); ok {
					if err := ctx.Err(); err != nil {
						return err
					}
					if _, retryErr := cw.BulkWrite(ctx, retryModels, opts); retryErr != nil {
						return fmt.Errorf("anansi/mongo: bulk save %q [%d:%d] retry: %w", batch.Table, start, end, retryErr)
					}
					continue
				}
			}
			return fmt.Errorf("anansi/mongo: bulk save %q [%d:%d]: %w", batch.Table, start, end, err)
		}
	}
	return nil
}

func (p *MongoPipeline) writeSaveInsert(
	ctx context.Context,
	cw collectionWriter,
	batch *anansi.ItemBatch,
	plan batchPlan,
) error {
	// OpSave without UniqueKeys always runs unordered so ignore-mode duplicate
	// keys never halt remaining inserts in the same BulkWrite chunk.
	opts := p.bulkWriteOpts(false)
	chunkSize := p.cfg.MaxModelsPerBulk

	for start := 0; start < batch.RowCount; start += chunkSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(start+chunkSize, batch.RowCount)
		models, err := buildSaveInsertModels(batch, plan, p.cfg.ConflictPolicy, start, end)
		if err != nil {
			return err
		}
		if _, err := cw.BulkWrite(ctx, models, opts); err != nil {
			if isOnlyDuplicateKeyError(err) {
				// System Invariant 5: keyless OpSave must be idempotent under
				// both ConflictIgnore and default ConflictUpsert. Retry any
				// _id UpdateOne upsert races once and ignore pure InsertOne E11000.
				if p.cfg.ConflictPolicy == ConflictUpsert {
					if retryModels := extractDupUpdateModels(models, err); len(retryModels) > 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
						if _, retryErr := cw.BulkWrite(ctx, retryModels, opts); retryErr != nil && !isOnlyDuplicateKeyError(retryErr) {
							return fmt.Errorf("anansi/mongo: bulk insert %q [%d:%d] retry: %w", batch.Table, start, end, retryErr)
						}
					}
				}
				continue
			}
			return fmt.Errorf("anansi/mongo: bulk insert %q [%d:%d]: %w", batch.Table, start, end, err)
		}
	}
	return nil
}

func (p *MongoPipeline) writeUpdate(
	ctx context.Context,
	cw collectionWriter,
	batch *anansi.ItemBatch,
	plan batchPlan,
) error {
	opts := p.bulkWriteOpts(p.cfg.Ordered)
	chunkSize := p.cfg.MaxModelsPerBulk

	for start := 0; start < batch.RowCount; start += chunkSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(start+chunkSize, batch.RowCount)
		models := buildUpdateModels(batch, plan, p.cfg.UpsertOnUpdate, start, end)
		if _, err := cw.BulkWrite(ctx, models, opts); err != nil {
			return fmt.Errorf("anansi/mongo: bulk update %q [%d:%d]: %w", batch.Table, start, end, err)
		}
	}
	return nil
}
