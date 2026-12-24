package mongo

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"
)

// MongoDB server error codes returned when an index already exists with
// conflicting options (85) or key specs/name (86).
const (
	mongoErrIndexOptionsConflict  = 85
	mongoErrIndexKeySpecsConflict = 86
)

// EnsureUniqueIndex creates an ascending unique index on collection for
// uniqueKeys. If uniqueKeys contains only "_id", MongoDB's built-in "_id_"
// index already enforces uniqueness and "_id_" is returned without issuing a
// createIndexes command.
func (p *MongoPipeline) EnsureUniqueIndex(ctx context.Context, collection string, uniqueKeys []string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if p.closed.Load() {
		return "", ErrPipelineClosed
	}
	if err := ValidateCollectionName(collection); err != nil {
		return "", err
	}
	cw := p.db.Collection(collection)
	if isNilValue(cw) {
		return "", ErrNilCollection
	}
	return ensureUniqueIndex(ctx, cw, uniqueKeys)
}

// EnsureUniqueIndex creates an ascending unique index on coll for uniqueKeys.
// If uniqueKeys contains only "_id", MongoDB's built-in "_id_" index already
// enforces uniqueness and "_id_" is returned without issuing a createIndexes
// command.
func EnsureUniqueIndex(ctx context.Context, coll *mongodrv.Collection, uniqueKeys []string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if coll == nil {
		return "", ErrNilCollection
	}
	if err := ValidateCollectionName(coll.Name()); err != nil {
		return "", err
	}
	return ensureUniqueIndex(ctx, &mongoCollectionWriter{coll: coll}, uniqueKeys)
}

func ensureUniqueIndex(ctx context.Context, cw collectionWriter, uniqueKeys []string) (string, error) {
	if len(uniqueKeys) == 0 {
		return "", fmt.Errorf("%w: uniqueKeys must be non-empty", ErrMalformedBatch)
	}
	deduped, err := validateAndDedupeFields(uniqueKeys)
	if err != nil {
		return "", err
	}
	if len(deduped) == 1 && deduped[0] == "_id" {
		return "_id_", nil
	}

	keys := make(bson.D, len(deduped))
	for i, k := range deduped {
		keys[i] = bson.E{Key: k, Value: int32(1)}
	}
	model := mongodrv.IndexModel{
		Keys:    keys,
		Options: mongoopts.Index().SetUnique(true),
	}
	name, err := cw.CreateIndex(ctx, model)
	if err != nil {
		if isIndexOptionsConflict(err) {
			if existing, ok := findMatchingUniqueIndex(ctx, cw, deduped); ok {
				return existing, nil
			}
		}
		return "", fmt.Errorf("anansi/mongo: create unique index: %w", err)
	}
	return name, nil
}

func (p *MongoPipeline) ensureUniqueIndexCached(ctx context.Context, collection string, keyCols []string) error {
	cacheKey := collection + "\x00" + strings.Join(keyCols, "\x00")
	if _, ok := p.ensuredIndexes.Load(cacheKey); ok {
		return nil
	}
	if _, err := p.EnsureUniqueIndex(ctx, collection, keyCols); err != nil {
		return err
	}
	if p.ensuredIndexesCount.Load() < maxEnsuredIndexCache {
		if _, loaded := p.ensuredIndexes.LoadOrStore(cacheKey, struct{}{}); !loaded {
			p.ensuredIndexesCount.Add(1)
		}
	}
	return nil
}

func isIndexOptionsConflict(err error) bool {
	if err == nil {
		return false
	}
	var srvErr mongodrv.ServerError
	if errors.As(err, &srvErr) &&
		(srvErr.HasErrorCode(mongoErrIndexOptionsConflict) || srvErr.HasErrorCode(mongoErrIndexKeySpecsConflict)) {
		return true
	}
	var cmdErr mongodrv.CommandError
	if errors.As(err, &cmdErr) &&
		(cmdErr.Code == mongoErrIndexOptionsConflict || cmdErr.Code == mongoErrIndexKeySpecsConflict) {
		return true
	}
	return false
}

func findMatchingUniqueIndex(ctx context.Context, cw collectionWriter, wantKeys []string) (string, bool) {
	specs, err := cw.ListIndexes(ctx)
	if err != nil {
		return "", false
	}
	for _, spec := range specs {
		var (
			name         string
			unique       bool
			incompatible bool
			indexKeys    bson.D
		)
		for _, e := range spec {
			switch e.Key {
			case "name":
				if s, ok := e.Value.(string); ok {
					name = s
				}
			case "unique":
				if b, ok := e.Value.(bool); ok {
					unique = b
				}
			case "partialFilterExpression", "expireAfterSeconds", "collation", "wildcardProjection":
				if e.Value != nil {
					incompatible = true
				}
			case "sparse", "hidden":
				if b, ok := e.Value.(bool); ok && b {
					incompatible = true
				}
			case "key":
				if d, ok := e.Value.(bson.D); ok {
					indexKeys = d
				}
			}
		}
		if !unique || incompatible || len(indexKeys) != len(wantKeys) {
			continue
		}
		matched := true
		for i, k := range wantKeys {
			if indexKeys[i].Key != k || !isAscendingIndexVal(indexKeys[i].Value) {
				matched = false
				break
			}
		}
		if matched {
			return name, true
		}
	}
	return "", false
}

func isAscendingIndexVal(v any) bool {
	switch x := v.(type) {
	case int32:
		return x == 1
	case int64:
		return x == 1
	case int:
		return x == 1
	case float64:
		return x == 1
	default:
		return false
	}
}
