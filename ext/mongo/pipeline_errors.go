package mongo

import (
	"errors"

	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
)

// asBulkWriteException unwraps either a pointer (*BulkWriteException) or value
// (BulkWriteException) from err. A typed-nil *BulkWriteException still reports
// matched=true with a zero value so callers never fall through to driver
// helpers that panic on nil pointers.
func asBulkWriteException(err error) (mongodrv.BulkWriteException, bool) {
	var bwePtr *mongodrv.BulkWriteException
	if errors.As(err, &bwePtr) {
		if bwePtr == nil {
			return mongodrv.BulkWriteException{}, true
		}
		return *bwePtr, true
	}
	var bwe mongodrv.BulkWriteException
	if errors.As(err, &bwe) {
		return bwe, true
	}
	return mongodrv.BulkWriteException{}, false
}

// isOnlyDuplicateKeyError returns true only when every server write error in
// err is a MongoDB duplicate key error and no write concern error occurred.
// Unlike mongo.IsDuplicateKeyError alone, this never masks mixed non-duplicate
// errors inside a BulkWriteException or WriteException.
func isOnlyDuplicateKeyError(err error) bool {
	if err == nil {
		return false
	}

	if bwe, ok := asBulkWriteException(err); ok {
		return isOnlyDupBulkWriteException(bwe)
	}

	var wePtr *mongodrv.WriteException
	if errors.As(err, &wePtr) {
		return wePtr != nil && isOnlyDupWriteException(*wePtr)
	}
	var we mongodrv.WriteException
	if errors.As(err, &we) {
		return isOnlyDupWriteException(we)
	}

	return mongodrv.IsDuplicateKeyError(err)
}

func isOnlyDupBulkWriteException(bwe mongodrv.BulkWriteException) bool {
	if bwe.WriteConcernError != nil || len(bwe.WriteErrors) == 0 {
		return false
	}
	for _, we := range bwe.WriteErrors {
		if !mongodrv.IsDuplicateKeyError(we.WriteError) {
			return false
		}
	}
	return true
}

func isOnlyDupWriteException(we mongodrv.WriteException) bool {
	if we.WriteConcernError != nil || len(we.WriteErrors) == 0 {
		return false
	}
	for _, e := range we.WriteErrors {
		if !mongodrv.IsDuplicateKeyError(e) {
			return false
		}
	}
	return true
}

func extractBulkWriteErrors(err error) ([]mongodrv.BulkWriteError, bool) {
	bwe, ok := asBulkWriteException(err)
	if !ok || !isOnlyDupBulkWriteException(bwe) {
		return nil, false
	}
	return bwe.WriteErrors, true
}

// extractDupRetryModels returns the subset of models to retry after a pure
// E11000 BulkWriteException on keyed ConflictUpsert (SERVER-14322). When
// ordered is true, MongoDB halts at the first failing index so the entire tail
// starting at the earliest failing index must be retried.
func extractDupRetryModels(models []mongodrv.WriteModel, err error, ordered bool) ([]mongodrv.WriteModel, bool) {
	writeErrs, ok := extractBulkWriteErrors(err)
	if !ok {
		return nil, false
	}
	if ordered {
		minIdx := len(models)
		for _, we := range writeErrs {
			if we.Index < 0 || we.Index >= len(models) {
				return nil, false
			}
			if we.Index < minIdx {
				minIdx = we.Index
			}
		}
		if minIdx >= len(models) {
			return nil, false
		}
		return models[minIdx:], true
	}

	retry := make([]mongodrv.WriteModel, 0, len(writeErrs))
	seen := make([]bool, len(models))
	for _, we := range writeErrs {
		if we.Index < 0 || we.Index >= len(models) {
			return nil, false
		}
		if seen[we.Index] {
			continue
		}
		seen[we.Index] = true
		retry = append(retry, models[we.Index])
	}
	return retry, len(retry) > 0
}

// extractDupUpdateModels returns any *mongo.UpdateOneModel entries that failed
// with E11000 in an unordered keyless OpSave chunk so concurrent _id upsert
// races are retried once while pure InsertOne duplicates are ignored.
func extractDupUpdateModels(models []mongodrv.WriteModel, err error) []mongodrv.WriteModel {
	writeErrs, ok := extractBulkWriteErrors(err)
	if !ok {
		return nil
	}
	var retry []mongodrv.WriteModel
	seen := make([]bool, len(models))
	for _, we := range writeErrs {
		if we.Index < 0 || we.Index >= len(models) || seen[we.Index] {
			continue
		}
		seen[we.Index] = true
		if _, isUpd := models[we.Index].(*mongodrv.UpdateOneModel); isUpd {
			retry = append(retry, models[we.Index])
		}
	}
	return retry
}
