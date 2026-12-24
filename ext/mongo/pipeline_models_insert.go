package mongo

import (
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
)

// buildSaveInsertModels builds WriteModel slices for keyless OpSave rows
// [start, end). Auto-generated zero ObjectID / nil _id fields are omitted so
// MongoDB generates distinct ObjectIDs (M-02). Under ConflictUpsert, rows with
// an explicit non-omitted "_id" are emitted as idempotent UpdateOne upserts on
// "_id" (Invariant 5 / M-03).
func buildSaveInsertModels(
	batch *anansi.ItemBatch,
	plan batchPlan,
	policy ConflictPolicy,
	start, end int,
) ([]mongodrv.WriteModel, error) {
	n := end - start
	numCols := len(batch.Columns)

	models := make([]mongodrv.WriteModel, n)
	if plan.useRaw {
		return buildSaveInsertRawModels(batch, policy, models, start, end)
	}

	// Columnar path: slab-allocate elements and bson.D headers (M4).
	docSlab := make([]bson.E, n*numCols)
	if policy == ConflictUpsert && plan.exactIDColIdx >= 0 {
		return buildSaveInsertColumnarUpsertID(batch, plan, models, docSlab, start, end), nil
	}

	insModels := make([]mongodrv.InsertOneModel, n)
	dSlab := make([]bson.D, n)
	for i := range n {
		r := start + i
		dBase := i * numCols
		var doc bson.D
		if !plan.hasIDCol {
			doc = bson.D(docSlab[dBase : dBase+numCols : dBase+numCols])
			for c := range numCols {
				doc[c] = bson.E{
					Key:   batch.Columns[c],
					Value: batch.Values[c][r],
				}
			}
		} else {
			doc = bson.D(docSlab[dBase : dBase : dBase+numCols])
			for c := range numCols {
				col := batch.Columns[c]
				val := batch.Values[c][r]
				if isIDField(col) && shouldOmitAutoID(val) {
					continue
				}
				doc = append(doc, bson.E{Key: col, Value: val})
			}
		}
		dSlab[i] = doc
		m := &insModels[i]
		m.Document = &dSlab[i]
		models[i] = m
	}
	return models, nil
}

func buildSaveInsertColumnarUpsertID(
	batch *anansi.ItemBatch,
	plan batchPlan,
	models []mongodrv.WriteModel,
	docSlab []bson.E,
	start, end int,
) []mongodrv.WriteModel {
	n := end - start
	numCols := len(batch.Columns)
	idColIdx := plan.exactIDColIdx

	updModels := make([]mongodrv.UpdateOneModel, n)
	insModels := make([]mongodrv.InsertOneModel, n)
	filterSlab := make([]bson.E, n)
	updateSlab := make([]bson.E, n)
	dSlab := make([]bson.D, n*3)

	for i := range n {
		r := start + i
		idVal := batch.Values[idColIdx][r]
		dBase := i * numCols
		hBase := i * 3

		if shouldOmitAutoID(idVal) {
			doc := bson.D(docSlab[dBase : dBase : dBase+numCols])
			for c := range numCols {
				col := batch.Columns[c]
				val := batch.Values[c][r]
				if isIDField(col) && shouldOmitAutoID(val) {
					continue
				}
				doc = append(doc, bson.E{Key: col, Value: val})
			}
			dSlab[hBase] = doc
			im := &insModels[i]
			im.Document = &dSlab[hBase]
			models[i] = im
			continue
		}

		filterSlab[i] = bson.E{Key: "_id", Value: idVal}
		dSlab[hBase] = bson.D(filterSlab[i : i+1 : i+1])
		filterPtr := &dSlab[hBase]

		setDoc := bson.D(docSlab[dBase : dBase : dBase+numCols])
		for c := range numCols {
			if c == idColIdx || isIDField(batch.Columns[c]) {
				continue
			}
			setDoc = append(setDoc, bson.E{Key: batch.Columns[c], Value: batch.Values[c][r]})
		}

		upd := bson.D(updateSlab[i : i+1 : i+1])
		if len(setDoc) > 0 {
			dSlab[hBase+1] = setDoc
			upd[0] = bson.E{Key: "$set", Value: &dSlab[hBase+1]}
		} else {
			upd[0] = bson.E{Key: "$setOnInsert", Value: filterPtr}
		}
		dSlab[hBase+2] = upd

		um := &updModels[i]
		um.Filter = filterPtr
		um.Update = &dSlab[hBase+2]
		um.Upsert = &boolTrue
		models[i] = um
	}
	return models
}

func buildSaveInsertRawModels(
	batch *anansi.ItemBatch,
	policy ConflictPolicy,
	models []mongodrv.WriteModel,
	start, end int,
) ([]mongodrv.WriteModel, error) {
	n := end - start
	insModels := make([]mongodrv.InsertOneModel, n)
	var updModels []mongodrv.UpdateOneModel
	dSlab := make([]bson.D, n)

	for i := range n {
		r := start + i
		raw := batch.RawItems[r]
		if isNilValue(raw) {
			return nil, fmt.Errorf("%w: nil RawItem at row %d", ErrMalformedBatch, r)
		}
		doc, err := marshalRawItemToDoc(raw, r)
		if err != nil {
			return nil, err
		}
		doc = stripAutoOmitIDs(doc)

		if policy == ConflictUpsert {
			if idVal, hasID := findTopLevelID(doc); hasID {
				if updModels == nil {
					updModels = make([]mongodrv.UpdateOneModel, n)
				}
				filter := bson.D{{Key: "_id", Value: idVal}}
				setDoc := make(bson.D, 0, len(doc)-1)
				for _, e := range doc {
					if isIDField(e.Key) {
						continue
					}
					setDoc = append(setDoc, e)
				}
				var upd bson.D
				if len(setDoc) > 0 {
					upd = bson.D{{Key: "$set", Value: setDoc}}
				} else {
					upd = bson.D{{Key: "$setOnInsert", Value: filter}}
				}
				um := &updModels[i]
				um.Filter = filter
				um.Update = upd
				um.Upsert = &boolTrue
				models[i] = um
				continue
			}
		}

		dSlab[i] = doc
		im := &insModels[i]
		im.Document = &dSlab[i]
		models[i] = im
	}
	return models, nil
}

func stripAutoOmitIDs(doc bson.D) bson.D {
	needsFilter := false
	for _, e := range doc {
		if isIDField(e.Key) && shouldOmitAutoID(e.Value) {
			needsFilter = true
			break
		}
	}
	if !needsFilter {
		return doc
	}
	out := make(bson.D, 0, len(doc)-1)
	for _, e := range doc {
		if isIDField(e.Key) && shouldOmitAutoID(e.Value) {
			continue
		}
		out = append(out, e)
	}
	return out
}

func findTopLevelID(doc bson.D) (any, bool) {
	for _, e := range doc {
		if e.Key == "_id" {
			return e.Value, true
		}
	}
	return nil, false
}
