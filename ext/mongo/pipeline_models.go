package mongo

import (
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
)

var (
	boolTrue  = true
	boolFalse = false
)

// buildSaveKeyedModels builds UpdateOneModel slices for rows [start, end)
// using contiguous slab allocations to minimize GC pressure (ADR-12).
func buildSaveKeyedModels(
	batch *anansi.ItemBatch,
	plan batchPlan,
	policy ConflictPolicy,
	start, end int,
) ([]mongodrv.WriteModel, error) {
	if plan.useRaw {
		return buildSaveKeyedRawModels(batch, plan, policy, start, end)
	}
	return buildSaveKeyedColumnarModels(batch, plan, policy, start, end), nil
}

func buildSaveKeyedColumnarModels(
	batch *anansi.ItemBatch,
	plan batchPlan,
	policy ConflictPolicy,
	start, end int,
) []mongodrv.WriteModel {
	n := end - start
	numKeys := len(plan.keyCols)
	numCols := len(batch.Columns)

	models := make([]mongodrv.WriteModel, n)
	updModels := make([]mongodrv.UpdateOneModel, n)
	filterSlab := make([]bson.E, n*numKeys)

	if policy == ConflictIgnore {
		docSlab := make([]bson.E, n*numCols)
		updateSlab := make([]bson.E, n)
		dSlab := make([]bson.D, n*3)

		for i := range n {
			r := start + i

			fBase := i * numKeys
			filter := bson.D(filterSlab[fBase : fBase+numKeys : fBase+numKeys])
			for k := range numKeys {
				filter[k] = bson.E{
					Key:   plan.keyCols[k],
					Value: batch.Values[plan.keyIndices[k]][r],
				}
			}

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
					if isIDField(col) && !containsString(plan.keyCols, col) && shouldOmitAutoID(val) {
						continue
					}
					doc = append(doc, bson.E{Key: col, Value: val})
				}
				if len(doc) == 0 {
					doc = filter
				}
			}

			hBase := i * 3
			dSlab[hBase] = filter
			dSlab[hBase+1] = doc

			upd := bson.D(updateSlab[i : i+1 : i+1])
			upd[0] = bson.E{Key: "$setOnInsert", Value: &dSlab[hBase+1]}
			dSlab[hBase+2] = upd

			m := &updModels[i]
			m.Filter = &dSlab[hBase]
			m.Update = &dSlab[hBase+2]
			m.Upsert = &boolTrue
			models[i] = m
		}
		return models
	}

	// ConflictUpsert: partition non-_id columns into $set (plan.setColIndices)
	// and $setOnInsert (plan.insColIndices + non-omitted plan.insIDIndices).
	numSet := len(plan.setColIndices)
	numIns := len(plan.insColIndices)
	numInsID := len(plan.insIDIndices)
	maxIns := numIns + numInsID

	var setDocSlab []bson.E
	if numSet > 0 {
		setDocSlab = make([]bson.E, n*numSet)
	}
	var insDocSlab []bson.E
	if maxIns > 0 {
		insDocSlab = make([]bson.E, n*maxIns)
	}
	updSlots := 1
	if numSet > 0 && maxIns > 0 {
		updSlots = 2
	}
	updateSlab := make([]bson.E, n*updSlots)

	docsPerRow := 2 // filter + upd
	if numSet > 0 {
		docsPerRow++
	}
	if maxIns > 0 {
		docsPerRow++
	}
	dSlab := make([]bson.D, n*docsPerRow)

	for i := range n {
		r := start + i

		fBase := i * numKeys
		filter := bson.D(filterSlab[fBase : fBase+numKeys : fBase+numKeys])
		for k := range numKeys {
			filter[k] = bson.E{
				Key:   plan.keyCols[k],
				Value: batch.Values[plan.keyIndices[k]][r],
			}
		}

		dIdx := i * docsPerRow
		dSlab[dIdx] = filter
		filterPtr := &dSlab[dIdx]
		dIdx++

		uBase := i * updSlots
		upd := bson.D(updateSlab[uBase : uBase : uBase+updSlots])

		if numSet > 0 {
			sBase := i * numSet
			setDoc := bson.D(setDocSlab[sBase : sBase+numSet : sBase+numSet])
			for s, colIdx := range plan.setColIndices {
				setDoc[s] = bson.E{
					Key:   batch.Columns[colIdx],
					Value: batch.Values[colIdx][r],
				}
			}
			dSlab[dIdx] = setDoc
			upd = append(upd, bson.E{Key: "$set", Value: &dSlab[dIdx]})
			dIdx++
		}

		if maxIns > 0 {
			iBase := i * maxIns
			insDoc := bson.D(insDocSlab[iBase : iBase : iBase+maxIns])
			for _, colIdx := range plan.insIDIndices {
				val := batch.Values[colIdx][r]
				if shouldOmitAutoID(val) {
					continue
				}
				insDoc = append(insDoc, bson.E{Key: batch.Columns[colIdx], Value: val})
			}
			for _, colIdx := range plan.insColIndices {
				insDoc = append(insDoc, bson.E{
					Key:   batch.Columns[colIdx],
					Value: batch.Values[colIdx][r],
				})
			}
			if len(insDoc) > 0 {
				dSlab[dIdx] = insDoc
				upd = append(upd, bson.E{Key: "$setOnInsert", Value: &dSlab[dIdx]})
				dIdx++
			}
		}

		if len(upd) == 0 {
			// All columns are key _id fields (e.g., Columns: ["_id"], UniqueKeys: ["_id"]).
			// Emit $setOnInsert with filter keys instead of an invalid empty $set.
			upd = append(upd, bson.E{Key: "$setOnInsert", Value: filterPtr})
		}

		dSlab[dIdx] = upd
		m := &updModels[i]
		m.Filter = filterPtr
		m.Update = &dSlab[dIdx]
		m.Upsert = &boolTrue
		models[i] = m
	}
	return models
}

// buildSaveKeyedRawModels marshals each RawItem to a validated BSON document
// using the Anansi-aware registry, flattens any subdocuments conflicting with
// dotted UniqueKeys/UpdateCols, and partitions fields into $set / $setOnInsert.
func buildSaveKeyedRawModels(
	batch *anansi.ItemBatch,
	plan batchPlan,
	policy ConflictPolicy,
	start, end int,
) ([]mongodrv.WriteModel, error) {
	n := end - start
	numKeys := len(plan.keyCols)

	targetPaths := plan.keyCols
	if len(plan.updateCols) > 0 {
		targetPaths = make([]string, 0, len(plan.keyCols)+len(plan.updateCols))
		targetPaths = append(targetPaths, plan.keyCols...)
		targetPaths = append(targetPaths, plan.updateCols...)
	}

	models := make([]mongodrv.WriteModel, n)
	updModels := make([]mongodrv.UpdateOneModel, n)
	filterSlab := make([]bson.E, n*numKeys)
	upsert := true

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

		fBase := i * numKeys
		filter := bson.D(filterSlab[fBase : fBase+numKeys : fBase+numKeys])
		for k, uk := range plan.keyCols {
			val, ok := lookupBSONPath(doc, uk)
			if !ok {
				return nil, fmt.Errorf("%w: unique key %q missing from marshaled RawItem at row %d",
					ErrMalformedBatch, uk, r)
			}
			filter[k] = bson.E{Key: uk, Value: val}
		}

		flatDoc := flattenTargetedSubdocs(doc, targetPaths)

		var upd bson.D
		if policy == ConflictIgnore {
			insertDoc := make(bson.D, 0, len(flatDoc))
			for _, e := range flatDoc {
				if isIDField(e.Key) && !containsString(plan.keyCols, e.Key) && shouldOmitAutoID(e.Value) {
					continue
				}
				insertDoc = append(insertDoc, e)
			}
			if len(insertDoc) == 0 {
				insertDoc = filter
			}
			upd = bson.D{{Key: "$setOnInsert", Value: insertDoc}}
		} else {
			setDoc := make(bson.D, 0, len(flatDoc))
			insDoc := make(bson.D, 0, len(flatDoc))
			hasExplicitUpd := len(plan.updateCols) > 0

			for _, e := range flatDoc {
				inKeys := containsString(plan.keyCols, e.Key)
				if isIDField(e.Key) {
					if !inKeys && !shouldOmitAutoID(e.Value) {
						insDoc = append(insDoc, e)
					}
					continue
				}
				if !inKeys && (!hasExplicitUpd || containsString(plan.updateCols, e.Key)) {
					setDoc = append(setDoc, e)
				} else {
					insDoc = append(insDoc, e)
				}
			}

			switch {
			case len(setDoc) > 0 && len(insDoc) > 0:
				upd = bson.D{
					{Key: "$set", Value: setDoc},
					{Key: "$setOnInsert", Value: insDoc},
				}
			case len(setDoc) > 0:
				upd = bson.D{{Key: "$set", Value: setDoc}}
			case len(insDoc) > 0:
				upd = bson.D{{Key: "$setOnInsert", Value: insDoc}}
			default:
				upd = bson.D{{Key: "$setOnInsert", Value: filter}}
			}
		}

		m := &updModels[i]
		m.Filter = filter
		m.Update = upd
		m.Upsert = &upsert
		models[i] = m
	}
	return models, nil
}

// buildUpdateModels builds partial-$set UpdateOneModel slices for rows
// [start, end) updating only plan.updateCols (never UniqueKeys).
func buildUpdateModels(
	batch *anansi.ItemBatch,
	plan batchPlan,
	upsert bool,
	start, end int,
) []mongodrv.WriteModel {
	n := end - start
	numKeys := len(plan.keyCols)
	numUpd := len(plan.updateCols)

	models := make([]mongodrv.WriteModel, n)
	updModels := make([]mongodrv.UpdateOneModel, n)
	filterSlab := make([]bson.E, n*numKeys)
	docSlab := make([]bson.E, n*numUpd)
	updateSlab := make([]bson.E, n)
	dSlab := make([]bson.D, n*3)
	upsertPtr := &boolFalse
	if upsert {
		upsertPtr = &boolTrue
	}

	for i := range n {
		r := start + i

		fBase := i * numKeys
		filter := bson.D(filterSlab[fBase : fBase+numKeys : fBase+numKeys])
		for k := range numKeys {
			filter[k] = bson.E{
				Key:   plan.keyCols[k],
				Value: batch.Values[plan.keyIndices[k]][r],
			}
		}

		dBase := i * numUpd
		updateDoc := bson.D(docSlab[dBase : dBase+numUpd : dBase+numUpd])
		for u := range numUpd {
			updateDoc[u] = bson.E{
				Key:   plan.updateCols[u],
				Value: batch.Values[plan.updateIndices[u]][r],
			}
		}

		hBase := i * 3
		dSlab[hBase] = filter
		dSlab[hBase+1] = updateDoc

		upd := bson.D(updateSlab[i : i+1 : i+1])
		upd[0] = bson.E{Key: "$set", Value: &dSlab[hBase+1]}
		dSlab[hBase+2] = upd

		m := &updModels[i]
		m.Filter = &dSlab[hBase]
		m.Update = &dSlab[hBase+2]
		m.Upsert = upsertPtr
		models[i] = m
	}
	return models
}
