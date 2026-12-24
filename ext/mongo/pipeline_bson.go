package mongo

import (
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type batchPlan struct {
	useRaw        bool
	keyCols       []string
	keyIndices    []int
	updateCols    []string
	updateIndices []int

	hasIDCol      bool
	exactIDColIdx int // index of exact "_id" column in batch.Columns, or -1
	idInKeys      bool
	setColIndices []int
	insColIndices []int
	insIDIndices  []int
}

func validateAndDedupeFields(fields []string) ([]string, error) {
	if len(fields) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(fields))
	for _, f := range fields {
		if err := validateFieldName(f); err != nil {
			return nil, err
		}
		if !containsString(out, f) {
			out = append(out, f)
		}
	}
	return out, nil
}

func (p *MongoPipeline) validateAndPlan(batch *anansi.ItemBatch) (batchPlan, error) {
	if err := ValidateCollectionName(batch.Table); err != nil {
		return batchPlan{}, err
	}
	if batch.RowCount < 0 {
		return batchPlan{}, fmt.Errorf("%w: negative RowCount %d", ErrMalformedBatch, batch.RowCount)
	}
	if batch.Op != anansi.OpSave && batch.Op != anansi.OpUpdate {
		return batchPlan{}, fmt.Errorf("%w: %d", ErrUnsupportedOp, batch.Op)
	}

	var plan batchPlan
	plan.exactIDColIdx = -1
	if p.cfg.UseRawItems && batch.Op == anansi.OpSave && len(batch.RawItems) > 0 {
		if len(batch.RawItems) != batch.RowCount {
			return batchPlan{}, fmt.Errorf("%w: len(RawItems)=%d != RowCount=%d",
				ErrMalformedBatch, len(batch.RawItems), batch.RowCount)
		}
		plan.useRaw = true
	}

	if plan.useRaw {
		keyCols, err := validateAndDedupeFields(batch.UniqueKeys)
		if err != nil {
			return batchPlan{}, err
		}
		for _, uk := range keyCols {
			if isIDField(uk) {
				plan.idInKeys = true
			}
		}
		plan.keyCols = keyCols

		updCols, err := validateAndDedupeFields(batch.UpdateCols)
		if err != nil {
			return batchPlan{}, err
		}
		plan.updateCols = updCols

		if len(plan.keyCols) > 0 || len(plan.updateCols) > 0 {
			combined := make([]string, 0, len(plan.keyCols)+len(plan.updateCols))
			combined = append(combined, plan.keyCols...)
			for _, uc := range plan.updateCols {
				if !containsString(combined, uc) {
					combined = append(combined, uc)
				}
			}
			if err := validateNoPathConflicts(combined); err != nil {
				return batchPlan{}, err
			}
		}
		return plan, nil
	}

	lookup, err := anansi.ValidateItemBatch(batch, validateFieldName)
	if err != nil {
		if errors.Is(err, ErrInvalidFieldName) {
			return batchPlan{}, err
		}
		return batchPlan{}, fmt.Errorf("%w: %w", ErrMalformedBatch, err)
	}
	if err := validateNoPathConflicts(batch.Columns); err != nil {
		return batchPlan{}, err
	}

	// Resolve deduplicated UniqueKeys (already validated against Columns).
	if len(batch.UniqueKeys) > 0 {
		keyCols := make([]string, 0, len(batch.UniqueKeys))
		keyIndices := make([]int, 0, len(batch.UniqueKeys))
		for _, uk := range batch.UniqueKeys {
			if !containsString(keyCols, uk) {
				idx, _ := lookup.Index(uk)
				keyCols = append(keyCols, uk)
				keyIndices = append(keyIndices, idx)
				if isIDField(uk) {
					plan.idInKeys = true
				}
			}
		}
		plan.keyCols = keyCols
		plan.keyIndices = keyIndices
	}

	if batch.Op == anansi.OpSave {
		for i, col := range batch.Columns {
			if isIDField(col) {
				plan.hasIDCol = true
				if col == "_id" {
					plan.exactIDColIdx = i
				}
			}
		}
	}

	if batch.Op == anansi.OpSave && len(plan.keyCols) > 0 {
		// Partition columns for OpSave (ConflictUpsert):
		// - $set: non-key, non-_id columns permitted by UpdateCols (or all
		//   non-key, non-_id columns when UpdateCols is empty).
		// - $setOnInsert: remaining non-_id columns (UniqueKeys and non-UpdateCols)
		//   plus non-key _id columns when not auto-generated.
		updateSource := batch.UpdateCols
		if len(updateSource) == 0 {
			updateSource = batch.Columns
		}
		inSet := make([]bool, len(batch.Columns))
		setIndices := make([]int, 0, len(updateSource))
		for _, col := range updateSource {
			if isIDField(col) || containsString(plan.keyCols, col) {
				continue
			}
			idx, _ := lookup.Index(col)
			if !inSet[idx] {
				inSet[idx] = true
				setIndices = append(setIndices, idx)
			}
		}
		insIndices := make([]int, 0, len(batch.Columns)-len(setIndices))
		var insIDIndices []int
		for i, col := range batch.Columns {
			if inSet[i] {
				continue
			}
			if isIDField(col) {
				if !containsString(plan.keyCols, col) {
					insIDIndices = append(insIDIndices, i)
				}
				continue
			}
			insIndices = append(insIndices, i)
		}
		plan.setColIndices = setIndices
		plan.insColIndices = insIndices
		plan.insIDIndices = insIDIndices
	}

	if batch.Op == anansi.OpUpdate {
		if len(plan.keyCols) == 0 {
			return batchPlan{}, ErrMissingUniqueKeys
		}
		source := batch.UpdateCols
		if len(source) == 0 {
			source = batch.Columns
		}
		updCols := make([]string, 0, len(source))
		updIndices := make([]int, 0, len(source))
		for _, col := range source {
			if isIDField(col) || containsString(plan.keyCols, col) || containsString(updCols, col) {
				continue
			}
			idx, _ := lookup.Index(col)
			updCols = append(updCols, col)
			updIndices = append(updIndices, idx)
		}
		if len(updCols) == 0 {
			return batchPlan{}, ErrNoUpdateColumns
		}
		plan.updateCols = updCols
		plan.updateIndices = updIndices
	}

	return plan, nil
}

func isIDField(name string) bool {
	return name == "_id" || strings.HasPrefix(name, "_id.")
}

func lookupBSONPath(doc bson.D, path string) (any, bool) {
	cur := doc
	rem := path
	for {
		seg, rest, hasDot := strings.Cut(rem, ".")
		var found any
		ok := false
		for _, e := range cur {
			if e.Key == seg {
				found = e.Value
				ok = true
				break
			}
		}
		if !ok {
			return nil, false
		}
		if !hasDot {
			return found, true
		}
		nested, isDoc := found.(bson.D)
		if !isDoc {
			return nil, false
		}
		cur = nested
		rem = rest
	}
}

// shouldOmitAutoID reports whether a non-key _id value should be omitted from
// $setOnInsert so MongoDB generates an ObjectID on insert. Only nil, nil
// pointers/interfaces, and zero 12-byte ObjectIDs (bson.ObjectID{} / [12]byte{})
// are omitted; explicit scalar primary keys such as 0, "", or false are kept.
func shouldOmitAutoID(v any) bool {
	if v == nil {
		return true
	}
	switch x := v.(type) {
	case bson.ObjectID:
		return x.IsZero()
	case *bson.ObjectID:
		return x == nil || x.IsZero()
	}
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			return true
		}
		rv = rv.Elem()
	}
	if rv.Kind() == reflect.Array && rv.Len() == 12 && rv.Type().Elem().Kind() == reflect.Uint8 {
		return rv.IsZero()
	}
	return false
}

func containsString(ss []string, target string) bool {
	for _, s := range ss {
		if s == target {
			return true
		}
	}
	return false
}

func isNilValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return rv.IsNil()
	default:
		return false
	}
}
