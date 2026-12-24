package sql

import (
	"fmt"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/jackc/pgx/v5/pgtype"
)

// encodePGSaveChunk encodes batch[start:end) into pgx UNNEST array arguments,
// deduplicating intra-chunk rows that share identical non-NULL UniqueKeys so
// PostgreSQL ON CONFLICT DO UPDATE never fails with SQLSTATE 21000
// ("cannot affect row a second time").
//
// Policy semantics:
//   - ConflictUpsert: last-write-wins (matches sequential upsert execution).
//   - ConflictIgnore: first-write-wins (matches PostgreSQL ON CONFLICT DO NOTHING).
//
// Rows containing SQL NULL in any UniqueKey column are never deduplicated,
// preserving standard PostgreSQL UNIQUE constraint NULL != NULL semantics.
func encodePGSaveChunk(
	batch *anansi.ItemBatch,
	colTypes []string,
	keyIdxs []int,
	policy ConflictPolicy,
	start, end int,
) ([]any, error) {
	numCols := len(batch.Columns)
	n := end - start

	if len(keyIdxs) == 0 || n <= 1 {
		args := make([]any, numCols)
		for c := range numCols {
			arg, err := encodePGColumnSlice(batch.Values[c][start:end], colTypes[c])
			if err != nil {
				return nil, fmt.Errorf("anansi/sql: encode column %q (%s): %w", batch.Columns[c], colTypes[c], err)
			}
			args[c] = arg
		}
		return args, nil
	}

	encodedKeys := make([]any, len(keyIdxs))
	keyTypes := make([]string, len(keyIdxs))
	isKeyCol := make([]int, numCols)
	for i := range isKeyCol {
		isKeyCol[i] = -1
	}
	for k, colIdx := range keyIdxs {
		isKeyCol[colIdx] = k
		keyTypes[k] = colTypes[colIdx]
		arg, err := encodePGColumnSlice(batch.Values[colIdx][start:end], colTypes[colIdx])
		if err != nil {
			return nil, fmt.Errorf("anansi/sql: encode column %q (%s): %w", batch.Columns[colIdx], colTypes[colIdx], err)
		}
		encodedKeys[k] = arg
	}

	keep, changed := dedupPGEncodedKeys(encodedKeys, keyTypes, n, policy)
	args := make([]any, numCols)

	if !changed {
		for c := range numCols {
			if k := isKeyCol[c]; k >= 0 {
				args[c] = encodedKeys[k]
				continue
			}
			arg, err := encodePGColumnSlice(batch.Values[c][start:end], colTypes[c])
			if err != nil {
				return nil, fmt.Errorf("anansi/sql: encode column %q (%s): %w", batch.Columns[c], colTypes[c], err)
			}
			args[c] = arg
		}
		return args, nil
	}

	filtered := make([]any, len(keep))
	for c := range numCols {
		src := batch.Values[c]
		for i, relIdx := range keep {
			filtered[i] = src[start+relIdx]
		}
		arg, err := encodePGColumnSlice(filtered, colTypes[c])
		if err != nil {
			return nil, fmt.Errorf("anansi/sql: encode column %q (%s): %w", batch.Columns[c], colTypes[c], err)
		}
		args[c] = arg
	}
	return args, nil
}

// encodePGUpdateChunk encodes bound columns [uniqueKeys..., updateCols...] for
// batch[start:end), deduplicating intra-chunk rows with identical non-NULL
// UniqueKeys using last-write-wins semantics (S-02).
func encodePGUpdateChunk(
	batch *anansi.ItemBatch,
	boundCols []string,
	boundIdxs []int,
	colTypes []string,
	numKeys int,
	start, end int,
) ([]any, error) {
	numBound := len(boundCols)
	n := end - start

	if numKeys == 0 || n <= 1 {
		args := make([]any, numBound)
		for i, col := range boundCols {
			arg, err := encodePGColumnSlice(batch.Values[boundIdxs[i]][start:end], colTypes[i])
			if err != nil {
				return nil, fmt.Errorf("anansi/sql: encode column %q (%s): %w", col, colTypes[i], err)
			}
			args[i] = arg
		}
		return args, nil
	}

	encodedKeys := make([]any, numKeys)
	for k := range numKeys {
		arg, err := encodePGColumnSlice(batch.Values[boundIdxs[k]][start:end], colTypes[k])
		if err != nil {
			return nil, fmt.Errorf("anansi/sql: encode column %q (%s): %w", boundCols[k], colTypes[k], err)
		}
		encodedKeys[k] = arg
	}

	keep, changed := dedupPGEncodedKeys(encodedKeys, colTypes[:numKeys], n, ConflictUpsert)
	args := make([]any, numBound)
	if !changed {
		copy(args, encodedKeys)
		for i := numKeys; i < numBound; i++ {
			arg, err := encodePGColumnSlice(batch.Values[boundIdxs[i]][start:end], colTypes[i])
			if err != nil {
				return nil, fmt.Errorf("anansi/sql: encode column %q (%s): %w", boundCols[i], colTypes[i], err)
			}
			args[i] = arg
		}
		return args, nil
	}

	filtered := make([]any, len(keep))
	for i, col := range boundCols {
		src := batch.Values[boundIdxs[i]]
		for j, relIdx := range keep {
			filtered[j] = src[start+relIdx]
		}
		arg, err := encodePGColumnSlice(filtered, colTypes[i])
		if err != nil {
			return nil, fmt.Errorf("anansi/sql: encode column %q (%s): %w", col, colTypes[i], err)
		}
		args[i] = arg
	}
	return args, nil
}

func dedupPGEncodedKeys(encodedKeys []any, keyTypes []string, n int, policy ConflictPolicy) ([]int, bool) {
	if len(encodedKeys) == 1 {
		switch s := encodedKeys[0].(type) {
		case []int64:
			return dedupComparableSlice(s, policy)
		case []string:
			if keyTypes[0] != "jsonb" {
				return dedupComparableSlice(s, policy)
			}
		case []pgtype.UUID:
			return dedupPGUUIDSlice(s, policy)
		}
	}

	seen := make(map[string]int, n)
	var keep []int

	b := getSQLBuilder(64)
	defer putSQLBuilder(b)

	for i := range n {
		b.Reset()
		hasNull := false
		for k := range encodedKeys {
			if !appendCanonicalPGKey(b, encodedKeys[k], keyTypes[k], i) {
				hasNull = true
				break
			}
		}
		if hasNull {
			if keep != nil {
				keep = append(keep, i)
			}
			continue
		}
		key := b.String()
		if pos, dup := seen[key]; dup {
			if keep == nil {
				keep = make([]int, i, n)
				for j := range i {
					keep[j] = j
				}
			}
			if policy == ConflictUpsert {
				keep[pos] = i
			}
			continue
		}
		if keep == nil {
			seen[key] = i
		} else {
			seen[key] = len(keep)
			keep = append(keep, i)
		}
	}
	return keep, keep != nil
}
