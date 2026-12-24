package sql

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// dedupMySQLUpdateRows deduplicates normalized row-major OpUpdate arguments
// sharing identical non-NULL UniqueKeys (columns 0..numKeys-1) using
// last-write-wins semantics (S-02). Rows with NULL in any UniqueKey are never
// deduplicated (SQL NULL != NULL).
func dedupMySQLUpdateRows(normArgs []any, numBound, numKeys, rowCount int) ([]any, int) {
	if rowCount <= 1 || numKeys == 0 {
		return normArgs, rowCount
	}

	seen := make(map[string]int, rowCount)
	var keep []int

	b := getSQLBuilder(64)
	defer putSQLBuilder(b)

	for r := range rowCount {
		base := r * numBound
		b.Reset()
		hasNull := false
		for k := range numKeys {
			if !appendCanonicalMySQLKey(b, normArgs[base+k]) {
				hasNull = true
				break
			}
		}
		if hasNull {
			if keep != nil {
				keep = append(keep, r)
			}
			continue
		}
		key := b.String()
		if pos, dup := seen[key]; dup {
			if keep == nil {
				keep = make([]int, r, rowCount)
				for j := range r {
					keep[j] = j
				}
			}
			keep[pos] = r // last-write-wins
			continue
		}
		if keep == nil {
			seen[key] = r
		} else {
			seen[key] = len(keep)
			keep = append(keep, r)
		}
	}

	if keep == nil {
		return normArgs, rowCount
	}

	compacted := make([]any, len(keep)*numBound)
	for i, srcRow := range keep {
		copy(compacted[i*numBound:(i+1)*numBound], normArgs[srcRow*numBound:(srcRow+1)*numBound])
	}
	return compacted, len(keep)
}

func appendCanonicalMySQLKey(b *strings.Builder, v any) bool {
	if v == nil {
		return false
	}
	switch x := v.(type) {
	case string:
		writeLenPrefixed(b, x)
	case []byte:
		if x == nil {
			return false
		}
		b.WriteString(strconv.Itoa(len(x)))
		b.WriteByte(':')
		b.Write(x)
		b.WriteByte(';')
	case bool:
		writeLenPrefixed(b, strconv.FormatBool(x))
	case int:
		writeLenPrefixed(b, strconv.FormatInt(int64(x), 10))
	case int8:
		writeLenPrefixed(b, strconv.FormatInt(int64(x), 10))
	case int16:
		writeLenPrefixed(b, strconv.FormatInt(int64(x), 10))
	case int32:
		writeLenPrefixed(b, strconv.FormatInt(int64(x), 10))
	case int64:
		writeLenPrefixed(b, strconv.FormatInt(x, 10))
	case uint64:
		writeLenPrefixed(b, strconv.FormatUint(x, 10))
	case float32:
		writeCanonicalFloat64(b, float64(x))
	case float64:
		writeCanonicalFloat64(b, x)
	case time.Time:
		writeCanonicalTime(b, x)
	default:
		writeLenPrefixed(b, fmt.Sprint(v))
	}
	return true
}
