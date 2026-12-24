package sql

import (
	"cmp"
	"encoding/json/jsontext"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

// dedupComparableSlice detects duplicate ordered keys with an O(n) zero-alloc
// strictly-monotonic fast path and lazy keep-slice allocation (M5).
func dedupComparableSlice[T cmp.Ordered](vals []T, policy ConflictPolicy) ([]int, bool) {
	n := len(vals)
	if n <= 1 {
		return nil, false
	}
	// Fast path: strictly increasing or strictly decreasing slices have zero duplicates.
	if vals[1] > vals[0] {
		strict := true
		for i := 2; i < n; i++ {
			if !(vals[i] > vals[i-1]) {
				strict = false
				break
			}
		}
		if strict {
			return nil, false
		}
	} else if vals[1] < vals[0] {
		strict := true
		for i := 2; i < n; i++ {
			if !(vals[i] < vals[i-1]) {
				strict = false
				break
			}
		}
		if strict {
			return nil, false
		}
	}

	seen := make(map[T]int, n)
	var keep []int
	for i, v := range vals {
		if pos, dup := seen[v]; dup {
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
			seen[v] = i
		} else {
			seen[v] = len(keep)
			keep = append(keep, i)
		}
	}
	return keep, keep != nil
}

func dedupPGUUIDSlice(vals []pgtype.UUID, policy ConflictPolicy) ([]int, bool) {
	n := len(vals)
	seen := make(map[[16]byte]int, n)
	var keep []int
	for i, u := range vals {
		if !u.Valid {
			if keep != nil {
				keep = append(keep, i)
			}
			continue
		}
		if pos, dup := seen[u.Bytes]; dup {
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
			seen[u.Bytes] = i
		} else {
			seen[u.Bytes] = len(keep)
			keep = append(keep, i)
		}
	}
	return keep, keep != nil
}

// appendCanonicalPGKey writes a length-prefixed canonical key token for row i
// of an encoded PG column slice. Returns false when the element is SQL NULL.
func appendCanonicalPGKey(b *strings.Builder, col any, colType string, i int) bool {
	switch s := col.(type) {
	case []string:
		v := s[i]
		if colType == "jsonb" {
			v = canonicalPGJSONB(v)
		}
		writeLenPrefixed(b, v)
	case []*string:
		if s[i] == nil {
			return false
		}
		v := *s[i]
		if colType == "jsonb" {
			v = canonicalPGJSONB(v)
		}
		writeLenPrefixed(b, v)
	case []int64:
		writeLenPrefixed(b, strconv.FormatInt(s[i], 10))
	case []*int64:
		if s[i] == nil {
			return false
		}
		writeLenPrefixed(b, strconv.FormatInt(*s[i], 10))
	case []int32:
		writeLenPrefixed(b, strconv.FormatInt(int64(s[i]), 10))
	case []*int32:
		if s[i] == nil {
			return false
		}
		writeLenPrefixed(b, strconv.FormatInt(int64(*s[i]), 10))
	case []int16:
		writeLenPrefixed(b, strconv.FormatInt(int64(s[i]), 10))
	case []*int16:
		if s[i] == nil {
			return false
		}
		writeLenPrefixed(b, strconv.FormatInt(int64(*s[i]), 10))
	case []float64:
		writeCanonicalFloat64(b, s[i])
	case []*float64:
		if s[i] == nil {
			return false
		}
		writeCanonicalFloat64(b, *s[i])
	case []float32:
		writeCanonicalFloat64(b, float64(s[i]))
	case []*float32:
		if s[i] == nil {
			return false
		}
		writeCanonicalFloat64(b, float64(*s[i]))
	case []bool:
		writeLenPrefixed(b, strconv.FormatBool(s[i]))
	case []*bool:
		if s[i] == nil {
			return false
		}
		writeLenPrefixed(b, strconv.FormatBool(*s[i]))
	case []time.Time:
		writeCanonicalTime(b, s[i])
	case []*time.Time:
		if s[i] == nil {
			return false
		}
		writeCanonicalTime(b, *s[i])
	case [][]byte:
		if s[i] == nil {
			return false
		}
		b.WriteString(strconv.Itoa(len(s[i])))
		b.WriteByte(':')
		b.Write(s[i])
		b.WriteByte(';')
	case []pgtype.UUID:
		if !s[i].Valid {
			return false
		}
		b.WriteString("16:")
		b.Write(s[i].Bytes[:])
		b.WriteByte(';')
	case []pgtype.Numeric:
		if !s[i].Valid {
			return false
		}
		writeLenPrefixed(b, canonicalPGNumeric(s[i]))
	default:
		writeLenPrefixed(b, fmt.Sprint(col))
	}
	return true
}

func writeLenPrefixed(b *strings.Builder, s string) {
	b.WriteString(strconv.Itoa(len(s)))
	b.WriteByte(':')
	b.WriteString(s)
	b.WriteByte(';')
}

func writeCanonicalFloat64(b *strings.Builder, f float64) {
	if f == 0 {
		f = 0 // normalize -0.0 to +0.0
	}
	if math.IsNaN(f) {
		writeLenPrefixed(b, "NaN")
		return
	}
	writeLenPrefixed(b, strconv.FormatUint(math.Float64bits(f), 16))
}

func writeCanonicalTime(b *strings.Builder, t time.Time) {
	u := t.UTC()
	var buf [32]byte
	s := strconv.AppendInt(buf[:0], u.Unix(), 10)
	s = append(s, '.')
	s = strconv.AppendInt(s, int64(u.Nanosecond()), 10)
	b.WriteString(strconv.Itoa(len(s)))
	b.WriteByte(':')
	b.Write(s)
	b.WriteByte(';')
}

var bigTen = big.NewInt(10)

func canonicalPGJSONB(s string) string {
	v := jsontext.Value([]byte(s))
	if err := v.Canonicalize(jsontext.CanonicalizeRawInts(false)); err != nil {
		return s
	}
	return string(v)
}

func canonicalPGNumeric(n pgtype.Numeric) string {
	if n.NaN {
		return "NaN"
	}
	if n.InfinityModifier != pgtype.Finite {
		return strconv.Itoa(int(n.InfinityModifier)) + "Inf"
	}
	if n.Int == nil || n.Int.Sign() == 0 {
		return "0"
	}
	mant := new(big.Int).Set(n.Int)
	exp := n.Exp
	rem := new(big.Int)
	q := new(big.Int)
	for {
		q.QuoRem(mant, bigTen, rem)
		if rem.Sign() != 0 {
			break
		}
		mant.Set(q)
		exp++
	}
	return mant.String() + "e" + strconv.FormatInt(int64(exp), 10)
}
