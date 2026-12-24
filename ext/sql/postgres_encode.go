package sql

import (
	"fmt"
	"math"
)

// encodePGColumnSlice converts a column-major []any slice into a typed Go slice
// compatible with pgx/v5 ArrayCodec for the given PostgreSQL scalar type.
// When no nil elements are present, non-pointer typed slices ([]string,
// []int64, []float64, []bool, []time.Time, [][]byte) are produced for minimal
// allocations; when nil elements are present, pointer slices ([]*T) preserve
// SQL NULL semantics cleanly.
func encodePGColumnSlice(vals []any, pgType string) (any, error) {
	switch pgType {
	case "bigint", "int8":
		return encodePGNullableSlice(vals, toInt64)
	case "integer", "int", "int4":
		return encodePGNullableSlice(vals, toInt32)
	case "smallint", "int2":
		return encodePGNullableSlice(vals, toInt16)
	case "double precision", "float8":
		return encodePGNullableSlice(vals, toFloat64)
	case "real", "float4":
		return encodePGNullableSlice(vals, toFloat32)
	case "boolean", "bool":
		return encodePGNullableSlice(vals, toBool)
	case "timestamptz", "timestamp", "timestamp with time zone", "timestamp without time zone", "date":
		return encodePGNullableSlice(vals, toPGTime)
	case "bytea":
		return encodePGBytesSlice(vals)
	case "jsonb", "json":
		return encodePGJSONSlice(vals)
	case "uuid":
		return encodePGUUIDSlice(vals)
	case "numeric", "decimal":
		return encodePGNumericSlice(vals)
	default:
		// text, varchar, inet, etc. accept []string / []*string cleanly via pgx/v5.
		return encodePGNullableSlice(vals, toString)
	}
}

// encodePGNullableSlice encodes vals in a single pass with an optimistic []T
// fast path, upgrading lazily to []*T only upon encountering the first nil
// element (reusing the contiguous []T backing slice to avoid per-element heap
// allocations).
func encodePGNullableSlice[T any](vals []any, conv func(any) (T, error)) (any, error) {
	out := make([]T, len(vals))
	var ptrs []*T
	for i, raw := range vals {
		v, isNil, err := unwrapPGValue(raw)
		if err != nil {
			return nil, err
		}
		if isNil {
			if ptrs == nil {
				ptrs = make([]*T, len(vals))
				for j := range i {
					ptrs[j] = &out[j]
				}
			}
			continue
		}
		elem, err := conv(v)
		if err != nil {
			return nil, err
		}
		out[i] = elem
		if ptrs != nil {
			ptrs[i] = &out[i]
		}
	}
	if ptrs != nil {
		return ptrs, nil
	}
	return out, nil
}

func toInt32(v any) (int32, error) {
	n, err := toInt64(v)
	if err != nil {
		return 0, err
	}
	if n < math.MinInt32 || n > math.MaxInt32 {
		return 0, fmt.Errorf("value %d overflows int32", n)
	}
	return int32(n), nil
}

func toInt16(v any) (int16, error) {
	n, err := toInt64(v)
	if err != nil {
		return 0, err
	}
	if n < math.MinInt16 || n > math.MaxInt16 {
		return 0, fmt.Errorf("value %d overflows int16", n)
	}
	return int16(n), nil
}

func toFloat32(v any) (float32, error) {
	f, err := toFloat64(v)
	if err != nil {
		return 0, err
	}
	return float32(f), nil
}
