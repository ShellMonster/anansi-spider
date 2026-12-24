package schema

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"
	"unique"
)

// ColumnarBatch is a root-independent columnar extraction result that the root
// package converts directly into *anansi.ItemBatch.
type ColumnarBatch struct {
	Table      string
	Columns    []string
	UniqueKeys []string
	UpdateCols []string
	RowCount   int
	Values     [][]any
	RawItems   []any
}

// Extract converts a typed slice of structs or pointers to structs (or []any
// containing homogeneous structs/*structs) into a column-major ColumnarBatch
// with zero map[string]any allocations.
func Extract[T any](items []T) (*ColumnarBatch, error) {
	elemType := reflect.TypeFor[T]()
	if elemType == nil || elemType.Kind() == reflect.Interface {
		raw := make([]any, len(items))
		for i := range items {
			raw[i] = items[i]
		}
		return ExtractAny(raw)
	}

	s, err := Compile(elemType)
	if err != nil {
		return nil, err
	}

	n := len(items)
	numCols := len(s.fields)
	values := make([][]any, numCols)
	if numCols > 0 && n > 0 {
		allValues := make([]any, numCols*n)
		for c := range numCols {
			values[c] = allValues[c*n : (c+1)*n : (c+1)*n]
		}
	} else {
		for c := range numCols {
			values[c] = make([]any, 0)
		}
	}
	rawItems := make([]any, n)

	tableName := s.Table
	if n == 0 {
		return &ColumnarBatch{
			Table:      tableName,
			Columns:    slices.Clone(s.Columns),
			UniqueKeys: slices.Clone(s.UniqueKeys),
			UpdateCols: slices.Clone(s.UpdateCols),
			RowCount:   0,
			Values:     values,
			RawItems:   rawItems,
		}, nil
	}

	if elemType.Kind() == reflect.Pointer {
		sliceVal := reflect.ValueOf(items)
		for i := range n {
			rv := sliceVal.Index(i)
			if rv.IsNil() {
				return nil, fmt.Errorf("schema: nil item at index %d", i)
			}
			rawItems[i] = items[i]
			if i == 0 && s.hasDynamicTable {
				if tn, ok := rawItems[0].(TableNamer); ok {
					if dynamic := strings.TrimSpace(tn.TableName()); dynamic != "" {
						tableName = unique.Make(dynamic).Value()
					}
				}
			}
			rv = rv.Elem()
			for c, f := range s.fields {
				if f.fastIndex >= 0 {
					values[c][i] = rv.Field(f.fastIndex).Interface()
				} else {
					values[c][i] = rv.FieldByIndex(f.index).Interface()
				}
			}
		}
	} else {
		// Box items[i] into rawItems[i] first so reflect.ValueOf(rawItems[i])
		// has flagAddr == 0 and Field().Interface() reuses interior offsets
		// with zero per-field heap allocations (M2).
		for i := range n {
			rawItems[i] = items[i]
			if i == 0 && s.hasDynamicTable && !s.pointerTableName {
				if tn, ok := rawItems[0].(TableNamer); ok {
					if dynamic := strings.TrimSpace(tn.TableName()); dynamic != "" {
						tableName = unique.Make(dynamic).Value()
					}
				}
			}
			rv := reflect.ValueOf(rawItems[i])
			for c, f := range s.fields {
				if f.fastIndex >= 0 {
					values[c][i] = rv.Field(f.fastIndex).Interface()
				} else {
					values[c][i] = rv.FieldByIndex(f.index).Interface()
				}
			}
		}
	}

	return &ColumnarBatch{
		Table:      tableName,
		Columns:    slices.Clone(s.Columns),
		UniqueKeys: slices.Clone(s.UniqueKeys),
		UpdateCols: slices.Clone(s.UpdateCols),
		RowCount:   n,
		Values:     values,
		RawItems:   rawItems,
	}, nil
}

// ExtractAny converts an untyped slice of homogeneous structs or pointers to
// structs into a column-major ColumnarBatch with zero map[string]any allocations.
func ExtractAny(items []any) (*ColumnarBatch, error) {
	if len(items) == 0 {
		return nil, errors.New("schema: cannot extract columnar batch from empty slice")
	}

	firstRV, err := derefStructValue(items[0])
	if err != nil {
		return nil, fmt.Errorf("schema: item at index 0: %w", err)
	}
	s, err := Compile(firstRV.Type())
	if err != nil {
		return nil, err
	}

	tableName := s.Table
	if s.hasDynamicTable {
		if tn, ok := items[0].(TableNamer); ok {
			if dynamic := strings.TrimSpace(tn.TableName()); dynamic != "" {
				tableName = unique.Make(dynamic).Value()
			}
		}
	}

	n := len(items)
	numCols := len(s.fields)
	values := make([][]any, numCols)
	if numCols > 0 && n > 0 {
		allValues := make([]any, numCols*n)
		for c := range numCols {
			values[c] = allValues[c*n : (c+1)*n : (c+1)*n]
		}
	} else {
		for c := range numCols {
			values[c] = make([]any, 0)
		}
	}
	rawItems := make([]any, n)

	for i, item := range items {
		rv := firstRV
		if i > 0 {
			rv, err = derefStructValue(item)
			if err != nil {
				return nil, fmt.Errorf("schema: item at index %d: %w", i, err)
			}
			if rv.Type() != s.StructType {
				return nil, fmt.Errorf("schema: item at index %d has type %s, want %s", i, rv.Type(), s.StructType)
			}
		}

		rawItems[i] = item
		for c, f := range s.fields {
			if f.fastIndex >= 0 {
				values[c][i] = rv.Field(f.fastIndex).Interface()
			} else {
				values[c][i] = rv.FieldByIndex(f.index).Interface()
			}
		}
	}

	return &ColumnarBatch{
		Table:      tableName,
		Columns:    slices.Clone(s.Columns),
		UniqueKeys: slices.Clone(s.UniqueKeys),
		UpdateCols: slices.Clone(s.UpdateCols),
		RowCount:   n,
		Values:     values,
		RawItems:   rawItems,
	}, nil
}

// Fingerprint computes a deterministic "fp1:" SHA-256 fingerprint for item
// using its UniqueKeys (or all non-zero columns if the schema has no UniqueKeys).
func Fingerprint(item any) (string, error) {
	rv, err := derefStructValue(item)
	if err != nil {
		return "", err
	}
	s, err := Compile(rv.Type())
	if err != nil {
		return "", err
	}
	return s.fingerprintValue(rv, item)
}

// Fingerprint computes a deterministic "fp1:" SHA-256 fingerprint for item
// against this compiled Schema.
func (s *Schema) Fingerprint(item any) (string, error) {
	if s == nil {
		return "", errors.New("schema: nil schema")
	}
	rv, err := derefStructValue(item)
	if err != nil {
		return "", err
	}
	if rv.Type() != s.StructType {
		return "", fmt.Errorf("schema: item type %s does not match schema %s", rv.Type(), s.StructType)
	}
	return s.fingerprintValue(rv, item)
}

func (s *Schema) fingerprintValue(rv reflect.Value, raw any) (string, error) {
	tableName := s.Table
	if s.hasDynamicTable {
		if tn, ok := raw.(TableNamer); ok {
			if dynamic := strings.TrimSpace(tn.TableName()); dynamic != "" {
				tableName = dynamic
			}
		}
	}

	h := sha256.New()
	writeLenPrefixed(h, tableName)

	if len(s.uniqueFieldIdxs) > 0 {
		h.Write([]byte{'U'})
		for _, idx := range s.uniqueFieldIdxs {
			f := s.fields[idx]
			fv := fieldValue(rv, f)
			writeLenPrefixed(h, f.name)
			hashReflectValue(h, fv)
		}
	} else {
		h.Write([]byte{'A'})
		for _, f := range s.fields {
			fv := fieldValue(rv, f)
			if fv.IsZero() {
				continue
			}
			writeLenPrefixed(h, f.name)
			hashReflectValue(h, fv)
		}
	}

	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	var out [4 + sha256.Size*2]byte
	out[0], out[1], out[2], out[3] = 'f', 'p', '1', ':'
	hex.Encode(out[4:], sum[:])
	return string(out[:]), nil
}

func fieldValue(rv reflect.Value, f fieldSpec) reflect.Value {
	if f.fastIndex >= 0 {
		return rv.Field(f.fastIndex)
	}
	return rv.FieldByIndex(f.index)
}

func derefStructValue(item any) (reflect.Value, error) {
	if item == nil {
		return reflect.Value{}, errors.New("nil item")
	}
	rv := reflect.ValueOf(item)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return reflect.Value{}, errors.New("nil pointer item")
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return reflect.Value{}, fmt.Errorf("expected struct or *struct, got %s", rv.Kind())
	}
	return rv, nil
}

func writeLenPrefixed(h interface{ Write([]byte) (int, error) }, s string) {
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(s)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write([]byte(s))
}

func writeLenPrefixedBytes(h interface{ Write([]byte) (int, error) }, b []byte) {
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(b)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write(b)
}

func hashReflectValue(h interface{ Write([]byte) (int, error) }, v reflect.Value) {
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		if v.IsNil() {
			_, _ = h.Write([]byte{0})
			return
		}
		v = v.Elem()
	}

	_, _ = h.Write([]byte{byte(v.Kind())})

	if v.Type() == timeType {
		t := v.Interface().(time.Time)
		writeLenPrefixed(h, t.UTC().Format(time.RFC3339Nano))
		return
	}

	var numBuf [8]byte
	switch v.Kind() {
	case reflect.String:
		writeLenPrefixed(h, v.String())
	case reflect.Bool:
		if v.Bool() {
			_, _ = h.Write([]byte{1})
		} else {
			_, _ = h.Write([]byte{0})
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		binary.LittleEndian.PutUint64(numBuf[:], uint64(v.Int()))
		_, _ = h.Write(numBuf[:])
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		binary.LittleEndian.PutUint64(numBuf[:], v.Uint())
		_, _ = h.Write(numBuf[:])
	case reflect.Float32, reflect.Float64:
		f := v.Float()
		if f == 0 {
			f = 0 // normalize -0.0
		}
		binary.LittleEndian.PutUint64(numBuf[:], math.Float64bits(f))
		_, _ = h.Write(numBuf[:])
	case reflect.Slice:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			writeLenPrefixedBytes(h, v.Bytes())
			return
		}
		binary.LittleEndian.PutUint64(numBuf[:], uint64(v.Len()))
		_, _ = h.Write(numBuf[:])
		for i := range v.Len() {
			hashReflectValue(h, v.Index(i))
		}
	default:
		writeLenPrefixed(h, fmt.Sprint(v.Interface()))
	}
}
