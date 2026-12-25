package js

import (
	"fmt"
	"math/big"
	"reflect"
	"time"

	"github.com/grafana/sobek"
)

const maxCloneDepth = 64

var (
	mapStringAnyType = reflect.TypeOf((map[string]any)(nil))
	sliceAnyType     = reflect.TypeOf(([]any)(nil))
	anyType          = reflect.TypeOf((*any)(nil)).Elem()
	durationType     = reflect.TypeOf(time.Duration(0))
	timePtrType      = reflect.TypeOf((*time.Time)(nil))
	durationPtrType  = reflect.TypeOf((*time.Duration)(nil))
	bigIntValType    = reflect.TypeOf(big.Int{})
	uint64Type       = reflect.TypeOf(uint64(0))
)

type cloneVisitKey struct {
	ptr uintptr
	typ reflect.Type
}

func cloneGlobalsMap(src map[string]any) (map[string]any, error) {
	if len(src) == 0 {
		return nil, nil
	}
	dst := make(map[string]any, len(src))
	visited := make(map[cloneVisitKey]struct{})
	for k, v := range src {
		cloned, err := cloneValueRec(v, 0, visited)
		if err != nil {
			return nil, fmt.Errorf("anansi/js: global %q: %w", truncateLabel(k), err)
		}
		dst[k] = cloned
	}
	return dst, nil
}

func cloneValue(v any) (any, error) {
	return cloneValueRec(v, 0, make(map[cloneVisitKey]struct{}))
}

func cloneValueRec(v any, depth int, visited map[cloneVisitKey]struct{}) (any, error) {
	if v == nil {
		return nil, nil
	}
	if depth > maxCloneDepth {
		return nil, fmt.Errorf("%w: nesting depth exceeds %d", ErrInvalidConfig, maxCloneDepth)
	}

	switch x := v.(type) {
	case bool, string,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64:
		return x, nil
	case uintptr:
		// Normalize uintptr to uint64 so sobek converts it to a native JS
		// number instead of wrapping it in objectGoReflect.
		return uint64(x), nil
	case time.Duration:
		return int64(x), nil
	case *time.Duration:
		if x == nil {
			return nil, nil
		}
		return int64(*x), nil
	case time.Time:
		// Normalize time.Time to an RFC3339Nano string so its exported Go
		// methods are never exposed via sobek objectGoReflect.
		return x.UTC().Format(time.RFC3339Nano), nil
	case *time.Time:
		if x == nil {
			return nil, nil
		}
		return x.UTC().Format(time.RFC3339Nano), nil
	case *big.Int:
		if x == nil {
			return nil, nil
		}
		// sobek maps *big.Int natively to JS BigInt (not objectGoReflect).
		return new(big.Int).Set(x), nil
	case big.Int:
		return new(big.Int).Set(&x), nil
	case []byte:
		if x == nil {
			return nil, nil
		}
		cp := make([]byte, len(x))
		copy(cp, x)
		return cp, nil
	case sobek.Value, *sobek.Runtime, sobek.Proxy, sobek.ArrayBuffer:
		return nil, fmt.Errorf("%w: unsupported runtime value %T", ErrInvalidConfig, v)
	case map[string]any:
		if x == nil {
			return nil, nil
		}
		key := cloneVisitKey{ptr: reflect.ValueOf(x).Pointer(), typ: mapStringAnyType}
		if _, seen := visited[key]; seen {
			return nil, fmt.Errorf("%w: circular reference detected", ErrInvalidConfig)
		}
		visited[key] = struct{}{}
		defer delete(visited, key)

		cp := make(map[string]any, len(x))
		for k, elem := range x {
			c, err := cloneValueRec(elem, depth+1, visited)
			if err != nil {
				return nil, err
			}
			cp[k] = c
		}
		return cp, nil
	case []any:
		if x == nil {
			return nil, nil
		}
		if len(x) > 0 {
			key := cloneVisitKey{ptr: reflect.ValueOf(x).Pointer(), typ: sliceAnyType}
			if _, seen := visited[key]; seen {
				return nil, fmt.Errorf("%w: circular reference detected", ErrInvalidConfig)
			}
			visited[key] = struct{}{}
			defer delete(visited, key)
		}
		cp := make([]any, len(x))
		for i, elem := range x {
			c, err := cloneValueRec(elem, depth+1, visited)
			if err != nil {
				return nil, err
			}
			cp[i] = c
		}
		return cp, nil
	}

	return cloneReflectValue(reflect.ValueOf(v), depth, visited)
}

func cloneReflectValue(rv reflect.Value, depth int, visited map[cloneVisitKey]struct{}) (any, error) {
	rt := rv.Type()
	if hasExportedMethods(rt) {
		return nil, fmt.Errorf("%w: type %s exposes host Go methods", ErrInvalidConfig, rt)
	}

	switch rv.Kind() {
	case reflect.Bool:
		return rv.Bool(), nil
	case reflect.String:
		return rv.String(), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int(), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return rv.Uint(), nil
	case reflect.Float32, reflect.Float64:
		return rv.Float(), nil

	case reflect.Slice:
		return cloneReflectSlice(rv, depth, visited)

	case reflect.Array:
		return cloneReflectArray(rv, depth, visited)

	case reflect.Map:
		return cloneReflectMap(rv, depth, visited)

	case reflect.Pointer:
		if rv.IsNil() {
			return nil, nil
		}
		key := cloneVisitKey{ptr: rv.Pointer(), typ: rt}
		if _, seen := visited[key]; seen {
			return nil, fmt.Errorf("%w: circular reference detected", ErrInvalidConfig)
		}
		visited[key] = struct{}{}
		defer delete(visited, key)
		return cloneValueRec(rv.Elem().Interface(), depth+1, visited)

	case reflect.Struct:
		return cloneReflectStruct(rv, depth, visited)

	default:
		return nil, fmt.Errorf("%w: unsupported value type %s", ErrInvalidConfig, rt)
	}
}

func cloneReflectSlice(rv reflect.Value, depth int, visited map[cloneVisitKey]struct{}) (any, error) {
	elemType := rv.Type().Elem()
	if hasDisallowedMethods(elemType) {
		return nil, fmt.Errorf("%w: slice element type %s exposes host Go methods", ErrInvalidConfig, elemType)
	}
	if rv.IsNil() {
		return nil, nil
	}
	if rv.Len() > 0 {
		key := cloneVisitKey{ptr: rv.Pointer(), typ: rv.Type()}
		if _, seen := visited[key]; seen {
			return nil, fmt.Errorf("%w: circular reference detected", ErrInvalidConfig)
		}
		visited[key] = struct{}{}
		defer delete(visited, key)
	}
	cp := make([]any, rv.Len())
	for i := 0; i < rv.Len(); i++ {
		c, err := cloneValueRec(rv.Index(i).Interface(), depth+1, visited)
		if err != nil {
			return nil, err
		}
		cp[i] = c
	}
	return cp, nil
}

func cloneReflectArray(rv reflect.Value, depth int, visited map[cloneVisitKey]struct{}) (any, error) {
	elemType := rv.Type().Elem()
	if hasDisallowedMethods(elemType) {
		return nil, fmt.Errorf("%w: array element type %s exposes host Go methods", ErrInvalidConfig, elemType)
	}
	cp := make([]any, rv.Len())
	for i := 0; i < rv.Len(); i++ {
		c, err := cloneValueRec(rv.Index(i).Interface(), depth+1, visited)
		if err != nil {
			return nil, err
		}
		cp[i] = c
	}
	return cp, nil
}

func cloneReflectMap(rv reflect.Value, depth int, visited map[cloneVisitKey]struct{}) (any, error) {
	keyType := rv.Type().Key()
	if !isSafePrimitiveKind(keyType.Kind()) {
		return nil, fmt.Errorf("%w: unsupported map key type %s", ErrInvalidConfig, keyType)
	}
	if hasExportedMethods(keyType) && keyType != durationType {
		return nil, fmt.Errorf("%w: map key type %s exposes host Go methods", ErrInvalidConfig, keyType)
	}
	elemType := rv.Type().Elem()
	if hasDisallowedMethods(elemType) {
		return nil, fmt.Errorf("%w: map value type %s exposes host Go methods", ErrInvalidConfig, elemType)
	}
	if rv.IsNil() {
		return nil, nil
	}
	key := cloneVisitKey{ptr: rv.Pointer(), typ: rv.Type()}
	if _, seen := visited[key]; seen {
		return nil, fmt.Errorf("%w: circular reference detected", ErrInvalidConfig)
	}
	visited[key] = struct{}{}
	defer delete(visited, key)

	if keyType.Kind() == reflect.String {
		cp := make(map[string]any, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			c, err := cloneValueRec(iter.Value().Interface(), depth+1, visited)
			if err != nil {
				return nil, err
			}
			cp[iter.Key().String()] = c
		}
		return cp, nil
	}

	plainKeyType := plainPrimitiveType(keyType.Kind())
	cp := reflect.MakeMapWithSize(reflect.MapOf(plainKeyType, anyType), rv.Len())
	iter := rv.MapRange()
	for iter.Next() {
		c, err := cloneValueRec(iter.Value().Interface(), depth+1, visited)
		if err != nil {
			return nil, err
		}
		normKey := plainPrimitiveValue(iter.Key())
		if c == nil {
			cp.SetMapIndex(normKey, reflect.Zero(anyType))
		} else {
			cp.SetMapIndex(normKey, reflect.ValueOf(c))
		}
	}
	return cp.Interface(), nil
}

func cloneReflectStruct(rv reflect.Value, depth int, visited map[cloneVisitKey]struct{}) (any, error) {
	rt := rv.Type()
	numFields := rt.NumField()
	cp := make(map[string]any, numFields)
	for i := 0; i < numFields; i++ {
		field := rt.Field(i)
		if !field.IsExported() {
			return nil, fmt.Errorf("%w: struct %s has unexported field %q", ErrInvalidConfig, rt, field.Name)
		}
		c, err := cloneValueRec(rv.Field(i).Interface(), depth+1, visited)
		if err != nil {
			return nil, err
		}
		cp[field.Name] = c
	}
	return cp, nil
}

func hasExportedMethods(t reflect.Type) bool {
	if t == nil {
		return false
	}
	if t.NumMethod() > 0 {
		return true
	}
	if t.Kind() != reflect.Pointer && reflect.PointerTo(t).NumMethod() > 0 {
		return true
	}
	return false
}

func hasDisallowedMethods(t reflect.Type) bool {
	if !hasExportedMethods(t) {
		return false
	}
	switch t {
	case timeType, timePtrType, durationType, durationPtrType, bigIntType, bigIntValType:
		return false
	default:
		return true
	}
}

func plainPrimitiveType(k reflect.Kind) reflect.Type {
	switch k {
	case reflect.Bool:
		return boolType
	case reflect.String:
		return stringType
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return int64Type
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return uint64Type
	default:
		return float64Type
	}
}

func plainPrimitiveValue(rv reflect.Value) reflect.Value {
	switch rv.Kind() {
	case reflect.Bool:
		return reflect.ValueOf(rv.Bool())
	case reflect.String:
		return reflect.ValueOf(rv.String())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return reflect.ValueOf(rv.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return reflect.ValueOf(rv.Uint())
	default:
		return reflect.ValueOf(rv.Float())
	}
}

func isSafePrimitiveKind(k reflect.Kind) bool {
	switch k {
	case reflect.Bool, reflect.String,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64:
		return true
	default:
		return false
	}
}
