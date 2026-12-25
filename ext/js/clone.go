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
		uint, uint8, uint16, uint32, uint64, uintptr,
		float32, float64,
		time.Time:
		return x, nil
	case *time.Time:
		if x == nil {
			return nil, nil
		}
		return *x, nil
	case *big.Int:
		if x == nil {
			return nil, nil
		}
		return new(big.Int).Set(x), nil
	case []byte:
		if x == nil {
			return ([]byte)(nil), nil
		}
		cp := make([]byte, len(x))
		copy(cp, x)
		return cp, nil
	case sobek.Value, *sobek.Runtime, sobek.Proxy, sobek.ArrayBuffer:
		return nil, fmt.Errorf("%w: unsupported runtime value %T", ErrInvalidConfig, v)
	case map[string]any:
		if x == nil {
			return (map[string]any)(nil), nil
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
			return ([]any)(nil), nil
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
	switch rv.Kind() {
	case reflect.Bool, reflect.String,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64:
		return rv.Interface(), nil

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
		key := cloneVisitKey{ptr: rv.Pointer(), typ: rv.Type()}
		if _, seen := visited[key]; seen {
			return nil, fmt.Errorf("%w: circular reference detected", ErrInvalidConfig)
		}
		visited[key] = struct{}{}
		defer delete(visited, key)
		return cloneValueRec(rv.Elem().Interface(), depth+1, visited)

	case reflect.Struct:
		return cloneReflectStruct(rv, depth, visited)

	default:
		return nil, fmt.Errorf("%w: unsupported value type %s", ErrInvalidConfig, rv.Type())
	}
}

func cloneReflectSlice(rv reflect.Value, depth int, visited map[cloneVisitKey]struct{}) (any, error) {
	if rv.IsNil() {
		return reflect.Zero(rv.Type()).Interface(), nil
	}
	if rv.Len() > 0 {
		key := cloneVisitKey{ptr: rv.Pointer(), typ: rv.Type()}
		if _, seen := visited[key]; seen {
			return nil, fmt.Errorf("%w: circular reference detected", ErrInvalidConfig)
		}
		visited[key] = struct{}{}
		defer delete(visited, key)
	}
	if isSafePrimitiveKind(rv.Type().Elem().Kind()) {
		cp := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		reflect.Copy(cp, rv)
		return cp.Interface(), nil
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
	if isSafePrimitiveKind(rv.Type().Elem().Kind()) {
		return rv.Interface(), nil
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
	if rv.IsNil() {
		return reflect.Zero(rv.Type()).Interface(), nil
	}
	key := cloneVisitKey{ptr: rv.Pointer(), typ: rv.Type()}
	if _, seen := visited[key]; seen {
		return nil, fmt.Errorf("%w: circular reference detected", ErrInvalidConfig)
	}
	visited[key] = struct{}{}
	defer delete(visited, key)

	if isSafePrimitiveKind(rv.Type().Elem().Kind()) {
		cp := reflect.MakeMapWithSize(rv.Type(), rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			cp.SetMapIndex(iter.Key(), iter.Value())
		}
		return cp.Interface(), nil
	}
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
	cp := reflect.MakeMapWithSize(reflect.MapOf(keyType, anyType), rv.Len())
	iter := rv.MapRange()
	for iter.Next() {
		c, err := cloneValueRec(iter.Value().Interface(), depth+1, visited)
		if err != nil {
			return nil, err
		}
		if c == nil {
			cp.SetMapIndex(iter.Key(), reflect.Zero(anyType))
		} else {
			cp.SetMapIndex(iter.Key(), reflect.ValueOf(c))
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
