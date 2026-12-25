package js

import (
	"errors"
	"fmt"
	"reflect"

	"github.com/grafana/sobek"
)

const (
	maxCloneDepth  = 64
	maxExportDepth = 128
)

func cloneGlobalsMap(src map[string]any) (map[string]any, error) {
	if len(src) == 0 {
		return nil, nil
	}
	dst := make(map[string]any, len(src))
	for k, v := range src {
		cloned, err := cloneValue(v, 0)
		if err != nil {
			return nil, fmt.Errorf("%w: global %q: %v", ErrInvalidConfig, k, err)
		}
		dst[k] = cloned
	}
	return dst, nil
}

func cloneValue(v any, depth int) (any, error) {
	if v == nil {
		return nil, nil
	}
	if depth > maxCloneDepth {
		return nil, errors.New("nesting depth exceeds limit")
	}
	switch x := v.(type) {
	case bool, string,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, uintptr,
		float32, float64:
		return x, nil
	case []byte:
		cp := make([]byte, len(x))
		copy(cp, x)
		return cp, nil
	case map[string]any:
		cp := make(map[string]any, len(x))
		for k, elem := range x {
			c, err := cloneValue(elem, depth+1)
			if err != nil {
				return nil, err
			}
			cp[k] = c
		}
		return cp, nil
	case []any:
		cp := make([]any, len(x))
		for i, elem := range x {
			c, err := cloneValue(elem, depth+1)
			if err != nil {
				return nil, err
			}
			cp[i] = c
		}
		return cp, nil
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Slice:
		if rv.IsNil() {
			return v, nil
		}
		cp := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		for i := 0; i < rv.Len(); i++ {
			c, err := cloneValue(rv.Index(i).Interface(), depth+1)
			if err != nil {
				return nil, err
			}
			if c != nil {
				cp.Index(i).Set(reflect.ValueOf(c))
			}
		}
		return cp.Interface(), nil
	case reflect.Map:
		if rv.IsNil() {
			return v, nil
		}
		cp := reflect.MakeMapWithSize(rv.Type(), rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			c, err := cloneValue(iter.Value().Interface(), depth+1)
			if err != nil {
				return nil, err
			}
			if c != nil {
				cp.SetMapIndex(iter.Key(), reflect.ValueOf(c))
			} else {
				cp.SetMapIndex(iter.Key(), reflect.Zero(rv.Type().Elem()))
			}
		}
		return cp.Interface(), nil
	default:
		return v, nil
	}
}

func stringifyBounded(env *vmEnv, val sobek.Value, maxBytes int) ([]byte, error) {
	if val == nil || sobek.IsUndefined(val) {
		return nil, fmt.Errorf("%w: value is undefined", ErrValueNotFound)
	}
	if jsStr, ok := val.(sobek.String); ok && jsStr.Length() > maxBytes {
		return nil, fmt.Errorf("%w: output exceeds limit %d", ErrOutputTooLarge, maxBytes)
	}
	if env.jsonStringify == nil {
		return nil, errors.New("anansi/js: JSON.stringify unavailable")
	}
	strVal, err := env.jsonStringify(env.jsonObj, val)
	if err != nil {
		return nil, err
	}
	if strVal == nil || sobek.IsUndefined(strVal) {
		return nil, fmt.Errorf("%w: value is not JSON-serializable", ErrValueNotFound)
	}
	if jsStr, ok := strVal.(sobek.String); ok && jsStr.Length() > maxBytes {
		return nil, fmt.Errorf("%w: output exceeds limit %d", ErrOutputTooLarge, maxBytes)
	}
	raw := strVal.String()
	if len(raw) > maxBytes {
		return nil, fmt.Errorf("%w: %d bytes exceeds limit %d", ErrOutputTooLarge, len(raw), maxBytes)
	}
	return []byte(raw), nil
}

type exportBudget struct {
	remaining int
	maxBytes  int
	visiting  map[*sobek.Object]struct{}
}

func (b *exportBudget) consume(n int) error {
	if n > b.remaining {
		return fmt.Errorf("%w: output exceeds limit %d", ErrOutputTooLarge, b.maxBytes)
	}
	b.remaining -= n
	return nil
}

func exportValueBounded(vm *sobek.Runtime, val sobek.Value, maxBytes int) (any, error) {
	budget := &exportBudget{
		remaining: maxBytes,
		maxBytes:  maxBytes,
		visiting:  make(map[*sobek.Object]struct{}),
	}
	var (
		out    any
		expErr error
	)
	ex := vm.Try(func() {
		out, expErr = exportValueRec(vm, val, budget, 0)
	})
	if ex != nil {
		return nil, ex
	}
	if expErr != nil {
		return nil, expErr
	}
	return out, nil
}

func exportValueRec(vm *sobek.Runtime, val sobek.Value, b *exportBudget, depth int) (any, error) {
	if val == nil || sobek.IsUndefined(val) || sobek.IsNull(val) {
		return nil, nil
	}
	if jsStr, ok := val.(sobek.String); ok {
		if jsStr.Length() > b.remaining {
			return nil, fmt.Errorf("%w: output exceeds limit %d", ErrOutputTooLarge, b.maxBytes)
		}
		str := jsStr.String()
		if err := b.consume(len(str)); err != nil {
			return nil, err
		}
		return str, nil
	}
	if sobek.IsNumber(val) {
		if err := b.consume(8); err != nil {
			return nil, err
		}
		return val.Export(), nil
	}
	if sobek.IsBigInt(val) {
		str := val.String()
		if err := b.consume(len(str)); err != nil {
			return nil, err
		}
		return val.Export(), nil
	}
	if obj, ok := val.(*sobek.Object); ok {
		return exportObjectRec(vm, obj, b, depth)
	}
	exported := val.Export()
	switch x := exported.(type) {
	case bool:
		if err := b.consume(1); err != nil {
			return nil, err
		}
		return x, nil
	case nil:
		return nil, nil
	default:
		if err := b.consume(16); err != nil {
			return nil, err
		}
		return x, nil
	}
}

func exportObjectRec(vm *sobek.Runtime, obj *sobek.Object, b *exportBudget, depth int) (any, error) {
	if depth >= maxExportDepth {
		return nil, fmt.Errorf("anansi/js: export depth exceeds %d", maxExportDepth)
	}
	if _, ok := sobek.AssertFunction(obj); ok {
		return nil, errors.New("anansi/js: cannot export JavaScript function")
	}
	if _, seen := b.visiting[obj]; seen {
		return nil, errors.New("anansi/js: circular reference in JavaScript value")
	}
	b.visiting[obj] = struct{}{}
	defer delete(b.visiting, obj)

	className := obj.ClassName()
	switch className {
	case "Array":
		length := obj.Get("length").ToInteger()
		if length < 0 || length > int64(b.remaining) {
			return nil, fmt.Errorf("%w: array length %d exceeds budget", ErrOutputTooLarge, length)
		}
		n := int(length)
		if err := b.consume(n); err != nil {
			return nil, err
		}
		arr := make([]any, n)
		for i := 0; i < n; i++ {
			elem, err := exportValueRec(vm, obj.GetIdx(int64(i)), b, depth+1)
			if err != nil {
				return nil, err
			}
			arr[i] = elem
		}
		return arr, nil
	case "String":
		length := obj.Get("length").ToInteger()
		if length < 0 || length > int64(b.remaining) {
			return nil, fmt.Errorf("%w: boxed string length %d exceeds budget", ErrOutputTooLarge, length)
		}
		str := obj.String()
		if err := b.consume(len(str)); err != nil {
			return nil, err
		}
		return str, nil
	case "Date":
		if err := b.consume(24); err != nil {
			return nil, err
		}
		return obj.Export(), nil
	default:
		if isBinaryBufferClass(className) {
			if bl := obj.Get("byteLength"); bl != nil && sobek.IsNumber(bl) {
				if n := bl.ToInteger(); n < 0 || n > int64(b.remaining) {
					return nil, fmt.Errorf("%w: binary buffer length %d exceeds budget", ErrOutputTooLarge, n)
				}
			}
		}
		keys := obj.Keys()
		if len(keys) > b.remaining {
			return nil, fmt.Errorf("%w: object keys exceed budget", ErrOutputTooLarge)
		}
		m := make(map[string]any, len(keys))
		for _, k := range keys {
			if err := b.consume(len(k) + 1); err != nil {
				return nil, err
			}
			elem, err := exportValueRec(vm, obj.Get(k), b, depth+1)
			if err != nil {
				return nil, err
			}
			m[k] = elem
		}
		return m, nil
	}
}

func isBinaryBufferClass(className string) bool {
	switch className {
	case "ArrayBuffer", "SharedArrayBuffer", "DataView",
		"Int8Array", "Uint8Array", "Uint8ClampedArray",
		"Int16Array", "Uint16Array", "Int32Array", "Uint32Array",
		"Float16Array", "Float32Array", "Float64Array",
		"BigInt64Array", "BigUint64Array":
		return true
	default:
		return false
	}
}
