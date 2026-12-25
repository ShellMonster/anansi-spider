package js

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"time"
	"unicode/utf8"

	"github.com/grafana/sobek"
)

const (
	maxExportDepth = 128
	maxErrorLabel  = 128
	abortCheckMask = 0x3f
	log10Of2Approx = 0.30103
)

var (
	proxyType       = reflect.TypeOf(sobek.Proxy{})
	arrayBufferType = reflect.TypeOf(sobek.ArrayBuffer{})
	bigIntType      = reflect.TypeOf((*big.Int)(nil))
	timeType        = reflect.TypeOf(time.Time{})
	stringType      = reflect.TypeOf("")
	boolType        = reflect.TypeOf(false)
	int64Type       = reflect.TypeOf(int64(0))
	float64Type     = reflect.TypeOf(float64(0))
)

type exportBudget struct {
	remaining int
	maxBytes  int
	steps     int
	visiting  map[*sobek.Object]struct{}
}

func (b *exportBudget) consume(n int) error {
	if n < 0 || n > b.remaining {
		return fmt.Errorf("%w: output exceeds limit %d", ErrOutputTooLarge, b.maxBytes)
	}
	b.remaining -= n
	return nil
}

func (b *exportBudget) checkStep(ctx context.Context, env *vmEnv) error {
	b.steps++
	if b.steps&abortCheckMask != 0 {
		return nil
	}
	return checkAbort(ctx, env)
}

func checkAbort(ctx context.Context, env *vmEnv) error {
	if env != nil && env.closed != nil && env.closed.Load() {
		return ErrSandboxClosed
	}
	if ctx != nil {
		return ctx.Err()
	}
	return nil
}

func exportValueBounded(ctx context.Context, env *vmEnv, val sobek.Value, maxBytes int) (any, error) {
	budget := &exportBudget{remaining: maxBytes, maxBytes: maxBytes, visiting: make(map[*sobek.Object]struct{})}
	var (
		out    any
		expErr error
	)
	if ex := env.vm.Try(func() { out, expErr = exportValueRec(ctx, env, val, budget, 0) }); ex != nil {
		return nil, ex
	}
	return out, expErr
}

func exportValueRec(ctx context.Context, env *vmEnv, val sobek.Value, b *exportBudget, depth int) (any, error) {
	if err := b.checkStep(ctx, env); err != nil {
		return nil, err
	}
	if val == nil || sobek.IsUndefined(val) || sobek.IsNull(val) {
		return nil, nil
	}
	if jsStr, ok := val.(sobek.String); ok {
		return exportJSString(jsStr, b)
	}
	if sobek.IsNumber(val) {
		return val.Export(), b.consume(8)
	}
	if sobek.IsBigInt(val) {
		return exportBigInt(val, b)
	}
	if sym, ok := val.(*sobek.Symbol); ok {
		return exportSymbol(env, sym, b)
	}
	if obj, ok := val.(*sobek.Object); ok {
		return exportObjectRec(ctx, env, obj, b, depth)
	}
	switch x := val.Export().(type) {
	case bool:
		return x, b.consume(1)
	case nil:
		return nil, nil
	default:
		return nil, fmt.Errorf("%w: cannot export %T", ErrUnsupportedValue, x)
	}
}

func exportObjectRec(ctx context.Context, env *vmEnv, obj *sobek.Object, b *exportBudget, depth int) (any, error) {
	if depth >= maxExportDepth {
		return nil, fmt.Errorf("anansi/js: export depth exceeds %d", maxExportDepth)
	}
	exportType := obj.ExportType()
	// Check Proxy BEFORE ClassName/AssertFunction/Keys so revoked proxies never
	// panic and traps cannot bypass MaxOutputBytes or trigger infinite loops.
	if exportType == proxyType {
		return nil, fmt.Errorf("%w: cannot export JavaScript Proxy", ErrUnsupportedValue)
	}
	if _, ok := sobek.AssertFunction(obj); ok {
		return nil, fmt.Errorf("%w: cannot export JavaScript function", ErrUnsupportedValue)
	}
	if _, seen := b.visiting[obj]; seen {
		return nil, errors.New("anansi/js: circular reference in JavaScript value")
	}
	b.visiting[obj] = struct{}{}
	defer delete(b.visiting, obj)

	if isBinaryBuffer(env, obj, exportType) {
		return exportBinaryBuffer(env, obj, exportType, b)
	}
	switch exportType {
	case bigIntType:
		return exportBigInt(obj, b)
	case timeType:
		return obj.Export(), b.consume(24)
	}

	switch obj.ClassName() {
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
			elem, err := exportValueRec(ctx, env, obj.GetIdx(int64(i)), b, depth+1)
			if err != nil {
				return nil, err
			}
			arr[i] = elem
		}
		return arr, nil
	case "String":
		return exportBoxedString(env, obj, b)
	case "Number":
		if exportType == int64Type || exportType == float64Type {
			return obj.Export(), b.consume(8)
		}
	case "Boolean":
		if exportType == boolType {
			return obj.Export(), b.consume(1)
		}
	}
	if exportType == stringType {
		return exportSymbol(env, obj, b)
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
		elem, err := exportValueRec(ctx, env, obj.Get(k), b, depth+1)
		if err != nil {
			return nil, err
		}
		m[k] = elem
	}
	return m, nil
}

func exportJSString(jsStr sobek.String, b *exportBudget) (string, error) {
	if jsStr.Length() > b.remaining {
		return "", fmt.Errorf("%w: output exceeds limit %d", ErrOutputTooLarge, b.maxBytes)
	}
	str := jsStr.String()
	return str, b.consume(len(str))
}

func exportBoxedString(env *vmEnv, obj *sobek.Object, b *exportBudget) (string, error) {
	if env.stringValueOf != nil {
		if rawVal, err := env.stringValueOf(obj); err == nil {
			if jsStr, ok := rawVal.(sobek.String); ok && jsStr.Length() > b.remaining {
				return "", fmt.Errorf("%w: boxed string length %d exceeds budget", ErrOutputTooLarge, jsStr.Length())
			}
		}
	}
	jsStr, ok := obj.ToString().(sobek.String)
	if !ok {
		return "", fmt.Errorf("%w: boxed string conversion failed", ErrUnsupportedValue)
	}
	return exportJSString(jsStr, b)
}

func exportBigInt(val sobek.Value, b *exportBudget) (*big.Int, error) {
	bi, ok := val.Export().(*big.Int)
	if !ok || bi == nil {
		return nil, fmt.Errorf("%w: invalid BigInt", ErrUnsupportedValue)
	}
	estDigits := 1
	if bitLen := bi.BitLen(); bitLen > 0 {
		estDigits = int(float64(bitLen)*log10Of2Approx) + 2
	}
	return bi, b.consume(estDigits)
}

func exportSymbol(env *vmEnv, val sobek.Value, b *exportBudget) (string, error) {
	if env == nil || env.symbolDesc == nil {
		return "", fmt.Errorf("%w: symbol", ErrUnsupportedValue)
	}
	descVal, err := env.symbolDesc(val)
	if err != nil {
		return "", fmt.Errorf("%w: symbol", ErrUnsupportedValue)
	}
	if descVal == nil || sobek.IsUndefined(descVal) {
		return "", b.consume(1)
	}
	jsStr, ok := descVal.(sobek.String)
	if !ok {
		return "", fmt.Errorf("%w: symbol", ErrUnsupportedValue)
	}
	if jsStr.Length() > b.remaining {
		return "", fmt.Errorf("%w: symbol description exceeds budget %d", ErrOutputTooLarge, b.maxBytes)
	}
	s := jsStr.String()
	return s, b.consume(max(len(s), 1))
}

func exportBinaryBuffer(env *vmEnv, obj *sobek.Object, exportType reflect.Type, b *exportBudget) (any, error) {
	byteLen, ok := binaryBufferByteLen(env, obj, exportType)
	if !ok {
		return nil, fmt.Errorf("%w: binary buffer", ErrUnsupportedValue)
	}
	if byteLen < 0 || byteLen > int64(b.remaining) {
		return nil, fmt.Errorf("%w: binary buffer length %d exceeds budget", ErrOutputTooLarge, byteLen)
	}
	if exportType == arrayBufferType {
		return copyBoundedBytes(obj.Export().(sobek.ArrayBuffer).Bytes(), b)
	}
	if isTypedArrayExportType(exportType) {
		rv := reflect.ValueOf(obj.Export())
		if err := b.consume(max(int(byteLen), 1)); err != nil {
			return nil, err
		}
		cp := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		reflect.Copy(cp, rv)
		return cp.Interface(), nil
	}
	var raw []byte
	if err := env.vm.ExportTo(obj, &raw); err != nil {
		return nil, fmt.Errorf("%w: DataView", ErrUnsupportedValue)
	}
	return copyBoundedBytes(raw, b)
}

func copyBoundedBytes(raw []byte, b *exportBudget) ([]byte, error) {
	if err := b.consume(max(len(raw), 1)); err != nil {
		return nil, err
	}
	cp := make([]byte, len(raw))
	copy(cp, raw)
	return cp, nil
}

func isBinaryBuffer(env *vmEnv, obj *sobek.Object, exportType reflect.Type) bool {
	if exportType == arrayBufferType {
		return true
	}
	if env != nil && env.isArrayBufferView != nil {
		if res, err := env.isArrayBufferView(sobek.Undefined(), obj); err == nil && res != nil && res.ToBoolean() {
			return true
		}
	}
	className := obj.ClassName()
	return (isTypedArrayExportType(exportType) && className != "Array") || isBinaryBufferClass(className)
}

func binaryBufferByteLen(env *vmEnv, obj *sobek.Object, exportType reflect.Type) (int64, bool) {
	if exportType == arrayBufferType {
		ab, ok := obj.Export().(sobek.ArrayBuffer)
		return int64(len(ab.Bytes())), ok
	}
	if isTypedArrayExportType(exportType) && obj.ClassName() != "Array" {
		if rv := reflect.ValueOf(obj.Export()); rv.IsValid() && rv.Kind() == reflect.Slice {
			return int64(rv.Len()) * int64(rv.Type().Elem().Size()), true
		}
		return 0, false
	}
	if env != nil && env.dataViewByteLength != nil {
		if bl, err := env.dataViewByteLength(obj); err == nil && bl != nil && sobek.IsNumber(bl) {
			return bl.ToInteger(), true
		}
	}
	return 0, false
}

func isTypedArrayExportType(t reflect.Type) bool {
	if t == nil || t.Kind() != reflect.Slice {
		return false
	}
	switch t.Elem().Kind() {
	case reflect.Uint8, reflect.Int8, reflect.Uint16, reflect.Int16,
		reflect.Uint32, reflect.Int32, reflect.Float32, reflect.Float64,
		reflect.Int64, reflect.Uint64:
		return true
	default:
		return false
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

func truncateLabel(s string) string {
	if len(s) <= maxErrorLabel {
		return s
	}
	end := maxErrorLabel
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end] + "..."
}
