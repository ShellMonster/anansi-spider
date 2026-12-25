package js

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/grafana/sobek"
)

const hexDigits = "0123456789abcdef"

var asciiEscapeMap = [256]string{
	'"': `\"`, '\\': `\\`, '\b': `\b`, '\f': `\f`, '\n': `\n`, '\r': `\r`, '\t': `\t`,
}

// jsonEncoder incrementally encodes a sobek.Value into RFC 8259 JSON bytes
// under a strict output byte budget without invoking JS JSON.stringify or
// user-overridden .toJSON / .toString methods.
type jsonEncoder struct {
	buf      bytes.Buffer
	maxBytes int
	steps    int
	visiting map[*sobek.Object]struct{}
	err      error
}

func stringifyBounded(ctx context.Context, env *vmEnv, val sobek.Value, maxBytes int) ([]byte, error) {
	if obj, ok := val.(*sobek.Object); ok && obj.ExportType() == proxyType {
		return nil, fmt.Errorf("%w: cannot serialize JavaScript Proxy to JSON", ErrUnsupportedValue)
	}
	if isJSONOmittedValue(val) {
		return nil, fmt.Errorf("%w: value is not JSON-serializable", ErrValueNotFound)
	}

	enc := &jsonEncoder{maxBytes: maxBytes, visiting: make(map[*sobek.Object]struct{})}
	if ex := env.vm.Try(func() { enc.encodeValue(ctx, env, val, 0) }); ex != nil {
		return nil, ex
	}
	if enc.err != nil {
		return nil, enc.err
	}
	return bytes.Clone(enc.buf.Bytes()), nil
}

func (e *jsonEncoder) remaining() int { return e.maxBytes - e.buf.Len() }

func (e *jsonEncoder) checkStep(ctx context.Context, env *vmEnv) bool {
	if e.err != nil {
		return false
	}
	e.steps++
	if e.steps&abortCheckMask == 0 {
		e.err = checkAbort(ctx, env)
	}
	return e.err == nil
}

func (e *jsonEncoder) reserve(n int) bool {
	if e.err != nil {
		return false
	}
	if n < 0 || e.buf.Len()+n > e.maxBytes {
		e.err = fmt.Errorf("%w: output exceeds limit %d", ErrOutputTooLarge, e.maxBytes)
		return false
	}
	return true
}

func (e *jsonEncoder) writeByte(c byte) {
	if e.reserve(1) {
		_ = e.buf.WriteByte(c)
	}
}

func (e *jsonEncoder) writeRaw(s string) {
	if e.reserve(len(s)) {
		_, _ = e.buf.WriteString(s)
	}
}

func (e *jsonEncoder) writeBytes(p []byte) {
	if e.reserve(len(p)) {
		_, _ = e.buf.Write(p)
	}
}

func (e *jsonEncoder) encodeValue(ctx context.Context, env *vmEnv, val sobek.Value, depth int) {
	if !e.checkStep(ctx, env) {
		return
	}
	switch {
	case val == nil || sobek.IsUndefined(val) || sobek.IsNull(val):
		e.writeRaw("null")
	case sobek.IsNumber(val):
		e.encodeNumber(val.Export())
	case sobek.IsBigInt(val):
		e.err = fmt.Errorf("%w: cannot serialize BigInt to JSON", ErrUnsupportedValue)
	default:
		switch v := val.(type) {
		case sobek.String:
			if e.reserve(v.Length() + 2) {
				e.writeJSONString(v.String())
			}
		case *sobek.Symbol:
			e.writeRaw("null")
		case *sobek.Object:
			e.encodeObject(ctx, env, v, depth)
		default:
			switch x := val.Export().(type) {
			case bool:
				e.writeRaw(strconv.FormatBool(x))
			case nil:
				e.writeRaw("null")
			default:
				e.err = fmt.Errorf("%w: cannot serialize %T to JSON", ErrUnsupportedValue, x)
			}
		}
	}
}

func (e *jsonEncoder) encodeObject(ctx context.Context, env *vmEnv, obj *sobek.Object, depth int) {
	if depth >= maxExportDepth {
		e.err = fmt.Errorf("anansi/js: JSON nesting depth exceeds %d", maxExportDepth)
		return
	}
	exportType := obj.ExportType()
	// Check Proxy BEFORE ClassName/AssertFunction/Keys so revoked proxies never
	// panic and traps cannot execute during serialization.
	if exportType == proxyType {
		e.err = fmt.Errorf("%w: cannot serialize JavaScript Proxy to JSON", ErrUnsupportedValue)
		return
	}
	if _, isFn := sobek.AssertFunction(obj); isFn {
		e.writeRaw("null")
		return
	}
	if _, seen := e.visiting[obj]; seen {
		e.err = errors.New("anansi/js: circular reference in JavaScript value")
		return
	}
	e.visiting[obj] = struct{}{}
	defer delete(e.visiting, obj)

	if isBinaryBuffer(env, obj, exportType) {
		if byteLen, ok := binaryBufferByteLen(env, obj, exportType); ok && byteLen > int64(e.remaining()) {
			e.err = fmt.Errorf("%w: binary buffer length %d exceeds budget", ErrOutputTooLarge, byteLen)
			return
		}
		e.err = fmt.Errorf("%w: cannot serialize binary buffer to JSON", ErrUnsupportedValue)
		return
	}
	if exportType == bigIntType {
		e.err = fmt.Errorf("%w: cannot serialize BigInt to JSON", ErrUnsupportedValue)
		return
	}
	if exportType == timeType {
		if t, ok := obj.Export().(time.Time); ok {
			e.writeJSONString(t.UTC().Format("2006-01-02T15:04:05.000Z"))
		} else {
			e.writeRaw("null")
		}
		return
	}

	switch obj.ClassName() {
	case "Array":
		e.encodeArray(ctx, env, obj, depth)
		return
	case "String":
		if env.stringValueOf == nil {
			e.err = fmt.Errorf("%w: cannot serialize boxed String", ErrUnsupportedValue)
			return
		}
		if rawVal, err := env.stringValueOf(obj); err != nil {
			e.err = err
		} else if jsStr, ok := rawVal.(sobek.String); ok && e.reserve(jsStr.Length()+2) {
			e.writeJSONString(jsStr.String())
		} else if !ok {
			e.err = fmt.Errorf("%w: cannot serialize boxed String", ErrUnsupportedValue)
		}
		return
	case "Number":
		if exportType == int64Type || exportType == float64Type {
			e.encodeNumber(obj.Export())
			return
		}
	case "Boolean":
		if exportType == boolType {
			b, _ := obj.Export().(bool)
			e.writeRaw(strconv.FormatBool(b))
			return
		}
	}
	e.encodePlainObject(ctx, env, obj, depth)
}

func (e *jsonEncoder) encodeArray(ctx context.Context, env *vmEnv, obj *sobek.Object, depth int) {
	length := obj.Get("length").ToInteger()
	// Minimum JSON bytes for n elements is 2*n+1 (n >= 1) or 2 (n == 0).
	if length < 0 || (length > 0 && length > int64((e.remaining()-1)/2)) {
		e.err = fmt.Errorf("%w: array length %d exceeds budget", ErrOutputTooLarge, length)
		return
	}
	e.writeByte('[')
	for i := 0; i < int(length) && e.checkStep(ctx, env); i++ {
		if i > 0 {
			e.writeByte(',')
		}
		elem := obj.GetIdx(int64(i))
		if isJSONOmittedValue(elem) {
			e.writeRaw("null")
		} else {
			e.encodeValue(ctx, env, elem, depth+1)
		}
	}
	e.writeByte(']')
}

func (e *jsonEncoder) encodePlainObject(ctx context.Context, env *vmEnv, obj *sobek.Object, depth int) {
	e.writeByte('{')
	written := 0
	for _, k := range obj.Keys() {
		if !e.checkStep(ctx, env) {
			return
		}
		propVal := obj.Get(k)
		if isJSONOmittedValue(propVal) {
			continue
		}
		if written > 0 {
			e.writeByte(',')
		}
		e.writeJSONString(k)
		e.writeByte(':')
		e.encodeValue(ctx, env, propVal, depth+1)
		if e.err != nil {
			return
		}
		written++
	}
	e.writeByte('}')
}

func isJSONOmittedValue(val sobek.Value) bool {
	if val == nil || sobek.IsUndefined(val) {
		return true
	}
	if _, ok := val.(*sobek.Symbol); ok {
		return true
	}
	if obj, ok := val.(*sobek.Object); ok && obj.ExportType() != proxyType {
		_, isFn := sobek.AssertFunction(obj)
		return isFn
	}
	return false
}

func (e *jsonEncoder) encodeNumber(v any) {
	var scratch [32]byte
	switch n := v.(type) {
	case int64:
		e.writeBytes(strconv.AppendInt(scratch[:0], n, 10))
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) {
			e.writeRaw("null")
		} else if n == 0 {
			e.writeByte('0')
		} else {
			abs, fmtByte := math.Abs(n), byte('f')
			if abs < 1e-6 || abs >= 1e21 {
				fmtByte = 'e'
			}
			e.writeBytes(strconv.AppendFloat(scratch[:0], n, fmtByte, -1, 64))
		}
	default:
		e.err = fmt.Errorf("%w: unexpected numeric type %T", ErrUnsupportedValue, v)
	}
}

func (e *jsonEncoder) writeJSONString(s string) {
	if !e.reserve(len(s) + 2) {
		return
	}
	e.writeByte('"')
	start := 0
	for i := 0; i < len(s) && e.err == nil; {
		if b := s[i]; b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' {
				i++
				continue
			}
			e.writeRaw(s[start:i])
			if esc := asciiEscapeMap[b]; esc != "" {
				e.writeRaw(esc)
			} else {
				e.writeBytes([]byte{'\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0x0f]})
			}
			i++
			start = i
			continue
		}
		if r, size := utf8.DecodeRuneInString(s[i:]); r == utf8.RuneError && size == 1 {
			e.writeRaw(s[start:i])
			e.writeRaw(`\ufffd`)
			i++
			start = i
		} else {
			i += size
		}
	}
	e.writeRaw(s[start:])
	e.writeByte('"')
}
