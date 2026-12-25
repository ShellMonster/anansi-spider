package js

import (
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/grafana/sobek"
)

const (
	maxExceptionStringBytes = 512
	maxExceptionBigIntBits  = 256
	maxErrorNameBytes       = 64
	maxExceptionProtoHops   = 8
)

// jsExceptionError is an immutable, pure-Go representation of a JavaScript
// exception materialized while the sandbox runtime and watchdog are still
// active. It never retains *sobek.Exception, sobek.Value, or *sobek.Runtime.
type jsExceptionError struct {
	message      string
	referenceErr bool
}

func (e *jsExceptionError) Error() string {
	return e.message
}

func isProxyObject(obj *sobek.Object) bool {
	return obj != nil && obj.ExportType() == proxyType
}

// extractSobekError inspects an error chain for *sobek.InterruptedError or
// *sobek.Exception without ever invoking (*sobek.Exception).Unwrap(), which
// accesses the live sobek runtime and can walk Proxy prototypes.
func extractSobekError(err error) (*sobek.InterruptedError, *sobek.Exception) {
	for cur := err; cur != nil; {
		if ie, ok := cur.(*sobek.InterruptedError); ok {
			return ie, nil
		}
		if ex, ok := cur.(*sobek.Exception); ok {
			return nil, ex
		}
		u, ok := cur.(interface{ Unwrap() error })
		if !ok {
			break
		}
		cur = u.Unwrap()
	}
	return nil, nil
}

func isJSReferenceError(err error) bool {
	var jsErr *jsExceptionError
	return errors.As(err, &jsErr) && jsErr.referenceErr
}

// materializeException converts a live *sobek.Exception into an immutable
// pure-Go *jsExceptionError without invoking JS user traps (toString, valueOf,
// Symbol.toPrimitive, Proxy traps, getters) or unbounded string/BigInt
// conversions. Must run while the sandbox watchdog is active.
func materializeException(env *vmEnv, ex *sobek.Exception, maxBytes int) *jsExceptionError {
	if ex == nil {
		return &jsExceptionError{message: "js exception: undefined"}
	}
	return materializeValueException(env, ex.Value(), maxBytes)
}

func materializeValueException(env *vmEnv, val sobek.Value, maxBytes int) *jsExceptionError {
	capBytes := min(maxBytes, maxExceptionStringBytes)
	if capBytes <= 0 {
		capBytes = maxExceptionStringBytes
	}
	if val == nil || sobek.IsUndefined(val) {
		return &jsExceptionError{message: "js exception: undefined"}
	}
	if sobek.IsNull(val) {
		return &jsExceptionError{message: "js exception: null"}
	}

	var result *jsExceptionError
	inspect := func() {
		result = inspectExceptionValue(env, val, capBytes)
	}
	if env != nil && env.vm != nil {
		if innerEx := env.vm.Try(inspect); innerEx != nil || result == nil {
			return &jsExceptionError{message: "js exception"}
		}
		return result
	}
	inspect()
	if result == nil {
		return &jsExceptionError{message: "js exception"}
	}
	return result
}

func inspectExceptionValue(env *vmEnv, val sobek.Value, capBytes int) *jsExceptionError {
	if jsStr, ok := val.(sobek.String); ok {
		return &jsExceptionError{message: "js exception: " + formatBoundedJSString(jsStr, capBytes)}
	}
	if sobek.IsNumber(val) {
		switch n := val.Export().(type) {
		case int64:
			return &jsExceptionError{message: "js exception: " + strconv.FormatInt(n, 10)}
		case float64:
			return &jsExceptionError{message: "js exception: " + strconv.FormatFloat(n, 'g', -1, 64)}
		default:
			return &jsExceptionError{message: "js exception: <number>"}
		}
	}
	if sobek.IsBigInt(val) {
		bi, ok := val.Export().(*big.Int)
		if !ok || bi == nil || bi.BitLen() > maxExceptionBigIntBits ||
			int(float64(bi.BitLen())*log10Of2Approx)+2 > capBytes {
			return &jsExceptionError{message: "js exception: <big.Int>"}
		}
		return &jsExceptionError{message: "js exception: " + bi.String() + "n"}
	}
	if sym, ok := val.(*sobek.Symbol); ok {
		return materializeSymbolException(env, sym, capBytes)
	}
	if obj, ok := val.(*sobek.Object); ok {
		return materializeObjectException(env, obj, capBytes)
	}
	switch x := val.Export().(type) {
	case bool:
		return &jsExceptionError{message: "js exception: " + strconv.FormatBool(x)}
	case nil:
		return &jsExceptionError{message: "js exception: null"}
	default:
		return &jsExceptionError{message: "js exception"}
	}
}

func materializeSymbolException(env *vmEnv, sym *sobek.Symbol, capBytes int) *jsExceptionError {
	if env == nil || env.symbolDesc == nil {
		return &jsExceptionError{message: "js exception: Symbol"}
	}
	descVal, err := env.symbolDesc(sym)
	if err != nil {
		return &jsExceptionError{message: "js exception: Symbol"}
	}
	if descVal == nil || sobek.IsUndefined(descVal) {
		return &jsExceptionError{message: "js exception: Symbol()"}
	}
	if jsStr, ok := descVal.(sobek.String); ok {
		return &jsExceptionError{message: "js exception: Symbol(" + formatBoundedJSString(jsStr, capBytes) + ")"}
	}
	return &jsExceptionError{message: "js exception: Symbol"}
}

func materializeObjectException(env *vmEnv, obj *sobek.Object, capBytes int) *jsExceptionError {
	if isProxyObject(obj) {
		return &jsExceptionError{message: "js exception: Proxy"}
	}

	isErrorClass := obj.ClassName() == "Error"
	ownName, hasOwnName := readOwnStringDataProp(env, obj, "name", min(capBytes, maxErrorNameBytes))
	ownMsg, hasOwnMsg := readOwnStringDataProp(env, obj, "message", capBytes)

	var (
		protoName  string
		isRefProto bool
	)
	proto := obj.Prototype()
	for hops := 0; proto != nil && hops < maxExceptionProtoHops; hops++ {
		if isProxyObject(proto) {
			break
		}
		if env != nil && env.refErrorProto != nil && proto == env.refErrorProto {
			isRefProto = true
		}
		if protoName == "" {
			if pn, ok := readOwnStringDataProp(env, proto, "name", min(capBytes, maxErrorNameBytes)); ok {
				protoName = pn
			}
		}
		proto = proto.Prototype()
	}

	name := ownName
	if !hasOwnName {
		name = protoName
	}
	isRefErr := isRefProto || name == "ReferenceError"

	if isErrorClass || hasOwnName || hasOwnMsg || isRefProto {
		if name == "" {
			name = "Error"
		}
		if ownMsg != "" {
			return &jsExceptionError{
				message:      "js exception: " + name + ": " + ownMsg,
				referenceErr: isRefErr,
			}
		}
		return &jsExceptionError{
			message:      "js exception: " + name,
			referenceErr: isRefErr,
		}
	}
	return &jsExceptionError{message: "js exception: [object Object]"}
}

func readOwnStringDataProp(env *vmEnv, obj *sobek.Object, prop string, maxBytes int) (string, bool) {
	if env == nil || env.vm == nil || env.getOwnPropDesc == nil || obj == nil || isProxyObject(obj) {
		return "", false
	}
	descVal, err := env.getOwnPropDesc(sobek.Undefined(), obj, env.vm.ToValue(prop))
	if err != nil || descVal == nil || sobek.IsUndefined(descVal) || sobek.IsNull(descVal) {
		return "", false
	}
	descObj, ok := descVal.(*sobek.Object)
	if !ok || isProxyObject(descObj) {
		return "", false
	}
	// Only inspect own data descriptors (never accessors or inherited Object.prototype.value).
	if !slices.Contains(descObj.GetOwnPropertyNames(), "value") {
		return "", false
	}
	val := descObj.Get("value")
	jsStr, ok := val.(sobek.String)
	if !ok {
		return "", false
	}
	return formatBoundedJSString(jsStr, maxBytes), true
}

func formatBoundedJSString(jsStr sobek.String, maxBytes int) string {
	if maxBytes <= 0 {
		return "..."
	}
	// Check UTF-16 length BEFORE calling .String() so giant concat ropes are
	// never flattened.
	if jsStr.Length() > maxBytes {
		return fmt.Sprintf("<string (%d chars) truncated>...", jsStr.Length())
	}
	s := jsStr.String()
	if len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end] + "..."
}
