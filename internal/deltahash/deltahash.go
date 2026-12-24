package deltahash

import (
	"bytes"
	"crypto/sha256"
	"database/sql/driver"
	"encoding"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
	"math"
	"reflect"
	"slices"
	"time"
)

const maxCanonicalHashDepth = 64

var (
	timeType     = reflect.TypeFor[time.Time]()
	durationType = reflect.TypeFor[time.Duration]()
)

type visitKey struct {
	typ reflect.Type
	ptr uintptr
}

// Hasher computes deterministic, type-tagged canonical hashes over arbitrary
// Go values with cycle detection and bounded recursion depth.
type Hasher struct {
	h        hash.Hash
	visiting map[visitKey]struct{}
}

// NewSHA256 constructs a Hasher backed by a fresh SHA-256 digest.
func NewSHA256() *Hasher {
	return &Hasher{h: sha256.New()}
}

// SumHex returns the lowercase hexadecimal digest of all written values.
func (c *Hasher) SumHex() string {
	return hex.EncodeToString(c.h.Sum(nil))
}

func (c *Hasher) writeTag(tag byte) { _, _ = c.h.Write([]byte{tag}) }

// WriteU64 writes an unsigned 64-bit integer in big-endian byte order.
func (c *Hasher) WriteU64(v uint64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	_, _ = c.h.Write(buf[:])
}

func (c *Hasher) writeTaggedU64(tag byte, v uint64) {
	var buf [9]byte
	buf[0] = tag
	binary.BigEndian.PutUint64(buf[1:], v)
	_, _ = c.h.Write(buf[:])
}

// WriteStr writes a length-prefixed string.
func (c *Hasher) WriteStr(s string) {
	c.WriteU64(uint64(len(s)))
	_, _ = c.h.Write([]byte(s))
}

func (c *Hasher) writeBytes(b []byte) {
	if b == nil {
		c.writeTag('y')
		return
	}
	c.writeTaggedU64('Y', uint64(len(b)))
	_, _ = c.h.Write(b)
}

func (c *Hasher) writeBool(b bool) {
	if b {
		_, _ = c.h.Write([]byte{'B', 1})
	} else {
		_, _ = c.h.Write([]byte{'B', 0})
	}
}

func (c *Hasher) writeTime(t time.Time) {
	utc := t.UTC()
	var buf [13]byte
	buf[0] = 'T'
	binary.BigEndian.PutUint64(buf[1:9], uint64(utc.Unix()))
	binary.BigEndian.PutUint32(buf[9:13], uint32(utc.Nanosecond()))
	_, _ = c.h.Write(buf[:])
}

func canonicalFloat64Bits(f float64) uint64 {
	if f == 0 {
		return 0
	}
	if math.IsNaN(f) {
		return 0x7ff8000000000001
	}
	return math.Float64bits(f)
}

func canonicalTypeName(rt reflect.Type) string {
	for rt.Kind() == reflect.Pointer {
		rt = rt.Elem()
	}
	if rt.PkgPath() == "" && rt.Name() == "" {
		return rt.String()
	}
	return rt.PkgPath() + "." + rt.Name()
}

func (c *Hasher) enterVisit(rv reflect.Value) (visitKey, bool) {
	vk := visitKey{typ: rv.Type(), ptr: rv.Pointer()}
	if _, seen := c.visiting[vk]; seen {
		c.writeTag('C')
		return vk, false
	}
	if c.visiting == nil {
		c.visiting = make(map[visitKey]struct{}, 4)
	}
	c.visiting[vk] = struct{}{}
	return vk, true
}

// WriteValue encodes v canonically with type tags, marshaler support, and
// cycle/depth guards.
func (c *Hasher) WriteValue(v any) {
	c.writeValue(v, 0)
}

func (c *Hasher) writeValue(v any, depth int) {
	if v == nil {
		c.writeTag('N')
		return
	}
	if depth > maxCanonicalHashDepth {
		c.writeTag('X')
		return
	}
	switch val := v.(type) {
	case string:
		c.writeTag('S')
		c.WriteStr(val)
	case int:
		c.writeTaggedU64('I', uint64(int64(val)))
	case int64:
		c.writeTaggedU64('I', uint64(val))
	case float64:
		c.writeTaggedU64('F', canonicalFloat64Bits(val))
	case bool:
		c.writeBool(val)
	case []byte:
		c.writeBytes(val)
	case time.Time:
		c.writeTime(val)
	case time.Duration:
		c.writeTaggedU64('D', uint64(int64(val)))
	default:
		c.writeReflect(reflect.ValueOf(v), depth)
	}
}

func (c *Hasher) writeMarshaled(tag byte, typeName string, b []byte) {
	c.writeTag(tag)
	c.WriteStr(typeName)
	c.WriteU64(uint64(len(b)))
	_, _ = c.h.Write(b)
}

func (c *Hasher) tryWriteMarshaler(rv reflect.Value, depth int) bool {
	if !rv.CanInterface() {
		return false
	}
	v, typeName := rv.Interface(), canonicalTypeName(rv.Type())
	if bm, ok := v.(encoding.BinaryMarshaler); ok {
		if b, err := bm.MarshalBinary(); err == nil {
			c.writeMarshaled('b', typeName, b)
			return true
		}
	}
	if tm, ok := v.(encoding.TextMarshaler); ok {
		if b, err := tm.MarshalText(); err == nil {
			c.writeMarshaled('t', typeName, b)
			return true
		}
	}
	if dv, ok := v.(driver.Valuer); ok {
		if val, err := dv.Value(); err == nil {
			c.writeTag('V')
			c.WriteStr(typeName)
			c.writeValue(val, depth+1)
			return true
		}
	}
	return false
}

func (c *Hasher) writeReflect(rv reflect.Value, depth int) {
	if !rv.IsValid() {
		c.writeTag('N')
		return
	}
	if depth > maxCanonicalHashDepth {
		c.writeTag('X')
		return
	}
	switch rv.Kind() {
	case reflect.Pointer:
		c.writePointer(rv, depth)
	case reflect.Interface:
		if rv.IsNil() {
			c.writeTag('N')
			return
		}
		c.writeReflect(rv.Elem(), depth+1)
	case reflect.Bool:
		c.writeBool(rv.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		tag := byte('I')
		if rv.Type() == durationType {
			tag = 'D'
		}
		c.writeTaggedU64(tag, uint64(rv.Int()))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		c.writeTaggedU64('U', rv.Uint())
	case reflect.Float32, reflect.Float64:
		c.writeTaggedU64('F', canonicalFloat64Bits(rv.Float()))
	case reflect.Complex64, reflect.Complex128:
		z := rv.Complex()
		var buf [17]byte
		buf[0] = 'Z'
		binary.BigEndian.PutUint64(buf[1:9], canonicalFloat64Bits(real(z)))
		binary.BigEndian.PutUint64(buf[9:17], canonicalFloat64Bits(imag(z)))
		_, _ = c.h.Write(buf[:])
	case reflect.String:
		c.writeTag('S')
		c.WriteStr(rv.String())
	case reflect.Slice, reflect.Array:
		c.writeSequence(rv, depth)
	case reflect.Map:
		c.writeMap(rv, depth)
	case reflect.Struct:
		rt := rv.Type()
		if rt == timeType && rv.CanInterface() {
			c.writeTime(rv.Interface().(time.Time))
			return
		}
		if c.tryWriteMarshaler(rv, depth) {
			return
		}
		c.writeTag('{')
		c.WriteStr(canonicalTypeName(rt))
		for i := range rv.NumField() {
			c.WriteStr(rt.Field(i).Name)
			c.writeReflect(rv.Field(i), depth+1)
		}
		c.writeTag('}')
	default:
		c.writeTag('?')
		c.WriteStr(rv.Type().String())
		if k := rv.Kind(); k == reflect.Chan || k == reflect.Func || k == reflect.UnsafePointer {
			c.WriteU64(uint64(rv.Pointer()))
		} else if rv.CanInterface() {
			c.WriteStr(fmt.Sprint(rv.Interface()))
		}
	}
}

func (c *Hasher) writePointer(rv reflect.Value, depth int) {
	if rv.IsNil() {
		c.writeTag('N')
		return
	}
	vk, ok := c.enterVisit(rv)
	if !ok {
		return
	}
	defer delete(c.visiting, vk)
	elem := rv.Elem()
	if elem.Kind() == reflect.Struct && elem.Type() != timeType && c.tryWriteMarshaler(rv, depth) {
		return
	}
	c.writeReflect(elem, depth+1)
}

func (c *Hasher) writeSequence(rv reflect.Value, depth int) {
	if rv.Kind() == reflect.Slice {
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			c.writeBytes(rv.Bytes())
			return
		}
		if rv.IsNil() {
			c.writeTag('L')
			return
		}
		if rv.Len() > 0 {
			vk, ok := c.enterVisit(rv)
			if !ok {
				return
			}
			defer delete(c.visiting, vk)
		}
	}
	c.writeTaggedU64('[', uint64(rv.Len()))
	for i := range rv.Len() {
		c.writeReflect(rv.Index(i), depth+1)
	}
	c.writeTag(']')
}

func (c *Hasher) writeMap(rv reflect.Value, depth int) {
	if rv.IsNil() {
		c.writeTag('m')
		return
	}
	vk, ok := c.enterVisit(rv)
	if !ok {
		return
	}
	defer delete(c.visiting, vk)
	c.writeTaggedU64('M', uint64(rv.Len()))
	entries := make([][64]byte, 0, rv.Len())
	for iter := rv.MapRange(); iter.Next(); {
		var pair [64]byte
		kh, vh := sha256.New(), sha256.New()
		(&Hasher{h: kh, visiting: c.visiting}).writeReflect(iter.Key(), depth+1)
		(&Hasher{h: vh, visiting: c.visiting}).writeReflect(iter.Value(), depth+1)
		copy(pair[:32], kh.Sum(nil))
		copy(pair[32:], vh.Sum(nil))
		entries = append(entries, pair)
	}
	slices.SortFunc(entries, func(a, b [64]byte) int { return bytes.Compare(a[:], b[:]) })
	for i := range entries {
		_, _ = c.h.Write(entries[i][:])
	}
}
