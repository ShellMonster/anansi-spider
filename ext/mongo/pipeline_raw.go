package mongo

import (
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/ShellMonster/anansi-spider/internal/schema"
	"go.mongodb.org/mongo-driver/v2/bson"
)

var (
	bsonMarshalerType      = reflect.TypeFor[bson.Marshaler]()
	bsonValueMarshalerType = reflect.TypeFor[bson.ValueMarshaler]()
	bsonZeroerType         = reflect.TypeFor[bson.Zeroer]()
	timeReflectType        = reflect.TypeFor[time.Time]()

	rawBSONRegistry = newRawBSONRegistry()
)

func newRawBSONRegistry() *bson.Registry {
	reg := bson.NewRegistry()
	reg.RegisterKindEncoder(reflect.Struct, &anansiStructEncoder{})
	return reg
}

type anansiStructField struct {
	name      string
	index     []int
	omitEmpty bool
	minSize   bool
}

type anansiStructDesc struct {
	fields        []anansiStructField
	inlineMapIdxs [][]int
	fieldSet      map[string]struct{}
}

// anansiStructEncoder encodes Go structs for WithUseRawItems(true) while
// enforcing anansi:"-" exclusions, translating anansi field tags (and snake_case
// fallbacks) when explicit bson field names are absent, and preserving bson tag
// options (omitempty, minsize, inline, "-").
type anansiStructEncoder struct {
	cache sync.Map // per-type: map[reflect.Type]*anansiStructDesc
}

func (e *anansiStructEncoder) EncodeValue(ec bson.EncodeContext, vw bson.ValueWriter, val reflect.Value) error {
	if !val.IsValid() || val.Kind() != reflect.Struct {
		return bson.ValueEncoderError{
			Name:     "anansiStructEncoder.EncodeValue",
			Kinds:    []reflect.Kind{reflect.Struct},
			Received: val,
		}
	}

	desc := e.describe(val.Type())
	dw, err := vw.WriteDocument()
	if err != nil {
		return err
	}

	for _, f := range desc.fields {
		fv, ok := fieldByIndexSafe(val, f.index)
		if !ok {
			continue
		}
		if err := encodeStructField(ec, dw, f, fv); err != nil {
			return err
		}
	}

	for _, mapIdx := range desc.inlineMapIdxs {
		mv, ok := fieldByIndexSafe(val, mapIdx)
		if !ok || mv.IsNil() {
			continue
		}
		iter := mv.MapRange()
		for iter.Next() {
			k := iter.Key().String()
			if _, exists := desc.fieldSet[k]; exists {
				continue
			}
			if err := encodeFieldValue(ec, dw, k, iter.Value(), false); err != nil {
				return err
			}
		}
	}

	return dw.WriteDocumentEnd()
}

func encodeStructField(ec bson.EncodeContext, dw bson.DocumentWriter, f anansiStructField, fv reflect.Value) error {
	if fv.Kind() == reflect.Interface {
		if fv.IsNil() {
			if f.omitEmpty {
				return nil
			}
			ew, err := dw.WriteDocumentElement(f.name)
			if err != nil {
				return err
			}
			return ew.WriteNull()
		}
		fv = fv.Elem()
	}
	if f.omitEmpty && isBSONEmpty(fv) {
		return nil
	}
	return encodeFieldValue(ec, dw, f.name, fv, f.minSize)
}

func encodeFieldValue(ec bson.EncodeContext, dw bson.DocumentWriter, name string, fv reflect.Value, minSize bool) error {
	if fv.Kind() == reflect.Interface {
		if fv.IsNil() {
			ew, err := dw.WriteDocumentElement(name)
			if err != nil {
				return err
			}
			return ew.WriteNull()
		}
		fv = fv.Elem()
	}
	ew, err := dw.WriteDocumentElement(name)
	if err != nil {
		return err
	}
	if minSize && fv.Kind() == reflect.Int64 {
		v := fv.Int()
		if v >= -1<<31 && v <= 1<<31-1 {
			return ew.WriteInt32(int32(v))
		}
	}
	enc, err := ec.LookupEncoder(fv.Type())
	if err != nil {
		return err
	}
	return enc.EncodeValue(ec, ew, fv)
}

func (e *anansiStructEncoder) describe(t reflect.Type) *anansiStructDesc {
	if cached, ok := e.cache.Load(t); ok {
		return cached.(*anansiStructDesc)
	}
	desc := compileAnansiStructDesc(t)
	actual, _ := e.cache.LoadOrStore(t, desc)
	return actual.(*anansiStructDesc)
}

func compileAnansiStructDesc(t reflect.Type) *anansiStructDesc {
	type queueItem struct {
		typ       reflect.Type
		index     []int
		ancestors []reflect.Type
	}

	queue := []queueItem{{typ: t, ancestors: []reflect.Type{t}}}
	seenGoFields := make(map[string]int) // Go field name -> shallowest depth
	seenNames := make(map[string]struct{})

	desc := &anansiStructDesc{
		fieldSet: make(map[string]struct{}),
	}

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		depth := len(cur.index)

		for i := range cur.typ.NumField() {
			sf := cur.typ.Field(i)
			ft := sf.Type
			derefFT := ft
			if derefFT.Kind() == reflect.Pointer {
				derefFT = derefFT.Elem()
			}
			isStruct := derefFT.Kind() == reflect.Struct &&
				derefFT != timeReflectType &&
				!implementsBSONMarshaler(ft) &&
				!implementsBSONMarshaler(derefFT)
			isAnonStruct := sf.Anonymous && isStruct

			if !sf.IsExported() && !isAnonStruct {
				continue
			}

			anansiRaw, hasAnansi := sf.Tag.Lookup("anansi")
			anansiName, _, _, anansiIgnored := schema.ParseTag(anansiRaw)
			if anansiIgnored {
				// Always honor anansi:"-" exclusion even when bson tag is absent or present.
				continue
			}

			bsonRaw, hasBSON := sf.Tag.Lookup("bson")
			bsonName, omitEmpty, minSize, inline, bsonIgnored := parseBSONTag(bsonRaw)
			if bsonIgnored {
				continue
			}

			idxPath := make([]int, len(cur.index)+1)
			copy(idxPath, cur.index)
			idxPath[len(cur.index)] = i

			if inline {
				if isStruct {
					if slices.Contains(cur.ancestors, derefFT) {
						// Break recursive inline struct cycles; outer ancestor already exposes its fields.
						continue
					}
					nextAnc := append(slices.Clone(cur.ancestors), derefFT)
					queue = append(queue, queueItem{typ: derefFT, index: idxPath, ancestors: nextAnc})
					continue
				}
				if ft.Kind() == reflect.Map && ft.Key().Kind() == reflect.String {
					desc.inlineMapIdxs = append(desc.inlineMapIdxs, idxPath)
					continue
				}
			}

			// Flatten un-tagged anonymous embedded structs matching internal/schema.
			if isAnonStruct && !hasBSON && !hasAnansi && sf.Type.Kind() == reflect.Struct {
				if !slices.Contains(cur.ancestors, sf.Type) {
					nextAnc := append(slices.Clone(cur.ancestors), sf.Type)
					queue = append(queue, queueItem{typ: sf.Type, index: idxPath, ancestors: nextAnc})
				}
				continue
			}
			if !sf.IsExported() {
				continue
			}

			hasExplicitName := bsonName != "" || anansiName != ""
			name := bsonName
			if name == "" {
				name = anansiName
			}
			if name == "" {
				name = schema.ToSnakeCase(sf.Name)
			}

			if prevDepth, shadowed := seenGoFields[sf.Name]; shadowed && prevDepth < depth && !hasExplicitName {
				continue
			}
			if _, exists := seenGoFields[sf.Name]; !exists {
				seenGoFields[sf.Name] = depth
			}

			if _, dup := seenNames[name]; dup {
				continue
			}
			seenNames[name] = struct{}{}
			desc.fieldSet[name] = struct{}{}

			desc.fields = append(desc.fields, anansiStructField{
				name:      name,
				index:     idxPath,
				omitEmpty: omitEmpty,
				minSize:   minSize,
			})
		}
	}

	return desc
}

func implementsBSONMarshaler(t reflect.Type) bool {
	return t.Implements(bsonMarshalerType) || t.Implements(bsonValueMarshalerType)
}
