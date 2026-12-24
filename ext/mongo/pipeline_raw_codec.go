package mongo

import (
	"bytes"
	"fmt"
	"reflect"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func fieldByIndexSafe(v reflect.Value, index []int) (reflect.Value, bool) {
	cur := v
	for _, i := range index {
		if cur.Kind() == reflect.Pointer {
			if cur.IsNil() {
				return reflect.Value{}, false
			}
			cur = cur.Elem()
		}
		cur = cur.Field(i)
	}
	return cur, true
}

func isBSONEmpty(v reflect.Value) bool {
	if !v.IsValid() {
		return true
	}
	if (v.Kind() != reflect.Pointer || !v.IsNil()) && v.Type().Implements(bsonZeroerType) {
		return v.Interface().(bson.Zeroer).IsZero()
	}
	switch v.Kind() {
	case reflect.Array, reflect.Map, reflect.Slice, reflect.String:
		return v.Len() == 0
	case reflect.Bool:
		return !v.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int() == 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return v.Uint() == 0
	case reflect.Float32, reflect.Float64:
		return v.Float() == 0
	case reflect.Interface, reflect.Pointer:
		return v.IsNil()
	case reflect.Struct:
		if v.Type() == timeReflectType {
			return v.Interface().(time.Time).IsZero()
		}
		return false
	default:
		return false
	}
}

func parseBSONTag(tag string) (name string, omitEmpty, minSize, inline, ignored bool) {
	if tag == "" {
		return "", false, false, false, false
	}
	if tag == "-" {
		return "", false, false, false, true
	}
	parts := strings.Split(tag, ",")
	name = parts[0]
	for _, opt := range parts[1:] {
		switch opt {
		case "omitempty":
			omitEmpty = true
		case "minsize":
			minSize = true
		case "inline":
			inline = true
		}
	}
	return name, omitEmpty, minSize, inline, false
}

// marshalRawItemToDoc encodes raw using the Anansi-aware BSON registry (honoring
// anansi:"-" exclusions and translating anansi/snake_case field names when bson
// field names are omitted) and validates every resulting BSON key recursively.
func marshalRawItemToDoc(raw any, row int) (bson.D, error) {
	var buf bytes.Buffer
	vw := bson.NewDocumentWriter(&buf)
	enc := bson.NewEncoder(vw)
	enc.SetRegistry(rawBSONRegistry)
	if err := enc.Encode(raw); err != nil {
		if strings.Contains(err.Error(), "null byte") {
			return nil, fmt.Errorf("%w: marshal RawItem at row %d: %w", ErrInvalidFieldName, row, err)
		}
		return nil, fmt.Errorf("%w: marshal RawItem at row %d: %w", ErrMalformedBatch, row, err)
	}

	var doc bson.D
	if err := bson.Unmarshal(buf.Bytes(), &doc); err != nil {
		return nil, fmt.Errorf("%w: unmarshal RawItem at row %d: %w", ErrMalformedBatch, row, err)
	}
	if err := validateBSONDocKeys(doc); err != nil {
		return nil, err
	}
	return doc, nil
}

// validateBSONDocKeys recursively validates every key in doc (and nested
// bson.D / bson.A values) against validateFieldName, duplicate keys, and
// ancestor/descendant dotted path conflicts.
func validateBSONDocKeys(doc bson.D) error {
	keys := make([]string, len(doc))
	var seen map[string]struct{}
	if len(doc) > 16 {
		seen = make(map[string]struct{}, len(doc))
	}
	for i, e := range doc {
		if err := validateFieldName(e.Key); err != nil {
			return err
		}
		if seen != nil {
			if _, dup := seen[e.Key]; dup {
				return fmt.Errorf("%w: duplicate field %q", ErrMalformedBatch, e.Key)
			}
			seen[e.Key] = struct{}{}
		} else {
			for j := 0; j < i; j++ {
				if keys[j] == e.Key {
					return fmt.Errorf("%w: duplicate field %q", ErrMalformedBatch, e.Key)
				}
			}
		}
		keys[i] = e.Key

		if err := validateBSONValueKeys(e.Value); err != nil {
			return err
		}
	}
	return validateNoPathConflicts(keys)
}

func validateBSONValueKeys(v any) error {
	switch x := v.(type) {
	case bson.D:
		return validateBSONDocKeys(x)
	case bson.A:
		for _, elem := range x {
			if err := validateBSONValueKeys(elem); err != nil {
				return err
			}
		}
	}
	return nil
}

// flattenTargetedSubdocs flattens any nested bson.D subdocument in doc whose
// path is a proper dot-prefix ancestor of any target path (e.g., Filter or
// UpdateCols containing "meta.sku" or "_id.tenant"). This prevents MongoDB
// Error 40 (ConflictingUpdateOperators) when combining dotted Filter/update
// paths with parent subdocuments.
func flattenTargetedSubdocs(doc bson.D, targetPaths []string) bson.D {
	if len(targetPaths) == 0 {
		return doc
	}
	var ancestors map[string]struct{}
	for _, p := range targetPaths {
		for i := 0; i < len(p); i++ {
			if p[i] == '.' {
				if ancestors == nil {
					ancestors = make(map[string]struct{})
				}
				ancestors[p[:i]] = struct{}{}
			}
		}
	}
	if len(ancestors) == 0 {
		return doc
	}
	out := make(bson.D, 0, len(doc))
	flattenDocRec(doc, "", ancestors, &out)
	return out
}

func flattenDocRec(doc bson.D, prefix string, ancestors map[string]struct{}, out *bson.D) {
	for _, e := range doc {
		full := e.Key
		if prefix != "" {
			full = prefix + "." + e.Key
		}
		if _, isAnc := ancestors[full]; isAnc {
			if sub, ok := e.Value.(bson.D); ok {
				flattenDocRec(sub, full, ancestors, out)
				continue
			}
		}
		*out = append(*out, bson.E{Key: full, Value: e.Value})
	}
}
