package schema

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unique"
)

// TableNamer mirrors anansi.TableNamer without importing the root package so
// internal/schema stays completely cycle-free.
type TableNamer interface {
	TableName() string
}

var (
	tableNamerType = reflect.TypeFor[TableNamer]()
	timeType       = reflect.TypeFor[time.Time]()
	schemaCache    sync.Map // per-type: map[reflect.Type]*Schema
)

type fieldSpec struct {
	name      string
	index     []int
	fastIndex int // >= 0 when len(index) == 1
	isUnique  bool
	isUpdate  bool
}

// Schema holds compiled reflection metadata for a single concrete struct type.
// It is compiled once per reflect.Type and cached in a sync.Map (ADR-07, ADR-12).
type Schema struct {
	StructType       reflect.Type
	Table            string
	Columns          []string
	UniqueKeys       []string
	UpdateCols       []string
	fields           []fieldSpec
	uniqueFieldIdxs  []int
	hasDynamicTable  bool
	pointerTableName bool
}

// Compile returns the cached compiled *Schema for t (accepting either a struct
// type or a single pointer to a struct). Non-struct types are rejected.
func Compile(t reflect.Type) (*Schema, error) {
	if t == nil {
		return nil, errors.New("schema: cannot compile nil type")
	}
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return nil, fmt.Errorf("schema: expected struct or *struct, got %s", t.Kind())
	}

	if cached, ok := schemaCache.Load(t); ok {
		return cached.(*Schema), nil
	}

	s, err := compileStruct(t)
	if err != nil {
		return nil, err
	}
	actual, _ := schemaCache.LoadOrStore(t, s)
	return actual.(*Schema), nil
}

func compileStruct(t reflect.Type) (*Schema, error) {
	type queueItem struct {
		typ   reflect.Type
		index []int
	}

	// Breadth-first traversal respects Go embedded field shadowing rules.
	queue := []queueItem{{typ: t}}
	seenGoFields := make(map[string]struct{})
	seenCols := make(map[string]int) // colName -> depth

	var fields []fieldSpec

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		depth := len(cur.index)

		for i := range cur.typ.NumField() {
			sf := cur.typ.Field(i)
			isAnonStruct := sf.Anonymous && sf.Type.Kind() == reflect.Struct && sf.Type != timeType
			if !sf.IsExported() && !isAnonStruct {
				continue
			}

			tagRaw, hasTag := sf.Tag.Lookup("anansi")
			colName, isUnique, isUpdate, ignored := ParseTag(tagRaw)
			if ignored {
				continue
			}

			idxPath := make([]int, len(cur.index)+1)
			copy(idxPath, cur.index)
			idxPath[len(cur.index)] = i

			// Flatten anonymous embedded structs (including unexported embedded
			// struct types that promote exported fields) unless explicitly tagged.
			if isAnonStruct && !hasTag && colName == "" {
				queue = append(queue, queueItem{typ: sf.Type, index: idxPath})
				continue
			}
			if !sf.IsExported() {
				continue
			}

			if _, shadowed := seenGoFields[sf.Name]; shadowed {
				continue
			}
			seenGoFields[sf.Name] = struct{}{}

			if colName == "" {
				colName = ToSnakeCase(sf.Name)
			}
			colName = unique.Make(colName).Value()

			if prevDepth, exists := seenCols[colName]; exists {
				if prevDepth == depth {
					return nil, fmt.Errorf("schema: duplicate column %q in struct %s", colName, t.Name())
				}
				continue
			}
			seenCols[colName] = depth

			fastIdx := -1
			if len(idxPath) == 1 {
				fastIdx = idxPath[0]
			}
			fields = append(fields, fieldSpec{
				name:      colName,
				index:     idxPath,
				fastIndex: fastIdx,
				isUnique:  isUnique,
				isUpdate:  isUpdate,
			})
		}
	}

	if len(fields) == 0 {
		return nil, fmt.Errorf("schema: struct %s has no exported columns", t.Name())
	}

	cols := make([]string, len(fields))
	var uniqueKeys []string
	var uniqueIdxs []int
	var explicitUpdates []string
	var nonKeyCols []string

	for i, f := range fields {
		cols[i] = f.name
		if f.isUnique {
			uniqueKeys = append(uniqueKeys, f.name)
			uniqueIdxs = append(uniqueIdxs, i)
		} else {
			nonKeyCols = append(nonKeyCols, f.name)
		}
		if f.isUpdate {
			explicitUpdates = append(explicitUpdates, f.name)
		}
	}

	updateCols := explicitUpdates
	if len(updateCols) == 0 {
		if len(nonKeyCols) > 0 {
			updateCols = nonKeyCols
		} else {
			updateCols = slices.Clone(cols)
		}
	}

	tableName, hasDynamic, ptrTable := resolveDefaultTableName(t)

	return &Schema{
		StructType:       t,
		Table:            tableName,
		Columns:          cols,
		UniqueKeys:       uniqueKeys,
		UpdateCols:       updateCols,
		fields:           fields,
		uniqueFieldIdxs:  uniqueIdxs,
		hasDynamicTable:  hasDynamic,
		pointerTableName: ptrTable,
	}, nil
}

func resolveDefaultTableName(t reflect.Type) (name string, implements bool, ptrReceiver bool) {
	if t.Implements(tableNamerType) {
		tn := reflect.Zero(t).Interface().(TableNamer)
		if n := strings.TrimSpace(tn.TableName()); n != "" {
			return unique.Make(n).Value(), true, false
		}
		return fallbackTableName(t), true, false
	}
	pt := reflect.PointerTo(t)
	if pt.Implements(tableNamerType) {
		tn := reflect.New(t).Interface().(TableNamer)
		if n := strings.TrimSpace(tn.TableName()); n != "" {
			return unique.Make(n).Value(), true, true
		}
		return fallbackTableName(t), true, true
	}
	return fallbackTableName(t), false, false
}

func fallbackTableName(t reflect.Type) string {
	n := t.Name()
	if n == "" {
		n = "anonymous"
	}
	return unique.Make(ToSnakeCase(n)).Value()
}

// ParseTag parses an `anansi:"name,unique,update"` struct tag value.
func ParseTag(tag string) (name string, isUnique, isUpdate, ignored bool) {
	if tag == "" {
		return "", false, false, false
	}
	if tag == "-" {
		return "", false, false, true
	}
	parts := strings.Split(tag, ",")
	name = strings.TrimSpace(parts[0])
	if name == "-" && len(parts) == 1 {
		return "", false, false, true
	}
	for _, opt := range parts[1:] {
		switch strings.ToLower(strings.TrimSpace(opt)) {
		case "unique":
			isUnique = true
		case "update":
			isUpdate = true
		}
	}
	return name, isUnique, isUpdate, false
}

// ToSnakeCase converts a Go CamelCase identifier (preserving acronyms like
// "UserID" -> "user_id" and "HTTPStatus" -> "http_status") to snake_case.
func ToSnakeCase(s string) string {
	if s == "" {
		return ""
	}
	runes := []rune(s)
	var b strings.Builder
	b.Grow(len(s) + 4)

	for i, r := range runes {
		if unicode.IsUpper(r) {
			if i > 0 {
				prev := runes[i-1]
				nextLower := i+1 < len(runes) && unicode.IsLower(runes[i+1])
				if prev != '_' && (unicode.IsLower(prev) || unicode.IsDigit(prev) || (unicode.IsUpper(prev) && nextLower)) {
					b.WriteByte('_')
				}
			}
			b.WriteRune(unicode.ToLower(r))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}
