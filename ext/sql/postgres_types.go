package sql

import (
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/json/jsontext"
	"math"
	"reflect"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgtype"
)

var (
	driverValuerReflectType      = reflect.TypeFor[driver.Valuer]()
	timeReflectType              = reflect.TypeFor[time.Time]()
	uuidReflectType              = reflect.TypeFor[uuid.UUID]()
	pgtypeUUIDReflectType        = reflect.TypeFor[pgtype.UUID]()
	pgtypeNumericReflectType     = reflect.TypeFor[pgtype.Numeric]()
	pgtypeDateReflectType        = reflect.TypeFor[pgtype.Date]()
	pgtypeTimestamptzReflectType = reflect.TypeFor[pgtype.Timestamptz]()
	pgtypeTimestampReflectType   = reflect.TypeFor[pgtype.Timestamp]()
	pgtypeInt8ReflectType        = reflect.TypeFor[pgtype.Int8]()
	pgtypeInt4ReflectType        = reflect.TypeFor[pgtype.Int4]()
	pgtypeInt2ReflectType        = reflect.TypeFor[pgtype.Int2]()
	pgtypeFloat8ReflectType      = reflect.TypeFor[pgtype.Float8]()
	pgtypeFloat4ReflectType      = reflect.TypeFor[pgtype.Float4]()
	pgtypeBoolReflectType        = reflect.TypeFor[pgtype.Bool]()
	pgtypeTextReflectType        = reflect.TypeFor[pgtype.Text]()
	jsontextValueReflectType     = reflect.TypeFor[jsontext.Value]()
	nullStringReflectType        = reflect.TypeFor[stdsql.NullString]()
	nullInt64ReflectType         = reflect.TypeFor[stdsql.NullInt64]()
	nullInt32ReflectType         = reflect.TypeFor[stdsql.NullInt32]()
	nullInt16ReflectType         = reflect.TypeFor[stdsql.NullInt16]()
	nullByteReflectType          = reflect.TypeFor[stdsql.NullByte]()
	nullFloat64ReflectType       = reflect.TypeFor[stdsql.NullFloat64]()
	nullBoolReflectType          = reflect.TypeFor[stdsql.NullBool]()
	nullTimeReflectType          = reflect.TypeFor[stdsql.NullTime]()
)

func isUUIDArrayType(t reflect.Type) bool {
	return t != nil && t.Kind() == reflect.Array && t.Len() == 16 && t.Elem().Kind() == reflect.Uint8
}

func copyUUID16Bytes(rv reflect.Value) [16]byte {
	var b [16]byte
	if rv.CanAddr() {
		copy(b[:], rv.Slice(0, 16).Bytes())
		return b
	}
	for i := range 16 {
		b[i] = byte(rv.Index(i).Uint())
	}
	return b
}

// inferPGTypeFromReflectType infers the PostgreSQL scalar type from a Go
// reflect.Type (unwrapping pointers), used when all values in a column are
// typed nils (e.g., (*int64)(nil), (*uuid.UUID)(nil), ([]byte)(nil),
// (*json.RawMessage)(nil)) or invalid nullable wrappers (e.g., sql.NullInt64{}).
func inferPGTypeFromReflectType(t reflect.Type) string {
	if t == nil {
		return ""
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch t {
	case timeReflectType, nullTimeReflectType, pgtypeTimestamptzReflectType:
		return "timestamptz"
	case pgtypeTimestampReflectType:
		return "timestamp"
	case pgtypeDateReflectType:
		return "date"
	case uuidReflectType, pgtypeUUIDReflectType:
		return "uuid"
	case pgtypeNumericReflectType:
		return "numeric"
	case jsontextValueReflectType:
		return "jsonb"
	case nullStringReflectType, pgtypeTextReflectType:
		return "text"
	case nullInt64ReflectType, pgtypeInt8ReflectType:
		return "bigint"
	case nullInt32ReflectType, pgtypeInt4ReflectType:
		return "integer"
	case nullInt16ReflectType, nullByteReflectType, pgtypeInt2ReflectType:
		return "smallint"
	case nullFloat64ReflectType, pgtypeFloat8ReflectType:
		return "double precision"
	case pgtypeFloat4ReflectType:
		return "real"
	case nullBoolReflectType, pgtypeBoolReflectType:
		return "boolean"
	}
	if isUUIDArrayType(t) {
		return "uuid"
	}
	// Handle generic sql.Null[T] (and compatible driver.Valuer wrappers with
	// V T; Valid bool layout) when all rows in a batch are SQL NULL.
	if t.Kind() == reflect.Struct &&
		t.NumField() == 2 &&
		(t.Implements(driverValuerReflectType) || reflect.PointerTo(t).Implements(driverValuerReflectType)) {
		f0, f1 := t.Field(0), t.Field(1)
		if f0.Name == "V" && f1.Name == "Valid" && f1.Type.Kind() == reflect.Bool {
			return inferPGTypeFromReflectType(f0.Type)
		}
	}
	switch t.Kind() {
	case reflect.String:
		return "text"
	case reflect.Bool:
		return "boolean"
	case reflect.Int8, reflect.Int16, reflect.Uint8:
		return "smallint"
	case reflect.Int32, reflect.Uint16:
		return "integer"
	case reflect.Int, reflect.Int64, reflect.Uint32, reflect.Uint, reflect.Uint64:
		return "bigint"
	case reflect.Float32:
		return "real"
	case reflect.Float64:
		return "double precision"
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return "bytea"
		}
		return "jsonb"
	case reflect.Map, reflect.Struct, reflect.Array:
		return "jsonb"
	default:
		return ""
	}
}

// inferPGColumnType scans a column slice to infer the appropriate PostgreSQL
// scalar type for UNNEST($i::<type>[]).
func inferPGColumnType(vals []any) string {
	var (
		hasInt16        bool
		hasInt32        bool
		hasInt64        bool
		hasHighU64      bool
		hasNumeric      bool
		hasFloat32      bool
		hasFloat64      bool
		hasBool         bool
		hasString       bool
		hasUUID         bool
		hasBytes        bool
		hasTime         bool
		hasTimestamp    bool
		hasDate         bool
		hasJSON         bool
		inferredNilType string
	)

	for _, raw := range vals {
		v, isNil, err := unwrapPGValue(raw)
		if err != nil {
			continue
		}
		if isNil {
			if raw != nil && inferredNilType == "" {
				inferredNilType = inferPGTypeFromReflectType(reflect.TypeOf(raw))
			}
			continue
		}
		switch x := v.(type) {
		case string:
			hasString = true
		case bool:
			hasBool = true
		case int8, int16, uint8:
			hasInt16 = true
		case int32, uint16:
			hasInt32 = true
		case int, int64, uint32:
			hasInt64 = true
		case uint:
			if uint64(x) > math.MaxInt64 {
				hasHighU64 = true
			} else {
				hasInt64 = true
			}
		case uint64:
			if x > math.MaxInt64 {
				hasHighU64 = true
			} else {
				hasInt64 = true
			}
		case float32:
			hasFloat32 = true
		case float64:
			hasFloat64 = true
		case []byte:
			hasBytes = true
		case jsontext.Value:
			hasJSON = true
		case time.Time, pgtype.Timestamptz:
			hasTime = true
		case pgtype.Timestamp:
			hasTimestamp = true
		case pgtype.Date:
			hasDate = true
		case uuid.UUID, pgtype.UUID, [16]byte:
			hasUUID = true
		case pgtype.Numeric:
			hasNumeric = true
		default:
			rv := reflect.ValueOf(v)
			switch rv.Kind() {
			case reflect.String:
				hasString = true
			case reflect.Bool:
				hasBool = true
			case reflect.Int8, reflect.Int16:
				hasInt16 = true
			case reflect.Int32:
				hasInt32 = true
			case reflect.Int, reflect.Int64:
				hasInt64 = true
			case reflect.Uint8:
				hasInt16 = true
			case reflect.Uint16:
				hasInt32 = true
			case reflect.Uint32:
				hasInt64 = true
			case reflect.Uint, reflect.Uint64:
				if rv.Uint() > math.MaxInt64 {
					hasHighU64 = true
				} else {
					hasInt64 = true
				}
			case reflect.Float32:
				hasFloat32 = true
			case reflect.Float64:
				hasFloat64 = true
			case reflect.Slice:
				if rv.Type().Elem().Kind() == reflect.Uint8 {
					hasBytes = true
				} else {
					hasJSON = true
				}
			case reflect.Array:
				if isUUIDArrayType(rv.Type()) {
					hasUUID = true
				} else {
					hasJSON = true
				}
			default:
				hasJSON = true
			}
		}
	}

	switch {
	case hasJSON:
		return "jsonb"
	case hasString:
		return "text"
	case hasUUID:
		return "uuid"
	case hasBytes:
		return "bytea"
	case hasTime:
		return "timestamptz"
	case hasTimestamp:
		return "timestamp"
	case hasDate:
		return "date"
	case hasFloat64:
		return "double precision"
	case hasFloat32:
		return "real"
	case hasHighU64 || hasNumeric:
		return "numeric"
	case hasInt64:
		return "bigint"
	case hasInt32:
		return "integer"
	case hasInt16:
		return "smallint"
	case hasBool:
		return "boolean"
	case inferredNilType != "":
		return inferredNilType
	default:
		// All untyped-nil column without an explicit ColumnTypes override.
		return "text"
	}
}
