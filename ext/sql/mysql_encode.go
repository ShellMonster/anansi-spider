package sql

import (
	stdsql "database/sql"
	"database/sql/driver"
	"encoding"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"reflect"
	"time"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func estimateMySQLArgBytes(v any) int {
	if v == nil {
		return 4
	}
	switch x := v.(type) {
	case string:
		return len(x) + 4
	case *string:
		if x == nil {
			return 4
		}
		return len(*x) + 4
	case []byte:
		return len(x) + 4
	case *[]byte:
		if x == nil {
			return 4
		}
		return len(*x) + 4
	case jsontext.Value:
		return len(x) + 4
	case *jsontext.Value:
		if x == nil {
			return 4
		}
		return len(*x) + 4
	case bool, *bool, int8, *int8, uint8, *uint8:
		return 4
	case int, *int, int16, *int16, int32, *int32, int64, *int64,
		uint, *uint, uint16, *uint16, uint32, *uint32, uint64, *uint64,
		float32, *float32, float64, *float64:
		return 16
	case time.Time, *time.Time:
		return 32
	case uuid.UUID, *uuid.UUID:
		return 40
	case stdsql.NullString:
		if !x.Valid {
			return 4
		}
		return len(x.String) + 4
	case *stdsql.NullString:
		if x == nil || !x.Valid {
			return 4
		}
		return len(x.String) + 4
	default:
		rv := reflect.ValueOf(v)
		for rv.Kind() == reflect.Pointer {
			if rv.IsNil() {
				return 4
			}
			rv = rv.Elem()
		}
		switch rv.Kind() {
		case reflect.String:
			return rv.Len() + 4
		case reflect.Slice:
			if rv.Type().Elem().Kind() == reflect.Uint8 {
				return rv.Len() + 4
			}
			return 64
		default:
			return 64
		}
	}
}

func unwrapDriverValuerForMySQL(valuer driver.Valuer) (any, error) {
	dv, err := valuer.Value()
	if err != nil {
		return nil, err
	}
	if dv == nil {
		return nil, nil
	}
	switch x := dv.(type) {
	case time.Time:
		return x.UTC(), nil
	case []byte:
		if x == nil {
			return nil, nil
		}
		return x, nil
	default:
		return x, nil
	}
}

func normalizeMySQLValue(raw any) (any, error) {
	if raw == nil {
		return nil, nil
	}
	switch x := raw.(type) {
	case string, bool, int, int8, int16, int32, int64,
		uint64, float32, float64:
		return x, nil
	case uint:
		return uint64(x), nil
	case uint8:
		return uint64(x), nil
	case uint16:
		return uint64(x), nil
	case uint32:
		return uint64(x), nil
	case []byte:
		if x == nil {
			return nil, nil
		}
		return x, nil
	case jsontext.Value:
		if x == nil {
			return nil, nil
		}
		return []byte(x), nil
	case time.Time:
		return x.UTC(), nil
	case uuid.UUID:
		return x.String(), nil
	case *string:
		if x == nil {
			return nil, nil
		}
		return *x, nil
	case *bool:
		if x == nil {
			return nil, nil
		}
		return *x, nil
	case *int:
		if x == nil {
			return nil, nil
		}
		return *x, nil
	case *int8:
		if x == nil {
			return nil, nil
		}
		return *x, nil
	case *int16:
		if x == nil {
			return nil, nil
		}
		return *x, nil
	case *int32:
		if x == nil {
			return nil, nil
		}
		return *x, nil
	case *int64:
		if x == nil {
			return nil, nil
		}
		return *x, nil
	case *uint:
		if x == nil {
			return nil, nil
		}
		return uint64(*x), nil
	case *uint8:
		if x == nil {
			return nil, nil
		}
		return uint64(*x), nil
	case *uint16:
		if x == nil {
			return nil, nil
		}
		return uint64(*x), nil
	case *uint32:
		if x == nil {
			return nil, nil
		}
		return uint64(*x), nil
	case *uint64:
		if x == nil {
			return nil, nil
		}
		return *x, nil
	case *float32:
		if x == nil {
			return nil, nil
		}
		return *x, nil
	case *float64:
		if x == nil {
			return nil, nil
		}
		return *x, nil
	case *time.Time:
		if x == nil {
			return nil, nil
		}
		return x.UTC(), nil
	case *uuid.UUID:
		if x == nil {
			return nil, nil
		}
		return x.String(), nil
	case *[]byte:
		if x == nil || *x == nil {
			return nil, nil
		}
		return *x, nil
	case *jsontext.Value:
		if x == nil || *x == nil {
			return nil, nil
		}
		return []byte(*x), nil
	}

	rv := reflect.ValueOf(raw)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil, nil
		}
		if inner, isNull, matched := unwrapGenericSQLNull(rv.Elem()); matched {
			if isNull {
				return nil, nil
			}
			return normalizeMySQLValue(inner)
		}
		// Check driver.Valuer before dereferencing so pointer-receiver Valuers work.
		if valuer, ok := raw.(driver.Valuer); ok {
			return unwrapDriverValuerForMySQL(valuer)
		}
		return normalizeMySQLValue(rv.Elem().Interface())
	}

	if inner, isNull, matched := unwrapGenericSQLNull(rv); matched {
		if isNull {
			return nil, nil
		}
		return normalizeMySQLValue(inner)
	}

	// Check driver.Valuer FIRST so sql.Null*, pgtype.UUID, and custom Valuers
	// bind native SQL values / nil instead of JSON-marshaling wrapper structs.
	if valuer, ok := raw.(driver.Valuer); ok {
		return unwrapDriverValuerForMySQL(valuer)
	}

	switch rv.Kind() {
	case reflect.String:
		return rv.String(), nil
	case reflect.Bool:
		return rv.Bool(), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int(), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return rv.Uint(), nil
	case reflect.Float32, reflect.Float64:
		return rv.Float(), nil
	case reflect.Slice:
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			if rv.IsNil() {
				return nil, nil
			}
			return rv.Bytes(), nil
		}
	case reflect.Array:
		if isUUIDArrayType(rv.Type()) {
			if s, ok := raw.(fmt.Stringer); ok {
				return s.String(), nil
			}
			if tm, ok := raw.(encoding.TextMarshaler); ok {
				b, err := tm.MarshalText()
				if err != nil {
					return nil, err
				}
				return string(b), nil
			}
			return uuid.UUID(copyUUID16Bytes(rv)).String(), nil
		}
	}

	b, err := json.Marshal(raw, anansi.JSONMarshalOptions())
	if err != nil {
		return nil, err
	}
	return b, nil
}
