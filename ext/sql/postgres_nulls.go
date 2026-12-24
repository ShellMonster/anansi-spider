package sql

import (
	"database/sql/driver"
	"encoding/json/jsontext"
	"reflect"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgtype"
)

func unwrapPGValue(raw any) (any, bool, error) {
	if raw == nil {
		return nil, true, nil
	}
	switch x := raw.(type) {
	case string, bool, int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64, time.Time, uuid.UUID, [16]byte:
		return x, false, nil
	case []byte:
		if x == nil {
			return nil, true, nil
		}
		return x, false, nil
	case jsontext.Value:
		if x == nil {
			return nil, true, nil
		}
		return x, false, nil
	case pgtype.UUID:
		if !x.Valid {
			return nil, true, nil
		}
		return x, false, nil
	case pgtype.Numeric:
		if !x.Valid {
			return nil, true, nil
		}
		return x, false, nil
	case pgtype.Date:
		if !x.Valid {
			return nil, true, nil
		}
		return x, false, nil
	case pgtype.Timestamp:
		if !x.Valid {
			return nil, true, nil
		}
		return x, false, nil
	case pgtype.Timestamptz:
		if !x.Valid {
			return nil, true, nil
		}
		return x, false, nil
	case pgtype.Int8:
		if !x.Valid {
			return nil, true, nil
		}
		return x.Int64, false, nil
	case pgtype.Int4:
		if !x.Valid {
			return nil, true, nil
		}
		return x.Int32, false, nil
	case pgtype.Int2:
		if !x.Valid {
			return nil, true, nil
		}
		return x.Int16, false, nil
	case pgtype.Float8:
		if !x.Valid {
			return nil, true, nil
		}
		return x.Float64, false, nil
	case pgtype.Float4:
		if !x.Valid {
			return nil, true, nil
		}
		return x.Float32, false, nil
	case pgtype.Bool:
		if !x.Valid {
			return nil, true, nil
		}
		return x.Bool, false, nil
	case pgtype.Text:
		if !x.Valid {
			return nil, true, nil
		}
		return x.String, false, nil
	case *string:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *bool:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *int:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *int8:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *int16:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *int32:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *int64:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *uint:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *uint8:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *uint16:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *uint32:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *uint64:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *float32:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *float64:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *time.Time:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *uuid.UUID:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *[16]byte:
		if x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *[]byte:
		if x == nil || *x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *jsontext.Value:
		if x == nil || *x == nil {
			return nil, true, nil
		}
		return *x, false, nil
	case *pgtype.UUID:
		if x == nil || !x.Valid {
			return nil, true, nil
		}
		return *x, false, nil
	case *pgtype.Numeric:
		if x == nil || !x.Valid {
			return nil, true, nil
		}
		return *x, false, nil
	case *pgtype.Date:
		if x == nil || !x.Valid {
			return nil, true, nil
		}
		return *x, false, nil
	case *pgtype.Timestamp:
		if x == nil || !x.Valid {
			return nil, true, nil
		}
		return *x, false, nil
	case *pgtype.Timestamptz:
		if x == nil || !x.Valid {
			return nil, true, nil
		}
		return *x, false, nil
	case *pgtype.Int8:
		if x == nil || !x.Valid {
			return nil, true, nil
		}
		return x.Int64, false, nil
	case *pgtype.Int4:
		if x == nil || !x.Valid {
			return nil, true, nil
		}
		return x.Int32, false, nil
	case *pgtype.Int2:
		if x == nil || !x.Valid {
			return nil, true, nil
		}
		return x.Int16, false, nil
	case *pgtype.Float8:
		if x == nil || !x.Valid {
			return nil, true, nil
		}
		return x.Float64, false, nil
	case *pgtype.Float4:
		if x == nil || !x.Valid {
			return nil, true, nil
		}
		return x.Float32, false, nil
	case *pgtype.Bool:
		if x == nil || !x.Valid {
			return nil, true, nil
		}
		return x.Bool, false, nil
	case *pgtype.Text:
		if x == nil || !x.Valid {
			return nil, true, nil
		}
		return x.String, false, nil
	}
	rv := reflect.ValueOf(raw)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil, true, nil
		}
		if inner, isNull, matched := unwrapGenericSQLNull(rv.Elem()); matched {
			if isNull {
				return nil, true, nil
			}
			return unwrapPGValue(inner)
		}
	} else if inner, isNull, matched := unwrapGenericSQLNull(rv); matched {
		if isNull {
			return nil, true, nil
		}
		return unwrapPGValue(inner)
	}
	if valuer, ok := raw.(driver.Valuer); ok {
		dv, err := valuer.Value()
		if err != nil {
			return nil, false, err
		}
		if dv == nil {
			return nil, true, nil
		}
		if b, ok := dv.([]byte); ok && b == nil {
			return nil, true, nil
		}
		return dv, false, nil
	}
	if rv.Kind() == reflect.Pointer {
		return unwrapPGValue(rv.Elem().Interface())
	}
	if rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8 && rv.IsNil() {
		return nil, true, nil
	}
	return raw, false, nil
}

// unwrapGenericSQLNull unwraps database/sql.Null[T] via reflection before
// driver.Valuer runs so uuid.UUID, uint64 > MaxInt64, jsontext.Value, and JSON
// structs/slices/maps bypass driver.DefaultParameterConverter limitations (S-01).
func unwrapGenericSQLNull(rv reflect.Value) (val any, isNull bool, matched bool) {
	if rv.Kind() != reflect.Struct {
		return nil, false, false
	}
	t := rv.Type()
	if t.PkgPath() != "database/sql" || !strings.HasPrefix(t.Name(), "Null[") || t.NumField() != 2 {
		return nil, false, false
	}
	if t.Field(0).Name != "V" || t.Field(1).Name != "Valid" || t.Field(1).Type.Kind() != reflect.Bool {
		return nil, false, false
	}
	if !rv.Field(1).Bool() {
		return nil, true, true
	}
	return rv.Field(0).Interface(), false, true
}
