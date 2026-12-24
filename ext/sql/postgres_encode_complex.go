package sql

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"reflect"
	"time"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/jackc/pgx/v5/pgtype"
)

func encodePGBytesSlice(vals []any) (any, error) {
	out := make([][]byte, len(vals))
	for i, raw := range vals {
		v, isNil, err := unwrapPGValue(raw)
		if err != nil {
			return nil, err
		}
		if isNil {
			continue
		}
		switch x := v.(type) {
		case []byte:
			out[i] = x
		case jsontext.Value:
			out[i] = []byte(x)
		case string:
			out[i] = []byte(x)
		default:
			rv := reflect.ValueOf(v)
			if rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8 {
				out[i] = rv.Bytes()
				continue
			}
			return nil, fmt.Errorf("expected []byte, got %T", v)
		}
	}
	return out, nil
}

func encodePGJSONSlice(vals []any) (any, error) {
	return encodePGNullableSlice(vals, encodePGJSONElement)
}

func encodePGJSONElement(v any) (string, error) {
	switch x := v.(type) {
	case jsontext.Value:
		if !x.IsValid() {
			return "", fmt.Errorf("invalid raw JSON value")
		}
		return string(x), nil
	default:
		b, err := json.Marshal(x, anansi.JSONMarshalOptions())
		if err != nil {
			return "", fmt.Errorf("marshal jsonb element: %w", err)
		}
		return string(b), nil
	}
}

func encodePGUUIDSlice(vals []any) (any, error) {
	out := make([]pgtype.UUID, len(vals))
	for i, raw := range vals {
		v, isNil, err := unwrapPGValue(raw)
		if err != nil {
			return nil, err
		}
		if isNil {
			continue
		}
		switch x := v.(type) {
		case pgtype.UUID:
			out[i] = x
		case uuid.UUID:
			out[i] = pgtype.UUID{Bytes: [16]byte(x), Valid: true}
		case [16]byte:
			out[i] = pgtype.UUID{Bytes: x, Valid: true}
		default:
			rv := reflect.ValueOf(v)
			if isUUIDArrayType(rv.Type()) {
				out[i] = pgtype.UUID{Bytes: copyUUID16Bytes(rv), Valid: true}
				continue
			}
			if err := out[i].Scan(v); err != nil {
				s, sErr := toString(v)
				if sErr != nil {
					return nil, fmt.Errorf("encode uuid element: %w", err)
				}
				if err2 := out[i].Scan(s); err2 != nil {
					return nil, fmt.Errorf("encode uuid element %q: %w", s, err2)
				}
			}
		}
	}
	return out, nil
}

func encodePGNumericSlice(vals []any) (any, error) {
	out := make([]pgtype.Numeric, len(vals))
	for i, raw := range vals {
		v, isNil, err := unwrapPGValue(raw)
		if err != nil {
			return nil, err
		}
		if isNil {
			continue
		}
		switch x := v.(type) {
		case pgtype.Numeric:
			out[i] = x
		default:
			s, err := toString(v)
			if err != nil {
				return nil, fmt.Errorf("encode numeric element: %w", err)
			}
			if err := out[i].Scan(s); err != nil {
				return nil, fmt.Errorf("encode numeric element %q: %w", s, err)
			}
		}
	}
	return out, nil
}

func toPGTime(v any) (time.Time, error) {
	switch x := v.(type) {
	case time.Time:
		return x, nil
	case pgtype.Date:
		if x.InfinityModifier != pgtype.Finite {
			return time.Time{}, fmt.Errorf("non-finite pgtype.Date is unsupported in UNNEST time slice")
		}
		return x.Time, nil
	case pgtype.Timestamp:
		if x.InfinityModifier != pgtype.Finite {
			return time.Time{}, fmt.Errorf("non-finite pgtype.Timestamp is unsupported in UNNEST time slice")
		}
		return x.Time, nil
	case pgtype.Timestamptz:
		if x.InfinityModifier != pgtype.Finite {
			return time.Time{}, fmt.Errorf("non-finite pgtype.Timestamptz is unsupported in UNNEST time slice")
		}
		return x.Time, nil
	case string:
		return parseSQLTimeString(x)
	case []byte:
		return parseSQLTimeString(string(x))
	default:
		return time.Time{}, fmt.Errorf("expected time.Time, got %T", v)
	}
}
