package sql

import (
	stdsql "database/sql"
	"fmt"
	"strings"
	"time"
)

// mysqlTime scans a MySQL DATETIME/TIMESTAMP column regardless of whether the
// driver DSN sets parseTime=true (yielding time.Time) or leaves it unset
// (yielding []byte or string).
type mysqlTime struct {
	Time time.Time
}

func (mt *mysqlTime) Scan(src any) error {
	if src == nil {
		mt.Time = time.Time{}
		return nil
	}
	t, err := parseMySQLTimeValue(src)
	if err != nil {
		return err
	}
	mt.Time = t
	return nil
}

// mysqlNullTime scans a nullable MySQL DATETIME/TIMESTAMP column regardless of
// whether parseTime=true is enabled in the MySQL DSN.
type mysqlNullTime struct {
	Time  time.Time
	Valid bool
}

func (nt *mysqlNullTime) Scan(src any) error {
	if src == nil {
		nt.Time = time.Time{}
		nt.Valid = false
		return nil
	}
	if n, ok := src.(stdsql.NullTime); ok {
		nt.Time = n.Time
		nt.Valid = n.Valid
		return nil
	}
	t, err := parseMySQLTimeValue(src)
	if err != nil {
		return err
	}
	nt.Time = t
	nt.Valid = true
	return nil
}

func parseMySQLTimeValue(src any) (time.Time, error) {
	switch x := src.(type) {
	case time.Time:
		return x, nil
	case *time.Time:
		if x == nil {
			return time.Time{}, nil
		}
		return *x, nil
	case stdsql.NullTime:
		if !x.Valid {
			return time.Time{}, nil
		}
		return x.Time, nil
	case []byte:
		return parseMySQLTimeString(string(x))
	case string:
		return parseMySQLTimeString(x)
	default:
		return time.Time{}, fmt.Errorf("anansi/sql: unsupported MySQL datetime scan type %T", src)
	}
}

func parseMySQLTimeString(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" || strings.HasPrefix(s, "0000-00-00") {
		return time.Time{}, nil
	}
	t, err := parseSQLTimeString(s)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}
