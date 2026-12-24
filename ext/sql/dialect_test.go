package sql

import (
	"errors"
	"strings"
	"testing"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestIdentifierValidationAndQuoting(t *testing.T) {
	validIdents := []string{"users", "_private", "col_1", "A1_B2", strings.Repeat("a", 64)}
	for _, id := range validIdents {
		if err := ValidateIdentifier(id); err != nil {
			t.Errorf("ValidateIdentifier(%q) unexpected error: %v", id, err)
		}
		pgQ, err := QuoteIdentifier(DialectPostgres, id)
		if err != nil || pgQ != `"`+id+`"` {
			t.Errorf("QuoteIdentifier(PG, %q) = (%q, %v)", id, pgQ, err)
		}
		myQ, err := QuoteIdentifier(DialectMySQL, id)
		if err != nil || myQ != "`"+id+"`" {
			t.Errorf("QuoteIdentifier(MySQL, %q) = (%q, %v)", id, myQ, err)
		}
	}

	invalidIdents := []string{
		"",
		"1leading_digit",
		"users; DROP TABLE users;--",
		`users" OR "1"="1`,
		"users` OR `1`=`1",
		"col name",
		"col-name",
		"a.b",
		"col\x00name",
		"col\nname",
		strings.Repeat("a", 65),
	}
	for _, id := range invalidIdents {
		if err := ValidateIdentifier(id); !errors.Is(err, ErrInvalidIdentifier) {
			t.Errorf("ValidateIdentifier(%q) = %v, want ErrInvalidIdentifier", id, err)
		}
		if _, err := QuoteIdentifier(DialectPostgres, id); !errors.Is(err, ErrInvalidIdentifier) {
			t.Errorf("QuoteIdentifier(PG, %q) = %v, want ErrInvalidIdentifier", id, err)
		}
		if _, err := QuoteIdentifier(DialectMySQL, id); !errors.Is(err, ErrInvalidIdentifier) {
			t.Errorf("QuoteIdentifier(MySQL, %q) = %v, want ErrInvalidIdentifier", id, err)
		}
	}
}

func TestQuoteTable(t *testing.T) {
	tests := []struct {
		dialect Dialect
		table   string
		want    string
		wantErr bool
	}{
		{DialectPostgres, "products", `"products"`, false},
		{DialectPostgres, "public.products", `"public"."products"`, false},
		{DialectMySQL, "products", "`products`", false},
		{DialectMySQL, "shop.products", "`shop`.`products`", false},
		{DialectPostgres, "", "", true},
		{DialectPostgres, ".products", "", true},
		{DialectPostgres, "public.", "", true},
		{DialectPostgres, "a.b.c", "", true},
		{DialectPostgres, "public.products; DROP TABLE x", "", true},
		{DialectMySQL, "shop.`products`", "", true},
	}

	for _, tc := range tests {
		got, err := QuoteTable(tc.dialect, tc.table)
		if tc.wantErr {
			if !errors.Is(err, ErrInvalidIdentifier) {
				t.Errorf("QuoteTable(%s, %q) err = %v, want ErrInvalidIdentifier", tc.dialect, tc.table, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("QuoteTable(%s, %q) unexpected error: %v", tc.dialect, tc.table, err)
		}
		if got != tc.want {
			t.Errorf("QuoteTable(%s, %q) = %q, want %q", tc.dialect, tc.table, got, tc.want)
		}
	}
}

func TestValidatePGType(t *testing.T) {
	valid := map[string]string{
		"text":                       "text",
		"bigint[]":                   "bigint",
		"double   precision":         "double precision",
		"timestamp with time zone[]": "timestamp with time zone",
		"uuid":                       "uuid",
		"jsonb":                      "jsonb",
		"JSONB":                      "jsonb",
		"BYTEA":                      "bytea",
		"UUID[]":                     "uuid",
		"TIMESTAMPTZ":                "timestamptz",
		"DOUBLE   PRECISION[]":       "double precision",
	}
	for in, want := range valid {
		got, err := ValidatePGType(in)
		if err != nil || got != want {
			t.Errorf("ValidatePGType(%q) = (%q, %v), want (%q, nil)", in, got, err, want)
		}
	}

	invalid := []string{
		"",
		"text; DROP TABLE users",
		"varchar(255)",
		"text' OR '1'='1",
		"text--comment",
		"a b c d e",
	}
	for _, in := range invalid {
		if _, err := ValidatePGType(in); !errors.Is(err, ErrInvalidColumnType) {
			t.Errorf("ValidatePGType(%q) = %v, want ErrInvalidColumnType", in, err)
		}
	}
}

func TestValidateBatch(t *testing.T) {
	_, err := validateBatch(nil)
	if !errors.Is(err, ErrMalformedBatch) {
		t.Fatalf("nil batch err = %v, want ErrMalformedBatch", err)
	}

	_, err = validateBatch(&anansi.ItemBatch{
		Table:    "t",
		Columns:  []string{"id", "name"},
		RowCount: 2,
		Values:   [][]any{{1, 2}}, // mismatched column count
	})
	if !errors.Is(err, ErrMalformedBatch) {
		t.Fatalf("mismatched Values len err = %v, want ErrMalformedBatch", err)
	}

	_, err = validateBatch(&anansi.ItemBatch{
		Table:    "t",
		Columns:  []string{"id", "name"},
		RowCount: 2,
		Values:   [][]any{{1, 2}, {"only_one"}},
	})
	if !errors.Is(err, ErrMalformedBatch) {
		t.Fatalf("mismatched row len err = %v, want ErrMalformedBatch", err)
	}

	_, err = validateBatch(&anansi.ItemBatch{
		Table:      "t",
		Columns:    []string{"id"},
		UniqueKeys: []string{"missing"},
		RowCount:   1,
		Values:     [][]any{{1}},
	})
	if !errors.Is(err, ErrMalformedBatch) {
		t.Fatalf("missing unique key err = %v, want ErrMalformedBatch", err)
	}

	_, err = validateBatch(&anansi.ItemBatch{
		Table:    "t; DROP TABLE x",
		Columns:  []string{"id"},
		RowCount: 1,
		Values:   [][]any{{1}},
	})
	if !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("malicious table err = %v, want ErrInvalidIdentifier", err)
	}
}
