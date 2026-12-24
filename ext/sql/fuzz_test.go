package sql

import (
	"errors"
	"strings"
	"testing"
)

func isValidSQLIdentRef(s string) bool {
	if len(s) == 0 || len(s) > maxIdentifierLen {
		return false
	}
	c0 := s[0]
	if !((c0 >= 'a' && c0 <= 'z') || (c0 >= 'A' && c0 <= 'Z') || c0 == '_') {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}

func FuzzSQLIdentifierValidation(f *testing.F) {
	seeds := []string{
		"users",
		"_internal_01",
		"A",
		"public.users",
		"a.b.c",
		"",
		"1leading_digit",
		"users; DROP TABLE users;--",
		"users' OR '1'='1",
		`users" OR "1"="1`,
		"users` OR `1`=`1",
		"users\x00name",
		"users name",
		"users--comment",
		"users/*comment*/",
		strings.Repeat("a", 64),
		strings.Repeat("a", 65),
		"double precision",
		"timestamptz[]",
		"text; DROP TABLE x",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	injectionFragments := []string{";", "'", `"`, "`", "\x00", "--", "/*", "*/", " ", "\t", "\n", "\r"}

	f.Fuzz(func(t *testing.T, input string) {
		wantValidIdent := isValidSQLIdentRef(input)
		err := ValidateIdentifier(input)
		if wantValidIdent {
			if err != nil {
				t.Fatalf("ValidateIdentifier(%q) failed unexpectedly: %v", input, err)
			}
			pgQ, pgErr := QuoteIdentifier(DialectPostgres, input)
			if pgErr != nil || pgQ != `"`+input+`"` {
				t.Fatalf("QuoteIdentifier(Postgres, %q) = (%q, %v)", input, pgQ, pgErr)
			}
			myQ, myErr := QuoteIdentifier(DialectMySQL, input)
			if myErr != nil || myQ != "`"+input+"`" {
				t.Fatalf("QuoteIdentifier(MySQL, %q) = (%q, %v)", input, myQ, myErr)
			}
		} else {
			if !errors.Is(err, ErrInvalidIdentifier) {
				t.Fatalf("ValidateIdentifier(%q) = %v, want ErrInvalidIdentifier", input, err)
			}
			if _, pgErr := QuoteIdentifier(DialectPostgres, input); !errors.Is(pgErr, ErrInvalidIdentifier) {
				t.Fatalf("QuoteIdentifier(Postgres, %q) err = %v, want ErrInvalidIdentifier", input, pgErr)
			}
			if _, myErr := QuoteIdentifier(DialectMySQL, input); !errors.Is(myErr, ErrInvalidIdentifier) {
				t.Fatalf("QuoteIdentifier(MySQL, %q) err = %v, want ErrInvalidIdentifier", input, myErr)
			}
		}

		// Injection characters MUST ALWAYS be rejected by ValidateIdentifier & ValidateTableIdentifier.
		hasInjection := false
		for _, frag := range injectionFragments {
			if strings.Contains(input, frag) {
				hasInjection = true
				break
			}
		}
		if hasInjection {
			if err := ValidateIdentifier(input); !errors.Is(err, ErrInvalidIdentifier) {
				t.Fatalf("ValidateIdentifier accepted injection input %q", input)
			}
			if err := ValidateTableIdentifier(input); !errors.Is(err, ErrInvalidIdentifier) {
				t.Fatalf("ValidateTableIdentifier accepted injection input %q", input)
			}
		}

		// ValidateTableIdentifier exact model: valid ident OR schema.table of two valid idents.
		var wantValidTable bool
		if s1, s2, hasDot := strings.Cut(input, "."); !hasDot {
			wantValidTable = isValidSQLIdentRef(input)
		} else if !strings.ContainsRune(s2, '.') {
			wantValidTable = isValidSQLIdentRef(s1) && isValidSQLIdentRef(s2)
		}
		tblErr := ValidateTableIdentifier(input)
		if wantValidTable && tblErr != nil {
			t.Fatalf("ValidateTableIdentifier(%q) failed unexpectedly: %v", input, tblErr)
		}
		if !wantValidTable && !errors.Is(tblErr, ErrInvalidIdentifier) {
			t.Fatalf("ValidateTableIdentifier(%q) = %v, want ErrInvalidIdentifier", input, tblErr)
		}

		// ValidatePGType MUST ALWAYS reject dangerous SQL injection punctuation.
		for _, bad := range []string{";", "'", `"`, "`", "\x00", "--", "/*", "(", ")"} {
			if strings.Contains(input, bad) {
				if _, pgTypeErr := ValidatePGType(input); !errors.Is(pgTypeErr, ErrInvalidColumnType) {
					t.Fatalf("ValidatePGType accepted dangerous input %q (err=%v)", input, pgTypeErr)
				}
				break
			}
		}
	})
}
