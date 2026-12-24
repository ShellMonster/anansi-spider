package mongo

import (
	"errors"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func FuzzMongoBSONKeyValidation(f *testing.F) {
	seeds := []string{
		"title",
		"_id",
		"meta.sku",
		"a.b.c",
		"",
		"$set",
		"$where",
		"meta.$ne",
		".leading",
		"trailing.",
		"double..dot",
		"has\x00nul",
		"system.users",
		" spaced ",
		strings.Repeat("x", 255),
		strings.Repeat("x", 256),
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, key string) {
		fieldErr := validateFieldName(key)
		docErr := validateBSONDocKeys(bson.D{{Key: key, Value: "v"}})

		// validateFieldName and single-key validateBSONDocKeys MUST agree.
		if (fieldErr == nil) != (docErr == nil) {
			t.Fatalf("validateFieldName(%q)=%v disagreed with validateBSONDocKeys=%v", key, fieldErr, docErr)
		}

		// Hard rejection invariants: empty, NUL, leading/trailing/consecutive dots, '$'-prefixed segments.
		mustRejectField := key == "" ||
			strings.IndexByte(key, 0) >= 0 ||
			strings.HasPrefix(key, ".") ||
			strings.HasSuffix(key, ".") ||
			strings.Contains(key, "..") ||
			strings.HasPrefix(key, "$") ||
			strings.Contains(key, ".$")

		if mustRejectField {
			if !errors.Is(fieldErr, ErrInvalidFieldName) {
				t.Fatalf("validateFieldName(%q) = %v, want ErrInvalidFieldName", key, fieldErr)
			}
		} else {
			if fieldErr != nil {
				t.Fatalf("validateFieldName(%q) unexpectedly rejected clean key: %v", key, fieldErr)
			}
			// Clean key paired with a dotted descendant MUST trigger path conflict rejection.
			descendant := key + ".child"
			if err := validateNoPathConflicts([]string{key, descendant}); !errors.Is(err, ErrInvalidFieldName) {
				t.Fatalf("validateNoPathConflicts([%q, %q]) = %v, want ErrInvalidFieldName", key, descendant, err)
			}
		}

		// Collection name validation invariants: reject empty, >255, '$', NUL, control chars,
		// leading/trailing whitespace or '.', '..', and 'system.' prefix.
		collErr := ValidateCollectionName(key)
		hasCtrlOrDollar := false
		for i := 0; i < len(key); i++ {
			c := key[i]
			if c == 0 || c == '$' || c < 0x20 || c == 0x7f {
				hasCtrlOrDollar = true
				break
			}
		}
		mustRejectColl := len(key) == 0 ||
			len(key) > maxCollectionNameLen ||
			strings.TrimSpace(key) != key ||
			strings.HasPrefix(key, "system.") ||
			key[0] == '.' ||
			key[len(key)-1] == '.' ||
			strings.Contains(key, "..") ||
			hasCtrlOrDollar

		if mustRejectColl {
			if !errors.Is(collErr, ErrInvalidCollection) {
				t.Fatalf("ValidateCollectionName(%q) = %v, want ErrInvalidCollection", key, collErr)
			}
		} else if collErr != nil {
			t.Fatalf("ValidateCollectionName(%q) unexpectedly rejected clean collection name: %v", key, collErr)
		}
	})
}
