package deltahash

import (
	"testing"
	"time"
)

func TestHasherDeterministicAndTypeTagged(t *testing.T) {
	hashOf := func(v any) string {
		h := NewSHA256()
		h.WriteValue(v)
		return h.SumHex()
	}

	if hashOf(int(42)) != hashOf(int64(42)) {
		t.Fatal("expected int(42) and int64(42) to hash identically")
	}
	if hashOf("42") == hashOf(42) {
		t.Fatal("expected string and int to produce distinct type-tagged hashes")
	}
	if hashOf(map[string]int{"a": 1, "b": 2}) != hashOf(map[string]int{"b": 2, "a": 1}) {
		t.Fatal("expected map hashing to be order-independent")
	}

	t1 := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	t2 := t1.In(time.FixedZone("UTC+8", 8*3600))
	if hashOf(t1) != hashOf(t2) {
		t.Fatal("expected equal UTC instants to hash identically")
	}

	// Verify cycle guard terminates cleanly on cyclic pointers.
	type node struct {
		Name string
		Next *node
	}
	n := &node{Name: "loop"}
	n.Next = n
	if got := hashOf(n); len(got) != 64 {
		t.Fatalf("expected 64-char sha256 hex for cyclic struct, got %q", got)
	}
}
