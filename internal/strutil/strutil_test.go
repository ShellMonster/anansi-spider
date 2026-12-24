package strutil

import (
	"testing"
	"unicode/utf8"
)

func TestTrimIncompleteUTF8(t *testing.T) {
	full := []byte("hello世界")
	if got := string(TrimIncompleteUTF8(full)); got != "hello世界" {
		t.Fatalf("valid UTF-8 modified: %q", got)
	}
	// Truncate inside 3-byte rune '界' (last 1 or 2 bytes missing).
	trunc1 := full[:len(full)-1]
	if got := string(TrimIncompleteUTF8(trunc1)); got != "hello世" || !utf8.ValidString(got) {
		t.Fatalf("trunc1 = %q, want %q", got, "hello世")
	}
	trunc2 := full[:len(full)-2]
	if got := string(TrimIncompleteUTF8(trunc2)); got != "hello世" || !utf8.ValidString(got) {
		t.Fatalf("trunc2 = %q, want %q", got, "hello世")
	}
	if got := TrimIncompleteUTF8(nil); len(got) != 0 {
		t.Fatalf("nil input returned %v", got)
	}
}

func TestASCIIEqualFold(t *testing.T) {
	cases := []struct {
		a, lower string
		want     bool
	}{
		{"HREF", "href", true},
		{"Content-Type", "content-type", true},
		{"href", "href", true},
		{"hrefs", "href", false},
		{"src", "href", false},
	}
	for _, tc := range cases {
		if got := ASCIIEqualFold(tc.a, tc.lower); got != tc.want {
			t.Errorf("ASCIIEqualFold(%q, %q) = %v, want %v", tc.a, tc.lower, got, tc.want)
		}
	}
}
