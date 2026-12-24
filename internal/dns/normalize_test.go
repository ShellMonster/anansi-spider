package dns

import "testing"

func TestNormalizeHostPairedBracketsAndTrailingDots(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"Example.COM...", "example.com"},
		{"[::1]", "::1"},
		{"[::1]:8080", "::1"},
		{"[unmatched", "[unmatched"},
		{"unmatched]", "unmatched]"},
		{"  API.Example.com:443 ", "api.example.com"},
	}
	for _, tc := range cases {
		if got := normalizeHost(tc.in); got != tc.want {
			t.Errorf("normalizeHost(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
