package strutil

import "unicode/utf8"

// TrimIncompleteUTF8 strips any trailing truncated multi-byte UTF-8 sequence
// from b without allocating.
func TrimIncompleteUTF8(b []byte) []byte {
	n := len(b)
	if n == 0 {
		return b
	}
	start := max(0, n-utf8.UTFMax)
	for i := n - 1; i >= start; i-- {
		if utf8.RuneStart(b[i]) {
			if utf8.FullRune(b[i:]) {
				return b
			}
			return b[:i]
		}
	}
	return b
}

// ASCIIEqualFold reports whether a equals lowerTarget using ASCII-only
// case-insensitive comparison. lowerTarget MUST already be ASCII lowercase.
func ASCIIEqualFold(a, lowerTarget string) bool {
	if len(a) != len(lowerTarget) {
		return false
	}
	for i := range len(a) {
		c := a[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lowerTarget[i] {
			return false
		}
	}
	return true
}
