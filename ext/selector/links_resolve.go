package selector

import (
	"bytes"
	"net/url"
	"strings"
)

// targetLinkAttr inspects a raw HTML start/self-closing tag token without
// advancing tokenizer state and returns the attribute name to rewrite
// ("href" for a/link, "src" for img/script) or "" if the tag is not rewritten.
func targetLinkAttr(raw []byte) string {
	if len(raw) < 3 || raw[0] != '<' {
		return ""
	}
	i := 1
	start := i
	for i < len(raw) && isASCIIAlpha(raw[i]) {
		i++
	}
	if i == start || i >= len(raw) {
		return ""
	}
	// Ensure tag name boundary (must be whitespace, '>', or '/').
	next := raw[i]
	if next != ' ' && next != '\t' && next != '\n' && next != '\r' && next != '\f' && next != '/' && next != '>' {
		return ""
	}
	tag := raw[start:i]
	switch {
	case bytes.EqualFold(tag, []byte("a")), bytes.EqualFold(tag, []byte("link")):
		return "href"
	case bytes.EqualFold(tag, []byte("img")), bytes.EqualFold(tag, []byte("script")):
		return "src"
	default:
		return ""
	}
}

func isASCIIAlpha(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func computeBaseOrigin(u *url.URL) string {
	if u == nil || u.Scheme == "" || u.Host == "" || u.Opaque != "" || u.User != nil {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

// cleanURLAttr trims leading/trailing whitespace and removes embedded ASCII
// tab, CR, and LF characters per WHATWG URL §4.4. Returns with zero
// allocations when no embedded tabs/newlines are present.
func cleanURLAttr(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	hasEmbedded := false
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] == '\t' || trimmed[i] == '\n' || trimmed[i] == '\r' {
			hasEmbedded = true
			break
		}
	}
	if !hasEmbedded {
		return trimmed
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if c != '\t' && c != '\n' && c != '\r' {
			b.WriteByte(c)
		}
	}
	return b.String()
}

// isFastRootRelativePath reports whether s is a clean root-relative path/query
// (starting with a single '/' and containing no dot-segments, fragments, or
// characters that net/url would escape or normalize differently) so
// baseOrigin + s matches base.ResolveReference(url.Parse(s)).String() exactly.
func isFastRootRelativePath(s string) bool {
	if len(s) == 0 || s[0] != '/' || (len(s) > 1 && s[1] == '/') {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c <= 0x20 || c >= 0x7F {
			return false
		}
		switch c {
		case '#', '%', '\\', '"', '<', '>', '^', '`', '{', '|', '}':
			return false
		case '/':
			if i+1 < len(s) && s[i+1] == '.' {
				return false
			}
		}
	}
	return true
}

// resolveAttrURL resolves a single attribute URL against base.
// Returns (resolved, true) only when the attribute should be rewritten and
// differs from the original value.
func resolveAttrURL(rawVal string, base *url.URL, baseOrigin string) (string, bool) {
	trimmed := cleanURLAttr(rawVal)
	if trimmed == "" || strings.HasPrefix(trimmed, "#") {
		return "", false
	}
	if hasPreservedScheme(trimmed) {
		return "", false
	}
	if baseOrigin != "" && isFastRootRelativePath(trimmed) {
		resolved := baseOrigin + trimmed
		if resolved == rawVal {
			return "", false
		}
		return resolved, true
	}
	ref, err := url.Parse(trimmed)
	if err != nil {
		return "", false
	}
	if ref.IsAbs() {
		return "", false
	}
	resolved := base.ResolveReference(ref).String()
	if resolved == rawVal {
		return "", false
	}
	return resolved, true
}

// resolveLinkURL resolves an extracted link href against baseURL for Selection.Links().
// Empty or unparseable links return ("", false).
func resolveLinkURL(rawVal string, base *url.URL) (string, bool) {
	return resolveLinkURLFast(rawVal, base, computeBaseOrigin(base))
}

func resolveLinkURLFast(rawVal string, base *url.URL, baseOrigin string) (string, bool) {
	trimmed := cleanURLAttr(rawVal)
	if trimmed == "" {
		return "", false
	}
	if base == nil {
		return trimmed, true
	}
	if baseOrigin != "" && isFastRootRelativePath(trimmed) {
		return baseOrigin + trimmed, true
	}
	if hasPreservedScheme(trimmed) {
		return trimmed, true
	}
	ref, err := url.Parse(trimmed)
	if err != nil {
		return "", false
	}
	return base.ResolveReference(ref).String(), true
}

func hasPreservedScheme(s string) bool {
	colon := strings.IndexByte(s, ':')
	if colon <= 0 {
		return false
	}
	// If a '/' or '?' or '#' appears before ':', it is a relative path, not a scheme.
	for i := range colon {
		c := s[i]
		if c == '/' || c == '?' || c == '#' {
			return false
		}
	}
	scheme := strings.ToLower(s[:colon])
	switch scheme {
	case "mailto", "javascript", "tel", "data", "blob", "about", "vbscript":
		return true
	default:
		return false
	}
}
