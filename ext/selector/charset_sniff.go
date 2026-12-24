package selector

import (
	"bytes"
	"mime"
	"net/http"
	"strings"

	"github.com/ShellMonster/anansi-spider/internal/strutil"
	"golang.org/x/net/html"
	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/unicode"
)

const (
	metaSniffLimit      = 8192
	heuristicSniffLimit = 16384
)

func headerContentType(h http.Header) string {
	if h == nil {
		return ""
	}
	return strings.TrimSpace(h.Get("Content-Type"))
}

// parseContentTypeCharset extracts the charset parameter from a Content-Type
// value with zero allocations on standard headers, enforcing parameter token
// boundaries (never matching x-charset=), allowing optional whitespace around
// '=', and falling back to mime.ParseMediaType for escaped or RFC 2231 params.
func parseContentTypeCharset(contentType string) string {
	if contentType == "" {
		return ""
	}
	if cs, ok := scanContentTypeCharset(contentType); ok {
		return cs
	}
	if _, params, err := mime.ParseMediaType(contentType); err == nil {
		if cs := strings.TrimSpace(params["charset"]); cs != "" {
			return cs
		}
	}
	return ""
}

// scanContentTypeCharset parses ';'-delimited media-type parameters without
// allocations. Returns ("", false) only when mime.ParseMediaType fallback is
// needed (RFC 2231 charset*= or backslash escapes inside a quoted charset).
func scanContentTypeCharset(ct string) (string, bool) {
	i := 0
	n := len(ct)
	// Skip media type before the first ';', unless the malformed header begins
	// directly with a charset parameter (e.g. "charset=gbk").
	semi := strings.IndexByte(ct, ';')
	if semi >= 0 {
		i = semi + 1
	} else if !hasPrefixASCIIFold(strings.TrimSpace(ct), "charset") {
		return "", true
	}

	for i < n {
		for i < n && (ct[i] == ';' || ct[i] == ' ' || ct[i] == '\t' || ct[i] == '\r' || ct[i] == '\n') {
			i++
		}
		if i >= n {
			break
		}
		nameStart := i
		for i < n && ct[i] != '=' && ct[i] != ';' {
			i++
		}
		name := strings.TrimSpace(ct[nameStart:i])
		if i >= n || ct[i] == ';' {
			continue
		}
		// Skip '=' and optional whitespace.
		i++
		for i < n && (ct[i] == ' ' || ct[i] == '\t') {
			i++
		}

		// Parse parameter value (quoted or token), respecting quotes so ';'
		// inside a quoted value of an earlier parameter never splits early.
		var val string
		var hasEscape bool
		if i < n && (ct[i] == '"' || ct[i] == '\'') {
			q := ct[i]
			i++
			valStart := i
			for i < n && ct[i] != q {
				if ct[i] == '\\' && q == '"' && i+1 < n {
					hasEscape = true
					i += 2
					continue
				}
				i++
			}
			val = ct[valStart:i]
			if i < n && ct[i] == q {
				i++
			}
			for i < n && ct[i] != ';' {
				i++
			}
		} else {
			valStart := i
			for i < n && ct[i] != ';' {
				i++
			}
			val = strings.TrimSpace(ct[valStart:i])
		}

		if strutil.ASCIIEqualFold(name, "charset*") {
			return "", false
		}
		if strutil.ASCIIEqualFold(name, "charset") {
			if hasEscape {
				return "", false
			}
			if end := strings.IndexAny(val, " \t\r\n"); end >= 0 {
				val = val[:end]
			}
			if cs := strings.TrimSpace(val); cs != "" {
				return cs, true
			}
		}
	}
	return "", true
}

func hasPrefixASCIIFold(s, lowerPrefix string) bool {
	if len(s) < len(lowerPrefix) {
		return false
	}
	return strutil.ASCIIEqualFold(s[:len(lowerPrefix)], lowerPrefix)
}

func resolveMetaEncoding(label string) (encoding.Encoding, string, bool) {
	enc, name, ok := lookupEncoding(label)
	if !ok {
		return nil, "", false
	}
	// Per WHATWG HTML §13.2.3.3, ASCII-compatible <meta> prescanning
	// cannot match real 2-byte UTF-16; any utf-16/utf-16be/utf-16le
	// label found in ASCII metadata MUST map to UTF-8.
	if name == "utf-16" || name == "utf-16le" || name == "utf-16be" {
		return unicode.UTF8, "utf-8", true
	}
	return enc, name, true
}

// sniffMetaCharset extracts the first valid charset encoding from an XML
// declaration or HTML <meta> tags within the first metaSniffLimit bytes,
// continuing past unknown or malformed charset declarations.
func sniffMetaCharset(raw []byte) (encoding.Encoding, string, bool) {
	sample := raw
	if len(sample) > metaSniffLimit {
		sample = sample[:metaSniffLimit]
	}

	// Check XML declaration <?xml ... encoding="..."?> in first 256 bytes.
	xmlHead := sample
	if len(xmlHead) > 256 {
		xmlHead = xmlHead[:256]
	}
	if cs := parseXMLEncodingDecl(xmlHead); cs != "" {
		if enc, name, ok := resolveMetaEncoding(cs); ok {
			return enc, name, true
		}
	}

	z := html.NewTokenizer(bytes.NewReader(sample))
	for {
		tt := z.Next()
		switch tt {
		case html.ErrorToken:
			return nil, "", false
		case html.EndTagToken:
			name, _ := z.TagName()
			if bytes.EqualFold(name, []byte("head")) {
				return nil, "", false
			}
		case html.StartTagToken, html.SelfClosingTagToken:
			name, hasAttr := z.TagName()
			if bytes.EqualFold(name, []byte("body")) {
				return nil, "", false
			}
			if !hasAttr || !bytes.EqualFold(name, []byte("meta")) {
				continue
			}
			var metaCharset, httpEquiv, content string
			for {
				k, v, more := z.TagAttr()
				switch {
				case bytes.EqualFold(k, []byte("charset")):
					metaCharset = strings.TrimSpace(string(v))
				case bytes.EqualFold(k, []byte("http-equiv")):
					httpEquiv = strings.TrimSpace(string(v))
				case bytes.EqualFold(k, []byte("content")):
					content = strings.TrimSpace(string(v))
				}
				if !more {
					break
				}
			}
			if metaCharset != "" {
				if enc, encName, ok := resolveMetaEncoding(metaCharset); ok {
					return enc, encName, true
				}
			}
			if strings.EqualFold(httpEquiv, "content-type") && content != "" {
				if cs := parseContentTypeCharset(content); cs != "" {
					if enc, encName, ok := resolveMetaEncoding(cs); ok {
						return enc, encName, true
					}
				}
			}
		}
	}
}

func parseXMLEncodingDecl(head []byte) string {
	trimmed := bytes.TrimSpace(head)
	if !bytes.HasPrefix(trimmed, []byte("<?xml")) {
		return ""
	}
	end := bytes.Index(trimmed, []byte("?>"))
	if end < 0 {
		return ""
	}
	decl := string(trimmed[:end])
	idx := indexASCIIFold(decl, "encoding")
	if idx < 0 {
		return ""
	}
	rest := strings.TrimSpace(decl[idx+len("encoding"):])
	if !strings.HasPrefix(rest, "=") {
		return ""
	}
	rest = strings.TrimSpace(rest[1:])
	if len(rest) < 2 || (rest[0] != '"' && rest[0] != '\'') {
		return ""
	}
	q := rest[0]
	rest = rest[1:]
	closeIdx := strings.IndexByte(rest, q)
	if closeIdx <= 0 {
		return ""
	}
	return strings.TrimSpace(rest[:closeIdx])
}

// indexASCIIFold locates lowerNeedle (which must be lowercase ASCII) inside s
// using ASCII case-insensitive byte comparison. Unlike indexing strings.ToLower(s)
// and slicing s, this never panics when s contains invalid UTF-8 or multi-byte
// runes whose lowercasing changes byte length.
func indexASCIIFold(s, lowerNeedle string) int {
	n := len(lowerNeedle)
	if n == 0 || n > len(s) {
		return -1
	}
	for i := 0; i <= len(s)-n; i++ {
		match := true
		for j := 0; j < n; j++ {
			c := s[i+j]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != lowerNeedle[j] {
				match = false
				break
			}
		}
		if match {
			return i
		}
	}
	return -1
}
