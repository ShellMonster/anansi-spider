package anansi

import (
	"slices"
	"strings"
)

// Canonical lowercase HTTP/2 wire header orders per browser family.
// Exposed via defensive-cloning functions so root BrowserProfile and ext/*
// downloaders share a single source of truth without aliasing shared backing
// arrays.
var (
	chromeHeaderOrder = []string{
		"sec-ch-ua",
		"sec-ch-ua-mobile",
		"sec-ch-ua-platform",
		"sec-ch-ua-arch",
		"sec-ch-ua-bitness",
		"sec-ch-ua-full-version",
		"sec-ch-ua-full-version-list",
		"sec-ch-ua-model",
		"sec-ch-ua-platform-version",
		"sec-ch-ua-wow64",
		"sec-ch-ua-form-factors",
		"upgrade-insecure-requests",
		"user-agent",
		"accept",
		"sec-fetch-site",
		"sec-fetch-mode",
		"sec-fetch-user",
		"sec-fetch-dest",
		"referer",
		"accept-encoding",
		"accept-language",
		"cookie",
		"priority",
	}

	firefoxHeaderOrder = []string{
		"user-agent",
		"accept",
		"accept-language",
		"accept-encoding",
		"referer",
		"upgrade-insecure-requests",
		"sec-fetch-dest",
		"sec-fetch-mode",
		"sec-fetch-site",
		"sec-fetch-user",
		"cookie",
		"priority",
		"te",
	}

	safariHeaderOrder = []string{
		"accept",
		"sec-fetch-site",
		"sec-fetch-dest",
		"accept-language",
		"sec-fetch-mode",
		"user-agent",
		"referer",
		"accept-encoding",
		"cookie",
		"priority",
	}
)

// ChromeHeaderOrder returns a fresh clone of the canonical Chromium
// (Chrome/Edge) wire header order, including low- and high-entropy Client
// Hints, Fetch Metadata, Referer, Cookie, and RFC 9218 Priority slots.
func ChromeHeaderOrder() []string {
	return slices.Clone(chromeHeaderOrder)
}

// FirefoxHeaderOrder returns a fresh clone of the canonical Firefox wire
// header order, including Referer, Fetch Metadata, Cookie, Priority, and TE.
func FirefoxHeaderOrder() []string {
	return slices.Clone(firefoxHeaderOrder)
}

// SafariHeaderOrder returns a fresh clone of the canonical Safari (macOS/iOS)
// wire header order, including Fetch Metadata, Referer, Cookie, and Priority.
func SafariHeaderOrder() []string {
	return slices.Clone(safariHeaderOrder)
}

// ParseAcceptLanguageTags parses an RFC 9110 Accept-Language header value into
// an ordered, case-insensitively deduplicated slice of valid language tags.
//
// Entries with q=0 (e.g. ";q=0", ";q=0.000", ";Q=0"), malformed RFC 9110 §12.4.2
// qvalue parameters, empty entries, wildcard "*", control characters, or
// invalid BCP-47 / RFC 4647 subtag structure are rejected.
func ParseAcceptLanguageTags(header string) []string {
	if header == "" {
		return nil
	}
	var (
		out  []string
		seen map[string]struct{}
	)
	for part := range strings.SplitSeq(header, ",") {
		if hasHeaderControlChar(part) {
			continue
		}
		tagPart, params, hasParams := strings.Cut(part, ";")
		if hasParams && !hasAcceptableQParams(params) {
			continue
		}
		tag := strings.Trim(tagPart, " \t")
		if tag == "" || tag == "*" || !isValidLanguageTag(tag) {
			continue
		}
		lower := strings.ToLower(tag)
		if seen == nil {
			seen = make(map[string]struct{}, 4)
		}
		if _, dup := seen[lower]; dup {
			continue
		}
		seen[lower] = struct{}{}
		out = append(out, tag)
	}
	return out
}

func hasAcceptableQParams(params string) bool {
	for param := range strings.SplitSeq(params, ";") {
		param = strings.Trim(param, " \t")
		if param == "" {
			continue
		}
		key, val, hasEq := strings.Cut(param, "=")
		key = strings.Trim(key, " \t")
		if !strings.EqualFold(key, "q") {
			continue
		}
		if !hasEq || !isPositiveQValue(strings.Trim(val, " \t")) {
			return false
		}
	}
	return true
}

// isPositiveQValue strictly validates RFC 9110 §12.4.2 qvalue syntax:
//
//	qvalue = ( "0" [ "." 0*3DIGIT ] ) / ( "1" [ "." 0*3("0") ] )
//
// and reports whether the parsed quality value is strictly greater than 0.
func isPositiveQValue(s string) bool {
	if len(s) == 0 || len(s) > 5 {
		return false
	}
	switch s[0] {
	case '1':
		if len(s) == 1 {
			return true
		}
		if s[1] != '.' {
			return false
		}
		for i := 2; i < len(s); i++ {
			if s[i] != '0' {
				return false
			}
		}
		return true
	case '0':
		if len(s) < 3 || s[1] != '.' {
			return false
		}
		nonZero := false
		for i := 2; i < len(s); i++ {
			c := s[i]
			if c < '0' || c > '9' {
				return false
			}
			if c != '0' {
				nonZero = true
			}
		}
		return nonZero
	default:
		return false
	}
}

func hasHeaderControlChar(s string) bool {
	for i := range len(s) {
		c := s[i]
		if (c < 0x20 && c != '\t') || c == 0x7f {
			return true
		}
	}
	return false
}

// isValidLanguageTag enforces RFC 4647 / BCP-47 subtag structure split on
// '-' or '_': the primary subtag must be 1..8 ASCII letters and every
// subsequent subtag must be 1..8 ASCII alphanumerics.
func isValidLanguageTag(tag string) bool {
	if tag == "" {
		return false
	}
	subtagIndex := 0
	subtagLen := 0
	for i := range len(tag) {
		c := tag[i]
		if c == '-' || c == '_' {
			if subtagLen == 0 {
				return false
			}
			subtagIndex++
			subtagLen = 0
			continue
		}
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if subtagIndex == 0 {
			if !isAlpha {
				return false
			}
		} else if !isAlpha && !isDigit {
			return false
		}
		subtagLen++
		if subtagLen > 8 {
			return false
		}
	}
	return subtagLen > 0
}
