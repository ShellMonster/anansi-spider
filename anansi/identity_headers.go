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
// Parameters (such as ";q=0.9"), empty entries, and wildcard "*" are stripped
// or ignored. Entries containing control characters or characters outside
// [A-Za-z0-9-_] are rejected.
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
		if tag, _, ok := strings.Cut(part, ";"); ok {
			part = tag
		}
		tag := strings.Trim(part, " \t")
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

func hasHeaderControlChar(s string) bool {
	for i := range len(s) {
		c := s[i]
		if (c < 0x20 && c != '\t') || c == 0x7f {
			return true
		}
	}
	return false
}

func isValidLanguageTag(tag string) bool {
	if tag == "" {
		return false
	}
	for i := range len(tag) {
		c := tag[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if !isAlpha && !isDigit && c != '-' && c != '_' {
			return false
		}
	}
	return true
}
