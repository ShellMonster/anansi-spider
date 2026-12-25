package anansi

import (
	"net/netip"
	"slices"
	"strings"
)

// Canonical lowercase HTTP/2 wire header orders per browser family.
// Exposed via defensive-cloning functions so root BrowserProfile and ext/*
// downloaders share a single source of truth without aliasing shared backing
// arrays.
var (
	chromeHeaderOrder = []string{
		"content-length",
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
		"content-type",
		"upgrade-insecure-requests",
		"user-agent",
		"accept",
		"origin",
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
		"content-type",
		"content-length",
		"origin",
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
		"content-type",
		"origin",
		"accept",
		"sec-fetch-site",
		"sec-fetch-dest",
		"accept-language",
		"sec-fetch-mode",
		"user-agent",
		"referer",
		"content-length",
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

// multiLabelPublicSuffixes lists common multi-label effective TLDs used by
// DeriveSecFetchSite to determine schemefully same-site registrable domains
// (eTLD+1) without external dependencies (ADR-01).
var multiLabelPublicSuffixes = map[string]struct{}{
	"co.uk": {}, "org.uk": {}, "ac.uk": {}, "gov.uk": {},
	"com.cn": {}, "net.cn": {}, "org.cn": {}, "gov.cn": {}, "edu.cn": {},
	"com.au": {}, "net.au": {}, "org.au": {},
	"co.jp": {}, "ne.jp": {}, "or.jp": {}, "ac.jp": {}, "go.jp": {},
	"com.br": {}, "com.tw": {}, "com.hk": {}, "com.sg": {},
	"co.kr": {}, "co.in": {}, "co.nz": {}, "com.mx": {}, "com.tr": {},
	"co.za": {}, "com.ua": {}, "com.pl": {}, "com.ar": {}, "com.my": {},
	"com.vn": {}, "co.id": {}, "co.th": {}, "com.ph": {},
}

// DeriveSecFetchSite computes the W3C Fetch Metadata Sec-Fetch-Site header
// value ("none", "same-origin", "same-site", or "cross-site") for a request
// initiated from sourceURL (e.g., Origin or Referer) to targetURL.
//
// It returns "none" when sourceURL is empty/whitespace-only, "cross-site" when
// sourceURL is non-empty but either URL is opaque or fails CanonicalOrigin
// (e.g., "null", "data:", "file:", "ftp://", or malformed URLs), "same-origin"
// when canonical origins match, "same-site" when schemes match and both hosts
// resolve to the same WHATWG HTML §7.1.5 site (registrable domain eTLD+1, or
// falling back to the canonical host/normalized IP literal when no registrable
// domain exists, ignoring port), and "cross-site" otherwise.
func DeriveSecFetchSite(sourceURL, targetURL string) string {
	if strings.TrimSpace(sourceURL) == "" {
		return "none"
	}
	srcOrigin, ok1 := CanonicalOrigin(sourceURL)
	dstOrigin, ok2 := CanonicalOrigin(targetURL)
	if !ok1 || !ok2 {
		return "cross-site"
	}
	if srcOrigin == dstOrigin {
		return "same-origin"
	}
	srcScheme, srcHost := splitCanonicalOrigin(srcOrigin)
	dstScheme, dstHost := splitCanonicalOrigin(dstOrigin)
	if srcScheme != dstScheme {
		return "cross-site"
	}
	srcSite := siteForHost(srcHost)
	dstSite := siteForHost(dstHost)
	if srcSite != "" && srcSite == dstSite {
		return "same-site"
	}
	return "cross-site"
}

func siteForHost(host string) string {
	if site := registrableSite(host); site != "" {
		return site
	}
	host = CanonicalHost(host)
	if host == "" {
		return ""
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return addr.String()
	}
	return host
}

func splitCanonicalOrigin(origin string) (scheme, host string) {
	scheme, rest, _ := strings.Cut(origin, "://")
	if strings.HasPrefix(rest, "[") {
		if end := strings.IndexByte(rest, ']'); end > 1 {
			return scheme, rest[1:end]
		}
		return scheme, ""
	}
	host, _, _ = strings.Cut(rest, ":")
	return scheme, host
}

func registrableSite(host string) string {
	host = CanonicalHost(host)
	if host == "" || host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return ""
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return ""
	}
	labels := strings.Split(host, ".")
	if len(labels) < 2 {
		return ""
	}
	for _, lbl := range labels {
		if lbl == "" {
			return ""
		}
	}
	n := len(labels)
	last2 := labels[n-2] + "." + labels[n-1]
	if _, multi := multiLabelPublicSuffixes[last2]; multi {
		if n < 3 {
			return ""
		}
		return labels[n-3] + "." + last2
	}
	return last2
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
