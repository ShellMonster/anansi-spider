package tls

import (
	"slices"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
	fhttp "github.com/bogdanfinn/fhttp"
)

// commonLowerHeader maps frequent canonical HTTP header names to their
// lowercase wire names to avoid per-request strings.ToLower allocations.
var commonLowerHeader = map[string]string{
	"Accept":                      "accept",
	"Accept-Encoding":             "accept-encoding",
	"Accept-Language":             "accept-language",
	"Authorization":               "authorization",
	"Cache-Control":               "cache-control",
	"Connection":                  "connection",
	"Content-Length":              "content-length",
	"Content-Type":                "content-type",
	"Cookie":                      "cookie",
	"Host":                        "host",
	"Origin":                      "origin",
	"Pragma":                      "pragma",
	"Priority":                    "priority",
	"Proxy-Authorization":         "proxy-authorization",
	"Referer":                     "referer",
	"Sec-Ch-Ua":                   "sec-ch-ua",
	"Sec-Ch-Ua-Arch":              "sec-ch-ua-arch",
	"Sec-Ch-Ua-Bitness":           "sec-ch-ua-bitness",
	"Sec-Ch-Ua-Form-Factors":      "sec-ch-ua-form-factors",
	"Sec-Ch-Ua-Full-Version":      "sec-ch-ua-full-version",
	"Sec-Ch-Ua-Full-Version-List": "sec-ch-ua-full-version-list",
	"Sec-Ch-Ua-Mobile":            "sec-ch-ua-mobile",
	"Sec-Ch-Ua-Model":             "sec-ch-ua-model",
	"Sec-Ch-Ua-Platform":          "sec-ch-ua-platform",
	"Sec-Ch-Ua-Platform-Version":  "sec-ch-ua-platform-version",
	"Sec-Ch-Ua-Wow64":             "sec-ch-ua-wow64",
	"Sec-Fetch-Dest":              "sec-fetch-dest",
	"Sec-Fetch-Mode":              "sec-fetch-mode",
	"Sec-Fetch-Site":              "sec-fetch-site",
	"Sec-Fetch-User":              "sec-fetch-user",
	"Te":                          "te",
	"Upgrade-Insecure-Requests":   "upgrade-insecure-requests",
	"User-Agent":                  "user-agent",
	"X-Requested-With":            "x-requested-with",
}

func lowerHeaderName(k string) string {
	if lh, ok := commonLowerHeader[k]; ok {
		return lh
	}
	return strings.ToLower(k)
}

func fullCapStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	cp := make([]string, len(in))
	copy(cp, in)
	return cp[:len(cp):len(cp)]
}

// compiledProfileTemplate holds immutable pre-canonicalized headers and
// normalized HeaderOrder structures for a Profile so buildFHTTPRequest avoids
// re-lowercasing, re-canonicalizing, and allocating per-header slices on every
// outgoing request. All slice values use full-cap bounds (len == cap) so any
// subsequent append allocates a fresh slice without mutating the template.
type compiledProfileTemplate struct {
	docHeaders    fhttp.Header
	fetchHeaders  fhttp.Header
	headerOrder   []string
	orderSet      map[string]struct{}
	docExtras     []string
	fetchExtras   []string
	pseudoOrder   []string
	userAgent     string
	srcHeadersLen int
	srcOrderLen   int
	srcPseudoLen  int
}

func (p *Profile) compileTemplate() {
	if p == nil {
		return
	}
	orderSrc := p.HeaderOrder
	if len(orderSrc) == 0 {
		orderSrc = anansi.ChromeHeaderOrder()
	}
	order := make([]string, 0, len(orderSrc))
	orderSet := make(map[string]struct{}, len(orderSrc))
	for _, h := range orderSrc {
		lh := strings.ToLower(strings.TrimSpace(h))
		if lh == "" {
			continue
		}
		if _, dup := orderSet[lh]; dup {
			continue
		}
		order = append(order, lh)
		orderSet[lh] = struct{}{}
	}
	order = order[:len(order):len(order)]

	browserFetch := p.isBrowserFetchProfile()
	docHeaders := make(fhttp.Header, len(p.DefaultHeaders)+1)
	fetchHeaders := make(fhttp.Header, len(p.DefaultHeaders)+1)
	for k, vals := range p.DefaultHeaders {
		if len(vals) == 0 {
			continue
		}
		ck := fhttp.CanonicalHeaderKey(k)
		fc := fullCapStrings(vals)
		if existing, ok := docHeaders[ck]; ok {
			merged := make([]string, 0, len(existing)+len(fc))
			merged = append(merged, existing...)
			merged = append(merged, fc...)
			docHeaders[ck] = merged[:len(merged):len(merged)]
		} else {
			docHeaders[ck] = fc
		}
		if !anansi.IsNavOnlyHeader(ck) && !anansi.IsFetchOverrideHeader(ck) &&
			(!browserFetch || (ck != "Accept" && ck != "Priority")) {
			if existing, ok := fetchHeaders[ck]; ok {
				merged := make([]string, 0, len(existing)+len(fc))
				merged = append(merged, existing...)
				merged = append(merged, fc...)
				fetchHeaders[ck] = merged[:len(merged):len(merged)]
			} else {
				fetchHeaders[ck] = fc
			}
		}
	}
	if p.UserAgent != "" {
		uaSlice := fullCapStrings([]string{p.UserAgent})
		docHeaders["User-Agent"] = uaSlice
		fetchHeaders["User-Agent"] = uaSlice
	}

	collectExtras := func(h fhttp.Header) []string {
		var extras []string
		for k := range h {
			lk := lowerHeaderName(k)
			if _, ok := orderSet[lk]; !ok {
				extras = append(extras, lk)
			}
		}
		if len(extras) > 1 {
			slices.Sort(extras)
			extras = slices.Compact(extras)
		}
		return fullCapStrings(extras)
	}

	p.compiled = &compiledProfileTemplate{
		docHeaders:    docHeaders,
		fetchHeaders:  fetchHeaders,
		headerOrder:   order,
		orderSet:      orderSet,
		docExtras:     collectExtras(docHeaders),
		fetchExtras:   collectExtras(fetchHeaders),
		pseudoOrder:   fullCapStrings(p.PseudoHeaderOrder),
		userAgent:     p.UserAgent,
		srcHeadersLen: len(p.DefaultHeaders),
		srcOrderLen:   len(p.HeaderOrder),
		srcPseudoLen:  len(p.PseudoHeaderOrder),
	}
}

func (p Profile) activeTemplate() *compiledProfileTemplate {
	t := p.compiled
	if t == nil {
		return nil
	}
	if t.userAgent != p.UserAgent ||
		t.srcHeadersLen != len(p.DefaultHeaders) ||
		t.srcOrderLen != len(p.HeaderOrder) ||
		t.srcPseudoLen != len(p.PseudoHeaderOrder) {
		return nil
	}
	return t
}

// isBrowserFetchProfile reports whether p represents a browser TLS profile
// that should emit browser ModeFetch defaults (Accept: */*, Priority: u=1, i,
// Sec-Fetch-*). Non-browser profiles (e.g., native Android OkHttp4) return
// false so ModeFetch does not inject browser-only headers.
func (p Profile) isBrowserFetchProfile() bool {
	b := strings.ToLower(strings.TrimSpace(p.Browser))
	if b == "" {
		b = inferBrowserFromTLSKey(p.TLSClientKey)
	}
	switch b {
	case "chrome", "firefox", "safari", "edge":
		return true
	case "":
		return p.DefaultHeaders.Get("Sec-Fetch-Mode") != "" ||
			p.DefaultHeaders.Get("Sec-Fetch-Dest") != "" ||
			p.DefaultHeaders.Get("Priority") != ""
	default:
		return false
	}
}

func isAttemptProfileCompatible(bp *anansi.BrowserProfile, resolved Profile) bool {
	if bp == nil {
		return false
	}
	if bp.Kind == anansi.ProfileCrawler {
		return true
	}
	resolvedBrowser := strings.ToLower(strings.TrimSpace(resolved.Browser))
	if resolvedBrowser == "" {
		resolvedBrowser = inferBrowserFromTLSKey(resolved.TLSClientKey)
	}
	if resolvedBrowser == "" && resolved.customClientProfile != nil {
		return true
	}

	bpBrowser := strings.ToLower(bp.Browser.String())
	switch bpBrowser {
	case "chrome":
		if resolvedBrowser != "chrome" {
			return false
		}
	case "edge":
		if resolvedBrowser != "chrome" && resolvedBrowser != "edge" {
			return false
		}
	case "firefox":
		if resolvedBrowser != "firefox" {
			return false
		}
	case "safari":
		if resolvedBrowser != "safari" {
			return false
		}
	default:
		return false
	}

	bpOS := strings.ToLower(strings.TrimSpace(bp.OS))
	bpMobile := bp.Kind == anansi.ProfileMobile || bpOS == "android" || bpOS == "ios"
	if resolved.Mobile != bpMobile {
		return false
	}
	switch resolvedBrowser {
	case "safari":
		if resolved.Mobile {
			if bpOS != "" && bpOS != "ios" {
				return false
			}
		} else if bpOS != "" && bpOS != "macos" {
			return false
		}
	case "android":
		if bpOS != "" && bpOS != "android" {
			return false
		}
	}

	if resolvedVer := extractTLSKeyVersion(resolved.TLSClientKey); resolvedVer != "" {
		bpVer := extractBrowserProfileVersion(bp, resolvedBrowser)
		if bpVer != "" && bpVer != resolvedVer {
			return false
		}
	}
	return true
}

func inferBrowserFromTLSKey(key string) string {
	lk := strings.ToLower(strings.TrimSpace(key))
	switch {
	case strings.HasPrefix(lk, "chrome_"), strings.HasPrefix(lk, "brave_"), strings.HasPrefix(lk, "opera_"):
		return "chrome"
	case strings.HasPrefix(lk, "firefox_"):
		return "firefox"
	case strings.HasPrefix(lk, "safari_"):
		return "safari"
	case strings.HasPrefix(lk, "okhttp4_"), strings.Contains(lk, "android"):
		return "android"
	default:
		return ""
	}
}

func extractTLSKeyVersion(key string) string {
	lk := strings.ToLower(strings.TrimSpace(key))
	if lk == "" {
		return ""
	}
	lk = strings.TrimSuffix(lk, "_psk_pq")
	lk = strings.TrimSuffix(lk, "_psk")
	parts := strings.Split(lk, "_")
	var nums []string
	for _, part := range parts {
		if isDigits(part) {
			nums = append(nums, part)
		}
	}
	if len(nums) == 0 {
		return ""
	}
	if strings.HasPrefix(lk, "safari_") && len(nums) >= 2 {
		return nums[0] + "." + nums[1]
	}
	return nums[0]
}

func extractBrowserProfileVersion(bp *anansi.BrowserProfile, resolvedBrowser string) string {
	if bp == nil {
		return ""
	}
	wantMinor := resolvedBrowser == "safari"
	if ver := parseVersionToken(bp.Version, wantMinor); ver != "" {
		return ver
	}
	if ver := extractTLSKeyVersion(bp.TLSKey); ver != "" {
		return ver
	}
	if ua := bp.UA; ua != "" {
		var marker string
		switch resolvedBrowser {
		case "chrome":
			marker = "Chrome/"
		case "firefox":
			marker = "Firefox/"
		case "safari":
			marker = "Version/"
		}
		if marker != "" {
			if _, after, ok := strings.Cut(ua, marker); ok {
				tok, _, _ := strings.Cut(after, " ")
				return parseVersionToken(tok, wantMinor)
			}
		}
	}
	return ""
}

func parseVersionToken(raw string, wantMinor bool) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	parts := strings.Split(s, ".")
	if len(parts) == 0 || !isDigits(parts[0]) {
		return ""
	}
	if wantMinor && len(parts) >= 2 && isDigits(parts[1]) {
		return parts[0] + "." + parts[1]
	}
	return parts[0]
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
