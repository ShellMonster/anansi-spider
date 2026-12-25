package anansi

import (
	"maps"
	"runtime"
	"slices"
	"strconv"
	"strings"
)

// ProfileKind classifies the high-level form factor of a BrowserProfile.
type ProfileKind uint8

const (
	ProfileBrowser ProfileKind = iota
	ProfileMobile
	ProfileCrawler
)

// String returns a human-readable label for ProfileKind.
func (k ProfileKind) String() string {
	switch k {
	case ProfileBrowser:
		return "browser"
	case ProfileMobile:
		return "mobile"
	case ProfileCrawler:
		return "crawler"
	default:
		return "unknown"
	}
}

// BrowserType identifies the browser family represented by a BrowserProfile.
type BrowserType uint8

const (
	BrowserChrome BrowserType = iota
	BrowserFirefox
	BrowserSafari
	BrowserEdge
	BrowserCrawler
)

// String returns a human-readable label for BrowserType.
func (b BrowserType) String() string {
	switch b {
	case BrowserChrome:
		return "chrome"
	case BrowserFirefox:
		return "firefox"
	case BrowserSafari:
		return "safari"
	case BrowserEdge:
		return "edge"
	case BrowserCrawler:
		return "crawler"
	default:
		return "unknown"
	}
}

// BrowserCategory selects built-in BrowserProfile pools for ProfilePicker and
// RandomUAMiddleware.
type BrowserCategory string

const (
	CategoryChrome       BrowserCategory = "chrome"
	CategoryMobileChrome BrowserCategory = "mobile_chrome"
	CategoryFirefox      BrowserCategory = "firefox"
	CategorySafari       BrowserCategory = "safari"
	CategoryEdge         BrowserCategory = "edge"
	CategoryCrawler      BrowserCategory = "crawler"
)

// RequestMode controls whether IdentityMiddleware stamps navigation document
// headers, XHR/fetch API headers, or minimal transport-only headers.
type RequestMode uint8

const (
	// ModeDocument represents top-level browser document navigation.
	ModeDocument RequestMode = iota
	// ModeFetch represents in-page fetch/XHR API requests. It strips
	// navigation-only headers (Upgrade-Insecure-Requests, Sec-Fetch-User,
	// Cache-Control) and defaults Accept: */*, Priority: u=1, i,
	// Sec-Fetch-Dest: empty, Sec-Fetch-Mode: cors, and Sec-Fetch-Site derived
	// via DeriveSecFetchSite from Origin (falling back to Referer) when not
	// explicitly set by the caller.
	ModeFetch
	// ModeTransportOnly skips browser-navigation and fetch header stamping
	// (Sec-Fetch-*, Sec-CH-UA*, Accept, Upgrade-Insecure-Requests, Accept-CH
	// hints) and sets only a minimal User-Agent (if absent) while preserving
	// all caller-owned headers (Authorization, custom signed headers, etc.).
	ModeTransportOnly
)

// RequestModeMetaKey allows overriding RequestMode per Request via
// Request.SetMeta(RequestModeMetaKey, ModeFetch).
var RequestModeMetaKey = NewMetaKey[RequestMode]("_anansi_request_mode")

// BrowserProfile represents a coherent browser identity bundle where User-Agent,
// low-entropy Client Hints, Fetch Metadata, Accept headers, TLS fingerprint key,
// header order, and opt-in high-entropy Client Hints are mutually consistent.
type BrowserProfile struct {
	Name             string
	Kind             ProfileKind
	Browser          BrowserType
	OS               string // "windows", "macos", "linux", "android", "ios", or "" for crawlers
	Version          string
	UA               string
	TLSKey           string
	Headers          map[string]string // Low-entropy headers only
	HighEntropyHints map[string]string // Sent ONLY over HTTPS after Accept-CH opt-in
	HeaderOrder      []string
	Weight           int
}

// Clone returns a deep copy of p so callers cannot mutate shared profile tables.
func (p BrowserProfile) Clone() BrowserProfile {
	cp := p
	if p.Headers != nil {
		cp.Headers = maps.Clone(p.Headers)
	}
	if p.HighEntropyHints != nil {
		cp.HighEntropyHints = maps.Clone(p.HighEntropyHints)
	}
	if p.HeaderOrder != nil {
		cp.HeaderOrder = slices.Clone(p.HeaderOrder)
	}
	return cp
}

// LookupHeader looks up header name in p.Headers (and p.HighEntropyHints if not
// present in p.Headers) case-insensitively.
func (p *BrowserProfile) LookupHeader(name string) (string, bool) {
	if p == nil || strings.TrimSpace(name) == "" {
		return "", false
	}
	if v, ok := lookupHeaderCaseInsensitive(p.Headers, name); ok {
		return v, true
	}
	return lookupHeaderCaseInsensitive(p.HighEntropyHints, name)
}

// HintHeader is a single canonicalized Client Hint header name/value pair.
type HintHeader struct {
	Name  string
	Value string
}

// canonicalHighEntropyHintOrder defines Chrome's canonical emission order for
// opted-in high-entropy Client Hints.
var canonicalHighEntropyHintOrder = []string{
	"Sec-Ch-Ua-Arch",
	"Sec-Ch-Ua-Bitness",
	"Sec-Ch-Ua-Full-Version",
	"Sec-Ch-Ua-Full-Version-List",
	"Sec-Ch-Ua-Model",
	"Sec-Ch-Ua-Platform-Version",
	"Sec-Ch-Ua-WoW64",
	"Device-Memory",
	"Dpr",
	"Viewport-Width",
}

// canonicalHintName maps lowercased Accept-CH token names to canonical header
// names in canonicalHighEntropyHintOrder.
var canonicalHintName = func() map[string]string {
	m := make(map[string]string, len(canonicalHighEntropyHintOrder))
	for _, h := range canonicalHighEntropyHintOrder {
		m[strings.ToLower(h)] = h
	}
	return m
}()

func hostProfileOS() string {
	switch runtime.GOOS {
	case "darwin":
		return "macos"
	case "windows":
		return "windows"
	default:
		return "linux"
	}
}

func normalizeProfileOS(s string) string {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "darwin", "mac", "macos", "osx":
		return "macos"
	case "win", "win32", "win64", "windows":
		return "windows"
	case "linux":
		return "linux"
	case "android":
		return "android"
	case "ios", "iphone", "ipad":
		return "ios"
	case "*", "any", "all":
		return "*"
	default:
		return strings.ToLower(strings.TrimSpace(s))
	}
}

// BuiltinProfiles returns deep-cloned built-in BrowserProfiles for the requested
// categories. When no categories are provided, all built-in categories are returned.
func BuiltinProfiles(categories ...BrowserCategory) []BrowserProfile {
	cats := categories
	if len(cats) == 0 {
		cats = allBuiltinCategories
	}
	seen := make(map[BrowserCategory]struct{}, len(cats))
	var out []BrowserProfile
	for _, cat := range cats {
		if _, dup := seen[cat]; dup {
			continue
		}
		seen[cat] = struct{}{}
		for _, p := range builtinProfilePools[cat] {
			out = append(out, p.Clone())
		}
	}
	return out
}

var (
	chromiumGREASEChars    = [...]byte{' ', '(', ':', '-', '.', '/', ')', ';', '=', '?', '_'}
	chromiumGREASEVersions = [...]string{"8", "99", "24"}
	chromiumGREASEOrders   = [...][3]int{
		{0, 1, 2},
		{0, 2, 1},
		{1, 0, 2},
		{1, 2, 0},
		{2, 0, 1},
		{2, 1, 0},
	}
)

// ChromiumSecCHUA generates Chromium's deterministic per-major GREASE
// Sec-CH-UA and Sec-CH-UA-Full-Version-List headers matching
// components/embedder_support/user_agent_utils.cc
// (GetGreasedUserAgentBrandVersion + GenerateBrandVersionList 6-way
// permutation) for Chromium-family brands such as "Google Chrome" and
// "Microsoft Edge".
func ChromiumSecCHUA(brand, major, fullVersion string) (secCHUA, fullVersionList string) {
	brand = strings.TrimSpace(brand)
	if brand == "" {
		brand = "Google Chrome"
	}
	major = strings.TrimSpace(major)
	fullVersion = strings.TrimSpace(fullVersion)
	if fullVersion == "" {
		fullVersion = major + ".0.0.0"
	}

	majorNum, err := strconv.Atoi(major)
	if err != nil || majorNum < 0 {
		majorNum = 0
	}

	c1 := chromiumGREASEChars[majorNum%len(chromiumGREASEChars)]
	c2 := chromiumGREASEChars[(majorNum+1)%len(chromiumGREASEChars)]
	greaseBrand := "Not" + string(c1) + "A" + string(c2) + "Brand"
	greaseVer := chromiumGREASEVersions[majorNum%len(chromiumGREASEVersions)]

	order := chromiumGREASEOrders[majorNum%len(chromiumGREASEOrders)]

	var shortParts [3]string
	shortParts[order[0]] = `"` + greaseBrand + `";v="` + greaseVer + `"`
	shortParts[order[1]] = `"Chromium";v="` + major + `"`
	shortParts[order[2]] = `"` + brand + `";v="` + major + `"`

	var fullParts [3]string
	fullParts[order[0]] = `"` + greaseBrand + `";v="` + greaseVer + `.0.0.0"`
	fullParts[order[1]] = `"Chromium";v="` + fullVersion + `"`
	fullParts[order[2]] = `"` + brand + `";v="` + fullVersion + `"`

	return shortParts[0] + ", " + shortParts[1] + ", " + shortParts[2],
		fullParts[0] + ", " + fullParts[1] + ", " + fullParts[2]
}

// BuiltinUserAgents returns the User-Agent strings from the built-in curated
// pools for the given categories (or all categories when empty).
func BuiltinUserAgents(categories ...BrowserCategory) []string {
	profiles := BuiltinProfiles(categories...)
	uas := make([]string, len(profiles))
	for i, p := range profiles {
		uas[i] = p.UA
	}
	return uas
}
