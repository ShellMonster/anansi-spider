package rod

import (
	"strconv"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-rod/rod/lib/proto"
)

// isChromiumProfile reports whether profile represents a Blink/Chromium-family
// browser (Chrome or Edge, excluding iOS CriOS which runs on WebKit) whose UA
// and Client Hints are coherent with Chromium's TLS/Blink stack.
func isChromiumProfile(profile *anansi.BrowserProfile) bool {
	if profile == nil {
		return false
	}
	if profile.Browser != anansi.BrowserChrome && profile.Browser != anansi.BrowserEdge {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(profile.OS), "ios") {
		return false
	}
	if strings.Contains(profile.UA, "CriOS/") {
		return false
	}
	return true
}

func navigatorPlatformForOS(osName string) string {
	switch strings.ToLower(strings.TrimSpace(osName)) {
	case "windows":
		return "Win32"
	case "macos":
		return "MacIntel"
	case "linux":
		return "Linux x86_64"
	case "android":
		return "Linux armv8l"
	default:
		return ""
	}
}

func clientHintPlatformForOS(osName string) string {
	switch strings.ToLower(strings.TrimSpace(osName)) {
	case "windows":
		return "Windows"
	case "macos":
		return "macOS"
	case "linux":
		return "Linux"
	case "android":
		return "Android"
	default:
		return ""
	}
}

func defaultPlatformVersionForOS(osName string) string {
	switch strings.ToLower(strings.TrimSpace(osName)) {
	case "windows":
		return "15.0.0"
	case "macos":
		return "14.6.1"
	case "linux":
		return "6.8.0"
	case "android":
		return "14.0.0"
	default:
		return ""
	}
}

func defaultArchForOS(osName string) string {
	switch strings.ToLower(strings.TrimSpace(osName)) {
	case "windows", "linux":
		return "x86"
	case "macos":
		return "arm"
	default:
		return ""
	}
}

func inferOSFromUA(ua string) string {
	lower := strings.ToLower(ua)
	switch {
	case strings.Contains(lower, "android"):
		return "android"
	case strings.Contains(lower, "windows"):
		return "windows"
	case strings.Contains(lower, "macintosh") || strings.Contains(lower, "mac os x"):
		return "macos"
	case strings.Contains(lower, "linux") || strings.Contains(lower, "x11"):
		return "linux"
	default:
		return ""
	}
}

func extractTokenVersion(ua, prefix string) string {
	idx := strings.Index(ua, prefix)
	if idx < 0 {
		return ""
	}
	rest := ua[idx+len(prefix):]
	end := 0
	for end < len(rest) {
		c := rest[end]
		if (c >= '0' && c <= '9') || c == '.' {
			end++
			continue
		}
		break
	}
	return rest[:end]
}

func extractChromiumBrandAndVersion(ua string, profile *anansi.BrowserProfile) (brand, major, fullVersion string, ok bool) {
	isEdge := (profile != nil && profile.Browser == anansi.BrowserEdge) || strings.Contains(ua, "Edg/")
	isChrome := (profile != nil && profile.Browser == anansi.BrowserChrome) || strings.Contains(ua, "Chrome/")
	if !isEdge && !isChrome {
		return "", "", "", false
	}
	if isEdge {
		brand = "Microsoft Edge"
	} else {
		brand = "Google Chrome"
	}

	if profile != nil && strings.TrimSpace(profile.Version) != "" {
		fullVersion = strings.TrimSpace(profile.Version)
	} else if isEdge {
		fullVersion = extractTokenVersion(ua, "Edg/")
		if fullVersion == "" {
			fullVersion = extractTokenVersion(ua, "Chrome/")
		}
	} else {
		fullVersion = extractTokenVersion(ua, "Chrome/")
	}
	if fullVersion == "" {
		return "", "", "", false
	}

	major = fullVersion
	if dot := strings.IndexByte(fullVersion, '.'); dot >= 0 {
		major = fullVersion[:dot]
	} else {
		fullVersion = major + ".0.0.0"
	}
	if major == "" {
		return "", "", "", false
	}
	if _, err := strconv.Atoi(major); err != nil {
		return "", "", "", false
	}
	return brand, major, fullVersion, true
}

func unquoteSFString(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		if uq, err := strconv.Unquote(s); err == nil {
			return uq
		}
		return s[1 : len(s)-1]
	}
	return s
}

// parseSecCHUABrands parses a Sec-CH-UA or Sec-CH-UA-Full-Version-List
// structured-field brand list (e.g. `"Not(A:Brand";v="99", "Google Chrome";v="146"`)
// into CDP EmulationUserAgentBrandVersion entries.
func parseSecCHUABrands(header string) []*proto.EmulationUserAgentBrandVersion {
	s := strings.TrimSpace(header)
	if s == "" {
		return nil
	}
	var out []*proto.EmulationUserAgentBrandVersion
	i := 0
	for i < len(s) {
		for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == ',') {
			i++
		}
		if i >= len(s) {
			break
		}
		brand, next, ok := readSFTokenOrString(s, i)
		if !ok {
			break
		}
		i = next

		version := ""
		// Scan parameters (`;v="..."`) until the next unquoted comma or end.
		for i < len(s) && s[i] != ',' {
			for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == ';') {
				i++
			}
			if i >= len(s) || s[i] == ',' {
				break
			}
			keyStart := i
			for i < len(s) && s[i] != '=' && s[i] != ';' && s[i] != ',' {
				i++
			}
			key := strings.ToLower(strings.TrimSpace(s[keyStart:i]))
			if i < len(s) && s[i] == '=' {
				i++
				val, afterVal, valOK := readSFTokenOrString(s, i)
				if valOK {
					i = afterVal
					if key == "v" {
						version = val
					}
				}
			}
		}
		if brand != "" {
			out = append(out, &proto.EmulationUserAgentBrandVersion{
				Brand:   brand,
				Version: version,
			})
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func readSFTokenOrString(s string, start int) (string, int, bool) {
	i := start
	for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	if i >= len(s) {
		return "", i, false
	}
	if s[i] == '"' {
		i++
		var b strings.Builder
		for i < len(s) {
			if s[i] == '\\' && i+1 < len(s) {
				b.WriteByte(s[i+1])
				i += 2
				continue
			}
			if s[i] == '"' {
				return b.String(), i + 1, true
			}
			b.WriteByte(s[i])
			i++
		}
		return b.String(), i, true
	}
	tokenStart := i
	for i < len(s) && s[i] != ';' && s[i] != ',' {
		i++
	}
	return strings.TrimSpace(s[tokenStart:i]), i, true
}

// buildUserAgentOverride constructs a coherent Emulation.setUserAgentOverride
// payload (UserAgent, AcceptLanguage, navigator.platform, and UserAgentMetadata
// derived from profile + SSOT anansi.ChromiumSecCHUA) so HTTP Sec-CH-UA*,
// User-Agent, navigator.platform, and navigator.userAgentData agree.
func buildUserAgentOverride(
	userAgent, acceptLang, locale string,
	profile *anansi.BrowserProfile,
) *proto.EmulationSetUserAgentOverride {
	ua := strings.TrimSpace(userAgent)
	if ua == "" {
		return nil
	}
	lang := strings.TrimSpace(acceptLang)
	if lang == "" && strings.TrimSpace(locale) != "" {
		lang = strings.Join(localeLanguages(locale), ",")
	}

	// Only attach profile metadata when profile is a Chromium-family profile
	// whose UA was not replaced by a different explicit User-Agent override.
	var matchedProfile *anansi.BrowserProfile
	if isChromiumProfile(profile) {
		profUA := strings.TrimSpace(profile.UA)
		if profUA == "" || profUA == ua {
			matchedProfile = profile
		}
	}

	osName := ""
	if matchedProfile != nil && strings.TrimSpace(matchedProfile.OS) != "" {
		osName = strings.ToLower(strings.TrimSpace(matchedProfile.OS))
	} else {
		osName = inferOSFromUA(ua)
	}

	override := &proto.EmulationSetUserAgentOverride{
		UserAgent:      ua,
		AcceptLanguage: lang,
		Platform:       navigatorPlatformForOS(osName),
	}

	brand, major, fullVersion, isChromium := extractChromiumBrandAndVersion(ua, matchedProfile)
	if !isChromium {
		return override
	}

	var brands, fullList []*proto.EmulationUserAgentBrandVersion
	if matchedProfile != nil {
		if raw, ok := matchedProfile.LookupHeader("Sec-Ch-Ua"); ok {
			brands = parseSecCHUABrands(raw)
		}
		if raw, ok := matchedProfile.LookupHeader("Sec-Ch-Ua-Full-Version-List"); ok {
			fullList = parseSecCHUABrands(raw)
		}
	}
	if len(brands) == 0 || len(fullList) == 0 {
		secCHUA, secFullList := anansi.ChromiumSecCHUA(brand, major, fullVersion)
		if len(brands) == 0 {
			brands = parseSecCHUABrands(secCHUA)
		}
		if len(fullList) == 0 {
			fullList = parseSecCHUABrands(secFullList)
		}
	}

	lookupUnquoted := func(name, fallback string) string {
		if matchedProfile != nil {
			if raw, ok := matchedProfile.LookupHeader(name); ok {
				return unquoteSFString(raw)
			}
		}
		return fallback
	}

	mobile := osName == "android"
	if matchedProfile != nil {
		if raw, ok := matchedProfile.LookupHeader("Sec-Ch-Ua-Mobile"); ok {
			mobile = strings.TrimSpace(raw) == "?1"
		} else if matchedProfile.Kind == anansi.ProfileMobile {
			mobile = true
		}
	}
	defaultBitness := "64"
	if mobile {
		defaultBitness = ""
	}
	wow64 := false
	if matchedProfile != nil {
		if raw, ok := matchedProfile.LookupHeader("Sec-Ch-Ua-WoW64"); ok {
			wow64 = strings.TrimSpace(raw) == "?1"
		}
	}

	override.UserAgentMetadata = &proto.EmulationUserAgentMetadata{
		Brands:          brands,
		FullVersionList: fullList,
		FullVersion:     lookupUnquoted("Sec-Ch-Ua-Full-Version", fullVersion),
		Platform:        lookupUnquoted("Sec-Ch-Ua-Platform", clientHintPlatformForOS(osName)),
		PlatformVersion: lookupUnquoted("Sec-Ch-Ua-Platform-Version", defaultPlatformVersionForOS(osName)),
		Architecture:    lookupUnquoted("Sec-Ch-Ua-Arch", defaultArchForOS(osName)),
		Model:           lookupUnquoted("Sec-Ch-Ua-Model", ""),
		Mobile:          mobile,
		Bitness:         lookupUnquoted("Sec-Ch-Ua-Bitness", defaultBitness),
		Wow64:           wow64,
	}
	return override
}
