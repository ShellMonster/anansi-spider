package rod

import (
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// Canonical stealth in ext/rod relies on Chromium's C++ flag
// --disable-blink-features=AutomationControlled (which makes
// navigator.webdriver natively return false with [native code] in both main
// thread and Web Workers), realistic headless window/screen geometry, coherent
// Emulation.setUserAgentOverride metadata & AcceptLanguage (applied natively
// in C++ across Window and WorkerNavigator), and Page.createIsolatedWorld for
// internal DOM queries.
//
// Counter-productive JavaScript prototype over-patching — overriding
// Navigator.prototype.webdriver, Navigator.prototype.language(s),
// navigator.plugins, navigator.permissions.query, or injecting a hollow
// window.chrome.runtime = {} — is intentionally omitted to avoid
// Function.prototype.toString / descriptor / Worker-consistency leaks.
const defaultStealthScript = `(() => {
	try {
		if (!window.chrome) {
			Object.defineProperty(window, 'chrome', {
				value: {},
				enumerable: true,
				configurable: true,
				writable: true,
			});
		}
	} catch (_) {}
})();`

func normalizeBCP47Locale(locale string) string {
	trimmed := strings.TrimSpace(locale)
	if trimmed == "" {
		return ""
	}
	return strings.ReplaceAll(trimmed, "_", "-")
}

func toICULocale(locale string) string {
	trimmed := strings.TrimSpace(locale)
	if trimmed == "" {
		return ""
	}
	return strings.ReplaceAll(trimmed, "-", "_")
}

func localeLanguages(locale string) []string {
	bcp47 := normalizeBCP47Locale(locale)
	if bcp47 == "" {
		return nil
	}
	if idx := strings.IndexByte(bcp47, '-'); idx > 0 {
		primary := bcp47[:idx]
		if !strings.EqualFold(primary, bcp47) {
			return []string{bcp47, primary}
		}
	}
	return []string{bcp47}
}

func buildStealthScript(_ string) string {
	return defaultStealthScript
}

// sanitizeHeadlessUserAgent strips the "HeadlessChrome/" and "HeadlessEdg/"
// tokens emitted by headless Chromium / Chrome for Testing / Edge builds so
// User-Agent and derived Client Hints report standard "Chrome/" and "Edg/".
func sanitizeHeadlessUserAgent(ua string) string {
	s := strings.TrimSpace(ua)
	s = strings.ReplaceAll(s, "HeadlessChrome/", "Chrome/")
	s = strings.ReplaceAll(s, "HeadlessEdg/", "Edg/")
	return s
}

// cdpAcceptLanguage formats an Accept-Language value for Chromium's
// Emulation.setUserAgentOverride.AcceptLanguage parameter, which expects bare
// comma-separated BCP-47 language tags WITHOUT ";q=" weights (Chromium appends
// ";q=" weights itself on the wire and splits the string verbatim into
// navigator.languages).
func cdpAcceptLanguage(acceptLang, locale string) string {
	if tags := anansi.ParseAcceptLanguageTags(acceptLang); len(tags) > 0 {
		return strings.Join(tags, ",")
	}
	if langs := localeLanguages(locale); len(langs) > 0 {
		return strings.Join(langs, ",")
	}
	return ""
}

// defaultStealthLocale is the baseline BCP-47 locale used when Stealth is
// enabled without an explicit Locale or Accept-Language override so
// Emulation.setLocaleOverride (Intl across Window and Workers) and
// Emulation.setUserAgentOverride.AcceptLanguage (navigator.languages) stay
// synchronized with the --lang/--accept-lang Chromium launch flags instead
// of inheriting a non-English host OS locale.
const defaultStealthLocale = "en-US"

// resolveEffectiveLocale returns the BCP-47 locale to install via
// Emulation.setLocaleOverride: explicit locale first, falling back to the first
// valid BCP-47 tag parsed from Accept-Language so Dedicated Workers,
// Intl.DateTimeFormat, and navigator.languages stay synchronized.
func resolveEffectiveLocale(locale, acceptLang string) string {
	return resolveEffectiveLocaleForMode(locale, acceptLang, false)
}

// resolveEffectiveLocaleForMode extends resolveEffectiveLocale by defaulting
// to defaultStealthLocale ("en-US") when stealth is enabled and neither an
// explicit locale nor a valid Accept-Language tag was supplied.
func resolveEffectiveLocaleForMode(locale, acceptLang string, stealth bool) string {
	if loc := normalizeBCP47Locale(locale); loc != "" {
		return loc
	}
	if tags := anansi.ParseAcceptLanguageTags(acceptLang); len(tags) > 0 {
		return normalizeBCP47Locale(tags[0])
	}
	if stealth {
		return defaultStealthLocale
	}
	return ""
}
