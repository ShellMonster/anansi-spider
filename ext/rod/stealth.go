package rod

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Canonical stealth in ext/rod relies on Chromium's C++ flag
// --disable-blink-features=AutomationControlled (which makes
// navigator.webdriver natively return false with [native code] in both main
// thread and Web Workers), realistic headless window/screen geometry, coherent
// Emulation.setUserAgentOverride metadata, and Page.createIsolatedWorld for
// internal DOM queries.
//
// Counter-productive JavaScript prototype over-patching — overriding
// Navigator.prototype.webdriver to undefined, injecting a plain JS Array as
// navigator.plugins (breaking instanceof PluginArray), and wrapping
// navigator.permissions.query with an arrow function (leaking non-native
// toString()) — is intentionally omitted.
const defaultStealthScript = stealthScriptPrefix + defaultLanguagesSnippet + stealthScriptSuffix

const stealthScriptPrefix = `(() => {
	try {
		if (!window.chrome) {
			Object.defineProperty(window, 'chrome', {
				value: { runtime: {} },
				writable: true,
				configurable: true,
			});
		} else if (!window.chrome.runtime) {
			window.chrome.runtime = {};
		}
	} catch (_) {}
`

const defaultLanguagesSnippet = `
	try {
		if (!navigator.languages || navigator.languages.length === 0) {
			Object.defineProperty(Navigator.prototype, 'languages', {
				get: () => ['en-US', 'en'],
				configurable: true,
			});
		}
	} catch (_) {}
`

const stealthScriptSuffix = `})();`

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

func buildStealthScript(locale string) string {
	langs := localeLanguages(locale)
	if len(langs) == 0 {
		return defaultStealthScript
	}
	primaryJSON, err1 := json.Marshal(langs[0])
	langsJSON, err2 := json.Marshal(langs)
	if err1 != nil || err2 != nil {
		return defaultStealthScript
	}
	langSnippet := fmt.Sprintf(`
	try {
		Object.defineProperty(Navigator.prototype, 'language', {
			get: () => %s,
			configurable: true,
		});
		Object.defineProperty(Navigator.prototype, 'languages', {
			get: () => %s,
			configurable: true,
		});
	} catch (_) {}
`, string(primaryJSON), string(langsJSON))
	return stealthScriptPrefix + langSnippet + stealthScriptSuffix
}
