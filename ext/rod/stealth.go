package rod

import "strings"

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
