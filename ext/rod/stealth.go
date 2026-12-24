package rod

import (
	"encoding/json"
	"fmt"
	"strings"
)

// defaultStealthScript is evaluated via Page.addScriptToEvaluateOnNewDocument
// when WithStealth(true) is enabled without an explicit locale override. It
// masks common headless Chromium automation signals without breaking page
// execution.
const defaultStealthScript = stealthScriptPrefix + defaultLanguagesSnippet + stealthScriptSuffix

const stealthScriptPrefix = `(() => {
	try {
		Object.defineProperty(Navigator.prototype, 'webdriver', {
			get: () => undefined,
			configurable: true,
		});
	} catch (_) {}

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

const stealthScriptSuffix = `
	try {
		if (!navigator.plugins || navigator.plugins.length === 0) {
			const fakePlugins = [
				{ name: 'PDF Viewer', filename: 'internal-pdf-viewer', description: 'Portable Document Format' },
				{ name: 'Chrome PDF Viewer', filename: 'internal-pdf-viewer', description: 'Portable Document Format' },
				{ name: 'Chromium PDF Viewer', filename: 'internal-pdf-viewer', description: 'Portable Document Format' },
				{ name: 'Microsoft Edge PDF Viewer', filename: 'internal-pdf-viewer', description: 'Portable Document Format' },
				{ name: 'WebKit built-in PDF', filename: 'internal-pdf-viewer', description: 'Portable Document Format' },
			];
			Object.defineProperty(Navigator.prototype, 'plugins', {
				get: () => fakePlugins,
				configurable: true,
			});
		}
	} catch (_) {}

	try {
		if (window.navigator && navigator.permissions && navigator.permissions.query) {
			const origQuery = navigator.permissions.query.bind(navigator.permissions);
			navigator.permissions.query = (parameters) => (
				parameters && parameters.name === 'notifications'
					? Promise.resolve({ state: Notification.permission })
					: origQuery(parameters)
			);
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
