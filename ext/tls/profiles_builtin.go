package tls

import (
	"net/http"
	"slices"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
)

const (
	acceptHTMLChrome = "text/html,application/xhtml+xml,application/xml;q=0.9," +
		"image/avif,image/webp,image/apng,*/*;q=0.8," +
		"application/signed-exchange;v=b3;q=0.7"
	acceptHTMLFirefox = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"
	acceptHTMLSafari  = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"

	acceptLangDefault      = "en-US,en;q=0.9"
	acceptEncodingModern   = "gzip, deflate, br, zstd"
	acceptEncodingSafari   = "gzip, deflate, br"
	acceptEncodingStandard = "gzip, deflate"
)

var (
	chromeHeaderOrder = []string{
		"sec-ch-ua",
		"sec-ch-ua-mobile",
		"sec-ch-ua-platform",
		"sec-ch-ua-arch",
		"sec-ch-ua-bitness",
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

	androidOkHttpHeaderOrder = []string{
		"user-agent",
		"accept",
		"accept-encoding",
		"accept-language",
		"cookie",
	}
)

func makeChromeProfileWithKey(name, tlsKey, version string) Profile {
	ua := "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + version + ".0.0.0 Safari/537.36"
	secCHUA, _ := anansi.ChromiumSecCHUA("Google Chrome", version, version+".0.0.0")
	p := Profile{
		Name:         name,
		Browser:      "chrome",
		Mobile:       false,
		TLSClientKey: tlsKey,
		UserAgent:    ua,
		HeaderOrder:  slices.Clone(chromeHeaderOrder),
		DefaultHeaders: http.Header{
			"Accept":                    {acceptHTMLChrome},
			"Accept-Encoding":           {acceptEncodingModern},
			"Accept-Language":           {acceptLangDefault},
			"Sec-Ch-Ua":                 {secCHUA},
			"Sec-Ch-Ua-Mobile":          {"?0"},
			"Sec-Ch-Ua-Platform":        {`"macOS"`},
			"Sec-Fetch-Dest":            {"document"},
			"Sec-Fetch-Mode":            {"navigate"},
			"Sec-Fetch-Site":            {"none"},
			"Sec-Fetch-User":            {"?1"},
			"Upgrade-Insecure-Requests": {"1"},
		},
	}
	p.compileTemplate()
	return p
}

func makeChromeProfile(version string) Profile {
	key := "chrome_" + version
	return makeChromeProfileWithKey(key, key, version)
}

func makeFirefoxProfile(version string) Profile {
	key := "firefox_" + version
	ua := "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:" + version + ".0) Gecko/20100101 Firefox/" + version + ".0"
	p := Profile{
		Name:         key,
		Browser:      "firefox",
		Mobile:       false,
		TLSClientKey: key,
		UserAgent:    ua,
		HeaderOrder:  slices.Clone(firefoxHeaderOrder),
		DefaultHeaders: http.Header{
			"Accept":                    {acceptHTMLFirefox},
			"Accept-Encoding":           {acceptEncodingModern},
			"Accept-Language":           {acceptLangDefault},
			"Sec-Fetch-Dest":            {"document"},
			"Sec-Fetch-Mode":            {"navigate"},
			"Sec-Fetch-Site":            {"none"},
			"Sec-Fetch-User":            {"?1"},
			"Upgrade-Insecure-Requests": {"1"},
		},
	}
	p.compileTemplate()
	return p
}

func makeSafariDesktopProfile(key, safariVersion, osToken string) Profile {
	ua := "Mozilla/5.0 (Macintosh; Intel Mac OS X " + osToken + ") AppleWebKit/605.1.15 (KHTML, like Gecko) Version/" + safariVersion + " Safari/605.1.15"
	p := Profile{
		Name:         key,
		Browser:      "safari",
		Mobile:       false,
		TLSClientKey: key,
		UserAgent:    ua,
		HeaderOrder:  slices.Clone(safariHeaderOrder),
		DefaultHeaders: http.Header{
			"Accept":          {acceptHTMLSafari},
			"Accept-Encoding": {acceptEncodingSafari},
			"Accept-Language": {acceptLangDefault},
			"Sec-Fetch-Dest":  {"document"},
			"Sec-Fetch-Mode":  {"navigate"},
			"Sec-Fetch-Site":  {"none"},
		},
	}
	p.compileTemplate()
	return p
}

func makeSafariIOSProfile(key, iosToken, safariVersion string) Profile {
	ua := "Mozilla/5.0 (iPhone; CPU iPhone OS " + iosToken + " like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/" + safariVersion + " Mobile/15E148 Safari/604.1"
	p := Profile{
		Name:         key,
		Browser:      "safari",
		Mobile:       true,
		TLSClientKey: key,
		UserAgent:    ua,
		HeaderOrder:  slices.Clone(safariHeaderOrder),
		DefaultHeaders: http.Header{
			"Accept":          {acceptHTMLSafari},
			"Accept-Encoding": {acceptEncodingSafari},
			"Accept-Language": {acceptLangDefault},
			"Sec-Fetch-Dest":  {"document"},
			"Sec-Fetch-Mode":  {"navigate"},
			"Sec-Fetch-Site":  {"none"},
		},
	}
	p.compileTemplate()
	return p
}

func makeAndroidOkHttpProfile(key, androidVersion string) Profile {
	ua := "Dalvik/2.1.0 (Linux; U; Android " + androidVersion + "; Pixel 7 Build/TQ3A.230901.001) okhttp/4.12.0"
	p := Profile{
		Name:         key,
		Browser:      "android",
		Mobile:       true,
		TLSClientKey: key,
		UserAgent:    ua,
		HeaderOrder:  slices.Clone(androidOkHttpHeaderOrder),
		DefaultHeaders: http.Header{
			"Accept":          {"*/*"},
			"Accept-Encoding": {acceptEncodingStandard},
			"Accept-Language": {acceptLangDefault},
		},
	}
	p.compileTemplate()
	return p
}

// Built-in verified browser profiles. Every TLSClientKey is verified against
// github.com/bogdanfinn/tls-client/profiles.MappedTLSClients in profiles_test.go.
var (
	// Desktop Chrome profiles (highest verified keys in tls-client v1.18.1).
	ProfileChrome154 = makeChromeProfile("154")
	ProfileChrome152 = makeChromeProfile("152")
	ProfileChrome150 = makeChromeProfile("150")
	ProfileChrome146 = makeChromeProfile("146")
	ProfileChrome144 = makeChromeProfile("144")
	ProfileChrome133 = makeChromeProfile("133")
	ProfileChrome131 = makeChromeProfile("131")
	ProfileChrome124 = makeChromeProfile("124")

	// Desktop Firefox profiles (no Chromium Sec-CH-UA headers).
	ProfileFirefox148 = makeFirefoxProfile("148")
	ProfileFirefox147 = makeFirefoxProfile("147")
	ProfileFirefox135 = makeFirefoxProfile("135")
	ProfileFirefox133 = makeFirefoxProfile("133")

	// Desktop Safari profiles (no Chromium Sec-CH-UA headers).
	ProfileSafari27_2 = makeSafariDesktopProfile("safari_27_2", "27.2", "10_15_7")
	ProfileSafari16_0 = makeSafariDesktopProfile("safari_16_0", "16.0", "10_15_7")

	// Mobile profiles (iOS Safari & Android OkHttp4).
	// iOS 26 Safari freezes the OS token at 18_6 while emitting Version/26.0.
	ProfileSafariIOS26_0    = makeSafariIOSProfile("safari_ios_26_0", "18_6", "26.0")
	ProfileSafariIOS18_5    = makeSafariIOSProfile("safari_ios_18_5", "18_5", "18.5")
	ProfileSafariIOS18_0    = makeSafariIOSProfile("safari_ios_18_0", "18_0", "18.0")
	ProfileOkHttp4Android13 = makeAndroidOkHttpProfile("okhttp4_android_13", "13")
)

var builtinProfileList = []Profile{
	ProfileChrome154,
	ProfileChrome152,
	ProfileChrome150,
	ProfileChrome146,
	ProfileChrome144,
	ProfileChrome133,
	ProfileChrome131,
	ProfileChrome124,
	ProfileFirefox148,
	ProfileFirefox147,
	ProfileFirefox135,
	ProfileFirefox133,
	ProfileSafari27_2,
	ProfileSafari16_0,
	ProfileSafariIOS26_0,
	ProfileSafariIOS18_5,
	ProfileSafariIOS18_0,
	ProfileOkHttp4Android13,
}

var builtinProfileMap = func() map[string]Profile {
	m := make(map[string]Profile, len(builtinProfileList)+24)
	for _, p := range builtinProfileList {
		m[strings.ToLower(p.Name)] = p
		m[strings.ToLower(p.TLSClientKey)] = p
	}
	// Friendly family aliases pointing to the latest verified profile in each family.
	m["chrome"] = ProfileChrome150
	m["firefox"] = ProfileFirefox148
	m["safari"] = ProfileSafari27_2
	m["edge"] = ProfileChrome150
	m["ios"] = ProfileSafariIOS26_0
	m["android"] = ProfileOkHttp4Android13
	m["crawler"] = ProfileChrome133

	// Chrome PSK variants with coherent UA, Sec-CH-UA, and HeaderOrder so
	// case-insensitive LookupProfile("chrome_150_psk" / "chrome_150_PSK") works
	// without falling back to headerless tls-client stubs.
	for _, ver := range []string{"131", "133", "144", "146", "150", "152", "154"} {
		pskKey := "chrome_" + ver + "_PSK"
		m[strings.ToLower(pskKey)] = makeChromeProfileWithKey(pskKey, pskKey, ver)
	}

	// Root anansi.BrowserProfile.TLSKey bridge aliases ensuring 100% of built-in
	// root profiles (Desktop Chrome, Mobile Chrome, Firefox, Safari, Edge, Crawler)
	// resolve cleanly to verified bogdanfinn/tls-client profiles.
	m["chrome_132"] = ProfileChrome133
	m["chrome_134"] = ProfileChrome133
	m["chrome_132_android"] = ProfileChrome133
	m["chrome_133_android"] = ProfileChrome133
	m["chrome_144_android"] = ProfileChrome144
	m["chrome_146_android"] = ProfileChrome146
	m["chrome_150_android"] = ProfileChrome150
	m["firefox_134"] = ProfileFirefox135
	m["safari_17_6"] = ProfileSafari27_2
	m["safari_18_2"] = ProfileSafari27_2
	m["safari_ios_17_6"] = ProfileSafariIOS18_0
	m["safari_ios_18_2"] = ProfileSafariIOS18_5
	m["edge_132"] = ProfileChrome133
	m["edge_133"] = ProfileChrome133
	m["crawler_googlebot"] = ProfileChrome133
	m["crawler_googlebot_mobile"] = ProfileChrome133
	m["crawler_baiduspider"] = ProfileChrome133
	m["crawler_bingbot"] = ProfileChrome133
	return m
}()
