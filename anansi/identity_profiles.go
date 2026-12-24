package anansi

func chromeDesktopProfile(osName, major, fullVersion string, weight int) BrowserProfile {
	var uaOS, platform, platformVer, arch, wow64 string
	switch osName {
	case "windows":
		uaOS = "Windows NT 10.0; Win64; x64"
		platform = `"Windows"`
		platformVer = `"15.0.0"`
		arch = `"x86"`
		wow64 = "?0"
	case "macos":
		uaOS = "Macintosh; Intel Mac OS X 10_15_7"
		platform = `"macOS"`
		platformVer = `"14.6.1"`
		arch = `"arm"`
		wow64 = "?0"
	default:
		osName = "linux"
		uaOS = "X11; Linux x86_64"
		platform = `"Linux"`
		platformVer = `"6.8.0"`
		arch = `"x86"`
		wow64 = "?0"
	}

	secChUA, fullList := ChromiumSecCHUA("Google Chrome", major, fullVersion)

	return BrowserProfile{
		Name:    "chrome_" + major + "_" + osName,
		Kind:    ProfileBrowser,
		Browser: BrowserChrome,
		OS:      osName,
		Version: fullVersion,
		UA:      "Mozilla/5.0 (" + uaOS + ") AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + major + ".0.0.0 Safari/537.36",
		TLSKey:  "chrome_" + major,
		Headers: map[string]string{
			"Sec-Ch-Ua":                 secChUA,
			"Sec-Ch-Ua-Mobile":          "?0",
			"Sec-Ch-Ua-Platform":        platform,
			"Upgrade-Insecure-Requests": "1",
			"Accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7",
			"Sec-Fetch-Site":            "none",
			"Sec-Fetch-Mode":            "navigate",
			"Sec-Fetch-User":            "?1",
			"Sec-Fetch-Dest":            "document",
			"Accept-Encoding":           "gzip, deflate, br, zstd",
			"Accept-Language":           "en-US,en;q=0.9",
		},
		HighEntropyHints: map[string]string{
			"Sec-Ch-Ua-Arch":              arch,
			"Sec-Ch-Ua-Bitness":           `"64"`,
			"Sec-Ch-Ua-Full-Version":      `"` + fullVersion + `"`,
			"Sec-Ch-Ua-Full-Version-List": fullList,
			"Sec-Ch-Ua-Model":             `""`,
			"Sec-Ch-Ua-Platform-Version":  platformVer,
			"Sec-Ch-Ua-WoW64":             wow64,
		},
		HeaderOrder: []string{
			"Sec-Ch-Ua",
			"Sec-Ch-Ua-Mobile",
			"Sec-Ch-Ua-Platform",
			"Upgrade-Insecure-Requests",
			"User-Agent",
			"Accept",
			"Sec-Fetch-Site",
			"Sec-Fetch-Mode",
			"Sec-Fetch-User",
			"Sec-Fetch-Dest",
			"Accept-Encoding",
			"Accept-Language",
		},
		Weight: weight,
	}
}

func chromeMobileAndroidProfile(name, model, androidVer, major, fullVersion string, weight int) BrowserProfile {
	secChUA, fullList := ChromiumSecCHUA("Google Chrome", major, fullVersion)
	return BrowserProfile{
		Name:    name,
		Kind:    ProfileMobile,
		Browser: BrowserChrome,
		OS:      "android",
		Version: fullVersion,
		UA:      "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + major + ".0.0.0 Mobile Safari/537.36",
		TLSKey:  "chrome_" + major + "_android",
		Headers: map[string]string{
			"Sec-Ch-Ua":                 secChUA,
			"Sec-Ch-Ua-Mobile":          "?1",
			"Sec-Ch-Ua-Platform":        `"Android"`,
			"Upgrade-Insecure-Requests": "1",
			"Accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7",
			"Sec-Fetch-Site":            "none",
			"Sec-Fetch-Mode":            "navigate",
			"Sec-Fetch-User":            "?1",
			"Sec-Fetch-Dest":            "document",
			"Accept-Encoding":           "gzip, deflate, br, zstd",
			"Accept-Language":           "en-US,en;q=0.9",
		},
		HighEntropyHints: map[string]string{
			"Sec-Ch-Ua-Arch":              `""`,
			"Sec-Ch-Ua-Bitness":           `""`,
			"Sec-Ch-Ua-Full-Version":      `"` + fullVersion + `"`,
			"Sec-Ch-Ua-Full-Version-List": fullList,
			"Sec-Ch-Ua-Model":             `"` + model + `"`,
			"Sec-Ch-Ua-Platform-Version":  `"` + androidVer + `"`,
			"Sec-Ch-Ua-WoW64":             "?0",
		},
		HeaderOrder: []string{
			"Sec-Ch-Ua",
			"Sec-Ch-Ua-Mobile",
			"Sec-Ch-Ua-Platform",
			"Upgrade-Insecure-Requests",
			"User-Agent",
			"Accept",
			"Sec-Fetch-Site",
			"Sec-Fetch-Mode",
			"Sec-Fetch-User",
			"Sec-Fetch-Dest",
			"Accept-Encoding",
			"Accept-Language",
		},
		Weight: weight,
	}
}

func chromeMobileIOSProfile(name, iosUA, major, fullVersion string, weight int) BrowserProfile {
	// Chrome on iOS (CriOS) runs on WebKit and does NOT send Sec-CH-UA headers.
	return BrowserProfile{
		Name:    name,
		Kind:    ProfileMobile,
		Browser: BrowserChrome,
		OS:      "ios",
		Version: fullVersion,
		UA:      "Mozilla/5.0 (iPhone; CPU iPhone OS " + iosUA + " like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) CriOS/" + fullVersion + " Mobile/15E148 Safari/604.1",
		TLSKey:  "safari_ios_18_2",
		Headers: map[string]string{
			"Accept":          "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
			"Sec-Fetch-Site":  "none",
			"Sec-Fetch-Mode":  "navigate",
			"Sec-Fetch-Dest":  "document",
			"Accept-Encoding": "gzip, deflate, br",
			"Accept-Language": "en-US,en;q=0.9",
		},
		HeaderOrder: []string{
			"Accept",
			"Sec-Fetch-Site",
			"Sec-Fetch-Mode",
			"User-Agent",
			"Sec-Fetch-Dest",
			"Accept-Language",
			"Accept-Encoding",
		},
		Weight: weight,
	}
}

func firefoxDesktopProfile(osName, major string, weight int) BrowserProfile {
	var uaOS string
	switch osName {
	case "windows":
		uaOS = "Windows NT 10.0; Win64; x64"
	case "macos":
		uaOS = "Macintosh; Intel Mac OS X 10.15"
	default:
		osName = "linux"
		uaOS = "X11; Linux x86_64"
	}

	// Firefox never sends Sec-CH-UA Client Hints.
	return BrowserProfile{
		Name:    "firefox_" + major + "_" + osName,
		Kind:    ProfileBrowser,
		Browser: BrowserFirefox,
		OS:      osName,
		Version: major + ".0",
		UA:      "Mozilla/5.0 (" + uaOS + "; rv:" + major + ".0) Gecko/20100101 Firefox/" + major + ".0",
		TLSKey:  "firefox_" + major,
		Headers: map[string]string{
			"Accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
			"Accept-Language":           "en-US,en;q=0.5",
			"Accept-Encoding":           "gzip, deflate, br, zstd",
			"Upgrade-Insecure-Requests": "1",
			"Sec-Fetch-Dest":            "document",
			"Sec-Fetch-Mode":            "navigate",
			"Sec-Fetch-Site":            "none",
			"Sec-Fetch-User":            "?1",
			"Priority":                  "u=0, i",
		},
		HeaderOrder: []string{
			"User-Agent",
			"Accept",
			"Accept-Language",
			"Accept-Encoding",
			"Upgrade-Insecure-Requests",
			"Sec-Fetch-Dest",
			"Sec-Fetch-Mode",
			"Sec-Fetch-Site",
			"Sec-Fetch-User",
			"Priority",
		},
		Weight: weight,
	}
}

func edgeDesktopProfile(osName, major, fullVersion string, weight int) BrowserProfile {
	var uaOS, platform, platformVer, arch string
	switch osName {
	case "macos":
		uaOS = "Macintosh; Intel Mac OS X 10_15_7"
		platform = `"macOS"`
		platformVer = `"14.6.1"`
		arch = `"arm"`
	default:
		osName = "windows"
		uaOS = "Windows NT 10.0; Win64; x64"
		platform = `"Windows"`
		platformVer = `"15.0.0"`
		arch = `"x86"`
	}

	secChUA, fullList := ChromiumSecCHUA("Microsoft Edge", major, fullVersion)

	return BrowserProfile{
		Name:    "edge_" + major + "_" + osName,
		Kind:    ProfileBrowser,
		Browser: BrowserEdge,
		OS:      osName,
		Version: fullVersion,
		UA:      "Mozilla/5.0 (" + uaOS + ") AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + major + ".0.0.0 Safari/537.36 Edg/" + major + ".0.0.0",
		TLSKey:  "edge_" + major,
		Headers: map[string]string{
			"Sec-Ch-Ua":                 secChUA,
			"Sec-Ch-Ua-Mobile":          "?0",
			"Sec-Ch-Ua-Platform":        platform,
			"Upgrade-Insecure-Requests": "1",
			"Accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7",
			"Sec-Fetch-Site":            "none",
			"Sec-Fetch-Mode":            "navigate",
			"Sec-Fetch-User":            "?1",
			"Sec-Fetch-Dest":            "document",
			"Accept-Encoding":           "gzip, deflate, br, zstd",
			"Accept-Language":           "en-US,en;q=0.9",
		},
		HighEntropyHints: map[string]string{
			"Sec-Ch-Ua-Arch":              arch,
			"Sec-Ch-Ua-Bitness":           `"64"`,
			"Sec-Ch-Ua-Full-Version":      `"` + fullVersion + `"`,
			"Sec-Ch-Ua-Full-Version-List": fullList,
			"Sec-Ch-Ua-Model":             `""`,
			"Sec-Ch-Ua-Platform-Version":  platformVer,
			"Sec-Ch-Ua-WoW64":             "?0",
		},
		HeaderOrder: []string{
			"Sec-Ch-Ua",
			"Sec-Ch-Ua-Mobile",
			"Sec-Ch-Ua-Platform",
			"Upgrade-Insecure-Requests",
			"User-Agent",
			"Accept",
			"Sec-Fetch-Site",
			"Sec-Fetch-Mode",
			"Sec-Fetch-User",
			"Sec-Fetch-Dest",
			"Accept-Encoding",
			"Accept-Language",
		},
		Weight: weight,
	}
}

func safariProfile(name string, kind ProfileKind, osName, version, ua, tlsKey string, weight int) BrowserProfile {
	// Safari does not send Sec-CH-UA Client Hints.
	return BrowserProfile{
		Name:    name,
		Kind:    kind,
		Browser: BrowserSafari,
		OS:      osName,
		Version: version,
		UA:      ua,
		TLSKey:  tlsKey,
		Headers: map[string]string{
			"Accept":          "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
			"Sec-Fetch-Site":  "none",
			"Sec-Fetch-Mode":  "navigate",
			"Sec-Fetch-Dest":  "document",
			"Accept-Language": "en-US,en;q=0.9",
			"Accept-Encoding": "gzip, deflate, br",
		},
		HeaderOrder: []string{
			"Accept",
			"Sec-Fetch-Site",
			"Sec-Fetch-Mode",
			"User-Agent",
			"Sec-Fetch-Dest",
			"Accept-Language",
			"Accept-Encoding",
		},
		Weight: weight,
	}
}

func crawlerProfile(name, version, ua, acceptLang string, weight int) BrowserProfile {
	// Search engine crawlers send sparse crawler-only headers: NO Sec-Fetch-* or Sec-CH-UA*.
	return BrowserProfile{
		Name:    name,
		Kind:    ProfileCrawler,
		Browser: BrowserCrawler,
		OS:      "",
		Version: version,
		UA:      ua,
		TLSKey:  "crawler_" + name,
		Headers: map[string]string{
			"Accept":          "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
			"Accept-Encoding": "gzip, deflate",
			"Accept-Language": acceptLang,
		},
		HeaderOrder: []string{
			"User-Agent",
			"Accept",
			"Accept-Encoding",
			"Accept-Language",
		},
		Weight: weight,
	}
}

var builtinProfilePools = map[BrowserCategory][]BrowserProfile{
	CategoryChrome: {
		chromeDesktopProfile("windows", "131", "131.0.6778.205", 15),
		chromeDesktopProfile("windows", "132", "132.0.6834.160", 25),
		chromeDesktopProfile("windows", "133", "133.0.6943.127", 35),
		chromeDesktopProfile("windows", "134", "134.0.6998.89", 25),

		chromeDesktopProfile("macos", "131", "131.0.6778.205", 15),
		chromeDesktopProfile("macos", "132", "132.0.6834.160", 25),
		chromeDesktopProfile("macos", "133", "133.0.6943.127", 35),
		chromeDesktopProfile("macos", "134", "134.0.6998.89", 25),

		chromeDesktopProfile("linux", "131", "131.0.6778.204", 15),
		chromeDesktopProfile("linux", "132", "132.0.6834.159", 25),
		chromeDesktopProfile("linux", "133", "133.0.6943.126", 35),
		chromeDesktopProfile("linux", "134", "134.0.6998.88", 25),
	},
	CategoryMobileChrome: {
		chromeMobileAndroidProfile("chrome_132_android_pixel", "Pixel 8", "14.0.0", "132", "132.0.6834.163", 30),
		chromeMobileAndroidProfile("chrome_133_android_pixel", "Pixel 9", "15.0.0", "133", "133.0.6943.137", 40),
		chromeMobileIOSProfile("chrome_132_ios", "17_7", "132", "132.0.6834.100", 15),
		chromeMobileIOSProfile("chrome_133_ios", "18_2", "133", "133.0.6943.84", 15),
	},
	CategoryFirefox: {
		firefoxDesktopProfile("windows", "134", 20),
		firefoxDesktopProfile("windows", "135", 30),
		firefoxDesktopProfile("macos", "134", 20),
		firefoxDesktopProfile("macos", "135", 30),
		firefoxDesktopProfile("linux", "134", 20),
		firefoxDesktopProfile("linux", "135", 30),
	},
	CategorySafari: {
		safariProfile("safari_17_6_macos", ProfileBrowser, "macos", "17.6",
			"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.6 Safari/605.1.15",
			"safari_17_6", 25),
		safariProfile("safari_18_2_macos", ProfileBrowser, "macos", "18.2",
			"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.2 Safari/605.1.15",
			"safari_18_2", 35),
		safariProfile("safari_17_6_ios", ProfileMobile, "ios", "17.6",
			"Mozilla/5.0 (iPhone; CPU iPhone OS 17_6_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.6 Mobile/15E148 Safari/604.1",
			"safari_ios_17_6", 15),
		safariProfile("safari_18_2_ios", ProfileMobile, "ios", "18.2",
			"Mozilla/5.0 (iPhone; CPU iPhone OS 18_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.2 Mobile/15E148 Safari/604.1",
			"safari_ios_18_2", 25),
	},
	CategoryEdge: {
		edgeDesktopProfile("windows", "132", "132.0.2957.140", 25),
		edgeDesktopProfile("windows", "133", "133.0.3065.82", 35),
		edgeDesktopProfile("macos", "132", "132.0.2957.140", 15),
		edgeDesktopProfile("macos", "133", "133.0.3065.82", 25),
	},
	CategoryCrawler: {
		crawlerProfile("googlebot", "2.1", "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)", "en-US,en;q=0.5", 35),
		crawlerProfile("googlebot_mobile", "2.1", "Mozilla/5.0 (Linux; Android 6.0.1; Nexus 5X Build/MMB29P) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.6943.127 Mobile Safari/537.36 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)", "en-US,en;q=0.5", 20),
		crawlerProfile("baiduspider", "2.0", "Mozilla/5.0 (compatible; Baiduspider/2.0; +http://www.baidu.com/search/spider.html)", "zh-CN,zh;q=0.9", 25),
		crawlerProfile("bingbot", "2.0", "Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm) Chrome/133.0.6943.127 Safari/537.36", "en-US,en;q=0.5", 20),
	},
}

var allBuiltinCategories = []BrowserCategory{
	CategoryChrome,
	CategoryMobileChrome,
	CategoryFirefox,
	CategorySafari,
	CategoryEdge,
	CategoryCrawler,
}
