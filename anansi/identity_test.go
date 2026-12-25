package anansi_test

import (
	"context"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestBuiltinProfilesCoherence(t *testing.T) {
	t.Parallel()

	highEntropyNames := []string{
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

	categories := []anansi.BrowserCategory{
		anansi.CategoryChrome,
		anansi.CategoryMobileChrome,
		anansi.CategoryFirefox,
		anansi.CategorySafari,
		anansi.CategoryEdge,
		anansi.CategoryCrawler,
	}

	for _, cat := range categories {
		profiles := anansi.BuiltinProfiles(cat)
		if len(profiles) == 0 {
			t.Fatalf("category %q returned 0 built-in profiles", cat)
		}
		for _, p := range profiles {
			if p.Name == "" || p.UA == "" || p.TLSKey == "" {
				t.Errorf("profile %+v missing required Name/UA/TLSKey", p)
			}
			// Low-entropy Headers MUST NEVER contain high-entropy Client Hints.
			for k := range p.Headers {
				for _, he := range highEntropyNames {
					if strings.EqualFold(k, he) {
						t.Errorf("profile %q leaks high-entropy hint %q in default Headers", p.Name, k)
					}
				}
			}

			switch cat {
			case anansi.CategoryFirefox, anansi.CategorySafari:
				for k := range p.Headers {
					if strings.HasPrefix(strings.ToLower(k), "sec-ch-ua") {
						t.Errorf("%s profile %q must not send Sec-CH-UA header %q", cat, p.Name, k)
					}
				}
				if len(p.HighEntropyHints) != 0 {
					t.Errorf("%s profile %q must not have HighEntropyHints", cat, p.Name)
				}
			case anansi.CategoryCrawler:
				if p.Kind != anansi.ProfileCrawler || p.Browser != anansi.BrowserCrawler {
					t.Errorf("crawler profile %q has wrong kind/browser: %v/%v", p.Name, p.Kind, p.Browser)
				}
				for k := range p.Headers {
					lk := strings.ToLower(k)
					if strings.HasPrefix(lk, "sec-fetch-") || strings.HasPrefix(lk, "sec-ch-") || lk == "upgrade-insecure-requests" {
						t.Errorf("crawler profile %q must not send browser header %q", p.Name, k)
					}
				}
				if len(p.HighEntropyHints) != 0 {
					t.Errorf("crawler profile %q must not have HighEntropyHints", p.Name)
				}
			case anansi.CategoryChrome, anansi.CategoryEdge:
				if p.Headers["Sec-Ch-Ua"] == "" || p.Headers["Sec-Ch-Ua-Platform"] == "" {
					t.Errorf("chromium desktop profile %q missing low-entropy Sec-Ch-Ua headers", p.Name)
				}
				if len(p.HighEntropyHints) == 0 {
					t.Errorf("chromium desktop profile %q missing HighEntropyHints", p.Name)
				}
			case anansi.CategoryMobileChrome:
				if p.Kind != anansi.ProfileMobile {
					t.Errorf("mobile chrome profile %q must have ProfileMobile kind", p.Name)
				}
				if p.OS == "ios" {
					for k := range p.Headers {
						if strings.HasPrefix(strings.ToLower(k), "sec-ch-ua") {
							t.Errorf("iOS CriOS profile %q must not send Sec-CH-UA header %q", p.Name, k)
						}
					}
				} else if p.Headers["Sec-Ch-Ua-Mobile"] != "?1" {
					t.Errorf("android chrome profile %q must set Sec-Ch-Ua-Mobile=?1", p.Name)
				}
			}
		}
	}

	if uas := anansi.BuiltinUserAgents(anansi.CategoryCrawler); len(uas) < 3 {
		t.Fatalf("expected at least 3 crawler user agents, got %d", len(uas))
	}
}

func TestProfilePickerDefaultOSAlignmentAndOverride(t *testing.T) {
	t.Parallel()

	expectedHostOS := "linux"
	switch runtime.GOOS {
	case "darwin":
		expectedHostOS = "macos"
	case "windows":
		expectedHostOS = "windows"
	}

	defaultPicker := anansi.NewProfilePicker()
	for _, p := range defaultPicker.Profiles() {
		if p.Browser != anansi.BrowserChrome || p.Kind != anansi.ProfileBrowser {
			t.Errorf("default picker expected desktop Chrome, got %q (%v/%v)", p.Name, p.Browser, p.Kind)
		}
		if p.OS != expectedHostOS {
			t.Errorf("default picker expected host OS %q, got %q for %q", expectedHostOS, p.OS, p.Name)
		}
	}

	winPicker := anansi.NewProfilePicker(anansi.WithOS("windows"), anansi.WithAcceptLanguage("zh-CN,zh;q=0.9"))
	for _, p := range winPicker.Profiles() {
		if p.OS != "windows" {
			t.Errorf("expected windows OS override, got %q", p.OS)
		}
		if p.Headers["Accept-Language"] != "zh-CN,zh;q=0.9" {
			t.Errorf("expected Accept-Language override, got %q", p.Headers["Accept-Language"])
		}
	}
}

func TestBuiltinChrome144To150ProfilesCoherenceAndWeights(t *testing.T) {
	t.Parallel()

	wantModern := map[string]string{
		"144": "144.0.7559.133",
		"146": "146.0.7680.80",
		"150": "150.0.7918.65",
	}
	wantOSes := []string{"windows", "macos", "linux"}
	wantLegacyMajors := []string{"131", "132", "133", "134"}

	allChrome := anansi.BuiltinProfiles(anansi.CategoryChrome)
	byName := make(map[string]anansi.BrowserProfile, len(allChrome))
	for _, p := range allChrome {
		byName[p.Name] = p
	}

	for _, osName := range wantOSes {
		for _, legacy := range wantLegacyMajors {
			name := "chrome_" + legacy + "_" + osName
			if _, ok := byName[name]; !ok {
				t.Errorf("backward-compatible profile %q missing from CategoryChrome", name)
			}
		}

		modernWeight := 0
		totalWeight := 0
		for _, p := range allChrome {
			if p.OS != osName {
				continue
			}
			totalWeight += p.Weight
			major, _, _ := strings.Cut(p.Version, ".")
			if _, isModern := wantModern[major]; isModern {
				modernWeight += p.Weight
			}
		}
		if totalWeight == 0 || modernWeight*100/totalWeight < 80 {
			t.Errorf("OS %q modern Chrome 144/146/150 weight %d/%d should be >= 80%%", osName, modernWeight, totalWeight)
		}

		for major, fullVer := range wantModern {
			name := "chrome_" + major + "_" + osName
			p, ok := byName[name]
			if !ok {
				t.Errorf("missing modern profile %q", name)
				continue
			}
			if p.Version != fullVer {
				t.Errorf("%s Version = %q, want %q", name, p.Version, fullVer)
			}
			wantTLSKey := "chrome_" + major
			if p.TLSKey != wantTLSKey {
				t.Errorf("%s TLSKey = %q, want %q", name, p.TLSKey, wantTLSKey)
			}
			wantUAToken := "Chrome/" + major + ".0.0.0"
			if !strings.Contains(p.UA, wantUAToken) {
				t.Errorf("%s UA %q missing %q", name, p.UA, wantUAToken)
			}
			wantSecCHUA, wantFullList := anansi.ChromiumSecCHUA("Google Chrome", major, fullVer)
			if got := p.Headers["Sec-Ch-Ua"]; got != wantSecCHUA {
				t.Errorf("%s Sec-Ch-Ua = %q, want %q", name, got, wantSecCHUA)
			}
			if got := p.HighEntropyHints["Sec-Ch-Ua-Full-Version-List"]; got != wantFullList {
				t.Errorf("%s Sec-Ch-Ua-Full-Version-List = %q, want %q", name, got, wantFullList)
			}
			if got := p.HighEntropyHints["Sec-Ch-Ua-Full-Version"]; got != `"`+fullVer+`"` {
				t.Errorf("%s Sec-Ch-Ua-Full-Version = %q, want %q", name, got, `"`+fullVer+`"`)
			}
		}

		if byName["chrome_150_"+osName].Weight <= byName["chrome_146_"+osName].Weight ||
			byName["chrome_146_"+osName].Weight <= byName["chrome_144_"+osName].Weight {
			t.Errorf("OS %q weights should prefer 150 > 146 > 144, got 150=%d 146=%d 144=%d",
				osName,
				byName["chrome_150_"+osName].Weight,
				byName["chrome_146_"+osName].Weight,
				byName["chrome_144_"+osName].Weight,
			)
		}
	}

	// Default host-aligned picker includes Chrome 144, 146, and 150 for runtime.GOOS.
	expectedHostOS := "linux"
	switch runtime.GOOS {
	case "darwin":
		expectedHostOS = "macos"
	case "windows":
		expectedHostOS = "windows"
	}
	defaultByName := make(map[string]anansi.BrowserProfile)
	for _, p := range anansi.NewProfilePicker().Profiles() {
		defaultByName[p.Name] = p
	}
	for major := range wantModern {
		name := "chrome_" + major + "_" + expectedHostOS
		p, ok := defaultByName[name]
		if !ok {
			t.Errorf("default ProfilePicker missing host-aligned %q", name)
			continue
		}
		if p.TLSKey != "chrome_"+major {
			t.Errorf("default ProfilePicker %q TLSKey = %q, want chrome_%s", name, p.TLSKey, major)
		}
	}
}

func TestProfilePickerSessionStickyTTLRotateAndLRU(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		idx := 0
		picker := anansi.NewProfilePicker(
			anansi.WithBrowserCategories(anansi.CategoryChrome),
			anansi.WithOS("linux"),
			anansi.WithSessionTTL(10*time.Minute),
			anansi.WithMaxSessions(2),
			anansi.WithProfileRand(func(n int) int {
				v := idx % n
				idx++
				return v
			}),
		)

		p1 := picker.Pick("proxy-1", "example.com")
		p1Again := picker.Pick("proxy-1", "EXAMPLE.COM")
		if p1.Name != p1Again.Name {
			t.Fatalf("expected sticky profile %q, got %q", p1.Name, p1Again.Name)
		}

		// Rotate picks a different profile and updates session.
		pRotated := picker.Rotate("proxy-1", "example.com")
		if pRotated.Name == p1.Name {
			t.Fatalf("expected Rotate to pick a different profile from %q", p1.Name)
		}
		if got := picker.Pick("proxy-1", "example.com"); got.Name != pRotated.Name {
			t.Fatalf("expected post-rotate sticky profile %q, got %q", pRotated.Name, got.Name)
		}

		// Bounded LRU eviction with MaxSessions=2.
		_ = picker.Pick("proxy-2", "a.com")
		_ = picker.Pick("proxy-3", "b.com")
		if got := picker.SessionCount(); got != 2 {
			t.Fatalf("expected bounded session count 2, got %d", got)
		}

		// Advance past SessionTTL -> expired session is evicted and re-selected.
		beforeExpiry := picker.Pick("proxy-3", "b.com")
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		afterExpiry := picker.Pick("proxy-3", "b.com")
		if beforeExpiry.Name == "" || afterExpiry.Name == "" {
			t.Fatalf("unexpected empty profile name")
		}
		if picker.SessionCount() > 2 {
			t.Fatalf("session count exceeded max: %d", picker.SessionCount())
		}
	})
}

func TestProfilePickerPerRequestRandom(t *testing.T) {
	t.Parallel()

	pA := anansi.BrowserProfile{Name: "a", UA: "UA-A", Weight: 1}
	pB := anansi.BrowserProfile{Name: "b", UA: "UA-B", Weight: 3}

	seq := []int{0, 1, 2, 3}
	pos := 0
	picker := anansi.NewProfilePicker(
		anansi.WithProfiles(pA, pB),
		anansi.WithPerRequestRandom(true),
		anansi.WithProfileRand(func(n int) int {
			v := seq[pos%len(seq)] % n
			pos++
			return v
		}),
	)

	counts := map[string]int{}
	for range 4 {
		p := picker.Pick("proxy-1", "example.com")
		counts[p.Name]++
	}
	if counts["a"] != 1 || counts["b"] != 3 {
		t.Fatalf("expected weighted counts a=1 b=3, got %v", counts)
	}
	if picker.SessionCount() != 0 {
		t.Fatalf("per-request random mode must not cache sessions, got %d", picker.SessionCount())
	}
}

func TestAcceptCHCacheHTTPSOnlyCanonicalOrderAndWildcard(t *testing.T) {
	t.Parallel()

	cache := anansi.NewAcceptCHCache(2)
	profiles := anansi.BuiltinProfiles(anansi.CategoryChrome)
	prof := profiles[0]

	// HTTP origin MUST be ignored.
	h := make(http.Header)
	h.Set("Accept-CH", "Sec-CH-UA-Platform-Version, Sec-CH-UA-Arch")
	cache.Record("http://example.com/page", h)
	if hints := cache.HintsFor("http://example.com/page", &prof); len(hints) != 0 {
		t.Fatalf("HTTP origin must never receive high-entropy hints, got %v", hints)
	}

	// HTTPS origin records out-of-order hints and replays strictly in canonical order.
	cache.Record("https://example.com:443/page", h)
	hints := cache.HintsFor("https://example.com/other", &prof)
	if len(hints) != 2 {
		t.Fatalf("expected 2 opted-in hints, got %v", hints)
	}
	if hints[0].Name != "Sec-Ch-Ua-Arch" || hints[1].Name != "Sec-Ch-Ua-Platform-Version" {
		t.Fatalf("expected canonical Chrome order [Sec-Ch-Ua-Arch, Sec-Ch-Ua-Platform-Version], got %v", hints)
	}

	// Wildcard "*" opts in all profile high-entropy hints in canonical order.
	wh := make(http.Header)
	wh.Set("Accept-CH", "*")
	cache.Record("https://wild.example.com/", wh)
	wildHints := cache.HintsFor("https://wild.example.com/api", &prof)
	if len(wildHints) != len(prof.HighEntropyHints) {
		t.Fatalf("expected %d wildcard hints, got %d", len(prof.HighEntropyHints), len(wildHints))
	}

	// Bounded LRU eviction (maxOrigins = 2): adding a 3rd origin evicts oldest.
	cache.Record("https://third.example.com/", h)
	if evicted := cache.HintsFor("https://example.com/", &prof); len(evicted) != 0 {
		t.Fatalf("expected oldest origin to be evicted from LRU cache, got %v", evicted)
	}
}

func TestIdentityMiddlewareModesAcceptCHAndAutoRotate(t *testing.T) {
	t.Parallel()

	picker := anansi.NewProfilePicker(
		anansi.WithBrowserCategories(anansi.CategoryChrome),
		anansi.WithOS("linux"),
	)
	chCache := anansi.NewAcceptCHCache()

	mw := anansi.IdentityMiddleware(
		picker,
		anansi.WithAcceptCHCache(chCache),
		anansi.WithRotateOnStatus(http.StatusForbidden),
	)

	var seenProfiles []string
	var lastHeaders http.Header
	step := 0

	dl := mw(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		step++
		if attempt.Profile == nil {
			t.Fatalf("attempt.Profile was nil")
		}
		seenProfiles = append(seenProfiles, attempt.Profile.Name)
		lastHeaders = attempt.Request.Headers.Clone()

		respHeaders := make(http.Header)
		status := http.StatusOK
		if step == 1 {
			respHeaders.Set("Accept-CH", "Sec-CH-UA-Platform-Version, Sec-CH-UA-Arch")
		}
		if step == 2 {
			status = http.StatusForbidden
		}
		return &anansi.Response{
			Request:    attempt.Request,
			StatusCode: status,
			URL:        attempt.Request.URL,
			Headers:    respHeaders,
		}, nil
	})

	proxy := &anansi.ProxyEndpoint{ID: "p1", URL: "http://127.0.0.1:8080"}

	// Request 1: preserves caller-explicit Accept header, sends NO high-entropy hints yet.
	req1 := anansi.NewRequest("https://shop.example.com/item", anansi.WithHeader("Accept", "application/json"))
	if _, err := dl(context.Background(), &anansi.Attempt{Request: req1, Proxy: proxy}); err != nil {
		t.Fatalf("req1 failed: %v", err)
	}
	if lastHeaders.Get("Accept") != "application/json" {
		t.Fatalf("caller-explicit Accept header was clobbered: %q", lastHeaders.Get("Accept"))
	}
	if lastHeaders.Get("Sec-Ch-Ua-Arch") != "" {
		t.Fatalf("high-entropy hint must not be sent before Accept-CH opt-in")
	}

	// Request 2 (ModeFetch with same-origin Referer): strips nav-only headers,
	// sets Fetch metadata, replays opted-in high-entropy hints, and receives 403 -> triggers Rotate!
	req2 := anansi.NewRequest(
		"https://shop.example.com/api/data",
		anansi.WithHeader("Referer", "https://shop.example.com/item"),
		anansi.WithHeader("Cache-Control", "no-cache"),
		anansi.WithHeader("Upgrade-Insecure-Requests", "1"),
	)
	_ = req2.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch)
	if _, err := dl(context.Background(), &anansi.Attempt{Request: req2, Proxy: proxy}); err != nil {
		t.Fatalf("req2 failed: %v", err)
	}
	if lastHeaders.Get("Upgrade-Insecure-Requests") != "" || lastHeaders.Get("Sec-Fetch-User") != "" || lastHeaders.Get("Cache-Control") != "" {
		t.Fatalf("ModeFetch must strip navigation-only headers, got %v", lastHeaders)
	}
	if lastHeaders.Get("Sec-Fetch-Dest") != "empty" || lastHeaders.Get("Sec-Fetch-Mode") != "cors" || lastHeaders.Get("Sec-Fetch-Site") != "same-origin" {
		t.Fatalf("ModeFetch headers mismatch: dest=%q mode=%q site=%q",
			lastHeaders.Get("Sec-Fetch-Dest"), lastHeaders.Get("Sec-Fetch-Mode"), lastHeaders.Get("Sec-Fetch-Site"))
	}
	if lastHeaders.Get("Sec-Ch-Ua-Arch") == "" || lastHeaders.Get("Sec-Ch-Ua-Platform-Version") == "" {
		t.Fatalf("expected opted-in high-entropy hints after HTTPS Accept-CH, got %v", lastHeaders)
	}
	if seenProfiles[0] != seenProfiles[1] {
		t.Fatalf("expected sticky profile before 403, got %q vs %q", seenProfiles[0], seenProfiles[1])
	}

	// Request 3: after 403 rotation, profile must have changed. ModeFetch without Referer -> Sec-Fetch-Site: none.
	req3 := anansi.NewRequest("https://shop.example.com/api/data2")
	_ = req3.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch)
	if _, err := dl(context.Background(), &anansi.Attempt{Request: req3, Proxy: proxy}); err != nil {
		t.Fatalf("req3 failed: %v", err)
	}
	if seenProfiles[2] == seenProfiles[1] {
		t.Fatalf("expected 403 to rotate profile away from %q", seenProfiles[1])
	}
	if lastHeaders.Get("Sec-Fetch-Site") != "none" {
		t.Fatalf("expected Sec-Fetch-Site=none without Referer, got %q", lastHeaders.Get("Sec-Fetch-Site"))
	}
}

func TestRandomUAMiddleware(t *testing.T) {
	t.Parallel()

	mw := anansi.RandomUAMiddleware(anansi.CategoryCrawler)
	dl := mw(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		if attempt.Profile == nil || attempt.Profile.Kind != anansi.ProfileCrawler {
			t.Fatalf("expected crawler profile, got %+v", attempt.Profile)
		}
		if attempt.Request.Headers.Get("User-Agent") == "" {
			t.Fatalf("expected User-Agent to be stamped")
		}
		if attempt.Request.Headers.Get("Sec-Fetch-Mode") != "" {
			t.Fatalf("crawler must not send Sec-Fetch-Mode")
		}
		return &anansi.Response{StatusCode: 200}, nil
	})

	for range 10 {
		req := anansi.NewRequest("https://example.com/")
		if _, err := dl(context.Background(), &anansi.Attempt{Request: req}); err != nil {
			t.Fatalf("download failed: %v", err)
		}
	}
}

func TestParseAcceptLanguageTags(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		header string
		want   []string
	}{
		{
			name:   "english_default",
			header: "en-US,en;q=0.9",
			want:   []string{"en-US", "en"},
		},
		{
			name:   "chinese_and_english",
			header: "zh-CN,zh;q=0.9,en;q=0.8",
			want:   []string{"zh-CN", "zh", "en"},
		},
		{
			name:   "wildcard_and_case_insensitive_dedup",
			header: "en-US, *;q=0.1, EN-us;q=0.5",
			want:   []string{"en-US"},
		},
		{
			name:   "underscore_ows_and_multiple_params",
			header: "fr_FR, \t de-DE;q=0.8;level=1 , ja ",
			want:   []string{"fr_FR", "de-DE", "ja"},
		},
		{
			name:   "control_char_injection_rejected",
			header: "en-US\r\nX-Injected: 1",
			want:   nil,
		},
		{
			name:   "control_char_in_param_rejected",
			header: "en-US;q=0.9\r\nX-Injected: 1",
			want:   nil,
		},
		{
			name:   "mixed_valid_and_control_or_invalid_chars",
			header: "en-US, bad\x00tag, zh-CN, evil\ntag, <script>, fr-FR;q=0.5\r\n, de",
			want:   []string{"en-US", "zh-CN", "de"},
		},
		{
			name:   "empty_input",
			header: "",
			want:   nil,
		},
		{
			name:   "whitespace_and_wildcards_only",
			header: " , *;q=0.5, ;q=0.1 ",
			want:   nil,
		},
		{
			name:   "q_zero_variants_rejected",
			header: "en-US, fr;q=0, de;q=0., es;q=0.0, it;q=0.00, pt;q=0.000, nl;Q=0, sv;Q=0.000, ja;q=0.5",
			want:   []string{"en-US", "ja"},
		},
		{
			name:   "multi_param_q_zero_and_duplicate_q_rejected",
			header: "fr;foo=1;q=0.000, de;q=0.5;q=0, zh-CN;level=1;q=0.8",
			want:   []string{"zh-CN"},
		},
		{
			name:   "valid_rfc9110_qvalue_boundaries",
			header: "en;q=1, fr;q=1., de;q=1.0, es;q=1.00, it;q=1.000, pt;q=0.5, nl;q=0.95, ja;q=0.123, ko;q=0.001, sv;Q=0.8",
			want:   []string{"en", "fr", "de", "es", "it", "pt", "nl", "ja", "ko", "sv"},
		},
		{
			name:   "malformed_qvalues_rejected",
			header: "en;q=abc, fr;q=1.5, de;q=-0.2, es;q=, it;q=0.1234, pt;q=1.0000, nl;q=1.01, sv;q=.5, no;q=+0.5, fi;q, da;q=2, pl;q=00.5, ok-OK;q=0.7",
			want:   []string{"ok-OK"},
		},
		{
			name:   "structurally_invalid_bcp47_tags_rejected",
			header: "---, ___, -en, _en, en-, en_, en--US, en__US, en-_US, 123, 1en, en1, abcdefghi, en-123456789, es-419, zh-Hans-CN, abcdefgh-12345678",
			want:   []string{"es-419", "zh-Hans-CN", "abcdefgh-12345678"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := anansi.ParseAcceptLanguageTags(tc.header)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("ParseAcceptLanguageTags(%q) = %#v, want %#v", tc.header, got, tc.want)
			}
		})
	}
}

func TestCanonicalHeaderOrdersAndDocumentPriority(t *testing.T) {
	t.Parallel()

	// Clone isolation & lowercase uniqueness invariants.
	orders := []struct {
		name string
		fn   func() []string
		must []string
	}{
		{
			name: "chrome",
			fn:   anansi.ChromeHeaderOrder,
			must: []string{
				"content-length",
				"sec-ch-ua",
				"sec-ch-ua-arch",
				"sec-ch-ua-full-version",
				"sec-ch-ua-full-version-list",
				"content-type",
				"upgrade-insecure-requests",
				"user-agent",
				"accept",
				"origin",
				"sec-fetch-site",
				"referer",
				"accept-encoding",
				"accept-language",
				"cookie",
				"priority",
			},
		},
		{
			name: "firefox",
			fn:   anansi.FirefoxHeaderOrder,
			must: []string{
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
			},
		},
		{
			name: "safari",
			fn:   anansi.SafariHeaderOrder,
			must: []string{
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
			},
		},
	}

	for _, tc := range orders {
		got := tc.fn()
		if len(got) == 0 {
			t.Fatalf("%s header order is empty", tc.name)
		}
		seen := make(map[string]struct{}, len(got))
		for _, h := range got {
			if h != strings.ToLower(h) {
				t.Errorf("%s header order entry %q is not lowercase", tc.name, h)
			}
			if _, dup := seen[h]; dup {
				t.Errorf("%s header order has duplicate entry %q", tc.name, h)
			}
			seen[h] = struct{}{}
		}
		lastIdx := -1
		for _, want := range tc.must {
			idx := slices.Index(got, want)
			if idx == -1 {
				t.Errorf("%s header order missing %q: %v", tc.name, want, got)
				continue
			}
			if idx <= lastIdx {
				t.Errorf("%s header %q at index %d out of order (prev=%d): %v", tc.name, want, idx, lastIdx, got)
			}
			lastIdx = idx
		}

		// Verify mutating returned slice does not mutate backing SSOT slice.
		orig0 := got[0]
		got[0] = "mutated"
		if fresh := tc.fn(); fresh[0] != orig0 {
			t.Fatalf("%s header order leaked caller mutation: got %q, want %q", tc.name, fresh[0], orig0)
		}
	}

	// Verify built-in browser profiles use canonical SSOT HeaderOrder and Priority: u=0, i.
	for _, cat := range []anansi.BrowserCategory{
		anansi.CategoryChrome,
		anansi.CategoryMobileChrome,
		anansi.CategoryFirefox,
		anansi.CategorySafari,
		anansi.CategoryEdge,
		anansi.CategoryCrawler,
	} {
		for _, p := range anansi.BuiltinProfiles(cat) {
			if cat == anansi.CategoryCrawler {
				if p.Headers["Priority"] != "" {
					t.Errorf("crawler profile %q should not set Priority, got %q", p.Name, p.Headers["Priority"])
				}
				continue
			}
			if got := p.Headers["Priority"]; got != "u=0, i" {
				t.Errorf("profile %q ModeDocument Priority = %q, want %q", p.Name, got, "u=0, i")
			}
			var wantOrder []string
			switch {
			case p.Browser == anansi.BrowserFirefox:
				wantOrder = anansi.FirefoxHeaderOrder()
			case p.Browser == anansi.BrowserSafari || (p.Browser == anansi.BrowserChrome && p.OS == "ios"):
				wantOrder = anansi.SafariHeaderOrder()
			default:
				wantOrder = anansi.ChromeHeaderOrder()
			}
			if !slices.Equal(p.HeaderOrder, wantOrder) {
				t.Errorf("profile %q HeaderOrder = %v, want %v", p.Name, p.HeaderOrder, wantOrder)
			}
		}
	}
}

func TestIdentityMiddlewarePriorityAndModeFetchSemantics(t *testing.T) {
	t.Parallel()

	picker := anansi.NewProfilePicker(
		anansi.WithBrowserCategories(anansi.CategoryChrome),
		anansi.WithOS("macos"),
	)
	mw := anansi.IdentityMiddleware(picker)

	var lastHeaders http.Header
	dl := mw(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		lastHeaders = attempt.Request.Headers.Clone()
		return &anansi.Response{StatusCode: http.StatusOK, Request: attempt.Request}, nil
	})

	// 1. ModeDocument defaults to Priority: u=0, i and HTML Accept.
	reqDoc := anansi.NewRequest("https://example.com/page")
	if _, err := dl(context.Background(), &anansi.Attempt{Request: reqDoc}); err != nil {
		t.Fatalf("ModeDocument request failed: %v", err)
	}
	if got := lastHeaders.Get("Priority"); got != "u=0, i" {
		t.Fatalf("ModeDocument Priority = %q, want %q", got, "u=0, i")
	}
	if got := lastHeaders.Get("Accept"); !strings.Contains(got, "text/html") {
		t.Fatalf("ModeDocument Accept = %q, want text/html document Accept", got)
	}

	// 2. ModeFetch defaults to Accept: */* and Priority: u=1, i.
	reqFetch := anansi.NewRequest("https://example.com/api/items")
	_ = reqFetch.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch)
	if _, err := dl(context.Background(), &anansi.Attempt{Request: reqFetch}); err != nil {
		t.Fatalf("ModeFetch request failed: %v", err)
	}
	if got := lastHeaders.Get("Accept"); got != "*/*" {
		t.Fatalf("ModeFetch Accept = %q, want %q", got, "*/*")
	}
	if got := lastHeaders.Get("Priority"); got != "u=1, i" {
		t.Fatalf("ModeFetch Priority = %q, want %q", got, "u=1, i")
	}

	// 3. ModeFetch preserves caller-explicit Accept and Priority headers.
	reqExplicit := anansi.NewRequest(
		"https://example.com/api/items",
		anansi.WithHeader("Accept", "application/json"),
		anansi.WithHeader("Priority", "u=3"),
	)
	_ = reqExplicit.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch)
	if _, err := dl(context.Background(), &anansi.Attempt{Request: reqExplicit}); err != nil {
		t.Fatalf("ModeFetch explicit request failed: %v", err)
	}
	if got := lastHeaders.Get("Accept"); got != "application/json" {
		t.Fatalf("ModeFetch clobbered explicit Accept: got %q, want application/json", got)
	}
	if got := lastHeaders.Get("Priority"); got != "u=3" {
		t.Fatalf("ModeFetch clobbered explicit Priority: got %q, want u=3", got)
	}

	// 4. ModeDocument preserves caller-explicit Priority.
	reqDocExplicit := anansi.NewRequest(
		"https://example.com/page",
		anansi.WithHeader("Priority", "u=2, i"),
	)
	if _, err := dl(context.Background(), &anansi.Attempt{Request: reqDocExplicit}); err != nil {
		t.Fatalf("ModeDocument explicit Priority request failed: %v", err)
	}
	if got := lastHeaders.Get("Priority"); got != "u=2, i" {
		t.Fatalf("ModeDocument clobbered explicit Priority: got %q, want u=2, i", got)
	}
}

func TestDeriveSecFetchSite(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		source string
		target string
		want   string
	}{
		{"empty_source", "", "https://example.com/a", "none"},
		{"whitespace_source", "   ", "https://example.com/a", "none"},
		{"opaque_null_source", "null", "https://example.com/a", "cross-site"},
		{"non_http_ftp_source", "ftp://example.com/a", "https://example.com/b", "cross-site"},
		{"opaque_data_source", "data:text/html,hello", "https://example.com/b", "cross-site"},
		{"opaque_file_source", "file:///tmp/index.html", "https://example.com/b", "cross-site"},
		{"malformed_source", "://not-a-valid-url", "https://example.com/b", "cross-site"},
		{"invalid_target", "https://example.com/a", "not-a-url", "cross-site"},
		{"exact_same_origin", "https://example.com/a", "https://example.com/b", "same-origin"},
		{"same_origin_default_port_and_fqdn_dot", "HTTPS://Example.COM.:443/a", "https://example.com/b", "same-origin"},
		{"same_origin_http_default_port", "http://example.com:80/a", "http://example.com/b", "same-origin"},
		{"same_origin_ipv4", "https://127.0.0.1:8443/a", "https://127.0.0.1:8443/b", "same-origin"},
		{"same_origin_ipv6", "https://[::1]:8443/a", "https://[::1]:8443/b", "same-origin"},
		{"same_origin_localhost", "http://localhost:8080/a", "http://localhost:8080/b", "same-origin"},
		{"same_site_subdomain", "https://app.example.com/a", "https://api.example.com/b", "same-site"},
		{"same_site_apex_to_sub", "https://example.com/a", "https://cdn.example.com/b", "same-site"},
		{"same_site_different_port", "https://example.com:8443/a", "https://example.com/b", "same-site"},
		{"same_site_co_uk", "https://www.shop.co.uk/home", "https://api.shop.co.uk/v1", "same-site"},
		{"same_site_com_cn_fqdn_dot", "https://www.portal.com.cn./", "https://api.portal.com.cn/data", "same-site"},
		{"same_site_co_jp", "https://a.service.co.jp/", "https://b.service.co.jp/", "same-site"},
		{"cross_site_co_uk_siblings", "https://alpha.co.uk/", "https://beta.co.uk/", "cross-site"},
		{"cross_site_bare_public_suffix", "https://co.uk/", "https://shop.co.uk/", "cross-site"},
		{"same_site_bare_public_suffix_different_port", "https://co.uk:8080/a", "https://co.uk:9090/b", "same-site"},
		{"cross_site_scheme_mismatch_same_host", "http://example.com/a", "https://example.com/b", "cross-site"},
		{"cross_site_scheme_mismatch_subdomain", "https://app.example.com/a", "http://api.example.com/b", "cross-site"},
		{"cross_site_different_domains", "https://origin.example.com/", "https://target.other.org/api", "cross-site"},
		{"same_site_ipv4_different_port", "https://127.0.0.1:8080/a", "https://127.0.0.1:9090/b", "same-site"},
		{"cross_site_ipv4_scheme_mismatch", "http://127.0.0.1:8080/a", "https://127.0.0.1:9090/b", "cross-site"},
		{"cross_site_ipv4_different_ip", "https://1.1.1.1/", "https://8.8.8.8/", "cross-site"},
		{"same_site_ipv6_different_port", "https://[::1]:8080/a", "https://[::1]:9090/b", "same-site"},
		{"same_site_ipv6_unnormalized_different_port", "https://[0:0::1]:8080/a", "https://[::1]:9090/b", "same-site"},
		{"same_site_localhost_different_port", "https://localhost:8080/a", "https://localhost:9090/b", "same-site"},
		{"same_site_localhost_fqdn_dot_different_port", "https://localhost.:8080/a", "https://localhost:9090/b", "same-site"},
		{"cross_site_localhost_subdomains", "https://a.localhost/x", "https://b.localhost/y", "cross-site"},
		{"same_site_single_label_intranet", "https://intranet:8080/a", "https://intranet:9090/b", "same-site"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := anansi.DeriveSecFetchSite(tc.source, tc.target); got != tc.want {
				t.Fatalf("DeriveSecFetchSite(%q, %q) = %q, want %q", tc.source, tc.target, got, tc.want)
			}
		})
	}
}

func TestIdentityMiddlewareSecFetchSiteDerivation(t *testing.T) {
	t.Parallel()

	picker := anansi.NewProfilePicker(
		anansi.WithBrowserCategories(anansi.CategoryChrome),
		anansi.WithOS("macos"),
	)

	run := func(mw anansi.Middleware, req *anansi.Request) http.Header {
		var got http.Header
		dl := mw(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			got = attempt.Request.Headers.Clone()
			return &anansi.Response{StatusCode: http.StatusOK, Request: attempt.Request}, nil
		})
		if _, err := dl(context.Background(), &anansi.Attempt{Request: req}); err != nil {
			t.Fatalf("download failed: %v", err)
		}
		return got
	}

	mwDefault := anansi.IdentityMiddleware(picker)
	mwOverwrite := anansi.IdentityMiddleware(picker, anansi.WithOverwriteHeaders(true))

	// ModeFetch: Origin takes precedence over Referer.
	reqFetchOriginWins := anansi.NewRequest(
		"https://api.shop.co.uk/v1/items",
		anansi.WithHeader("Origin", "https://evil.other.com"),
		anansi.WithHeader("Referer", "https://api.shop.co.uk/page"),
	)
	_ = reqFetchOriginWins.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch)
	if got := run(mwDefault, reqFetchOriginWins).Get("Sec-Fetch-Site"); got != "cross-site" {
		t.Fatalf("ModeFetch Origin precedence Sec-Fetch-Site = %q, want cross-site", got)
	}

	// ModeFetch: same-site via Origin.
	reqFetchSameSite := anansi.NewRequest(
		"https://api.shop.co.uk/v1/items",
		anansi.WithHeader("Origin", "https://www.shop.co.uk"),
	)
	_ = reqFetchSameSite.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch)
	if got := run(mwDefault, reqFetchSameSite).Get("Sec-Fetch-Site"); got != "same-site" {
		t.Fatalf("ModeFetch same-site Origin Sec-Fetch-Site = %q, want same-site", got)
	}

	// ModeFetch: falls back to Referer when Origin absent.
	reqFetchRefFallback := anansi.NewRequest(
		"https://api.shop.co.uk/v1/items",
		anansi.WithHeader("Referer", "https://other.org/ref"),
	)
	_ = reqFetchRefFallback.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch)
	if got := run(mwDefault, reqFetchRefFallback).Get("Sec-Fetch-Site"); got != "cross-site" {
		t.Fatalf("ModeFetch Referer fallback Sec-Fetch-Site = %q, want cross-site", got)
	}

	// ModeDocument: derives Sec-Fetch-Site from Origin (first) or Referer (fallback).
	docCases := []struct {
		name    string
		method  string
		origin  string
		referer string
		want    string
	}{
		{"no_initiator", http.MethodGet, "", "", "none"},
		{"same_origin", http.MethodGet, "", "https://api.shop.co.uk/prev", "same-origin"},
		{"same_site", http.MethodGet, "", "https://www.shop.co.uk/home", "same-site"},
		{"cross_site", http.MethodGet, "", "https://search.other.org/q", "cross-site"},
		{"scheme_downgrade_ref", http.MethodGet, "", "http://api.shop.co.uk/prev", "cross-site"},
		{"post_cross_site_origin_no_referer", http.MethodPost, "https://other.example", "", "cross-site"},
		{"post_null_origin_no_referer", http.MethodPost, "null", "", "cross-site"},
		{"post_origin_precedes_referer", http.MethodPost, "https://other.example", "https://api.shop.co.uk/form", "cross-site"},
		{"post_same_site_origin_no_referer", http.MethodPost, "https://www.shop.co.uk", "", "same-site"},
	}
	for _, tc := range docCases {
		t.Run("mode_document_"+tc.name, func(t *testing.T) {
			var opts []anansi.RequestOption
			if tc.method != "" {
				opts = append(opts, anansi.WithMethod(tc.method))
			}
			if tc.origin != "" {
				opts = append(opts, anansi.WithHeader("Origin", tc.origin))
			}
			if tc.referer != "" {
				opts = append(opts, anansi.WithHeader("Referer", tc.referer))
			}
			req := anansi.NewRequest("https://api.shop.co.uk/doc", opts...)
			if got := run(mwDefault, req).Get("Sec-Fetch-Site"); got != tc.want {
				t.Fatalf("ModeDocument(%s) Sec-Fetch-Site = %q, want %q", tc.name, got, tc.want)
			}
		})
	}

	// ModeDocument preserves caller-explicit Sec-Fetch-Site unless WithOverwriteHeaders(true).
	reqDocExplicit := anansi.NewRequest(
		"https://api.shop.co.uk/doc",
		anansi.WithHeader("Referer", "https://search.other.org/q"),
		anansi.WithHeader("Sec-Fetch-Site", "same-origin"),
	)
	if got := run(mwDefault, reqDocExplicit).Get("Sec-Fetch-Site"); got != "same-origin" {
		t.Fatalf("ModeDocument clobbered caller Sec-Fetch-Site: got %q, want same-origin", got)
	}
	reqDocOverwrite := anansi.NewRequest(
		"https://api.shop.co.uk/doc",
		anansi.WithHeader("Referer", "https://search.other.org/q"),
		anansi.WithHeader("Sec-Fetch-Site", "same-origin"),
	)
	if got := run(mwOverwrite, reqDocOverwrite).Get("Sec-Fetch-Site"); got != "cross-site" {
		t.Fatalf("ModeDocument WithOverwriteHeaders(true) Sec-Fetch-Site = %q, want cross-site", got)
	}

	// Crawler profile never emits Sec-Fetch-Site even when Referer/Origin are present.
	crawlerPicker := anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryCrawler))
	mwCrawler := anansi.IdentityMiddleware(crawlerPicker)
	reqCrawlerDoc := anansi.NewRequest("https://example.com/", anansi.WithHeader("Referer", "https://other.com/"))
	if got := run(mwCrawler, reqCrawlerDoc).Get("Sec-Fetch-Site"); got != "" {
		t.Fatalf("crawler ModeDocument leaked Sec-Fetch-Site=%q", got)
	}
	reqCrawlerFetch := anansi.NewRequest("https://example.com/api", anansi.WithHeader("Origin", "https://other.com"))
	_ = reqCrawlerFetch.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch)
	if got := run(mwCrawler, reqCrawlerFetch).Get("Sec-Fetch-Site"); got != "" {
		t.Fatalf("crawler ModeFetch leaked Sec-Fetch-Site=%q", got)
	}
}

func BenchmarkProfilePickerSticky(b *testing.B) {
	picker := anansi.NewProfilePicker()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_ = picker.Pick("proxy-1", "example.com")
	}
}

func BenchmarkProfilePickerRandom(b *testing.B) {
	picker := anansi.NewProfilePicker(anansi.WithPerRequestRandom(true))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_ = picker.Pick("proxy-1", "example.com")
	}
}

func BenchmarkIdentityMiddleware(b *testing.B) {
	picker := anansi.NewProfilePicker()
	mw := anansi.IdentityMiddleware(picker)
	dl := mw(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		return &anansi.Response{StatusCode: 200}, nil
	})
	baseReq := anansi.NewRequest("https://example.com/page")
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		attempt := &anansi.Attempt{Request: baseReq.CloneForAttempt()}
		_, _ = dl(ctx, attempt)
	}
}
