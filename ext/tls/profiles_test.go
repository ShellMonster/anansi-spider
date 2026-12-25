package tls

import (
	"slices"
	"strings"
	"testing"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/bogdanfinn/tls-client/profiles"
)

func TestAllBuiltinProfilesExistInMappedTLSClients(t *testing.T) {
	all := BuiltinProfiles()
	if len(all) == 0 {
		t.Fatal("BuiltinProfiles() returned empty slice")
	}

	seenNames := make(map[string]struct{}, len(all))
	for _, p := range all {
		if p.Name == "" {
			t.Errorf("built-in profile has empty Name: %+v", p)
		}
		if _, dup := seenNames[p.Name]; dup {
			t.Errorf("duplicate built-in profile Name %q", p.Name)
		}
		seenNames[p.Name] = struct{}{}

		if p.TLSClientKey == "" {
			t.Errorf("profile %q has empty TLSClientKey", p.Name)
			continue
		}
		if _, ok := profiles.MappedTLSClients[p.TLSClientKey]; !ok {
			t.Errorf("profile %q TLSClientKey %q does NOT exist in profiles.MappedTLSClients", p.Name, p.TLSClientKey)
		}
		if _, ok := ResolveTLSClientProfile(p.TLSClientKey); !ok {
			t.Errorf("ResolveTLSClientProfile(%q) returned false", p.TLSClientKey)
		}
		if p.UserAgent == "" {
			t.Errorf("profile %q has empty UserAgent", p.Name)
		}
		if len(p.HeaderOrder) == 0 {
			t.Errorf("profile %q has empty HeaderOrder", p.Name)
		}
		for _, h := range p.HeaderOrder {
			if h != strings.ToLower(h) {
				t.Errorf("profile %q HeaderOrder contains non-lowercase entry %q", p.Name, h)
			}
		}

		// Coherency invariant: only Chromium profiles send Sec-CH-UA headers.
		hasSecCHUA := p.DefaultHeaders.Get("Sec-Ch-Ua") != ""
		switch p.Browser {
		case "chrome":
			if !hasSecCHUA {
				t.Errorf("chrome profile %q missing Sec-Ch-Ua default header", p.Name)
			}
			if p.DefaultHeaders.Get("Sec-Ch-Ua-Platform") == "" {
				t.Errorf("chrome profile %q missing Sec-Ch-Ua-Platform default header", p.Name)
			}
		case "firefox", "safari":
			if hasSecCHUA {
				t.Errorf("%s profile %q must NOT send Chromium Sec-Ch-Ua header", p.Browser, p.Name)
			}
		}
	}
}

func TestLookupProfileAndAliases(t *testing.T) {
	cases := []struct {
		query       string
		wantFound   bool
		wantBrowser string
	}{
		{"chrome_150", true, "chrome"},
		{"CHROME_133", true, "chrome"},
		{"chrome", true, "chrome"},
		{"firefox_148", true, "firefox"},
		{"firefox", true, "firefox"},
		{"safari_27_2", true, "safari"},
		{"safari", true, "safari"},
		{"safari_ios_26_0", true, "safari"},
		{"ios", true, "safari"},
		{"okhttp4_android_13", true, "android"},
		{"android", true, "android"},
		{"nonexistent_browser_999", false, ""},
		{"", false, ""},
	}

	for _, tc := range cases {
		p, ok := LookupProfile(tc.query)
		if ok != tc.wantFound {
			t.Errorf("LookupProfile(%q) ok=%v, want %v", tc.query, ok, tc.wantFound)
			continue
		}
		if ok && p.Browser != tc.wantBrowser {
			t.Errorf("LookupProfile(%q) browser=%q, want %q", tc.query, p.Browser, tc.wantBrowser)
		}
	}
}

func TestProfileCloneIsolation(t *testing.T) {
	orig := DefaultProfile()
	cloned := orig.Clone()
	cloned.HeaderOrder[0] = "mutated"
	cloned.DefaultHeaders.Set("X-Mutated", "1")
	cloned.DefaultHeaders.Set("Accept", "text/plain")

	fresh := DefaultProfile()
	if fresh.HeaderOrder[0] == "mutated" {
		t.Fatal("mutating cloned HeaderOrder leaked into DefaultProfile()")
	}
	if fresh.DefaultHeaders.Get("X-Mutated") != "" {
		t.Fatal("mutating cloned DefaultHeaders leaked into DefaultProfile()")
	}
	if fresh.DefaultHeaders.Get("Accept") == "text/plain" {
		t.Fatal("mutating cloned Accept header leaked into DefaultProfile()")
	}
}

func TestAvailableTLSClientProfilesSorted(t *testing.T) {
	avail := AvailableTLSClientProfiles()
	if len(avail) == 0 {
		t.Fatal("AvailableTLSClientProfiles returned empty slice")
	}
	if !slices.IsSorted(avail) {
		t.Fatal("AvailableTLSClientProfiles is not sorted")
	}
	// Verify case-preserving lookup works for uppercase PSK keys in MappedTLSClients.
	if _, ok := ResolveTLSClientProfile("chrome_133_PSK"); !ok {
		t.Fatal("ResolveTLSClientProfile failed on chrome_133_PSK")
	}
}

func TestAllRootAnansiBuiltinProfilesResolveInExtTLS(t *testing.T) {
	categories := []anansi.BrowserCategory{
		anansi.CategoryChrome,
		anansi.CategoryMobileChrome,
		anansi.CategoryFirefox,
		anansi.CategorySafari,
		anansi.CategoryEdge,
		anansi.CategoryCrawler,
	}

	dl := NewDownloader()
	defer dl.Close()

	totalChecked := 0
	for _, cat := range categories {
		rootProfiles := anansi.BuiltinProfiles(cat)
		if len(rootProfiles) == 0 {
			t.Fatalf("anansi.BuiltinProfiles(%q) returned empty slice", cat)
		}
		for _, bp := range rootProfiles {
			if strings.TrimSpace(bp.TLSKey) == "" {
				continue
			}
			totalChecked++

			p, ok := LookupProfile(bp.TLSKey)
			if !ok {
				t.Errorf("category %q profile %q: LookupProfile(%q) returned false", cat, bp.Name, bp.TLSKey)
				continue
			}
			if _, ok := ResolveTLSClientProfile(p.TLSClientKey); !ok {
				t.Errorf("category %q profile %q: mapped TLSClientKey %q not in MappedTLSClients", cat, bp.Name, p.TLSClientKey)
			}

			bpCopy := bp.Clone()
			resolved, err := dl.resolveProfile(&anansi.Attempt{
				Request: anansi.NewRequest("https://example.test/"),
				Profile: &bpCopy,
			})
			if err != nil {
				t.Errorf("category %q profile %q (TLSKey=%q): resolveProfile failed: %v", cat, bp.Name, bp.TLSKey, err)
				continue
			}
			if resolved.isZero() {
				t.Errorf("category %q profile %q (TLSKey=%q): resolved to zero Profile", cat, bp.Name, bp.TLSKey)
			}
		}
	}
	if totalChecked == 0 {
		t.Fatal("no root anansi BrowserProfiles with non-empty TLSKey were checked")
	}
}

func TestLookupChrome144To150AndAliases(t *testing.T) {
	cases := []struct {
		query         string
		wantTLSKey    string
		wantMajor     string
		wantMappedKey string
	}{
		{"chrome_144", "chrome_144", "144", "chrome_144"},
		{"CHROME_146", "chrome_146", "146", "chrome_146"},
		{"chrome_150", "chrome_150", "150", "chrome_150"},
		{"chrome_144_PSK", "chrome_144_PSK", "144", "chrome_144_PSK"},
		{"chrome_144_psk", "chrome_144_PSK", "144", "chrome_144_PSK"},
		{"chrome_146_PSK", "chrome_146_PSK", "146", "chrome_146_PSK"},
		{"chrome_146_psk", "chrome_146_PSK", "146", "chrome_146_PSK"},
		{"chrome_150_PSK", "chrome_150_PSK", "150", "chrome_150_PSK"},
		{"chrome_150_psk", "chrome_150_PSK", "150", "chrome_150_PSK"},
		{"chrome_144_android", "chrome_144", "144", "chrome_144"},
		{"chrome_146_android", "chrome_146", "146", "chrome_146"},
		{"chrome_150_android", "chrome_150", "150", "chrome_150"},
	}

	for _, tc := range cases {
		p, ok := LookupProfile(tc.query)
		if !ok {
			t.Errorf("LookupProfile(%q) returned false", tc.query)
			continue
		}
		if p.TLSClientKey != tc.wantTLSKey {
			t.Errorf("LookupProfile(%q).TLSClientKey = %q, want %q", tc.query, p.TLSClientKey, tc.wantTLSKey)
		}
		if _, ok := profiles.MappedTLSClients[tc.wantMappedKey]; !ok {
			t.Errorf("profiles.MappedTLSClients missing %q", tc.wantMappedKey)
		}
		if _, ok := ResolveTLSClientProfile(p.TLSClientKey); !ok {
			t.Errorf("ResolveTLSClientProfile(%q) returned false", p.TLSClientKey)
		}
		if p.Browser != "chrome" {
			t.Errorf("LookupProfile(%q).Browser = %q, want chrome", tc.query, p.Browser)
		}
		wantUAToken := "Chrome/" + tc.wantMajor + ".0.0.0"
		if !strings.Contains(p.UserAgent, wantUAToken) {
			t.Errorf("LookupProfile(%q).UserAgent = %q, want %q", tc.query, p.UserAgent, wantUAToken)
		}
		wantSecCHUA, _ := anansi.ChromiumSecCHUA("Google Chrome", tc.wantMajor, tc.wantMajor+".0.0.0")
		if got := p.DefaultHeaders.Get("Sec-Ch-Ua"); got != wantSecCHUA {
			t.Errorf("LookupProfile(%q) Sec-Ch-Ua = %q, want %q", tc.query, got, wantSecCHUA)
		}
	}
}

func TestProfilePickerCrossModuleConsistency(t *testing.T) {
	pickers := []struct {
		name   string
		picker *anansi.ProfilePicker
	}{
		{"default_host_os", anansi.NewProfilePicker()},
		{"desktop_chrome_windows", anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome), anansi.WithOS("windows"))},
		{"desktop_chrome_macos", anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome), anansi.WithOS("macos"))},
		{"desktop_chrome_linux", anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome), anansi.WithOS("linux"))},
		{"mobile_chrome", anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryMobileChrome))},
		{"all_categories_all_os", anansi.NewProfilePicker(
			anansi.WithBrowserCategories(
				anansi.CategoryChrome,
				anansi.CategoryMobileChrome,
				anansi.CategoryFirefox,
				anansi.CategorySafari,
				anansi.CategoryEdge,
				anansi.CategoryCrawler,
			),
			anansi.WithOS("*"),
		)},
	}

	exactChromeKeys := map[string]string{
		"chrome_131": "131",
		"chrome_133": "133",
		"chrome_144": "144",
		"chrome_146": "146",
		"chrome_150": "150",
	}

	dl := NewDownloader()
	defer dl.Close()

	seenModernDesktop := make(map[string]bool)
	for _, tc := range pickers {
		list := tc.picker.Profiles()
		if len(list) == 0 {
			t.Fatalf("%s: ProfilePicker.Profiles() returned empty slice", tc.name)
		}
		for _, bp := range list {
			if strings.TrimSpace(bp.TLSKey) == "" {
				t.Errorf("%s: profile %q has empty TLSKey", tc.name, bp.Name)
				continue
			}

			resolved, ok := LookupProfile(bp.TLSKey)
			if !ok {
				t.Errorf("%s: profile %q LookupProfile(%q) failed", tc.name, bp.Name, bp.TLSKey)
				continue
			}
			if _, ok := ResolveTLSClientProfile(resolved.TLSClientKey); !ok {
				t.Errorf("%s: profile %q ResolveTLSClientProfile(%q) failed", tc.name, bp.Name, resolved.TLSClientKey)
			}

			bpCopy := bp.Clone()
			attemptResolved, effectiveBP, err := dl.resolveAttemptProfile(&anansi.Attempt{
				Request: anansi.NewRequest("https://example.test/"),
				Profile: &bpCopy,
			})
			if err != nil {
				t.Errorf("%s: profile %q resolveAttemptProfile failed: %v", tc.name, bp.Name, err)
				continue
			}
			if attemptResolved.isZero() {
				t.Errorf("%s: profile %q resolved to zero Profile", tc.name, bp.Name)
				continue
			}

			wantMajor, isExactChrome := exactChromeKeys[bp.TLSKey]
			if !isExactChrome {
				continue
			}
			if bp.Kind == anansi.ProfileBrowser && (wantMajor == "144" || wantMajor == "146" || wantMajor == "150") {
				seenModernDesktop[bp.Name] = true
			}

			if resolved.TLSClientKey != bp.TLSKey {
				t.Errorf("%s: profile %q TLSClientKey = %q, want exact %q", tc.name, bp.Name, resolved.TLSClientKey, bp.TLSKey)
			}
			if attemptResolved.TLSClientKey != bp.TLSKey {
				t.Errorf("%s: profile %q attempt TLSClientKey = %q, want exact %q", tc.name, bp.Name, attemptResolved.TLSClientKey, bp.TLSKey)
			}
			if effectiveBP == nil {
				t.Errorf("%s: exact desktop profile %q unexpectedly downgraded to aliased TLS profile", tc.name, bp.Name)
			}

			// Verify zero version drift across TLSClientKey, ext/tls UA/Sec-CH-UA, and root BrowserProfile UA/Sec-CH-UA.
			if gotVer := extractTLSKeyVersion(resolved.TLSClientKey); gotVer != wantMajor {
				t.Errorf("%s: profile %q TLS key version = %q, want %q", tc.name, bp.Name, gotVer, wantMajor)
			}
			wantUAToken := "Chrome/" + wantMajor + ".0.0.0"
			if !strings.Contains(bp.UA, wantUAToken) {
				t.Errorf("%s: profile %q root UA %q missing %q", tc.name, bp.Name, bp.UA, wantUAToken)
			}
			if !strings.Contains(resolved.UserAgent, wantUAToken) {
				t.Errorf("%s: profile %q ext/tls UA %q missing %q", tc.name, bp.Name, resolved.UserAgent, wantUAToken)
			}
			wantSecCHUA, _ := anansi.ChromiumSecCHUA("Google Chrome", wantMajor, bp.Version)
			if got := bp.Headers["Sec-Ch-Ua"]; got != wantSecCHUA {
				t.Errorf("%s: profile %q root Sec-Ch-Ua = %q, want %q", tc.name, bp.Name, got, wantSecCHUA)
			}
			if got := resolved.DefaultHeaders.Get("Sec-Ch-Ua"); got != wantSecCHUA {
				t.Errorf("%s: profile %q ext/tls Sec-Ch-Ua = %q, want %q", tc.name, bp.Name, got, wantSecCHUA)
			}
		}
	}

	for _, osName := range []string{"windows", "macos", "linux"} {
		for _, major := range []string{"144", "146", "150"} {
			name := "chrome_" + major + "_" + osName
			if !seenModernDesktop[name] {
				t.Errorf("expected modern desktop Chrome profile %q to be produced by ProfilePicker", name)
			}
		}
	}
}

func TestSSOTHeaderOrderAndDocumentPriorityConsistency(t *testing.T) {
	for _, p := range BuiltinProfiles() {
		switch p.Browser {
		case "chrome":
			if !slices.Equal(p.HeaderOrder, anansi.ChromeHeaderOrder()) {
				t.Errorf("profile %q HeaderOrder = %v, want anansi.ChromeHeaderOrder() %v", p.Name, p.HeaderOrder, anansi.ChromeHeaderOrder())
			}
			if got := p.DefaultHeaders.Get("Priority"); got != "u=0, i" {
				t.Errorf("profile %q DefaultHeaders Priority = %q, want u=0, i", p.Name, got)
			}
		case "firefox":
			if !slices.Equal(p.HeaderOrder, anansi.FirefoxHeaderOrder()) {
				t.Errorf("profile %q HeaderOrder = %v, want anansi.FirefoxHeaderOrder() %v", p.Name, p.HeaderOrder, anansi.FirefoxHeaderOrder())
			}
			if got := p.DefaultHeaders.Get("Priority"); got != "u=0, i" {
				t.Errorf("profile %q DefaultHeaders Priority = %q, want u=0, i", p.Name, got)
			}
		case "safari":
			if !slices.Equal(p.HeaderOrder, anansi.SafariHeaderOrder()) {
				t.Errorf("profile %q HeaderOrder = %v, want anansi.SafariHeaderOrder() %v", p.Name, p.HeaderOrder, anansi.SafariHeaderOrder())
			}
			if got := p.DefaultHeaders.Get("Priority"); got != "u=0, i" {
				t.Errorf("profile %q DefaultHeaders Priority = %q, want u=0, i", p.Name, got)
			}
		default:
			continue
		}
		prioIdx := slices.Index(p.HeaderOrder, "priority")
		if prioIdx == -1 {
			t.Errorf("profile %q missing priority slot in HeaderOrder: %v", p.Name, p.HeaderOrder)
			continue
		}
		for _, slot := range []string{"origin", "content-type", "content-length"} {
			idx := slices.Index(p.HeaderOrder, slot)
			if idx == -1 || idx >= prioIdx {
				t.Errorf("profile %q expected %q (idx=%d) before priority (idx=%d) in %v", p.Name, slot, idx, prioIdx, p.HeaderOrder)
			}
		}
	}
}
