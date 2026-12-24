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
