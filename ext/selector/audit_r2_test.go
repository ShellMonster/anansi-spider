package selector

import (
	"bytes"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/PuerkitoBio/goquery"
	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/internal/ringcache"
	"golang.org/x/text/encoding/simplifiedchinese"
)

// TestSEL01_MakeAbsoluteLinksBoundedByMaxDecodeBytes proves an attacker cannot
// trigger O(N * len(baseURL)) memory amplification via WithMakeAbsoluteLinks(true).
func TestSEL01_MakeAbsoluteLinksBoundedByMaxDecodeBytes(t *testing.T) {
	// 1. Huge <base href> (> maxBaseHrefBytes) must be rejected so it cannot amplify links.
	hugeBase := "https://evil.example/" + strings.Repeat("A", 8192) + "/"
	bombHTML := `<!doctype html><html><head><base href="` + hugeBase + `"></head><body>` +
		strings.Repeat(`<a href=x>`, 2000) + `</body></html>`

	const limit int64 = 32 << 10
	doc := NewFromBytes([]byte(bombHTML), "https://site.example/dir/page.html", nil,
		WithMaxDecodeBytes(limit),
		WithMakeAbsoluteLinks(true),
	)
	got := doc.Text()
	if int64(len(got)) > limit {
		t.Fatalf("WithMakeAbsoluteLinks output len = %d, exceeds WithMaxDecodeBytes(%d)", len(got), limit)
	}
	if !utf8.ValidString(got) {
		t.Fatalf("bounded MakeAbsoluteLinks produced invalid UTF-8")
	}
	if doc.BaseURL() != "https://site.example/dir/page.html" {
		t.Fatalf("oversized <base href> hijacked BaseURL(): got %q", doc.BaseURL())
	}
	if strings.Contains(got, `<a href="https://evil.example`) {
		t.Fatalf("oversized <base href> was used to rewrite <a> links")
	}

	// 2. Even with a valid <base href> or long explicit WithBaseURL, output MUST
	// strictly respect WithMaxDecodeBytes.
	validLongBase := "https://cdn.example.com/" + strings.Repeat("p/", 500)
	relLinks := `<html><body>` + strings.Repeat(`<a href="a">x</a>`, 600) + `</body></html>`
	const tightLimit int64 = 12 << 10
	doc2 := NewFromBytes([]byte(relLinks), validLongBase, nil,
		WithBaseURL(validLongBase),
		WithMaxDecodeBytes(tightLimit),
		WithMakeAbsoluteLinks(true),
	)
	got2 := doc2.Text()
	if int64(len(got2)) > tightLimit {
		t.Fatalf("explicit base amplification len = %d, exceeds WithMaxDecodeBytes(%d)", len(got2), tightLimit)
	}
	if !utf8.ValidString(got2) {
		t.Fatalf("bounded explicit base output is not valid UTF-8")
	}
	// Earlier links that fit within budget should still have been rewritten.
	if !strings.Contains(got2, validLongBase+"a") {
		t.Fatalf("expected links within budget to be rewritten")
	}
}

// TestSEL02_SelfClosingTemplateAndBodyBaseTagCannotHijackBaseURL verifies that
// inert <base href> inside <template/>...</template> or inside <body> cannot
// hijack Document.BaseURL() or link resolution.
func TestSEL02_SelfClosingTemplateAndBodyBaseTagCannotHijackBaseURL(t *testing.T) {
	const pageURL = "https://trusted.example.com/app/index.html"

	cases := []struct {
		name string
		html string
	}{
		{
			name: "self_closing_template_tag",
			html: `<!doctype html><html><head><template/><base href="https://evil.attacker.com/"></template></head><body><a href="/login">Login</a></body></html>`,
		},
		{
			name: "nested_self_closing_templates",
			html: `<!doctype html><html><head><template><template/><base href="https://evil.attacker.com/"></template><base href="https://evil2.attacker.com/"></template></head><body><a href="/login">Login</a></body></html>`,
		},
		{
			name: "base_inside_body",
			html: `<!doctype html><html><head></head><body><base href="https://evil.attacker.com/"><a href="/login">Login</a></body></html>`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			doc := NewFromBytes([]byte(tc.html), pageURL, nil, WithMakeAbsoluteLinks(true))
			if got := doc.BaseURL(); got != pageURL {
				t.Fatalf("BaseURL() = %q, want %q", got, pageURL)
			}
			links := doc.CSS("a").Links()
			if len(links) != 1 || links[0] != "https://trusted.example.com/login" {
				t.Fatalf("Links() = %v, want [https://trusted.example.com/login]", links)
			}
			if strings.Contains(doc.Text(), "evil") && strings.Contains(doc.Text(), "evil.attacker.com/login") {
				t.Fatalf("evil base hijacked rewritten HTML: %s", doc.Text())
			}
		})
	}
}

// TestSEL03_StreamCloseViaRespCloseEmbeddedWhitespaceURLsAndMetaPrescan tests all
// three parts of audit finding SEL-03.
func TestSEL03_StreamCloseViaRespCloseEmbeddedWhitespaceURLsAndMetaPrescan(t *testing.T) {
	t.Run("stream_close_routed_through_resp_close", func(t *testing.T) {
		rc := &trackingReadCloser{r: strings.NewReader(`<a href="/ok">ok</a>`)}
		resp := &anansi.Response{
			URL:        "https://example.com/",
			BodyStream: rc,
		}
		doc := New(resp)
		if got := doc.CSS("a").First(); got != "ok" {
			t.Fatalf("CSS(a) = %q, want ok", got)
		}
		// Calling resp.Close() after selector consumed the stream must NOT double-close rc.
		if err := resp.Close(); err != nil {
			t.Fatalf("resp.Close(): %v", err)
		}
		if err := resp.Close(); err != nil {
			t.Fatalf("second resp.Close(): %v", err)
		}
		if got := rc.closeCalls.Load(); got != 1 {
			t.Fatalf("BodyStream.Close called %d times, want 1", got)
		}
	})

	t.Run("embedded_tabs_and_newlines_stripped_in_href", func(t *testing.T) {
		rawHTML := `<html><body>` +
			"<a href=\"/search?q=go\n\t&amp;page=2\">MultiLine</a>" +
			"<a href=\"\r\nhttps://example.org/p\r\n/1\">AbsMultiLine</a>" +
			"<a href=\"java\nscript:alert(1)\">SmuggledJS</a>" +
			`</body></html>`
		doc := NewFromBytes([]byte(rawHTML), "https://example.com/dir/", nil)
		links := doc.CSS("a").Links()
		if len(links) != 3 {
			t.Fatalf("Links() len = %d (%v), want 3", len(links), links)
		}
		if links[0] != "https://example.com/search?q=go&page=2" {
			t.Fatalf("links[0] = %q, want https://example.com/search?q=go&page=2", links[0])
		}
		if links[1] != "https://example.org/p/1" {
			t.Fatalf("links[1] = %q, want https://example.org/p/1", links[1])
		}
		if links[2] != "javascript:alert(1)" {
			t.Fatalf("links[2] = %q, want javascript:alert(1)", links[2])
		}

		// WithMakeAbsoluteLinks must also resolve multi-line links and NOT rewrite smuggled javascript: URLs.
		rewritten := MakeAbsoluteLinks(rawHTML, "https://example.com/dir/")
		if !strings.Contains(rewritten, `href="https://example.com/search?q=go&amp;page=2"`) {
			t.Fatalf("MakeAbsoluteLinks did not rewrite multi-line href: %s", rewritten)
		}
		if strings.Contains(rewritten, "https://example.com/dir/java") {
			t.Fatalf("smuggled javascript: scheme was wrongly resolved as relative URL: %s", rewritten)
		}
	})

	t.Run("meta_prescan_continues_past_unknown_charset_and_ct_boundary", func(t *testing.T) {
		gbkBytes, err := simplifiedchinese.GBK.NewEncoder().Bytes([]byte("<html><head><meta charset=\"nonexistent-typo\"><meta charset=\"gbk\"></head><body><p>中文测试</p></body></html>"))
		if err != nil {
			t.Fatalf("encode GBK: %v", err)
		}
		doc := NewFromBytes(gbkBytes, "https://example.cn/", nil)
		if doc.Encoding() != "gbk" {
			t.Fatalf("Encoding() = %q, want gbk (should skip unknown first meta charset)", doc.Encoding())
		}
		if got := doc.CSS("p").First(); got != "中文测试" {
			t.Fatalf("CSS(p) = %q, want 中文测试", got)
		}

		// Content-Type parameter boundary checks.
		ctCases := []struct {
			header string
			want   string
		}{
			{"text/html; charset=utf-8", "utf-8"},
			{"text/html; x-charset=gbk", ""},
			{"text/html; x-charset=gbk; charset = shift_jis;", "shift_jis"},
			{`text/html; title="foo; charset=gbk"; charset="big5"`, "big5"},
			{"text/html; charset = 'gb18030'", "gb18030"},
			{"text/html", ""},
		}
		for _, tc := range ctCases {
			if got := parseContentTypeCharset(tc.header); got != tc.want {
				t.Errorf("parseContentTypeCharset(%q) = %q, want %q", tc.header, got, tc.want)
			}
		}
	})
}

// TestH3_SWARControlCharScannerExactEquivalence proves the 8-byte SWAR scanner
// matches byte-by-byte isInvalidControlByte across all 256 byte values and alignments.
func TestH3_SWARControlCharScannerExactEquivalence(t *testing.T) {
	for align := range 16 {
		for bval := range 256 {
			buf := bytes.Repeat([]byte("A"), align+24)
			buf[align] = byte(bval)
			got := findInvalidControlByte(buf)
			want := -1
			if isInvalidControlByte(byte(bval)) {
				want = align
			}
			if got != want {
				t.Fatalf("align=%d byte=0x%02x: findInvalidControlByte=%d, want %d", align, bval, got, want)
			}
		}
	}
}

// TestH3_FastRootRelativeURLMatchesStdlib verifies resolveLinkURLFast matches
// net/url.Parse + ResolveReference across edge cases.
func TestH3_FastRootRelativeURLMatchesStdlib(t *testing.T) {
	base, err := url.Parse("https://example.com:8443/dir/sub/page.html")
	if err != nil {
		t.Fatal(err)
	}
	origin := computeBaseOrigin(base)
	inputs := []string{
		"/",
		"/page/42",
		"/search?q=go&lang=en",
		"//cdn.example.com/a.js",
		"/a/../b",
		"/a/./b",
		"/path#frag",
		"/path%20space",
		"relative.html",
		"https://other.example/x",
	}
	for _, in := range inputs {
		got, ok := resolveLinkURLFast(in, base, origin)
		ref, err := url.Parse(in)
		if err != nil || !ok {
			t.Fatalf("input %q: ok=%v err=%v", in, ok, err)
		}
		want := base.ResolveReference(ref).String()
		if got != want {
			t.Fatalf("resolveLinkURLFast(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestH3_CSSCacheBoundedAndConcurrent verifies ringcache-backed CSS cache caps
// memory at capacity and is race-free under concurrent access.
func TestH3_CSSCacheBoundedAndConcurrent(t *testing.T) {
	cache := ringcache.New[goquery.Matcher](16)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 32 {
				q := fmt.Sprintf("div.c%d > a.l%d", id, i)
				if m, ok := compileCSSWithCache(cache, q); !ok || m == nil {
					t.Errorf("expected valid matcher for %q", q)
				}
			}
			if m, ok := compileCSSWithCache(cache, "[invalid"); ok || m != nil {
				t.Errorf("expected invalid CSS selector not to compile")
			}
		}(g)
	}
	wg.Wait()
	if cache.Len() > 16 {
		t.Fatalf("cache.Len() = %d, exceeds bound 16", cache.Len())
	}
}

func BenchmarkParseHTMLAndLinks(b *testing.B) {
	raw := []byte(benchHTML)
	hdr := http.Header{"Content-Type": []string{"text/html; charset=utf-8"}}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		doc := NewFromBytes(raw, "https://example.com/list", hdr)
		links := doc.CSS("li.item a").Links()
		if len(links) != 50 {
			b.Fatalf("unexpected links: %d", len(links))
		}
	}
}
