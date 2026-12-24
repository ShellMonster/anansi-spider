package selector

import (
	"bytes"
	"net/http"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

func FuzzSelectorDecode(f *testing.F) {
	f.Add([]byte("<!doctype html><html><head><meta charset=\"utf-8\"></head><body>Hello 世界\u00a0</body></html>"), "text/html; charset=utf-8")
	f.Add([]byte{0xEF, 0xBB, 0xBF, '<', 'p', '>', 'h', 'i', '<', '/', 'p', '>'}, "text/html")
	f.Add([]byte{0xFF, 0xFE, '<', 0x00, 'p', 0x00, '>', 0x00, 'A', 0x00, '<', 0x00, '/', 0x00, 'p', 0x00, '>', 0x00}, "")
	f.Add([]byte{0xFE, 0xFF, 0x00, '<', 0x00, 'p', 0x00, '>', 0x00, 'B'}, "")
	f.Add([]byte{0xB2, 0xE2, 0xCA, 0xD4, 0x00, 0x07, 'x'}, "text/html")
	f.Add([]byte(`<html><head><meta charset="utf-16"></head><body>UTF8 truth 世界</body></html>`), "text/html")
	f.Add([]byte("0000\xa4A0000000"), "\xbfChArset=")
	f.Add([]byte("<?xml\xbfEnCoDiNg=\"utf-8\"?><p>ok</p>"), "")
	f.Add([]byte{}, "")

	const maxDecode = 64 << 10

	f.Fuzz(func(t *testing.T, raw []byte, contentType string) {
		if len(raw) > maxDecode || len(contentType) > 256 {
			return
		}
		var hdr http.Header
		if contentType != "" {
			hdr = http.Header{"Content-Type": {contentType}}
		}

		doc1 := NewFromBytes(raw, "https://example.com/", hdr, WithMaxDecodeBytes(maxDecode))
		doc2 := NewFromBytes(raw, "https://example.com/", hdr, WithMaxDecodeBytes(maxDecode))

		text1 := doc1.Text()
		text2 := doc2.Text()
		enc1 := doc1.Encoding()
		enc2 := doc2.Encoding()

		// Determinism.
		if text1 != text2 || enc1 != enc2 {
			t.Fatalf("nondeterministic decode: enc=(%q,%q) len=(%d,%d)", enc1, enc2, len(text1), len(text2))
		}

		// Valid UTF-8 invariant.
		if !utf8.ValidString(text1) {
			t.Fatalf("decoded text is not valid UTF-8 (enc=%q)", enc1)
		}

		// MaxDecodeBytes bound invariant.
		if int64(len(text1)) > maxDecode {
			t.Fatalf("decoded len %d exceeds maxDecode %d", len(text1), maxDecode)
		}

		// Default stripControlChars invariant: no NUL or invalid C0 control bytes remain.
		for i := 0; i < len(text1); i++ {
			if isInvalidControlByte(text1[i]) {
				t.Fatalf("invalid control byte 0x%02x survived decoding (enc=%q)", text1[i], enc1)
			}
		}

		// BOM precedence invariant when no HTTP Content-Type header charset is present.
		if contentType == "" && len(raw) >= 2 {
			switch {
			case bytes.HasPrefix(raw, utf8BOM):
				if enc1 != "utf-8" {
					t.Fatalf("UTF-8 BOM overridden without HTTP charset: got enc=%q", enc1)
				}
			case bytes.HasPrefix(raw, utf16BEBOM):
				if enc1 != "utf-16be" {
					t.Fatalf("UTF-16BE BOM overridden without HTTP charset: got enc=%q", enc1)
				}
			case bytes.HasPrefix(raw, utf16LEBOM):
				if enc1 != "utf-16le" {
					t.Fatalf("UTF-16LE BOM overridden without HTTP charset: got enc=%q", enc1)
				}
			}
		}

		// WithNormalizeNBSP must remove all U+00A0 runes.
		normDoc := NewFromBytes(raw, "https://example.com/", hdr, WithMaxDecodeBytes(maxDecode), WithNormalizeNBSP(true))
		if strings.Contains(normDoc.Text(), "\u00a0") {
			t.Fatalf("WithNormalizeNBSP(true) left U+00A0 in decoded text")
		}

		// SEL-01: WithMakeAbsoluteLinks(true) MUST still honor WithMaxDecodeBytes.
		absDoc := NewFromBytes(raw, "https://example.com/dir/page.html", hdr, WithMaxDecodeBytes(maxDecode), WithMakeAbsoluteLinks(true))
		absText := absDoc.Text()
		if int64(len(absText)) > maxDecode {
			t.Fatalf("WithMakeAbsoluteLinks(true) len %d exceeds maxDecode %d", len(absText), maxDecode)
		}
		if !utf8.ValidString(absText) {
			t.Fatalf("WithMakeAbsoluteLinks(true) output is not valid UTF-8")
		}
	})
}

func FuzzMakeAbsoluteLinks(f *testing.F) {
	f.Add("https://trusted.example.com/dir/page.html", "javascript:alert(1)", "sub/item")
	f.Add("https://trusted.example.com/dir/page.html", "file:///etc/", "passwd")
	f.Add("https://trusted.example.com/dir/page.html", "data:text/html,evil", "/api/v1")
	f.Add("https://trusted.example.com/dir/page.html", "", "/rel")
	f.Add("https://trusted.example.com/dir/page.html", "https://cdn.example.com/root/", "a.png")
	f.Add("not-a-url", "https://example.com/", "../x")

	f.Fuzz(func(t *testing.T, baseURL, baseHref, linkHref string) {
		if len(baseURL) > 512 || len(baseHref) > 512 || len(linkHref) > 512 {
			return
		}
		htmlDoc := `<!doctype html><html><head><base href="` + baseHref + `"></head><body><a href="` + linkHref + `">link</a></body></html>`

		out1 := MakeAbsoluteLinks(htmlDoc, baseURL)
		out2 := MakeAbsoluteLinks(htmlDoc, baseURL)
		if out1 != out2 {
			t.Fatalf("MakeAbsoluteLinks nondeterministic")
		}

		// Security invariant: non-HTTP(S) <base href> schemes MUST NEVER hijack link resolution.
		const trustedBase = "https://trusted.example.com/dir/index.html"
		for _, evilScheme := range []string{"javascript:", "data:", "file:"} {
			evilBase := evilScheme + strings.ReplaceAll(baseHref, `"`, "")
			evilHTML := `<!doctype html><html><head><base href="` + evilBase + `"></head><body><a href="safe/path">ok</a></body></html>`
			doc := NewFromBytes([]byte(evilHTML), trustedBase, nil, WithMakeAbsoluteLinks(true))
			links := doc.CSS("a").Links()
			for _, lnk := range links {
				lower := strings.ToLower(lnk)
				if strings.HasPrefix(lower, "javascript:") || strings.HasPrefix(lower, "data:") || strings.HasPrefix(lower, "file:") {
					t.Fatalf("non-HTTP(S) <base href=%q> hijacked relative link to %q", evilBase, lnk)
				}
			}
			if len(links) == 1 && links[0] != "https://trusted.example.com/dir/safe/path" {
				t.Fatalf("non-HTTP(S) <base href=%q> resolved safe/path to %q, want https://trusted.example.com/dir/safe/path", evilBase, links[0])
			}
		}
	})
}

func FuzzSelectorCSSAndXPath(f *testing.F) {
	f.Add(`<!doctype html><html><body><div class="card"><a href="/a">One</a><p>Two</p></div></body></html>`, "div.card a", "//div[@class='card']/a")
	f.Add(`<html><body><ul><li>1</li><li>2</li></ul></body></html>`, "li", "//li/text()")
	f.Add(`<p>broken <b>tags`, "p > b", "//p//b")
	f.Add("", "", "")

	f.Fuzz(func(t *testing.T, htmlBody, cssQuery, xpathExpr string) {
		if len(htmlBody) > 32<<10 || len(cssQuery) > 512 || len(xpathExpr) > 512 {
			return
		}
		doc := NewFromBytes([]byte(htmlBody), "https://example.com/", nil)

		css1 := doc.CSS(cssQuery).All()
		css2 := doc.CSS(cssQuery).All()
		if !slices.Equal(css1, css2) {
			t.Fatalf("CSS(%q) nondeterministic: %v vs %v", cssQuery, css1, css2)
		}

		links1 := doc.CSS(cssQuery).Links()
		links2 := doc.CSS(cssQuery).Links()
		if !slices.Equal(links1, links2) {
			t.Fatalf("CSS(%q).Links() nondeterministic: %v vs %v", cssQuery, links1, links2)
		}

		xp1, err1 := doc.XPath(xpathExpr)
		xp2, err2 := doc.XPath(xpathExpr)
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("XPath(%q) nondeterministic error: %v vs %v", xpathExpr, err1, err2)
		}
		if err1 == nil && !slices.Equal(xp1.All(), xp2.All()) {
			t.Fatalf("XPath(%q) nondeterministic results", xpathExpr)
		}
	})
}

func FuzzDocumentMarkdownAndStructured(f *testing.F) {
	f.Add([]byte(`<!doctype html><html><head><title>Hi</title><link rel="canonical" href="/p"><meta property="og:title" content="OG"><script type="application/ld+json">{"@type":"Article"}</script></head><body><h1>Hello 世界</h1><p><a href="javascript:alert(1)">bad</a> <a href="/ok">good</a></p><table><tr><th>A</th><th>B</th></tr><tr><td>1|2</td><td>3</td></tr></table></body></html>`), 128)
	f.Add([]byte(`<pre><code class="language-go">fmt.Println("`+"```"+`")</code></pre>`), 64)
	f.Add([]byte(strings.Repeat("<div>", 512)+"leaf"+strings.Repeat("</div>", 512)), 256)
	f.Add([]byte(`<script type="application/ld+json; charset=utf-8">{broken`), 32)
	f.Add([]byte{}, 16)

	f.Fuzz(func(t *testing.T, raw []byte, rawLimit int) {
		if len(raw) > 32<<10 {
			return
		}
		limit := rawLimit
		if limit < 0 {
			limit = -limit
		}
		limit = (limit % 4096) + 1

		doc := NewFromBytes(raw, "https://example.com/dir/page.html", nil, WithMaxDecodeBytes(32<<10))

		// JSONLD determinism and syntax validity.
		ld1 := doc.JSONLD()
		ld2 := doc.JSONLD()
		if len(ld1) != len(ld2) {
			t.Fatalf("JSONLD nondeterministic count: %d vs %d", len(ld1), len(ld2))
		}
		if len(ld1) > maxJSONLDBlocks {
			t.Fatalf("JSONLD count %d exceeds cap %d", len(ld1), maxJSONLDBlocks)
		}
		for i := range ld1 {
			if !bytes.Equal(ld1[i], ld2[i]) {
				t.Fatalf("JSONLD block %d nondeterministic", i)
			}
			if !utf8.Valid(ld1[i]) {
				t.Fatalf("JSONLD block %d invalid UTF-8", i)
			}
		}

		// MetaMap determinism and boundedness.
		m1 := doc.MetaMap()
		m2 := doc.MetaMap()
		if len(m1) != len(m2) || len(m1) > maxMetaMapEntries {
			t.Fatalf("MetaMap invalid len: %d vs %d", len(m1), len(m2))
		}
		for k, v := range m1 {
			if m2[k] != v {
				t.Fatalf("MetaMap[%q] nondeterministic", k)
			}
			if !utf8.ValidString(v) {
				t.Fatalf("MetaMap[%q] invalid UTF-8", k)
			}
		}

		// Markdown determinism, byte bound, UTF-8 validity, and newline collapse.
		md1 := doc.Markdown(WithMarkdownMaxBytes(limit))
		md2 := doc.Markdown(WithMarkdownMaxBytes(limit))
		if md1 != md2 {
			t.Fatalf("Markdown nondeterministic")
		}
		if len(md1) > limit {
			t.Fatalf("Markdown len %d exceeds limit %d", len(md1), limit)
		}
		if !utf8.ValidString(md1) {
			t.Fatalf("Markdown output is not valid UTF-8")
		}
		if strings.Contains(md1, "\n\n\n") {
			t.Fatalf("Markdown contains >= 3 consecutive newlines")
		}
	})
}
