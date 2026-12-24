package selector

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

func TestDocumentMarkdown_CoreFormatting(t *testing.T) {
	htmlDoc := `<!doctype html>
<html>
<head>
  <title>Hidden Head Title</title>
  <style>.hidden { display: none; }</style>
</head>
<body>
  <script>alert("drop me");</script>
  <noscript>No JS</noscript>
  <template><p>Inert</p></template>
  <svg><text>SVG Noise</text></svg>
  <iframe src="https://ads.example.com">Frame</iframe>

  <h1>Main   Title</h1>
  <h2>Section Two</h2>
  <p>Hello <em>italic</em> and <strong>bold</strong> and <code>inline ` + "`tick`" + ` code</code>.</p>
  <p>Line one<br>Line two</p>
  <hr>
  <blockquote>
    <p>Quoted paragraph one.</p>
    <p>Quoted paragraph two.</p>
  </blockquote>
  <pre><code class="hljs language-go">
package main

func main() {
    println("` + "```" + `")
}
</code></pre>
</body>
</html>`

	doc := NewFromBytes([]byte(htmlDoc), "https://example.com/blog/post", nil)
	got := doc.Markdown()

	for _, dropped := range []string{"Hidden Head Title", "display: none", "drop me", "No JS", "Inert", "SVG Noise", "Frame"} {
		if strings.Contains(got, dropped) {
			t.Errorf("Markdown() leaked dropped content %q:\n%s", dropped, got)
		}
	}

	for _, want := range []string{
		"# Main Title",
		"## Section Two",
		"Hello *italic* and **bold** and ``inline `tick` code``.",
		"Line one\nLine two",
		"\n---\n",
		"> Quoted paragraph one.\n>\n> Quoted paragraph two.",
		"````go\npackage main\n\nfunc main() {\n    println(\"```\")\n}\n````",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Markdown() missing expected snippet:\nwant:\n%s\ngot:\n%s", want, got)
		}
	}

	if strings.Contains(got, "\n\n\n") {
		t.Errorf("Markdown() contains >= 3 consecutive newlines:\n%q", got)
	}
}

func TestDocumentMarkdown_ListsAndTables(t *testing.T) {
	htmlDoc := `<html><body>
<ul>
  <li><p>Parent A</p>
    <ul>
      <li>Child A1</li>
      <li>Child A2</li>
    </ul>
  </li>
  <li>Parent B</li>
</ul>
<ol start="3">
  <li>Third</li>
  <li>Fourth</li>
</ol>
<table>
  <thead>
    <tr><th>Name</th><th>Expr</th></tr>
  </thead>
  <tbody>
    <tr><td>Alpha</td><td>a | b</td></tr>
    <tr><td>Beta</td></tr>
  </tbody>
</table>
</body></html>`

	doc := NewFromBytes([]byte(htmlDoc), "", nil)
	got := doc.Markdown()

	wantSnippets := []string{
		"- Parent A\n  - Child A1\n  - Child A2\n- Parent B",
		"3. Third\n4. Fourth",
		"| Name | Expr |\n| --- | --- |\n| Alpha | a \\| b |\n| Beta |  |",
	}
	for _, want := range wantSnippets {
		if !strings.Contains(got, want) {
			t.Errorf("Markdown() missing expected list/table:\nwant:\n%s\ngot:\n%s", want, got)
		}
	}
}

func TestDocumentMarkdown_LinksImagesAndSchemeSafety(t *testing.T) {
	htmlDoc := `<html><body>
<p>Visit <a href="/docs/guide(v1)">the [guide]</a> and <a href="mailto:hi@example.com">email</a>.</p>
<p>Blocked: <a href="javascript:alert(1)">JS Link</a>, <a href="  JaVa\tScRiPt:void(0)">Obf JS</a>, <a href="vbscript:msgbox(1)">VB</a>, <a href="data:text/html,evil">Data</a>.</p>
<p><img src="/img/logo.png" alt="Site [Logo]"> <img src="data:image/png;base64,AAAA" alt="Fallback Alt"> <img src="javascript:evil()" alt="JS Img"></p>
</body></html>`

	doc := NewFromBytes([]byte(htmlDoc), "https://example.com/blog/index.html", nil)
	got := doc.Markdown()

	for _, want := range []string{
		`[the \[guide\]](https://example.com/docs/guide%28v1%29)`,
		`[email](mailto:hi@example.com)`,
		`Blocked: JS Link, Obf JS, VB, Data.`,
		`![Site \[Logo\]](https://example.com/img/logo.png)`,
		`Fallback Alt`,
		`JS Img`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Markdown() missing %q in:\n%s", want, got)
		}
	}
	for _, evil := range []string{"javascript:", "vbscript:", "data:text/html", "data:image/png"} {
		if strings.Contains(strings.ToLower(got), evil) {
			t.Errorf("Markdown() leaked unsafe scheme %q in:\n%s", evil, got)
		}
	}

	// Override base URL + disable links and images.
	override := doc.Markdown(WithMarkdownBaseURL("https://override.test/root/"))
	if !strings.Contains(override, "https://override.test/docs/guide%28v1%29") {
		t.Errorf("WithMarkdownBaseURL did not override base URL:\n%s", override)
	}

	noLinksNoImgs := doc.Markdown(WithMarkdownIncludeLinks(false), WithMarkdownIncludeImages(false))
	if strings.Contains(noLinksNoImgs, "](https://") || strings.Contains(noLinksNoImgs, "![") {
		t.Errorf("expected links and images disabled, got:\n%s", noLinksNoImgs)
	}
	if !strings.Contains(noLinksNoImgs, "the [guide]") {
		t.Errorf("expected anchor inner text preserved when links disabled, got:\n%s", noLinksNoImgs)
	}
}

func TestDocumentMarkdown_ChromeAndSkipSelectors(t *testing.T) {
	htmlDoc := `<html><body>
<nav><a href="/home">NavLink</a></nav>
<main>
  <h1>Article</h1>
  <div class="ad-banner">Buy Now</div>
  <div id="cookie-box">Accept Cookies</div>
  <form><button>Subscribe</button></form>
  <p>Core content here.</p>
</main>
<aside>Sidebar note</aside>
<footer>Copyright 2026</footer>
</body></html>`

	doc := NewFromBytes([]byte(htmlDoc), "https://example.com/", nil)

	// Default keeps chrome.
	withChrome := doc.Markdown()
	if !strings.Contains(withChrome, "NavLink") || !strings.Contains(withChrome, "Sidebar note") || !strings.Contains(withChrome, "Copyright 2026") {
		t.Fatalf("expected default Markdown() to retain chrome:\n%s", withChrome)
	}

	// WithMarkdownMainContentOnly(true) drops nav, aside, footer.
	mainOnly := doc.Markdown(
		WithMarkdownMainContentOnly(true),
		WithMarkdownSkipSelectors("form", ".ad-banner", "#cookie-box"),
	)
	for _, dropped := range []string{"NavLink", "Sidebar note", "Copyright 2026", "Buy Now", "Accept Cookies", "Subscribe"} {
		if strings.Contains(mainOnly, dropped) {
			t.Errorf("expected %q to be dropped, got:\n%s", dropped, mainOnly)
		}
	}
	if !strings.Contains(mainOnly, "# Article") || !strings.Contains(mainOnly, "Core content here.") {
		t.Errorf("expected core article content preserved, got:\n%s", mainOnly)
	}

	// WithMarkdownKeepChrome(false) matches WithMarkdownMainContentOnly(true).
	noChrome := doc.Markdown(WithMarkdownKeepChrome(false))
	if strings.Contains(noChrome, "NavLink") || strings.Contains(noChrome, "Copyright 2026") {
		t.Errorf("WithMarkdownKeepChrome(false) did not drop chrome:\n%s", noChrome)
	}
}

func TestDocumentMarkdown_MaxBytesUTF8BoundaryTruncation(t *testing.T) {
	// Each Chinese rune is 3 UTF-8 bytes; emoji is 4 UTF-8 bytes.
	htmlDoc := `<p>你好世界🚀🎉这是一段很长的测试文本用于验证字节截断不会破坏编码</p>`
	doc := NewFromBytes([]byte(htmlDoc), "", nil)

	for limit := 1; limit <= 40; limit++ {
		out := doc.Markdown(WithMarkdownMaxBytes(limit))
		if len(out) > limit {
			t.Fatalf("limit=%d: len(out)=%d exceeds limit (%q)", limit, len(out), out)
		}
		if !utf8.ValidString(out) {
			t.Fatalf("limit=%d: invalid UTF-8 output %x", limit, []byte(out))
		}
	}

	// Verify exact rune boundary behavior at 5 bytes ("你" = 3 bytes, "好" = 3 bytes -> only "你").
	if got := doc.Markdown(WithMarkdownMaxBytes(5)); got != "你" {
		t.Fatalf("limit=5: got %q (%d bytes), want %q", got, len(got), "你")
	}
}

func TestDocumentMarkdown_DeepAdversarialHTMLAndRaceSafety(t *testing.T) {
	const depth = 5000
	var sb strings.Builder
	sb.Grow(depth * 12)
	for range depth {
		sb.WriteString("<div>")
	}
	sb.WriteString("<p>Deep leaf</p>")
	for range depth {
		sb.WriteString("</div>")
	}
	// Also test deeply nested lists and blockquotes.
	for range 200 {
		sb.WriteString("<ul><li>")
	}
	sb.WriteString("Nested item")
	for range 200 {
		sb.WriteString("</li></ul>")
	}
	for range 100 {
		sb.WriteString("<blockquote>")
	}
	sb.WriteString("Deep quote")
	for range 100 {
		sb.WriteString("</blockquote>")
	}

	doc := NewFromBytes([]byte(sb.String()), "https://example.com/", nil)

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			md := doc.Markdown(WithMarkdownMaxBytes(8192))
			if len(md) > 8192 {
				t.Errorf("Markdown exceeded maxBytes: %d", len(md))
			}
			if !utf8.ValidString(md) {
				t.Errorf("Markdown produced invalid UTF-8")
			}
			_ = doc.JSONLD()
			_ = doc.MetaMap()
		}()
	}
	wg.Wait()
}

func TestDocumentMarkdown_NilAndEmpty(t *testing.T) {
	var nilDoc *Document
	if got := nilDoc.Markdown(); got != "" {
		t.Fatalf("nil Document.Markdown() = %q, want empty", got)
	}
	emptyDoc := NewFromBytes(nil, "", nil)
	if got := emptyDoc.Markdown(); got != "" {
		t.Fatalf("empty Document.Markdown() = %q, want empty", got)
	}
}

func TestDocumentMarkdown_BoundedTableAndHugeEscaping(t *testing.T) {
	t.Run("AdversarialLargeTable", func(t *testing.T) {
		var sb strings.Builder
		sb.Grow(2000 * 32 * 48)
		sb.WriteString("<html><body><table><tbody>")
		for r := range 2000 {
			sb.WriteString("<tr>")
			for c := range 32 {
				if r == 0 && c == 0 {
					sb.WriteString(`<td><a href="/item/0/0">Cell 0,0</a><table><tr><td>Nested1</td><td>Nested2</td></tr></table></td>`)
					continue
				}
				fmt.Fprintf(&sb, `<td><a href="/item/%d/%d">Cell %d,%d</a></td>`, r, c, r, c)
			}
			sb.WriteString("</tr>")
		}
		sb.WriteString("</tbody></table></body></html>")

		doc := NewFromBytes([]byte(sb.String()), "https://example.com/", nil)
		if _, err := doc.domRoot(); err != nil {
			t.Fatalf("domRoot: %v", err)
		}

		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		start := time.Now()
		out := doc.Markdown(
			WithMarkdownMaxBytes(1024),
			WithMarkdownBaseURL("https://cdn.example.com/root/"),
		)
		elapsed := time.Since(start)
		runtime.ReadMemStats(&after)

		if len(out) == 0 || len(out) > 1024 {
			t.Fatalf("len(out) = %d, want in (0, 1024]", len(out))
		}
		if !utf8.ValidString(out) {
			t.Fatalf("output is not valid UTF-8")
		}
		if !strings.Contains(out, "https://cdn.example.com/item/0/0") {
			t.Fatalf("expected resolved link in table output, got:\n%s", out)
		}
		allocBytes := after.TotalAlloc - before.TotalAlloc
		if allocBytes > 256<<10 {
			t.Fatalf("large table allocated %d bytes under 1024-byte cap (want <= 256 KiB)", allocBytes)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("large table took %v under 1024-byte cap (want <= 500ms)", elapsed)
		}
	})

	t.Run("NestedTableFlattenedWithinBudget", func(t *testing.T) {
		htmlDoc := `<html><body><table>
			<tr><th>Col1</th><th>Col2</th></tr>
			<tr><td>Outer <table><tr><td>Inner1</td><td>Inner2</td></tr></table></td><td>Right</td></tr>
		</table></body></html>`
		doc := NewFromBytes([]byte(htmlDoc), "", nil)
		got := doc.Markdown()
		want := "| Col1 | Col2 |\n| --- | --- |\n| Outer Inner1 Inner2 | Right |"
		if got != want {
			t.Fatalf("nested table Markdown:\ngot:\n%s\nwant:\n%s", got, want)
		}
	})

	t.Run("HugeTextHrefAltBoundedBeforeEscaping", func(t *testing.T) {
		const payloadSize = 2 << 20 // 2 MiB
		cases := []struct {
			name string
			html string
		}{
			{
				name: "HugeTextInLink",
				html: `<p><a href="https://example.com/ok">` + strings.Repeat("[\u00a0", payloadSize/3) + `</a></p>`,
			},
			{
				name: "HugeHrefWithEscapes",
				html: `<p><a href="https://example.com/` + strings.Repeat("(a)", payloadSize/3) + `">Click</a></p>`,
			},
			{
				name: "HugeImageAltAndSrc",
				html: `<p><img src="https://example.com/` + strings.Repeat("(img)", payloadSize/5) + `" alt="` + strings.Repeat("[\u00a0]", payloadSize/4) + `"></p>`,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				doc := NewFromBytes([]byte(tc.html), "https://example.com/", nil, WithNormalizeNBSP(true))
				if _, err := doc.domRoot(); err != nil {
					t.Fatalf("domRoot: %v", err)
				}

				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				out := doc.Markdown(WithMarkdownMaxBytes(256))
				runtime.ReadMemStats(&after)

				if len(out) == 0 || len(out) > 256 {
					t.Fatalf("len(out) = %d, want in (0, 256]", len(out))
				}
				if !utf8.ValidString(out) {
					t.Fatalf("output is not valid UTF-8")
				}
				allocBytes := after.TotalAlloc - before.TotalAlloc
				if allocBytes > 128<<10 {
					t.Fatalf("%s allocated %d bytes under 256-byte cap (want <= 128 KiB)", tc.name, allocBytes)
				}
			})
		}
	})
}

func TestDocumentMarkdown_CollectNodeTextStopsOnUTF8Truncation(t *testing.T) {
	htmlDoc := `<code>你好<span>世界</span>abc</code>`
	doc := NewFromBytes([]byte(htmlDoc), "", nil)

	// Direct collectNodeText checks: must stop immediately on UTF-8 truncation
	// and never splice trailing ASCII ("abc") into leftover 1-3 byte slack.
	root, err := doc.domRoot()
	if err != nil {
		t.Fatalf("domRoot: %v", err)
	}
	codeNode := findDirectChild(findBodyNode(root), "code")
	if codeNode == nil {
		t.Fatalf("missing <code> node")
	}
	if got := collectNodeText(codeNode, 5); got != "你" {
		t.Fatalf("collectNodeText(limit=5) = %q, want %q (must not splice abc)", got, "你")
	}
	if got := collectNodeText(codeNode, 7); got != "你好" {
		t.Fatalf("collectNodeText(limit=7) = %q, want %q (must not splice abc)", got, "你好")
	}

	// End-to-end Markdown truncation checks across all byte limits.
	if got := doc.Markdown(WithMarkdownMaxBytes(7)); got != "`你好" {
		t.Fatalf("Markdown(maxBytes=7) = %q, want %q", got, "`你好")
	}
	if got := doc.Markdown(WithMarkdownMaxBytes(5)); got != "`你" {
		t.Fatalf("Markdown(maxBytes=5) = %q, want %q", got, "`你")
	}
	for limit := 1; limit <= 20; limit++ {
		out := doc.Markdown(WithMarkdownMaxBytes(limit))
		if len(out) > limit {
			t.Fatalf("limit=%d: len(out)=%d exceeds limit (%q)", limit, len(out), out)
		}
		if !utf8.ValidString(out) {
			t.Fatalf("limit=%d: invalid UTF-8 output %x", limit, []byte(out))
		}
		if limit < 14 && strings.ContainsAny(out, "abc") {
			t.Fatalf("limit=%d: trailing ASCII spliced into truncated output: %q", limit, out)
		}
	}

	// Trailing sibling after truncated inline code must not splice into slack.
	siblingDoc := NewFromBytes([]byte(`<p><code>🚀🎉</code>xyz</p>`), "", nil)
	if got := siblingDoc.Markdown(WithMarkdownMaxBytes(7)); strings.Contains(got, "x") {
		t.Fatalf("sibling text spliced after truncated inline code: %q", got)
	}
}

func TestDocumentMarkdown_SkipRulesInListPreAndInlineCode(t *testing.T) {
	htmlDoc := `<html><body>
<ul>
  <li>Top item
    <ul class="submenu">
      <li>Hidden Sub 1</li>
      <li>Hidden Sub 2</li>
    </ul>
    <ul>
      <li>Visible Sub</li>
    </ul>
  </li>
</ul>
<pre><code class="language-go"><button class="copy">Copy</button>fmt.Println("ok")<script>evilPre()</script><style>.x{}</style><template>tpl</template><svg><text>svgIcon</text></svg></code></pre>
<pre><button class="copy">Copy</button>rawPre()<script>evilRaw()</script><svg><text>rawSvg</text></svg></pre>
<pre><code class="secret">TopSecretCode</code></pre>
<p>Run <code><button class="copy">Copy</button>go test<script>evilInline()</script><svg><text>inlineSvg</text></svg></code> now.</p>
</body></html>`

	doc := NewFromBytes([]byte(htmlDoc), "", nil)
	got := doc.Markdown(WithMarkdownSkipSelectors("ul.submenu", "button.copy", "code.secret"))

	for _, dropped := range []string{
		"Hidden Sub 1", "Hidden Sub 2", "Copy",
		"evilPre", ".x{}", "tpl", "svgIcon",
		"evilRaw", "rawSvg", "TopSecretCode",
		"evilInline", "inlineSvg",
	} {
		if strings.Contains(got, dropped) {
			t.Errorf("Markdown() leaked skipped content %q:\n%s", dropped, got)
		}
	}

	for _, want := range []string{
		"- Top item\n  - Visible Sub",
		"```go\nfmt.Println(\"ok\")\n```",
		"```\nrawPre()\n```",
		"Run `go test` now.",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Markdown() missing expected content:\nwant:\n%s\ngot:\n%s", want, got)
		}
	}
}

func BenchmarkDocumentMarkdown(b *testing.B) {
	var sb strings.Builder
	sb.WriteString(`<!doctype html><html><head><title>Bench Page</title>
		<link rel="canonical" href="/bench">
		<meta name="description" content="Benchmark page">
		<script type="application/ld+json">{"@context":"https://schema.org","@type":"Article","headline":"Bench"}</script>
	</head><body><nav><a href="/">Home</a></nav><main><h1>Benchmark Article</h1>`)
	for i := range 40 {
		fmt.Fprintf(&sb,
			`<section><h2>Section %d</h2><p>Paragraph with <strong>bold</strong>, <em>italic</em>, <code>code_%d</code>, and <a href="/item/%d">Item %d</a>.</p><ul><li>Bullet one</li><li>Bullet two</li></ul></section>`,
			i, i, i, i,
		)
	}
	sb.WriteString(`<table><thead><tr><th>Col A</th><th>Col B</th></tr></thead><tbody><tr><td>1</td><td>2</td></tr><tr><td>3</td><td>4</td></tr></tbody></table>`)
	sb.WriteString(`</main><footer>Footer</footer></body></html>`)

	raw := []byte(sb.String())
	// Pre-parse once to benchmark DOM -> Markdown hot path (cached tree).
	doc := NewFromBytes(raw, "https://example.com/articles/bench", nil)
	_ = doc.Markdown(WithMarkdownMainContentOnly(true))

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		out := doc.Markdown(WithMarkdownMainContentOnly(true))
		if len(out) == 0 {
			b.Fatal("empty markdown output")
		}
	}
}
