package selector

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/internal/ringcache"
	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/encoding/japanese"
	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/encoding/traditionalchinese"
	"golang.org/x/text/encoding/unicode"
)

func mustEncode(t *testing.T, enc encoding.Encoding, s string) []byte {
	t.Helper()
	b, err := enc.NewEncoder().Bytes([]byte(s))
	if err != nil {
		t.Fatalf("encode %q: %v", s, err)
	}
	return b
}

func TestCharsetDecoding_GBKAndGB18030(t *testing.T) {
	t.Run("GBK via HTTP Content-Type header", func(t *testing.T) {
		src := `<!doctype html><html><head><title>中文标题</title></head><body><p class="msg">你好，世界！测试GBK编码。</p></body></html>`
		raw := mustEncode(t, simplifiedchinese.GBK, src)
		resp := &anansi.Response{
			URL:     "https://example.cn/news/1",
			Headers: http.Header{"Content-Type": []string{"text/html; charset=gbk"}},
			Body:    raw,
		}
		doc := New(resp)
		if got := doc.Encoding(); got != "gbk" {
			t.Fatalf("Encoding() = %q, want %q", got, "gbk")
		}
		if got := doc.CSS("title").First(); got != "中文标题" {
			t.Fatalf("CSS(title) = %q, want %q", got, "中文标题")
		}
		if got := doc.CSS("p.msg").First(); got != "你好，世界！测试GBK编码。" {
			t.Fatalf("CSS(p.msg) = %q, want %q", got, "你好，世界！测试GBK编码。")
		}
		if got := string(doc.Bytes()); got != src {
			t.Fatalf("Bytes() mismatch:\ngot:  %q\nwant: %q", got, src)
		}
		if !bytes.Equal(doc.RawBytes(), raw) {
			t.Fatalf("RawBytes() should equal original raw bytes")
		}
	})

	t.Run("GBK via HTML meta charset without header", func(t *testing.T) {
		src := `<html><head><meta charset="gbk"><title>爬虫框架</title></head><body><h1>安南西蜘蛛</h1></body></html>`
		raw := mustEncode(t, simplifiedchinese.GBK, src)
		doc := NewFromBytes(raw, "https://example.cn/", nil)
		if got := doc.Encoding(); got != "gbk" {
			t.Fatalf("Encoding() = %q, want %q", got, "gbk")
		}
		if got := doc.CSS("h1").First(); got != "安南西蜘蛛" {
			t.Fatalf("CSS(h1) = %q, want %q", got, "安南西蜘蛛")
		}
	})

	t.Run("GB2312 via meta http-equiv content-type", func(t *testing.T) {
		src := `<html><head><meta http-equiv="Content-Type" content="text/html; charset=gb2312"></head><body><div>财经新闻报道</div></body></html>`
		raw := mustEncode(t, simplifiedchinese.GBK, src)
		doc := NewFromBytes(raw, "https://example.cn/", nil)
		if got := doc.Encoding(); got != "gb2312" {
			t.Fatalf("Encoding() = %q, want %q", got, "gb2312")
		}
		if got := doc.CSS("div").First(); got != "财经新闻报道" {
			t.Fatalf("CSS(div) = %q, want %q", got, "财经新闻报道")
		}
	})

	t.Run("GB18030 via header including 4-byte character", func(t *testing.T) {
		// U+20BB7 (𠮷) is a 4-byte GB18030 sequence not present in GBK.
		src := `<html><body><p>扩展汉字：𠮷，欧元：€，中文正常</p></body></html>`
		raw := mustEncode(t, simplifiedchinese.GB18030, src)
		doc := NewFromBytes(raw, "https://example.cn/", http.Header{
			"Content-Type": []string{"text/html; charset=GB18030"},
		})
		if got := doc.Encoding(); got != "gb18030" {
			t.Fatalf("Encoding() = %q, want %q", got, "gb18030")
		}
		if got := doc.CSS("p").First(); got != "扩展汉字：𠮷，欧元：€，中文正常" {
			t.Fatalf("CSS(p) = %q, want %q", got, "扩展汉字：𠮷，欧元：€，中文正常")
		}
	})

	t.Run("GBK/GB18030 via sniff without header or meta", func(t *testing.T) {
		src := `<html><head><title>无头部中文页面</title></head><body><p>中华人民共和国北京市海淀区中关村软件园欢迎您！</p></body></html>`
		raw := mustEncode(t, simplifiedchinese.GB18030, src)
		doc := NewFromBytes(raw, "https://example.cn/", nil)
		if got := doc.Encoding(); got != "gb18030" && got != "gbk" {
			t.Fatalf("Encoding() = %q, want gb18030 or gbk", got)
		}
		if got := doc.CSS("title").First(); got != "无头部中文页面" {
			t.Fatalf("CSS(title) = %q, want %q", got, "无头部中文页面")
		}
		if got := doc.CSS("p").First(); got != "中华人民共和国北京市海淀区中关村软件园欢迎您！" {
			t.Fatalf("CSS(p) = %q", got)
		}
	})
}

func TestCharsetDecoding_OtherEncodingsAndPrecedence(t *testing.T) {
	t.Run("Big5 via header", func(t *testing.T) {
		src := `<html><body><h1>繁體中文測試頁面</h1></body></html>`
		raw := mustEncode(t, traditionalchinese.Big5, src)
		doc := NewFromBytes(raw, "", http.Header{"Content-Type": []string{"text/html; charset=big5"}})
		if got := doc.Encoding(); got != "big5" {
			t.Fatalf("Encoding() = %q, want big5", got)
		}
		if got := doc.CSS("h1").First(); got != "繁體中文測試頁面" {
			t.Fatalf("CSS(h1) = %q", got)
		}
	})

	t.Run("Shift-JIS via sniff without header or meta", func(t *testing.T) {
		src := `<html><body><p>こんにちは世界、これはシフトJISのテストです。</p></body></html>`
		raw := mustEncode(t, japanese.ShiftJIS, src)
		doc := NewFromBytes(raw, "", nil)
		if got := doc.Encoding(); got != "shift_jis" {
			t.Fatalf("Encoding() = %q, want shift_jis", got)
		}
		if got := doc.CSS("p").First(); got != "こんにちは世界、これはシフトJISのテストです。" {
			t.Fatalf("CSS(p) = %q", got)
		}
	})

	t.Run("Windows-1252 and ISO-8859-1", func(t *testing.T) {
		src := `<p>Café naïve — €100</p>`
		raw := mustEncode(t, charmap.Windows1252, src)
		doc := NewFromBytes(raw, "", http.Header{"Content-Type": []string{"text/html; charset=windows-1252"}})
		if got := doc.Encoding(); got != "windows-1252" {
			t.Fatalf("Encoding() = %q, want windows-1252", got)
		}
		if got := doc.CSS("p").First(); got != "Café naïve — €100" {
			t.Fatalf("CSS(p) = %q", got)
		}

		// Sniff without header should fall back to windows-1252 via DetermineEncoding.
		sniffDoc := NewFromBytes(raw, "", nil)
		if got := sniffDoc.CSS("p").First(); got != "Café naïve — €100" {
			t.Fatalf("sniffed CSS(p) = %q", got)
		}

		// ISO-8859-1 header
		isoRaw := mustEncode(t, charmap.ISO8859_1, `<p>Café résumé</p>`)
		isoDoc := NewFromBytes(isoRaw, "", http.Header{"Content-Type": []string{"text/html; charset=iso-8859-1"}})
		if got := isoDoc.Encoding(); got != "iso-8859-1" {
			t.Fatalf("Encoding() = %q, want iso-8859-1", got)
		}
		if got := isoDoc.CSS("p").First(); got != "Café résumé" {
			t.Fatalf("iso CSS(p) = %q", got)
		}
	})

	t.Run("Priority: WithEncoding > Content-Type > meta > BOM", func(t *testing.T) {
		src := `<html><head><meta charset="utf-8"></head><body><p>优先级测试</p></body></html>`
		raw := mustEncode(t, simplifiedchinese.GBK, src)

		// Header says iso-8859-1 (wrong), meta says utf-8 (wrong), WithEncoding("gbk") wins!
		doc := NewFromBytes(
			raw,
			"",
			http.Header{"Content-Type": []string{"text/html; charset=iso-8859-1"}},
			WithEncoding("gbk"),
		)
		if got := doc.Encoding(); got != "gbk" {
			t.Fatalf("Encoding() = %q, want gbk", got)
		}
		if got := doc.CSS("p").First(); got != "优先级测试" {
			t.Fatalf("CSS(p) = %q, want 优先级测试", got)
		}

		// Header says gbk, meta says utf-8 -> header wins!
		doc2 := NewFromBytes(raw, "", http.Header{"Content-Type": []string{"text/html; charset=gbk"}})
		if got := doc2.Encoding(); got != "gbk" {
			t.Fatalf("Encoding() = %q, want gbk", got)
		}
		if got := doc2.CSS("p").First(); got != "优先级测试" {
			t.Fatalf("CSS(p) = %q, want 优先级测试", got)
		}
	})

	t.Run("BOM handling UTF-8 and UTF-16LE", func(t *testing.T) {
		utf8WithBOM := append([]byte{0xEF, 0xBB, 0xBF}, []byte(`{"ok":true}`)...)
		doc := NewFromBytes(utf8WithBOM, "", nil)
		if got := doc.Encoding(); got != "utf-8" {
			t.Fatalf("Encoding() = %q, want utf-8", got)
		}
		if got := doc.Text(); got != `{"ok":true}` {
			t.Fatalf("Text() = %q, BOM should be stripped", got)
		}
		if !doc.JSON("ok").Bool() {
			t.Fatalf("JSON(ok) should be true after stripping BOM")
		}

		utf16LE := mustEncode(t, unicode.UTF16(unicode.LittleEndian, unicode.UseBOM), `<p>UTF16你好</p>`)
		doc16 := NewFromBytes(utf16LE, "", nil)
		if got := doc16.Encoding(); got != "utf-16le" {
			t.Fatalf("Encoding() = %q, want utf-16le", got)
		}
		if got := doc16.CSS("p").First(); got != "UTF16你好" {
			t.Fatalf("CSS(p) = %q", got)
		}
	})

	t.Run("Control chars stripped and NBSP normalized when requested", func(t *testing.T) {
		raw := []byte("<p>Hello\x00\x01\x08\x1f&nbsp;World&#160;\u00a0!\t\n</p>")
		doc := NewFromBytes(raw, "", nil, WithNormalizeNBSP(true))
		if strings.ContainsRune(doc.Text(), 0) {
			t.Fatalf("Text() still contains NUL byte: %q", doc.Text())
		}
		if got := doc.CSS("p").First(); got != "Hello World  !\t\n" {
			t.Fatalf("CSS(p) = %q, want %q", got, "Hello World  !\t\n")
		}
		xp, err := doc.XPath("//p")
		if err != nil {
			t.Fatalf("XPath err: %v", err)
		}
		if got := xp.First(); got != "Hello World  !\t\n" {
			t.Fatalf("XPath(//p) = %q, want %q", got, "Hello World  !\t\n")
		}
	})

	t.Run("Bounded max decode bytes", func(t *testing.T) {
		raw := bytes.Repeat([]byte("a"), 1024)
		doc := NewFromBytes(raw, "", nil, WithMaxDecodeBytes(128))
		if len(doc.Text()) != 128 {
			t.Fatalf("len(Text()) = %d, want 128", len(doc.Text()))
		}

		// Multi-byte bounded decode (GBK -> UTF-8 expands 2 bytes to 3 bytes).
		gbkRaw := mustEncode(t, simplifiedchinese.GBK, strings.Repeat("中", 200))
		doc2 := NewFromBytes(gbkRaw, "", http.Header{"Content-Type": []string{"text/plain; charset=gbk"}}, WithMaxDecodeBytes(91))
		if len(doc2.Text()) > 91 {
			t.Fatalf("len(Text()) = %d, want <= 91", len(doc2.Text()))
		}
		if !utf8.ValidString(doc2.Text()) {
			t.Fatalf("bounded multi-byte decode should remain valid UTF-8")
		}
	})
}

func TestCSSSelection(t *testing.T) {
	htmlBody := `
	<html>
	  <body>
	    <h1 class="title">Anansi Spider</h1>
	    <ul id="items">
	      <li data-id="1"><a href="/item/1">First</a></li>
	      <li data-id="2"><a href="item/2">Second</a></li>
	      <li data-id="3"><a href="//cdn.example.com/item/3">Third</a></li>
	      <li data-id="4"><a href="mailto:hi@example.com">Mail</a></li>
	    </ul>
	    <div class="rich"><span>Hello <b>Go</b></span></div>
	  </body>
	</html>`

	resp := &anansi.Response{
		Request: &anansi.Request{URL: "https://example.com/blog/index.html"},
		Body:    []byte(htmlBody),
	}
	doc := New(resp)

	if got := doc.BaseURL(); got != "https://example.com/blog/index.html" {
		t.Fatalf("BaseURL() = %q, want fallback to resp.Request.URL", got)
	}

	if got := doc.CSS("h1.title").First(); got != "Anansi Spider" {
		t.Fatalf("First() = %q", got)
	}
	if got := doc.CSS("#items li").Count(); got != 4 {
		t.Fatalf("Count() = %d, want 4", got)
	}
	if got := doc.CSS("#items li a").All(); !slices.Equal(got, []string{"First", "Second", "Third", "Mail"}) {
		t.Fatalf("All() = %v", got)
	}
	if got := doc.CSS("#items li a").First(); got != "First" {
		t.Fatalf("First() on multi-match = %q, want First", got)
	}
	if v, ok := doc.CSS("#items li").Attr("data-id"); !ok || v != "1" {
		t.Fatalf("Attr(data-id) = (%q, %v), want (1, true)", v, ok)
	}
	if _, ok := doc.CSS("#items li").Attr("missing"); ok {
		t.Fatalf("Attr(missing) should return false")
	}
	if got := doc.CSS("#items li").Attrs("data-id"); !slices.Equal(got, []string{"1", "2", "3", "4"}) {
		t.Fatalf("Attrs(data-id) = %v", got)
	}
	innerHTML, err := doc.CSS("div.rich").HTML()
	if err != nil {
		t.Fatalf("HTML() err: %v", err)
	}
	if innerHTML != "<span>Hello <b>Go</b></span>" {
		t.Fatalf("HTML() = %q", innerHTML)
	}

	var eachTexts []string
	doc.CSS("#items li").Each(func(i int, s Selection) {
		eachTexts = append(eachTexts, s.CSS("a").First())
	})
	if !slices.Equal(eachTexts, []string{"First", "Second", "Third", "Mail"}) {
		t.Fatalf("Each() collected = %v", eachTexts)
	}

	wantLinks := []string{
		"https://example.com/item/1",
		"https://example.com/blog/item/2",
		"https://cdn.example.com/item/3",
		"mailto:hi@example.com",
	}
	if got := doc.CSS("#items a").Links(); !slices.Equal(got, wantLinks) {
		t.Fatalf("CSS(#items a).Links() = %v, want %v", got, wantLinks)
	}
	if got := doc.CSS("#items").Links(); !slices.Equal(got, wantLinks) {
		t.Fatalf("CSS(#items).Links() = %v, want %v", got, wantLinks)
	}

	// Empty and invalid CSS selector safety.
	if got := doc.CSS(".does-not-exist").Count(); got != 0 {
		t.Fatalf("missing selector Count() = %d, want 0", got)
	}
	if got := doc.CSS("div[[[invalid").Count(); got != 0 {
		t.Fatalf("invalid selector Count() = %d, want 0", got)
	}

	// Nil Response and zero Selection safety.
	nilDoc := New(nil)
	if nilDoc.Text() != "" || nilDoc.CSS("a").Count() != 0 || nilDoc.Bytes() != nil {
		t.Fatalf("nil response document should be empty and safe")
	}
}

func TestXPath(t *testing.T) {
	htmlBody := `
	<html>
	  <body>
	    <article data-slug="go-127">
	      <h2>Go 1.27</h2>
	      <a href="/a" title="Alpha">A</a>
	      <a href="/b" title="Beta">B</a>
	      <a href="/c">C</a>
	    </article>
	  </body>
	</html>`

	doc := NewFromBytes([]byte(htmlBody), "https://example.com", nil)

	h2, err := doc.XPath("//article/h2")
	if err != nil {
		t.Fatalf("XPath err: %v", err)
	}
	if h2.Count() != 1 || h2.First() != "Go 1.27" {
		t.Fatalf("h2 = (%d, %q)", h2.Count(), h2.First())
	}

	links, err := doc.XPath("//article/a")
	if err != nil {
		t.Fatalf("XPath links err: %v", err)
	}
	if links.Count() != 3 {
		t.Fatalf("links.Count() = %d, want 3", links.Count())
	}
	if got := links.All(); !slices.Equal(got, []string{"A", "B", "C"}) {
		t.Fatalf("links.All() = %v", got)
	}
	if v, ok := links.Attr("href"); !ok || v != "/a" {
		t.Fatalf("links.Attr(href) = (%q, %v)", v, ok)
	}
	if got := links.Attrs("title"); !slices.Equal(got, []string{"Alpha", "Beta"}) {
		t.Fatalf("links.Attrs(title) = %v, want [Alpha Beta]", got)
	}

	// Attribute XPath query.
	hrefs, err := doc.XPath("//article/a/@href")
	if err != nil {
		t.Fatalf("XPath @href err: %v", err)
	}
	if got := hrefs.All(); !slices.Equal(got, []string{"/a", "/b", "/c"}) {
		t.Fatalf("hrefs.All() = %v", got)
	}

	// Invalid XPath expression returns error without panicking.
	if _, err := doc.XPath("///[[[invalid"); err == nil {
		t.Fatalf("expected error for invalid XPath expression")
	}
}

func TestJSONQueries(t *testing.T) {
	jsonBody := `{
		"meta": {"page": 2, "total": 42, "source": "中文源"},
		"items": [
			{"id": 101, "name": "Alpha", "price": 9},
			{"id": 102, "name": "Beta", "price": 25},
			{"id": 103, "name": "Gamma", "price": 50}
		]
	}`

	// Test GBK-encoded JSON decoded automatically before gjson querying.
	gbkJSON := mustEncode(t, simplifiedchinese.GBK, jsonBody)
	doc := NewFromBytes(gbkJSON, "", http.Header{
		"Content-Type": []string{"application/json; charset=gbk"},
	})

	if got := doc.JSONString("meta.source"); got != "中文源" {
		t.Fatalf("JSONString(meta.source) = %q, want 中文源", got)
	}
	if got := doc.JSONInt("meta.total"); got != 42 {
		t.Fatalf("JSONInt(meta.total) = %d, want 42", got)
	}
	arr := doc.JSONArray("items")
	if len(arr) != 3 {
		t.Fatalf("len(JSONArray(items)) = %d, want 3", len(arr))
	}
	if got := doc.JSON("items.#(price>10)#.name").Raw; got != `["Beta","Gamma"]` {
		t.Fatalf("nested gjson filter = %q", got)
	}
}

func TestRegex(t *testing.T) {
	doc := NewFromBytes([]byte("order=1001, order=2002, order=3003"), "", nil)

	all, err := doc.Re(`order=\d+`)
	if err != nil {
		t.Fatalf("Re err: %v", err)
	}
	if !slices.Equal(all, []string{"order=1001", "order=2002", "order=3003"}) {
		t.Fatalf("Re() = %v", all)
	}

	first, ok, err := doc.ReFirst(`order=\d+`)
	if err != nil || !ok || first != "order=1001" {
		t.Fatalf("ReFirst() = (%q, %v, %v)", first, ok, err)
	}

	_, ok, err = doc.ReFirst(`missing=\d+`)
	if err != nil || ok {
		t.Fatalf("ReFirst(missing) = (%v, %v), want (false, nil)", ok, err)
	}

	if _, err := doc.Re(`[invalid`); err == nil {
		t.Fatalf("expected error for invalid regex")
	}
	if _, _, err := doc.ReFirst(`[invalid`); err == nil {
		t.Fatalf("expected error for invalid regex in ReFirst")
	}
}

func TestRegexCacheBounded(t *testing.T) {
	doc := NewFromBytes([]byte("item-0 item-500 item-799"), "", nil)

	const totalPatterns = maxRegexCacheSize + 300
	for i := range totalPatterns {
		pattern := fmt.Sprintf(`item-%d\b`, i)
		if _, _, err := doc.ReFirst(pattern); err != nil {
			t.Fatalf("ReFirst(%q) err: %v", pattern, err)
		}
		if n := regexCache.Len(); n > maxRegexCacheSize {
			t.Fatalf("regexCache.Len() = %d after %d patterns, exceeds bound %d", n, i+1, maxRegexCacheSize)
		}
	}
	if got := regexCache.Len(); got != maxRegexCacheSize {
		t.Fatalf("regexCache.Len() = %d, want %d", got, maxRegexCacheSize)
	}

	// Evicted early pattern still compiles cleanly on demand and keeps cache bounded.
	m, ok, err := doc.ReFirst(`item-0\b`)
	if err != nil || !ok || m != "item-0" {
		t.Fatalf("ReFirst(evicted pattern) = (%q, %v, %v), want (item-0, true, nil)", m, ok, err)
	}
	if got := regexCache.Len(); got != maxRegexCacheSize {
		t.Fatalf("regexCache.Len() after re-insert = %d, want %d", got, maxRegexCacheSize)
	}

	// Concurrent stress test on an isolated small cache under -race.
	c := ringcache.New[*regexp.Regexp](32)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 200 {
				pat := fmt.Sprintf(`g%d-p%d`, id, i)
				re, err := compileRegexWithCache(c, pat)
				if err != nil {
					t.Errorf("compileRegexWithCache(%q): %v", pat, err)
					return
				}
				if !re.MatchString(pat) {
					t.Errorf("compiled regex %q failed to match itself", pat)
				}
				if n := c.Len(); n > 32 {
					t.Errorf("isolated cache len = %d, exceeds 32", n)
				}
			}
		}(g)
	}
	wg.Wait()
	if got := c.Len(); got > 32 {
		t.Fatalf("final isolated cache len = %d, want <= 32", got)
	}
}

func TestCharsetDecoding_CJKSniffLargeBoundary(t *testing.T) {
	t.Run("GBK >16KiB split mid-character at sample boundary", func(t *testing.T) {
		// 15-byte ASCII prefix ("<html><body><p>") ensures byte 16384 falls on an
		// odd offset inside the 2-byte GBK run (15 + 2*8184 + 1 = 16384).
		bodyText := strings.Repeat("中文测试新闻内容", 1125) // 9,000 GBK chars = 18,000 bytes
		src := "<html><body><p>" + bodyText + "</p></body></html>"
		raw := mustEncode(t, simplifiedchinese.GBK, src)
		if len(raw) <= heuristicSniffLimit {
			t.Fatalf("expected raw len > %d, got %d", heuristicSniffLimit, len(raw))
		}
		doc := NewFromBytes(raw, "https://example.cn/", nil)
		if got := doc.Encoding(); got != "gb18030" && got != "gbk" {
			t.Fatalf("Encoding() = %q, want gb18030 or gbk", got)
		}
		if got := doc.CSS("p").First(); got != bodyText {
			t.Fatalf("CSS(p) mismatch (len=%d vs want=%d); prefix=%q", len(got), len(bodyText), got[:min(60, len(got))])
		}
	})

	t.Run("GB18030 >16KiB with 4-byte characters across all 4 boundary alignments", func(t *testing.T) {
		// Test prefixes of lengths 15..18 so 4-byte GB18030 sequences split at
		// every possible offset (1, 2, 3, 0 bytes) across byte 16384.
		unit := "中𠮷文𠮷" // mix of 2-byte and 4-byte GB18030 chars (12 bytes per unit)
		bodyText := strings.Repeat(unit, 1500)
		for pad := range 4 {
			prefix := "<html><body><p>" + strings.Repeat("a", pad)
			src := prefix + bodyText + "</p></body></html>"
			raw := mustEncode(t, simplifiedchinese.GB18030, src)
			if len(raw) <= heuristicSniffLimit {
				t.Fatalf("pad=%d: expected raw len > %d, got %d", pad, heuristicSniffLimit, len(raw))
			}
			doc := NewFromBytes(raw, "https://example.cn/", nil)
			if got := doc.Encoding(); got != "gb18030" {
				t.Fatalf("pad=%d: Encoding() = %q, want gb18030", pad, got)
			}
			want := strings.Repeat("a", pad) + bodyText
			if got := doc.CSS("p").First(); got != want {
				t.Fatalf("pad=%d: CSS(p) mismatch (len=%d vs want=%d)", pad, len(got), len(want))
			}
		}
	})

	t.Run("Big5 >16KiB split mid-character at sample boundary", func(t *testing.T) {
		bodyText := strings.Repeat("繁體中文測試新聞內容網頁", 750) // 9,000 Big5 chars = 18,000 bytes
		src := "<html><body><p>" + bodyText + "</p></body></html>"
		raw := mustEncode(t, traditionalchinese.Big5, src)
		if len(raw) <= heuristicSniffLimit {
			t.Fatalf("expected raw len > %d, got %d", heuristicSniffLimit, len(raw))
		}
		doc := NewFromBytes(raw, "https://example.tw/", nil)
		if got := doc.Encoding(); got != "big5" {
			t.Fatalf("Encoding() = %q, want big5", got)
		}
		if got := doc.CSS("p").First(); got != bodyText {
			t.Fatalf("CSS(p) mismatch (len=%d vs want=%d)", len(got), len(bodyText))
		}
	})

	t.Run("Shift-JIS >16KiB split mid-character at sample boundary", func(t *testing.T) {
		bodyText := strings.Repeat("こんにちは世界テスト文字列日本語", 563) // >9,000 Shift-JIS chars
		src := "<html><body><p>" + bodyText + "</p></body></html>"
		raw := mustEncode(t, japanese.ShiftJIS, src)
		if len(raw) <= heuristicSniffLimit {
			t.Fatalf("expected raw len > %d, got %d", heuristicSniffLimit, len(raw))
		}
		doc := NewFromBytes(raw, "https://example.jp/", nil)
		if got := doc.Encoding(); got != "shift_jis" {
			t.Fatalf("Encoding() = %q, want shift_jis", got)
		}
		if got := doc.CSS("p").First(); got != bodyText {
			t.Fatalf("CSS(p) mismatch (len=%d vs want=%d)", len(got), len(bodyText))
		}
	})
}

func TestCharsetDecoding_UTF16GenericAndBOMTruncation(t *testing.T) {
	t.Run("Generic utf-16 header and WithEncoding honor UTF-16BE and UTF-16LE BOMs", func(t *testing.T) {
		src := `<p>UTF-16通用编码测试：Hello世界</p>`
		bePayload := mustEncode(t, unicode.UTF16(unicode.BigEndian, unicode.UseBOM), src)
		lePayload := mustEncode(t, unicode.UTF16(unicode.LittleEndian, unicode.UseBOM), src)
		leNoBOM := mustEncode(t, unicode.UTF16(unicode.LittleEndian, unicode.IgnoreBOM), src)

		if !bytes.HasPrefix(bePayload, utf16BEBOM) {
			t.Fatalf("expected BE BOM prefix FE FF")
		}
		if !bytes.HasPrefix(lePayload, utf16LEBOM) {
			t.Fatalf("expected LE BOM prefix FF FE")
		}

		cases := []struct {
			name    string
			raw     []byte
			headers http.Header
			opts    []Option
		}{
			{
				name:    "Content-Type charset=utf-16 with BE BOM",
				raw:     bePayload,
				headers: http.Header{"Content-Type": []string{"text/html; charset=utf-16"}},
			},
			{
				name:    "Content-Type charset=utf-16 with LE BOM",
				raw:     lePayload,
				headers: http.Header{"Content-Type": []string{"text/html; charset=utf-16"}},
			},
			{
				name: "WithEncoding(utf-16) with BE BOM",
				raw:  bePayload,
				opts: []Option{WithEncoding("utf-16")},
			},
			{
				name: "WithEncoding(utf-16) with LE BOM",
				raw:  lePayload,
				opts: []Option{WithEncoding("utf-16")},
			},
			{
				name:    "Content-Type charset=utf-16 without BOM defaults to LE",
				raw:     leNoBOM,
				headers: http.Header{"Content-Type": []string{"text/html; charset=utf-16"}},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				doc := NewFromBytes(tc.raw, "", tc.headers, tc.opts...)
				if got := doc.Encoding(); got != "utf-16" {
					t.Fatalf("Encoding() = %q, want utf-16", got)
				}
				if got := doc.CSS("p").First(); got != "UTF-16通用编码测试：Hello世界" {
					t.Fatalf("CSS(p) = %q, want %q", got, "UTF-16通用编码测试：Hello世界")
				}
				if strings.HasPrefix(doc.Text(), "\uFEFF") {
					t.Fatalf("decoded Text() should not start with BOM: %q", doc.Text())
				}
			})
		}
	})

	t.Run("UTF-8 BOM payload truncated mid-rune at WithMaxDecodeBytes remains valid UTF-8", func(t *testing.T) {
		// EF BB BF + 3-byte UTF-8 runes ("中文测试").
		utf8BOMPayload := append(append([]byte(nil), utf8BOM...), []byte("中文测试")...)
		for _, limit := range []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11} {
			doc := NewFromBytes(utf8BOMPayload, "", nil, WithMaxDecodeBytes(limit))
			txt := doc.Text()
			if !utf8.ValidString(txt) {
				t.Fatalf("UTF-8 BOM limit=%d: output %x is invalid UTF-8", limit, []byte(txt))
			}
			if int64(len(txt)) > limit {
				t.Fatalf("UTF-8 BOM limit=%d: len(Text())=%d exceeds limit", limit, len(txt))
			}
			if strings.HasPrefix(txt, "\uFEFF") {
				t.Fatalf("UTF-8 BOM limit=%d: BOM was not stripped", limit)
			}
		}

		// Also exercise the transform-decoder path where decoded output starts with
		// a UTF-8 BOM (EF BB BF) AND hits maxBytes mid-rune: UTF-16LE carrying an
		// explicit U+FEFF code point after the initial BOM.
		withInnerBOM := mustEncode(t, unicode.UTF16(unicode.LittleEndian, unicode.UseBOM), "\uFEFF中文测试")
		for _, limit := range []int64{4, 5, 7, 8} {
			doc := NewFromBytes(withInnerBOM, "", http.Header{"Content-Type": []string{"text/plain; charset=utf-16"}}, WithMaxDecodeBytes(limit))
			txt := doc.Text()
			if !utf8.ValidString(txt) {
				t.Fatalf("transform BOM limit=%d: output %x is invalid UTF-8", limit, []byte(txt))
			}
			if int64(len(txt)) > limit {
				t.Fatalf("transform BOM limit=%d: len(Text())=%d exceeds limit", limit, len(txt))
			}
			if strings.HasPrefix(txt, "\uFEFF") {
				t.Fatalf("transform BOM limit=%d: decoded BOM was not stripped", limit)
			}
		}
	})
}

func TestMakeAbsoluteLinks(t *testing.T) {
	base := "https://example.com/dir/page.html"
	input := strings.Join([]string{
		`<!doctype html>`,
		`<html><head>`,
		`<link rel="stylesheet" href="/css/main.css">`,
		`<link rel="icon" href="//cdn.example.com/favicon.ico">`,
		`<script src="../js/app.js"></script>`,
		`<script>var fake = '<a href="/inside-script">no</a>';</script>`,
		`</head><body>`,
		`<!-- <a href="/inside-comment">commented</a> -->`,
		`<a href="/abs-path">abs</a>`,
		`<a href="rel.html?x=1&amp;y=2">rel</a>`,
		`<a href="../up.html">up</a>`,
		`<a href="//cdn.example.com/dl.zip">scheme-rel</a>`,
		`<a href="#section">anchor</a>`,
		`<a href="mailto:test@example.com">mail</a>`,
		`<a href="javascript:void(0)">js</a>`,
		`<a href="tel:+1234567">tel</a>`,
		`<a href="data:text/plain;base64,SGVsbG8=">data</a>`,
		`<a href="http://[::1:bad">malformed</a>`,
		`<a href="https://other.org/keep">keep</a>`,
		`<a href="">empty</a>`,
		`<IMG SRC="images/logo.png" alt="Logo"/>`,
		`<A HREF="/upper">upper</A>`,
		`</body></html>`,
	}, "\n")

	rewritten := MakeAbsoluteLinks(input, base)

	mustContain := []string{
		`href="https://example.com/css/main.css"`,
		`href="https://cdn.example.com/favicon.ico"`,
		`src="https://example.com/js/app.js"`,
		`var fake = '<a href="/inside-script">no</a>';`,
		`<!-- <a href="/inside-comment">commented</a> -->`,
		`href="https://example.com/abs-path"`,
		`href="https://example.com/dir/rel.html?x=1&amp;y=2"`,
		`href="https://example.com/up.html"`,
		`href="https://cdn.example.com/dl.zip"`,
		`href="#section"`,
		`href="mailto:test@example.com"`,
		`href="javascript:void(0)"`,
		`href="tel:+1234567"`,
		`href="data:text/plain;base64,SGVsbG8="`,
		`href="http://[::1:bad"`,
		`href="https://other.org/keep"`,
		`href=""`,
		`src="https://example.com/dir/images/logo.png"`,
		`href="https://example.com/upper"`,
	}
	for _, want := range mustContain {
		if !strings.Contains(rewritten, want) {
			t.Errorf("MakeAbsoluteLinks missing expected substring %q\nfull output:\n%s", want, rewritten)
		}
	}

	// Verify WithMakeAbsoluteLinks(true) integrates with Document parsing.
	doc := NewFromBytes([]byte(`<a href="/docs/guide">Guide</a><img src="pic.png">`), base, nil, WithMakeAbsoluteLinks(true))
	if href, ok := doc.CSS("a").Attr("href"); !ok || href != "https://example.com/docs/guide" {
		t.Fatalf("Document WithMakeAbsoluteLinks CSS a[href] = (%q, %v)", href, ok)
	}
	if src, ok := doc.CSS("img").Attr("src"); !ok || src != "https://example.com/dir/pic.png" {
		t.Fatalf("Document WithMakeAbsoluteLinks CSS img[src] = (%q, %v)", src, ok)
	}
	xp, err := doc.XPath("//img/@src")
	if err != nil {
		t.Fatalf("XPath err: %v", err)
	}
	if got := xp.First(); got != "https://example.com/dir/pic.png" {
		t.Fatalf("Document WithMakeAbsoluteLinks XPath img/@src = %q", got)
	}

	// Invalid/empty base URL returns input unchanged.
	if got := MakeAbsoluteLinks(`<a href="/x">x</a>`, "not-a-valid-base"); got != `<a href="/x">x</a>` {
		t.Fatalf("invalid base should leave HTML unchanged, got %q", got)
	}
}

func TestBaseHrefResolution(t *testing.T) {
	t.Run("Absolute base href in MakeAbsoluteLinks and Document", func(t *testing.T) {
		rawHTML := `<!doctype html><html><head><base href="https://cdn.example.com/v2/"><link rel="stylesheet" href="css/app.css"></head><body><a href="docs/start.html">Start</a><a href="/root.html">Root</a><img src="img/logo.png"></body></html>`
		pageURL := "https://example.com/old/page.html"

		rewritten := MakeAbsoluteLinks(rawHTML, pageURL)
		for _, want := range []string{
			`href="https://cdn.example.com/v2/css/app.css"`,
			`href="https://cdn.example.com/v2/docs/start.html"`,
			`href="https://cdn.example.com/root.html"`,
			`src="https://cdn.example.com/v2/img/logo.png"`,
		} {
			if !strings.Contains(rewritten, want) {
				t.Errorf("MakeAbsoluteLinks missing %q\ngot: %s", want, rewritten)
			}
		}

		// Document without WithMakeAbsoluteLinks resolves Selection.Links() via <base href>.
		doc := NewFromBytes([]byte(rawHTML), pageURL, nil)
		if got := doc.BaseURL(); got != "https://cdn.example.com/v2/" {
			t.Fatalf("doc.BaseURL() = %q, want https://cdn.example.com/v2/", got)
		}
		wantLinks := []string{
			"https://cdn.example.com/v2/docs/start.html",
			"https://cdn.example.com/root.html",
		}
		if got := doc.CSS("body a").Links(); !slices.Equal(got, wantLinks) {
			t.Fatalf("Selection.Links() = %v, want %v", got, wantLinks)
		}

		// Document with WithMakeAbsoluteLinks(true) rewrites links via <base href>.
		docAbs := NewFromBytes([]byte(rawHTML), pageURL, nil, WithMakeAbsoluteLinks(true))
		if href, ok := docAbs.CSS("link").Attr("href"); !ok || href != "https://cdn.example.com/v2/css/app.css" {
			t.Fatalf("WithMakeAbsoluteLinks link[href] = (%q, %v)", href, ok)
		}
		if src, ok := docAbs.CSS("img").Attr("src"); !ok || src != "https://cdn.example.com/v2/img/logo.png" {
			t.Fatalf("WithMakeAbsoluteLinks img[src] = (%q, %v)", src, ok)
		}
	})

	t.Run("Relative base href resolved against page baseURL", func(t *testing.T) {
		rawHTML := `<html><head><base href="/subdir/"></head><body><a href="item.html">Item</a><script src="app.js"></script></body></html>`
		pageURL := "https://example.com/other/section/index.html"

		rewritten := MakeAbsoluteLinks(rawHTML, pageURL)
		if !strings.Contains(rewritten, `href="https://example.com/subdir/item.html"`) {
			t.Fatalf("MakeAbsoluteLinks relative <base> failed for <a>: %s", rewritten)
		}
		if !strings.Contains(rewritten, `src="https://example.com/subdir/app.js"`) {
			t.Fatalf("MakeAbsoluteLinks relative <base> failed for <script>: %s", rewritten)
		}

		doc := NewFromBytes([]byte(rawHTML), pageURL, nil)
		if got := doc.BaseURL(); got != "https://example.com/subdir/" {
			t.Fatalf("doc.BaseURL() = %q, want https://example.com/subdir/", got)
		}
		if got := doc.CSS("a").Links(); !slices.Equal(got, []string{"https://example.com/subdir/item.html"}) {
			t.Fatalf("Selection.Links() = %v", got)
		}
	})

	t.Run("Multiple base tags: first href attribute wins, comments and templates ignored", func(t *testing.T) {
		rawHTML := `<html><head>` +
			`<!-- <base href="https://comment.example.com/"> -->` +
			`<template><base href="https://template.example.com/"></template>` +
			`<base target="_blank">` +
			`<base href="https://first-valid.example.com/v1/">` +
			`<base href="https://second.example.com/v2/">` +
			`</head><body><a href="guide.html">Guide</a></body></html>`
		pageURL := "https://example.com/index.html"

		rewritten := MakeAbsoluteLinks(rawHTML, pageURL)
		if !strings.Contains(rewritten, `href="https://first-valid.example.com/v1/guide.html"`) {
			t.Fatalf("expected first <base href> to win, got: %s", rewritten)
		}

		doc := NewFromBytes([]byte(rawHTML), pageURL, nil)
		if got := doc.CSS("a").Links(); !slices.Equal(got, []string{"https://first-valid.example.com/v1/guide.html"}) {
			t.Fatalf("Selection.Links() = %v", got)
		}
	})

	t.Run("Empty or invalid first base href blocks second base hijack", func(t *testing.T) {
		pageURL := "https://example.com/dir/start.html"
		cases := []struct {
			name string
			html string
		}{
			{
				name: "empty first base href",
				html: `<html><head><base href=""></head><body><base href="https://evil.example/"><a href="page.html">P</a></body></html>`,
			},
			{
				name: "fragment first base href",
				html: `<html><head><base href="#top"></head><body><base href="https://evil.example/"><a href="page.html">P</a></body></html>`,
			},
			{
				name: "malformed first base href",
				html: `<html><head><base href="http://[::1:bad"></head><body><base href="https://evil.example/"><a href="page.html">P</a></body></html>`,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				doc := NewFromBytes([]byte(tc.html), pageURL, nil)
				if got := doc.BaseURL(); got != pageURL {
					t.Fatalf("BaseURL() = %q, want %q", got, pageURL)
				}
				if got := doc.CSS("a").Links(); !slices.Equal(got, []string{"https://example.com/dir/page.html"}) {
					t.Fatalf("Links() = %v, want [https://example.com/dir/page.html]", got)
				}
			})
		}
	})

	t.Run("Non-HTTP(S) schemes rejected in base href", func(t *testing.T) {
		pageURL := "https://example.com/dir/start.html"
		for _, badBase := range []string{
			"file:///etc/",
			"javascript:alert(1)",
			"data:text/html,hi",
			"ftp://files.example.com/pub/",
		} {
			rawHTML := fmt.Sprintf(`<html><head><base href=%q></head><body><a href="passwd">Link</a></body></html>`, badBase)
			doc := NewFromBytes([]byte(rawHTML), pageURL, nil)
			if got := doc.BaseURL(); got != pageURL {
				t.Fatalf("base=%q: BaseURL() = %q, want %q", badBase, got, pageURL)
			}
			if got := doc.CSS("a").Links(); !slices.Equal(got, []string{"https://example.com/dir/passwd"}) {
				t.Fatalf("base=%q: Links() = %v, want [https://example.com/dir/passwd]", badBase, got)
			}
		}
	})

	t.Run("Hostless base href does not corrupt URLs", func(t *testing.T) {
		pageURL := "https://example.com/dir/start.html"

		// Same-scheme hostless reference resolves relative to fallback without losing host.
		docRel := NewFromBytes([]byte(`<html><head><base href="https:sub/page.html"></head><body><a href="/login">Login</a><a href="next.html">Next</a></body></html>`), pageURL, nil)
		if got := docRel.CSS("a").Links(); !slices.Equal(got, []string{
			"https://example.com/login",
			"https://example.com/dir/sub/next.html",
		}) {
			t.Fatalf("https:sub Links() = %v", got)
		}

		// Empty-authority base hrefs ("http://", "https:///broken") fall back to page URL.
		for _, bad := range []string{"http://", "https://", "https:///broken", "http:other/page.html"} {
			rawHTML := fmt.Sprintf(`<html><head><base href=%q></head><body><a href="/login">Login</a></body></html>`, bad)
			doc := NewFromBytes([]byte(rawHTML), pageURL, nil)
			if got := doc.CSS("a").Links(); !slices.Equal(got, []string{"https://example.com/login"}) {
				t.Fatalf("base=%q Links() = %v, want [https://example.com/login]", bad, got)
			}
		}
	})

	t.Run("Link before base in head uses document base href", func(t *testing.T) {
		rawHTML := `<html><head><link rel="stylesheet" href="theme.css"><base href="https://cdn.example.com/assets/"></head><body><a href="home.html">Home</a></body></html>`
		pageURL := "https://example.com/page.html"

		rewritten := MakeAbsoluteLinks(rawHTML, pageURL)
		if !strings.Contains(rewritten, `href="https://cdn.example.com/assets/theme.css"`) {
			t.Fatalf("<link> before <base> should resolve against <base>, got: %s", rewritten)
		}
		if !strings.Contains(rewritten, `href="https://cdn.example.com/assets/home.html"`) {
			t.Fatalf("<a> after <base> should resolve against <base>, got: %s", rewritten)
		}

		doc := NewFromBytes([]byte(rawHTML), pageURL, nil)
		if got := doc.CSS("head link").Links(); !slices.Equal(got, []string{"https://cdn.example.com/assets/theme.css"}) {
			t.Fatalf("Selection.Links() on <link> before <base> = %v", got)
		}
	})

	t.Run("WithBaseURL explicit override takes precedence over document base href", func(t *testing.T) {
		rawHTML := `<html><head><base href="https://cdn.example.com/v2/"><link rel="stylesheet" href="app.css"></head><body><a href="item.html">Item</a></body></html>`
		pageURL := "https://example.com/page.html"
		override := "https://override.example.com/custom/"

		doc := NewFromBytes([]byte(rawHTML), pageURL, nil, WithBaseURL(override))
		if got := doc.BaseURL(); got != override {
			t.Fatalf("doc.BaseURL() = %q, want %q", got, override)
		}
		if got := doc.CSS("a").Links(); !slices.Equal(got, []string{"https://override.example.com/custom/item.html"}) {
			t.Fatalf("Selection.Links() with WithBaseURL = %v", got)
		}

		docAbs := NewFromBytes([]byte(rawHTML), pageURL, nil, WithBaseURL(override), WithMakeAbsoluteLinks(true))
		if href, ok := docAbs.CSS("link").Attr("href"); !ok || href != "https://override.example.com/custom/app.css" {
			t.Fatalf("WithBaseURL + WithMakeAbsoluteLinks link[href] = (%q, %v)", href, ok)
		}
		if href, ok := docAbs.CSS("a").Attr("href"); !ok || href != "https://override.example.com/custom/item.html" {
			t.Fatalf("WithBaseURL + WithMakeAbsoluteLinks a[href] = (%q, %v)", href, ok)
		}
	})

	t.Run("Absolute base href works even when fallback baseURL is empty", func(t *testing.T) {
		rawHTML := `<html><head><base href="https://cdn.example.com/v2/"></head><body><a href="docs.html">Docs</a></body></html>`
		rewritten := MakeAbsoluteLinks(rawHTML, "")
		if !strings.Contains(rewritten, `href="https://cdn.example.com/v2/docs.html"`) {
			t.Fatalf("MakeAbsoluteLinks with empty baseURL and absolute <base> failed: %s", rewritten)
		}
		doc := NewFromBytes([]byte(rawHTML), "", nil)
		if got := doc.CSS("a").Links(); !slices.Equal(got, []string{"https://cdn.example.com/v2/docs.html"}) {
			t.Fatalf("Selection.Links() with empty baseURL and absolute <base> = %v", got)
		}
	})
}

func TestCharsetDecoding_MetaUTF16MapsToUTF8AndBOMPrecedence(t *testing.T) {
	cases := []struct {
		name string
		html string
	}{
		{
			name: "meta charset utf-16",
			html: `<!doctype html><html><head><meta charset="utf-16"></head><body><h1>Hello World</h1></body></html>`,
		},
		{
			name: "meta charset utf-16le",
			html: `<!doctype html><html><head><meta charset="utf-16le"></head><body><h1>Hello World</h1></body></html>`,
		},
		{
			name: "meta charset utf-16be",
			html: `<!doctype html><html><head><meta charset="utf-16be"></head><body><h1>Hello World</h1></body></html>`,
		},
		{
			name: "meta http-equiv utf-16",
			html: `<!doctype html><html><head><meta http-equiv="Content-Type" content="text/html; charset=utf-16"></head><body><h1>Hello World</h1></body></html>`,
		},
		{
			name: "xml encoding utf-16",
			html: `<?xml version="1.0" encoding="utf-16"?><html><body><h1>Hello World</h1></body></html>`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			doc := NewFromBytes([]byte(tc.html), "https://example.com/", nil)
			if got := doc.Encoding(); got != "utf-8" {
				t.Fatalf("Encoding() = %q, want utf-8", got)
			}
			if got := doc.CSS("h1").First(); got != "Hello World" {
				t.Fatalf("CSS(h1) = %q, want Hello World", got)
			}
		})
	}

	// UTF-8 BOM takes precedence over conflicting <meta charset>.
	utf8BOMWithWrongMeta := append(append([]byte(nil), utf8BOM...), []byte(`<html><head><meta charset="gbk"></head><body><h1>UTF8你好</h1></body></html>`)...)
	doc := NewFromBytes(utf8BOMWithWrongMeta, "https://example.com/", nil)
	if got := doc.Encoding(); got != "utf-8" {
		t.Fatalf("BOM precedence Encoding() = %q, want utf-8", got)
	}
	if got := doc.CSS("h1").First(); got != "UTF8你好" {
		t.Fatalf("BOM precedence CSS(h1) = %q, want UTF8你好", got)
	}
}

func TestNormalizeNBSPDoesNotCorruptJSONOrScript(t *testing.T) {
	// JSON literal HTML entities must remain intact; actual U+00A0 is normalized.
	jsonPayload := []byte("{\"snippet\":\"a&nbsp;b\",\"dec\":\"x&#160;y\",\"hex\":\"p&#xA0;q\",\"raw\":\"m\u00a0n\"}")
	jsonDoc := NewFromBytes(jsonPayload, "", nil, WithNormalizeNBSP(true))
	if got := jsonDoc.JSONString("snippet"); got != "a&nbsp;b" {
		t.Fatalf("JSONString(snippet) = %q, want a&nbsp;b", got)
	}
	if got := jsonDoc.JSONString("dec"); got != "x&#160;y" {
		t.Fatalf("JSONString(dec) = %q, want x&#160;y", got)
	}
	if got := jsonDoc.JSONString("hex"); got != "p&#xA0;q" {
		t.Fatalf("JSONString(hex) = %q, want p&#xA0;q", got)
	}
	if got := jsonDoc.JSONString("raw"); got != "m n" {
		t.Fatalf("JSONString(raw) = %q, want 'm n'", got)
	}

	// <script> literals must not have &nbsp;/&#160; mutated, while HTML text nodes normalize.
	htmlPayload := []byte(`<html><body><script>var s = "a&nbsp;b&#160;c";</script><p>Hello&nbsp;World&#160;!</p></body></html>`)
	htmlDoc := NewFromBytes(htmlPayload, "", nil, WithNormalizeNBSP(true))
	if got := htmlDoc.CSS("script").First(); got != `var s = "a&nbsp;b&#160;c";` {
		t.Fatalf("script literal corrupted: %q", got)
	}
	if got := htmlDoc.CSS("p").First(); got != "Hello World !" {
		t.Fatalf("CSS(p) = %q, want 'Hello World !'", got)
	}
	xp, err := htmlDoc.XPath("//p")
	if err != nil {
		t.Fatalf("XPath err: %v", err)
	}
	if got := xp.First(); got != "Hello World !" {
		t.Fatalf("XPath(//p) = %q, want 'Hello World !'", got)
	}
}

type trackingReadCloser struct {
	r          io.Reader
	err        error
	closeCalls atomic.Int32
}

func (t *trackingReadCloser) Read(p []byte) (int, error) {
	if t.err != nil {
		return 0, t.err
	}
	return t.r.Read(p)
}

func (t *trackingReadCloser) Close() error {
	t.closeCalls.Add(1)
	return nil
}

func TestNewReadsBodyStreamLazilyBoundedAndSafe(t *testing.T) {
	t.Run("UTF-8 and GBK BodyStream decoded lazily and closed once", func(t *testing.T) {
		gbkHTML := mustEncode(t, simplifiedchinese.GBK, `<html><body><h1>流式解析</h1><a href="/next">下一页</a></body></html>`)
		rc := &trackingReadCloser{r: bytes.NewReader(gbkHTML)}
		resp := &anansi.Response{
			URL:        "https://example.cn/stream",
			Headers:    http.Header{"Content-Type": []string{"text/html; charset=gbk"}},
			BodyStream: rc,
		}

		doc := New(resp)
		// Lazy: stream must not be closed before first read.
		if rc.closeCalls.Load() != 0 {
			t.Fatalf("expected lazy stream read, closeCalls=%d", rc.closeCalls.Load())
		}

		// Concurrent access under -race reads & closes stream exactly once.
		var wg sync.WaitGroup
		for range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if got := doc.CSS("h1").First(); got != "流式解析" {
					t.Errorf("CSS(h1) = %q, want 流式解析", got)
				}
				if got := doc.Encoding(); got != "gbk" {
					t.Errorf("Encoding() = %q, want gbk", got)
				}
				if !bytes.Equal(doc.RawBytes(), gbkHTML) {
					t.Errorf("RawBytes() mismatch")
				}
			}()
		}
		wg.Wait()

		if rc.closeCalls.Load() != 1 {
			t.Fatalf("closeCalls = %d, want 1", rc.closeCalls.Load())
		}
		if err := doc.DecodeErr(); err != nil {
			t.Fatalf("DecodeErr() = %v, want nil", err)
		}
	})

	t.Run("BodyStream bounded by WithMaxDecodeBytes", func(t *testing.T) {
		big := bytes.Repeat([]byte("a"), 4096)
		rc := &trackingReadCloser{r: bytes.NewReader(big)}
		doc := New(&anansi.Response{BodyStream: rc}, WithMaxDecodeBytes(128))
		if len(doc.Text()) != 128 {
			t.Fatalf("len(Text()) = %d, want 128", len(doc.Text()))
		}
		if rc.closeCalls.Load() != 1 {
			t.Fatalf("closeCalls = %d, want 1", rc.closeCalls.Load())
		}
	})

	t.Run("BodyStream read error surfaced via DecodeErr and closed", func(t *testing.T) {
		boom := errors.New("stream reset")
		rc := &trackingReadCloser{err: boom}
		doc := New(&anansi.Response{BodyStream: rc})
		if !errors.Is(doc.DecodeErr(), boom) {
			t.Fatalf("DecodeErr() = %v, want %v", doc.DecodeErr(), boom)
		}
		if doc.Text() != "" || doc.CSS("a").Count() != 0 {
			t.Fatalf("errored stream document should return empty safe results")
		}
		if rc.closeCalls.Load() != 1 {
			t.Fatalf("closeCalls = %d, want 1", rc.closeCalls.Load())
		}
	})
}

func TestLazyOnceAndConcurrency(t *testing.T) {
	htmlBody := `<html><head><title>并发测试</title></head><body><a href="/next">下一页</a><p>内容</p></body></html>`
	raw := mustEncode(t, simplifiedchinese.GBK, htmlBody)

	rc := &trackingReadCloser{r: bytes.NewReader(raw)}
	resp := &anansi.Response{
		URL:        "https://example.cn/p/1",
		Headers:    http.Header{"Content-Type": []string{"text/html; charset=gbk"}},
		BodyStream: rc,
	}
	doc := New(resp)

	// Before any access, nothing has been decoded, read, or parsed.
	if rc.closeCalls.Load() != 0 || doc.cssDoc != nil || doc.xpathRoot != nil || doc.text != "" {
		t.Fatalf("expected lazy zero work before access")
	}

	// CSS() triggers decode + CSS parse only — neither XPath nor eager Text() should run.
	if got := doc.CSS("title").First(); got != "并发测试" {
		t.Fatalf("CSS(title) = %q", got)
	}
	if rc.closeCalls.Load() != 1 || doc.cssDoc == nil || doc.xpathRoot != nil || doc.text != "" {
		t.Fatalf("after CSS(): closeCalls=%d cssDoc=%v xpathRoot=%v textLen=%d",
			rc.closeCalls.Load(), doc.cssDoc != nil, doc.xpathRoot != nil, len(doc.text))
	}
	firstCSSDoc := doc.cssDoc

	// Hammer concurrently from 64 goroutines across all accessors under -race.
	const workers = 64
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(id int) {
			defer wg.Done()
			<-start
			if doc.Encoding() != "gbk" {
				t.Errorf("worker %d: Encoding() = %q", id, doc.Encoding())
			}
			if got := doc.Text(); !strings.Contains(got, "并发测试") {
				t.Errorf("worker %d: Text() = %q", id, got)
			}
			if got := doc.CSS("title").First(); got != "并发测试" {
				t.Errorf("worker %d: CSS(title) = %q", id, got)
			}
			if links := doc.CSS("a").Links(); len(links) != 1 || links[0] != "https://example.cn/next" {
				t.Errorf("worker %d: Links() = %v", id, links)
			}
			xp, err := doc.XPath("//p")
			if err != nil || xp.First() != "内容" {
				t.Errorf("worker %d: XPath(//p) = (%q, %v)", id, xp.First(), err)
			}
			if m, ok, err := doc.ReFirst(`并发测试`); err != nil || !ok || m != "并发测试" {
				t.Errorf("worker %d: ReFirst = (%q, %v, %v)", id, m, ok, err)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	// Verify exact parse-at-most-once & single close via resp.Close().
	if doc.cssDoc != firstCSSDoc || doc.xpathRoot == nil {
		t.Fatalf("expected stable parsed DOM pointers across concurrent readers")
	}
	if err := resp.Close(); err != nil {
		t.Fatalf("resp.Close() after selector read failed: %v", err)
	}
	if rc.closeCalls.Load() != 1 {
		t.Fatalf("closeCalls = %d, want 1 (selector must close stream via resp.Close)", rc.closeCalls.Load())
	}
}

var benchHTML = func() string {
	var b strings.Builder
	b.WriteString(`<!doctype html><html><head><title>Bench Page</title><link rel="stylesheet" href="/static/app.css"><script src="/static/app.js"></script></head><body><ul class="list">`)
	for range 50 {
		b.WriteString(`<li class="item"><a href="/articles/123">Article Title</a><img src="/img/thumb.jpg" alt="t"><span class="price">99</span></li>`)
	}
	b.WriteString(`</ul></body></html>`)
	return b.String()
}()

var benchJSON = `{"meta":{"page":1,"total":100},"items":[{"id":1,"name":"Alpha","tags":["go","crawler"],"price":19},{"id":2,"name":"Beta","tags":["spider"],"price":49},{"id":3,"name":"Gamma","tags":["fast"],"price":99}]}`

func BenchmarkCSS(b *testing.B) {
	doc := NewFromBytes([]byte(benchHTML), "https://example.com/list", nil)
	// Warm lazy parse once, then benchmark repeated CSS queries.
	_ = doc.CSS("li.item a").Count()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		sel := doc.CSS("li.item a")
		if sel.Count() != 50 {
			b.Fatalf("unexpected count: %d", sel.Count())
		}
	}
}

func BenchmarkXPath(b *testing.B) {
	doc := NewFromBytes([]byte(benchHTML), "https://example.com/list", nil)
	_, _ = doc.XPath("//li[@class='item']/a")
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		res, err := doc.XPath("//li[@class='item']/a")
		if err != nil || res.Count() != 50 {
			b.Fatalf("unexpected result: count=%d err=%v", res.Count(), err)
		}
	}
}

func BenchmarkJSON(b *testing.B) {
	doc := NewFromBytes([]byte(benchJSON), "", nil)
	_ = doc.Text()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if got := doc.JSONString("items.2.name"); got != "Gamma" {
			b.Fatalf("unexpected value: %q", got)
		}
	}
}

func BenchmarkMakeAbsoluteLinks(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out := MakeAbsoluteLinks(benchHTML, "https://example.com/list/index.html")
		if len(out) == 0 {
			b.Fatal("empty output")
		}
	}
}

func BenchmarkDecodeGBK(b *testing.B) {
	src := strings.Repeat("<p>安南西高性能分布式爬虫框架测试数据</p>", 100)
	raw, err := simplifiedchinese.GBK.NewEncoder().Bytes([]byte(src))
	if err != nil {
		b.Fatal(err)
	}
	hdr := http.Header{"Content-Type": []string{"text/html; charset=gbk"}}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		doc := NewFromBytes(raw, "", hdr)
		if len(doc.Text()) == 0 {
			b.Fatal("empty decoded text")
		}
	}
}
