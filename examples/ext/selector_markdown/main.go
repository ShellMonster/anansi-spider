package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/ext/selector"
)

// gbkSnippet builds a valid GBK-encoded HTML document without extra dependencies:
// "商品详情" = C9 CC C6 B7 CF EA C7 E9, "中文编码自动检测" = D6 D0 CE C4 B1 E0 C2 EB D7 D4 B6 AF BC EC B2 E2.
func gbkSnippet() []byte {
	var out []byte
	out = append(out, []byte(`<!doctype html><html><head><meta charset="gbk"><title>`)...)
	out = append(out, 0xC9, 0xCC, 0xC6, 0xB7, 0xCF, 0xEA, 0xC7, 0xE9)
	out = append(out, []byte(`</title></head><body><h1>`)...)
	out = append(out, 0xD6, 0xD0, 0xCE, 0xC4, 0xB1, 0xE0, 0xC2, 0xEB, 0xD7, 0xD4, 0xB6, 0xAF, 0xBC, 0xEC, 0xB2, 0xE2)
	out = append(out, []byte(`</h1><a href="/catalog/item-42">Detail</a></body></html>`)...)
	return out
}

func newSelectorDemoServer() *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/utf8/article", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, `<!doctype html>
<html lang="en">
<head>
  <title>Anansi Extraction Guide</title>
  <meta name="description" content="Multi-engine CSS, XPath, JSON-LD, and Markdown extraction">
  <meta property="og:site_name" content="Anansi Docs">
  <script type="application/ld+json">
    {"@context":"https://schema.org","@type":"TechArticle","headline":"Anansi Selector v5","version":"5.0"}
  </script>
</head>
<body>
  <nav class="site-nav"><a href="/home">Home</a></nav>
  <main>
    <h1>Anansi Selector Engine</h1>
    <p>Contact support at <strong>ops@anansi.example</strong> or check SKU-9042.</p>
    <ul class="links">
      <li><a href="/docs/architecture">Architecture</a></li>
      <li><a href="../guides/quickstart">Quickstart</a></li>
    </ul>
    <table>
      <thead><tr><th>Engine</th><th>Method</th></tr></thead>
      <tbody>
        <tr><td>CSS</td><td>doc.CSS("h1").First()</td></tr>
        <tr><td>XPath</td><td>doc.XPath("//td")</td></tr>
      </tbody>
    </table>
  </main>
</body>
</html>`)
	})

	mux.HandleFunc("/gbk/product", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=gbk")
		_, _ = w.Write(gbkSnippet())
	})

	mux.HandleFunc("/api/release", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = io.WriteString(w, `{"project":{"name":"anansi-spider","go":"1.27.3"},"features":["css","xpath","markdown"]}`)
	})

	return httptest.NewServer(mux)
}

func main() {
	srv := newSelectorDemoServer()
	defer srv.Close()

	dl := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
	defer dl.Close()

	client, err := anansi.NewClient(anansi.WithClientDownloader(dl))
	if err != nil {
		fmt.Fprintf(os.Stderr, "construct client: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. UTF-8 HTML: CSS, XPath, Regex, JSON-LD, MetaMap, relative link rewriting, bounded Markdown.
	utf8Resp, err := client.Get(ctx, srv.URL+"/utf8/article")
	if err != nil {
		fmt.Fprintf(os.Stderr, "fetch utf8 page: %v\n", err)
		os.Exit(1)
	}
	doc := selector.New(utf8Resp, selector.WithMakeAbsoluteLinks(true))
	_ = utf8Resp.Close()

	title := doc.CSS("main h1").First()
	links := doc.CSS("ul.links a").Links()
	cells, err := doc.XPath("//table/tbody/tr/td")
	if err != nil {
		fmt.Fprintf(os.Stderr, "xpath error: %v\n", err)
		os.Exit(1)
	}
	skus, err := doc.Re(`SKU-\d+`)
	if err != nil {
		fmt.Fprintf(os.Stderr, "regex error: %v\n", err)
		os.Exit(1)
	}
	metaMap := doc.MetaMap()
	jsonLD := doc.JSONLD()
	md := doc.Markdown(
		selector.WithMarkdownMainContentOnly(true),
		selector.WithMarkdownSkipSelectors("nav.site-nav"),
		selector.WithMarkdownMaxBytes(4096),
	)

	fmt.Printf("[UTF-8 HTML] encoding=%s title=%q\n", doc.Encoding(), title)
	fmt.Printf("  Absolute links (%d): %v\n", len(links), links)
	fmt.Printf("  XPath table cells (%d): %v\n", cells.Count(), cells.All())
	fmt.Printf("  Regex SKUs: %v | Meta[og:site_name]=%q | JSON-LD blocks=%d\n",
		skus, metaMap["og:site_name"], len(jsonLD))
	if len(jsonLD) > 0 {
		fmt.Printf("  JSON-LD[0]: %s\n", strings.TrimSpace(string(jsonLD[0])))
	}
	fmt.Printf("  Bounded Markdown (%d bytes):\n%s\n", len(md), md)

	// 2. GBK HTML: automatic charset sniffing & transcoding to UTF-8.
	gbkResp, err := client.Get(ctx, srv.URL+"/gbk/product")
	if err != nil {
		fmt.Fprintf(os.Stderr, "fetch gbk page: %v\n", err)
		os.Exit(1)
	}
	gbkDoc := selector.New(gbkResp, selector.WithMakeAbsoluteLinks(true))
	_ = gbkResp.Close()
	fmt.Printf("[GBK HTML] encoding=%s title=%q h1=%q links=%v\n",
		gbkDoc.Encoding(), gbkDoc.CSS("title").First(), gbkDoc.CSS("h1").First(), gbkDoc.CSS("a").Links())

	// 3. JSON API: gjson path extraction via Document.JSONString.
	apiResp, err := client.Get(ctx, srv.URL+"/api/release")
	if err != nil {
		fmt.Fprintf(os.Stderr, "fetch api json: %v\n", err)
		os.Exit(1)
	}
	apiDoc := selector.New(apiResp)
	_ = apiResp.Close()
	fmt.Printf("[JSON API] project.name=%q project.go=%q\n",
		apiDoc.JSONString("project.name"), apiDoc.JSONString("project.go"))
}
