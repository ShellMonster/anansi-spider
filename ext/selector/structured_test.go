package selector

import (
	"bytes"
	json "encoding/json/v2"
	"fmt"
	"strings"
	"sync"
	"testing"
)

func TestDocumentJSONLD(t *testing.T) {
	htmlDoc := `<!doctype html>
<html>
<head>
  <script type="text/javascript">var notJsonLd = {"a": 1};</script>
  <script>console.log("plain script");</script>
  <script type="application/ld+json">
    {
      "@context": "https://schema.org",
      "@type": "Article",
      "headline": "Wave 14 Structured Data"
    }
  </script>
  <script type="APPLICATION/LD+JSON; charset=utf-8">
    {
      "@context": "https://schema.org",
      "@graph": [
        {"@type": "Organization", "name": "Anansi"},
        {"@type": "WebSite", "url": "https://example.com"}
      ]
    }
  </script>
  <script type="application/ld+json">   </script>
  <script type="application/ld+json">{malformed json</script>
  <script type="application/ld+json">[{"@type":"BreadcrumbList","itemListElement":[]}]</script>
  <template>
    <script type="application/ld+json">{"@type":"InertTemplate"}</script>
  </template>
</head>
<body><p>Hello</p></body>
</html>`

	doc := NewFromBytes([]byte(htmlDoc), "https://example.com/article", nil)
	blocks := doc.JSONLD()
	if len(blocks) != 3 {
		t.Fatalf("JSONLD() returned %d blocks, want 3: %q", len(blocks), blocks)
	}

	var article struct {
		Type     string `json:"@type"`
		Headline string `json:"headline"`
	}
	if err := json.Unmarshal(blocks[0], &article); err != nil {
		t.Fatalf("unmarshal block 0: %v", err)
	}
	if article.Type != "Article" || article.Headline != "Wave 14 Structured Data" {
		t.Fatalf("unexpected article payload: %+v", article)
	}

	var graphDoc struct {
		Graph []struct {
			Type string `json:"@type"`
			Name string `json:"name"`
		} `json:"@graph"`
	}
	if err := json.Unmarshal(blocks[1], &graphDoc); err != nil {
		t.Fatalf("unmarshal block 1 (@graph): %v", err)
	}
	if len(graphDoc.Graph) != 2 || graphDoc.Graph[0].Name != "Anansi" {
		t.Fatalf("unexpected @graph payload: %+v", graphDoc)
	}

	if !bytes.HasPrefix(blocks[2], []byte("[")) || !bytes.HasSuffix(blocks[2], []byte("]")) {
		t.Fatalf("expected trimmed array JSON-LD in block 2, got %q", blocks[2])
	}

	// Returned slices must be isolated copies (mutating one must not affect subsequent calls).
	blocks[0][0] = 'X'
	again := doc.JSONLD()
	if len(again) != 3 || again[0][0] != '{' {
		t.Fatalf("mutating returned JSONLD slice corrupted subsequent calls: %q", again)
	}
}

func TestDocumentJSONLD_BoundsAndEdgeCases(t *testing.T) {
	var nilDoc *Document
	if got := nilDoc.JSONLD(); got != nil {
		t.Fatalf("nil Document.JSONLD() = %v, want nil", got)
	}

	// Verify maxJSONLDBlocks cap is enforced.
	var sb strings.Builder
	sb.WriteString("<html><head>")
	for i := range maxJSONLDBlocks + 15 {
		fmt.Fprintf(&sb, `<script type="application/ld+json">{"id":%d}</script>`, i)
	}
	sb.WriteString("</head><body></body></html>")

	doc := NewFromBytes([]byte(sb.String()), "https://example.com/", nil)
	blocks := doc.JSONLD()
	if len(blocks) != maxJSONLDBlocks {
		t.Fatalf("expected JSONLD blocks capped at %d, got %d", maxJSONLDBlocks, len(blocks))
	}

	// Duplicate keys in real-world JSON-LD are accepted.
	dupDoc := NewFromBytes([]byte(`<script type="application/ld+json;charset=UTF-8">{"@type":"Thing","name":"a","name":"b"}</script>`), "", nil)
	if got := dupDoc.JSONLD(); len(got) != 1 {
		t.Fatalf("expected duplicate-key JSON-LD to be accepted, got %d blocks", len(got))
	}
}

func TestDocumentMetaMap(t *testing.T) {
	htmlDoc := `<!doctype html>
<html>
<head>
  <title>  Anansi Spider
    Docs  </title>
  <title>Ignored Second Title</title>
  <link rel="alternate CANONICAL" href="/docs/selector?v=1">
  <link rel="canonical" href="https://evil.example.com/override">
  <meta name="Description" content="  High performance crawler  ">
  <meta name="description" content="Duplicate ignored">
  <meta property="og:title" content="OG Title">
  <meta property="OG:IMAGE" content="https://cdn.example.com/card.png">
  <meta name="twitter:card" content="summary_large_image">
  <meta name="keywords" property="og:keywords" content="go,crawler">
  <meta name="empty" content="   ">
  <template>
    <meta name="from-template" content="must-ignore">
  </template>
</head>
<body>
  <svg><title>SVG Icon Title</title></svg>
  <meta name="body-meta" content="should-not-override-head">
</body>
</html>`

	doc := NewFromBytes([]byte(htmlDoc), "https://example.com/blog/post.html", nil)
	meta := doc.MetaMap()

	want := map[string]string{
		"title":        "Anansi Spider Docs",
		"canonical":    "https://example.com/docs/selector?v=1",
		"description":  "High performance crawler",
		"og:title":     "OG Title",
		"og:image":     "https://cdn.example.com/card.png",
		"twitter:card": "summary_large_image",
		"keywords":     "go,crawler",
		"og:keywords":  "go,crawler",
	}

	for k, v := range want {
		if got := meta[k]; got != v {
			t.Errorf("MetaMap()[%q] = %q, want %q", k, got, v)
		}
	}
	for _, forbidden := range []string{"empty", "from-template", "body-meta"} {
		if v, ok := meta[forbidden]; ok {
			t.Errorf("MetaMap()[%q] = %q, expected key to be absent", forbidden, v)
		}
	}
}

func TestDocumentMetaMap_FallbacksAndSafety(t *testing.T) {
	var nilDoc *Document
	if got := nilDoc.MetaMap(); len(got) != 0 {
		t.Fatalf("nil Document.MetaMap() = %v, want empty map", got)
	}

	// <title> takes precedence over earlier <meta name="title">.
	htmlPrecedence := `<html><head>
		<meta name="title" content="Meta Title">
		<title>Authoritative Title</title>
		<link rel="canonical" href="javascript:alert(1)">
		<link rel="canonical" href="relative/path.html">
	</head></html>`
	doc := NewFromBytes([]byte(htmlPrecedence), "https://example.com/dir/page.html", nil)
	meta := doc.MetaMap()
	if meta["title"] != "Authoritative Title" {
		t.Fatalf("title = %q, want Authoritative Title", meta["title"])
	}
	if meta["canonical"] != "https://example.com/dir/relative/path.html" {
		t.Fatalf("canonical = %q, want https://example.com/dir/relative/path.html", meta["canonical"])
	}

	// Empty <head> falls back to scanning document body while ignoring SVG <title>.
	htmlNoHead := `<div><svg><title>Icon</title></svg><meta property="og:site_name" content="Anansi"></div>`
	doc2 := NewFromBytes([]byte(htmlNoHead), "", nil)
	meta2 := doc2.MetaMap()
	if meta2["og:site_name"] != "Anansi" {
		t.Fatalf("fallback og:site_name = %q, want Anansi", meta2["og:site_name"])
	}
	if _, ok := meta2["title"]; ok {
		t.Fatalf("SVG <title> should not be extracted as document title, got %q", meta2["title"])
	}
}

func TestDocumentStructured_SharedTreeAndRaceSafety(t *testing.T) {
	htmlDoc := `<!doctype html><html><head>
		<title>Concurrent Page</title>
		<link rel="canonical" href="/canonical">
		<meta property="og:title" content="OG Concurrent">
		<script type="application/ld+json">{"@type":"WebPage","name":"Concurrent"}</script>
	</head><body><h1>Heading</h1><p>Body text</p></body></html>`

	doc := NewFromBytes([]byte(htmlDoc), "https://example.com/", nil)
	// Warm CSS first to confirm shared *html.Node reuse without re-parse.
	if got := doc.CSS("h1").First(); got != "Heading" {
		t.Fatalf("CSS(h1) = %q, want Heading", got)
	}

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				if len(doc.JSONLD()) != 1 {
					t.Errorf("expected 1 JSONLD block")
				}
				m := doc.MetaMap()
				if m["title"] != "Concurrent Page" || m["canonical"] != "https://example.com/canonical" {
					t.Errorf("unexpected MetaMap: %v", m)
				}
				if !strings.Contains(doc.Markdown(), "# Heading") {
					t.Errorf("expected Markdown heading")
				}
			}
		}()
	}
	wg.Wait()
}
