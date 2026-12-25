# Selectors & Feeds

**Modules:** `anansi`, `ext/selector` · **GoDoc:** [ext/selector](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/selector)

Anansi Spider separates **zero-dependency core parsers** (JSON v2, links, regex, XML sitemaps, RSS/Atom feeds) from **`ext/selector`** (multi-charset HTML decoding, shared lazy DOM for CSS/XPath, `gjson`, JSON-LD, meta tags, and LLM-ready GFM Markdown).

## Multi-Charset Parsing (`ext/selector`)

`selector.New(resp, opts...)` wraps an `*anansi.Response` in a concurrency-safe `*selector.Document`:

- **Automatic multi-charset decoding**: Lazily sniffs HTTP `Content-Type`, HTML `<meta charset>`, and BOM/heuristic signals for `utf-8`, `gbk`, `gb18030`, `big5`, `shift_jis`, etc., bounded by `WithMaxDecodeBytes` (`64 MiB` default).
- **Shared lazy DOM**: Parses the `golang.org/x/net/html` tree at most once via `sync.Once` and reuses it across CSS (`goquery`), XPath (`htmlquery`), `JSONLD()`, `MetaMap()`, and `Markdown()`.
- **Bounded absolute link rewriting**: `selector.WithMakeAbsoluteLinks(true)` rewrites relative `href`/`src` attributes against the document base URL (WHATWG-compliant, capped within `MaxDecodeBytes` to prevent expansion amplification).
- **JSONPath (`gjson`) & Regex**: `doc.JSON(path)`, `doc.JSONString(path)`, `doc.JSONInt(path)`, `doc.JSONArray(path)`, `doc.Re(pattern)`, and `doc.ReFirst(pattern)` backed by bounded caches.

### Structured Metadata & LLM-Ready Markdown

- **`doc.JSONLD()`**: Extracts validated `<script type="application/ld+json">` JSON blocks (capped at `64` blocks, `2 MiB`/block, `4 MiB` total).
- **`doc.MetaMap()`**: Single `<head>` pass returning `"title"`, safe base-resolved `"canonical"`, and lowercased `<meta name/property>` values (up to `512` entries, `16 KiB`/value).
- **`doc.Markdown(opts...)`**: Converts HTML to byte-bounded GFM Markdown (`DefaultMarkdownMaxBytes = 1 MiB`, hard cap `16 MiB`, UTF-8 rune-safe truncation), stripping `<script>`/`<style>` and unsafe schemes (`javascript:`, `vbscript:`, `data:`). Tune with `WithMarkdownMainContentOnly(true)`, `WithMarkdownKeepChrome(true)`, `WithMarkdownSkipSelectors(...)`, `WithMarkdownIncludeImages(false)`, and `WithMarkdownMaxBytes(n)`.

```go
package main

import (
	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/ext/selector"
)

func parseArticle(resp *anansi.Response) (title string, links []string, md string, err error) {
	doc := selector.New(
		resp,
		selector.WithMakeAbsoluteLinks(true),
		selector.WithNormalizeNBSP(true),
	)

	title = doc.CSS("h1.title").First()
	links = doc.CSS("article a").Links()

	authors, err := doc.XPath("//meta[@name='author']/@content")
	if err != nil {
		return "", nil, "", err
	}
	_ = authors.First()

	_ = doc.JSONLD()
	_ = doc.MetaMap()

	md = doc.Markdown(
		selector.WithMarkdownMainContentOnly(true),
		selector.WithMarkdownSkipSelectors(".ads", ".related-posts"),
		selector.WithMarkdownMaxBytes(256<<10),
	)
	return title, links, md, nil
}
```

> [!TIP]
> At 26 KiB HTML, `ext/selector` CSS (`166.19 µs`, `2,805` allocs) and XPath (`169.02 µs`) are **2.57x faster** than Python `feapder`/`lxml`, and `gjson` (`4.59 µs`) is **2.33x faster** than Python's C `_json` — see [`benchmarks/RESULTS.md`](https://github.com/ShellMonster/anansi-spider/blob/main/benchmarks/RESULTS.md).

## Sitemaps & RSS/Atom Feeds

Root `package anansi` streams XML sitemaps and syndication feeds directly as `iter.Seq2` iterators with **zero external dependencies** and a default `50 MiB` size cap:

- **`anansi.ParseSitemap(r, opts...)`**: Streams `<url>` and `<sitemap>` index entries (`SitemapEntry{Loc, LastMod, ChangeFreq, Priority, IsIndex}`) with automatic gzip (`\x1f\x8b`) detection (`WithSitemapGzip`, `WithSitemapMaxBytes`, `WithSitemapMaxEntries`).
- **`anansi.SitemapRequests(r, reqOpts...)`**: Converts a sitemap stream directly into `iter.Seq2[*anansi.Request, error]` suitable for `Spider.Seed`.
- **`anansi.ParseFeed(r, opts...)`**: Streams normalized `FeedEntry{Title, Link, ID, Summary, Published, Updated, Author, Categories}` from both **RSS 2.0** and **Atom 1.0** feeds (`WithFeedMaxBytes`, `WithFeedMaxEntries`).

```go
package main

import (
	"bytes"
	"context"
	"iter"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func seedFromSitemapAndFeed(_ context.Context, sitemapBytes, feedBytes []byte) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		for req, err := range anansi.SitemapRequests(bytes.NewReader(sitemapBytes), anansi.WithHandler("page")) {
			if !yield(req, err) {
				return
			}
		}
		for entry, err := range anansi.ParseFeed(bytes.NewReader(feedBytes), anansi.WithFeedMaxEntries(500)) {
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(anansi.NewRequest(entry.Link, anansi.WithHandler("article")), nil) {
				return
			}
		}
	}
}
```

## Next Steps

- [Pipelines, Delta & Blobs](pipelines-storage.md) — Persist parsed structs into columnar SQL/Mongo/CSV/JSONL sinks
- [JS & Headless Browser](browser-rod.md) — Extract SSR `window.__INITIAL_STATE__` with `ext/js` or render SPAs with `ext/rod`
- [Utilities & Helpers](utilities.md) — Clean scraped text (`CleanText`), parse dates (`ParseWebTime`), and strip tracking params
