// Package fixture provides deterministic HTML (~24 KiB) and JSON (~10 KiB)
// benchmark fixtures shared identically across Go and Python crawlers and
// micro-benchmarks.
package fixture

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
)

const (
	// DefaultPages is the default number of product pages served by mockserver.
	DefaultPages = 2000
	// LinksPerPage is the exact number of <a href> links rendered on each product page.
	LinksPerPage = 30
	// SeedFanout is the number of initial /page/{id} links rendered on /index.
	SeedFanout = 20
)

// ProductItem is the canonical structured item emitted by every crawler
// (anansi-spider, Colly, and Python feapder).
type ProductItem struct {
	ID        int64  `anansi:"id,unique" json:"id"`
	SKU       string `anansi:"sku" json:"sku"`
	Title     string `anansi:"title,update" json:"title"`
	Price     string `anansi:"price,update" json:"price"`
	Category  string `anansi:"category" json:"category"`
	LinkCount int    `anansi:"link_count" json:"link_count"`
	URL       string `anansi:"url" json:"url"`
}

// TableName implements anansi.TableNamer.
func (ProductItem) TableName() string { return "benchmark_products" }

// APIItem is the structured schema for the ~10 KiB /api/item/{id} JSON payload.
type APIItem struct {
	ID          int64            `json:"id"`
	SKU         string           `json:"sku"`
	Title       string           `json:"title"`
	Price       float64          `json:"price"`
	Currency    string           `json:"currency"`
	Category    string           `json:"category"`
	InStock     bool             `json:"in_stock"`
	Rating      float64          `json:"rating"`
	ReviewCount int              `json:"review_count"`
	Tags        []string         `json:"tags"`
	Specs       map[string]string `json:"specs"`
	Description string           `json:"description"`
	Reviews     []APIReview      `json:"reviews"`
	Links       []string         `json:"links"`
}

// APIReview represents a nested review entry inside APIItem.
type APIReview struct {
	Author  string `json:"author"`
	Rating  int    `json:"rating"`
	Date    string `json:"date"`
	Title   string `json:"title"`
	Comment string `json:"comment"`
}

var (
	categories = [...]string{
		"networking", "storage", "compute", "security", "observability",
		"databases", "messaging", "edge", "containers", "automation",
	}

	articleBodyBlock = buildArticleBodyBlock()
)

func buildArticleBodyBlock() string {
	var b strings.Builder
	b.Grow(20 * 1024)
	b.WriteString(`<div class="content">`)
	for i := range 28 {
		fmt.Fprintf(&b,
			`<section class="spec-section" data-section="%02d">`+
				`<h2>Section %02d: Distributed Crawl Architecture &amp; Throughput Notes</h2>`+
				`<p>High-throughput distributed crawling pipelines require bounded memory usage, `+
				`strict HTTP keep-alive connection reuse, deterministic request deduplication, `+
				`and low-allocation HTML/JSON parsing across concurrent workers. Benchmark paragraph #%02d `+
				`provides realistic DOM tree depth, nested inline elements, <strong>emphasized tokens</strong>, `+
				`and <code>structured-code-values-%02d</code> matching typical e-commerce and news article pages.</p>`+
				`<ul class="highlights">`+
				`<li>Metric A-%02d: p99 latency under 2.5ms on loopback HTTP/1.1 keep-alive pools</li>`+
				`<li>Metric B-%02d: columnar batch extraction amortizes reflection per concrete type</li>`+
				`</ul>`+
				`</section>`,
			i, i, i, i, i, i,
		)
	}
	b.WriteString(`<table class="specs"><tbody>`)
	for i := range 24 {
		fmt.Fprintf(&b,
			`<tr><th>Specification Key %02d</th><td>Deterministic Value %02d (Revision 4.%d)</td></tr>`,
			i, i, i%5,
		)
	}
	b.WriteString(`</tbody></table></div>`)
	return b.String()
}

// IndexHTML renders the /index seed page containing SeedFanout evenly spaced
// links into /page/{0..totalPages-1}.
func IndexHTML(totalPages int) []byte {
	if totalPages <= 0 {
		totalPages = DefaultPages
	}
	var b bytes.Buffer
	b.Grow(2048)
	b.WriteString(`<!doctype html><html lang="en"><head><meta charset="utf-8"><title>Anansi Benchmark Index</title></head><body>`)
	b.WriteString(`<h1 class="title">Anansi Benchmark Index</h1><nav class="seeds"><ul>`)
	fanout := min(SeedFanout, totalPages)
	step := max(totalPages/fanout, 1)
	for i := range fanout {
		id := (i * step) % totalPages
		fmt.Fprintf(&b, `<li><a class="product-link" href="/page/%d">Seed Product #%d</a></li>`, id, id)
	}
	b.WriteString(`</ul></nav></body></html>`)
	return b.Bytes()
}

// PageHTML renders a deterministic ~24 KiB HTML page for /page/{id} with
// product metadata and LinksPerPage (30) child links pointing within /page/{0..totalPages-1}.
func PageHTML(id, totalPages int) []byte {
	if totalPages <= 0 {
		totalPages = DefaultPages
	}
	if id < 0 {
		id = 0
	}
	cat := categories[id%len(categories)]
	price := fmt.Sprintf("$%d.%02d", 10+(id%900), (id*7)%100)
	sku := fmt.Sprintf("SKU-%06d", id)

	var b bytes.Buffer
	b.Grow(25 * 1024)
	fmt.Fprintf(&b,
		`<!doctype html><html lang="en"><head><meta charset="utf-8">`+
			`<title>Anansi Benchmark Product #%d — Catalog</title>`+
			`<meta name="description" content="Deterministic benchmark product page %d in category %s">`+
			`</head><body>`+
			`<article class="product" data-id="%d">`+
			`<header class="product-header">`+
			`<h1 class="title">Anansi Benchmark Product #%d</h1>`+
			`<div class="meta">`+
			`<span class="price">%s</span>`+
			`<span class="sku">%s</span>`+
			`<span class="category">%s</span>`+
			`</div>`+
			`</header>`,
		id, id, cat, id, id, price, sku, cat,
	)

	b.WriteString(articleBodyBlock)

	// 20 sequential/strided product links guarantee full graph connectivity over
	// [0, totalPages), plus 10 cross-links generate realistic duplicate discovery
	// traffic (30 links per page -> 60,000 link lookups across 2,000 pages).
	b.WriteString(`<nav class="related"><h3>Related Products</h3><ul>`)
	for step := 1; step <= 20; step++ {
		target := (id + step) % totalPages
		fmt.Fprintf(&b, `<li><a class="product-link" href="/page/%d">Related Product #%d</a></li>`, target, target)
	}
	for k := 1; k <= 10; k++ {
		target := (id*7 + k*31) % totalPages
		fmt.Fprintf(&b, `<li><a class="cross-link" href="/page/%d">Cross Link #%d</a></li>`, target, target)
	}
	b.WriteString(`</ul></nav></article></body></html>`)
	return b.Bytes()
}

// PageIDFromURL extracts the numeric page ID from a /page/{id} URL or path.
func PageIDFromURL(rawURL string) (int64, bool) {
	idx := strings.LastIndex(rawURL, "/page/")
	if idx < 0 {
		return 0, false
	}
	rest := rawURL[idx+len("/page/"):]
	if q := strings.IndexAny(rest, "?#/"); q >= 0 {
		rest = rest[:q]
	}
	if rest == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(rest, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// APIJSON renders a deterministic ~10 KiB JSON payload for /api/item/{id}.
func APIJSON(id, totalPages int) []byte {
	if totalPages <= 0 {
		totalPages = DefaultPages
	}
	if id < 0 {
		id = 0
	}
	cat := categories[id%len(categories)]
	priceDollars := 10 + (id % 900)
	priceCents := (id * 7) % 100
	sku := fmt.Sprintf("SKU-%06d", id)

	var b bytes.Buffer
	b.Grow(11 * 1024)
	fmt.Fprintf(&b,
		`{"id":%d,"sku":"%s","title":"Anansi Benchmark Product #%d","price":%d.%02d,`+
			`"currency":"USD","category":"%s","in_stock":%t,"rating":4.%d,"review_count":%d,`+
			`"tags":["go","crawler","benchmark","%s","distributed","high-throughput"],`+
			`"specs":{`,
		id, sku, id, priceDollars, priceCents, cat, id%5 != 0, 1+(id%9), 120+(id%800), cat,
	)
	for i := range 20 {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `"spec_%02d":"deterministic-hardware-profile-value-%02d-rev-%d"`, i, i, (id+i)%9)
	}
	b.WriteString(`},"description":"`)
	for i := range 12 {
		if i > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(&b, "Sentence %02d describes deterministic benchmark metadata for product %d in category %s with structured telemetry and zero-jitter validation.", i, id, cat)
	}
	b.WriteString(`","reviews":[`)
	for i := range 22 {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b,
			`{"author":"reviewer_%03d","rating":%d,"date":"2026-06-%02d",`+
				`"title":"Solid throughput benchmark review #%02d",`+
				`"comment":"Measured consistent low-latency HTTP keep-alive performance and deterministic columnar serialization across concurrent workers on item %d review slot %02d."}`,
			(id+i)%500, 3+(i%3), 1+(i%28), i, id, i,
		)
	}
	b.WriteString(`],"links":[`)
	for i := 1; i <= 20; i++ {
		if i > 1 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `"/api/item/%d"`, (id+i)%totalPages)
	}
	b.WriteString(`]}`)
	return b.Bytes()
}

// BenchmarkURLs generates count deterministic realistic URLs for dedup benchmarks.
func BenchmarkURLs(count int) []string {
	urls := make([]string, count)
	for i := range count {
		urls[i] = fmt.Sprintf("https://catalog-%02d.bench.local/category/%s/page/%07d?ref=nav&sort=rank", i%32, categories[i%len(categories)], i)
	}
	return urls
}
