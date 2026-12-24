package benchmarks

import (
	"bytes"
	jsonv1 "encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/PuerkitoBio/goquery"
	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/benchmarks/fixture"
	"github.com/ShellMonster/anansi-spider/ext/selector"
	goccyjson "github.com/goccy/go-json"
)

func TestFixtureSizesAndGraphConnectivity(t *testing.T) {
	html := fixture.PageHTML(42, fixture.DefaultPages)
	if len(html) < 20*1024 || len(html) > 28*1024 {
		t.Fatalf("PageHTML size = %d bytes, want 20..28 KiB", len(html))
	}

	api := fixture.APIJSON(42, fixture.DefaultPages)
	if len(api) < 8*1024 || len(api) > 14*1024 {
		t.Fatalf("APIJSON size = %d bytes, want 8..14 KiB", len(api))
	}

	// Verify BFS from /index reaches every page in [0, 200) cleanly.
	const total = 200
	visited := make(map[int]bool, total)
	queue := make([]int, 0, total)

	idxDoc := selector.NewFromBytes(fixture.IndexHTML(total), "http://127.0.0.1/index", benchHTMLHdr)
	for _, link := range idxDoc.CSS("a[href]").Links() {
		if id, ok := fixture.PageIDFromURL(link); ok && !visited[int(id)] {
			visited[int(id)] = true
			queue = append(queue, int(id))
		}
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		doc := selector.NewFromBytes(fixture.PageHTML(cur, total), "http://127.0.0.1/page/0", benchHTMLHdr)
		links := doc.CSS("a[href]").Links()
		if len(links) != fixture.LinksPerPage {
			t.Fatalf("page %d link count = %d, want %d", cur, len(links), fixture.LinksPerPage)
		}
		for _, link := range links {
			if id, ok := fixture.PageIDFromURL(link); ok && !visited[int(id)] {
				visited[int(id)] = true
				queue = append(queue, int(id))
			}
		}
	}
	if len(visited) != total {
		t.Fatalf("reachable pages = %d, want %d", len(visited), total)
	}
}

func TestParsersExtractIdenticalData(t *testing.T) {
	rawHTML := fixture.PageHTML(42, fixture.DefaultPages)
	resp := &anansi.Response{
		StatusCode: http.StatusOK,
		URL:        benchPageURL,
		Headers:    benchHTMLHdr,
		Body:       rawHTML,
	}

	// 1. Anansi ext/selector CSS
	doc := selector.New(resp)
	anansiCSS := struct {
		title, price, sku, cat string
		links                  int
	}{
		title: strings.TrimSpace(doc.CSS("h1.title").First()),
		price: strings.TrimSpace(doc.CSS("span.price").First()),
		sku:   strings.TrimSpace(doc.CSS("span.sku").First()),
		cat:   strings.TrimSpace(doc.CSS("span.category").First()),
		links: len(doc.CSS("a[href]").Links()),
	}

	// 2. Anansi ext/selector XPath
	xTitle, err := doc.XPath("//h1[@class='title']")
	if err != nil {
		t.Fatal(err)
	}
	xPrice, err := doc.XPath("//span[@class='price']")
	if err != nil {
		t.Fatal(err)
	}
	xSKU, err := doc.XPath("//span[@class='sku']")
	if err != nil {
		t.Fatal(err)
	}
	xCat, err := doc.XPath("//span[@class='category']")
	if err != nil {
		t.Fatal(err)
	}
	xLinks, err := doc.XPath("//a[@href]")
	if err != nil {
		t.Fatal(err)
	}
	anansiXPath := struct {
		title, price, sku, cat string
		links                  int
	}{
		title: strings.TrimSpace(xTitle.First()),
		price: strings.TrimSpace(xPrice.First()),
		sku:   strings.TrimSpace(xSKU.First()),
		cat:   strings.TrimSpace(xCat.First()),
		links: len(xLinks.Attrs("href")),
	}

	// 3. Colly / goquery CSS
	gqDoc, err := goquery.NewDocumentFromReader(bytes.NewReader(rawHTML))
	if err != nil {
		t.Fatal(err)
	}
	collyCSS := struct {
		title, price, sku, cat string
		links                  int
	}{
		title: strings.TrimSpace(gqDoc.Find("h1.title").First().Text()),
		price: strings.TrimSpace(gqDoc.Find("span.price").First().Text()),
		sku:   strings.TrimSpace(gqDoc.Find("span.sku").First().Text()),
		cat:   strings.TrimSpace(gqDoc.Find("span.category").First().Text()),
		links: gqDoc.Find("a[href]").Length(),
	}

	if anansiCSS != anansiXPath || anansiCSS != collyCSS {
		t.Fatalf("HTML parser mismatch:\n  anansiCSS=%+v\n  anansiXPath=%+v\n  collyCSS=%+v",
			anansiCSS, anansiXPath, collyCSS)
	}

	// 4. JSON decoders: encoding/json/v2 (Response.JSON) vs goccy/go-json vs encoding/json v1
	jsonResp := &anansi.Response{
		StatusCode: http.StatusOK,
		URL:        benchAPIURL,
		Headers:    benchJSONHdr,
		Body:       fixture.APIJSON(42, fixture.DefaultPages),
	}
	v2Item, err := jsonResp.JSON[fixture.APIItem]()
	if err != nil {
		t.Fatalf("json/v2 decode: %v", err)
	}
	var goccyItem fixture.APIItem
	if err := goccyjson.Unmarshal(jsonResp.Body, &goccyItem); err != nil {
		t.Fatalf("goccy/go-json decode: %v", err)
	}
	var v1Item fixture.APIItem
	if err := jsonv1.Unmarshal(jsonResp.Body, &v1Item); err != nil {
		t.Fatalf("json/v1 decode: %v", err)
	}
	if !reflect.DeepEqual(v2Item, goccyItem) || !reflect.DeepEqual(v2Item, v1Item) {
		t.Fatalf("JSON decoder mismatch across v2 / goccy / v1")
	}
}
