package benchmarks

import (
	"bytes"
	"compress/gzip"
	"context"
	jsonv1 "encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"hash/fnv"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/PuerkitoBio/goquery"
	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/benchmarks/fixture"
	"github.com/ShellMonster/anansi-spider/ext/selector"
	anansitls "github.com/ShellMonster/anansi-spider/ext/tls"
	"github.com/andybalholm/brotli"
	goccyjson "github.com/goccy/go-json"
	"github.com/gocolly/colly/v2/storage"
	"github.com/klauspost/compress/zstd"
)

var (
	benchHTML      = fixture.PageHTML(42, fixture.DefaultPages)
	benchJSON      = fixture.APIJSON(42, fixture.DefaultPages)
	benchPageURL   = "http://127.0.0.1:8080/page/42"
	benchAPIURL    = "http://127.0.0.1:8080/api/item/42"
	benchHTMLHdr = http.Header{"Content-Type": {"text/html; charset=utf-8"}}
	benchJSONHdr = http.Header{"Content-Type": {"application/json; charset=utf-8"}}

	benchDedupMu    sync.Mutex
	benchDedupCache = make(map[int][]string)
)

type scaleSpec struct {
	name  string
	count int
}

var (
	dedupScales = []scaleSpec{
		{name: "10k", count: 10_000},
		{name: "100k", count: 100_000},
		{name: "1M", count: 1_000_000},
	}
	pipelineScales = []scaleSpec{
		{name: "1k", count: 1_000},
		{name: "10k", count: 10_000},
		{name: "100k", count: 100_000},
	}
)

func getBenchDedupURLs(n int) []string {
	benchDedupMu.Lock()
	defer benchDedupMu.Unlock()
	if urls, ok := benchDedupCache[n]; ok {
		return urls
	}
	urls := fixture.BenchmarkURLs(n)
	benchDedupCache[n] = urls
	return urls
}

// --- 1. HTML / CSS / XPath / JSON Parsing Micro-Benchmarks ---

func BenchmarkParseHTML_AnansiSelector_CSS(b *testing.B) {
	resp := &anansi.Response{
		StatusCode: http.StatusOK,
		URL:        benchPageURL,
		Headers:    benchHTMLHdr,
		Body:       benchHTML,
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(benchHTML)))
	b.ResetTimer()
	for b.Loop() {
		doc := selector.New(resp)
		title := doc.CSS("h1.title").First()
		price := doc.CSS("span.price").First()
		sku := doc.CSS("span.sku").First()
		cat := doc.CSS("span.category").First()
		links := doc.CSS("a[href]").Links()
		if title == "" || price == "" || sku == "" || cat == "" || len(links) != fixture.LinksPerPage {
			b.Fatalf("unexpected parse result: title=%q links=%d", title, len(links))
		}
	}
}

func BenchmarkParseHTML_AnansiSelector_XPath(b *testing.B) {
	resp := &anansi.Response{
		StatusCode: http.StatusOK,
		URL:        benchPageURL,
		Headers:    benchHTMLHdr,
		Body:       benchHTML,
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(benchHTML)))
	b.ResetTimer()
	for b.Loop() {
		doc := selector.New(resp)
		tNodes, err := doc.XPath("//h1[@class='title']")
		if err != nil {
			b.Fatal(err)
		}
		pNodes, err := doc.XPath("//span[@class='price']")
		if err != nil {
			b.Fatal(err)
		}
		sNodes, err := doc.XPath("//span[@class='sku']")
		if err != nil {
			b.Fatal(err)
		}
		cNodes, err := doc.XPath("//span[@class='category']")
		if err != nil {
			b.Fatal(err)
		}
		aNodes, err := doc.XPath("//a[@href]")
		if err != nil {
			b.Fatal(err)
		}
		links := aNodes.Attrs("href")
		if tNodes.First() == "" || pNodes.First() == "" || sNodes.First() == "" || cNodes.First() == "" || len(links) != fixture.LinksPerPage {
			b.Fatalf("unexpected xpath parse result: links=%d", len(links))
		}
	}
}

func BenchmarkParseHTML_CollyGoquery_CSS(b *testing.B) {
	b.ReportAllocs()
	b.SetBytes(int64(len(benchHTML)))
	b.ResetTimer()
	for b.Loop() {
		doc, err := goquery.NewDocumentFromReader(bytes.NewReader(benchHTML))
		if err != nil {
			b.Fatal(err)
		}
		title := doc.Find("h1.title").First().Text()
		price := doc.Find("span.price").First().Text()
		sku := doc.Find("span.sku").First().Text()
		cat := doc.Find("span.category").First().Text()
		links := make([]string, 0, fixture.LinksPerPage)
		doc.Find("a[href]").Each(func(_ int, s *goquery.Selection) {
			if href, ok := s.Attr("href"); ok {
				links = append(links, href)
			}
		})
		if title == "" || price == "" || sku == "" || cat == "" || len(links) != fixture.LinksPerPage {
			b.Fatalf("unexpected goquery parse result: links=%d", len(links))
		}
	}
}

func BenchmarkParseJSON_AnansiSelector_GJSON(b *testing.B) {
	resp := &anansi.Response{
		StatusCode: http.StatusOK,
		URL:        benchAPIURL,
		Headers:    benchJSONHdr,
		Body:       benchJSON,
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(benchJSON)))
	b.ResetTimer()
	for b.Loop() {
		doc := selector.New(resp)
		id := doc.JSONInt("id")
		title := doc.JSONString("title")
		price := doc.JSON("price").Float()
		links := doc.JSONArray("links")
		if id != 42 || title == "" || price <= 0 || len(links) != 20 {
			b.Fatalf("unexpected gjson result: id=%d links=%d", id, len(links))
		}
	}
}

// --- 2. JSON Unmarshal & Marshal: Go 1.27 encoding/json/v2 vs goccy/go-json vs encoding/json v1 ---

func BenchmarkJSONUnmarshal_StdlibV2_ResponseJSON(b *testing.B) {
	resp := &anansi.Response{
		StatusCode: http.StatusOK,
		URL:        benchAPIURL,
		Headers:    benchJSONHdr,
		Body:       benchJSON,
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(benchJSON)))
	b.ResetTimer()
	for b.Loop() {
		item, err := resp.JSON[fixture.APIItem]()
		if err != nil {
			b.Fatal(err)
		}
		if item.ID != 42 || len(item.Reviews) != 22 {
			b.Fatalf("unexpected decoded item: %+v", item.ID)
		}
	}
}

func BenchmarkJSONUnmarshal_GoccyGoJSON(b *testing.B) {
	b.ReportAllocs()
	b.SetBytes(int64(len(benchJSON)))
	b.ResetTimer()
	for b.Loop() {
		var item fixture.APIItem
		if err := goccyjson.Unmarshal(benchJSON, &item); err != nil {
			b.Fatal(err)
		}
		if item.ID != 42 || len(item.Reviews) != 22 {
			b.Fatalf("unexpected decoded item: %+v", item.ID)
		}
	}
}

func BenchmarkJSONUnmarshal_StdlibV1(b *testing.B) {
	b.ReportAllocs()
	b.SetBytes(int64(len(benchJSON)))
	b.ResetTimer()
	for b.Loop() {
		var item fixture.APIItem
		if err := jsonv1.Unmarshal(benchJSON, &item); err != nil {
			b.Fatal(err)
		}
		if item.ID != 42 || len(item.Reviews) != 22 {
			b.Fatalf("unexpected decoded item: %+v", item.ID)
		}
	}
}

func BenchmarkJSONMarshal_StdlibV2(b *testing.B) {
	var item fixture.APIItem
	if err := jsonv2.Unmarshal(benchJSON, &item); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(benchJSON)))
	b.ResetTimer()
	for b.Loop() {
		out, err := jsonv2.Marshal(item)
		if err != nil {
			b.Fatal(err)
		}
		if len(out) == 0 {
			b.Fatal("empty output")
		}
	}
}

func BenchmarkJSONMarshal_GoccyGoJSON(b *testing.B) {
	var item fixture.APIItem
	if err := goccyjson.Unmarshal(benchJSON, &item); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(benchJSON)))
	b.ResetTimer()
	for b.Loop() {
		out, err := goccyjson.Marshal(item)
		if err != nil {
			b.Fatal(err)
		}
		if len(out) == 0 {
			b.Fatal("empty output")
		}
	}
}

func BenchmarkJSONMarshal_StdlibV1(b *testing.B) {
	var item fixture.APIItem
	if err := jsonv1.Unmarshal(benchJSON, &item); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(benchJSON)))
	b.ResetTimer()
	for b.Loop() {
		out, err := jsonv1.Marshal(item)
		if err != nil {
			b.Fatal(err)
		}
		if len(out) == 0 {
			b.Fatal("empty output")
		}
	}
}

// --- 3. Multi-Scale URL Deduplication Speed Benchmarks (10k / 100k / 1M) ---

func BenchmarkDedup_AnansiBloomFilter(b *testing.B) {
	ctx := context.Background()
	for _, sc := range dedupScales {
		b.Run(sc.name, func(b *testing.B) {
			urls := getBenchDedupURLs(sc.count)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				f, err := anansi.NewMemoryBloomFilter(uint64(sc.count), 0.001)
				if err != nil {
					b.Fatal(err)
				}
				if err := f.AddBatch(ctx, urls); err != nil {
					b.Fatal(err)
				}
				hits, err := f.ContainsBatch(ctx, urls)
				if err != nil {
					b.Fatal(err)
				}
				if len(hits) != len(urls) || !hits[0] {
					b.Fatal("unexpected bloom result")
				}
				_ = f.Close()
			}
		})
	}
}

func BenchmarkDedup_AnansiSetFilter(b *testing.B) {
	ctx := context.Background()
	for _, sc := range dedupScales {
		b.Run(sc.name, func(b *testing.B) {
			urls := getBenchDedupURLs(sc.count)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				f := anansi.NewMemorySetFilter()
				if err := f.AddBatch(ctx, urls); err != nil {
					b.Fatal(err)
				}
				hits, err := f.ContainsBatch(ctx, urls)
				if err != nil {
					b.Fatal(err)
				}
				if len(hits) != len(urls) || !hits[0] {
					b.Fatal("unexpected set result")
				}
				_ = f.Close()
			}
		})
	}
}

func collyURLHash(rawURL string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(rawURL))
	return h.Sum64()
}

func BenchmarkDedup_CollyInMemoryStorage(b *testing.B) {
	for _, sc := range dedupScales {
		b.Run(sc.name, func(b *testing.B) {
			urls := getBenchDedupURLs(sc.count)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				st := &storage.InMemoryStorage{}
				if err := st.Init(); err != nil {
					b.Fatal(err)
				}
				for _, u := range urls {
					if err := st.Visited(collyURLHash(u)); err != nil {
						b.Fatal(err)
					}
				}
				for _, u := range urls {
					ok, err := st.IsVisited(collyURLHash(u))
					if err != nil || !ok {
						b.Fatal("unexpected colly storage result")
					}
				}
			}
		})
	}
}

// TestDedupMultiScaleMemoryReport prints exact runtime.MemStats HeapAlloc deltas
// for 10k, 100k, and 1M URLs across Anansi MemoryBloomFilter, Colly
// InMemoryStorage, and Anansi MemorySetFilter.
// Run with `go test -v -count=1 -run TestDedupMultiScaleMemoryReport`.
func TestDedupMultiScaleMemoryReport(t *testing.T) {
	ctx := context.Background()

	for _, sc := range dedupScales {
		n := sc.count
		scaleName := sc.name

		measure := func(name string, build func(urls []string) any) {
			runtime.GC()
			runtime.GC()
			var before runtime.MemStats
			runtime.ReadMemStats(&before)

			var elapsed time.Duration
			holder := func() any {
				// Build freshly owned strings per filter so retained string storage is
				// measured honestly (Bloom filter and fnv64a map retain 0 bytes of string payloads).
				urls := fixture.BenchmarkURLs(n)
				start := time.Now()
				h := build(urls)
				elapsed = time.Since(start)
				return h
			}()

			runtime.GC()
			runtime.GC()
			var after runtime.MemStats
			runtime.ReadMemStats(&after)
			runtime.KeepAlive(holder)

			var deltaBytes int64
			if after.HeapAlloc >= before.HeapAlloc {
				deltaBytes = int64(after.HeapAlloc - before.HeapAlloc)
			}
			mib := float64(deltaBytes) / (1024.0 * 1024.0)
			bpu := float64(deltaBytes) / float64(n)
			t.Logf("DEDUP_MEM | scale=%-4s | %-30s | heap_delta=%7.2f MiB | bytes_per_url=%6.1f B | add+check=%8.2f ms",
				scaleName, name, mib, bpu, float64(elapsed.Microseconds())/1000.0)

			holder = nil
			runtime.GC()
		}

		measure("Anansi MemoryBloomFilter", func(urls []string) any {
			f, err := anansi.NewMemoryBloomFilter(uint64(n), 0.001)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.AddBatch(ctx, urls); err != nil {
				t.Fatal(err)
			}
			hits, err := f.ContainsBatch(ctx, urls)
			if err != nil || len(hits) != n {
				t.Fatal("bloom verify failed")
			}
			return f
		})

		measure("Colly InMemoryStorage (fnv64a)", func(urls []string) any {
			st := &storage.InMemoryStorage{}
			if err := st.Init(); err != nil {
				t.Fatal(err)
			}
			for _, u := range urls {
				if err := st.Visited(collyURLHash(u)); err != nil {
					t.Fatal(err)
				}
			}
			for _, u := range urls {
				ok, err := st.IsVisited(collyURLHash(u))
				if err != nil || !ok {
					t.Fatal("colly verify failed")
				}
			}
			return st
		})

		measure("Anansi MemorySetFilter", func(urls []string) any {
			f := anansi.NewMemorySetFilter()
			if err := f.AddBatch(ctx, urls); err != nil {
				t.Fatal(err)
			}
			hits, err := f.ContainsBatch(ctx, urls)
			if err != nil || len(hits) != n {
				t.Fatal("set verify failed")
			}
			return f
		})
	}
}

// --- 4. Rate Limiting: anansi.MemoryRateLimiter GCRA ReservePacing ---

func BenchmarkRateLimit_MemoryGCRA_ReservePacing(b *testing.B) {
	rl := anansi.NewMemoryRateLimiter()
	defer rl.Close()

	ctx := context.Background()
	constraints := []anansi.RateConstraint{
		{
			Scope: anansi.ScopeDomain,
			Key:   "bench.local",
			Rule: anansi.RateRule{
				Rate:  1e9,
				Burst: 1_000_000,
			},
		},
	}

	// Warm entry once so map initialization is excluded from hot-path measurement.
	if _, err := rl.ReservePacing(ctx, constraints); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		dec, err := rl.ReservePacing(ctx, constraints)
		if err != nil || !dec.Allowed {
			b.Fatalf("unexpected pacing decision: %+v err=%v", dec, err)
		}
	}
}

func BenchmarkRateLimit_MemoryGCRA_ReservePacing_Parallel(b *testing.B) {
	rl := anansi.NewMemoryRateLimiter()
	defer rl.Close()

	ctx := context.Background()
	const numHosts = 64
	hostConstraints := make([][]anansi.RateConstraint, numHosts)
	for i := range numHosts {
		hostConstraints[i] = []anansi.RateConstraint{
			{
				Scope: anansi.ScopeDomain,
				Key:   fmt.Sprintf("host-%02d.bench.local", i),
				Rule:  anansi.RateRule{Rate: 1e9, Burst: 1_000_000},
			},
		}
		_, _ = rl.ReservePacing(ctx, hostConstraints[i])
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			dec, err := rl.ReservePacing(ctx, hostConstraints[i&(numHosts-1)])
			if err != nil || !dec.Allowed {
				b.Fatalf("unexpected parallel pacing decision: %+v err=%v", dec, err)
			}
			i++
		}
	})
}

// --- 5. Multi-Scale Structured Item Pipeline (1k / 10k / 100k structs): Columnar vs []map[string]any ---

func makeProductItemsAny(n int) ([]any, []fixture.ProductItem) {
	typed := make([]fixture.ProductItem, n)
	untyped := make([]any, n)
	for i := range n {
		item := fixture.ProductItem{
			ID:        int64(i),
			SKU:       fmt.Sprintf("SKU-%06d", i),
			Title:     fmt.Sprintf("Anansi Benchmark Product #%d", i),
			Price:     fmt.Sprintf("$%d.%02d", 10+(i%900), (i*7)%100),
			Category:  "networking",
			LinkCount: fixture.LinksPerPage,
			URL:       fmt.Sprintf("http://127.0.0.1/page/%d", i),
		}
		typed[i] = item
		untyped[i] = item
	}
	return untyped, typed
}

func BenchmarkPipeline_AnansiColumnar_Any(b *testing.B) {
	for _, sc := range pipelineScales {
		b.Run(sc.name, func(b *testing.B) {
			itemsAny, _ := makeProductItemsAny(sc.count)
			// Warm compiled struct schema cache once (per-type sync.Map).
			if _, err := anansi.BuildItemBatchAny(anansi.OpSave, itemsAny[:1]); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				batch, err := anansi.BuildItemBatchAny(anansi.OpSave, itemsAny)
				if err != nil || batch.RowCount != sc.count {
					b.Fatalf("BuildItemBatchAny failed: err=%v rows=%v", err, batch)
				}
			}
		})
	}
}

func BenchmarkPipeline_AnansiColumnar_Typed(b *testing.B) {
	for _, sc := range pipelineScales {
		b.Run(sc.name, func(b *testing.B) {
			_, itemsTyped := makeProductItemsAny(sc.count)
			if _, err := anansi.BuildItemBatch(anansi.OpSave, itemsTyped[:1]); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				batch, err := anansi.BuildItemBatch(anansi.OpSave, itemsTyped)
				if err != nil || batch.RowCount != sc.count {
					b.Fatalf("BuildItemBatch failed: err=%v rows=%v", err, batch)
				}
			}
		})
	}
}

func BenchmarkPipeline_NaiveMapSlice(b *testing.B) {
	for _, sc := range pipelineScales {
		b.Run(sc.name, func(b *testing.B) {
			_, itemsTyped := makeProductItemsAny(sc.count)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				rows := make([]map[string]any, len(itemsTyped))
				for i, it := range itemsTyped {
					rows[i] = map[string]any{
						"id":         it.ID,
						"sku":        it.SKU,
						"title":      it.Title,
						"price":      it.Price,
						"category":   it.Category,
						"link_count": it.LinkCount,
						"url":        it.URL,
					}
				}
				if len(rows) != sc.count {
					b.Fatal("unexpected row count")
				}
			}
		})
	}
}

// --- 6. Decompression Throughput (ext/tls pooled gzip / brotli / zstd over loopback HTTP) ---

func compressFixture(b *testing.B, encoding string, raw []byte) []byte {
	b.Helper()
	var buf bytes.Buffer
	switch encoding {
	case "gzip":
		w := gzip.NewWriter(&buf)
		_, _ = w.Write(raw)
		_ = w.Close()
	case "br":
		w := brotli.NewWriter(&buf)
		_, _ = w.Write(raw)
		_ = w.Close()
	case "zstd":
		w, err := zstd.NewWriter(&buf)
		if err != nil {
			b.Fatal(err)
		}
		_, _ = w.Write(raw)
		_ = w.Close()
	default:
		b.Fatalf("unsupported encoding: %s", encoding)
	}
	return buf.Bytes()
}

func benchmarkExtTLSDecompress(b *testing.B, encoding string) {
	compressed := compressFixture(b, encoding, benchHTML)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Encoding", encoding)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(compressed)
	}))
	defer srv.Close()

	dl := anansitls.NewDownloader(
		anansitls.WithDisableHTTP2(true),
		anansitls.WithApplyProfileHeaders(false),
	)
	defer dl.Close()

	ctx := context.Background()
	req := anansi.NewRequest(srv.URL)
	attempt := &anansi.Attempt{Request: req}

	// Warm connection & pooled decoder once.
	if resp, err := dl.Download(ctx, attempt); err != nil || len(resp.Body) != len(benchHTML) {
		b.Fatalf("warmup failed: err=%v len=%d", err, len(resp.Body))
	}

	b.ReportAllocs()
	b.SetBytes(int64(len(benchHTML)))
	b.ResetTimer()
	for b.Loop() {
		resp, err := dl.Download(ctx, attempt)
		if err != nil {
			b.Fatal(err)
		}
		if len(resp.Body) != len(benchHTML) {
			b.Fatalf("decoded len=%d, want %d", len(resp.Body), len(benchHTML))
		}
	}
}

func BenchmarkDecompress_ExtTLS_Gzip(b *testing.B)   { benchmarkExtTLSDecompress(b, "gzip") }
func BenchmarkDecompress_ExtTLS_Brotli(b *testing.B) { benchmarkExtTLSDecompress(b, "br") }
func BenchmarkDecompress_ExtTLS_Zstd(b *testing.B)   { benchmarkExtTLSDecompress(b, "zstd") }
