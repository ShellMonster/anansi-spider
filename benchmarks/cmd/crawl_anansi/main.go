// Command crawl_anansi benchmarks anansi-spider's AirSpider against the shared
// local mockserver using identical concurrency, CSS extraction, URL
// deduplication, and structured item emission as the Colly and feapder runners.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/benchmarks/fixture"
	"github.com/ShellMonster/anansi-spider/ext/selector"
)

type countingPipeline struct {
	mu      sync.Mutex
	seen    map[int64]int
	batches atomic.Int64
	writes  atomic.Int64
}

func newCountingPipeline(expected int) *countingPipeline {
	return &countingPipeline{
		seen: make(map[int64]int, expected),
	}
}

func (p *countingPipeline) WriteBatch(_ context.Context, batch *anansi.ItemBatch) error {
	p.batches.Add(1)
	p.writes.Add(int64(batch.RowCount))
	// Idempotent Upsert keyed on unique ProductItem.ID (Invariant 5).
	p.mu.Lock()
	for _, raw := range batch.RawItems {
		if item, ok := raw.(fixture.ProductItem); ok {
			p.seen[item.ID] = item.LinkCount
		}
	}
	p.mu.Unlock()
	return nil
}

func (p *countingPipeline) summary() (uniqueItems, totalWrites, idSum, linkSum int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	uniqueItems = int64(len(p.seen))
	for id, links := range p.seen {
		idSum += id
		linkSum += int64(links)
	}
	return uniqueItems, p.writes.Load(), idSum, linkSum
}

func (p *countingPipeline) Close() error { return nil }

type benchSpider struct {
	indexURL string
	pages    atomic.Int64
}

func (s *benchSpider) Name() string { return "anansi-bench" }

func (s *benchSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs([]string{s.indexURL}, anansi.WithHandler("index"))
}

func (s *benchSpider) Register(r *anansi.Router) {
	r.Handle("index", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		doc := selector.New(resp)
		for _, link := range doc.CSS("a[href]").Links() {
			if strings.Contains(link, "/page/") {
				if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("page"))); err != nil {
					return err
				}
			}
		}
		return nil
	})

	r.Handle("page", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		doc := selector.New(resp)
		title := strings.TrimSpace(doc.CSS("h1.title").First())
		price := strings.TrimSpace(doc.CSS("span.price").First())
		sku := strings.TrimSpace(doc.CSS("span.sku").First())
		category := strings.TrimSpace(doc.CSS("span.category").First())
		links := doc.CSS("a[href]").Links()

		for _, link := range links {
			if strings.Contains(link, "/page/") {
				if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("page"))); err != nil {
					return err
				}
			}
		}

		id, _ := fixture.PageIDFromURL(resp.URL)
		s.pages.Add(1)
		return scope.EmitItem[fixture.ProductItem](fixture.ProductItem{
			ID:        id,
			SKU:       sku,
			Title:     title,
			Price:     price,
			Category:  category,
			LinkCount: len(links),
			URL:       resp.URL,
		})
	})
}

func main() {
	baseURL := flag.String("base-url", "http://127.0.0.1:8080", "mockserver base URL")
	expectedPages := flag.Int("pages", fixture.DefaultPages, "expected number of product pages")
	concurrency := flag.Int("concurrency", 16, "number of concurrent crawl workers")
	startupOnly := flag.Bool("startup-only", false, "initialize spider and exit immediately (cold startup measurement)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	pipe := newCountingPipeline(*expectedPages)
	dl := anansi.NewHTTPDownloader(
		anansi.WithDisableHTTP2(true),
		anansi.WithRequestTimeout(15*time.Second),
	)
	defer dl.Close()

	spider := &benchSpider{
		indexURL: strings.TrimRight(*baseURL, "/") + "/index",
	}

	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(*concurrency),
		anansi.WithDownloader(dl),
		anansi.WithMemoryBloomDedup(100_000, 0.00001),
		anansi.WithPipeline(pipe),
		anansi.WithLogger(logger),
		anansi.WithItemBatchSize(100),
		anansi.WithItemFlushInterval(5*time.Millisecond),
		anansi.WithRequestBatchSize(100),
		anansi.WithRequestFlushInterval(2*time.Millisecond),
		anansi.WithPollInterval(1*time.Millisecond),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "crawl_anansi: init failed: %v\n", err)
		os.Exit(1)
	}
	defer eng.Close()

	if *startupOnly {
		fmt.Println("ready")
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	start := time.Now()
	if err := eng.Start(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "crawl_anansi: crawl failed: %v\n", err)
		os.Exit(1)
	}
	elapsed := time.Since(start)

	uniqueItems, totalWrites, idSum, linkSum := pipe.summary()
	wantLinks := int64(*expectedPages) * fixture.LinksPerPage
	wantIDSum := int64(*expectedPages) * int64(*expectedPages-1) / 2
	if int(uniqueItems) != *expectedPages || linkSum != wantLinks || idSum != wantIDSum {
		fmt.Fprintf(
			os.Stderr,
			"crawl_anansi: checksum mismatch: items=%d (want %d), links=%d (want %d), id_sum=%d (want %d), raw_writes=%d\n",
			uniqueItems, *expectedPages, linkSum, wantLinks, idSum, wantIDSum, totalWrites,
		)
		os.Exit(1)
	}

	uniquePages := uniqueItems + 1 // N unique product pages + 1 /index page
	totalPages := totalWrites + 1  // actual HTTP pages fetched (includes Post-Ack at-least-once overlap)
	qps := float64(uniquePages) / elapsed.Seconds()
	rawQPS := float64(totalPages) / elapsed.Seconds()
	fmt.Printf(
		`{"framework":"anansi-spider","pages":%d,"raw_pages":%d,"items":%d,"raw_writes":%d,"batches":%d,"links":%d,"id_sum":%d,"elapsed_ms":%.3f,"qps":%.2f,"raw_qps":%.2f}`+"\n",
		uniquePages, totalPages, uniqueItems, totalWrites, pipe.batches.Load(), linkSum, idSum,
		float64(elapsed.Microseconds())/1000.0, qps, rawQPS,
	)
}
