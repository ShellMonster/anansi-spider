// Command crawl_colly benchmarks gocolly/colly/v2 against the shared local
// mockserver using identical concurrency, CSS extraction, URL deduplication,
// and structured item emission as the anansi-spider and feapder runners.
package main

import (
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/benchmarks/fixture"
	"github.com/gocolly/colly/v2"
)

func main() {
	baseURL := flag.String("base-url", "http://127.0.0.1:8080", "mockserver base URL")
	expectedPages := flag.Int("pages", fixture.DefaultPages, "expected number of product pages")
	concurrency := flag.Int("concurrency", 16, "number of concurrent crawl workers")
	startupOnly := flag.Bool("startup-only", false, "initialize collector and exit immediately (cold startup measurement)")
	flag.Parse()

	c := colly.NewCollector(
		colly.Async(true),
	)
	// Match HTTPDownloader's keep-alive pool sizing so Colly is not handicapped
	// by Go's default http.Transport MaxIdleConnsPerHost=2.
	c.WithTransport(&http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        1024,
		MaxIdleConnsPerHost: 128,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   false,
	})
	c.SetRequestTimeout(15 * time.Second)
	if err := c.Limit(&colly.LimitRule{
		DomainGlob:  "*",
		Parallelism: *concurrency,
	}); err != nil {
		fmt.Fprintf(os.Stderr, "crawl_colly: set limit failed: %v\n", err)
		os.Exit(1)
	}

	var (
		mu      sync.Mutex
		seen    = make(map[int64]int, *expectedPages)
		writes  int64
		errCnt  atomic.Int64
	)

	c.OnError(func(_ *colly.Response, err error) {
		errCnt.Add(1)
		fmt.Fprintf(os.Stderr, "crawl_colly: request error: %v\n", err)
	})

	c.OnHTML("html", func(e *colly.HTMLElement) {
		rawURL := e.Request.URL.String()
		if strings.HasSuffix(e.Request.URL.Path, "/index") {
			e.ForEach("a[href]", func(_ int, a *colly.HTMLElement) {
				href := a.Attr("href")
				if strings.Contains(href, "/page/") {
					_ = e.Request.Visit(e.Request.AbsoluteURL(href))
				}
			})
			return
		}

		title := strings.TrimSpace(e.ChildText("h1.title"))
		price := strings.TrimSpace(e.ChildText("span.price"))
		sku := strings.TrimSpace(e.ChildText("span.sku"))
		category := strings.TrimSpace(e.ChildText("span.category"))

		var links []string
		e.ForEach("a[href]", func(_ int, a *colly.HTMLElement) {
			abs := e.Request.AbsoluteURL(a.Attr("href"))
			if abs != "" {
				links = append(links, abs)
			}
		})
		for _, link := range links {
			if strings.Contains(link, "/page/") {
				_ = e.Request.Visit(link)
			}
		}

		id, _ := fixture.PageIDFromURL(rawURL)
		item := fixture.ProductItem{
			ID:        id,
			SKU:       sku,
			Title:     title,
			Price:     price,
			Category:  category,
			LinkCount: len(links),
			URL:       rawURL,
		}

		mu.Lock()
		writes++
		seen[item.ID] = item.LinkCount
		mu.Unlock()
	})

	if *startupOnly {
		fmt.Println("ready")
		return
	}

	indexURL := strings.TrimRight(*baseURL, "/") + "/index"
	start := time.Now()
	if err := c.Visit(indexURL); err != nil {
		fmt.Fprintf(os.Stderr, "crawl_colly: seed visit failed: %v\n", err)
		os.Exit(1)
	}
	c.Wait()
	elapsed := time.Since(start)

	if errCnt.Load() > 0 {
		fmt.Fprintf(os.Stderr, "crawl_colly: encountered %d request errors\n", errCnt.Load())
		os.Exit(1)
	}
	uniqueItems := int64(len(seen))
	var idSum, linkSum int64
	for id, lc := range seen {
		idSum += id
		linkSum += int64(lc)
	}
	wantLinks := int64(*expectedPages) * fixture.LinksPerPage
	wantIDSum := int64(*expectedPages) * int64(*expectedPages-1) / 2
	if int(uniqueItems) != *expectedPages || linkSum != wantLinks || idSum != wantIDSum {
		fmt.Fprintf(
			os.Stderr,
			"crawl_colly: checksum mismatch: items=%d (want %d), links=%d (want %d), id_sum=%d (want %d), raw_writes=%d\n",
			uniqueItems, *expectedPages, linkSum, wantLinks, idSum, wantIDSum, writes,
		)
		os.Exit(1)
	}

	uniquePages := uniqueItems + 1 // N unique product pages + 1 /index page
	totalPages := writes + 1       // actual HTTP pages fetched (includes async dedup overlap)
	qps := float64(uniquePages) / elapsed.Seconds()
	rawQPS := float64(totalPages) / elapsed.Seconds()
	fmt.Printf(
		`{"framework":"colly/v2","pages":%d,"raw_pages":%d,"items":%d,"raw_writes":%d,"links":%d,"id_sum":%d,"elapsed_ms":%.3f,"qps":%.2f,"raw_qps":%.2f}`+"\n",
		uniquePages, totalPages, uniqueItems, writes, linkSum, idSum,
		float64(elapsed.Microseconds())/1000.0, qps, rawQPS,
	)
}
