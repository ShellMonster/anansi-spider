package main

import (
	"compress/gzip"
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// ListContext carries strongly typed pagination metadata across request hops.
type ListContext struct {
	Category string `json:"category"`
	Page     int    `json:"page"`
}

// ProductRow is a columnar output record written to rotated gzipped CSV files.
type ProductRow struct {
	SKU      string  `anansi:"sku,unique" json:"sku"`
	Category string  `anansi:"category" json:"category"`
	Page     int     `anansi:"page" json:"page"`
	Title    string  `anansi:"title,update" json:"title"`
	Price    float64 `anansi:"price,update" json:"price"`
	URL      string  `anansi:"url" json:"url"`
}

func (ProductRow) TableName() string { return "catalog_products" }

var listCtxKey = anansi.NewMetaKey[ListContext]("catalog_list_ctx")

type listPagePayload struct {
	Category string   `json:"category"`
	Page     int      `json:"page"`
	NextPage int      `json:"next_page"`
	Items    []string `json:"items"`
}

type detailPayload struct {
	SKU   string  `json:"sku"`
	Title string  `json:"title"`
	Price float64 `json:"price"`
}

type catalogSpider struct {
	baseURL    string
	categories []string
}

func (s *catalogSpider) Name() string { return "pagination-meta-demo" }

func (s *catalogSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		for _, cat := range s.categories {
			req := anansi.NewRequest(
				fmt.Sprintf("%s/api/catalog?category=%s&page=1", s.baseURL, cat),
				anansi.WithHandler("list"),
			)
			if err := req.SetMeta(listCtxKey, ListContext{Category: cat, Page: 1}); err != nil {
				yield(nil, err)
				return
			}
			if !yield(req, nil) {
				return
			}
		}
	}
}

func (s *catalogSpider) Register(r *anansi.Router) {
	r.Handle("list", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		page, err := resp.JSON[listPagePayload]()
		if err != nil {
			return err
		}
		ctxMeta, ok := resp.Request.Meta(listCtxKey)
		if !ok {
			ctxMeta = ListContext{Category: page.Category, Page: page.Page}
		}

		for _, sku := range page.Items {
			detailReq := anansi.NewRequest(
				fmt.Sprintf("%s/api/items/%s", s.baseURL, sku),
				anansi.WithHandler("detail"),
			)
			if err := detailReq.SetMeta(listCtxKey, ctxMeta); err != nil {
				return err
			}
			if err := scope.EmitRequest(detailReq); err != nil {
				return err
			}
		}

		if page.NextPage > 0 {
			nextReq := anansi.NewRequest(
				fmt.Sprintf("%s/api/catalog?category=%s&page=%d", s.baseURL, ctxMeta.Category, page.NextPage),
				anansi.WithHandler("list"),
			)
			if err := nextReq.SetMeta(listCtxKey, ListContext{Category: ctxMeta.Category, Page: page.NextPage}); err != nil {
				return err
			}
			return scope.EmitRequest(nextReq)
		}
		return nil
	})

	r.Handle("detail", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		item, err := resp.JSON[detailPayload]()
		if err != nil {
			return err
		}
		ctxMeta, _ := resp.Request.Meta(listCtxKey)
		return scope.EmitItem[ProductRow](ProductRow{
			SKU:      item.SKU,
			Category: ctxMeta.Category,
			Page:     ctxMeta.Page,
			Title:    item.Title,
			Price:    item.Price,
			URL:      resp.URL,
		})
	})
}

func newDemoServer() *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/catalog", func(w http.ResponseWriter, r *http.Request) {
		cat := r.URL.Query().Get("category")
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		if cat == "" || page < 1 || page > 2 {
			http.NotFound(w, r)
			return
		}
		nextPage := 0
		if page < 2 {
			nextPage = page + 1
		}
		items := make([]string, 0, 4)
		for i := 1; i <= 4; i++ {
			items = append(items, fmt.Sprintf("%s-p%d-%02d", cat, page, i))
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = fmt.Fprintf(w, `{"category":%q,"page":%d,"next_page":%d,"items":[%q,%q,%q,%q]}`,
			cat, page, nextPage, items[0], items[1], items[2], items[3])
	})

	mux.HandleFunc("/api/items/", func(w http.ResponseWriter, r *http.Request) {
		sku := strings.TrimPrefix(r.URL.Path, "/api/items/")
		price := 14.50 + float64(len(sku))
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = fmt.Fprintf(w, `{"sku":%q,"title":"Catalog Product %s","price":%.2f}`, sku, strings.ToUpper(sku), price)
	})
	return httptest.NewServer(mux)
}

func readGzippedCSVRows(path string) (int, []string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, nil, err
	}
	defer f.Close()

	gz, err := gzip.NewReader(f)
	if err != nil {
		return 0, nil, err
	}
	defer gz.Close()

	records, err := csv.NewReader(io.LimitReader(gz, 1<<20)).ReadAll()
	if err != nil {
		return 0, nil, err
	}
	if len(records) <= 1 {
		return 0, nil, nil
	}
	return len(records) - 1, records[1], nil
}

func main() {
	outDir := flag.String("out", "", "directory for rotated .csv.gz output (defaults to a cleaned temp dir)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))

	srv := newDemoServer()
	defer srv.Close()

	parsed, err := url.Parse(srv.URL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "parse demo server url: %v\n", err)
		os.Exit(1)
	}

	dir := *outDir
	if dir == "" {
		dir, err = os.MkdirTemp("", "anansi-pagination-meta-*")
		if err != nil {
			fmt.Fprintf(os.Stderr, "create temp dir: %v\n", err)
			os.Exit(1)
		}
		defer os.RemoveAll(dir)
	}

	csvPipe := anansi.NewCSVPipeline(
		dir,
		anansi.WithCSVGzip(true),
		anansi.WithCSVMaxFileBytes(320),
	)
	defer csvPipe.Close()

	// Per-host GCRA pacing with randomized [MinInterval, MaxInterval] spacing.
	eng, err := anansi.NewAirSpider(
		&catalogSpider{baseURL: srv.URL, categories: []string{"books", "hardware"}},
		anansi.WithConcurrency(4),
		anansi.WithMemoryDedup(),
		anansi.WithRateLimit(anansi.DomainPolicyRule(parsed.Hostname(), anansi.RateRule{
			Rate:           100,
			Burst:          4,
			MaxConcurrency: 4,
			MinInterval:    5 * time.Millisecond,
			MaxInterval:    12 * time.Millisecond,
		})),
		anansi.WithPipeline(csvPipe),
		anansi.WithItemBatchSize(4),
		anansi.WithItemFlushInterval(20*time.Millisecond),
		anansi.WithPollInterval(10*time.Millisecond),
		anansi.WithLogger(logger),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "construct AirSpider: %v\n", err)
		os.Exit(1)
	}
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := eng.Start(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "crawl failed: %v\n", err)
		os.Exit(1)
	}
	if err := csvPipe.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "close CSVPipeline: %v\n", err)
		os.Exit(1)
	}

	files, err := filepath.Glob(filepath.Join(dir, "*.csv.gz"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "glob csv.gz: %v\n", err)
		os.Exit(1)
	}
	sort.Strings(files)

	totalRows := 0
	fmt.Printf("Crawled %d requests across 2 categories x 2 pages into %d rotated .csv.gz files:\n",
		eng.Stats().DownloadsSuccess, len(files))
	for _, path := range files {
		info, _ := os.Stat(path)
		rows, sample, err := readGzippedCSVRows(path)
		if err != nil {
			fmt.Fprintf(os.Stderr, "read %s: %v\n", path, err)
			os.Exit(1)
		}
		totalRows += rows
		fmt.Printf("  - %s (%d bytes, %d rows) sample=%v\n", filepath.Base(path), info.Size(), rows, sample)
	}
	fmt.Printf("Total catalog rows exported: %d\n", totalRows)
}
