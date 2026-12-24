package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// NewsArticle is a columnar item deduplicated by DeltaPipeline across crawl cycles.
type NewsArticle struct {
	ID      string `anansi:"id,unique" json:"id"`
	Title   string `anansi:"title,update" json:"title"`
	Summary string `anansi:"summary,update" json:"summary"`
	Source  string `anansi:"source" json:"source"`
}

func (NewsArticle) TableName() string { return "news_articles" }

type apiArticle struct {
	ID      string `json:"id"`
	Title   string `json:"title"`
	Summary string `json:"summary"`
}

// countingPipeline records how many rows survived DeltaPipeline filtering.
type countingPipeline struct {
	downstream anansi.Pipeline
	mu         sync.Mutex
	written    []string
}

func (p *countingPipeline) WriteBatch(ctx context.Context, batch *anansi.ItemBatch) error {
	if err := p.downstream.WriteBatch(ctx, batch); err != nil {
		return err
	}
	p.mu.Lock()
	for _, raw := range batch.RawItems {
		if art, ok := raw.(NewsArticle); ok {
			p.written = append(p.written, fmt.Sprintf("%s (%s)", art.ID, art.Title))
		}
	}
	p.mu.Unlock()
	return nil
}

func (p *countingPipeline) TakeWritten() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := append([]string(nil), p.written...)
	p.written = nil
	return out
}

func (p *countingPipeline) Close() error { return p.downstream.Close() }

type deltaSpider struct {
	baseURL string
	httpCli *http.Client
}

func (s *deltaSpider) Name() string { return "delta-sitemap-demo" }

// Seed streams URLs from both a gzipped XML sitemap (.xml.gz) and an RSS 2.0 feed.
func (s *deltaSpider) Seed(ctx context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		smReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL+"/sitemap.xml.gz", nil)
		smResp, err := s.httpCli.Do(smReq)
		if err != nil {
			yield(nil, err)
			return
		}
		defer smResp.Body.Close()

		for entry, err := range anansi.ParseSitemap(smResp.Body) {
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(anansi.NewRequest(entry.Loc, anansi.WithHandler("article")), nil) {
				return
			}
		}

		feedReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL+"/feed.xml", nil)
		feedResp, err := s.httpCli.Do(feedReq)
		if err != nil {
			yield(nil, err)
			return
		}
		defer feedResp.Body.Close()

		for entry, err := range anansi.ParseFeed(feedResp.Body) {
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

func (s *deltaSpider) Register(r *anansi.Router) {
	r.Handle("article", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		art, err := resp.JSON[apiArticle]()
		if err != nil {
			return err
		}
		return scope.EmitItem[NewsArticle](NewsArticle{
			ID:      art.ID,
			Title:   art.Title,
			Summary: art.Summary,
			Source:  resp.URL,
		})
	})
}

type demoOrigin struct {
	server  *httptest.Server
	cycle   atomic.Int32
	hits200 atomic.Int32
	hits304 atomic.Int32
}

func newDeltaDemoOrigin() *demoOrigin {
	o := &demoOrigin{}
	o.cycle.Store(1)

	mux := http.NewServeMux()
	mux.HandleFunc("/sitemap.xml.gz", func(w http.ResponseWriter, r *http.Request) {
		base := "http://" + r.Host
		xmlBody := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <url><loc>%s/articles/sm-1</loc><lastmod>2026-01-01</lastmod></url>
  <url><loc>%s/articles/sm-2</loc><lastmod>2026-01-02</lastmod></url>
</urlset>`, base, base)
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		_, _ = io.WriteString(gz, xmlBody)
		_ = gz.Close()
		w.Header().Set("Content-Type", "application/gzip")
		_, _ = w.Write(buf.Bytes())
	})

	mux.HandleFunc("/feed.xml", func(w http.ResponseWriter, r *http.Request) {
		base := "http://" + r.Host
		rss := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>Anansi News</title>
  <item><title>Feed 1</title><link>%s/articles/rss-1</link><guid>rss-1</guid></item>
  <item><title>Feed 2</title><link>%s/articles/rss-2</link><guid>rss-2</guid></item>
</channel></rss>`, base, base)
		w.Header().Set("Content-Type", "application/rss+xml; charset=utf-8")
		_, _ = io.WriteString(w, rss)
	})

	mux.HandleFunc("/articles/", func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimPrefix(r.URL.Path, "/articles/")
		cycle := o.cycle.Load()

		// sm-1 & sm-2 keep stable ETags across cycles -> 304 Not Modified on Run 2.
		// rss-1 omits ETag and returns identical payload -> 200 OK, skipped by DeltaPipeline.
		// rss-2 changes both ETag and payload on Run 2 -> 200 OK, written by DeltaPipeline.
		etag := fmt.Sprintf(`"%s-v1"`, id)
		title := fmt.Sprintf("Article %s (v1)", id)
		if id == "rss-1" {
			etag = ""
		}
		if id == "rss-2" && cycle >= 2 {
			etag = `"rss-2-v2"`
			title = "Article rss-2 (v2 UPDATED)"
		}

		if etag != "" && r.Header.Get("If-None-Match") == etag {
			o.hits304.Add(1)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		o.hits200.Add(1)
		if etag != "" {
			w.Header().Set("ETag", etag)
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = fmt.Fprintf(w, `{"id":%q,"title":%q,"summary":"Incremental demo payload for %s"}`, id, title, id)
	})

	o.server = httptest.NewServer(mux)
	return o
}

func runCycle(
	ctx context.Context,
	origin *demoOrigin,
	freshness anansi.FreshnessStore,
	deltaPipe anansi.Pipeline,
	logger *slog.Logger,
) error {
	eng := anansi.NewEngine(
		anansi.WithConcurrency(4),
		anansi.WithMiddleware(anansi.ConditionalFetchMiddleware(
			freshness,
			anansi.WithConditionalDropNotModified(true),
		)),
		anansi.WithPipeline(deltaPipe),
		anansi.WithItemBatchSize(8),
		anansi.WithItemFlushInterval(20*time.Millisecond),
		anansi.WithPollInterval(10*time.Millisecond),
		anansi.WithLogger(logger),
	)
	defer eng.Close()
	return eng.Run(ctx, &deltaSpider{baseURL: origin.server.URL, httpCli: origin.server.Client()})
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))

	origin := newDeltaDemoOrigin()
	defer origin.server.Close()

	tmpDir, err := os.MkdirTemp("", "anansi-delta-sitemap-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create temp dir: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(tmpDir)

	freshness := anansi.NewMemoryFreshnessStore(anansi.WithFreshnessMaxEntries(1024))
	defer freshness.Close()

	jsonlPipe := anansi.NewJSONLPipeline(tmpDir)
	counter := &countingPipeline{downstream: jsonlPipe}
	deltaPipe := anansi.NewDeltaPipeline(counter, freshness, anansi.WithDeltaTTL(time.Hour))
	defer deltaPipe.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Run 1: Initial discovery from sitemap.xml.gz + feed.xml -> all 4 articles fetched and written.
	if err := runCycle(ctx, origin, freshness, deltaPipe, logger); err != nil {
		fmt.Fprintf(os.Stderr, "Run 1 failed: %v\n", err)
		os.Exit(1)
	}
	run1Written := counter.TakeWritten()
	fmt.Printf("Run 1: HTTP 200=%d, HTTP 304=%d, DeltaPipeline wrote %d rows: %v\n",
		origin.hits200.Swap(0), origin.hits304.Swap(0), len(run1Written), run1Written)

	// Run 2: Only rss-2 changes; sm-1/sm-2 return 304 Not Modified; rss-1 is unchanged in DeltaPipeline.
	origin.cycle.Store(2)
	if err := runCycle(ctx, origin, freshness, deltaPipe, logger); err != nil {
		fmt.Fprintf(os.Stderr, "Run 2 failed: %v\n", err)
		os.Exit(1)
	}
	run2Written := counter.TakeWritten()
	if err := counter.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "close pipeline: %v\n", err)
		os.Exit(1)
	}

	rawOut, _ := os.ReadFile(filepath.Join(tmpDir, "news_articles.jsonl"))
	fmt.Printf("Run 2: HTTP 200=%d, HTTP 304=%d, DeltaPipeline wrote %d row:  %v\n",
		origin.hits200.Load(), origin.hits304.Load(), len(run2Written), run2Written)
	fmt.Printf("JSONL log lines persisted across both cycles: %d\n",
		len(strings.Split(strings.TrimSpace(string(rawOut)), "\n")))
}
