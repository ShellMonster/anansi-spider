package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// PageRecord is a columnar output record emitted for every crawled page.
type PageRecord struct {
	Path  string `anansi:"path,unique" json:"path"`
	Depth int    `anansi:"depth" json:"depth"`
	Phase string `anansi:"phase,update" json:"phase"`
}

func (PageRecord) TableName() string { return "resumable_pages" }

type siteSpider struct {
	seedURL string
	phase   string
	mu      *sync.Mutex
	visited map[string]int
}

func (s *siteSpider) Name() string { return "resumable-checkpoint-demo" }

func (s *siteSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs([]string{s.seedURL}, anansi.WithHandler("page"))
}

func (s *siteSpider) Register(r *anansi.Router) {
	r.Handle("page", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		depth := anansi.RequestDepth(resp.Request)
		s.mu.Lock()
		s.visited[resp.URL]++
		s.mu.Unlock()

		for _, link := range anansi.ExtractLinks(resp) {
			if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("page"))); err != nil {
				return err
			}
		}
		return scope.EmitItem[PageRecord](PageRecord{
			Path:  resp.URL,
			Depth: depth,
			Phase: s.phase,
		})
	})
}

// newTwelvePageServer serves a 12-page tree reachable within maxDepth=2:
//
//	depth 0: /index (1 page)
//	depth 1: /section/1, /section/2, /section/3 (3 pages)
//	depth 2: /article/1..8 (8 pages) -> total 12 pages within depth <= 2
//	depth 3: /archive/1..8 (linked by articles, rejected by WithMaxDepth(2))
func newTwelvePageServer() *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/index", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, `<html><body>
			<a href="/section/1">Section 1</a>
			<a href="/section/2">Section 2</a>
			<a href="/section/3">Section 3</a>
		</body></html>`)
	})

	sectionArticles := map[string][]int{
		"/section/1": {1, 2, 3},
		"/section/2": {4, 5, 6},
		"/section/3": {7, 8},
	}
	mux.HandleFunc("/section/", func(w http.ResponseWriter, r *http.Request) {
		ids, ok := sectionArticles[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, "<html><body>")
		for _, id := range ids {
			_, _ = fmt.Fprintf(w, `<a href="/article/%d">Article %d</a>`, id, id)
		}
		_, _ = io.WriteString(w, "</body></html>")
	})

	mux.HandleFunc("/article/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		// Depth-3 link intentionally exceeds WithMaxDepth(2) and must be dropped.
		_, _ = fmt.Fprintf(w, `<html><body><h1>%s</h1><a href="/archive%s">Too Deep</a></body></html>`,
			r.URL.Path, r.URL.Path)
	})

	mux.HandleFunc("/archive/", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, `<html><body>depth-3 archive</body></html>`)
	})
	return httptest.NewServer(mux)
}

func main() {
	cpFlag := flag.String("checkpoint-dir", "", "checkpoint directory (defaults to a cleaned temp dir)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))

	srv := newTwelvePageServer()
	defer srv.Close()

	baseDir := *cpFlag
	if baseDir == "" {
		var err error
		baseDir, err = os.MkdirTemp("", "anansi-resumable-cp-*")
		if err != nil {
			fmt.Fprintf(os.Stderr, "create temp dir: %v\n", err)
			os.Exit(1)
		}
		defer os.RemoveAll(baseDir)
	}
	cpDir := filepath.Join(baseDir, "checkpoint")
	outDir := filepath.Join(baseDir, "out")

	jsonlPipe := anansi.NewJSONLPipeline(outDir)
	defer jsonlPipe.Close()

	var mu sync.Mutex
	visited := make(map[string]int)

	// --- Run 1: CrawlBudget stops cleanly after 5 requests and saves atomic WireEnvelope checkpoint ---
	ctx1, cancel1 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel1()

	eng1 := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithMemoryDedup(),
		anansi.WithCheckpointDir(cpDir),
		anansi.WithCrawlBudget(anansi.CrawlBudget{MaxRequests: 5}),
		anansi.WithMaxDepth(2),
		anansi.WithDepthPriority(-10), // negative delta = DFS (deeper pages scheduled first)
		anansi.WithPipeline(jsonlPipe),
		anansi.WithItemBatchSize(16),
		anansi.WithItemFlushInterval(20*time.Millisecond),
		anansi.WithPollInterval(10*time.Millisecond),
		anansi.WithRequestFlushInterval(10*time.Millisecond),
		anansi.WithLogger(logger),
	)
	if err := eng1.Run(ctx1, &siteSpider{seedURL: srv.URL + "/index", phase: "run-1", mu: &mu, visited: visited}); err != nil {
		fmt.Fprintf(os.Stderr, "Run 1 failed: %v\n", err)
		os.Exit(1)
	}
	run1Stats := eng1.Stats()
	_ = eng1.Close()

	snap, err := anansi.LoadCheckpoint(cpDir)
	if err != nil || snap == nil {
		fmt.Fprintf(os.Stderr, "LoadCheckpoint after Run 1 failed: snap=%v err=%v\n", snap, err)
		os.Exit(1)
	}
	cpInfo, _ := os.Stat(filepath.Join(cpDir, anansi.CheckpointFileName))
	fmt.Printf("Run 1 stopped at budget: downloaded=%d items=%d checkpoint=%s (%d bytes, pending=%d)\n",
		run1Stats.DownloadsSuccess, run1Stats.ItemsSaved, anansi.CheckpointFileName, cpInfo.Size(), len(snap.Pending))

	// --- Run 2: Brand-new Engine resumes from cpDir and finishes remaining pages without re-crawling ---
	ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()

	eng2 := anansi.NewEngine(
		anansi.WithConcurrency(4),
		anansi.WithMemoryDedup(),
		anansi.WithCheckpointDir(cpDir),
		anansi.WithMaxDepth(2),
		anansi.WithDepthPriority(-10),
		anansi.WithPipeline(jsonlPipe),
		anansi.WithItemBatchSize(16),
		anansi.WithItemFlushInterval(20*time.Millisecond),
		anansi.WithPollInterval(10*time.Millisecond),
		anansi.WithRequestFlushInterval(10*time.Millisecond),
		anansi.WithLogger(logger),
	)
	if err := eng2.Run(ctx2, &siteSpider{seedURL: srv.URL + "/index", phase: "run-2", mu: &mu, visited: visited}); err != nil {
		fmt.Fprintf(os.Stderr, "Run 2 failed: %v\n", err)
		os.Exit(1)
	}
	run2Stats := eng2.Stats()
	_ = eng2.Close()
	if err := jsonlPipe.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "close JSONLPipeline: %v\n", err)
		os.Exit(1)
	}

	duplicates := 0
	for _, count := range visited {
		if count > 1 {
			duplicates++
		}
	}
	fmt.Printf("Run 2 resumed cleanly:   downloaded=%d items=%d\n",
		run2Stats.DownloadsSuccess, run2Stats.ItemsSaved)
	fmt.Printf("Combined unique pages crawled (depth <= 2): %d/12 (re-crawled duplicates=%d)\n",
		len(visited), duplicates)
}
