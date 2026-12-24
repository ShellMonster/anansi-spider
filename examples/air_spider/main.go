package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// Article is a columnar output record implementing anansi.TableNamer.
type Article struct {
	ID    int64  `anansi:"id,unique" json:"id"`
	Title string `anansi:"title,update" json:"title"`
	URL   string `anansi:"url" json:"url"`
}

func (Article) TableName() string { return "articles" }

type articlePayload struct {
	ID    int64  `json:"id"`
	Title string `json:"title"`
}

type demoSpider struct {
	seedURL string
}

func (s *demoSpider) Name() string { return "air-spider-demo" }

// Seed yields initial crawl requests using Go 1.27's pull-based iter.Seq2.
func (s *demoSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs([]string{s.seedURL}, anansi.WithHandler("list"))
}

// Register binds handler functions to the spider's Router.
func (s *demoSpider) Register(r *anansi.Router) {
	r.Handle("list", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		for _, link := range anansi.ExtractLinks(resp) {
			if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("detail"))); err != nil {
				return err
			}
		}
		return nil
	})

	r.Handle("detail", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		payload, err := resp.JSON[articlePayload]()
		if err != nil {
			return err
		}
		return scope.EmitItem[Article](Article{
			ID:    payload.ID,
			Title: payload.Title,
			URL:   resp.URL,
		})
	})
}

func startLocalDemoServer() (string, func(context.Context) error, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/articles", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, `<!doctype html><html><body>
			<a href="/articles/1">Article 1</a>
			<a href="/articles/2">Article 2</a>
			<a href="/articles/3">Article 3</a>
			<a href="/articles/1">Duplicate Article 1</a>
		</body></html>`)
	})
	mux.HandleFunc("/articles/", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/articles/"))
		if err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":%d,"title":"Anansi Spider Guide #%d"}`, id, id)
	})

	srv := &http.Server{Handler: mux}
	go func() {
		_ = srv.Serve(ln)
	}()
	return "http://" + ln.Addr().String() + "/articles", srv.Shutdown, nil
}

func main() {
	outDir := flag.String("out", "", "directory for JSONL output (defaults to a temporary directory)")
	seedURL := flag.String("seed", "", "optional list page URL (defaults to built-in local demo server)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	target := *seedURL
	var shutdownSrv func(context.Context) error
	if target == "" {
		var err error
		target, shutdownSrv, err = startLocalDemoServer()
		if err != nil {
			logger.Error("failed to start local demo server", slog.Any("err", err))
			os.Exit(1)
		}
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = shutdownSrv(ctx)
		}()
	}

	dir := *outDir
	if dir == "" {
		var err error
		dir, err = os.MkdirTemp("", "anansi-air-spider-*")
		if err != nil {
			logger.Error("failed to create output directory", slog.Any("err", err))
			os.Exit(1)
		}
	}

	jsonlPipe := anansi.NewJSONLPipeline(dir)
	defer jsonlPipe.Close()

	eng, err := anansi.NewAirSpider(
		&demoSpider{seedURL: target},
		anansi.WithConcurrency(4),
		anansi.WithMemoryDedup(),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           20,
			Burst:          5,
			MaxConcurrency: 4,
		})),
		anansi.WithPipeline(jsonlPipe),
		anansi.WithLogger(logger),
		anansi.WithItemBatchSize(16),
		anansi.WithItemFlushInterval(50*time.Millisecond),
		anansi.WithPollInterval(20*time.Millisecond),
	)
	if err != nil {
		logger.Error("failed to construct AirSpider", slog.Any("err", err))
		os.Exit(1)
	}
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := eng.Start(ctx); err != nil {
		logger.Error("crawl failed", slog.Any("err", err))
		os.Exit(1)
	}
	if err := jsonlPipe.Close(); err != nil {
		logger.Error("failed to flush JSONL pipeline", slog.Any("err", err))
		os.Exit(1)
	}

	outFile := filepath.Join(dir, "articles.jsonl")
	data, err := os.ReadFile(outFile)
	if err != nil {
		logger.Error("failed to read output file", slog.String("path", outFile), slog.Any("err", err))
		os.Exit(1)
	}
	fmt.Printf("Wrote %s:\n%s", outFile, string(data))
}
