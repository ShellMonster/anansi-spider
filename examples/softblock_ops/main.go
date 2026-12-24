package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type apiItem struct {
	ID    string `json:"id"`
	Value string `json:"value"`
}

type opsSpider struct {
	baseURL    string
	blobs      *anansi.FSBlobStore
	firstHitCh chan struct{}
	once       sync.Once
	mu         sync.Mutex
	items      []string
	blobMetas  []anansi.BlobMeta
}

func (s *opsSpider) Name() string { return "softblock-ops-demo" }

func (s *opsSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	reqs := []*anansi.Request{
		anansi.NewRequest(s.baseURL+"/api/items/1", anansi.WithHandler("api"), anansi.WithMaxRetries(2)),
		anansi.NewRequest(s.baseURL+"/api/items/2", anansi.WithHandler("api"), anansi.WithMaxRetries(2)),
		anansi.NewRequest(s.baseURL+"/api/items/3", anansi.WithHandler("api"), anansi.WithMaxRetries(2)),
		anansi.NewRequest(s.baseURL+"/assets/logo-v1.bin", anansi.WithHandler("blob"), anansi.WithBodyMode(anansi.BodyStream)),
		anansi.NewRequest(s.baseURL+"/assets/logo-copy.bin", anansi.WithHandler("blob"), anansi.WithBodyMode(anansi.BodyStream)),
	}
	return anansi.SeedRequests(reqs...)
}

func (s *opsSpider) Register(r *anansi.Router) {
	r.Handle("api", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
		s.once.Do(func() { close(s.firstHitCh) })
		item, err := resp.JSON[apiItem]()
		if err != nil {
			return err
		}
		s.mu.Lock()
		s.items = append(s.items, fmt.Sprintf("%s=%s", item.ID, item.Value))
		s.mu.Unlock()
		return nil
	})

	r.Handle("blob", func(ctx context.Context, _ *anansi.Scope, resp *anansi.Response) error {
		defer resp.Close()
		meta, err := s.blobs.PutStream(ctx, resp.URL, resp.BodyStream)
		if err != nil {
			return err
		}
		s.mu.Lock()
		s.blobMetas = append(s.blobMetas, meta)
		s.mu.Unlock()
		return nil
	})
}

func newWAFAndAssetServer() (*httptest.Server, *atomic.Int32) {
	var apiCalls atomic.Int32
	var softBlocks atomic.Int32
	sharedAsset := []byte(strings.Repeat("ANANSI-BINARY-ASSET-PAYLOAD-", 128))

	mux := http.NewServeMux()
	mux.HandleFunc("/api/items/", func(w http.ResponseWriter, r *http.Request) {
		n := apiCalls.Add(1)
		id := strings.TrimPrefix(r.URL.Path, "/api/items/")
		// Inject an HTTP 200 WAF interstitial challenge on the 2nd API call.
		if n == 2 {
			softBlocks.Add(1)
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = io.WriteString(w, "<html><body><h1>WAF CHALLENGE</h1><p>Please verify session</p></body></html>")
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = fmt.Fprintf(w, `{"id":%q,"value":"ok-attempt-%d"}`, id, n)
	})

	mux.HandleFunc("/assets/", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(sharedAsset)
	})

	return httptest.NewServer(mux), &softBlocks
}

func fetchAdmin(cli *http.Client, url string) (int, string, error) {
	resp, err := cli.Get(url)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, "", err
	}
	return resp.StatusCode, string(body), nil
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))

	targetSrv, softBlocks := newWAFAndAssetServer()
	defer targetSrv.Close()

	blobDir, err := os.MkdirTemp("", "anansi-softblock-ops-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create temp dir: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(blobDir)

	blobStore, err := anansi.NewFSBlobStore(blobDir, anansi.WithBlobMaxBytes(1<<20))
	if err != nil {
		fmt.Fprintf(os.Stderr, "construct FSBlobStore: %v\n", err)
		os.Exit(1)
	}
	defer blobStore.Close()

	dl := anansi.NewHTTPDownloader(
		anansi.WithCookies(true),
		anansi.WithRequestTimeout(5*time.Second),
	)
	defer dl.Close()

	picker := anansi.NewProfilePicker(anansi.WithSessionTTL(10 * time.Minute))
	breaker := anansi.NewHostBreaker(
		anansi.WithBreakerBase(15*time.Millisecond),
		anansi.WithBreakerMax(100*time.Millisecond),
	)
	sessionPool := anansi.NewSessionPool(
		anansi.WithSessionMaxErrors(2),
		anansi.WithSessionEvictors(dl, picker),
	)
	defer sessionPool.Close()

	wafClassifier := anansi.ResponseClassifierMiddleware(func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
		if len(resp.Body) > 0 && strings.Contains(string(resp.Body), "WAF CHALLENGE") {
			return anansi.SoftBlock(
				"http-200 waf challenge",
				anansi.WithSoftBlockStatus(resp.StatusCode),
				anansi.WithSoftBlockCooldown(15*time.Millisecond),
			)
		}
		return nil
	})

	eng := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithDownloader(dl),
		anansi.WithSessionPool(sessionPool),
		anansi.WithMiddleware(
			anansi.IdentityMiddleware(picker),
			anansi.BreakerMiddleware(breaker),
			wafClassifier,
		),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           30,
			Burst:          1,
			MaxConcurrency: 1,
		})),
		anansi.WithRetryBackoff(15*time.Millisecond),
		anansi.WithPollInterval(10*time.Millisecond),
		anansi.WithLogger(logger),
	)
	defer eng.Close()

	// Mount read-only Day-2 observability endpoints (/healthz, /stats, /metrics).
	adminSrv := httptest.NewServer(anansi.NewAdminHandler(anansi.WithAdminEngine(eng)))
	defer adminSrv.Close()

	spider := &opsSpider{
		baseURL:    targetSrv.URL,
		blobs:      blobStore,
		firstHitCh: make(chan struct{}),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Exercise Engine.Pause() / Resume() and live admin inspection mid-crawl.
	var opsWg sync.WaitGroup
	opsWg.Go(func() {
		select {
		case <-spider.firstHitCh:
		case <-ctx.Done():
			return
		}
		eng.Pause()
		code, health, _ := fetchAdmin(adminSrv.Client(), adminSrv.URL+"/healthz")
		fmt.Printf("Mid-crawl Pause(): paused=%v GET /healthz -> %d %s\n", eng.Paused(), code, strings.TrimSpace(health))
		time.Sleep(25 * time.Millisecond)
		eng.Resume()
		fmt.Printf("Mid-crawl Resume(): paused=%v\n", eng.Paused())
	})

	if err := eng.Run(ctx, spider); err != nil {
		fmt.Fprintf(os.Stderr, "engine run failed: %v\n", err)
		os.Exit(1)
	}
	opsWg.Wait()

	_, statsJSON, _ := fetchAdmin(adminSrv.Client(), adminSrv.URL+"/stats")
	_, metricsText, _ := fetchAdmin(adminSrv.Client(), adminSrv.URL+"/metrics")

	var statsMap map[string]any
	_ = json.Unmarshal([]byte(statsJSON), &statsMap)
	metricLines := 0
	for line := range strings.SplitSeq(metricsText, "\n") {
		if strings.HasPrefix(line, "anansi_") {
			metricLines++
		}
	}

	fmt.Printf("WAF soft-blocks handled & retried: %d, API items collected: %d (%v)\n",
		softBlocks.Load(), len(spider.items), spider.items)
	fmt.Printf("Admin /stats keys=%d (downloads_success=%v), /metrics series=%d\n",
		len(statsMap), statsMap["downloads_success"], metricLines)
	for i, m := range spider.blobMetas {
		fmt.Printf("FSBlobStore blob #%d: size=%d sha256=%s... deduped=%v\n",
			i+1, m.Size, m.SHA256[:12], m.Deduped)
	}
}
