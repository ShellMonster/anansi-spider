package anansi_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	json "encoding/json/v2"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type e2eArticle struct {
	ID    int64  `anansi:"id,unique"`
	Title string `anansi:"title,update"`
	URL   string `anansi:"url"`
}

func (e2eArticle) TableName() string { return "articles" }

type e2eArticleStats struct {
	ID    int64 `anansi:"id,unique"`
	Views int   `anansi:"views,update"`
}

func (e2eArticleStats) TableName() string { return "article_stats" }

type e2eArticlePayload struct {
	ID    int64  `json:"id"`
	Title string `json:"title"`
	Views int    `json:"views"`
}

type e2eSpider struct {
	name     string
	seeds    []*anansi.Request
	register func(r *anansi.Router)
}

func (s *e2eSpider) Name() string { return s.name }

func (s *e2eSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		for _, req := range s.seeds {
			if !yield(req, nil) {
				return
			}
		}
	}
}

func (s *e2eSpider) Register(r *anansi.Router) { s.register(r) }

type batchSpyPipeline struct {
	mu      sync.Mutex
	batches []*anansi.ItemBatch
}

func (p *batchSpyPipeline) WriteBatch(_ context.Context, batch *anansi.ItemBatch) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	cp := *batch
	cp.Columns = slices.Clone(batch.Columns)
	cp.UniqueKeys = slices.Clone(batch.UniqueKeys)
	cp.UpdateCols = slices.Clone(batch.UpdateCols)
	p.batches = append(p.batches, &cp)
	return nil
}

func (p *batchSpyPipeline) Close() error { return nil }

func TestE2EMultiStageCrawlCSVJSONLAndAfterItems(t *testing.T) {
	var detailHits [4]atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/list":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = io.WriteString(w, `<!doctype html><html><body>
				<a href="/article/1">One</a>
				<a href="/article/2">Two</a>
				<a href="/article/3">Three</a>
				<a href="/article/1">Duplicate One</a>
			</body></html>`)
		case "/article/1", "/article/2", "/article/3":
			idStr := strings.TrimPrefix(r.URL.Path, "/article/")
			id, _ := strconv.Atoi(idStr)
			detailHits[id].Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"id":%d,"title":"Article %d","views":%d}`, id, id, id*100)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	outDir := t.TempDir()
	csvPipe := anansi.NewCSVPipeline(outDir)
	defer csvPipe.Close()
	jsonlPipe := anansi.NewJSONLPipeline(outDir)
	defer jsonlPipe.Close()
	spyPipe := &batchSpyPipeline{}

	var (
		afterItemsCount atomic.Int32
		afterReqsCount  atomic.Int32
		postWriteErrors sync.Mutex
		callbackErrs    []string
	)

	spider := &e2eSpider{
		name: "e2e-articles",
		seeds: []*anansi.Request{
			anansi.NewRequest(srv.URL+"/list", anansi.WithHandler("list")),
		},
		register: func(r *anansi.Router) {
			r.Handle("list", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				links := anansi.ExtractLinks(resp)
				for _, link := range links {
					if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("detail"))); err != nil {
						return err
					}
				}
				scope.AfterRequests(func(context.Context) error {
					afterReqsCount.Add(1)
					return nil
				})
				return nil
			})

			r.Handle("detail", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				payload, err := resp.JSON[e2eArticlePayload]()
				if err != nil {
					return err
				}
				article := e2eArticle{
					ID:    payload.ID,
					Title: payload.Title,
					URL:   resp.URL,
				}
				if err := scope.EmitItem(article); err != nil {
					return err
				}
				stats := e2eArticleStats{
					ID:    payload.ID,
					Views: payload.Views,
				}
				if err := scope.EmitUpdateItem(stats, "views"); err != nil {
					return err
				}
				scope.AfterItems(func(context.Context) error {
					afterItemsCount.Add(1)
					// Verify files already contain this article strictly before AfterItems runs.
					csvBytes, err := os.ReadFile(filepath.Join(outDir, "articles.csv"))
					if err != nil || !strings.Contains(string(csvBytes), article.Title) {
						postWriteErrors.Lock()
						callbackErrs = append(callbackErrs, fmt.Sprintf("articles.csv missing %q during AfterItems (err=%v)", article.Title, err))
						postWriteErrors.Unlock()
					}
					jsonlBytes, err := os.ReadFile(filepath.Join(outDir, "articles.jsonl"))
					if err != nil || !strings.Contains(string(jsonlBytes), article.Title) {
						postWriteErrors.Lock()
						callbackErrs = append(callbackErrs, fmt.Sprintf("articles.jsonl missing %q during AfterItems (err=%v)", article.Title, err))
						postWriteErrors.Unlock()
					}
					return nil
				})
				return nil
			})
		},
	}

	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(3),
		anansi.WithMemoryDedup(),
		anansi.WithPipeline(csvPipe, jsonlPipe, spyPipe),
		anansi.WithItemBatchSize(2),
		anansi.WithItemFlushInterval(20*time.Millisecond),
		anansi.WithRequestBatchSize(4),
		anansi.WithRequestFlushInterval(20*time.Millisecond),
		anansi.WithPollInterval(10*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewAirSpider failed: %v", err)
	}
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := eng.Start(ctx); err != nil {
		t.Fatalf("Engine.Start failed: %v", err)
	}
	if err := csvPipe.Close(); err != nil {
		t.Fatalf("csvPipe.Close failed: %v", err)
	}
	if err := jsonlPipe.Close(); err != nil {
		t.Fatalf("jsonlPipe.Close failed: %v", err)
	}

	// Verify duplicate /article/1 link was fetched only once.
	for id := 1; id <= 3; id++ {
		if got := detailHits[id].Load(); got != 1 {
			t.Fatalf("article %d hit count = %d, want 1", id, got)
		}
	}

	if got := afterReqsCount.Load(); got != 1 {
		t.Fatalf("AfterRequests count = %d, want 1", got)
	}
	if got := afterItemsCount.Load(); got != 3 {
		t.Fatalf("AfterItems count = %d, want 3", got)
	}
	if len(callbackErrs) > 0 {
		t.Fatalf("AfterItems post-write check failed: %v", callbackErrs)
	}

	// Verify compiled schema extractor metadata (UniqueKeys & OpUpdate UpdateCols).
	var sawArticleSave, sawStatsUpdate bool
	for _, b := range spyPipe.batches {
		if b.Table == "articles" && b.Op == anansi.OpSave {
			if !slices.Equal(b.UniqueKeys, []string{"id"}) {
				t.Fatalf("articles UniqueKeys = %v, want [id]", b.UniqueKeys)
			}
			sawArticleSave = true
		}
		if b.Table == "article_stats" && b.Op == anansi.OpUpdate {
			if !slices.Equal(b.UniqueKeys, []string{"id"}) || !slices.Equal(b.UpdateCols, []string{"views"}) {
				t.Fatalf("article_stats batch mismatch: unique=%v update=%v", b.UniqueKeys, b.UpdateCols)
			}
			sawStatsUpdate = true
		}
	}
	if !sawArticleSave || !sawStatsUpdate {
		t.Fatalf("expected both articles save (%v) and article_stats update (%v)", sawArticleSave, sawStatsUpdate)
	}

	// Verify exact CSV file contents on disk.
	csvFile, err := os.Open(filepath.Join(outDir, "articles.csv"))
	if err != nil {
		t.Fatalf("open articles.csv: %v", err)
	}
	defer csvFile.Close()
	records, err := csv.NewReader(csvFile).ReadAll()
	if err != nil {
		t.Fatalf("parse articles.csv: %v", err)
	}
	if len(records) != 4 {
		t.Fatalf("articles.csv rows = %d (including header), want 4: %v", len(records), records)
	}
	if !slices.Equal(records[0], []string{"id", "title", "url"}) {
		t.Fatalf("articles.csv header = %v, want [id title url]", records[0])
	}
	rows := records[1:]
	slices.SortFunc(rows, func(a, b []string) int { return strings.Compare(a[0], b[0]) })
	for i, id := range []int{1, 2, 3} {
		want := []string{strconv.Itoa(id), fmt.Sprintf("Article %d", id), fmt.Sprintf("%s/article/%d", srv.URL, id)}
		if !slices.Equal(rows[i], want) {
			t.Fatalf("articles.csv row %d = %v, want %v", i, rows[i], want)
		}
	}

	// Verify exact JSONL file contents on disk.
	jsonlFile, err := os.Open(filepath.Join(outDir, "articles.jsonl"))
	if err != nil {
		t.Fatalf("open articles.jsonl: %v", err)
	}
	defer jsonlFile.Close()
	type articleJSON struct {
		ID    int64  `json:"id"`
		Title string `json:"title"`
		URL   string `json:"url"`
	}
	var gotJSON []articleJSON
	scanner := bufio.NewScanner(jsonlFile)
	for scanner.Scan() {
		var row articleJSON
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			t.Fatalf("unmarshal jsonl line %q: %v", scanner.Text(), err)
		}
		gotJSON = append(gotJSON, row)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan articles.jsonl: %v", err)
	}
	if len(gotJSON) != 3 {
		t.Fatalf("articles.jsonl lines = %d, want 3", len(gotJSON))
	}
	slices.SortFunc(gotJSON, func(a, b articleJSON) int { return int(a.ID - b.ID) })
	for i, id := range []int64{1, 2, 3} {
		want := articleJSON{
			ID:    id,
			Title: fmt.Sprintf("Article %d", id),
			URL:   fmt.Sprintf("%s/article/%d", srv.URL, id),
		}
		if gotJSON[i] != want {
			t.Fatalf("articles.jsonl row %d = %+v, want %+v", i, gotJSON[i], want)
		}
	}
}

func TestE2ERateLimiting429RetryAfterAndDomainFairness(t *testing.T) {
	var slow1Hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow/1" {
			hit := slow1Hits.Add(1)
			if hit == 1 {
				// First hit: explicit 1s Retry-After triggers CooldownBucket + NackDefer.
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			if hit == 2 {
				// Second hit: another 429; with MaxRetries=1 this proves NackDefer
				// NEVER increments Lease.Failures (otherwise attempt 2 would dead-letter!).
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, r.URL.Path)
	}))
	defer srv.Close()

	parsedURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse srv URL: %v", err)
	}
	host := parsedURL.Hostname()

	var (
		mu        sync.Mutex
		doneTimes = make(map[string]time.Time)
	)
	seeds := []*anansi.Request{
		anansi.NewRequest(srv.URL + "/slow/1"),
		anansi.NewRequest(srv.URL + "/slow/2"),
	}
	for i := 1; i <= 5; i++ {
		seeds = append(seeds, anansi.NewRequest(fmt.Sprintf("%s/fast/%d", srv.URL, i)))
	}

	spider := &e2eSpider{
		name:  "e2e-fairness",
		seeds: seeds,
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
				mu.Lock()
				doneTimes[resp.Text()] = time.Now()
				mu.Unlock()
				return nil
			})
		},
	}

	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(2),
		anansi.WithMaxInlineWait(50*time.Millisecond),
		anansi.WithDefaultMaxRetries(1),
		anansi.WithPollInterval(15*time.Millisecond),
		anansi.WithRateLimit(
			anansi.URLPrefixPolicyRule(host+"/slow", anansi.RateRule{
				Rate:  10,
				Burst: 2,
				Adaptive: anansi.AdaptiveConfig{
					Enabled:        true,
					MinRate:        1,
					MaxRate:        10,
					Beta:           0.5,
					AdditiveStep:   1,
					CooldownWindow: 30 * time.Millisecond,
				},
			}),
			anansi.URLPrefixPolicyRule(host+"/fast", anansi.RateRule{
				Rate:  200,
				Burst: 10,
			}),
		),
	)
	if err != nil {
		t.Fatalf("NewAirSpider failed: %v", err)
	}
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	start := time.Now()
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("Engine.Start failed: %v", err)
	}

	// Verify every single request (5 fast + 2 slow) completed cleanly.
	if len(doneTimes) != 7 {
		t.Fatalf("completed %d requests, want 7: %v", len(doneTimes), doneTimes)
	}
	if got := slow1Hits.Load(); got != 3 {
		t.Fatalf("/slow/1 hits = %d, want 3 (2 x 429 + 1 x 200)", got)
	}

	// Verify zero dead letters: 2 consecutive 429s did NOT exhaust MaxRetries=1.
	dlqRecs, err := eng.DeadLetterSink().ReadBatch(ctx, 10)
	if err != nil {
		t.Fatalf("ReadBatch DLQ: %v", err)
	}
	if len(dlqRecs) != 0 {
		t.Fatalf("expected 0 dead letters for 429 recovery, got %+v", dlqRecs)
	}

	// Verify fairness: ALL 5 fast requests finished well BEFORE /slow/1 exited
	// its 1s Retry-After cooldown (zero head-of-line blocking!).
	slow1Done := doneTimes["/slow/1"]
	if slow1Done.Sub(start) < 900*time.Millisecond {
		t.Fatalf("/slow/1 finished too early (%v); Retry-After: 1 was not enforced", slow1Done.Sub(start))
	}
	for i := 1; i <= 5; i++ {
		key := fmt.Sprintf("/fast/%d", i)
		fastDone := doneTimes[key]
		if !fastDone.Before(slow1Done.Add(-400 * time.Millisecond)) {
			t.Fatalf("%s completed at %v, expected well before /slow/1 (%v)", key, fastDone.Sub(start), slow1Done.Sub(start))
		}
	}
}

func TestE2EProxyPoolAndEgressPlannerRoutingFailureCooldown(t *testing.T) {
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "target:"+r.URL.Path)
	}))
	defer targetSrv.Close()

	// proxyBad returns 429 Retry-After: 5 on its first request, simulating a
	// blocked/rate-limited egress IP that must be cooled down and skipped.
	var badHits atomic.Int32
	proxyBad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		badHits.Add(1)
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer proxyBad.Close()

	// proxyGood is a real HTTP forward proxy forwarding requests to targetSrv.
	var goodHits atomic.Int32
	proxyGood := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		goodHits.Add(1)
		outReq, err := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		resp, err := http.DefaultTransport.RoundTrip(outReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.Header().Set("X-Via-Proxy", "proxy-good")
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxyGood.Close()

	pool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
		{ID: "proxy-bad", URL: proxyBad.URL},
		{ID: "proxy-good", URL: proxyGood.URL},
	}, anansi.WithProxyDefaultCooldown(5*time.Second))
	defer pool.Close()

	targetURL, _ := url.Parse(targetSrv.URL)
	targetHost := targetURL.Hostname()

	// Bias initial scores so EgressPlanner deterministically tries proxy-bad first
	// while keeping proxy-good immediately eligible (no cooldown).
	pool.Report(context.Background(), anansi.ProxyOutcome{
		ProxyID: "proxy-bad", Host: targetHost, Success: true, Latency: 1 * time.Millisecond,
	})
	pool.Report(context.Background(), anansi.ProxyOutcome{
		ProxyID: "proxy-good", Host: targetHost, Success: true, Latency: 2 * time.Second,
	})

	var (
		mu       sync.Mutex
		viaProxy []string
		bodies   []string
	)
	seeds := []*anansi.Request{
		anansi.NewRequest(targetSrv.URL + "/p/1"),
		anansi.NewRequest(targetSrv.URL + "/p/2"),
		anansi.NewRequest(targetSrv.URL + "/p/3"),
		anansi.NewRequest(targetSrv.URL + "/p/4"),
	}
	spider := &e2eSpider{
		name:  "e2e-proxy",
		seeds: seeds,
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
				mu.Lock()
				viaProxy = append(viaProxy, resp.Headers.Get("X-Via-Proxy"))
				bodies = append(bodies, resp.Text())
				mu.Unlock()
				return nil
			})
		},
	}

	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(1),
		anansi.WithProxyPool(pool),
		anansi.WithProxyCandidates(2),
		anansi.WithPollInterval(10*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewAirSpider failed: %v", err)
	}
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	start := time.Now()
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("Engine.Start failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("expected immediate failover to proxy-good without waiting for 5s cooldown, elapsed=%v", elapsed)
	}

	// Verify proxy-bad was hit once, cooled down, and immediately skipped in favor
	// of proxy-good without waiting for proxy-bad's 5s cooldown.
	if got := badHits.Load(); got != 1 {
		t.Fatalf("proxy-bad hits = %d, want 1 (cooldown skip failed)", got)
	}
	if got := goodHits.Load(); got != 4 {
		t.Fatalf("proxy-good hits = %d, want 4", got)
	}
	if len(bodies) != 4 {
		t.Fatalf("handled %d responses, want 4", len(bodies))
	}
	for i, v := range viaProxy {
		if v != "proxy-good" {
			t.Fatalf("response %d X-Via-Proxy = %q, want proxy-good", i, v)
		}
	}
	dlqRecs, _ := eng.DeadLetterSink().ReadBatch(ctx, 10)
	if len(dlqRecs) != 0 {
		t.Fatalf("expected 0 dead letters, got %+v", dlqRecs)
	}
}

func TestE2EScopeFetchAtConcurrencyOne(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/page":
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "main-page")
		case "/api/token":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"token":"tok-987"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	spyPipe := &batchSpyPipeline{}
	spider := &e2eSpider{
		name:  "e2e-subfetch",
		seeds: []*anansi.Request{anansi.NewRequest(srv.URL + "/page")},
		register: func(r *anansi.Router) {
			r.Default(func(ctx context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				subResp, err := scope.Fetch(ctx, anansi.NewRequest(srv.URL+"/api/token"))
				if err != nil {
					return err
				}
				defer subResp.Close()

				type tokenPayload struct {
					Token string `json:"token"`
				}
				tok, err := subResp.JSON[tokenPayload]()
				if err != nil {
					return err
				}
				return scope.EmitItem(e2eArticle{
					ID:    1,
					Title: resp.Text() + ":" + tok.Token,
					URL:   resp.URL,
				})
			})
		},
	}

	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(1),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           100,
			Burst:          10,
			MaxConcurrency: 1, // Proves Invariant 1: slot released before handler runs Scope.Fetch!
		})),
		anansi.WithPipeline(spyPipe),
		anansi.WithItemBatchSize(1),
		anansi.WithPollInterval(10*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewAirSpider failed: %v", err)
	}
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := eng.Start(ctx); err != nil {
		t.Fatalf("Engine.Start failed: %v", err)
	}

	if len(spyPipe.batches) != 1 || spyPipe.batches[0].RowCount != 1 {
		t.Fatalf("unexpected batches: %+v", spyPipe.batches)
	}
	gotTitle := spyPipe.batches[0].Values[1][0]
	if gotTitle != "main-page:tok-987" {
		t.Fatalf("emitted title = %v, want %q", gotTitle, "main-page:tok-987")
	}
}

func TestE2EWithDebugModeSingleRequest(t *testing.T) {
	var ignoredSeedHits, debugHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/seed-ignored":
			ignoredSeedHits.Add(1)
			w.WriteHeader(http.StatusOK)
		case "/debug-target":
			debugHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":77,"title":"Debug Article","views":5}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	debugReq := anansi.NewRequest(srv.URL + "/debug-target")
	fp, err := debugReq.Fingerprint()
	if err != nil {
		t.Fatalf("Fingerprint: %v", err)
	}

	// Pre-mark debugReq as already seen in Filter: WithDebug must bypass Filter.
	filter := anansi.NewMemorySetFilter()
	defer filter.Close()
	if err := filter.AddBatch(context.Background(), []string{fp}); err != nil {
		t.Fatalf("AddBatch: %v", err)
	}

	// Configure a broken proxy pool: WithDebug must bypass ProxyPool.
	brokenPool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
		{ID: "unreachable", URL: "http://127.0.0.1:1"},
	})
	defer brokenPool.Close()

	t.Run("SaveToDB false routes items to ConsolePipeline and skips configured DB pipeline", func(t *testing.T) {
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		dbSpy := &batchSpyPipeline{}

		spider := &e2eSpider{
			name:  "e2e-debug",
			seeds: []*anansi.Request{anansi.NewRequest(srv.URL + "/seed-ignored")},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					payload, err := resp.JSON[e2eArticlePayload]()
					if err != nil {
						return err
					}
					return scope.EmitItem(e2eArticle{
						ID:    payload.ID,
						Title: payload.Title,
						URL:   resp.URL,
					})
				})
			},
		}

		eng, err := anansi.NewAirSpider(
			spider,
			anansi.WithConcurrency(8),
			anansi.WithFilter(filter),
			anansi.WithProxyPool(brokenPool),
			anansi.WithPipeline(dbSpy),
			anansi.WithLogger(logger),
			anansi.WithItemBatchSize(1),
			anansi.WithPollInterval(10*time.Millisecond),
			anansi.WithDebug(anansi.DebugOptions{
				MaxRequests: 1,
				Request:     debugReq,
			}),
		)
		if err != nil {
			t.Fatalf("NewAirSpider failed: %v", err)
		}
		defer eng.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := eng.Start(ctx); err != nil {
			t.Fatalf("Engine.Start failed: %v", err)
		}

		if ignoredSeedHits.Load() != 0 {
			t.Fatalf("seed URL was hit %d times in debug mode, want 0", ignoredSeedHits.Load())
		}
		if debugHits.Load() != 1 {
			t.Fatalf("debug target hits = %d, want 1", debugHits.Load())
		}
		if len(dbSpy.batches) != 0 {
			t.Fatalf("configured DB pipeline received %d batches with SaveToDB=false, want 0", len(dbSpy.batches))
		}
		if !strings.Contains(logBuf.String(), "item batch written") || !strings.Contains(logBuf.String(), "table=articles") {
			t.Fatalf("expected ConsolePipeline log output, got: %s", logBuf.String())
		}
	})

	t.Run("SaveToDB true preserves configured pipeline", func(t *testing.T) {
		dbSpy := &batchSpyPipeline{}
		spider := &e2eSpider{
			name:  "e2e-debug-save",
			seeds: []*anansi.Request{anansi.NewRequest(srv.URL + "/seed-ignored")},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					payload, err := resp.JSON[e2eArticlePayload]()
					if err != nil {
						return err
					}
					return scope.EmitItem(e2eArticle{
						ID:    payload.ID,
						Title: payload.Title,
						URL:   resp.URL,
					})
				})
			},
		}

		eng, err := anansi.NewAirSpider(
			spider,
			anansi.WithPipeline(dbSpy),
			anansi.WithItemBatchSize(1),
			anansi.WithPollInterval(10*time.Millisecond),
			anansi.WithDebug(anansi.DebugOptions{
				MaxRequests: 1,
				Request:     anansi.NewRequest(srv.URL + "/debug-target"),
				SaveToDB:    true,
			}),
		)
		if err != nil {
			t.Fatalf("NewAirSpider failed: %v", err)
		}
		defer eng.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := eng.Start(ctx); err != nil {
			t.Fatalf("Engine.Start failed: %v", err)
		}
		if len(dbSpy.batches) != 1 || dbSpy.batches[0].RowCount != 1 {
			t.Fatalf("expected configured pipeline to receive 1 batch when SaveToDB=true, got %+v", dbSpy.batches)
		}
	})
}

func TestE2ETwoPhaseGracefulShutdown(t *testing.T) {
	inDownload := make(chan struct{})
	downloadCanceled := make(chan struct{})
	var inDownloadOnce, downloadCanceledOnce sync.Once

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/inflight-parse":
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "ready-to-parse")
		case "/slow-download":
			inDownloadOnce.Do(func() { close(inDownload) })
			<-r.Context().Done()
			downloadCanceledOnce.Do(func() { close(downloadCanceled) })
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	outDir := t.TempDir()
	jsonlPipe := anansi.NewJSONLPipeline(outDir)
	defer jsonlPipe.Close()

	inHandler := make(chan struct{})
	releaseHandler := make(chan struct{})
	var afterItemsRan atomic.Bool

	spider := &e2eSpider{
		name: "e2e-shutdown",
		seeds: []*anansi.Request{
			anansi.NewRequest(srv.URL + "/inflight-parse"),
			anansi.NewRequest(srv.URL + "/slow-download"),
		},
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				close(inHandler)
				<-releaseHandler
				if err := scope.EmitItem(e2eArticle{
					ID:    42,
					Title: "Drained During Phase 2",
					URL:   resp.URL,
				}); err != nil {
					return err
				}
				scope.AfterItems(func(context.Context) error {
					afterItemsRan.Store(true)
					return nil
				})
				return nil
			})
		},
	}

	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(2),
		anansi.WithMemoryDedup(),
		anansi.WithPipeline(jsonlPipe),
		// Large batch & interval guarantee the emitted item is ONLY flushed during Phase 2 drain.
		anansi.WithItemBatchSize(100),
		anansi.WithItemFlushInterval(30*time.Second),
		anansi.WithShutdownTimeout(3*time.Second),
		anansi.WithPollInterval(10*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewAirSpider failed: %v", err)
	}
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	runDone := make(chan error, 1)
	go func() {
		runDone <- eng.Start(ctx)
	}()

	// Wait until worker 1 is inside its handler and worker 2 is blocked in HTTP Download.
	select {
	case <-inHandler:
	case <-ctx.Done():
		t.Fatal("timed out waiting for in-flight handler")
	}
	select {
	case <-inDownload:
	case <-ctx.Done():
		t.Fatal("timed out waiting for in-flight slow download")
	}

	// Phase 1: Stop cancels fetchCtx -> aborts slow-download; Phase 2 drains inflight-parse!
	eng.Stop()
	close(releaseHandler)

	if err := <-runDone; err != nil {
		t.Fatalf("Engine.Start after Stop failed: %v", err)
	}
	if err := jsonlPipe.Close(); err != nil {
		t.Fatalf("jsonlPipe.Close failed: %v", err)
	}

	// Verify slow-download's HTTP request was canceled cleanly during Phase 1.
	select {
	case <-downloadCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight HTTP download was not canceled during Phase 1 shutdown")
	}

	// Verify in-flight parse item was flushed to disk and AfterItems ran during Phase 2 drain.
	if !afterItemsRan.Load() {
		t.Fatal("AfterItems callback did not run during Phase 2 drain")
	}
	raw, err := os.ReadFile(filepath.Join(outDir, "articles.jsonl"))
	if err != nil {
		t.Fatalf("read drained articles.jsonl: %v", err)
	}
	if !strings.Contains(string(raw), "Drained During Phase 2") {
		t.Fatalf("articles.jsonl missing drained item: %s", string(raw))
	}

	// Verify the interrupted slow-download lease was NackDefer'd back to Ready (0 in-flight, 0 DLQ).
	stats, err := eng.Frontier().Stats(ctx)
	if err != nil {
		t.Fatalf("Frontier.Stats: %v", err)
	}
	if stats.Ready != 1 || stats.InFlight != 0 {
		t.Fatalf("Frontier stats after shutdown = %+v, want Ready=1 InFlight=0", stats)
	}
	dlqRecs, err := eng.DeadLetterSink().ReadBatch(ctx, 10)
	if err != nil {
		t.Fatalf("DeadLetterSink.ReadBatch: %v", err)
	}
	if len(dlqRecs) != 0 {
		t.Fatalf("expected 0 dead letters on graceful shutdown, got %+v", dlqRecs)
	}
}

func TestE2EZeroConfigEngineDefaultsAndAirSpiderValidation(t *testing.T) {
	if _, err := anansi.NewAirSpider(nil); err == nil {
		t.Fatal("expected error for nil spider in NewAirSpider")
	}
	if _, err := anansi.NewAirSpider(&e2eSpider{name: "bad-bloom", register: func(*anansi.Router) {}}, anansi.WithMemoryBloomDedup(0, 0.01)); err == nil {
		t.Fatal("expected error for invalid WithMemoryBloomDedup parameters")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "zero-config-ok")
	}))
	defer srv.Close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	var gotBody string

	spider := &e2eSpider{
		name:  "zero-config",
		seeds: []*anansi.Request{anansi.NewRequest(srv.URL + "/ok")},
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				gotBody = resp.Text()
				return scope.EmitItem(e2eArticle{ID: 1, Title: gotBody, URL: resp.URL})
			})
		},
	}

	// Zero-config NewEngine: no Frontier, Downloader, Pipeline, or DeadLetterSink supplied.
	eng := anansi.NewEngine(
		anansi.WithLogger(logger),
		anansi.WithItemBatchSize(1),
		anansi.WithPollInterval(10*time.Millisecond),
	)
	if err := eng.Run(context.Background(), spider); err != nil {
		t.Fatalf("zero-config Engine.Run failed: %v", err)
	}
	if gotBody != "zero-config-ok" {
		t.Fatalf("gotBody = %q, want %q", gotBody, "zero-config-ok")
	}
	if !strings.Contains(logBuf.String(), "item batch written") {
		t.Fatalf("expected default ConsolePipeline output, got: %s", logBuf.String())
	}
	// Close must be safe and idempotent.
	if err := eng.Close(); err != nil {
		t.Fatalf("first Engine.Close failed: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("second Engine.Close failed: %v", err)
	}
}

func TestE2EPermanent429WithoutRetryAfterDirectAndProxyPool(t *testing.T) {
	t.Run("direct permanent 429 without Retry-After cools down and dead-letters", func(t *testing.T) {
		var (
			mu       sync.Mutex
			hitTimes []time.Time
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			hitTimes = append(hitTimes, time.Now())
			mu.Unlock()
			// Permanently 429 with NO Retry-After header.
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer srv.Close()

		spider := &e2eSpider{
			name:  "e2e-perm-429-direct",
			seeds: []*anansi.Request{anansi.NewRequest(srv.URL + "/always-429")},
			register: func(r *anansi.Router) {
				r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
					t.Error("handler must not be called on 429")
					return nil
				})
			},
		}

		eng, err := anansi.NewAirSpider(
			spider,
			anansi.WithConcurrency(1),
			anansi.WithThrottleCooldown(40*time.Millisecond),
			anansi.WithMaxThrottleDefers(3),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("NewAirSpider failed: %v", err)
		}
		defer eng.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		start := time.Now()
		if err := eng.Start(ctx); err != nil {
			t.Fatalf("Engine.Start failed: %v", err)
		}
		elapsed := time.Since(start)

		mu.Lock()
		hits := slices.Clone(hitTimes)
		mu.Unlock()

		if len(hits) != 4 {
			t.Fatalf("hits = %d, want 4 (3 bounded defers + 1 terminal delivery)", len(hits))
		}
		if elapsed < 100*time.Millisecond {
			t.Fatalf("elapsed = %v, want >= 100ms (3 x 40ms cooldown; no 0ms/pollInterval spin)", elapsed)
		}

		dlqRecs, err := eng.DeadLetterSink().ReadBatch(ctx, 10)
		if err != nil {
			t.Fatalf("ReadBatch DLQ: %v", err)
		}
		if len(dlqRecs) != 1 || dlqRecs[0].Deliveries != 4 {
			t.Fatalf("expected 1 DLQ record with Deliveries=4, got %+v", dlqRecs)
		}
	})

	t.Run("proxy pool permanent 429 without Retry-After cools down, evicts, and dead-letters", func(t *testing.T) {
		targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer targetSrv.Close()

		var (
			mu       sync.Mutex
			hitTimes []time.Time
		)
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			hitTimes = append(hitTimes, time.Now())
			mu.Unlock()
			outReq, err := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			resp, err := http.DefaultTransport.RoundTrip(outReq)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
		}))
		defer proxySrv.Close()

		// Intentionally omit WithProxyDefaultCooldown to verify Engine supplies default cooldown.
		pool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
			{ID: "proxy-only", URL: proxySrv.URL},
		}, anansi.WithMaxFailedTimes(2))
		defer pool.Close()

		spider := &e2eSpider{
			name:  "e2e-perm-429-proxy",
			seeds: []*anansi.Request{anansi.NewRequest(targetSrv.URL + "/always-429")},
			register: func(r *anansi.Router) {
				r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
					t.Error("handler must not be called on 429")
					return nil
				})
			},
		}

		eng, err := anansi.NewAirSpider(
			spider,
			anansi.WithConcurrency(1),
			anansi.WithProxyPool(pool),
			anansi.WithThrottleCooldown(40*time.Millisecond),
			anansi.WithMaxThrottleDefers(4),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("NewAirSpider failed: %v", err)
		}
		defer eng.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := eng.Start(ctx); err != nil {
			t.Fatalf("Engine.Start failed: %v", err)
		}

		mu.Lock()
		hits := slices.Clone(hitTimes)
		mu.Unlock()

		if len(hits) != 2 {
			t.Fatalf("proxy hits = %d, want 2 (evicted on 2nd 429)", len(hits))
		}
		if gap := hits[1].Sub(hits[0]); gap < 30*time.Millisecond {
			t.Fatalf("gap between proxy 429 hits = %v, want >= 30ms (cooldown missing)", gap)
		}
		if pool.Len() != 0 {
			t.Fatalf("expected proxy to be permanently evicted (Len=0), got %d", pool.Len())
		}

		dlqRecs, err := eng.DeadLetterSink().ReadBatch(ctx, 10)
		if err != nil {
			t.Fatalf("ReadBatch DLQ: %v", err)
		}
		if len(dlqRecs) != 1 {
			t.Fatalf("expected 1 DLQ record after proxy pool exhaustion, got %+v", dlqRecs)
		}
	})
}

func TestE2ETypedNilPointerItemNoPanic(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()

	spyPipe := &batchSpyPipeline{}
	var afterItemsRan atomic.Bool

	spider := &e2eSpider{
		name:  "e2e-typed-nil-item",
		seeds: []*anansi.Request{anansi.NewRequest(srv.URL + "/item")},
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, scope *anansi.Scope, _ *anansi.Response) error {
				scope.AfterItems(func(context.Context) error {
					afterItemsRan.Store(true)
					return nil
				})
				var nilArticle *e2eArticle
				return scope.EmitItem(nilArticle)
			})
		},
	}

	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithConcurrency(1),
		anansi.WithPipeline(spyPipe),
		anansi.WithDefaultMaxRetries(0),
		anansi.WithItemBatchSize(1),
		anansi.WithPollInterval(5*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewAirSpider failed: %v", err)
	}
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := eng.Start(ctx); err != nil {
		t.Fatalf("Engine.Start failed: %v", err)
	}
	if afterItemsRan.Load() {
		t.Fatal("AfterItems must NOT run when typed-nil item fails CommitBarrier")
	}
	if len(spyPipe.batches) != 0 {
		t.Fatalf("expected 0 written batches for nil-pointer item, got %+v", spyPipe.batches)
	}

	dlqRecs, err := eng.DeadLetterSink().ReadBatch(ctx, 10)
	if err != nil {
		t.Fatalf("ReadBatch DLQ: %v", err)
	}
	if len(dlqRecs) != 1 || !strings.Contains(dlqRecs[0].Reason, "anansi: cannot emit nil pointer item") {
		t.Fatalf("expected 1 DLQ record with nil pointer item error, got %+v", dlqRecs)
	}
}

func TestE2ELocalPacingAndSlotContentionNeverDeadLetterHealthyRequests(t *testing.T) {
	t.Run("GlobalPolicyRule across 16 distinct domains with 1/Rate > MaxInlineWait", func(t *testing.T) {
		const totalReqs = 16
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, r.URL.Path)
		}))
		defer srv.Close()

		seeds := make([]*anansi.Request, totalReqs)
		for i := range totalReqs {
			seeds[i] = anansi.NewRequest(
				fmt.Sprintf("%s/domain/%02d", srv.URL, i+1),
				anansi.WithBucketKey(fmt.Sprintf("d%02d.example.com", i+1)),
			)
		}

		var (
			mu      sync.Mutex
			handled = make(map[string]int, totalReqs)
		)
		spider := &e2eSpider{
			name:  "e2e-global-pacing-healthy",
			seeds: seeds,
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
					mu.Lock()
					handled[resp.Text()]++
					mu.Unlock()
					return nil
				})
			},
		}

		eng, err := anansi.NewAirSpider(
			spider,
			anansi.WithConcurrency(4),
			anansi.WithMaxThrottleDefers(3),
			anansi.WithMaxInlineWait(10*time.Millisecond),
			anansi.WithPollInterval(5*time.Millisecond),
			anansi.WithRateLimit(anansi.GlobalPolicyRule(anansi.RateRule{
				Rate:  40, // 1/Rate = 25ms > 10ms MaxInlineWait
				Burst: 1,
			})),
		)
		if err != nil {
			t.Fatalf("NewAirSpider failed: %v", err)
		}
		defer eng.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := eng.Start(ctx); err != nil {
			t.Fatalf("Engine.Start failed: %v", err)
		}
		if len(handled) != totalReqs {
			t.Fatalf("handled %d unique requests, want %d", len(handled), totalReqs)
		}
		dlqRecs, err := eng.DeadLetterSink().ReadBatch(ctx, 20)
		if err != nil {
			t.Fatalf("ReadBatch DLQ: %v", err)
		}
		if len(dlqRecs) != 0 {
			t.Fatalf("expected 0 dead letters for healthy GlobalPolicyRule crawl, got %+v", dlqRecs)
		}
	})

	t.Run("EgressDomainPolicyRule and MaxConcurrency 1 with 1/Rate > MaxInlineWait", func(t *testing.T) {
		const totalReqs = 16
		targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(10 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, r.URL.Path)
		}))
		defer targetSrv.Close()

		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			outReq, err := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			resp, err := http.DefaultTransport.RoundTrip(outReq)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
		}))
		defer proxySrv.Close()

		pool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
			{ID: "proxy-healthy", URL: proxySrv.URL},
		})
		defer pool.Close()

		seeds := make([]*anansi.Request, totalReqs)
		for i := range totalReqs {
			seeds[i] = anansi.NewRequest(fmt.Sprintf("%s/item/%02d", targetSrv.URL, i+1))
		}

		var (
			mu      sync.Mutex
			handled = make(map[string]int, totalReqs)
		)
		spider := &e2eSpider{
			name:  "e2e-egress-domain-pacing-healthy",
			seeds: seeds,
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
					mu.Lock()
					handled[resp.Text()]++
					mu.Unlock()
					return nil
				})
			},
		}

		eng, err := anansi.NewAirSpider(
			spider,
			anansi.WithConcurrency(4),
			anansi.WithProxyPool(pool),
			anansi.WithMaxThrottleDefers(3),
			anansi.WithMaxInlineWait(10*time.Millisecond),
			anansi.WithPollInterval(5*time.Millisecond),
			anansi.WithRateLimit(anansi.EgressDomainPolicyRule(anansi.RateRule{
				Rate:           40, // 1/Rate = 25ms > 10ms MaxInlineWait
				Burst:          1,
				MaxConcurrency: 1,
			})),
		)
		if err != nil {
			t.Fatalf("NewAirSpider failed: %v", err)
		}
		defer eng.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := eng.Start(ctx); err != nil {
			t.Fatalf("Engine.Start failed: %v", err)
		}
		if len(handled) != totalReqs {
			t.Fatalf("handled %d unique requests, want %d", len(handled), totalReqs)
		}
		dlqRecs, err := eng.DeadLetterSink().ReadBatch(ctx, 20)
		if err != nil {
			t.Fatalf("ReadBatch DLQ: %v", err)
		}
		if len(dlqRecs) != 0 {
			t.Fatalf("expected 0 dead letters for healthy EgressDomainPolicyRule crawl, got %+v", dlqRecs)
		}
	})
}
