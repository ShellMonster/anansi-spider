package e2e_test

import (
	"bytes"
	"context"
	"encoding/csv"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/ext/selector"
	"github.com/ShellMonster/anansi-spider/testkit"
	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/encoding/japanese"
	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/encoding/traditionalchinese"
)

type hookedDAGSpider struct {
	e2eFuncSpider
	onException func(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) (*anansi.Request, error)
	onFailed    func(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) error
}

func (s *hookedDAGSpider) OnException(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) (*anansi.Request, error) {
	if s.onException != nil {
		return s.onException(ctx, req, resp, err)
	}
	return req, err
}

func (s *hookedDAGSpider) OnFailed(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) error {
	if s.onFailed != nil {
		return s.onFailed(ctx, req, resp, err)
	}
	return nil
}

// TestE2EEngine_DiamondDAGConvergenceOnExceptionAndOnFailed verifies a high-fanout
// diamond-DAG crawl (seed -> shared intermediate pages -> overlapping leaf pages)
// converges on exact unique items with zero deadlocks under tight bounded buffers,
// plus OnException request replacement and OnFailed dead-letter hook invocation.
func TestE2EEngine_DiamondDAGConvergenceOnExceptionAndOnFailed(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	var leafHits [8]atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		switch {
		case r.URL.Path == "/seed":
			_, _ = io.WriteString(w, `<html><body>
				<a href="/mid/0">m0</a><a href="/mid/1">m1</a>
				<a href="/mid/2">m2</a><a href="/mid/3">m3</a>
				<a href="/broken-needs-rewrite">broken</a>
				<a href="/terminal-dead">dead</a>
			</body></html>`)
		case strings.HasPrefix(r.URL.Path, "/mid/"):
			// Every intermediate page links to ALL 8 leaves -> heavy diamond fan-in (32 edges -> 8 unique leaves).
			var sb strings.Builder
			sb.WriteString("<html><body>")
			for i := range 8 {
				fmt.Fprintf(&sb, `<a href="/leaf/%d">Leaf %d</a>`, i, i)
			}
			sb.WriteString("</body></html>")
			_, _ = io.WriteString(w, sb.String())
		case strings.HasPrefix(r.URL.Path, "/leaf/"):
			idx, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/leaf/"))
			if err != nil || idx < 0 || idx >= 8 {
				http.NotFound(w, r)
				return
			}
			leafHits[idx].Add(1)
			fmt.Fprintf(w, "<html><body><h1>Leaf-%d</h1></body></html>", idx)
		case r.URL.Path == "/broken-needs-rewrite":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, "broken")
		case r.URL.Path == "/rewritten-ok":
			_, _ = io.WriteString(w, "<html><body><h1>Leaf-99</h1></body></html>")
		case r.URL.Path == "/terminal-dead":
			w.WriteHeader(http.StatusGone)
			_, _ = io.WriteString(w, "gone")
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	frontier := anansi.NewMemoryFrontier()
	t.Cleanup(func() { _ = frontier.Close() })
	filter := anansi.NewMemorySetFilter()
	t.Cleanup(func() { _ = filter.Close() })
	dlq := anansi.NewMemoryDeadLetterSink(32)
	t.Cleanup(func() { _ = dlq.Close() })
	httpDL := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
	t.Cleanup(func() { _ = httpDL.Close() })
	pipe := newUpsertMemoryPipeline()

	var (
		onExceptionCalls atomic.Int32
		onFailedCalls    atomic.Int32
		failedURL        atomic.Value
	)

	spider := &hookedDAGSpider{
		e2eFuncSpider: e2eFuncSpider{
			name:  "e2e-diamond-dag",
			seeds: []*anansi.Request{anansi.NewRequest(srv.URL+"/seed", anansi.WithHandler("seed"))},
			register: func(r *anansi.Router) {
				r.Handle("seed", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					doc := selector.New(resp, selector.WithMakeAbsoluteLinks(true))
					for _, link := range doc.CSS("a").Links() {
						switch {
						case strings.Contains(link, "/mid/"):
							if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("mid"))); err != nil {
								return err
							}
						case strings.Contains(link, "/broken-needs-rewrite"):
							if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("rewritten"), anansi.WithMaxRetries(2))); err != nil {
								return err
							}
						case strings.Contains(link, "/terminal-dead"):
							if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("dead"), anansi.WithMaxRetries(0))); err != nil {
								return err
							}
						}
					}
					return nil
				})
				r.Handle("mid", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					doc := selector.New(resp, selector.WithMakeAbsoluteLinks(true))
					for _, link := range doc.CSS("a").Links() {
						if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("leaf"))); err != nil {
							return err
						}
					}
					return nil
				})
				r.Handle("leaf", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					doc := selector.New(resp)
					title := doc.CSS("h1").First()
					id := strings.TrimPrefix(title, "Leaf-")
					return scope.EmitItem(chaosArticleItem{ID: id, Title: title})
				})
				r.Handle("rewritten", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					if resp.StatusCode >= 500 {
						return errors.New("upstream 500 triggers OnException replacement")
					}
					doc := selector.New(resp)
					title := doc.CSS("h1").First()
					id := strings.TrimPrefix(title, "Leaf-")
					return scope.EmitItem(chaosArticleItem{ID: id, Title: title})
				})
				r.Handle("dead", func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
					return anansi.Fatal(errors.New("410 gone terminal failure"))
				})
			},
		},
		onException: func(_ context.Context, req *anansi.Request, _ *anansi.Response, err error) (*anansi.Request, error) {
			if req != nil && req.Handler == "rewritten" {
				onExceptionCalls.Add(1)
				next := req.CloneForAttempt()
				next.URL = srv.URL + "/rewritten-ok"
				return next, err
			}
			return req, err
		},
		onFailed: func(_ context.Context, req *anansi.Request, _ *anansi.Response, _ error) error {
			onFailedCalls.Add(1)
			if req != nil {
				failedURL.Store(req.URL)
			}
			return nil
		},
	}

	eng := anansi.NewEngine(
		anansi.WithConcurrency(4),
		anansi.WithFlushWorkers(2),
		anansi.WithItemBatchSize(2),
		anansi.WithItemFlushInterval(15*time.Millisecond),
		anansi.WithRequestBatchSize(2),
		anansi.WithRequestFlushInterval(15*time.Millisecond),
		anansi.WithFrontier(frontier),
		anansi.WithFilter(filter),
		anansi.WithDownloader(httpDL),
		anansi.WithPipeline(pipe),
		anansi.WithDeadLetterSink(dlq),
		anansi.WithRetryBackoff(10*time.Millisecond),
		anansi.WithPollInterval(10*time.Millisecond),
		anansi.WithShutdownTimeout(3*time.Second),
	)
	t.Cleanup(func() { _ = eng.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := eng.Run(ctx, spider); err != nil {
		t.Fatalf("Engine.Run(diamond DAG): %v", err)
	}

	rows := pipe.Snapshot()
	if len(rows) != 9 {
		t.Fatalf("expected 9 converged items (8 leaves + rewritten 99), got %d: %+v", len(rows), rows)
	}
	for i := range 8 {
		id := strconv.Itoa(i)
		if rows[id] != "Leaf-"+id {
			t.Fatalf("row[%s] = %q, want Leaf-%s", id, rows[id], id)
		}
		if hits := leafHits[i].Load(); hits != 1 {
			t.Fatalf("diamond leaf %d downloaded %d times, want 1 (dedup regression!)", i, hits)
		}
	}
	if rows["99"] != "Leaf-99" || onExceptionCalls.Load() != 1 {
		t.Fatalf("OnException replacement failed: row[99]=%q calls=%d", rows["99"], onExceptionCalls.Load())
	}
	if onFailedCalls.Load() != 1 || failedURL.Load() != srv.URL+"/terminal-dead" {
		t.Fatalf("OnFailed hook mismatch: calls=%d url=%v", onFailedCalls.Load(), failedURL.Load())
	}
	if recs, _ := dlq.ReadBatch(ctx, 10); len(recs) != 1 {
		t.Fatalf("expected 1 dead-letter record, got %d", len(recs))
	}

	_ = eng.Close()
	_ = httpDL.Close()
	_ = dlq.Close()
	_ = filter.Close()
	_ = frontier.Close()
	srv.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

type panicValidatorSpider struct {
	e2eFuncSpider
}

func (s *panicValidatorSpider) Validate(_ context.Context, resp *anansi.Response) error {
	if resp != nil && strings.HasSuffix(resp.URL, "/panic-validator") {
		panic("boom in Validator.Validate")
	}
	return nil
}

type panicOncePipeline struct {
	panicked atomic.Bool
	mu       sync.Mutex
	saved    int
}

func (p *panicOncePipeline) WriteBatch(_ context.Context, batch *anansi.ItemBatch) error {
	if batch != nil && batch.Table == "panic_items" && p.panicked.CompareAndSwap(false, true) {
		panic("boom in Pipeline.WriteBatch")
	}
	if batch != nil {
		p.mu.Lock()
		p.saved += batch.RowCount
		p.mu.Unlock()
	}
	return nil
}

func (p *panicOncePipeline) Close() error { return nil }

type panicItem struct {
	ID string `anansi:"id,pk"`
}

func (panicItem) TableName() string { return "panic_items" }

type healthyItem struct {
	ID string `anansi:"id,pk"`
}

func (healthyItem) TableName() string { return "healthy_items" }

type stubInlineDownloader struct {
	fn func(ctx context.Context, a *anansi.Attempt) (*anansi.Response, error)
}

func (s *stubInlineDownloader) Download(ctx context.Context, a *anansi.Attempt) (*anansi.Response, error) {
	return s.fn(ctx, a)
}

func (s *stubInlineDownloader) Close() error { return nil }

// TestE2EEngine_PanicRecoveryAcrossAllHooksAndPipelines proves panics in
// handlers, AfterItems hooks, AfterRequests hooks, Validator, and Pipeline
// NEVER crash or deadlock Engine.Run past ShutdownTimeout.
func TestE2EEngine_PanicRecoveryAcrossAllHooksAndPipelines(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	synctest.Test(t, func(t *testing.T) {
		dlq := anansi.NewMemoryDeadLetterSink(32)
		t.Cleanup(func() { _ = dlq.Close() })
		pipe := &panicOncePipeline{}

		dl := &stubInlineDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{
				Request:    a.Request,
				URL:        a.Request.URL,
				StatusCode: http.StatusOK,
				Body:       []byte("ok"),
			}, nil
		}}

		var healthyDone atomic.Int32
		spider := &panicValidatorSpider{
			e2eFuncSpider: e2eFuncSpider{
				name: "e2e-panic-recovery",
				seeds: []*anansi.Request{
					anansi.NewRequest("https://example.com/panic-handler", anansi.WithMaxRetries(0)),
					anansi.NewRequest("https://example.com/panic-after-items", anansi.WithMaxRetries(0)),
					anansi.NewRequest("https://example.com/panic-after-requests", anansi.WithMaxRetries(0)),
					anansi.NewRequest("https://example.com/panic-validator", anansi.WithMaxRetries(0)),
					anansi.NewRequest("https://example.com/panic-pipeline", anansi.WithMaxRetries(0)),
					anansi.NewRequest("https://example.com/healthy", anansi.WithMaxRetries(0)),
				},
				register: func(r *anansi.Router) {
					r.Default(func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
						switch {
						case strings.HasSuffix(resp.URL, "/panic-handler"):
							panic("boom in handler")
						case strings.HasSuffix(resp.URL, "/panic-after-items"):
							scope.AfterItems(func(context.Context) error {
								panic("boom in AfterItems hook")
							})
							return scope.EmitItem(healthyItem{ID: "from-after-items"})
						case strings.HasSuffix(resp.URL, "/panic-after-requests"):
							scope.AfterRequests(func(context.Context) error {
								panic("boom in AfterRequests hook")
							})
							return scope.EmitRequest(anansi.NewRequest("https://example.com/healthy-child", anansi.WithMaxRetries(0)))
						case strings.HasSuffix(resp.URL, "/panic-pipeline"):
							return scope.EmitItem(panicItem{ID: "p1"})
						default:
							healthyDone.Add(1)
							return scope.EmitItem(healthyItem{ID: resp.URL})
						}
					})
				},
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(4),
			anansi.WithDownloader(dl),
			anansi.WithPipeline(pipe),
			anansi.WithDeadLetterSink(dlq),
			anansi.WithDefaultMaxRetries(0),
			anansi.WithItemBatchSize(1),
			anansi.WithItemFlushInterval(10*time.Millisecond),
			anansi.WithRequestBatchSize(1),
			anansi.WithRequestFlushInterval(10*time.Millisecond),
			anansi.WithPollInterval(5*time.Millisecond),
			anansi.WithShutdownTimeout(time.Second),
		)
		t.Cleanup(func() { _ = eng.Close() })

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed under panics: %v", err)
		}
		if healthyDone.Load() != 2 {
			t.Fatalf("expected healthy + healthy-child to complete, got %d", healthyDone.Load())
		}
		if dlq.Len() != 5 {
			t.Fatalf("expected 5 dead-lettered panic requests, got %d", dlq.Len())
		}
		_ = eng.Close()
		_ = dlq.Close()
	})

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// TestE2EEngine_ShutdownTimeoutForcedAbortNoLeak verifies Engine.Stop() keeps
// handler workCtx alive during Phase 2 until ShutdownTimeout expires, then
// forcibly cancels workCtx to abort a permanently stalled handler cleanly with
// zero goroutine leaks (Invariant 6).
func TestE2EEngine_ShutdownTimeoutForcedAbortNoLeak(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	handlerEntered := make(chan struct{})
	var handlerCtxErr atomic.Value

	dl := &stubInlineDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
		return &anansi.Response{Request: a.Request, URL: a.Request.URL, StatusCode: http.StatusOK}, nil
	}}
	spider := &e2eFuncSpider{
		name:  "e2e-shutdown-abort",
		seeds: []*anansi.Request{anansi.NewRequest("https://example.com/stalled")},
		register: func(r *anansi.Router) {
			r.Default(func(ctx context.Context, _ *anansi.Scope, _ *anansi.Response) error {
				close(handlerEntered)
				// Permanently stall until Phase 2 ShutdownTimeout cancels workCtx.
				<-ctx.Done()
				handlerCtxErr.Store(ctx.Err())
				return ctx.Err()
			})
		},
	}

	const shutdownTimeout = 150 * time.Millisecond
	eng := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithDownloader(dl),
		anansi.WithShutdownTimeout(shutdownTimeout),
		anansi.WithPollInterval(10*time.Millisecond),
	)
	t.Cleanup(func() { _ = eng.Close() })

	runDone := make(chan error, 1)
	go func() {
		runDone <- eng.Run(context.Background(), spider)
	}()

	<-handlerEntered
	stopStart := time.Now()
	eng.Stop()

	select {
	case err := <-runDone:
		elapsed := time.Since(stopStart)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded on ShutdownTimeout forced abort, got %v (elapsed=%s)", err, elapsed)
		}
		if elapsed < shutdownTimeout/2 || elapsed > 2*time.Second {
			t.Fatalf("forced shutdown abort elapsed=%s, want near ShutdownTimeout=%s", elapsed, shutdownTimeout)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Engine.Run hung past ShutdownTimeout")
	}

	if gotErr, _ := handlerCtxErr.Load().(error); !errors.Is(gotErr, context.Canceled) && !errors.Is(gotErr, context.DeadlineExceeded) {
		t.Fatalf("stalled handler ctx.Err() = %v, want Canceled or DeadlineExceeded", gotErr)
	}

	_ = eng.Close()
	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

type productSaveItem struct {
	SKU   string  `anansi:"sku,unique"`
	Name  string  `anansi:"name"`
	Price float64 `anansi:"price"`
}

func (productSaveItem) TableName() string { return "products" }

type auditRowItem struct {
	ID   string `anansi:"id,unique"`
	Note string `anansi:"note"`
}

func (auditRowItem) TableName() string { return "audit_events" }

// TestE2EEngine_MultiEncodingSelectorAndCSVPipelineJSONLPipeline verifies:
// 1. Multi-encoding adversarial extraction (GB18030, Big5, Shift_JIS, ISO-8859-1,
//    self-closing <template/><base href>, multi-line \t\n\r href).
// 2. CSVPipeline formula injection escaping, table-name collision disambiguation,
//    special characters, and bounded open FDs.
// 3. JSONLPipeline atomic row writes (no torn NaN lines) + mixed columnar
//    EmitItem[T] + EmitUpdateItem[T] multi-table flush via Engine.
func TestE2EEngine_MultiEncodingSelectorAndCSVPipelineJSONLPipeline(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	ctx := context.Background()

	// 1. Multi-encoding + adversarial HTML extraction with ext/selector.
	gb18030Raw, err := simplifiedchinese.GB18030.NewEncoder().Bytes([]byte(`<html><head><meta charset="gb18030"></head><body><h1>中文国标测试</h1></body></html>`))
	if err != nil {
		t.Fatalf("encode GB18030: %v", err)
	}
	big5Raw, err := traditionalchinese.Big5.NewEncoder().Bytes([]byte(`<html><head><meta charset="big5"></head><body><h1>繁體中文測試</h1></body></html>`))
	if err != nil {
		t.Fatalf("encode Big5: %v", err)
	}
	sjisRaw, err := japanese.ShiftJIS.NewEncoder().Bytes([]byte(`<html><head><meta charset="shift_jis"></head><body><h1>日本語テスト</h1></body></html>`))
	if err != nil {
		t.Fatalf("encode Shift_JIS: %v", err)
	}
	latin1Raw, err := charmap.ISO8859_1.NewEncoder().Bytes([]byte("<html><head><meta charset=\"iso-8859-1\"></head><body><h1>Caf\u00e9 Na\u00efve</h1></body></html>"))
	if err != nil {
		t.Fatalf("encode ISO-8859-1: %v", err)
	}

	encCases := []struct {
		name string
		raw  []byte
		ct   string
		want string
	}{
		{"GB18030", gb18030Raw, "text/html; charset=gb18030", "中文国标测试"},
		{"Big5", big5Raw, "text/html; charset=big5", "繁體中文測試"},
		{"Shift_JIS", sjisRaw, "text/html; charset=shift_jis", "日本語テスト"},
		{"ISO-8859-1", latin1Raw, "text/html; charset=iso-8859-1", "Café Naïve"},
	}
	for _, tc := range encCases {
		doc := selector.NewFromBytes(tc.raw, "https://multi.example/"+tc.name, http.Header{"Content-Type": {tc.ct}})
		if got := doc.CSS("h1").First(); got != tc.want {
			t.Fatalf("%s decoded h1 = %q (enc=%q), want %q", tc.name, got, doc.Encoding(), tc.want)
		}
	}

	// Self-closing <template/><base href> + multi-line \t\n\r href.
	trickyHTML := `<!doctype html><html><head><template/><base href="https://evil.invalid/"></template></head><body>` +
		"<a id=\"l1\" href=\"/search?q=go\n\t&amp;page=2\">Multi</a>" +
		"<a id=\"l2\" href=\"\r\n/items/42\r\n\">Item</a>" +
		`</body></html>`
	trickyDoc := selector.NewFromBytes([]byte(trickyHTML), "https://good.example.com/dir/page", nil, selector.WithMakeAbsoluteLinks(true))
	if trickyDoc.BaseURL() != "https://good.example.com/dir/page" {
		t.Fatalf("self-closing <template/> allowed <base href> hijack: %q", trickyDoc.BaseURL())
	}
	links := trickyDoc.CSS("a").Links()
	if len(links) != 2 || links[0] != "https://good.example.com/search?q=go&page=2" || links[1] != "https://good.example.com/items/42" {
		t.Fatalf("multi-line href links = %v, want exact normalized URLs", links)
	}

	// 2. CSVPipeline: formula escaping, table collision disambiguation, special chars, bounded FDs.
	csvDir := t.TempDir()
	csvPipe := anansi.NewCSVPipeline(csvDir, anansi.WithCSVMaxOpenFiles(2))
	t.Cleanup(func() { _ = csvPipe.Close() })

	if err := csvPipe.WriteBatch(ctx, &anansi.ItemBatch{
		Table:    "sales.v1",
		Op:       anansi.OpSave,
		Columns:  []string{"formula", "special", "delta"},
		RowCount: 2,
		Values: [][]any{
			{"=cmd|'/C calc'!A0", "+SUM(A1:A2)"},
			{"hello, \"world\"\nline2", "@mention"},
			{-19.95, 42.0},
		},
	}); err != nil {
		t.Fatalf("CSV WriteBatch(sales.v1): %v", err)
	}
	// Colliding sanitized name "sales/v1" -> must disambiguate to separate file!
	if err := csvPipe.WriteBatch(ctx, &anansi.ItemBatch{
		Table:    "sales/v1",
		Op:       anansi.OpSave,
		Columns:  []string{"k"},
		RowCount: 1,
		Values:   [][]any{{"-dangerous"}},
	}); err != nil {
		t.Fatalf("CSV WriteBatch(sales/v1): %v", err)
	}
	// Write 5 extra tables to exercise LRU eviction with MaxOpenFiles=2.
	for i := range 5 {
		if err := csvPipe.WriteBatch(ctx, &anansi.ItemBatch{
			Table:    fmt.Sprintf("extra_%d", i),
			Op:       anansi.OpSave,
			Columns:  []string{"id"},
			RowCount: 1,
			Values:   [][]any{{i}},
		}); err != nil {
			t.Fatalf("CSV WriteBatch(extra_%d): %v", i, err)
		}
	}
	if err := csvPipe.Close(); err != nil {
		t.Fatalf("CSVPipeline.Close: %v", err)
	}

	rawCSV, err := os.ReadFile(filepath.Join(csvDir, "sales_v1.csv"))
	if err != nil {
		t.Fatalf("read sales_v1.csv: %v", err)
	}
	csvRecs, err := csv.NewReader(bytes.NewReader(rawCSV)).ReadAll()
	if err != nil || len(csvRecs) != 3 {
		t.Fatalf("unexpected sales_v1.csv records: %v err=%v", csvRecs, err)
	}
	if csvRecs[1][0] != "'=cmd|'/C calc'!A0" || csvRecs[2][0] != "'+SUM(A1:A2)" {
		t.Fatalf("CSV formula escaping failed: %v", csvRecs)
	}
	if csvRecs[1][1] != "hello, \"world\"\nline2" || csvRecs[2][1] != "'@mention" {
		t.Fatalf("CSV special char / @ escaping failed: %v", csvRecs)
	}
	if csvRecs[1][2] != "-19.95" {
		t.Fatalf("negative float64 should NOT be formula-escaped, got %q", csvRecs[1][2])
	}
	disambig, _ := filepath.Glob(filepath.Join(csvDir, "sales_v1_*.csv"))
	if len(disambig) != 1 {
		t.Fatalf("expected 1 disambiguated CSV file for sales/v1, got %v", disambig)
	}

	// 3. JSONLPipeline: atomic NaN rejection + Engine mixed EmitItem[T] & EmitUpdateItem[T] multi-table flush.
	jsonlDir := t.TempDir()
	jsonlPipe := anansi.NewJSONLPipeline(jsonlDir, anansi.WithJSONLMaxOpenFiles(2))
	t.Cleanup(func() { _ = jsonlPipe.Close() })

	if err := jsonlPipe.WriteBatch(ctx, &anansi.ItemBatch{
		Table:    "products",
		Op:       anansi.OpSave,
		Columns:  []string{"sku", "price"},
		RowCount: 1,
		Values:   [][]any{{"bad-nan"}, {math.NaN()}},
	}); err == nil {
		t.Fatal("expected JSONLPipeline to reject NaN float without writing torn line")
	}

	dl := &stubInlineDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
		return &anansi.Response{Request: a.Request, URL: a.Request.URL, StatusCode: http.StatusOK}, nil
	}}
	multiSpider := &e2eFuncSpider{
		name:  "e2e-jsonl-multi-table",
		seeds: []*anansi.Request{anansi.NewRequest("https://catalog.example/batch")},
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, scope *anansi.Scope, _ *anansi.Response) error {
				if err := scope.EmitItem(productSaveItem{SKU: "sku-1", Name: "Widget", Price: 19.99}); err != nil {
					return err
				}
				if err := scope.EmitUpdateItem(productSaveItem{SKU: "sku-1", Name: "Widget Pro", Price: 24.99}, "name", "price"); err != nil {
					return err
				}
				return scope.EmitItem(auditRowItem{ID: "ev-1", Note: "updated sku-1"})
			})
		},
	}

	eng := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithDownloader(dl),
		anansi.WithPipeline(jsonlPipe),
		anansi.WithItemBatchSize(10),
		anansi.WithItemFlushInterval(15*time.Millisecond),
		anansi.WithPollInterval(10*time.Millisecond),
	)
	t.Cleanup(func() { _ = eng.Close() })
	if err := eng.Run(ctx, multiSpider); err != nil {
		t.Fatalf("Engine.Run(jsonl multi-table): %v", err)
	}
	if err := jsonlPipe.Close(); err != nil {
		t.Fatalf("JSONLPipeline.Close: %v", err)
	}

	prodLines := readNonEmptyLines(t, filepath.Join(jsonlDir, "products.jsonl"))
	if len(prodLines) != 2 {
		t.Fatalf("expected 2 clean JSONL rows in products.jsonl (no torn NaN row), got %d: %v", len(prodLines), prodLines)
	}
	for _, line := range prodLines {
		var row map[string]any
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("invalid products.jsonl line %q: %v", line, err)
		}
	}
	auditLines := readNonEmptyLines(t, filepath.Join(jsonlDir, "audit_events.jsonl"))
	if len(auditLines) != 1 {
		t.Fatalf("expected 1 row in audit_events.jsonl, got %d", len(auditLines))
	}

	_ = eng.Close()
	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

func readNonEmptyLines(t *testing.T, path string) []string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var out []string
	for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

// TestE2EEngine_CLIReplayEndToEnd exercises the real `cmd/anansi replay` CLI
// end-to-end: generates a JSONL dead-letter file with WireEnvelope +
// DeadLetterRecord + duplicates, verifies `-validate-only`, then runs
// `-execute -block-private-ips=false -limit 2 -out-dir ...` against a local
// mock server and validates the output JSONL and streaming `-limit` enforcement.
func TestE2EEngine_CLIReplayEndToEnd(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	var serverHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serverHits.Add(1)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, "replayed:"+r.URL.Path)
	}))
	t.Cleanup(srv.Close)

	tmpDir := t.TempDir()
	dlqFile := filepath.Join(tmpDir, "deadletters.jsonl")

	// Build 4 lines: 1 WireEnvelope(DeadLetterRecord), 1 duplicate of it, 2 unique raw DeadLetterRecords.
	rec1 := anansi.DeadLetterRecord{
		Spider: "cli-replay-spider",
		Request: anansi.NewRequest(srv.URL+"/item/1",
			anansi.WithHeader("X-Replay", "1"),
		),
		Reason: "transient timeout",
	}
	wire1, err := anansi.MarshalWire(rec1)
	if err != nil {
		t.Fatalf("MarshalWire(rec1): %v", err)
	}
	dup1, err := json.Marshal(rec1, anansi.JSONMarshalOptions())
	if err != nil {
		t.Fatalf("Marshal(dup1): %v", err)
	}
	rec2 := anansi.DeadLetterRecord{
		Spider:  "cli-replay-spider",
		Request: anansi.NewRequest(srv.URL + "/item/2"),
		Reason:  "503 unavailable",
	}
	raw2, err := json.Marshal(rec2, anansi.JSONMarshalOptions())
	if err != nil {
		t.Fatalf("Marshal(rec2): %v", err)
	}
	rec3 := anansi.DeadLetterRecord{
		Spider:  "cli-replay-spider",
		Request: anansi.NewRequest(srv.URL + "/item/3"),
		Reason:  "502 bad gateway",
	}
	raw3, err := json.Marshal(rec3, anansi.JSONMarshalOptions())
	if err != nil {
		t.Fatalf("Marshal(rec3): %v", err)
	}

	content := strings.Join([]string{string(wire1), string(dup1), string(raw2), string(raw3)}, "\n") + "\n"
	if err := os.WriteFile(dlqFile, []byte(content), 0o644); err != nil {
		t.Fatalf("write dlqFile: %v", err)
	}

	// Build the cmd/anansi binary once into t.TempDir() (from repo root ..) so
	// both CLI invocations run fast and deterministically.
	repoRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve repoRoot: %v", err)
	}
	cliBin := filepath.Join(tmpDir, "anansi-cli")
	buildCmd := exec.Command("go", "build", "-o", cliBin, "./cmd/anansi")
	buildCmd.Dir = repoRoot
	buildCmd.Env = append(os.Environ(), "GOWORK=off")
	if out, bErr := buildCmd.CombinedOutput(); bErr != nil {
		t.Fatalf("go build ./cmd/anansi failed: %v\n%s", bErr, string(out))
	}

	// 1. Validate-only mode: 4 lines, 4 valid, 3 unique emitted, 1 duplicate, 0 invalid.
	valCmd := exec.Command(cliBin, "replay", "-input", dlqFile, "-validate-only")
	valOut, err := valCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("anansi replay -validate-only failed: %v\n%s", err, string(valOut))
	}
	if !strings.Contains(string(valOut), "valid=4 emitted=3 duplicates=1 filtered=0 invalid=0") {
		t.Fatalf("unexpected -validate-only output:\n%s", string(valOut))
	}

	// 2. Execute mode with streaming -limit 2 -> only 2 requests hit the local server & land in replay_results.jsonl.
	outDir := filepath.Join(tmpDir, "replay-out")
	execCmd := exec.Command(cliBin, "replay",
		"-input", dlqFile,
		"-execute",
		"-block-private-ips=false",
		"-limit", "2",
		"-concurrency", "2",
		"-out-dir", outDir,
	)
	execOut, err := execCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("anansi replay -execute failed: %v\n%s", err, string(execOut))
	}

	if got := serverHits.Load(); got != 2 {
		t.Fatalf("CLI replay -limit 2 hit mock server %d times, want 2\ncli output:\n%s", got, string(execOut))
	}

	resultLines := readNonEmptyLines(t, filepath.Join(outDir, "replay_results.jsonl"))
	if len(resultLines) != 2 {
		t.Fatalf("expected 2 JSONL result lines in replay_results.jsonl, got %d: %v", len(resultLines), resultLines)
	}
	for _, line := range resultLines {
		var rec struct {
			URL        string `json:"url"`
			StatusCode int    `json:"status_code"`
			BodyBytes  int    `json:"body_bytes"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("unmarshal replay result line %q: %v", line, err)
		}
		if rec.StatusCode != http.StatusOK || rec.BodyBytes == 0 || !strings.HasPrefix(rec.URL, srv.URL+"/item/") {
			t.Fatalf("unexpected replay result record: %+v", rec)
		}
	}

	srv.Close()
	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}
