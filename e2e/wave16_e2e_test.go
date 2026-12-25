package e2e_test

import (
	"bufio"
	"context"
	cryptotls "crypto/tls"
	stdsql "database/sql"
	"database/sql/driver"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	ajs "github.com/ShellMonster/anansi-spider/ext/js"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	arod "github.com/ShellMonster/anansi-spider/ext/rod"
	"github.com/ShellMonster/anansi-spider/ext/selector"
	asql "github.com/ShellMonster/anansi-spider/ext/sql"
	atls "github.com/ShellMonster/anansi-spider/ext/tls"
	"github.com/ShellMonster/anansi-spider/testkit"
)

// Compile-time cross-module interface satisfaction checks for Wave 16
// distributed cooldown stores and relational frontiers.
var (
	_ anansi.CooldownStore    = (*aredis.CooldownStore)(nil)
	_ anansi.CooldownStore    = (*asql.MySQLCooldownStore)(nil)
	_ anansi.CooldownStore    = (*asql.PostgresCooldownStore)(nil)
	_ anansi.Frontier         = (*asql.MySQLFrontier)(nil)
	_ anansi.CountingFrontier = (*asql.MySQLFrontier)(nil)
	_ anansi.Frontier         = (*asql.PostgresFrontier)(nil)
	_ anansi.CountingFrontier = (*asql.PostgresFrontier)(nil)
)

// -----------------------------------------------------------------------------
// Shared test types for Wave 16 E2E scenarios
// -----------------------------------------------------------------------------

type wave16SSRState struct {
	Catalog string              `json:"catalog"`
	Items   []wave16ProductItem `json:"items"`
}

type wave16ProductItem struct {
	SKU        string `anansi:"sku,unique" json:"sku"`
	Name       string `anansi:"name" json:"name"`
	PriceCents int    `anansi:"price_cents" json:"price_cents"`
	Catalog    string `anansi:"catalog" json:"catalog"`
}

func (wave16ProductItem) TableName() string { return "wave16_products" }

type wave16DocItem struct {
	Topic   string `anansi:"topic,unique" json:"topic"`
	Message string `anansi:"message" json:"message"`
}

func (wave16DocItem) TableName() string { return "wave16_docs" }

type wave16CollectPipeline[T any] struct {
	mu    sync.Mutex
	items []T
}

func (p *wave16CollectPipeline[T]) WriteBatch(_ context.Context, batch *anansi.ItemBatch) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, raw := range batch.RawItems {
		if it, ok := raw.(T); ok {
			p.items = append(p.items, it)
		}
	}
	return nil
}

func (p *wave16CollectPipeline[T]) Close() error { return nil }

func (p *wave16CollectPipeline[T]) snapshot() []T {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.items)
}

type wave16SpyFrontier struct {
	*anansi.MemoryFrontier
	mu          sync.Mutex
	popFailures []int
	nacks       []anansi.NackDecision
	cooldowns   map[string]time.Time
	onNack      func([]anansi.NackDecision)
}

func newWave16SpyFrontier() *wave16SpyFrontier {
	return &wave16SpyFrontier{
		MemoryFrontier: anansi.NewMemoryFrontier(),
		cooldowns:      make(map[string]time.Time),
	}
}

func (f *wave16SpyFrontier) PopBatch(ctx context.Context, params anansi.PopParams) ([]anansi.Lease, error) {
	leases, err := f.MemoryFrontier.PopBatch(ctx, params)
	if len(leases) > 0 {
		f.mu.Lock()
		for _, l := range leases {
			f.popFailures = append(f.popFailures, l.Failures)
		}
		f.mu.Unlock()
	}
	return leases, err
}

func (f *wave16SpyFrontier) NackBatch(ctx context.Context, decisions []anansi.NackDecision) error {
	f.mu.Lock()
	f.nacks = append(f.nacks, decisions...)
	cb := f.onNack
	f.mu.Unlock()
	if cb != nil {
		cb(decisions)
	}
	return f.MemoryFrontier.NackBatch(ctx, decisions)
}

func (f *wave16SpyFrontier) CooldownBucket(ctx context.Context, bucketKey string, until time.Time) error {
	f.mu.Lock()
	f.cooldowns[bucketKey] = until
	f.mu.Unlock()
	return f.MemoryFrontier.CooldownBucket(ctx, bucketKey, until)
}

func findChrome150Profile(t *testing.T) anansi.BrowserProfile {
	t.Helper()
	for _, p := range anansi.BuiltinProfiles(anansi.CategoryChrome) {
		if p.TLSKey == "chrome_150" && p.OS == "macos" {
			return p.Clone()
		}
	}
	t.Fatal("built-in chrome_150 macOS profile not found in CategoryChrome")
	return anansi.BrowserProfile{}
}

// -----------------------------------------------------------------------------
// Scenario 1: ext/tls Chrome 150 + IdentityMiddleware + ext/js SSR + ext/selector
// -----------------------------------------------------------------------------

func TestE2EWave16_Chrome150IdentityModeAndJSSRExtraction(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	chrome150 := findChrome150Profile(t)

	t.Run("ModeDocumentAndModeFetchOverHTTP2", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Proto", r.Proto)
			for _, h := range []string{
				"User-Agent",
				"Sec-Ch-Ua",
				"Accept",
				"Priority",
				"Sec-Fetch-Mode",
				"Sec-Fetch-Dest",
				"Sec-Fetch-User",
				"Upgrade-Insecure-Requests",
			} {
				w.Header().Set("Echo-"+h, r.Header.Get(h))
			}
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "ok")
		})

		srv := httptest.NewUnstartedServer(mux)
		srv.EnableHTTP2 = true
		srv.StartTLS()
		defer srv.Close()

		dl := atls.NewDownloader(
			atls.WithInsecureSkipVerify(true),
			atls.WithRequestTimeout(5*time.Second),
		)
		defer dl.Close()

		picker := anansi.NewProfilePicker(anansi.WithProfiles(chrome150))
		chain := anansi.Chain(dl.Download, anansi.IdentityMiddleware(picker))

		// 1. ModeDocument (default) over HTTP/2.
		docReq := anansi.NewRequest(srv.URL + "/echo")
		docResp, err := chain(ctx, &anansi.Attempt{Request: docReq})
		if err != nil {
			t.Fatalf("ModeDocument download failed: %v", err)
		}
		defer docResp.Close()

		if got := docResp.Headers.Get("X-Proto"); got != "HTTP/2.0" {
			t.Fatalf("ModeDocument proto = %q, want HTTP/2.0", got)
		}
		if got := docResp.Headers.Get("Echo-Priority"); got != "u=0, i" {
			t.Fatalf("ModeDocument Priority = %q, want %q", got, "u=0, i")
		}
		if got := docResp.Headers.Get("Echo-User-Agent"); got != chrome150.UA || !strings.Contains(got, "Chrome/150.0.0.0") {
			t.Fatalf("ModeDocument User-Agent = %q, want Chrome 150 UA %q", got, chrome150.UA)
		}
		wantSecCHUA := chrome150.Headers["Sec-Ch-Ua"]
		if got := docResp.Headers.Get("Echo-Sec-Ch-Ua"); got != wantSecCHUA || !strings.Contains(got, `"150"`) {
			t.Fatalf("ModeDocument Sec-Ch-Ua = %q, want %q", got, wantSecCHUA)
		}
		if got := docResp.Headers.Get("Echo-Upgrade-Insecure-Requests"); got != "1" {
			t.Fatalf("ModeDocument Upgrade-Insecure-Requests = %q, want 1", got)
		}
		if got := docResp.Headers.Get("Echo-Sec-Fetch-User"); got != "?1" {
			t.Fatalf("ModeDocument Sec-Fetch-User = %q, want ?1", got)
		}
		if got := docResp.Headers.Get("Echo-Sec-Fetch-Mode"); got != "navigate" {
			t.Fatalf("ModeDocument Sec-Fetch-Mode = %q, want navigate", got)
		}
		if got := docResp.Headers.Get("Echo-Sec-Fetch-Dest"); got != "document" {
			t.Fatalf("ModeDocument Sec-Fetch-Dest = %q, want document", got)
		}

		// 2. ModeFetch over HTTP/2: Accept: */*, Priority: u=1, i, nav-only headers stripped.
		fetchReq := anansi.NewRequest(
			srv.URL+"/echo",
			// Pre-populate nav-only headers to verify ModeFetch strips them.
			anansi.WithHeader("Upgrade-Insecure-Requests", "1"),
			anansi.WithHeader("Sec-Fetch-User", "?1"),
		)
		if err := fetchReq.SetMeta(anansi.RequestModeMetaKey, anansi.ModeFetch); err != nil {
			t.Fatalf("SetMeta(ModeFetch): %v", err)
		}
		fetchResp, err := chain(ctx, &anansi.Attempt{Request: fetchReq})
		if err != nil {
			t.Fatalf("ModeFetch download failed: %v", err)
		}
		defer fetchResp.Close()

		if got := fetchResp.Headers.Get("X-Proto"); got != "HTTP/2.0" {
			t.Fatalf("ModeFetch proto = %q, want HTTP/2.0", got)
		}
		if got := fetchResp.Headers.Get("Echo-Accept"); got != "*/*" {
			t.Fatalf("ModeFetch Accept = %q, want */*", got)
		}
		if got := fetchResp.Headers.Get("Echo-Priority"); got != "u=1, i" {
			t.Fatalf("ModeFetch Priority = %q, want %q", got, "u=1, i")
		}
		if got := fetchResp.Headers.Get("Echo-Sec-Fetch-Mode"); got != "cors" {
			t.Fatalf("ModeFetch Sec-Fetch-Mode = %q, want cors", got)
		}
		if got := fetchResp.Headers.Get("Echo-Sec-Fetch-Dest"); got != "empty" {
			t.Fatalf("ModeFetch Sec-Fetch-Dest = %q, want empty", got)
		}
		if got := fetchResp.Headers.Get("Echo-Upgrade-Insecure-Requests"); got != "" {
			t.Fatalf("ModeFetch leaked Upgrade-Insecure-Requests = %q", got)
		}
		if got := fetchResp.Headers.Get("Echo-Sec-Fetch-User"); got != "" {
			t.Fatalf("ModeFetch leaked Sec-Fetch-User = %q", got)
		}
	})

	t.Run("WireHeaderOrderMatchesSSOTChromeHeaderOrder", func(t *testing.T) {
		certSrv := httptest.NewTLSServer(http.NewServeMux())
		tlsCert := certSrv.TLS.Certificates[0]
		certSrv.Close()

		ln, err := cryptotls.Listen("tcp", "127.0.0.1:0", &cryptotls.Config{
			Certificates: []cryptotls.Certificate{tlsCert},
			NextProtos:   []string{"http/1.1"},
		})
		if err != nil {
			t.Fatalf("tls.Listen: %v", err)
		}
		defer ln.Close()

		wireOrderCh := make(chan []string, 1)
		go func() {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			br := bufio.NewReader(conn)
			if _, err := br.ReadString('\n'); err != nil {
				return
			}
			var order []string
			for {
				line, err := br.ReadString('\n')
				if err != nil {
					break
				}
				trimmed := strings.TrimRight(line, "\r\n")
				if trimmed == "" {
					break
				}
				if name, _, ok := strings.Cut(trimmed, ":"); ok {
					order = append(order, strings.ToLower(strings.TrimSpace(name)))
				}
			}
			wireOrderCh <- order
			_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
		}()

		dl := atls.NewDownloader(
			atls.WithDisableHTTP2(true),
			atls.WithInsecureSkipVerify(true),
			atls.WithRequestTimeout(5*time.Second),
		)
		defer dl.Close()

		picker := anansi.NewProfilePicker(anansi.WithProfiles(chrome150))
		chain := anansi.Chain(dl.Download, anansi.IdentityMiddleware(picker))

		resp, err := chain(ctx, &anansi.Attempt{
			Request: anansi.NewRequest("https://" + ln.Addr().String() + "/wire-order"),
		})
		if err != nil {
			t.Fatalf("wire order download failed: %v", err)
		}
		_ = resp.Close()

		var gotOrder []string
		select {
		case gotOrder = <-wireOrderCh:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for wire header order")
		}

		// Every emitted header that appears in SSOT anansi.ChromeHeaderOrder()
		// MUST preserve the exact relative order defined by ChromeHeaderOrder().
		ssotOrder := anansi.ChromeHeaderOrder()
		ssotRank := make(map[string]int, len(ssotOrder))
		for i, h := range ssotOrder {
			ssotRank[h] = i
		}
		var matched []string
		prevRank := -1
		for _, h := range gotOrder {
			rank, ok := ssotRank[h]
			if !ok {
				continue
			}
			if rank <= prevRank {
				t.Fatalf("header %q (ssot rank %d) appeared out of SSOT ChromeHeaderOrder order after rank %d; wire=%v ssot=%v", h, rank, prevRank, gotOrder, ssotOrder)
			}
			prevRank = rank
			matched = append(matched, h)
		}
		for _, required := range []string{
			"sec-ch-ua",
			"sec-ch-ua-mobile",
			"sec-ch-ua-platform",
			"upgrade-insecure-requests",
			"user-agent",
			"accept",
			"sec-fetch-site",
			"sec-fetch-mode",
			"sec-fetch-user",
			"sec-fetch-dest",
			"accept-encoding",
			"accept-language",
			"priority",
		} {
			if !slices.Contains(matched, required) {
				t.Fatalf("missing required Chrome header %q in wire headers %v", required, gotOrder)
			}
		}
	})

	t.Run("EngineChrome150SelectorAndJSSandboxSSRPipeline", func(t *testing.T) {
		var (
			hdrMu       sync.Mutex
			seenUA      string
			seenSecCHUA string
			seenPrio    string
			seenProto   string
		)
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hdrMu.Lock()
			seenUA = r.Header.Get("User-Agent")
			seenSecCHUA = r.Header.Get("Sec-Ch-Ua")
			seenPrio = r.Header.Get("Priority")
			seenProto = r.Proto
			hdrMu.Unlock()

			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = io.WriteString(w, `<!doctype html>
<html>
<head><title>SSR Storefront</title></head>
<body>
  <script>window.__ANALYTICS__ = { ok: true };</script>
  <script id="ssr-state">
    (function() {
      var catalog = "wave16-ssr";
      window.__INITIAL_STATE__ = {
        catalog: catalog,
        items: [
          { sku: "SKU-101", name: "Mechanical Keyboard", price_cents: 14900, catalog: catalog },
          { sku: "SKU-202", name: "Ergonomic Mouse", price_cents: 8900, catalog: catalog }
        ]
      };
    })();
  </script>
</body>
</html>`)
		}))
		srv.EnableHTTP2 = true
		srv.StartTLS()
		defer srv.Close()

		dl := atls.NewDownloader(
			atls.WithInsecureSkipVerify(true),
			atls.WithRequestTimeout(5*time.Second),
		)
		defer dl.Close()

		sb, err := ajs.New(ajs.WithTimeout(2 * time.Second))
		if err != nil {
			t.Fatalf("js.New: %v", err)
		}
		defer sb.Close()

		pipe := &wave16CollectPipeline[wave16ProductItem]{}
		picker := anansi.NewProfilePicker(anansi.WithProfiles(chrome150))

		spider := &e2eFuncSpider{
			name:  "wave16-ssr-extract",
			seeds: []*anansi.Request{anansi.NewRequest(srv.URL + "/catalog")},
			register: func(r *anansi.Router) {
				r.Default(func(hCtx context.Context, sc *anansi.Scope, resp *anansi.Response) error {
					doc := selector.New(resp)
					scripts := doc.CSS("script").All()
					if len(scripts) != 2 {
						return fmt.Errorf("expected 2 <script> blocks, got %d", len(scripts))
					}

					// Direct ExtractGlobalJSON on the targeted #ssr-state script.
					ssrScript := doc.CSS("script#ssr-state").First()
					rawJSON, err := sb.ExtractGlobalJSON(hCtx, ssrScript, "window.__INITIAL_STATE__")
					if err != nil {
						return fmt.Errorf("ExtractGlobalJSON: %w", err)
					}
					var fromRaw wave16SSRState
					if err := json.Unmarshal(rawJSON, &fromRaw, anansi.JSONUnmarshalOptions()); err != nil {
						return fmt.Errorf("unmarshal ExtractGlobalJSON: %w", err)
					}

					// Multi-script scan via ExtractFirstGlobal skipping unrelated scripts.
					state, err := ajs.ExtractFirstGlobal[wave16SSRState](hCtx, sb, scripts, "window.__INITIAL_STATE__")
					if err != nil {
						return fmt.Errorf("ExtractFirstGlobal: %w", err)
					}
					if state.Catalog != fromRaw.Catalog || len(state.Items) != len(fromRaw.Items) {
						return fmt.Errorf("mismatch between ExtractGlobalJSON (%+v) and ExtractFirstGlobal (%+v)", fromRaw, state)
					}

					for _, item := range state.Items {
						if err := sc.EmitItem(item); err != nil {
							return err
						}
					}
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(dl),
			anansi.WithMiddleware(anansi.IdentityMiddleware(picker)),
			anansi.WithPipeline(pipe),
			anansi.WithPollInterval(5*time.Millisecond),
			anansi.WithShutdownTimeout(2*time.Second),
		)
		defer eng.Close()

		if err := eng.Run(ctx, spider); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}

		hdrMu.Lock()
		ua, chUA, prio, proto := seenUA, seenSecCHUA, seenPrio, seenProto
		hdrMu.Unlock()

		if proto != "HTTP/2.0" {
			t.Fatalf("Engine ext/tls proto = %q, want HTTP/2.0", proto)
		}
		if ua != chrome150.UA || !strings.Contains(chUA, `"150"`) || prio != "u=0, i" {
			t.Fatalf("unexpected Chrome 150 wire headers: UA=%q Sec-Ch-Ua=%q Priority=%q", ua, chUA, prio)
		}

		items := pipe.snapshot()
		if len(items) != 2 {
			t.Fatalf("pipeline items = %+v, want 2 items", items)
		}
		if items[0].SKU != "SKU-101" || items[0].PriceCents != 14900 || items[0].Catalog != "wave16-ssr" {
			t.Fatalf("unexpected item[0]: %+v", items[0])
		}
		if items[1].SKU != "SKU-202" || items[1].PriceCents != 8900 || items[1].Catalog != "wave16-ssr" {
			t.Fatalf("unexpected item[1]: %+v", items[1])
		}

		// Sandbox closes cleanly and fails closed afterward.
		if err := sb.Close(); err != nil {
			t.Fatalf("sb.Close: %v", err)
		}
		if _, err := sb.ExtractGlobalJSON(ctx, "window.x = 1", "window.x"); !errors.Is(err, ajs.ErrSandboxClosed) {
			t.Fatalf("closed Sandbox err = %v, want ErrSandboxClosed", err)
		}
	})

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// -----------------------------------------------------------------------------
// Scenario 2: AntiBotClassifierMiddleware + WithSoftBlockDefer(true) +
// HostBreaker + CheckpointSnapshot.BucketCooldowns
// -----------------------------------------------------------------------------

func TestE2EWave16_AntiBotSoftBlockDeferBreakerAndCheckpointCooldowns(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("JSONNoFalsePositiveAndHTMLSoftBlockDeferPreservesBudget", func(t *testing.T) {
		var (
			recoverHits atomic.Int32
			loopHits    atomic.Int32
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/docs":
				w.Header().Set("Content-Type", "application/json; charset=utf-8")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `{"topic":"captcha","message":"access denied — just a moment... checking your browser & too many requests docs"}`)
			case "/challenge-recover":
				if recoverHits.Add(1) <= 2 {
					w.Header().Set("Content-Type", "text/html; charset=utf-8")
					w.WriteHeader(http.StatusOK)
					_, _ = io.WriteString(w, `<html><head><title>Just a moment...</title></head><body>Checking your browser before accessing...</body></html>`)
					return
				}
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `<html><body><div id="content">RECOVERED_CONTENT</div></body></html>`)
			case "/challenge-loop":
				loopHits.Add(1)
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `<html><body><div class="cf-browser-verification">Attention Required</div></body></html>`)
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		// Direct unit check on default NewAntiBotClassifier() with JSON containing
		// soft-block keywords ("captcha", "access denied", "checking your browser").
		classifier := anansi.NewAntiBotClassifier()
		jsonResp := &anansi.Response{
			StatusCode: http.StatusOK,
			Headers:    http.Header{"Content-Type": {"application/json"}},
			Body:       []byte(`{"topic":"captcha","message":"access denied — checking your browser"}`),
		}
		if err := classifier(ctx, anansi.NewRequest(srv.URL+"/api/docs"), jsonResp); err != nil {
			t.Fatalf("default NewAntiBotClassifier false-positived JSON payload: %v", err)
		}

		// HTML challenge triggers *SoftBlockError with Defer=true.
		htmlChallengeResp := &anansi.Response{
			StatusCode: http.StatusOK,
			Headers:    http.Header{"Content-Type": {"text/html"}},
			Body:       []byte(`<html><body>Just a moment... Checking your browser</body></html>`),
		}
		sbErr := classifier(ctx, anansi.NewRequest(srv.URL+"/challenge-recover"), htmlChallengeResp)
		sb, ok := anansi.IsSoftBlock(sbErr)
		if !ok || !sb.Defer {
			t.Fatalf("HTML challenge err = %v, want *SoftBlockError with Defer=true", sbErr)
		}

		// Engine end-to-end: JSON API flows into pipeline; HTML challenge defers
		// twice via NackDefer without consuming DefaultMaxRetries(0) budget.
		httpDL := anansi.NewHTTPDownloader(
			anansi.WithBlockPrivateIPs(false),
			anansi.WithRequestTimeout(5*time.Second),
		)
		defer httpDL.Close()

		spyFrontier := newWave16SpyFrontier()
		defer spyFrontier.Close()

		docPipe := &wave16CollectPipeline[wave16DocItem]{}
		var recoveredBody atomic.Value

		spider := &e2eFuncSpider{
			name: "wave16-antibot-recover",
			seeds: []*anansi.Request{
				anansi.NewRequest(srv.URL+"/api/docs", anansi.WithHandler("api")),
				anansi.NewRequest(srv.URL+"/challenge-recover", anansi.WithHandler("html")),
			},
			register: func(r *anansi.Router) {
				r.Handle("api", func(_ context.Context, sc *anansi.Scope, resp *anansi.Response) error {
					var item wave16DocItem
					if err := json.Unmarshal(resp.Body, &item, anansi.JSONUnmarshalOptions()); err != nil {
						return err
					}
					return sc.EmitItem(item)
				})
				r.Handle("html", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
					recoveredBody.Store(selector.New(resp).CSS("#content").First())
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithFrontier(spyFrontier),
			anansi.WithDownloader(httpDL),
			anansi.WithPipeline(docPipe),
			anansi.WithMiddleware(anansi.AntiBotClassifierMiddleware(
				anansi.WithAntiBotCooldown(20*time.Millisecond),
			)),
			// Zero retry budget proves NackDefer preserves Lease.Failures (Invariant 3).
			anansi.WithDefaultMaxRetries(0),
			anansi.WithMaxThrottleDefers(5),
			anansi.WithPollInterval(5*time.Millisecond),
			anansi.WithShutdownTimeout(2*time.Second),
		)
		defer eng.Close()

		if err := eng.Run(ctx, spider); err != nil {
			t.Fatalf("Engine.Run(recover) failed: %v", err)
		}

		docs := docPipe.snapshot()
		if len(docs) != 1 || docs[0].Topic != "captcha" || !strings.Contains(docs[0].Message, "access denied") {
			t.Fatalf("JSON API doc pipeline = %+v, want 1 doc with topic=captcha", docs)
		}
		if got, _ := recoveredBody.Load().(string); got != "RECOVERED_CONTENT" {
			t.Fatalf("recovered HTML content = %q, want RECOVERED_CONTENT", got)
		}
		if recoverHits.Load() != 3 {
			t.Fatalf("recoverHits = %d, want 3 (2 challenges + 1 success)", recoverHits.Load())
		}

		spyFrontier.mu.Lock()
		for i, f := range spyFrontier.popFailures {
			if f != 0 {
				spyFrontier.mu.Unlock()
				t.Fatalf("Invariant 3 violated: pop[%d] had Lease.Failures=%d, want 0", i, f)
			}
		}
		if len(spyFrontier.nacks) != 2 {
			nacksCopy := slices.Clone(spyFrontier.nacks)
			spyFrontier.mu.Unlock()
			t.Fatalf("expected 2 NackDefer decisions, got %+v", nacksCopy)
		}
		for i, dec := range spyFrontier.nacks {
			if dec.Action != anansi.NackDefer {
				spyFrontier.mu.Unlock()
				t.Fatalf("nack[%d].Action = %v, want NackDefer", i, dec.Action)
			}
		}
		srvURL, _ := url.Parse(srv.URL)
		if _, cooled := spyFrontier.cooldowns[srvURL.Hostname()]; !cooled {
			cds := spyFrontier.cooldowns
			spyFrontier.mu.Unlock()
			t.Fatalf("expected bucket cooldown for %q, got %v", srvURL.Hostname(), cds)
		}
		spyFrontier.mu.Unlock()

		// Infinite challenge loop MUST be bounded by MaxThrottleDefers(2) and dead-lettered.
		dlq := anansi.NewMemoryDeadLetterSink(16)
		defer dlq.Close()

		loopFrontier := newWave16SpyFrontier()
		defer loopFrontier.Close()

		loopSpider := &e2eFuncSpider{
			name:  "wave16-antibot-loop-cap",
			seeds: []*anansi.Request{anansi.NewRequest(srv.URL + "/challenge-loop")},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
					t.Error("parser should never run on dead-lettered challenge loop")
					return nil
				})
			},
		}

		loopEng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithFrontier(loopFrontier),
			anansi.WithDownloader(httpDL),
			anansi.WithDeadLetterSink(dlq),
			anansi.WithMiddleware(anansi.AntiBotClassifierMiddleware(
				anansi.WithAntiBotCooldown(10*time.Millisecond),
			)),
			anansi.WithDefaultMaxRetries(0),
			anansi.WithMaxThrottleDefers(2),
			anansi.WithPollInterval(5*time.Millisecond),
			anansi.WithShutdownTimeout(2*time.Second),
		)
		defer loopEng.Close()

		if err := loopEng.Run(ctx, loopSpider); err != nil {
			t.Fatalf("Engine.Run(loop) failed: %v", err)
		}
		// 2 allowed deferrals + 3rd attempt exceeds MaxThrottleDefers(2) -> dead-letter.
		if loopHits.Load() != 3 {
			t.Fatalf("loopHits = %d, want 3", loopHits.Load())
		}
		recs, err := dlq.ReadBatch(ctx, 10)
		if err != nil {
			t.Fatalf("dlq.ReadBatch: %v", err)
		}
		if len(recs) != 1 || !strings.Contains(recs[0].Reason, "soft block deferrals exhausted") {
			t.Fatalf("DLQ records = %+v, want 1 record mentioning soft block deferrals exhausted", recs)
		}
	})

	t.Run("HostBreakerAndCheckpointBucketCooldownSurvival", func(t *testing.T) {
		cpDir := filepath.Join(t.TempDir(), "wave16-cp")

		synctest.Test(t, func(t *testing.T) {
			synCtx := context.Background()

			// 1. HostBreaker + AntiBotClassifierMiddleware: AntiBotClassifierMiddleware
			// runs outermost and BreakerMiddleware innermost so BreakerMiddleware
			// observes the real HTTP 429 and trips the 500ms breaker before
			// AntiBotClassifierMiddleware converts it into a 50ms SoftBlock deferral.
			// When the 50ms deferral expires, BreakerMiddleware short-circuits with
			// ErrHostCoolingDown without hitting breakerDL -> Engine defers with
			// "host_cooling_down" without consuming failure budget.
			const breakerBase = 500 * time.Millisecond
			breaker := anansi.NewHostBreaker(
				anansi.WithBreakerBase(breakerBase),
				anansi.WithBreakerMax(2*time.Second),
			)
			var (
				breakerHits atomic.Int32
				firstHitNs  atomic.Int64
				secondHitNs atomic.Int64
			)
			breakerDL := &stubInlineDownloader{
				fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
					hit := breakerHits.Add(1)
					if hit == 1 {
						firstHitNs.Store(time.Now().UnixNano())
						return &anansi.Response{
							Request:    a.Request,
							StatusCode: http.StatusTooManyRequests,
							Body:       []byte("too many requests"),
						}, nil
					}
					if hit == 2 {
						secondHitNs.Store(time.Now().UnixNano())
					}
					return &anansi.Response{
						Request:    a.Request,
						StatusCode: http.StatusOK,
						Body:       []byte("ok"),
					}, nil
				},
			}

			breakerFrontier := newWave16SpyFrontier()
			defer breakerFrontier.Close()

			var (
				observedBreakerTripped atomic.Bool
				observedBreakerRem     atomic.Int64
				hitsAtCooldownDefer    atomic.Int32
			)
			breakerFrontier.onNack = func(decisions []anansi.NackDecision) {
				for _, dec := range decisions {
					if dec.Reason == "host_cooling_down" {
						if rem, cooling := breaker.Cooldown("rate.example.com"); cooling && rem > 0 {
							observedBreakerTripped.Store(true)
							observedBreakerRem.Store(int64(rem))
						}
						hitsAtCooldownDefer.Store(breakerHits.Load())
					}
				}
			}

			var parsedCount atomic.Int32
			breakerSpider := &e2eFuncSpider{
				name:  "wave16-breaker-antibot",
				seeds: []*anansi.Request{anansi.NewRequest("https://rate.example.com/1")},
				register: func(r *anansi.Router) {
					r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
						parsedCount.Add(1)
						return nil
					})
				},
			}
			breakerEng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFrontier(breakerFrontier),
				anansi.WithDownloader(breakerDL),
				anansi.WithMiddleware(
					anansi.AntiBotClassifierMiddleware(anansi.WithAntiBotCooldown(50*time.Millisecond)),
					anansi.BreakerMiddleware(breaker),
				),
				anansi.WithDefaultMaxRetries(0),
				anansi.WithMaxThrottleDefers(5),
				anansi.WithPollInterval(10*time.Millisecond),
			)
			defer breakerEng.Close()

			if err := breakerEng.Run(synCtx, breakerSpider); err != nil {
				t.Fatalf("breaker Engine.Run failed: %v", err)
			}
			if parsedCount.Load() != 1 || breakerHits.Load() != 2 {
				t.Fatalf("breaker run: parsed=%d hits=%d, want 1 and 2", parsedCount.Load(), breakerHits.Load())
			}
			if !observedBreakerTripped.Load() || observedBreakerRem.Load() <= 0 {
				t.Fatalf("expected HostBreaker to be actively tripped during host_cooling_down defer, tripped=%v rem=%v",
					observedBreakerTripped.Load(), time.Duration(observedBreakerRem.Load()))
			}
			if hitsAtCooldownDefer.Load() != 1 {
				t.Fatalf("expected cooled-down attempt to short-circuit without calling downloader (hits=%d, want 1)",
					hitsAtCooldownDefer.Load())
			}
			if firstHitNs.Load() == 0 || secondHitNs.Load() == 0 {
				t.Fatalf("expected two downloader hit timestamps, got first=%d second=%d", firstHitNs.Load(), secondHitNs.Load())
			}
			if gap := time.Duration(secondHitNs.Load() - firstHitNs.Load()); gap < breakerBase {
				t.Fatalf("second downloader hit occurred too early (%v < %v breaker cooldown)", gap, breakerBase)
			}
			if rem, cooling := breaker.Cooldown("rate.example.com"); cooling {
				t.Fatalf("expected HostBreaker cooldown cleared after 200 OK, still cooling for %v", rem)
			}

			breakerFrontier.mu.Lock()
			if len(breakerFrontier.popFailures) < 3 {
				pops := slices.Clone(breakerFrontier.popFailures)
				breakerFrontier.mu.Unlock()
				t.Fatalf("expected >= 3 frontier pops (429 + breaker short-circuit + 200), got %v", pops)
			}
			for i, f := range breakerFrontier.popFailures {
				if f != 0 {
					breakerFrontier.mu.Unlock()
					t.Fatalf("Invariant 3 violated: breaker pop[%d] had Lease.Failures=%d, want 0", i, f)
				}
			}
			var sawSoftBlockDefer, sawHostCoolingDown bool
			for i, dec := range breakerFrontier.nacks {
				if dec.Action != anansi.NackDefer {
					breakerFrontier.mu.Unlock()
					t.Fatalf("breaker nack[%d].Action = %v, want NackDefer (%+v)", i, dec.Action, dec)
				}
				if dec.Lease.Failures != 0 {
					breakerFrontier.mu.Unlock()
					t.Fatalf("Invariant 3 violated: breaker nack[%d].Lease.Failures=%d, want 0", i, dec.Lease.Failures)
				}
				if strings.HasPrefix(dec.Reason, "soft block") {
					sawSoftBlockDefer = true
				}
				if dec.Reason == "host_cooling_down" {
					sawHostCoolingDown = true
				}
			}
			if !sawSoftBlockDefer || !sawHostCoolingDown {
				nacksCopy := slices.Clone(breakerFrontier.nacks)
				breakerFrontier.mu.Unlock()
				t.Fatalf("expected both soft block and host_cooling_down NackDefers, got %+v", nacksCopy)
			}
			if _, cooled := breakerFrontier.cooldowns["rate.example.com"]; !cooled {
				cds := breakerFrontier.cooldowns
				breakerFrontier.mu.Unlock()
				t.Fatalf("expected bucket cooldown for rate.example.com, got %v", cds)
			}
			breakerFrontier.mu.Unlock()

			// 2. CheckpointSnapshot.BucketCooldowns survives Engine pause/stop & restore.
			cooldownDur := 5 * time.Second
			slowReq := anansi.NewRequest("https://slow.example.com/1")
			fastReq := anansi.NewRequest("https://fast.example.com/1")

			var slowChallengeSeen sync.Once
			challengeCh := make(chan struct{})

			dl1 := &stubInlineDownloader{
				fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
					if strings.Contains(a.Request.URL, "slow.example.com") {
						slowChallengeSeen.Do(func() { close(challengeCh) })
						return &anansi.Response{
							Request:    a.Request,
							StatusCode: http.StatusOK,
							Headers:    http.Header{"Content-Type": {"text/html"}},
							Body:       []byte("<html><body>Just a moment... Checking your browser</body></html>"),
						}, nil
					}
					return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK, Body: []byte("fast-ok")}, nil
				},
			}

			// Push slow.example.com first; ResponseClassifierMiddleware returns
			// SoftBlock(..., WithSoftBlockDefer(true)) which defers via NackDefer
			// and cools slow.example.com for 5s before Engine 1 pauses and saves checkpoint.
			f1 := anansi.NewMemoryFrontier()
			defer f1.Close()
			if err := f1.PushBatch(synCtx, []*anansi.Request{slowReq}); err != nil {
				t.Fatalf("PushBatch(slow): %v", err)
			}

			eng1 := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFrontier(f1),
				anansi.WithDownloader(dl1),
				anansi.WithMiddleware(anansi.ResponseClassifierMiddleware(
					func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
						if strings.Contains(string(resp.Body), "Checking your browser") {
							return anansi.SoftBlock(
								"html_challenge",
								anansi.WithSoftBlockStatus(resp.StatusCode),
								anansi.WithSoftBlockCooldown(cooldownDur),
								anansi.WithSoftBlockDefer(true),
							)
						}
						return nil
					},
				)),
				anansi.WithCheckpointDir(cpDir),
				anansi.WithDefaultMaxRetries(0),
				anansi.WithMaxThrottleDefers(5),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng1.Close()

			emptySpider := &e2eFuncSpider{
				name: "wave16-cp-cooldown",
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
				},
			}

			run1Done := make(chan error, 1)
			go func() {
				run1Done <- eng1.Run(synCtx, emptySpider)
			}()

			<-challengeCh
			// Pause right after the soft-block challenge response, let deferral +
			// CooldownBucket settle, enqueue sibling bucket, and Stop to persist checkpoint.
			eng1.Pause()
			time.Sleep(30 * time.Millisecond)
			synctest.Wait()

			if err := f1.PushBatch(synCtx, []*anansi.Request{fastReq}); err != nil {
				t.Fatalf("PushBatch(fast): %v", err)
			}
			eng1.Stop()
			if err := <-run1Done; err != nil {
				t.Fatalf("Engine 1 Run failed: %v", err)
			}

			snap, err := anansi.LoadCheckpoint(cpDir)
			if err != nil || snap == nil {
				t.Fatalf("LoadCheckpoint: snap=%v err=%v", snap, err)
			}
			savedDeadline, ok := snap.BucketCooldowns["slow.example.com"]
			if !ok || !savedDeadline.After(time.Now()) {
				t.Fatalf("expected active BucketCooldown for slow.example.com in checkpoint, got %+v", snap.BucketCooldowns)
			}

			// Restore into a fresh Engine + fresh MemoryFrontier.
			f2 := anansi.NewMemoryFrontier()
			defer f2.Close()

			var (
				timesMu       sync.Mutex
				downloadTimes = make(map[string]time.Time)
			)
			dl2 := &stubInlineDownloader{
				fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
					timesMu.Lock()
					downloadTimes[a.Request.URL] = time.Now()
					timesMu.Unlock()
					return &anansi.Response{
						Request:    a.Request,
						StatusCode: http.StatusOK,
						Body:       []byte("restored-ok"),
					}, nil
				},
			}

			eng2 := anansi.NewEngine(
				anansi.WithConcurrency(2),
				anansi.WithFrontier(f2),
				anansi.WithDownloader(dl2),
				anansi.WithCheckpointDir(cpDir),
				anansi.WithPollInterval(10*time.Millisecond),
			)
			defer eng2.Close()

			if err := eng2.Run(synCtx, emptySpider); err != nil {
				t.Fatalf("Engine 2 restore Run failed: %v", err)
			}

			timesMu.Lock()
			fastAt, okFast := downloadTimes[fastReq.URL]
			slowAt, okSlow := downloadTimes[slowReq.URL]
			timesMu.Unlock()

			if !okFast || !okSlow {
				t.Fatalf("missing restored downloads: %v", downloadTimes)
			}
			if !fastAt.Before(savedDeadline) {
				t.Fatalf("sibling fast.example.com waited past slow cooldown: fastAt=%v deadline=%v", fastAt, savedDeadline)
			}
			if slowAt.Before(savedDeadline) {
				t.Fatalf("slow.example.com downloaded before restored cooldown deadline: slowAt=%v deadline=%v", slowAt, savedDeadline)
			}
		})
	})

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// -----------------------------------------------------------------------------
// Scenario 3: anansi.ParseAcceptLanguageTags + ext/rod Stealth & LightweightCDP
// -----------------------------------------------------------------------------

func TestE2EWave16_AcceptLanguageAndRodStealthLightweightContract(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	ctx := context.Background()

	t.Run("ParseAcceptLanguageTagsValidationAndOrdering", func(t *testing.T) {
		cases := []struct {
			name   string
			header string
			want   []string
		}{
			{
				name:   "ordered_and_deduped",
				header: "en-US, fr-FR;q=0.8, EN-us;q=0.5, zh-Hans-CN;q=0.9, ja;q=1.000",
				want:   []string{"en-US", "fr-FR", "zh-Hans-CN", "ja"},
			},
			{
				name:   "rejects_zero_qvalues",
				header: "en-US;q=0, de-DE;q=0.0, es-ES;q=0.000, it-IT;Q=0, fr-FR;q=0.001",
				want:   []string{"fr-FR"},
			},
			{
				name:   "rejects_invalid_qvalues_wildcards_and_subtags",
				header: "*, , 123-US, en--US, verylongsubtag-US, en-!bad, pt-BR;q=1.5, ko-KR;q=0.1234, nl-NL;q=abc, sv-SE;q=, ru-RU\r\n, en-GB;q=0.7",
				want:   []string{"en-GB"},
			},
			{
				name:   "empty_header",
				header: "",
				want:   nil,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got := anansi.ParseAcceptLanguageTags(tc.header)
				if !slices.Equal(got, tc.want) {
					t.Fatalf("ParseAcceptLanguageTags(%q) = %#v, want %#v", tc.header, got, tc.want)
				}
			})
		}
	})

	t.Run("RodStealthAndLightweightCDPCloseWithoutLaunch", func(t *testing.T) {
		dl := arod.NewRenderDownloader(
			arod.WithStealth(true),
			arod.WithLightweightCDP(true),
			arod.WithLocale("en-US"),
			arod.WithAllowedHosts("allowed.example.com"),
			arod.WithRequestTimeout(5*time.Second),
		)

		// Pre-launch host policy check rejects disallowed host cleanly without spawning Chromium.
		_, err := dl.Download(ctx, &anansi.Attempt{
			Request: anansi.NewRequest("https://blocked.example.com/page"),
		})
		if !errors.Is(err, anansi.ErrHostNotAllowed) {
			t.Fatalf("disallowed host err = %v, want anansi.ErrHostNotAllowed", err)
		}

		// Close cleanly without ever launching Chromium.
		if err := dl.Close(); err != nil {
			t.Fatalf("dl.Close() failed: %v", err)
		}
		// Idempotent second Close.
		if err := dl.Close(); err != nil {
			t.Fatalf("second dl.Close() failed: %v", err)
		}

		// Subsequent Download fails closed with unified & module closed sentinels.
		_, err = dl.Download(ctx, &anansi.Attempt{
			Request: anansi.NewRequest("https://allowed.example.com/after-close"),
		})
		if !errors.Is(err, anansi.ErrDownloaderClosed) || !errors.Is(err, arod.ErrClosed) {
			t.Fatalf("closed Download err = %v, want ErrDownloaderClosed & arod.ErrClosed", err)
		}
	})

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// -----------------------------------------------------------------------------
// Scenario 4: Distributed CooldownStore (ext/sql MySQLCooldownStore + HostBreaker)
// & Frontier constructor/close contracts
// -----------------------------------------------------------------------------

type wave16MockMySQLCooldownConnector struct {
	mu   sync.Mutex
	rows map[string]time.Time // key: spider + "\x00" + host
}

func newWave16MockMySQLCooldownConnector() *wave16MockMySQLCooldownConnector {
	return &wave16MockMySQLCooldownConnector{
		rows: make(map[string]time.Time),
	}
}

func (c *wave16MockMySQLCooldownConnector) Connect(context.Context) (driver.Conn, error) {
	return &wave16MockMySQLCooldownConn{srv: c}, nil
}

func (c *wave16MockMySQLCooldownConnector) Driver() driver.Driver {
	return wave16MockMySQLCooldownDriver{srv: c}
}

type wave16MockMySQLCooldownDriver struct {
	srv *wave16MockMySQLCooldownConnector
}

func (d wave16MockMySQLCooldownDriver) Open(string) (driver.Conn, error) {
	return &wave16MockMySQLCooldownConn{srv: d.srv}, nil
}

type wave16MockMySQLCooldownConn struct {
	srv *wave16MockMySQLCooldownConnector
}

func (c *wave16MockMySQLCooldownConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not implemented")
}
func (c *wave16MockMySQLCooldownConn) Begin() (driver.Tx, error) {
	return nil, errors.New("not implemented")
}
func (c *wave16MockMySQLCooldownConn) Close() error { return nil }

func (c *wave16MockMySQLCooldownConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.srv.mu.Lock()
	defer c.srv.mu.Unlock()

	q := strings.TrimSpace(query)
	switch {
	case strings.HasPrefix(q, "INSERT INTO "):
		spider := args[0].Value.(string)
		host := args[1].Value.(string)
		until := args[2].Value.(time.Time).UTC()
		k := spider + "\x00" + host
		if cur, ok := c.srv.rows[k]; !ok || until.After(cur) {
			c.srv.rows[k] = until
		}
		return driver.RowsAffected(1), nil
	case strings.HasPrefix(q, "DELETE FROM "):
		spider := args[0].Value.(string)
		host := args[1].Value.(string)
		delete(c.srv.rows, spider+"\x00"+host)
		return driver.RowsAffected(1), nil
	default:
		return nil, fmt.Errorf("unexpected ExecContext query: %q", q)
	}
}

func (c *wave16MockMySQLCooldownConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.srv.mu.Lock()
	defer c.srv.mu.Unlock()

	q := strings.TrimSpace(query)
	if !strings.HasPrefix(q, "SELECT ") {
		return nil, fmt.Errorf("unexpected QueryContext query: %q", q)
	}
	spider := args[0].Value.(string)
	host := args[1].Value.(string)
	until, ok := c.srv.rows[spider+"\x00"+host]
	if !ok {
		return &wave16SingleTimeRows{done: true}, nil
	}
	return &wave16SingleTimeRows{val: until}, nil
}

type wave16SingleTimeRows struct {
	val  time.Time
	done bool
}

func (r *wave16SingleTimeRows) Columns() []string { return []string{"cooldown_until"} }
func (r *wave16SingleTimeRows) Close() error      { return nil }
func (r *wave16SingleTimeRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.val
	return nil
}

func TestE2EWave16_DistributedCooldownAndSQLFrontierContracts(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	ctx := context.Background()

	var (
		clockMu sync.Mutex
		now     = time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	)
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	db := stdsql.OpenDB(newWave16MockMySQLCooldownConnector())
	defer db.Close()

	store, err := asql.NewMySQLCooldownStore(db, "wave16-shared-breaker", asql.WithCooldownClock(clock))
	if err != nil {
		t.Fatalf("NewMySQLCooldownStore: %v", err)
	}

	b1 := anansi.NewHostBreaker(
		anansi.WithBreakerClock(clock),
		anansi.WithBreakerBase(30*time.Second),
		anansi.WithBreakerCooldownStore(store),
	)
	b2 := anansi.NewHostBreaker(
		anansi.WithBreakerClock(clock),
		anansi.WithBreakerBase(30*time.Second),
		anansi.WithBreakerCooldownStore(store),
	)

	// 1. Breaker 1 trips -> Breaker 2 immediately observes shared cooldown via SQL store.
	b1.TripContext(ctx, "SHARED.EXAMPLE.COM.")
	if rem, cooling := b2.CooldownContext(ctx, "shared.example.com"); !cooling || rem != 30*time.Second {
		t.Fatalf("b2 CooldownContext = (%v, %v), want (30s, true)", rem, cooling)
	}

	// 2. Monotonicity: a shorter SetCooldown MUST NOT shorten the stored 30s deadline.
	if err := store.SetCooldown(ctx, "shared.example.com", now.Add(5*time.Second)); err != nil {
		t.Fatalf("SetCooldown(shorter): %v", err)
	}
	if got, ok, err := store.GetCooldown(ctx, "shared.example.com"); err != nil || !ok || !got.Equal(now.Add(30*time.Second)) {
		t.Fatalf("monotonic GetCooldown = (%v, %v, %v), want %v", got, ok, err, now.Add(30*time.Second))
	}

	// 3. RecordSuccessContext on Breaker 2 clears the shared cooldown for Breaker 1.
	b2.RecordSuccessContext(ctx, "shared.example.com")
	if _, cooling := b1.CooldownContext(ctx, "shared.example.com"); cooling {
		t.Fatal("expected b1 to observe cleared cooldown after b2.RecordSuccessContext")
	}

	// 4. Close is non-owning and fails closed.
	if err := store.Close(); err != nil {
		t.Fatalf("store.Close: %v", err)
	}
	if _, _, err := store.GetCooldown(ctx, "shared.example.com"); !errors.Is(err, asql.ErrCooldownStoreClosed) {
		t.Fatalf("closed MySQLCooldownStore err = %v, want ErrCooldownStoreClosed", err)
	}
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("store.Close unexpectedly closed caller *sql.DB: %v", err)
	}

	// 5. Constructor validation contracts across Redis/SQL Wave 16 types.
	if _, err := aredis.NewCooldownStore(nil, "s"); !errors.Is(err, aredis.ErrNilClient) {
		t.Fatalf("aredis.NewCooldownStore(nil) err = %v, want ErrNilClient", err)
	}
	if _, err := asql.NewPostgresCooldownStore(nil, "s"); err == nil {
		t.Fatal("expected error for nil PostgresCooldownStore executor")
	}
	if _, err := asql.NewPostgresFrontier(nil, "s"); err == nil {
		t.Fatal("expected error for nil PostgresFrontier executor")
	}
	if _, err := asql.NewMySQLFrontier(nil, "s"); err == nil {
		t.Fatal("expected error for nil MySQLFrontier executor")
	}

	// Verify MySQLFrontier constructed with *sql.DB closes cleanly and fails closed.
	mf, err := asql.NewMySQLFrontier(db, "wave16-frontier")
	if err != nil {
		t.Fatalf("NewMySQLFrontier: %v", err)
	}
	if err := mf.Close(); err != nil {
		t.Fatalf("MySQLFrontier.Close: %v", err)
	}
	if _, err := mf.PopBatch(ctx, anansi.PopParams{Limit: 1}); !errors.Is(err, anansi.ErrFrontierClosed) {
		t.Fatalf("closed MySQLFrontier.PopBatch err = %v, want ErrFrontierClosed", err)
	}

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}
