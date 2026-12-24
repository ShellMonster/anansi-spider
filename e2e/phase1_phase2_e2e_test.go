package e2e_test

import (
	"bytes"
	"compress/gzip"
	"context"
	json "encoding/json/v2"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/ext/selector"
	atls "github.com/ShellMonster/anansi-spider/ext/tls"
	"github.com/ShellMonster/anansi-spider/testkit"
)

// phase2ProxySpy wraps MemoryProxyPool to record ProxyOutcomes reported by
// Engine's post-Validator EgressPlanner.ObserveOutcome.
type phase2ProxySpy struct {
	*anansi.MemoryProxyPool
	mu       sync.Mutex
	outcomes []anansi.ProxyOutcome
}

func (s *phase2ProxySpy) Report(ctx context.Context, outcome anansi.ProxyOutcome) {
	s.mu.Lock()
	s.outcomes = append(s.outcomes, outcome)
	s.mu.Unlock()
	s.MemoryProxyPool.Report(ctx, outcome)
}

func (s *phase2ProxySpy) snapshotOutcomes() []anansi.ProxyOutcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.outcomes)
}

// phase2EvictSpy records session IDs passed to SessionEvictor.EvictSession.
type phase2EvictSpy struct {
	mu      sync.Mutex
	evicted []string
}

func (s *phase2EvictSpy) EvictSession(sessionID string) {
	s.mu.Lock()
	s.evicted = append(s.evicted, sessionID)
	s.mu.Unlock()
}

func (s *phase2EvictSpy) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.evicted)
}

// phase2Spider is a reusable test spider supporting Seed, Register, and optional
// Validator / ExceptionHandler hooks.
type phase2Spider struct {
	name     string
	seedFn   func(ctx context.Context) iter.Seq2[*anansi.Request, error]
	register func(r *anansi.Router)
	validate func(ctx context.Context, resp *anansi.Response) error
	onExc    func(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) (*anansi.Request, error)
	onFailed func(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) error
}

func (s *phase2Spider) Name() string { return s.name }
func (s *phase2Spider) Seed(ctx context.Context) iter.Seq2[*anansi.Request, error] {
	return s.seedFn(ctx)
}
func (s *phase2Spider) Register(r *anansi.Router) { s.register(r) }
func (s *phase2Spider) Validate(ctx context.Context, resp *anansi.Response) error {
	if s.validate == nil {
		return nil
	}
	return s.validate(ctx, resp)
}
func (s *phase2Spider) OnException(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) (*anansi.Request, error) {
	if s.onExc == nil {
		return nil, nil
	}
	return s.onExc(ctx, req, resp, err)
}
func (s *phase2Spider) OnFailed(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) error {
	if s.onFailed == nil {
		return nil
	}
	return s.onFailed(ctx, req, resp, err)
}

var (
	_ anansi.Spider           = (*phase2Spider)(nil)
	_ anansi.Validator        = (*phase2Spider)(nil)
	_ anansi.ExceptionHandler = (*phase2Spider)(nil)
	_ anansi.FailedHandler    = (*phase2Spider)(nil)
)

// TestE2EPhase1Phase2_SoftBlockTLSEvictSessionAndProxyPenalty verifies Wave 11
// full-stack soft-block recovery across Engine + ext/tls.Downloader +
// SessionPool + MemoryProxyPool + MemoryRateLimiter + Validator:
//   - Attempt 1 (/warmup) establishes sticky session S1 on proxy P1 and stores
//     cookie waf_tok=jar-s1 inside ext/tls's session-scoped cookie jar.
//   - Attempt 2 (/target) reuses sticky S1 + P1 and sends Cookie: waf_tok=jar-s1;
//     server responds with an HTTP 200 WAF interstitial trap.
//   - Validator returns SoftBlock("waf_200", WithSoftBlockCooldown(...)).
//   - Post-Validator ObserveOutcome penalizes burned proxy P1 and halves AIMD
//     rate in MemoryRateLimiter; SessionPool retires S1 and invokes
//     ext/tls.Downloader.EvictSession(S1), purging S1's cookie jar and TLS client.
//   - Attempt 3 (retry of /target) runs on fresh session S2 != S1 with empty
//     cookie jar and routes over healthy proxy P2 != P1, succeeding cleanly.
func TestE2EPhase1Phase2_SoftBlockTLSEvictSessionAndProxyPenalty(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var (
		srvMu       sync.Mutex
		seenCookies []string
		targetHits  atomic.Int32
	)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookieVal := "none"
		if c, err := r.Cookie("waf_tok"); err == nil {
			cookieVal = c.Value
		}
		srvMu.Lock()
		seenCookies = append(seenCookies, r.URL.Path+":"+cookieVal)
		srvMu.Unlock()

		switch r.URL.Path {
		case "/warmup":
			http.SetCookie(w, &http.Cookie{Name: "waf_tok", Value: "jar-s1", Path: "/"})
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "WARMUP-OK")
		case "/target":
			if targetHits.Add(1) == 1 {
				// HTTP 200 WAF trap response.
				w.Header().Set("Content-Type", "text/html")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "<html><body>WAF_INTERSTITIAL_200_TRAP</body></html>")
				return
			}
			http.SetCookie(w, &http.Cookie{Name: "waf_tok", Value: "jar-s2", Path: "/"})
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "TARGET-CLEAN-PAYLOAD")
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	srvURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse server URL: %v", err)
	}
	targetHost := srvURL.Hostname()

	proxyA := startEphemeralForwardProxy(t, "", "")
	proxyB := startEphemeralForwardProxy(t, "", "")

	memProxy := anansi.NewMemoryProxyPool(
		[]anansi.ProxyEndpoint{
			{ID: "proxy-a", URL: proxyA.URL()},
			{ID: "proxy-b", URL: proxyB.URL()},
		},
		anansi.WithProxyDefaultCooldown(10*time.Second),
	)
	t.Cleanup(func() { _ = memProxy.Close() })
	proxySpy := &phase2ProxySpy{MemoryProxyPool: memProxy}

	policy := anansi.NewPolicyRegistry().
		DomainRule(targetHost, anansi.RateRule{
			Rate:           10,
			Burst:          5,
			MaxConcurrency: 1,
			Adaptive: anansi.AdaptiveConfig{
				Enabled:      true,
				MinRate:      1,
				MaxRate:      20,
				Beta:         0.5,
				AdditiveStep: 1,
			},
		})

	memRL := anansi.NewMemoryRateLimiter(anansi.WithLimiterMaxInlineWait(2 * time.Second))
	t.Cleanup(func() { _ = memRL.Close() })

	tlsDL := atls.NewDownloader(
		atls.WithInsecureSkipVerify(true),
		atls.WithCookies(true),
		atls.WithRequestTimeout(10*time.Second),
	)
	t.Cleanup(func() { _ = tlsDL.Close() })

	evictSpy := &phase2EvictSpy{}
	sp := anansi.NewSessionPool(anansi.WithSessionEvictors(tlsDL, evictSpy))
	t.Cleanup(func() { _ = sp.Close() })

	type attemptRecord struct {
		path      string
		sessionID string
		proxyID   string
	}
	var (
		recMu    sync.Mutex
		attempts []attemptRecord
	)
	traceMW := func(next anansi.DownloadFunc) anansi.DownloadFunc {
		return func(dlCtx context.Context, att *anansi.Attempt) (*anansi.Response, error) {
			u, _ := url.Parse(att.Request.URL)
			pID := ""
			if att.Proxy != nil {
				pID = att.Proxy.ID
			}
			recMu.Lock()
			attempts = append(attempts, attemptRecord{
				path:      u.Path,
				sessionID: anansi.RequestSessionID(att.Request),
				proxyID:   pID,
			})
			recMu.Unlock()
			return next(dlCtx, att)
		}
	}

	var (
		mu          sync.Mutex
		finalTarget string
	)
	spider := &phase2Spider{
		name: "e2e-softblock-tls-session",
		seedFn: func(_ context.Context) iter.Seq2[*anansi.Request, error] {
			return anansi.SeedRequests(anansi.NewRequest(srv.URL+"/warmup", anansi.WithHandler("warmup")))
		},
		validate: func(_ context.Context, resp *anansi.Response) error {
			if strings.Contains(string(resp.Body), "WAF_INTERSTITIAL_200_TRAP") {
				return anansi.SoftBlock(
					"waf_200",
					anansi.WithSoftBlockStatus(http.StatusOK),
					anansi.WithSoftBlockCooldown(150*time.Millisecond),
				)
			}
			return nil
		},
		register: func(r *anansi.Router) {
			r.Handle("warmup", func(_ context.Context, sc *anansi.Scope, _ *anansi.Response) error {
				return sc.EmitRequest(anansi.NewRequest(srv.URL+"/target", anansi.WithHandler("target")))
			})
			r.Handle("target", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
				mu.Lock()
				finalTarget = string(resp.Body)
				mu.Unlock()
				return nil
			})
		},
	}

	eng := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithDownloader(tlsDL),
		anansi.WithPolicyProvider(policy),
		anansi.WithRateLimiter(memRL),
		anansi.WithProxyPool(proxySpy),
		anansi.WithSessionPool(sp),
		anansi.WithMiddleware(traceMW),
		anansi.WithDefaultMaxRetries(2),
		anansi.WithRetryBackoff(20*time.Millisecond),
		anansi.WithPollInterval(5*time.Millisecond),
	)
	t.Cleanup(func() { _ = eng.Close() })

	if err := eng.Run(ctx, spider); err != nil {
		t.Fatalf("Engine.Run failed: %v", err)
	}

	if finalTarget != "TARGET-CLEAN-PAYLOAD" {
		t.Fatalf("finalTarget = %q, want TARGET-CLEAN-PAYLOAD", finalTarget)
	}

	recMu.Lock()
	gotAttempts := slices.Clone(attempts)
	recMu.Unlock()
	if len(gotAttempts) != 3 {
		t.Fatalf("expected 3 download attempts (warmup, trap, retry), got %d: %+v", len(gotAttempts), gotAttempts)
	}
	s1 := gotAttempts[0].sessionID
	p1 := gotAttempts[0].proxyID
	s2 := gotAttempts[2].sessionID
	p2 := gotAttempts[2].proxyID

	if s1 == "" || s2 == "" || p1 == "" || p2 == "" {
		t.Fatalf("expected non-empty session and proxy IDs, got attempts=%+v", gotAttempts)
	}
	if gotAttempts[1].sessionID != s1 || gotAttempts[1].proxyID != p1 {
		t.Fatalf("attempt 2 must reuse sticky session %q & proxy %q, got %+v", s1, p1, gotAttempts[1])
	}
	if s2 == s1 {
		t.Fatalf("retry must rotate to a fresh session, but reused burned session %q", s1)
	}
	if p2 == p1 {
		t.Fatalf("retry must route away from penalized proxy %q, but reused %q", p1, p2)
	}

	// Verify cookies observed by origin server prove sticky jar -> EvictSession wipe -> fresh jar.
	srvMu.Lock()
	gotCookies := slices.Clone(seenCookies)
	srvMu.Unlock()
	wantCookies := []string{"/warmup:none", "/target:jar-s1", "/target:none"}
	if !slices.Equal(gotCookies, wantCookies) {
		t.Fatalf("server observed cookies = %v, want %v", gotCookies, wantCookies)
	}

	// Verify SessionPool retired S1 and notified SessionEvictors (including ext/tls.Downloader).
	if _, active := sp.Get(s1); active {
		t.Fatalf("burned session %q must be retired in SessionPool", s1)
	}
	evicted := evictSpy.snapshot()
	if !slices.Contains(evicted, s1) {
		t.Fatalf("expected EvictSession(%q) to be called, got evicted=%v", s1, evicted)
	}
	if gotPool := tlsDL.PoolStats().TLSClientPoolSize; gotPool != 1 {
		t.Fatalf("ext/tls pooled clients after eviction = %d, want 1 (fresh session only)", gotPool)
	}

	// Verify ProxyPool received penalized outcome on attempt 2 (HTTP 200 SoftBlock).
	outcomes := proxySpy.snapshotOutcomes()
	if len(outcomes) != 3 {
		t.Fatalf("expected 3 ProxyOutcomes, got %d: %+v", len(outcomes), outcomes)
	}
	if !outcomes[0].Success || outcomes[0].ProxyID != p1 {
		t.Fatalf("outcome[0] = %+v, want Success=true on %q", outcomes[0], p1)
	}
	if outcomes[1].Success || outcomes[1].ProxyID != p1 || outcomes[1].Cooldown != 150*time.Millisecond {
		t.Fatalf("outcome[1] = %+v, want Success=false, ProxyID=%q, Cooldown=150ms", outcomes[1], p1)
	}
	if !outcomes[2].Success || outcomes[2].ProxyID != p2 {
		t.Fatalf("outcome[2] = %+v, want Success=true on %q", outcomes[2], p2)
	}

	// Verify both real forward proxies handled traffic.
	if proxyA.TotalRequests() == 0 || proxyB.TotalRequests() == 0 {
		t.Fatalf("expected traffic across both forward proxies: proxyA=%d proxyB=%d", proxyA.TotalRequests(), proxyB.TotalRequests())
	}

	// Verify AIMD rate in MemoryRateLimiter:
	// start=10 -> attempt 1 ok (+1=11) -> attempt 2 HTTP 200 SoftBlock (*0.5=5.5) -> attempt 3 ok (+1=6.5).
	rate, ok := memRL.EffectiveRate(anansi.ScopeDomain, targetHost)
	if !ok || rate != 6.5 {
		t.Fatalf("MemoryRateLimiter EffectiveRate = (%v, %v), want (6.5, true) [10->11->*0.5=5.5->+1=6.5]", rate, ok)
	}
}

type phase2ArticleItem struct {
	ID         string `anansi:"id,unique" json:"id"`
	Title      string `anansi:"title" json:"title"`
	OGTitle    string `anansi:"og_title" json:"og_title"`
	Canonical  string `anansi:"canonical" json:"canonical"`
	SchemaType string `anansi:"schema_type" json:"schema_type"`
	Markdown   string `anansi:"markdown" json:"markdown"`
	BlobSHA256 string `anansi:"blob_sha256" json:"blob_sha256"`
	Version    string `anansi:"version" json:"version"`
}

func (phase2ArticleItem) TableName() string { return "articles" }

// TestE2EPhase1Phase2_SelectorDeltaRotatedGzipBlobStoreAndVCR exercises the
// full content-extraction & persistence stack:
//   - ext/selector JSONLD(), MetaMap(), Markdown()
//   - ConditionalFetchMiddleware (ETag -> 304 Not Modified)
//   - DeltaPipeline wrapping rotated gzipped JSONLPipeline
//   - Streaming FSBlobStore from resp.BodyStream with content-addressed dedup
//   - testkit VCR Cassette record -> credential scrubbing verification on disk
//     -> offline VCRReplayOnly replay after closing the live HTTP server.
func TestE2EPhase1Phase2_SelectorDeltaRotatedGzipBlobStoreAndVCR(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Minimal valid PNG payload for streaming FSBlobStore verification.
	pngPayload := append(
		[]byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'},
		bytes.Repeat([]byte("ANANSI-PNG-DATA-"), 256)...,
	)

	var (
		passNum       atomic.Int32
		notModHits    atomic.Int32
		secretHits    atomic.Int32
		serverHitURLs sync.Map
	)
	passNum.Store(1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serverHitURLs.Store(r.URL.Path, true)
		switch r.URL.Path {
		case "/article/1", "/article/2", "/article/3", "/article/4":
			id := strings.TrimPrefix(r.URL.Path, "/article/")
			ver := "v1"
			if id == "2" && passNum.Load() >= 2 {
				ver = "v2"
			}
			// /article/1 carries a stable ETag to trigger 304 on Pass 2.
			if id == "1" {
				const etag = `"art-1-v1"`
				w.Header().Set("ETag", etag)
				if r.Header.Get("If-None-Match") == etag {
					notModHits.Add(1)
					w.WriteHeader(http.StatusNotModified)
					return
				}
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			fmt.Fprintf(w, `<!doctype html>
<html>
<head>
  <title>Article %s (%s)</title>
  <link rel="canonical" href="/article/%s" />
  <meta name="description" content="Description for article %s %s" />
  <meta property="og:title" content="OG Article %s %s" />
  <script type="application/ld+json">{"@context":"https://schema.org","@type":"NewsArticle","headline":"Article %s %s"}</script>
</head>
<body>
  <nav><a href="/nav-ignored">Navigation Chrome</a></nav>
  <main>
    <h1>Heading %s %s</h1>
    <p>Body summary for article %s with <a href="/ref/%s">reference link</a>.</p>
    <img src="/assets/banner.png" alt="Banner" />
  </main>
</body>
</html>`, id, ver, id, id, ver, id, ver, id, ver, id, ver, id, id)

		case "/assets/banner.png":
			w.Header().Set("Content-Type", "image/png")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(pngPayload)

		case "/private/secret":
			secretHits.Add(1)
			http.SetCookie(w, &http.Cookie{Name: "srv_secret", Value: "top-secret-setcookie-val", Path: "/"})
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"status":"authorized","scope":"vcr"}`)

		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	freshness := anansi.NewMemoryFreshnessStore()
	t.Cleanup(func() { _ = freshness.Close() })

	exportDir := t.TempDir()
	jsonlPipe := anansi.NewJSONLPipeline(
		exportDir,
		anansi.WithJSONLMaxFileBytes(300),
		anansi.WithJSONLGzip(true),
	)
	t.Cleanup(func() { _ = jsonlPipe.Close() })

	deltaPipe := anansi.NewDeltaPipeline(jsonlPipe, freshness, anansi.WithDeltaTTL(time.Hour))
	t.Cleanup(func() { _ = deltaPipe.Close() })

	blobDir := t.TempDir()
	blobStore, err := anansi.NewFSBlobStore(blobDir, anansi.WithBlobMaxBytes(1<<20))
	if err != nil {
		t.Fatalf("NewFSBlobStore: %v", err)
	}
	t.Cleanup(func() { _ = blobStore.Close() })

	cassettePath := filepath.Join(t.TempDir(), "phase2.vcr.jsonl")
	vcrRec, err := testkit.OpenCassette(
		cassettePath,
		testkit.VCRRecord,
		testkit.WithVCRExtraScrubHeaders("X-Custom-Secret"),
	)
	if err != nil {
		t.Fatalf("OpenCassette(VCRRecord): %v", err)
	}
	t.Cleanup(func() { _ = vcrRec.Close() })

	httpDL := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(false))
	t.Cleanup(func() { _ = httpDL.Close() })

	var (
		blobMu    sync.Mutex
		blobMetas []anansi.BlobMeta
	)

	secretURL := strings.Replace(srv.URL, "http://", "http://alice:super-secret-urlpass@", 1) + "/private/secret"

	makeSpider := func(name string, includeSecret bool, emitItems bool) *phase2Spider {
		var secretOK atomic.Bool
		return &phase2Spider{
			name: name,
			seedFn: func(_ context.Context) iter.Seq2[*anansi.Request, error] {
				reqs := []*anansi.Request{
					anansi.NewRequest(srv.URL+"/assets/banner.png", anansi.WithHandler("asset"), anansi.WithBodyMode(anansi.BodyStream)),
					anansi.NewRequest(srv.URL+"/article/1", anansi.WithHandler("article")),
					anansi.NewRequest(srv.URL+"/article/2", anansi.WithHandler("article")),
					anansi.NewRequest(srv.URL+"/article/3", anansi.WithHandler("article")),
					anansi.NewRequest(srv.URL+"/article/4", anansi.WithHandler("article")),
				}
				if includeSecret {
					secReq := anansi.NewRequest(
						secretURL,
						anansi.WithHandler("secret"),
						anansi.WithHeader("Authorization", "Bearer super-secret-bearer-token"),
						anansi.WithHeader("Cookie", "sid=super-secret-req-cookie"),
						anansi.WithHeader("X-Custom-Secret", "super-secret-custom-hdr"),
					)
					reqs = append(reqs, secReq)
				}
				return anansi.SeedRequests(reqs...)
			},
			register: func(r *anansi.Router) {
				r.Handle("asset", func(hCtx context.Context, _ *anansi.Scope, resp *anansi.Response) error {
					if resp.BodyStream == nil {
						return fmt.Errorf("expected non-nil BodyStream for asset %s", resp.URL)
					}
					meta, putErr := blobStore.PutStream(hCtx, resp.URL, resp.BodyStream)
					if putErr != nil {
						return putErr
					}
					blobMu.Lock()
					blobMetas = append(blobMetas, meta)
					blobMu.Unlock()
					return nil
				})
				r.Handle("secret", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
					if !strings.Contains(string(resp.Body), `"authorized"`) {
						return fmt.Errorf("unexpected secret body: %q", string(resp.Body))
					}
					secretOK.Store(true)
					return nil
				})
				r.Handle("article", func(_ context.Context, sc *anansi.Scope, resp *anansi.Response) error {
					doc := selector.New(resp)
					meta := doc.MetaMap()
					jsonLDs := doc.JSONLD()
					md := doc.Markdown(selector.WithMarkdownMainContentOnly(true))

					if len(jsonLDs) != 1 {
						return fmt.Errorf("expected 1 JSON-LD block on %s, got %d", resp.URL, len(jsonLDs))
					}
					var ld struct {
						Type     string `json:"@type"`
						Headline string `json:"headline"`
					}
					if err := json.Unmarshal(jsonLDs[0], &ld, anansi.JSONUnmarshalOptions()); err != nil {
						return fmt.Errorf("unmarshal JSON-LD: %w", err)
					}
					if ld.Type != "NewsArticle" {
						return fmt.Errorf("JSON-LD @type = %q, want NewsArticle", ld.Type)
					}
					if strings.Contains(md, "Navigation Chrome") {
						return fmt.Errorf("Markdown should strip <nav> chrome when MainContentOnly=true, got %q", md)
					}
					if !strings.Contains(md, "# Heading") || !strings.Contains(md, srv.URL+"/ref/") {
						return fmt.Errorf("unexpected Markdown output: %q", md)
					}

					u, _ := url.Parse(resp.URL)
					id := strings.TrimPrefix(u.Path, "/article/")
					ver := "v1"
					if strings.Contains(meta["title"], "(v2)") {
						ver = "v2"
					}
					blobMu.Lock()
					sha := ""
					if len(blobMetas) > 0 {
						sha = blobMetas[0].SHA256
					}
					blobMu.Unlock()

					if !emitItems {
						return nil
					}
					return sc.EmitItem(phase2ArticleItem{
						ID:         id,
						Title:      meta["title"],
						OGTitle:    meta["og:title"],
						Canonical:  meta["canonical"],
						SchemaType: ld.Type,
						Markdown:   md,
						BlobSHA256: sha,
						Version:    ver,
					})
				})
			},
		}
	}

	condMW := anansi.ConditionalFetchMiddleware(
		freshness,
		anansi.WithConditionalTTL(time.Hour),
		anansi.WithConditionalDropNotModified(true),
	)

	// Pass 1: Live crawl + VCR recording + FSBlobStore stream + DeltaPipeline -> rotated gzipped JSONL.
	eng1 := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithDownloader(vcrRec.Downloader(httpDL)),
		anansi.WithMiddleware(condMW),
		anansi.WithPipeline(deltaPipe),
		anansi.WithPollInterval(5*time.Millisecond),
	)
	t.Cleanup(func() { _ = eng1.Close() })

	if err := eng1.Run(ctx, makeSpider("e2e-pass1-record", true, true)); err != nil {
		t.Fatalf("Pass 1 Engine.Run failed: %v", err)
	}
	if err := vcrRec.Close(); err != nil {
		t.Fatalf("vcrRec.Close: %v", err)
	}
	if secretHits.Load() != 1 {
		t.Fatalf("expected 1 hit to /private/secret in Pass 1, got %d", secretHits.Load())
	}

	// Verify VCR cassette file on disk scrubbed all sensitive credentials & URL userinfo.
	cassetteBytes, err := os.ReadFile(cassettePath)
	if err != nil {
		t.Fatalf("read cassette file: %v", err)
	}
	cassetteText := string(cassetteBytes)
	for _, secret := range []string{
		"super-secret-urlpass",
		"super-secret-bearer-token",
		"super-secret-req-cookie",
		"super-secret-custom-hdr",
		"top-secret-setcookie-val",
	} {
		if strings.Contains(cassetteText, secret) {
			t.Fatalf("VCR cassette on disk leaked sensitive credential %q", secret)
		}
	}
	if !strings.Contains(cassetteText, "REDACTED:REDACTED@") {
		t.Fatalf("expected VCR cassette on disk to contain redacted URL userinfo")
	}

	// Pass 2: Re-crawl against live server with shared MemoryFreshnessStore:
	//   - /article/1 gets 304 Not Modified via ConditionalFetchMiddleware and is dropped cleanly.
	//   - /article/3 and /article/4 return 200 with unchanged content -> DeltaPipeline suppresses them.
	//   - /article/2 returns v2 -> DeltaPipeline writes the updated row!
	//   - /assets/banner.png re-streams into FSBlobStore -> content-addressed Deduped=true!
	passNum.Store(2)
	eng2 := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithDownloader(httpDL),
		anansi.WithMiddleware(condMW),
		anansi.WithPipeline(deltaPipe),
		anansi.WithPollInterval(5*time.Millisecond),
	)
	t.Cleanup(func() { _ = eng2.Close() })

	if err := eng2.Run(ctx, makeSpider("e2e-pass2-delta", false, true)); err != nil {
		t.Fatalf("Pass 2 Engine.Run failed: %v", err)
	}
	if notModHits.Load() != 1 {
		t.Fatalf("expected 1 HTTP 304 Not Modified hit on /article/1 in Pass 2, got %d", notModHits.Load())
	}

	// Verify FSBlobStore streaming & deduplication.
	blobMu.Lock()
	gotBlobs := slices.Clone(blobMetas)
	blobMu.Unlock()
	if len(gotBlobs) != 2 {
		t.Fatalf("expected 2 FSBlobStore puts across Pass 1 + Pass 2, got %d", len(gotBlobs))
	}
	if gotBlobs[0].Deduped || !gotBlobs[1].Deduped {
		t.Fatalf("expected first PutStream Deduped=false and second Deduped=true, got [%v, %v]", gotBlobs[0].Deduped, gotBlobs[1].Deduped)
	}
	if gotBlobs[0].SHA256 == "" || gotBlobs[0].SHA256 != gotBlobs[1].SHA256 || gotBlobs[0].Size != int64(len(pngPayload)) {
		t.Fatalf("unexpected BlobMeta: first=%+v second=%+v", gotBlobs[0], gotBlobs[1])
	}
	storedBytes, err := os.ReadFile(gotBlobs[0].Path)
	if err != nil || !bytes.Equal(storedBytes, pngPayload) {
		t.Fatalf("blob file %q mismatch or read err=%v", gotBlobs[0].Path, err)
	}

	// Finalize rotated gzipped JSONL files and verify every part decompresses cleanly.
	if err := jsonlPipe.Close(); err != nil {
		t.Fatalf("jsonlPipe.Close: %v", err)
	}
	gzFiles, err := filepath.Glob(filepath.Join(exportDir, "articles*.jsonl.gz"))
	if err != nil {
		t.Fatalf("glob rotated jsonl.gz: %v", err)
	}
	slices.Sort(gzFiles)
	if len(gzFiles) < 2 {
		t.Fatalf("expected >= 2 rotated gzipped JSONL files with WithJSONLMaxFileBytes(300), got %v", gzFiles)
	}

	var rows []phase2ArticleItem
	for _, fpath := range gzFiles {
		f, err := os.Open(fpath)
		if err != nil {
			t.Fatalf("open %s: %v", fpath, err)
		}
		gz, err := gzip.NewReader(f)
		if err != nil {
			_ = f.Close()
			t.Fatalf("gzip.NewReader(%s): %v", fpath, err)
		}
		raw, err := io.ReadAll(io.LimitReader(gz, 4<<20))
		closeErr := gz.Close()
		_ = f.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("decompress %s: read=%v close=%v", fpath, err, closeErr)
		}
		for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var item phase2ArticleItem
			if err := json.Unmarshal([]byte(line), &item, anansi.JSONUnmarshalOptions()); err != nil {
				t.Fatalf("unmarshal rotated JSONL line %q: %v", line, err)
			}
			rows = append(rows, item)
		}
	}
	// Pass 1 wrote 4 rows (articles 1..4); Pass 2 suppressed unchanged 1/3/4 and wrote updated article 2 (v2) => 5 total.
	if len(rows) != 5 {
		t.Fatalf("expected 5 total delta rows across rotated .jsonl.gz files (4 initial + 1 v2 update), got %d: %+v", len(rows), rows)
	}
	v2Count := 0
	for _, row := range rows {
		if row.SchemaType != "NewsArticle" || row.BlobSHA256 != gotBlobs[0].SHA256 || !strings.HasPrefix(row.Canonical, srv.URL+"/article/") {
			t.Fatalf("incomplete extracted row: %+v", row)
		}
		if row.ID == "2" && row.Version == "v2" {
			v2Count++
		}
	}
	if v2Count != 1 {
		t.Fatalf("expected exactly 1 updated article 2 (v2) row, got %d", v2Count)
	}

	// Pass 3: Offline VCRReplayOnly replay AFTER closing the live HTTP server!
	srv.Close()
	vcrReplay, err := testkit.OpenCassette(cassettePath, testkit.VCRReplayOnly)
	if err != nil {
		t.Fatalf("OpenCassette(VCRReplayOnly): %v", err)
	}
	t.Cleanup(func() { _ = vcrReplay.Close() })

	var replayHandled atomic.Int32
	replaySpider := &phase2Spider{
		name: "e2e-pass3-vcr-offline-replay",
		seedFn: func(_ context.Context) iter.Seq2[*anansi.Request, error] {
			return anansi.SeedRequests(
				anansi.NewRequest(srv.URL+"/assets/banner.png", anansi.WithHandler("asset"), anansi.WithBodyMode(anansi.BodyStream)),
				anansi.NewRequest(srv.URL+"/article/1", anansi.WithHandler("article")),
				anansi.NewRequest(srv.URL+"/article/2", anansi.WithHandler("article")),
				anansi.NewRequest(secretURL, anansi.WithHandler("secret")),
			)
		},
		register: func(r *anansi.Router) {
			r.Handle("asset", func(hCtx context.Context, _ *anansi.Scope, resp *anansi.Response) error {
				if resp.BodyStream == nil {
					return fmt.Errorf("expected BodyStream in VCR replay")
				}
				meta, err := blobStore.PutStream(hCtx, resp.URL, resp.BodyStream)
				if err != nil {
					return err
				}
				if !meta.Deduped || meta.SHA256 != gotBlobs[0].SHA256 {
					return fmt.Errorf("replayed blob mismatch: %+v", meta)
				}
				replayHandled.Add(1)
				return nil
			})
			r.Handle("article", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
				doc := selector.New(resp)
				if len(doc.JSONLD()) != 1 || doc.MetaMap()["title"] == "" || doc.Markdown() == "" {
					return fmt.Errorf("replayed selector extraction failed on %s", resp.URL)
				}
				replayHandled.Add(1)
				return nil
			})
			r.Handle("secret", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
				if !strings.Contains(string(resp.Body), `"authorized"`) {
					return fmt.Errorf("unexpected replayed secret response: %q", string(resp.Body))
				}
				replayHandled.Add(1)
				return nil
			})
		},
	}

	eng3 := anansi.NewEngine(
		anansi.WithConcurrency(2),
		anansi.WithDownloader(vcrReplay.Downloader(nil)), // nil upstream proves strictly offline replay!
		anansi.WithPollInterval(5*time.Millisecond),
	)
	t.Cleanup(func() { _ = eng3.Close() })

	if err := eng3.Run(ctx, replaySpider); err != nil {
		t.Fatalf("Pass 3 offline VCRReplayOnly Engine.Run failed: %v", err)
	}
	if replayHandled.Load() != 4 {
		t.Fatalf("expected 4 offline VCR-replayed responses, got %d", replayHandled.Load())
	}
}

// TestE2EPhase1Phase2_SitemapDepthBudgetCheckpointPauseAdminAndNoRobots verifies
// Waves 13 + 15A full-stack lifecycle:
//   - Seeded by gzipped ParseSitemap (.xml.gz)
//   - WithMaxDepth(1) blocks depth-2 grandchildren
//   - WithCrawlBudget(MaxRequests: 4) stops Run 1 cleanly, writing inspectable
//     checkpoint.json with remaining unpopped Frontier URLs + FilterState
//   - Run 2 resumes from the same checkpointDir without re-crawling already-acked
//     URLs, exercises Engine.Pause()/Resume() mid-crawl, and completes all
//     remaining pages
//   - NewAdminHandler serves valid /healthz, /stats (P50/P95/P99), and
//     Prometheus /metrics (with le="+Inf") both while paused and after completion
//   - Default Engine makes 0 /robots.txt requests when WithRobotsGuard is omitted.
func TestE2EPhase1Phase2_SitemapDepthBudgetCheckpointPauseAdminAndNoRobots(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var (
		robotsHits    atomic.Int64
		totalPageHits atomic.Int64
		hitMu         sync.Mutex
		pageHits      = make(map[string]int)
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/robots.txt" {
			robotsHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "User-agent: *\nDisallow: /\n")
			return
		}
		// Small deterministic latency so P50/P95/P99 latency histogram buckets are > 0.
		time.Sleep(2 * time.Millisecond)

		totalPageHits.Add(1)
		hitMu.Lock()
		pageHits[r.URL.Path]++
		hitMu.Unlock()

		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "page:"+r.URL.Path)
	}))
	t.Cleanup(srv.Close)

	// Build a gzipped XML sitemap (.xml.gz) containing 6 depth-0 seeds.
	var xmlBuf strings.Builder
	xmlBuf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">`)
	for i := 1; i <= 6; i++ {
		fmt.Fprintf(&xmlBuf, `<url><loc>%s/seed/%d</loc><priority>0.8</priority></url>`, srv.URL, i)
	}
	xmlBuf.WriteString(`</urlset>`)

	var gzSitemap bytes.Buffer
	gzw := gzip.NewWriter(&gzSitemap)
	if _, err := io.WriteString(gzw, xmlBuf.String()); err != nil {
		t.Fatalf("gzip sitemap write: %v", err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatalf("gzip sitemap close: %v", err)
	}
	gzSitemapBytes := gzSitemap.Bytes()

	checkpointDir := t.TempDir()
	httpDL := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(false))
	t.Cleanup(func() { _ = httpDL.Close() })

	buildSitemapSpider := func(name string, onHandle func(path string)) *phase2Spider {
		return &phase2Spider{
			name: name,
			seedFn: func(_ context.Context) iter.Seq2[*anansi.Request, error] {
				return func(yield func(*anansi.Request, error) bool) {
					for entry, err := range anansi.ParseSitemap(bytes.NewReader(gzSitemapBytes)) {
						if err != nil {
							yield(nil, err)
							return
						}
						if !yield(anansi.NewRequest(entry.Loc, anansi.WithHandler("page")), nil) {
							return
						}
					}
				}
			},
			register: func(r *anansi.Router) {
				r.Handle("page", func(_ context.Context, sc *anansi.Scope, resp *anansi.Response) error {
					u, _ := url.Parse(resp.URL)
					if onHandle != nil {
						onHandle(u.Path)
					}
					switch {
					case strings.HasPrefix(u.Path, "/seed/"):
						id := strings.TrimPrefix(u.Path, "/seed/")
						return sc.EmitRequest(anansi.NewRequest(srv.URL+"/child/"+id, anansi.WithHandler("page")))
					case strings.HasPrefix(u.Path, "/child/"):
						id := strings.TrimPrefix(u.Path, "/child/")
						// Depth 2: must be blocked by WithMaxDepth(1) before entering Frontier.
						return sc.EmitRequest(anansi.NewRequest(srv.URL+"/grandchild/"+id, anansi.WithHandler("page")))
					}
					return nil
				})
			},
		}
	}

	// Run 1: stop cleanly at CrawlBudget{MaxRequests: 4}, saving checkpoint.json.
	eng1 := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithDownloader(httpDL),
		anansi.WithMemoryDedup(),
		anansi.WithMaxDepth(1),
		anansi.WithCrawlBudget(anansi.CrawlBudget{MaxRequests: 4}),
		anansi.WithCheckpointDir(checkpointDir),
		anansi.WithPollInterval(5*time.Millisecond),
	)
	t.Cleanup(func() { _ = eng1.Close() })

	if err := eng1.Run(ctx, buildSitemapSpider("e2e-sitemap-run1", nil)); err != nil {
		t.Fatalf("Run 1 Engine.Run failed: %v", err)
	}

	if got := totalPageHits.Load(); got != 4 {
		t.Fatalf("Run 1 page hits = %d, want exactly 4 (CrawlBudget.MaxRequests)", got)
	}

	// Inspect checkpoint.json on disk and via LoadCheckpoint.
	cpPath := filepath.Join(checkpointDir, anansi.CheckpointFileName)
	rawCP, err := os.ReadFile(cpPath)
	if err != nil || len(rawCP) == 0 {
		t.Fatalf("expected inspectable %s on disk, err=%v len=%d", cpPath, err, len(rawCP))
	}
	snap, err := anansi.LoadCheckpoint(checkpointDir)
	if err != nil || snap == nil {
		t.Fatalf("LoadCheckpoint failed: snap=%v err=%v", snap, err)
	}
	if !snap.SeedDone || len(snap.Pending) == 0 || len(snap.FilterState) == 0 {
		t.Fatalf("unexpected checkpoint snapshot: SeedDone=%v pending=%d filterBytes=%d",
			snap.SeedDone, len(snap.Pending), len(snap.FilterState))
	}

	// Run 2: resume from checkpointDir, verify Pause/Resume + NewAdminHandler,
	// and complete the remaining 8 pages (total 6 seeds + 6 children = 12).
	eng2 := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithDownloader(httpDL),
		anansi.WithMemoryDedup(),
		anansi.WithMaxDepth(1),
		anansi.WithCheckpointDir(checkpointDir),
		anansi.WithPollInterval(5*time.Millisecond),
	)
	t.Cleanup(func() { _ = eng2.Close() })

	adminHandler := anansi.NewAdminHandler(anansi.WithAdminEngine(eng2))

	pausedCh := make(chan struct{})
	var pauseOnce sync.Once
	spider2 := buildSitemapSpider("e2e-sitemap-run2", func(_ string) {
		pauseOnce.Do(func() {
			eng2.Pause()
			close(pausedCh)
		})
	})

	run2ErrCh := make(chan error, 1)
	go func() {
		run2ErrCh <- eng2.Run(ctx, spider2)
	}()

	select {
	case <-pausedCh:
	case <-ctx.Done():
		t.Fatal("timed out waiting for Run 2 pause trigger")
	}

	if !eng2.Paused() {
		t.Fatal("expected eng2.Paused() == true after Pause()")
	}
	hitsWhilePaused := totalPageHits.Load()
	time.Sleep(60 * time.Millisecond)
	if afterWait := totalPageHits.Load(); afterWait != hitsWhilePaused {
		t.Fatalf("Engine popped new work while paused: before=%d after=%d", hitsWhilePaused, afterWait)
	}

	// Probe NewAdminHandler while paused.
	healthRec := httptest.NewRecorder()
	adminHandler.ServeHTTP(healthRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if healthRec.Code != http.StatusOK {
		t.Fatalf("paused GET /healthz status = %d, want 200 (body=%s)", healthRec.Code, healthRec.Body.String())
	}
	var pausedHealth struct {
		Status  string `json:"status"`
		Healthy bool   `json:"healthy"`
		Paused  bool   `json:"paused"`
	}
	if err := json.Unmarshal(healthRec.Body.Bytes(), &pausedHealth, anansi.JSONUnmarshalOptions()); err != nil {
		t.Fatalf("unmarshal paused /healthz: %v", err)
	}
	if !pausedHealth.Healthy || !pausedHealth.Paused || pausedHealth.Status != "ok" {
		t.Fatalf("unexpected paused /healthz payload: %+v", pausedHealth)
	}

	metricsPausedRec := httptest.NewRecorder()
	adminHandler.ServeHTTP(metricsPausedRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(metricsPausedRec.Body.String(), "anansi_engine_paused 1") {
		t.Fatalf("expected anansi_engine_paused 1 while paused, got:\n%s", metricsPausedRec.Body.String())
	}

	// Resume and wait for Run 2 completion.
	eng2.Resume()
	if eng2.Paused() {
		t.Fatal("expected eng2.Paused() == false after Resume()")
	}
	if err := <-run2ErrCh; err != nil {
		t.Fatalf("Run 2 Engine.Run failed: %v", err)
	}

	// Verify exact coverage: all 6 seeds + all 6 children visited ONCE; zero grandchildren; zero /robots.txt.
	if robotsHits.Load() != 0 {
		t.Fatalf("default Engine without WithRobotsGuard must make 0 /robots.txt requests, got %d", robotsHits.Load())
	}
	if got := totalPageHits.Load(); got != 12 {
		t.Fatalf("total page hits across Run 1 + Run 2 = %d, want 12 (6 seeds + 6 children, zero duplicates)", got)
	}
	hitMu.Lock()
	for i := 1; i <= 6; i++ {
		seedPath := fmt.Sprintf("/seed/%d", i)
		childPath := fmt.Sprintf("/child/%d", i)
		grandPath := fmt.Sprintf("/grandchild/%d", i)
		if pageHits[seedPath] != 1 {
			t.Errorf("path %s hit %d times, want 1", seedPath, pageHits[seedPath])
		}
		if pageHits[childPath] != 1 {
			t.Errorf("path %s hit %d times, want 1", childPath, pageHits[childPath])
		}
		if pageHits[grandPath] != 0 {
			t.Errorf("depth-2 path %s hit %d times, want 0 (WithMaxDepth(1))", grandPath, pageHits[grandPath])
		}
	}
	hitMu.Unlock()

	// Probe NewAdminHandler after completion: /healthz, /stats (P50/P95/P99), /metrics (le="+Inf").
	postHealthRec := httptest.NewRecorder()
	adminHandler.ServeHTTP(postHealthRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if postHealthRec.Code != http.StatusOK {
		t.Fatalf("post-run GET /healthz status = %d, want 200", postHealthRec.Code)
	}

	statsRec := httptest.NewRecorder()
	adminHandler.ServeHTTP(statsRec, httptest.NewRequest(http.MethodGet, "/stats", nil))
	if statsRec.Code != http.StatusOK {
		t.Fatalf("GET /stats status = %d, want 200", statsRec.Code)
	}
	var statsBody struct {
		anansi.StatsSnapshot
		Paused bool `json:"paused"`
	}
	if err := json.Unmarshal(statsRec.Body.Bytes(), &statsBody, anansi.JSONUnmarshalOptions()); err != nil {
		t.Fatalf("unmarshal /stats: %v (raw=%s)", err, statsRec.Body.String())
	}
	if statsBody.Paused {
		t.Fatal("expected /stats paused=false after resume")
	}
	if statsBody.DownloadsTotal != 8 || statsBody.DownloadsSuccess != 8 || statsBody.LatencyCount != 8 {
		t.Fatalf("unexpected Run 2 /stats counts: total=%d success=%d latencyCount=%d (want 8)",
			statsBody.DownloadsTotal, statsBody.DownloadsSuccess, statsBody.LatencyCount)
	}
	if statsBody.DownloadLatencyP50 <= 0 ||
		statsBody.DownloadLatencyP95 < statsBody.DownloadLatencyP50 ||
		statsBody.DownloadLatencyP99 < statsBody.DownloadLatencyP95 {
		t.Fatalf("invalid latency quantiles: P50=%v P95=%v P99=%v",
			statsBody.DownloadLatencyP50, statsBody.DownloadLatencyP95, statsBody.DownloadLatencyP99)
	}

	metricsRec := httptest.NewRecorder()
	adminHandler.ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if metricsRec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", metricsRec.Code)
	}
	metricsText := metricsRec.Body.String()
	for _, want := range []string{
		"anansi_downloads_total 8",
		`anansi_download_duration_seconds_bucket{le="+Inf"} 8`,
		"anansi_download_duration_seconds_count 8",
		"anansi_engine_paused 0",
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("GET /metrics missing %q:\n%s", want, metricsText)
		}
	}
}
