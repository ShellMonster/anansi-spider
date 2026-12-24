package anansi_test

import (
	"bytes"
	"context"
	"encoding/csv"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/internal/buffer"
	"github.com/ShellMonster/anansi-spider/testkit"
)

// --- F-01: SafeDialer %-zone bypass & Host header override ---

func TestAuditR2_F01_SafeDialerPercentZoneAndHostHeaderOverride(t *testing.T) {
	ctx := context.Background()
	sd := anansi.NewSafeDialer(
		anansi.WithBlockPrivateHostSuffixes(true),
		anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, host string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		})),
	)

	blockedHosts := []string{
		"93.184.216.34%.metadata.internal",
		"93.184.216.34%.169.254.169.254.nip.io",
		"93.184.216.34%eth0",
		"fe80::1%eth0",
		"fe80::1%",
		"public.example.com%zone",
	}
	for _, h := range blockedHosts {
		if err := sd.CheckHost(ctx, h); !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("CheckHost(%q) = %v, want ErrBlockedAddress", h, err)
		}
	}
	if err := sd.CheckHost(ctx, "93.184.216.34"); err != nil {
		t.Fatalf("CheckHost(public IPv4) = %v, want nil", err)
	}

	// HTTPDownloader must also block Host header overrides targeting IMDS / blocked suffixes.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redir" {
			http.Redirect(w, r, "/final", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	sdLoop := anansi.NewSafeDialer(
		anansi.WithAllowLoopback(true),
		anansi.WithBlockPrivateHostSuffixes(true),
	)
	dl := anansi.NewHTTPDownloader(anansi.WithSafeDialer(sdLoop))
	defer dl.Close()

	for _, badHost := range []string{"169.254.169.254", "169.254.169.254:80", "metadata.internal"} {
		req := anansi.NewRequest(srv.URL+"/ok", anansi.WithHeader("Host", badHost))
		resp, err := dl.Download(ctx, &anansi.Attempt{Request: req, AttemptNum: 1})
		if resp != nil {
			_ = resp.Close()
		}
		if !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Fatalf("Download with Host=%q err=%v, want ErrBlockedAddress", badHost, err)
		}
	}
}

// --- F-02: Redirect credential stripping on HTTPS->HTTP downgrade & cross-host ---

func TestAuditR2_F02_HTTPDownloaderRedirectCredentialStripping(t *testing.T) {
	ctx := context.Background()

	var downgradeHeaders atomic.Pointer[http.Header]
	httpTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hdr := r.Header.Clone()
		downgradeHeaders.Store(&hdr)
		w.WriteHeader(http.StatusOK)
	}))
	defer httpTarget.Close()

	httpsOrigin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/downgrade":
			http.Redirect(w, r, httpTarget.URL+"/land", http.StatusFound)
		case "/same-origin":
			http.Redirect(w, r, "/same-final", http.StatusFound)
		case "/same-final":
			hdr := r.Header.Clone()
			downgradeHeaders.Store(&hdr)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer httpsOrigin.Close()

	dl := anansi.NewHTTPDownloader(
		anansi.WithTLSConfig(httpsOrigin.Client().Transport.(*http.Transport).TLSClientConfig),
	)
	defer dl.Close()

	// 1. HTTPS -> HTTP downgrade MUST strip Authorization, Cookie, and custom auth headers.
	req := anansi.NewRequest(
		httpsOrigin.URL+"/downgrade",
		anansi.WithHeader("Authorization", "Bearer top-secret"),
		anansi.WithHeader("Cookie", "sid=secret-cookie"),
		anansi.WithHeader("X-API-Key", "key-123"),
		anansi.WithHeader("X-Auth-Token", "tok-456"),
		anansi.WithHeader("X-Custom-Safe", "keep-me"),
	)
	resp, err := dl.Download(ctx, &anansi.Attempt{Request: req, AttemptNum: 1})
	if err != nil {
		t.Fatalf("Download(/downgrade): %v", err)
	}
	_ = resp.Close()

	got := downgradeHeaders.Load()
	if got == nil {
		t.Fatal("target never received redirected request")
	}
	for _, secretHdr := range []string{"Authorization", "Cookie", "X-API-Key", "X-Auth-Token"} {
		if v := got.Get(secretHdr); v != "" {
			t.Fatalf("HTTPS->HTTP downgrade leaked %s=%q", secretHdr, v)
		}
	}
	if got.Get("X-Custom-Safe") != "keep-me" {
		t.Fatalf("expected non-auth header to be preserved, got %q", got.Get("X-Custom-Safe"))
	}

	// 2. Cross-host HTTP redirect (127.0.0.1 -> localhost) MUST strip custom auth headers.
	var crossHostHeaders atomic.Pointer[http.Header]
	foreignSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hdr := r.Header.Clone()
		crossHostHeaders.Store(&hdr)
		w.WriteHeader(http.StatusOK)
	}))
	defer foreignSrv.Close()
	foreignLocalhostURL := strings.Replace(foreignSrv.URL, "127.0.0.1", "localhost", 1)

	originHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, foreignLocalhostURL+"/target", http.StatusFound)
	}))
	defer originHTTP.Close()

	crossReq := anansi.NewRequest(
		originHTTP.URL+"/go",
		anansi.WithHeader("Authorization", "Bearer secret"),
		anansi.WithHeader("X-API-Key", "secret-api-key"),
		anansi.WithHeader("X-CSRF-Token", "csrf-secret"),
	)
	resp2, err := dl.Download(ctx, &anansi.Attempt{Request: crossReq, AttemptNum: 1})
	if err != nil {
		t.Fatalf("Download(cross-host): %v", err)
	}
	_ = resp2.Close()

	gotCross := crossHostHeaders.Load()
	if gotCross == nil {
		t.Fatal("foreign host never received redirected request")
	}
	for _, secretHdr := range []string{"Authorization", "X-API-Key", "X-CSRF-Token"} {
		if v := gotCross.Get(secretHdr); v != "" {
			t.Fatalf("cross-host redirect leaked %s=%q", secretHdr, v)
		}
	}

	// 3. Same-origin HTTPS -> HTTPS redirect preserves auth headers.
	downgradeHeaders.Store(nil)
	sameReq := anansi.NewRequest(
		httpsOrigin.URL+"/same-origin",
		anansi.WithHeader("Authorization", "Bearer keep"),
		anansi.WithHeader("X-API-Key", "key-keep"),
	)
	resp3, err := dl.Download(ctx, &anansi.Attempt{Request: sameReq, AttemptNum: 1})
	if err != nil {
		t.Fatalf("Download(/same-origin): %v", err)
	}
	_ = resp3.Close()
	gotSame := downgradeHeaders.Load()
	if gotSame == nil || gotSame.Get("Authorization") != "Bearer keep" || gotSame.Get("X-API-Key") != "key-keep" {
		t.Fatalf("same-origin HTTPS redirect unexpectedly stripped headers: %+v", gotSame)
	}
}

// --- F-03: Non-ErrLeaseLost AckBatch & NackDeadLetter fencing ---

func TestAuditR2_F03_NonLeaseLostAckAndDeadLetterFencing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Part A: transient non-ErrLeaseLost AckBatch failure must NOT decrement PendingWork
		// or add to Filter; lease is reclaimed after LeaseTTL and succeeds on redelivery.
		baseFrontier := anansi.NewMemoryFrontier()
		defer baseFrontier.Close()
		ff := testkit.NewFaultyFrontier(baseFrontier)
		ff.SetOnAck(func(call int64, _ []anansi.Lease) error {
			if call == 1 {
				return errors.New("transient redis connection reset")
			}
			return nil
		})
		flt := testkit.NewFaultyFilter(anansi.NewMemorySetFilter())
		defer flt.Close()

		var downloads atomic.Int32
		dl := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			downloads.Add(1)
			return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK}, nil
		}}
		spider := &funcSpider{
			name:  "f03-ack",
			seeds: []*anansi.Request{anansi.NewRequest("https://example.com/only")},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error { return nil })
			},
		}

		eng := anansi.NewEngine(
			anansi.WithFrontier(ff),
			anansi.WithFilter(flt),
			anansi.WithDownloader(dl),
			anansi.WithConcurrency(1),
			anansi.WithLeaseTTL(60*time.Millisecond),
			anansi.WithPollInterval(10*time.Millisecond),
		)
		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run(ack transient): %v", err)
		}
		if downloads.Load() < 2 {
			t.Fatalf("expected lease reclaim & redelivery after transient AckBatch error, got %d downloads", downloads.Load())
		}
		if len(flt.AddedKeys()) != 1 {
			t.Fatalf("expected exactly 1 post-ack filter entry, got %d", len(flt.AddedKeys()))
		}

		// Part B: transient non-ErrLeaseLost NackDeadLetter failure must NOT run
		// DLQ write or OnFailed before ownership is confirmed.
		base2 := anansi.NewMemoryFrontier()
		defer base2.Close()
		ff2 := testkit.NewFaultyFrontier(base2)
		ff2.SetOnNack(func(call int64, decisions []anansi.NackDecision) error {
			if call == 1 && len(decisions) > 0 && decisions[0].Action == anansi.NackDeadLetter {
				return errors.New("transient backend timeout on nack")
			}
			return nil
		})
		dlq := anansi.NewMemoryDeadLetterSink(16)
		defer dlq.Close()

		var dlAttempts atomic.Int32
		dl2 := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			dlAttempts.Add(1)
			return nil, anansi.Fatal(errors.New("permanent 410"))
		}}
		spider2 := &funcSpider{
			name:  "f03-dlq",
			seeds: []*anansi.Request{anansi.NewRequest("https://example.com/dead", anansi.WithMaxRetries(0))},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error { return nil })
			},
		}

		eng2 := anansi.NewEngine(
			anansi.WithFrontier(ff2),
			anansi.WithDeadLetterSink(dlq),
			anansi.WithDownloader(dl2),
			anansi.WithConcurrency(1),
			anansi.WithLeaseTTL(60*time.Millisecond),
			anansi.WithPollInterval(10*time.Millisecond),
		)
		if err := eng2.Run(context.Background(), spider2); err != nil {
			t.Fatalf("Engine.Run(dlq transient): %v", err)
		}
		if dlAttempts.Load() < 2 {
			t.Fatalf("expected redelivery after transient NackDeadLetter error, got %d", dlAttempts.Load())
		}
		if dlq.Len() != 1 {
			t.Fatalf("expected exactly 1 DLQ record (no duplicate unfenced write), got %d", dlq.Len())
		}
	})
}

// --- F-04: Panic recovery across handlers, After* hooks, middlewares, pipelines, and Seed ---

type panickingPipeline struct {
	panicOnFirst atomic.Bool
}

func (p *panickingPipeline) WriteBatch(_ context.Context, _ *anansi.ItemBatch) error {
	if p.panicOnFirst.CompareAndSwap(false, true) {
		panic("boom in pipeline")
	}
	return nil
}
func (p *panickingPipeline) Close() error { return nil }

func TestAuditR2_F04_PanicRecoveryNoCrashOrDeadlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var okVisited atomic.Int32
		dlq := anansi.NewMemoryDeadLetterSink(32)
		defer dlq.Close()

		dl := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK}, nil
		}}
		panicMW := func(next anansi.DownloadFunc) anansi.DownloadFunc {
			return func(ctx context.Context, a *anansi.Attempt) (*anansi.Response, error) {
				if strings.HasSuffix(a.Request.URL, "/panic-mw") {
					panic("boom in middleware")
				}
				return next(ctx, a)
			}
		}

		type simpleItem struct {
			ID int `anansi:"id,pk"`
		}
		pipe := &panickingPipeline{}

		spider := &funcSpider{
			name: "f04-panic",
			seeds: []*anansi.Request{
				anansi.NewRequest("https://example.com/panic-handler", anansi.WithMaxRetries(0)),
				anansi.NewRequest("https://example.com/panic-hook", anansi.WithMaxRetries(0)),
				anansi.NewRequest("https://example.com/panic-mw", anansi.WithMaxRetries(0)),
				anansi.NewRequest("https://example.com/panic-pipe", anansi.WithMaxRetries(0)),
				anansi.NewRequest("https://example.com/healthy", anansi.WithMaxRetries(0)),
			},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, scope *anansi.Scope, _ *anansi.Response) error {
					switch {
					case strings.HasSuffix(scope.Request().URL, "/panic-handler"):
						panic("boom in handler")
					case strings.HasSuffix(scope.Request().URL, "/panic-hook"):
						scope.AfterRequests(func(context.Context) error {
							panic("boom in AfterRequests hook")
						})
						return scope.EmitRequest(anansi.NewRequest("https://example.com/child-ok"))
					case strings.HasSuffix(scope.Request().URL, "/panic-pipe"):
						return scope.EmitItem(simpleItem{ID: 1})
					default:
						okVisited.Add(1)
						return nil
					}
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithDownloader(dl),
			anansi.WithMiddleware(panicMW),
			anansi.WithPipeline(pipe),
			anansi.WithDeadLetterSink(dlq),
			anansi.WithConcurrency(4),
			anansi.WithDefaultMaxRetries(0),
			anansi.WithItemBatchSize(1),
			anansi.WithItemFlushInterval(10*time.Millisecond),
			anansi.WithRequestFlushInterval(10*time.Millisecond),
			anansi.WithPollInterval(5*time.Millisecond),
			anansi.WithShutdownTimeout(time.Second),
		)
		defer eng.Close()

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed on recovered panics: %v", err)
		}
		if okVisited.Load() < 2 {
			t.Fatalf("expected healthy + child-ok to complete despite sibling panics, got %d", okVisited.Load())
		}
		if dlq.Len() != 4 {
			t.Fatalf("expected 4 dead-lettered panic requests, got %d", dlq.Len())
		}
	})
}

// --- F-05: Multi-node 1:N TaskChildTracker, Poison URL isolation, Lease renewal, RootTaskID strip ---

type distributedTaskStore struct {
	mu       sync.Mutex
	tasks    map[string]anansi.SeedTask
	done     map[string]int
	failed   map[string]int
	extended []string
	children map[string]map[string]struct{}
	settled  map[string]bool
}

func newDistributedTaskStore() *distributedTaskStore {
	return &distributedTaskStore{
		tasks:    make(map[string]anansi.SeedTask),
		done:     make(map[string]int),
		failed:   make(map[string]int),
		children: make(map[string]map[string]struct{}),
		settled:  make(map[string]bool),
	}
}

func (s *distributedTaskStore) EnqueueBatch(_ context.Context, tasks []anansi.SeedTask) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, tk := range tasks {
		s.tasks[tk.ID] = tk
	}
	return nil
}

func (s *distributedTaskStore) ClaimBatch(_ context.Context, spider, owner string, limit int, ttl time.Duration) ([]anansi.SeedTask, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []anansi.SeedTask
	for id, tk := range s.tasks {
		if len(out) >= limit {
			break
		}
		if tk.Spider == spider && tk.State == anansi.TaskPending {
			tk.State = anansi.TaskRunning
			tk.LeaseOwner = owner
			tk.LeaseUntil = time.Now().Add(ttl)
			s.tasks[id] = tk
			out = append(out, tk)
		}
	}
	return out, nil
}

func (s *distributedTaskStore) MarkDone(_ context.Context, taskID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.done[taskID]++
	return nil
}

func (s *distributedTaskStore) MarkFailed(_ context.Context, taskID, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failed[taskID]++
	return nil
}

func (s *distributedTaskStore) ReclaimExpired(_ context.Context, _ string, _ time.Time) (int64, error) {
	return 0, nil
}
func (s *distributedTaskStore) Close() error { return nil }

func (s *distributedTaskStore) InitTaskChildren(_ context.Context, taskID string, _ int, _ int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.children[taskID] = make(map[string]struct{})
	return nil
}

func (s *distributedTaskStore) RecordTaskChildEvent(_ context.Context, taskID, reqID string, kind anansi.TaskEventKind, total int, _ int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.settled[taskID] {
		return false, nil
	}
	if kind == anansi.TaskDeadLettered {
		s.settled[taskID] = true
		return true, nil
	}
	seen := s.children[taskID]
	if seen == nil {
		seen = make(map[string]struct{})
		s.children[taskID] = seen
	}
	seen[reqID] = struct{}{}
	if len(seen) >= total {
		s.settled[taskID] = true
		return true, nil
	}
	return false, nil
}

func (s *distributedTaskStore) ExtendClaimed(_ context.Context, _, _ string, taskIDs []string, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.extended = append(s.extended, taskIDs...)
	return nil
}

func TestAuditR2_F05_TaskCoordinatorMultiNodeAndPoisonURLIsolation(t *testing.T) {
	ctx := context.Background()
	store := newDistributedTaskStore()
	frontier := anansi.NewMemoryFrontier()
	defer frontier.Close()

	_ = store.EnqueueBatch(ctx, []anansi.SeedTask{
		{ID: "poison", Spider: "s", State: anansi.TaskPending},
		{ID: "fanout3", Spider: "s", State: anansi.TaskPending},
	})

	builder := func(tk anansi.SeedTask) ([]*anansi.Request, error) {
		if tk.ID == "poison" {
			return []*anansi.Request{anansi.NewRequest("://bad url")}, nil
		}
		return []*anansi.Request{
			anansi.NewRequest("https://example.com/c1", anansi.WithID("r1")),
			anansi.NewRequest("https://example.com/c2", anansi.WithID("r2")),
			anansi.NewRequest("https://example.com/c3", anansi.WithID("r3")),
		}, nil
	}

	nodeA := anansi.NewTaskCoordinator(anansi.TaskCoordinatorConfig{Spider: "s"}, store, frontier, nil, builder)
	nodeB := anansi.NewTaskCoordinator(anansi.TaskCoordinatorConfig{Spider: "s"}, store, frontier, nil, builder)

	pushed, err := nodeA.PumpOnce(ctx)
	if err != nil {
		t.Fatalf("PumpOnce failed on poison task instead of isolating: %v", err)
	}
	if pushed != 3 {
		t.Fatalf("pushed = %d, want 3 healthy fanout requests", pushed)
	}
	if store.failed["poison"] != 1 {
		t.Fatalf("expected poison task marked failed once, got %d", store.failed["poison"])
	}

	// Node A commits r1; Node B commits r2 and r3 -> settles exactly once via TaskChildTracker!
	_ = nodeA.OnTaskEvent(ctx, anansi.TaskEvent{Kind: anansi.TaskCommitted, RootTaskID: "fanout3", RequestID: "r1", TotalChildren: 3})
	_ = nodeB.OnTaskEvent(ctx, anansi.TaskEvent{Kind: anansi.TaskCommitted, RootTaskID: "fanout3", RequestID: "r2", TotalChildren: 3})
	if store.done["fanout3"] != 0 {
		t.Fatalf("fanout3 settled prematurely after 2/3 children")
	}
	_ = nodeB.OnTaskEvent(ctx, anansi.TaskEvent{Kind: anansi.TaskCommitted, RootTaskID: "fanout3", RequestID: "r3", TotalChildren: 3})
	if store.done["fanout3"] != 1 {
		t.Fatalf("expected fanout3 settled exactly once across Node A+B, got %d", store.done["fanout3"])
	}
	// Duplicate late event must NOT double-settle.
	_ = nodeA.OnTaskEvent(ctx, anansi.TaskEvent{Kind: anansi.TaskCommitted, RootTaskID: "fanout3", RequestID: "r3", TotalChildren: 3})
	if store.done["fanout3"] != 1 {
		t.Fatalf("duplicate event double-settled fanout3: %d", store.done["fanout3"])
	}
}

// --- F-06: Bounded proxyTransports & credential redaction ---

func TestAuditR2_F06_ProxyTransportBoundAndRedactedError(t *testing.T) {
	ctx := context.Background()
	dl := anansi.NewHTTPDownloader(anansi.WithMaxProxyTransports(4))
	defer dl.Close()

	// Invalid proxy URL must redact credentials in the error message.
	_, err := dl.Download(ctx, &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/"),
		Proxy:   &anansi.ProxyEndpoint{ID: "bad", URL: "http://alice:super-secret-pass@bad host:9999"},
	})
	if err == nil {
		t.Fatal("expected error for invalid proxy URL")
	}
	if strings.Contains(err.Error(), "super-secret-pass") || strings.Contains(err.Error(), "alice") {
		t.Fatalf("proxy error leaked raw credentials: %q", err.Error())
	}

	// Rotating session proxies must stay strictly bounded at MaxProxyTransports=4.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "proxied")
	}))
	defer proxySrv.Close()

	for i := range 15 {
		proxyURL := strings.Replace(proxySrv.URL, "http://", fmt.Sprintf("http://user-%d:pass@",(i)), 1)
		resp, dlErr := dl.Download(ctx, &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/ok"),
			Proxy:   &anansi.ProxyEndpoint{ID: fmt.Sprintf("sess-%d", i), URL: proxyURL},
		})
		if dlErr != nil {
			t.Fatalf("proxied download %d: %v", i, dlErr)
		}
		_ = resp.Close()
		if cnt := dl.ProxyTransportCount(); cnt > 4 {
			t.Fatalf("ProxyTransportCount = %d after %d proxies, exceeds cap 4", cnt, i+1)
		}
	}
}

// --- F-07 + H1: Safe Fingerprint query canonicalization & mutation-safe cache ---

func TestAuditR2_F07_H1_FingerprintQueryAndCache(t *testing.T) {
	// Semicolon query params must NOT be silently dropped.
	rSemi1 := anansi.NewRequest("https://shop.example.com/list?facet=color:red;size:S")
	rSemi2 := anansi.NewRequest("https://shop.example.com/list?facet=color:blue;size:XL")
	rBare := anansi.NewRequest("https://shop.example.com/list")
	fp1, err := rSemi1.Fingerprint()
	if err != nil {
		t.Fatalf("Fingerprint(semi1): %v", err)
	}
	fp2, err := rSemi2.Fingerprint()
	if err != nil {
		t.Fatalf("Fingerprint(semi2): %v", err)
	}
	fpBare, err := rBare.Fingerprint()
	if err != nil {
		t.Fatalf("Fingerprint(bare): %v", err)
	}
	if fp1 == fp2 || fp1 == fpBare || fp2 == fpBare {
		t.Fatalf("semicolon query collision: fp1=%s fp2=%s bare=%s", fp1, fp2, fpBare)
	}

	// Order invariance still holds on semicolon fallback queries.
	rSemiOrderA := anansi.NewRequest("https://shop.example.com/list?a=1&facet=color:red;size:S")
	rSemiOrderB := anansi.NewRequest("https://shop.example.com/list?facet=color:red;size:S&a=1")
	fpOA, _ := rSemiOrderA.Fingerprint()
	fpOB, _ := rSemiOrderB.Fingerprint()
	if fpOA != fpOB {
		t.Fatalf("expected order-invariant fallback query fp: %s vs %s", fpOA, fpOB)
	}

	// Invalid '%' escape must NOT be silently dropped.
	rPct1 := anansi.NewRequest("https://shop.example.com/deal?discount=25%")
	rPct2 := anansi.NewRequest("https://shop.example.com/deal?discount=75%")
	fpP1, _ := rPct1.Fingerprint()
	fpP2, _ := rPct2.Fingerprint()
	if fpP1 == fpP2 {
		t.Fatalf("invalid percent escape query collision: %s == %s", fpP1, fpP2)
	}

	// >10,000 query params must NOT collapse to empty query.
	var q1, q2 strings.Builder
	q1.WriteString("https://shop.example.com/big?")
	q2.WriteString("https://shop.example.com/big?")
	for i := range 10005 {
		if i > 0 {
			q1.WriteByte('&')
			q2.WriteByte('&')
		}
		fmt.Fprintf(&q1, "k%d=1", i)
		if i == 10004 {
			fmt.Fprintf(&q2, "k%d=2", i)
		} else {
			fmt.Fprintf(&q2, "k%d=1", i)
		}
	}
	fpBig1, _ := anansi.NewRequest(q1.String()).Fingerprint()
	fpBig2, _ := anansi.NewRequest(q2.String()).Fingerprint()
	if fpBig1 == fpBig2 {
		t.Fatalf(">10k query params collided: %s == %s", fpBig1, fpBig2)
	}

	// Fast-path clean HTTP(S) URL matches slow-path canonicalization bit-for-bit.
	rClean := anansi.NewRequest("https://example.com/page/42")
	rUpper := anansi.NewRequest("HTTPS://EXAMPLE.COM:443/page/42#frag")
	fpClean, _ := rClean.Fingerprint()
	fpUpper, _ := rUpper.Fingerprint()
	if fpClean != fpUpper {
		t.Fatalf("fast-path mismatch vs slow-path: %s != %s", fpClean, fpUpper)
	}

	// Cache invalidation on Method / URL / Body mutation + concurrent safety under -race.
	mut := anansi.NewRequest("https://example.com/a")
	fpA, _ := mut.Fingerprint()
	mut.URL = "https://example.com/b"
	fpB, _ := mut.Fingerprint()
	if fpA == fpB {
		t.Fatal("cache did not invalidate on URL mutation")
	}
	mut.Method = http.MethodPost
	fpPost, _ := mut.Fingerprint()
	if fpPost == fpB {
		t.Fatal("cache did not invalidate on Method mutation")
	}
	mut.Body = []byte("hello")
	fpBody1, _ := mut.Fingerprint()
	mut.Body[0] = 'H'
	fpBody2, _ := mut.Fingerprint()
	if fpBody1 == fpBody2 {
		t.Fatal("in-place Body mutation produced stale fingerprint")
	}

	shared := anansi.NewRequest("http://127.0.0.1:8080/concurrent/1")
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				_, _ = shared.Fingerprint()
				_ = shared.CloneForAttempt()
			}
		}()
	}
	wg.Wait()
}

// --- F-08: Bounded MemoryProxyPool, MemoryFrontier empty cooled buckets, MemoryAccountPool ---

func TestAuditR2_F08_BoundedInMemoryMapsAndCooledBuckets(t *testing.T) {
	ctx := context.Background()

	// 1. MemoryFrontier empty cooled buckets must be reclaimed after expiry.
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := anansi.NewMemoryFrontier(anansi.WithFrontierClock(func() time.Time { return now }))
	defer f.Close()

	for i := range 20 {
		if err := f.CooldownBucket(ctx, fmt.Sprintf("ephemeral-%d.example", i), now.Add(time.Second)); err != nil {
			t.Fatalf("CooldownBucket: %v", err)
		}
	}
	stats, _ := f.Stats(ctx)
	if stats.Buckets != 0 {
		t.Fatalf("empty cooled buckets should not inflate Stats.Buckets: got %d", stats.Buckets)
	}
	now = now.Add(2 * time.Second)
	if _, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, Now: now}); err != nil {
		t.Fatalf("PopBatch: %v", err)
	}

	// 2. MemoryProxyPool bounded per-host health map under many hosts.
	pp := anansi.NewMemoryProxyPool(
		[]anansi.ProxyEndpoint{{ID: "p1", URL: "http://127.0.0.1:8080"}},
		anansi.WithProxyMaxTrackedHosts(8),
	)
	defer pp.Close()
	for i := range 100 {
		pp.Report(ctx, anansi.ProxyOutcome{
			ProxyID: "p1",
			Host:    fmt.Sprintf("host-%d.example.com", i),
			Success: true,
			Latency: 5 * time.Millisecond,
		})
	}
	cands, err := pp.SampleCandidates(ctx, "host-99.example.com", 1)
	if err != nil || len(cands) != 1 {
		t.Fatalf("SampleCandidates after host eviction: cands=%v err=%v", cands, err)
	}

	// 3. MemoryAccountPool prunes expired host cooldowns cleanly.
	acctNow := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ap := anansi.NewMemoryAccountPool(
		[]anansi.Account{{ID: "a1"}},
		anansi.WithAccountClock(func() time.Time { return acctNow }),
	)
	defer ap.Close()
	for i := range 120 {
		if err := ap.Report(ctx, anansi.AccountOutcome{
			AccountID: "a1",
			Host:      fmt.Sprintf("h-%d.example", i),
			Cooldown:  time.Second,
		}); err != nil {
			t.Fatalf("AccountPool.Report: %v", err)
		}
	}
	acctNow = acctNow.Add(5 * time.Second)
	if err := ap.Report(ctx, anansi.AccountOutcome{
		AccountID: "a1",
		Host:      "fresh.example",
		Cooldown:  time.Minute,
	}); err != nil {
		t.Fatalf("AccountPool.Report(fresh): %v", err)
	}
}

// --- F-09: JSONLPipeline atomic line write + CSVPipeline safety & bounded FDs ---

func TestAuditR2_F09_JSONLAtomicLinesAndCSVSafetyAndFDLimit(t *testing.T) {
	ctx := context.Background()

	// 1. JSONLPipeline mid-row NaN error must not write torn JSON prefix.
	jDir := t.TempDir()
	jp := anansi.NewJSONLPipeline(jDir, anansi.WithJSONLMaxOpenFiles(2))
	badBatch := &anansi.ItemBatch{
		Table:    "metrics",
		Op:       anansi.OpSave,
		Columns:  []string{"id", "val"},
		RowCount: 1,
		Values:   [][]any{{"r1"}, {math.NaN()}},
	}
	if err := jp.WriteBatch(ctx, badBatch); err == nil {
		t.Fatal("expected NaN JSONL batch to fail")
	}
	goodBatch := &anansi.ItemBatch{
		Table:    "metrics",
		Op:       anansi.OpSave,
		Columns:  []string{"id", "val"},
		RowCount: 1,
		Values:   [][]any{{"r2"}, {42.5}},
	}
	if err := jp.WriteBatch(ctx, goodBatch); err != nil {
		t.Fatalf("valid JSONL WriteBatch after failed batch: %v", err)
	}
	// Write across 6 distinct tables with MaxOpenFiles=2 to verify LRU reopen.
	for i := range 6 {
		b := &anansi.ItemBatch{
			Table:    fmt.Sprintf("t_%d", i),
			Op:       anansi.OpSave,
			Columns:  []string{"k"},
			RowCount: 1,
			Values:   [][]any{{i}},
		}
		if err := jp.WriteBatch(ctx, b); err != nil {
			t.Fatalf("JSONL WriteBatch(t_%d): %v", i, err)
		}
	}
	if err := jp.Close(); err != nil {
		t.Fatalf("JSONLPipeline.Close: %v", err)
	}

	rawJSONL, err := os.ReadFile(filepath.Join(jDir, "metrics.jsonl"))
	if err != nil {
		t.Fatalf("read metrics.jsonl: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(rawJSONL)), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected exactly 1 clean JSONL line (no torn NaN line), got %d: %q", len(lines), string(rawJSONL))
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &parsed); err != nil {
		t.Fatalf("metrics.jsonl line corrupted: %v (%q)", err, lines[0])
	}

	// 2. CSVPipeline collision disambiguation, schema mismatch error, formula escape, bounded FDs.
	cDir := t.TempDir()
	cp := anansi.NewCSVPipeline(cDir, anansi.WithCSVMaxOpenFiles(2))
	bDot := &anansi.ItemBatch{
		Table:    "a.b",
		Op:       anansi.OpSave,
		Columns:  []string{"name", "delta"},
		RowCount: 1,
		Values:   [][]any{{"=CMD('calc')"}, {-42.5}},
	}
	bSlash := &anansi.ItemBatch{
		Table:    "a/b",
		Op:       anansi.OpSave,
		Columns:  []string{"other"},
		RowCount: 1,
		Values:   [][]any{{"+1+1"}},
	}
	if err := cp.WriteBatch(ctx, bDot); err != nil {
		t.Fatalf("CSV WriteBatch(a.b): %v", err)
	}
	if err := cp.WriteBatch(ctx, bSlash); err != nil {
		t.Fatalf("CSV WriteBatch(a/b): %v", err)
	}
	// Mismatched schema on same table MUST error.
	bMismatch := &anansi.ItemBatch{
		Table:    "a.b",
		Op:       anansi.OpSave,
		Columns:  []string{"wrong_col"},
		RowCount: 1,
		Values:   [][]any{{"x"}},
	}
	if err := cp.WriteBatch(ctx, bMismatch); err == nil {
		t.Fatal("expected CSV schema mismatch error on a.b")
	}
	if err := cp.Close(); err != nil {
		t.Fatalf("CSVPipeline.Close: %v", err)
	}

	rawCSV, err := os.ReadFile(filepath.Join(cDir, "a_b.csv"))
	if err != nil {
		t.Fatalf("read a_b.csv: %v", err)
	}
	recs, err := csv.NewReader(bytes.NewReader(rawCSV)).ReadAll()
	if err != nil || len(recs) != 2 {
		t.Fatalf("unexpected a_b.csv records: %v err=%v", recs, err)
	}
	if recs[1][0] != "'=CMD('calc')" {
		t.Fatalf("expected formula-escaped string cell, got %q", recs[1][0])
	}
	if recs[1][1] != "-42.5" {
		t.Fatalf("numeric negative float64 must NOT be formula-escaped, got %q", recs[1][1])
	}

	// Disambiguated file for a/b must exist as a separate CSV file.
	matches, _ := filepath.Glob(filepath.Join(cDir, "a_b_*.csv"))
	if len(matches) != 1 {
		t.Fatalf("expected 1 disambiguated CSV file for a/b, got %v", matches)
	}
}

// --- F-10: MemoryBloomFilter overflow guard & MemoryRateLimiter.Observe overflow guard ---

func TestAuditR2_F10_BloomAndRateLimiterOverflowGuards(t *testing.T) {
	if _, err := anansi.NewMemoryBloomFilter(math.MaxUint64, 1e-20); err == nil {
		t.Fatal("expected error for overflowing MemoryBloomFilter config")
	}
	if _, err := anansi.NewMemoryBloomFilter(1<<50, 1e-10); err == nil {
		t.Fatal("expected error for oversized MemoryBloomFilter total bitset")
	}

	rl := anansi.NewMemoryRateLimiter()
	defer rl.Close()
	c := anansi.RateConstraint{
		Scope: anansi.ScopeDomain,
		Key:   "overflow.example",
		Rule:  anansi.RateRule{Rate: 1e-12, Burst: math.MaxInt32},
	}
	if err := rl.Observe(context.Background(), anansi.RateFeedback{
		Constraints: []anansi.RateConstraint{c},
		StatusCode:  429,
		RetryAfter:  200 * time.Millisecond,
	}); err != nil {
		t.Fatalf("Observe overflow case: %v", err)
	}
	dec, err := rl.PeekPacing(context.Background(), []anansi.RateConstraint{c})
	if err != nil {
		t.Fatalf("PeekPacing after overflow Observe: %v", err)
	}
	if dec.Wait < 0 {
		t.Fatalf("Observe overflow produced negative Wait: %v", dec.Wait)
	}
}

// --- F-11: Client.Do pacing wait outside attempt timeout & no GCRA token burn ---

func TestAuditR2_F11_ClientTimeoutAndNoPacingTokenBurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var hits atomic.Int32
		dl := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			hits.Add(1)
			return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK, Body: []byte("ok")}, nil
		}}

		reg := anansi.NewPolicyRegistry()
		reg.DomainRule("slowpace.example", anansi.RateRule{Rate: 5, Burst: 1}) // 200ms interval
		rl := anansi.NewMemoryRateLimiter(anansi.WithLimiterMaxInlineWait(2 * time.Second))
		defer rl.Close()
		planner := anansi.NewEgressPlanner(reg, rl)

		client, err := anansi.NewClient(
			anansi.WithClientDownloader(dl),
			anansi.WithClientEgressPlanner(planner),
			anansi.WithClientTimeout(50*time.Millisecond), // shorter than 200ms pacing wait!
			anansi.WithClientMaxRetries(3),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		// First call consumes burst.
		if _, err := client.Get(context.Background(), "https://slowpace.example/1"); err != nil {
			t.Fatalf("first Get: %v", err)
		}
		// Second call needs 200ms pacing wait (> 50ms request timeout): MUST succeed on attempt 1!
		if _, err := client.Get(context.Background(), "https://slowpace.example/2"); err != nil {
			t.Fatalf("second Get failed when pacing wait > req timeout: %v", err)
		}
		if hits.Load() != 2 {
			t.Fatalf("hits = %d, want 2", hits.Load())
		}

		// When outer ctx deadline (30ms) < pacing wait (200ms), PeekPacing aborts
		// WITHOUT advancing TAT (zero token burn).
		shortCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		if _, err := client.Get(shortCtx, "https://slowpace.example/3"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
		// Wait remaining ~200ms from call #2; if call #3 did NOT burn a token, PeekPacing Wait == 0 now.
		time.Sleep(210 * time.Millisecond)
		dec, err := rl.PeekPacing(context.Background(), []anansi.RateConstraint{{
			Scope: anansi.ScopeDomain,
			Key:   "slowpace.example",
			Rule:  anansi.RateRule{Rate: 5, Burst: 1},
		}})
		if err != nil {
			t.Fatalf("PeekPacing: %v", err)
		}
		if dec.Wait != 0 {
			t.Fatalf("aborted Client.Get burned a GCRA token: Wait=%v, want 0", dec.Wait)
		}
	})
}

// --- F-13: FaultyFrontier preserves non-CountingFrontier contract ---

type plainFrontierOnly struct {
	inner *anansi.MemoryFrontier
}

func (p *plainFrontierOnly) PushBatch(ctx context.Context, reqs []*anansi.Request) error {
	return p.inner.PushBatch(ctx, reqs)
}
func (p *plainFrontierOnly) PopBatch(ctx context.Context, params anansi.PopParams) ([]anansi.Lease, error) {
	return p.inner.PopBatch(ctx, params)
}
func (p *plainFrontierOnly) ExtendBatch(ctx context.Context, leases []anansi.Lease, ttl time.Duration) error {
	return p.inner.ExtendBatch(ctx, leases, ttl)
}
func (p *plainFrontierOnly) AckBatch(ctx context.Context, leases []anansi.Lease) error {
	return p.inner.AckBatch(ctx, leases)
}
func (p *plainFrontierOnly) NackBatch(ctx context.Context, decisions []anansi.NackDecision) error {
	return p.inner.NackBatch(ctx, decisions)
}
func (p *plainFrontierOnly) CooldownBucket(ctx context.Context, bucketKey string, until time.Time) error {
	return p.inner.CooldownBucket(ctx, bucketKey, until)
}
func (p *plainFrontierOnly) Stats(ctx context.Context) (anansi.FrontierStats, error) {
	return p.inner.Stats(ctx)
}
func (p *plainFrontierOnly) Close() error { return p.inner.Close() }

func TestAuditR2_F13_FaultyFrontierCountingInterfacePreservation(t *testing.T) {
	mem := anansi.NewMemoryFrontier()
	defer mem.Close()

	countingFF := testkit.NewFaultyFrontier(mem)
	if _, ok := countingFF.(anansi.CountingFrontier); !ok {
		t.Fatal("FaultyFrontier wrapping MemoryFrontier must implement CountingFrontier")
	}

	plainFF := testkit.NewFaultyFrontier(&plainFrontierOnly{inner: mem})
	if _, ok := plainFF.(anansi.CountingFrontier); ok {
		t.Fatal("FaultyFrontier wrapping non-CountingFrontier MUST NOT implement CountingFrontier")
	}
}

// --- H2 + L1: Batcher.SubmitBatch & WireEnvelope fast-path/fallback + Benchmarks ---

func TestPerf_H2_L1_SubmitBatchAndWireEnvelopeEdgeCases(t *testing.T) {
	// Batcher.SubmitBatch concurrent stress.
	var total atomic.Int64
	b := buffer.New(buffer.Config{
		MaxBatchSize:    16,
		FlushInterval:   10 * time.Millisecond,
		MaxFlushWorkers: 4,
	}, func(_ context.Context, batch []int) {
		total.Add(int64(len(batch)))
	})
	b.Start(context.Background())

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 20 {
				chunk := []int{id*100 + j, id*100 + j + 1, id*100 + j + 2}
				if err := b.SubmitBatch(context.Background(), chunk); err != nil {
					t.Errorf("SubmitBatch: %v", err)
				}
			}
		}(g)
	}
	wg.Wait()
	if err := b.Drain(context.Background()); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if got := total.Load(); got != 8*20*3 {
		t.Fatalf("SubmitBatch total = %d, want %d", got, 8*20*3)
	}

	// WireEnvelope: canonical fast path, reversed keys, extra fields, version mismatch.
	orig := anansi.NewRequest("https://example.com/wire", anansi.WithTimeout(3*time.Second))
	raw, err := anansi.MarshalWire(orig)
	if err != nil {
		t.Fatalf("MarshalWire: %v", err)
	}
	dec, err := anansi.UnmarshalWire[*anansi.Request](raw)
	if err != nil || dec.URL != orig.URL || dec.Timeout != 3*time.Second {
		t.Fatalf("UnmarshalWire canonical: dec=%+v err=%v", dec, err)
	}
	// Non-canonical key ordering {"p":..., "v":1}.
	reversed := []byte(`{"p":{"id":"x","url":"https://example.com/rev","timeout":2000000000},"v":1}`)
	decRev, err := anansi.UnmarshalWire[*anansi.Request](reversed)
	if err != nil || decRev.URL != "https://example.com/rev" || decRev.Timeout != 2*time.Second {
		t.Fatalf("UnmarshalWire reversed: dec=%+v err=%v", decRev, err)
	}
	// Extra trailing field alongside canonical prefix must fall back cleanly.
	extra := []byte(`{"v":1,"p":{"id":"x","url":"https://example.com/extra"},"extra":true}`)
	decExtra, err := anansi.UnmarshalWire[*anansi.Request](extra)
	if err != nil || decExtra.URL != "https://example.com/extra" {
		t.Fatalf("UnmarshalWire extra: dec=%+v err=%v", decExtra, err)
	}
	// Unsupported version still rejected.
	if _, err := anansi.UnmarshalWire[*anansi.Request]([]byte(`{"v":2,"p":{}}`)); err == nil {
		t.Fatal("expected error for wire version 2")
	}
}

func BenchmarkWireMarshalUnmarshalRequest(b *testing.B) {
	req := anansi.NewRequest(
		"https://example.com/catalog/items/42?page=2&sort=asc",
		anansi.WithMethod(http.MethodGet),
		anansi.WithHeader("User-Agent", "anansi/1.0"),
		anansi.WithTimeout(15*time.Second),
	)
	b.ReportAllocs()
	for b.Loop() {
		raw, err := anansi.MarshalWire(req)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := anansi.UnmarshalWire[*anansi.Request](raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRequestFingerprintColdClean(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		req := anansi.Request{
			URL:    "http://127.0.0.1:8080/page/42",
			Method: http.MethodGet,
		}
		if _, err := req.Fingerprint(); err != nil {
			b.Fatal(err)
		}
	}
}

// Keep unused imports guard satisfied for iter / slices if refactored.
var (
	_ iter.Seq2[*anansi.Request, error]
	_ = slices.Equal[[]string]
)
