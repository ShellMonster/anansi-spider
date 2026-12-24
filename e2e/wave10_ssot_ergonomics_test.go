package e2e_test

import (
	"context"
	"crypto/tls"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	amongo "github.com/ShellMonster/anansi-spider/ext/mongo"
	arod "github.com/ShellMonster/anansi-spider/ext/rod"
	asql "github.com/ShellMonster/anansi-spider/ext/sql"
	atls "github.com/ShellMonster/anansi-spider/ext/tls"
	"github.com/jackc/pgx/v5/pgconn"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"
)

// -----------------------------------------------------------------------------
// Shared spies & stubs for Wave 10 E2E scenarios
// -----------------------------------------------------------------------------

type wave10SpyProxyPool struct {
	anansi.ProxyPool
	mu      sync.Mutex
	reports []anansi.ProxyOutcome
}

func (p *wave10SpyProxyPool) Report(ctx context.Context, outcome anansi.ProxyOutcome) {
	p.mu.Lock()
	p.reports = append(p.reports, outcome)
	p.mu.Unlock()
	p.ProxyPool.Report(ctx, outcome)
}

func (p *wave10SpyProxyPool) snapshotReports() []anansi.ProxyOutcome {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]anansi.ProxyOutcome, len(p.reports))
	copy(out, p.reports)
	return out
}

type wave10SpyAccountPool struct {
	anansi.AccountPool
	mu       sync.Mutex
	reports  []anansi.AccountOutcome
	releases int
}

func (a *wave10SpyAccountPool) Report(ctx context.Context, outcome anansi.AccountOutcome) error {
	a.mu.Lock()
	a.reports = append(a.reports, outcome)
	a.mu.Unlock()
	return a.AccountPool.Report(ctx, outcome)
}

func (a *wave10SpyAccountPool) Release(ctx context.Context, lease anansi.AccountLease) error {
	a.mu.Lock()
	a.releases++
	a.mu.Unlock()
	return a.AccountPool.Release(ctx, lease)
}

func (a *wave10SpyAccountPool) snapshot() ([]anansi.AccountOutcome, int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	reps := make([]anansi.AccountOutcome, len(a.reports))
	copy(reps, a.reports)
	return reps, a.releases
}

type wave10CooldownStore struct {
	mu      sync.Mutex
	entries map[string]time.Time
	failErr error
}

func newWave10CooldownStore() *wave10CooldownStore {
	return &wave10CooldownStore{entries: make(map[string]time.Time)}
}

func (s *wave10CooldownStore) setFailErr(err error) {
	s.mu.Lock()
	s.failErr = err
	s.mu.Unlock()
}

func (s *wave10CooldownStore) GetCooldown(_ context.Context, host string) (time.Time, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil {
		return time.Time{}, false, s.failErr
	}
	u, ok := s.entries[host]
	return u, ok, nil
}

func (s *wave10CooldownStore) SetCooldown(_ context.Context, host string, until time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil {
		return s.failErr
	}
	s.entries[host] = until
	return nil
}

func (s *wave10CooldownStore) ClearCooldown(_ context.Context, host string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil {
		return s.failErr
	}
	delete(s.entries, host)
	return nil
}

type noopPGExec struct{}

func (noopPGExec) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

type noopSQLExec struct{}

func (noopSQLExec) ExecContext(context.Context, string, ...any) (stdsql.Result, error) {
	return nil, nil
}

// wave10MockMySQLLockConnector implements database/sql/driver.Connector to
// emulate MySQL session-scoped GET_LOCK / IS_USED_LOCK / RELEASE_LOCK for
// TaskCoordinator leader election and fencing E2E tests.
type wave10MockMySQLLockConnector struct {
	mu           sync.Mutex
	nextConnID   int64
	locks        map[string]int64
	droppedConns map[int64]bool
}

func newWave10MockMySQLLockConnector() *wave10MockMySQLLockConnector {
	return &wave10MockMySQLLockConnector{
		locks:        make(map[string]int64),
		droppedConns: make(map[int64]bool),
	}
}

func (c *wave10MockMySQLLockConnector) Connect(context.Context) (driver.Conn, error) {
	c.mu.Lock()
	c.nextConnID++
	id := c.nextConnID
	c.mu.Unlock()
	return &wave10MockMySQLLockConn{srv: c, id: id}, nil
}

func (c *wave10MockMySQLLockConnector) Driver() driver.Driver {
	return wave10MockMySQLLockDriver{srv: c}
}

func (c *wave10MockMySQLLockConnector) dropAllActiveLockSessions() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for name, cid := range c.locks {
		c.droppedConns[cid] = true
		delete(c.locks, name)
	}
}

type wave10MockMySQLLockDriver struct {
	srv *wave10MockMySQLLockConnector
}

func (d wave10MockMySQLLockDriver) Open(string) (driver.Conn, error) {
	return d.srv.Connect(context.Background())
}

type wave10MockMySQLLockConn struct {
	srv    *wave10MockMySQLLockConnector
	id     int64
	closed atomic.Bool
}

func (c *wave10MockMySQLLockConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not implemented")
}

func (c *wave10MockMySQLLockConn) Begin() (driver.Tx, error) {
	return nil, errors.New("not implemented")
}

func (c *wave10MockMySQLLockConn) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	c.srv.mu.Lock()
	for name, holder := range c.srv.locks {
		if holder == c.id {
			delete(c.srv.locks, name)
		}
	}
	c.srv.mu.Unlock()
	return nil
}

func (c *wave10MockMySQLLockConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("expected 1 arg for %q, got %d", query, len(args))
	}
	name, ok := args[0].Value.(string)
	if !ok {
		return nil, fmt.Errorf("expected string lock name, got %T", args[0].Value)
	}

	c.srv.mu.Lock()
	defer c.srv.mu.Unlock()

	if c.srv.droppedConns[c.id] {
		return nil, driver.ErrBadConn
	}

	switch strings.TrimSpace(query) {
	case "SELECT GET_LOCK(?, 0)":
		if holder, exists := c.srv.locks[name]; exists && holder != c.id {
			return &wave10SingleIntRows{val: int64(0)}, nil
		}
		c.srv.locks[name] = c.id
		return &wave10SingleIntRows{val: int64(1)}, nil

	case "SELECT IS_USED_LOCK(?) = CONNECTION_ID()":
		holder, exists := c.srv.locks[name]
		if !exists {
			return &wave10SingleIntRows{val: nil}, nil
		}
		if holder == c.id {
			return &wave10SingleIntRows{val: int64(1)}, nil
		}
		return &wave10SingleIntRows{val: int64(0)}, nil

	case "SELECT RELEASE_LOCK(?)":
		holder, exists := c.srv.locks[name]
		if !exists {
			return &wave10SingleIntRows{val: nil}, nil
		}
		if holder != c.id {
			return &wave10SingleIntRows{val: int64(0)}, nil
		}
		delete(c.srv.locks, name)
		return &wave10SingleIntRows{val: int64(1)}, nil

	default:
		return nil, fmt.Errorf("unexpected query %q", query)
	}
}

type wave10SingleIntRows struct {
	val  any
	done bool
}

func (r *wave10SingleIntRows) Columns() []string { return []string{"res"} }
func (r *wave10SingleIntRows) Close() error      { return nil }
func (r *wave10SingleIntRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.val
	return nil
}

// -----------------------------------------------------------------------------
// Scenario 1: Cross-Downloader Unified Sentinels & Zero Pool Poisoning
// -----------------------------------------------------------------------------

func TestE2EWave10_UnifiedSentinelsAndZeroPoolPoisoning(t *testing.T) {
	ctx := context.Background()

	t.Run("DisallowedContentTypeParityAndZeroPoisoning", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/pdf":
				w.Header().Set("Content-Type", "application/pdf; charset=binary")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "%PDF-1.7")
			case "/no-content":
				w.WriteHeader(http.StatusNoContent)
			case "/not-modified":
				w.WriteHeader(http.StatusNotModified)
			case "/html":
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "<html>ok</html>")
			}
		}))
		t.Cleanup(srv.Close)

		certPool := testCertPool(t, srv)
		proxy := startEphemeralForwardProxy(t, "", "")

		type dlCase struct {
			name    string
			buildDL func(t *testing.T) anansi.Downloader
		}
		cases := []dlCase{
			{
				name: "HTTPDownloader",
				buildDL: func(t *testing.T) anansi.Downloader {
					dl := anansi.NewHTTPDownloader(
						anansi.WithTLSConfig(&tls.Config{RootCAs: certPool, MinVersion: tls.VersionTLS12}),
						anansi.WithAllowedContentTypes("text/html", "application/json"),
						anansi.WithRequestTimeout(5*time.Second),
					)
					t.Cleanup(func() { _ = dl.Close() })
					return dl
				},
			},
			{
				name: "ext_tls",
				buildDL: func(t *testing.T) anansi.Downloader {
					dl := atls.NewDownloader(
						atls.WithRootCAs(certPool),
						atls.WithAllowedContentTypes("text/html", "application/json"),
						atls.WithRequestTimeout(5*time.Second),
					)
					t.Cleanup(func() { _ = dl.Close() })
					return dl
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				primary := tc.buildDL(t)

				// Bodyless 204 & 304 without Content-Type MUST be permitted on both downloaders.
				for _, tcStatus := range []struct {
					path string
					want int
				}{
					{"/no-content", http.StatusNoContent},
					{"/not-modified", http.StatusNotModified},
					{"/html", http.StatusOK},
				} {
					resp, err := primary.Download(ctx, &anansi.Attempt{
						Request: anansi.NewRequest(srv.URL + tcStatus.path),
					})
					if err != nil {
						t.Fatalf("%s %s unexpected err = %v", tc.name, tcStatus.path, err)
					}
					if resp.StatusCode != tcStatus.want {
						t.Fatalf("%s %s status = %d, want %d", tc.name, tcStatus.path, resp.StatusCode, tcStatus.want)
					}
					_ = resp.Close()
				}

				// Client + FallbackDownloader + ProxyPool: zero fallback, zero retry, zero pool poisoning.
				primarySpy := &spyDownloader{inner: primary}
				secondarySpy := &spyDownloader{inner: &stubInlineDownloader{
					fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
						return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK, URL: a.Request.URL, Body: []byte("secondary")}, nil
					},
				}}
				fb, err := anansi.NewFallbackDownloader([]anansi.Downloader{primarySpy, secondarySpy})
				if err != nil {
					t.Fatalf("NewFallbackDownloader: %v", err)
				}
				t.Cleanup(func() { _ = fb.Close() })

				spyProxy := &wave10SpyProxyPool{
					ProxyPool: anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{{ID: "p-1", URL: proxy.URL()}}),
				}
				rl := anansi.NewMemoryRateLimiter()
				t.Cleanup(func() { _ = rl.Close() })
				planner := anansi.NewEgressPlanner(
					anansi.NewPolicyRegistry(),
					rl,
					anansi.WithPlannerProxyPool(spyProxy),
				)

				client, err := anansi.NewClient(
					anansi.WithClientDownloader(fb),
					anansi.WithClientEgressPlanner(planner),
					anansi.WithClientMaxRetries(3),
					anansi.WithClientRetryBackoff(5*time.Millisecond),
				)
				if err != nil {
					t.Fatalf("NewClient: %v", err)
				}
				t.Cleanup(func() { _ = client.Close() })

				_, err = client.Get(ctx, srv.URL+"/pdf")
				if !errors.Is(err, anansi.ErrDisallowedContentType) {
					t.Fatalf("%s Client.Get(/pdf) err = %v, want anansi.ErrDisallowedContentType", tc.name, err)
				}
				if tc.name == "ext_tls" && !errors.Is(err, atls.ErrDisallowedContentType) {
					t.Fatalf("ext_tls err = %v, want atls.ErrDisallowedContentType", err)
				}
				var dctErr *anansi.DisallowedContentTypeError
				if !errors.As(err, &dctErr) {
					t.Fatalf("%s err = %T (%v), want *anansi.DisallowedContentTypeError", tc.name, err, err)
				}
				if primarySpy.calls.Load() != 1 {
					t.Fatalf("%s Client retried ErrDisallowedContentType: primary calls = %d, want 1", tc.name, primarySpy.calls.Load())
				}
				if secondarySpy.calls.Load() != 0 {
					t.Fatalf("%s FallbackDownloader escalated ErrDisallowedContentType: secondary calls = %d, want 0", tc.name, secondarySpy.calls.Load())
				}
				if reps := spyProxy.snapshotReports(); len(reps) != 0 {
					t.Fatalf("%s Client poisoned ProxyPool on ErrDisallowedContentType: %+v", tc.name, reps)
				}

				// Engine + FallbackDownloader + ProxyPool + AccountPool: zero fallback, zero retry, zero pool poisoning.
				engPrimarySpy := &spyDownloader{inner: tc.buildDL(t)}
				engSecondarySpy := &spyDownloader{inner: &stubInlineDownloader{
					fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
						return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK, URL: a.Request.URL}, nil
					},
				}}
				engFB, err := anansi.NewFallbackDownloader([]anansi.Downloader{engPrimarySpy, engSecondarySpy})
				if err != nil {
					t.Fatalf("NewFallbackDownloader(engine): %v", err)
				}
				t.Cleanup(func() { _ = engFB.Close() })

				engSpyProxy := &wave10SpyProxyPool{
					ProxyPool: anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{{ID: "ep-1", URL: proxy.URL()}}),
				}
				engRL := anansi.NewMemoryRateLimiter()
				t.Cleanup(func() { _ = engRL.Close() })
				engPlanner := anansi.NewEgressPlanner(
					anansi.NewPolicyRegistry(),
					engRL,
					anansi.WithPlannerProxyPool(engSpyProxy),
				)
				engSpyAcct := &wave10SpyAccountPool{
					AccountPool: anansi.NewMemoryAccountPool([]anansi.Account{
						{ID: "acct-1", Headers: http.Header{"X-Acct": {"1"}}},
					}),
				}
				dlq := anansi.NewMemoryDeadLetterSink(16)
				spider := &e2eFuncSpider{
					name:  "wave10-ct-" + tc.name,
					seeds: []*anansi.Request{anansi.NewRequest(srv.URL + "/pdf")},
					register: func(r *anansi.Router) {
						r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
							t.Error("parser should not run for disallowed content type")
							return nil
						})
					},
				}

				eng := anansi.NewEngine(
					anansi.WithFrontier(anansi.NewMemoryFrontier()),
					anansi.WithDownloader(engFB),
					anansi.WithEgressPlanner(engPlanner),
					anansi.WithAccountPool(engSpyAcct),
					anansi.WithDeadLetterSink(dlq),
					anansi.WithDefaultMaxRetries(3),
					anansi.WithConcurrency(1),
					anansi.WithPollInterval(5*time.Millisecond),
					anansi.WithShutdownTimeout(2*time.Second),
				)
				runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if err := eng.Run(runCtx, spider); err != nil {
					t.Fatalf("%s Engine.Run: %v", tc.name, err)
				}
				if engPrimarySpy.calls.Load() != 1 {
					t.Fatalf("%s Engine retried ErrDisallowedContentType: primary calls = %d, want 1", tc.name, engPrimarySpy.calls.Load())
				}
				if engSecondarySpy.calls.Load() != 0 {
					t.Fatalf("%s Engine FallbackDownloader escalated: secondary calls = %d, want 0", tc.name, engSecondarySpy.calls.Load())
				}
				if reps := engSpyProxy.snapshotReports(); len(reps) != 0 {
					t.Fatalf("%s Engine poisoned ProxyPool: %+v", tc.name, reps)
				}
				acctReps, releases := engSpyAcct.snapshot()
				if len(acctReps) != 0 || releases != 1 {
					t.Fatalf("%s Engine AccountPool reports=%+v releases=%d, want 0 reports and 1 release", tc.name, acctReps, releases)
				}
				recs, err := dlq.ReadBatch(ctx, 10)
				if err != nil {
					t.Fatalf("dlq.ReadBatch: %v", err)
				}
				if len(recs) != 1 || recs[0].Deliveries != 1 {
					t.Fatalf("%s DeadLetter records = %+v, want 1 record with Deliveries=1", tc.name, recs)
				}
			})
		}
	})

	t.Run("HostNotAllowedParityAcrossAllFourMechanisms", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/ok":
				_, _ = io.WriteString(w, "allowed-ok")
			case "/redirect-bad":
				http.Redirect(w, r, "https://evil.example/steal", http.StatusFound)
			default:
				w.WriteHeader(http.StatusOK)
			}
		}))
		t.Cleanup(srv.Close)

		srvURL, err := url.Parse(srv.URL)
		if err != nil {
			t.Fatalf("parse srv URL: %v", err)
		}
		dialToSrv := func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, srvURL.Host)
		}
		certPool := testCertPool(t, srv)
		proxy := startEphemeralForwardProxy(t, "", "")

		// Verify ext/tls positive + all 3 rejection vectors (initial, case-insensitive Host override, 3xx redirect).
		// Use example.com / *.example.com to match httptest.NewTLSServer's default x509 SANs.
		tlsAllowDL := atls.NewDownloader(
			atls.WithRootCAs(certPool),
			atls.WithDialContext(dialToSrv),
			atls.WithAllowedHosts("example.com", "*.example.com"),
			atls.WithRequestTimeout(5*time.Second),
		)
		t.Cleanup(func() { _ = tlsAllowDL.Close() })

		respOK, err := tlsAllowDL.Download(ctx, &anansi.Attempt{
			Request: anansi.NewRequest("https://api.example.com/ok"),
		})
		if err != nil || string(respOK.Body) != "allowed-ok" {
			t.Fatalf("ext/tls allowed wildcard failed: resp=%v err=%v", respOK, err)
		}
		_ = respOK.Close()

		for _, key := range []string{"Host", "host", "hOsT"} {
			reqOverride := anansi.NewRequest("https://example.com/ok")
			reqOverride.Headers = http.Header{key: []string{"evil.example:443"}}
			if _, err := tlsAllowDL.Download(ctx, &anansi.Attempt{Request: reqOverride}); !errors.Is(err, anansi.ErrHostNotAllowed) {
				t.Fatalf("ext/tls Host override (%q) err = %v, want ErrHostNotAllowed", key, err)
			}
		}
		if _, err := tlsAllowDL.Download(ctx, &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/redirect-bad"),
		}); !errors.Is(err, anansi.ErrHostNotAllowed) {
			t.Fatalf("ext/tls 3xx redirect to disallowed host err = %v, want ErrHostNotAllowed", err)
		}

		// Cross-mechanism parity matrix: AllowedHostsMiddleware, WithHTTPAllowedHosts, ext/tls.WithAllowedHosts, ext/rod.WithAllowedHosts.
		type mechCase struct {
			name           string
			targetURL      string
			expectPrimCall int32
			build          func(t *testing.T) (anansi.Downloader, []anansi.Middleware)
		}
		mechanisms := []mechCase{
			{
				name:           "AllowedHostsMiddleware",
				targetURL:      "https://evil.example/ok",
				expectPrimCall: 0, // Middleware rejects before invoking downloader.
				build: func(t *testing.T) (anansi.Downloader, []anansi.Middleware) {
					dl := &stubInlineDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
						return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK, URL: a.Request.URL}, nil
					}}
					return dl, []anansi.Middleware{anansi.AllowedHostsMiddleware("example.com", "*.example.com")}
				},
			},
			{
				name:           "WithHTTPAllowedHosts",
				targetURL:      "https://evil.example/ok",
				expectPrimCall: 1,
				build: func(t *testing.T) (anansi.Downloader, []anansi.Middleware) {
					dl := anansi.NewHTTPDownloader(
						anansi.WithTLSConfig(&tls.Config{RootCAs: certPool, MinVersion: tls.VersionTLS12}),
						anansi.WithHTTPDialContext(dialToSrv),
						anansi.WithHTTPAllowedHosts("example.com", "*.example.com"),
					)
					t.Cleanup(func() { _ = dl.Close() })
					return dl, nil
				},
			},
			{
				name:           "ext_tls_WithAllowedHosts",
				targetURL:      "https://evil.example/ok",
				expectPrimCall: 1,
				build: func(t *testing.T) (anansi.Downloader, []anansi.Middleware) {
					dl := atls.NewDownloader(
						atls.WithRootCAs(certPool),
						atls.WithDialContext(dialToSrv),
						atls.WithAllowedHosts("example.com", "*.example.com"),
					)
					t.Cleanup(func() { _ = dl.Close() })
					return dl, nil
				},
			},
			{
				name:           "ext_rod_WithAllowedHosts",
				targetURL:      "https://evil.example/ok",
				expectPrimCall: 1,
				build: func(t *testing.T) (anansi.Downloader, []anansi.Middleware) {
					dl := arod.NewRenderDownloader(
						arod.WithAllowedHosts("example.com", "*.example.com"),
					)
					t.Cleanup(func() { _ = dl.Close() })
					return dl, nil
				},
			},
		}

		for _, mc := range mechanisms {
			t.Run(mc.name, func(t *testing.T) {
				// Client check
				rawPrimary, mws := mc.build(t)
				primSpy := &spyDownloader{inner: rawPrimary}
				secSpy := &spyDownloader{inner: &stubInlineDownloader{
					fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
						return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK, URL: a.Request.URL}, nil
					},
				}}
				fb, err := anansi.NewFallbackDownloader([]anansi.Downloader{primSpy, secSpy})
				if err != nil {
					t.Fatalf("NewFallbackDownloader: %v", err)
				}
				t.Cleanup(func() { _ = fb.Close() })

				spyProxy := &wave10SpyProxyPool{
					ProxyPool: anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{{ID: "p-host", URL: proxy.URL()}}),
				}
				rl := anansi.NewMemoryRateLimiter()
				t.Cleanup(func() { _ = rl.Close() })
				planner := anansi.NewEgressPlanner(
					anansi.NewPolicyRegistry(),
					rl,
					anansi.WithPlannerProxyPool(spyProxy),
				)

				client, err := anansi.NewClient(
					anansi.WithClientDownloader(fb),
					anansi.WithClientMiddlewares(mws...),
					anansi.WithClientEgressPlanner(planner),
					anansi.WithClientMaxRetries(3),
					anansi.WithClientRetryBackoff(5*time.Millisecond),
				)
				if err != nil {
					t.Fatalf("NewClient: %v", err)
				}
				t.Cleanup(func() { _ = client.Close() })

				_, err = client.Get(ctx, mc.targetURL)
				if !errors.Is(err, anansi.ErrHostNotAllowed) {
					t.Fatalf("%s Client.Get err = %v, want anansi.ErrHostNotAllowed", mc.name, err)
				}
				if primSpy.calls.Load() != mc.expectPrimCall {
					t.Fatalf("%s Client primary calls = %d, want %d", mc.name, primSpy.calls.Load(), mc.expectPrimCall)
				}
				if secSpy.calls.Load() != 0 {
					t.Fatalf("%s Client FallbackDownloader escalated: secondary calls = %d, want 0", mc.name, secSpy.calls.Load())
				}
				if reps := spyProxy.snapshotReports(); len(reps) != 0 {
					t.Fatalf("%s Client poisoned ProxyPool: %+v", mc.name, reps)
				}

				// Engine check
				engRawPrim, engMWs := mc.build(t)
				engPrimSpy := &spyDownloader{inner: engRawPrim}
				engSecSpy := &spyDownloader{inner: &stubInlineDownloader{
					fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
						return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK, URL: a.Request.URL}, nil
					},
				}}
				engFB, err := anansi.NewFallbackDownloader([]anansi.Downloader{engPrimSpy, engSecSpy})
				if err != nil {
					t.Fatalf("NewFallbackDownloader(engine): %v", err)
				}
				t.Cleanup(func() { _ = engFB.Close() })

				engSpyProxy := &wave10SpyProxyPool{
					ProxyPool: anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{{ID: "ep-host", URL: proxy.URL()}}),
				}
				engRL := anansi.NewMemoryRateLimiter()
				t.Cleanup(func() { _ = engRL.Close() })
				engPlanner := anansi.NewEgressPlanner(
					anansi.NewPolicyRegistry(),
					engRL,
					anansi.WithPlannerProxyPool(engSpyProxy),
				)
				engSpyAcct := &wave10SpyAccountPool{
					AccountPool: anansi.NewMemoryAccountPool([]anansi.Account{{ID: "acct-host"}}),
				}
				dlq := anansi.NewMemoryDeadLetterSink(16)
				spider := &e2eFuncSpider{
					name:  "wave10-host-" + mc.name,
					seeds: []*anansi.Request{anansi.NewRequest(mc.targetURL)},
					register: func(r *anansi.Router) {
						r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
							t.Error("parser should not run for disallowed host")
							return nil
						})
					},
				}
				engOpts := []anansi.Option{
					anansi.WithFrontier(anansi.NewMemoryFrontier()),
					anansi.WithDownloader(engFB),
					anansi.WithEgressPlanner(engPlanner),
					anansi.WithAccountPool(engSpyAcct),
					anansi.WithDeadLetterSink(dlq),
					anansi.WithDefaultMaxRetries(3),
					anansi.WithConcurrency(1),
					anansi.WithPollInterval(5 * time.Millisecond),
					anansi.WithShutdownTimeout(2 * time.Second),
				}
				if len(engMWs) > 0 {
					engOpts = append(engOpts, anansi.WithMiddleware(engMWs...))
				}
				eng := anansi.NewEngine(engOpts...)
				runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if err := eng.Run(runCtx, spider); err != nil {
					t.Fatalf("%s Engine.Run: %v", mc.name, err)
				}
				if engPrimSpy.calls.Load() != mc.expectPrimCall {
					t.Fatalf("%s Engine primary calls = %d, want %d", mc.name, engPrimSpy.calls.Load(), mc.expectPrimCall)
				}
				if engSecSpy.calls.Load() != 0 {
					t.Fatalf("%s Engine FallbackDownloader escalated: secondary calls = %d, want 0", mc.name, engSecSpy.calls.Load())
				}
				if reps := engSpyProxy.snapshotReports(); len(reps) != 0 {
					t.Fatalf("%s Engine poisoned ProxyPool: %+v", mc.name, reps)
				}
				acctReps, releases := engSpyAcct.snapshot()
				if len(acctReps) != 0 || releases != 1 {
					t.Fatalf("%s Engine AccountPool reports=%+v releases=%d, want 0 reports and 1 release", mc.name, acctReps, releases)
				}
				recs, err := dlq.ReadBatch(ctx, 10)
				if err != nil {
					t.Fatalf("dlq.ReadBatch: %v", err)
				}
				if len(recs) != 1 || recs[0].Deliveries != 1 {
					t.Fatalf("%s DeadLetter records = %+v, want 1 record with Deliveries=1", mc.name, recs)
				}
			})
		}
	})

	t.Run("DownloaderClosedParityAcrossAllFourDownloaders", func(t *testing.T) {
		httpDL := anansi.NewHTTPDownloader()
		_ = httpDL.Close()

		fbChild := anansi.NewHTTPDownloader()
		fbDL, err := anansi.NewFallbackDownloader([]anansi.Downloader{fbChild}, anansi.WithCloseFallbacks(true))
		if err != nil {
			t.Fatalf("NewFallbackDownloader: %v", err)
		}
		_ = fbDL.Close()

		tlsDL := atls.NewDownloader()
		_ = tlsDL.Close()

		rodDL := arod.NewRenderDownloader()
		_ = rodDL.Close()

		for _, tc := range []struct {
			name        string
			dl          anansi.Downloader
			extraTarget error
		}{
			{"HTTPDownloader", httpDL, nil},
			{"FallbackDownloader", fbDL, nil},
			{"ext_tls", tlsDL, atls.ErrClosed},
			{"ext_rod", rodDL, arod.ErrClosed},
		} {
			_, err := tc.dl.Download(ctx, &anansi.Attempt{
				Request: anansi.NewRequest("https://example.com/after-close"),
			})
			if !errors.Is(err, anansi.ErrDownloaderClosed) {
				t.Fatalf("%s closed Download err = %v, want anansi.ErrDownloaderClosed", tc.name, err)
			}
			if tc.extraTarget != nil && !errors.Is(err, tc.extraTarget) {
				t.Fatalf("%s closed Download err = %v, want %v", tc.name, err, tc.extraTarget)
			}
		}
	})
}

// -----------------------------------------------------------------------------
// Scenario 2: ext/tls + Client Security & Session Parity E2E
// -----------------------------------------------------------------------------

func TestE2EWave10_TLSClientSecurityAndSessionParity(t *testing.T) {
	ctx := context.Background()

	t.Run("SafeDialerBlocksPrivateIPHostHeaderOverrideWithoutFallback", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "should-not-reach")
		}))
		t.Cleanup(srv.Close)

		srvURL, err := url.Parse(srv.URL)
		if err != nil {
			t.Fatalf("parse srv URL: %v", err)
		}
		dialToSrv := func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, srvURL.Host)
		}

		sd := anansi.NewSafeDialer(anansi.WithBaseDialer(dialToSrv))
		primarySpy := &spyDownloader{inner: atls.NewDownloader(
			atls.WithRootCAs(testCertPool(t, srv)),
			atls.WithSafeDialer(sd),
			atls.WithRequestTimeout(5*time.Second),
		)}
		secondarySpy := &spyDownloader{inner: anansi.NewHTTPDownloader(
			anansi.WithTLSConfig(&tls.Config{RootCAs: testCertPool(t, srv), MinVersion: tls.VersionTLS12}),
			anansi.WithHTTPDialContext(dialToSrv),
		)}
		fb, err := anansi.NewFallbackDownloader([]anansi.Downloader{primarySpy, secondarySpy}, anansi.WithCloseFallbacks(true))
		if err != nil {
			t.Fatalf("NewFallbackDownloader: %v", err)
		}
		t.Cleanup(func() { _ = fb.Close() })

		client, err := anansi.NewClient(
			anansi.WithClientDownloader(fb),
			anansi.WithClientMaxRetries(2),
			anansi.WithClientRetryBackoff(5*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		t.Cleanup(func() { _ = client.Close() })

		for _, tc := range []struct {
			headerKey string
			hostVal   string
		}{
			{"Host", "169.254.169.254"},
			{"host", "127.0.0.1:443"},
			{"hOsT", "10.0.0.1"},
		} {
			beforePrim := primarySpy.calls.Load()
			req := anansi.NewRequest("https://93.184.216.34/ok")
			req.Headers = http.Header{tc.headerKey: []string{tc.hostVal}}
			_, err := client.Do(ctx, req)
			if !errors.Is(err, anansi.ErrBlockedAddress) {
				t.Fatalf("Host override %s=%q err = %v, want anansi.ErrBlockedAddress", tc.headerKey, tc.hostVal, err)
			}
			if primarySpy.calls.Load()-beforePrim != 1 {
				t.Fatalf("Client retried ErrBlockedAddress for %s=%q", tc.headerKey, tc.hostVal)
			}
			if secondarySpy.calls.Load() != 0 {
				t.Fatalf("FallbackDownloader escalated ErrBlockedAddress for %s=%q", tc.headerKey, tc.hostVal)
			}
		}
	})

	t.Run("InvalidProxyURLRedactsCredentials", func(t *testing.T) {
		dl := atls.NewDownloader(atls.WithInsecureSkipVerify(true), atls.WithRequestTimeout(5*time.Second))
		t.Cleanup(func() { _ = dl.Close() })

		client, err := anansi.NewClient(anansi.WithClientDownloader(dl))
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		t.Cleanup(func() { _ = client.Close() })

		badProxies := []string{
			"http://alice:secretpass@bad host:8080",
			"http://alice:secretpass@:badport",
			"http://alice:secretpass@",
		}
		for _, badProxy := range badProxies {
			_, err := client.Get(ctx, "https://example.com/", anansi.CallProxy(badProxy))
			if err == nil {
				t.Fatalf("expected error for invalid proxy %q, got nil", badProxy)
			}
			msg := err.Error()
			if strings.Contains(msg, "secretpass") || strings.Contains(msg, "alice") {
				t.Fatalf("invalid proxy error leaked credentials for %q: %s", badProxy, msg)
			}
		}
	})

	t.Run("CallSessionIDIsolatesCookiesAndStickyIdentityAcrossBothDownloaders", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Echo-UA", r.Header.Get("User-Agent"))
			switch r.URL.Path {
			case "/set":
				v := r.URL.Query().Get("v")
				http.SetCookie(w, &http.Cookie{Name: "sid", Value: v, Path: "/"})
				_, _ = io.WriteString(w, "set:"+v)
			case "/echo":
				c, err := r.Cookie("sid")
				if err != nil {
					_, _ = io.WriteString(w, "none")
					return
				}
				_, _ = io.WriteString(w, c.Value)
			}
		}))
		t.Cleanup(srv.Close)

		certPool := testCertPool(t, srv)
		rawProfiles := anansi.BuiltinProfiles(anansi.CategoryChrome)
		if len(rawProfiles) < 3 {
			t.Fatalf("expected >= 3 Chrome profiles, got %d", len(rawProfiles))
		}
		profiles := make([]anansi.BrowserProfile, 0, 3)
		for i := 0; i < 3; i++ {
			cp := rawProfiles[i].Clone()
			cp.Weight = 1
			profiles = append(profiles, cp)
		}

		for _, tc := range []struct {
			name    string
			buildDL func(t *testing.T) anansi.Downloader
		}{
			{
				name: "HTTPDownloader",
				buildDL: func(t *testing.T) anansi.Downloader {
					dl := anansi.NewHTTPDownloader(
						anansi.WithTLSConfig(&tls.Config{RootCAs: certPool, MinVersion: tls.VersionTLS12}),
						anansi.WithCookies(true),
						anansi.WithRequestTimeout(5*time.Second),
					)
					t.Cleanup(func() { _ = dl.Close() })
					return dl
				},
			},
			{
				name: "ext_tls",
				buildDL: func(t *testing.T) anansi.Downloader {
					dl := atls.NewDownloader(
						atls.WithRootCAs(certPool),
						atls.WithCookies(true),
						atls.WithRequestTimeout(5*time.Second),
					)
					t.Cleanup(func() { _ = dl.Close() })
					return dl
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var pickSeq atomic.Int64
				picker := anansi.NewProfilePicker(
					anansi.WithProfiles(profiles...),
					anansi.WithProfileRand(func(n int) int {
						return int(pickSeq.Add(1)-1) % n
					}),
				)
				client, err := anansi.NewClient(
					anansi.WithClientDownloader(tc.buildDL(t)),
					anansi.WithClientMiddlewares(anansi.IdentityMiddleware(picker)),
				)
				if err != nil {
					t.Fatalf("NewClient: %v", err)
				}
				t.Cleanup(func() { _ = client.Close() })

				setA, err := client.Get(ctx, srv.URL+"/set?v=alpha", anansi.CallSessionID("sess-a"))
				if err != nil {
					t.Fatalf("set sess-a: %v", err)
				}
				uaA := setA.Headers.Get("Echo-UA")
				_ = setA.Close()

				setB, err := client.Get(ctx, srv.URL+"/set?v=beta", anansi.CallSessionID("sess-b"))
				if err != nil {
					t.Fatalf("set sess-b: %v", err)
				}
				uaB := setB.Headers.Get("Echo-UA")
				_ = setB.Close()

				if uaA == "" || uaB == "" || uaA == uaB {
					t.Fatalf("%s expected distinct sticky User-Agents for sess-a vs sess-b: uaA=%q uaB=%q", tc.name, uaA, uaB)
				}

				echoA, err := client.Get(ctx, srv.URL+"/echo", anansi.CallSessionID("sess-a"))
				if err != nil {
					t.Fatalf("echo sess-a: %v", err)
				}
				if string(echoA.Body) != "alpha" {
					t.Fatalf("%s sess-a cookie = %q, want alpha", tc.name, echoA.Body)
				}
				if gotUA := echoA.Headers.Get("Echo-UA"); gotUA != uaA {
					t.Fatalf("%s sess-a sticky UA changed: got %q, want %q", tc.name, gotUA, uaA)
				}
				_ = echoA.Close()

				echoB, err := client.Get(ctx, srv.URL+"/echo", anansi.CallSessionID("sess-b"))
				if err != nil {
					t.Fatalf("echo sess-b: %v", err)
				}
				if string(echoB.Body) != "beta" {
					t.Fatalf("%s sess-b cookie = %q, want beta", tc.name, echoB.Body)
				}
				if gotUA := echoB.Headers.Get("Echo-UA"); gotUA != uaB {
					t.Fatalf("%s sess-b sticky UA changed: got %q, want %q", tc.name, gotUA, uaB)
				}
				_ = echoB.Close()

				echoC, err := client.Get(ctx, srv.URL+"/echo", anansi.CallSessionID("sess-c"))
				if err != nil {
					t.Fatalf("echo sess-c: %v", err)
				}
				if string(echoC.Body) != "none" {
					t.Fatalf("%s sess-c leaked cookie = %q, want none", tc.name, echoC.Body)
				}
				_ = echoC.Close()
			})
		}
	})

	t.Run("ModeTransportOnlyPreservesCallerHeadersWithTLSImpersonation", func(t *testing.T) {
		var (
			mu       sync.Mutex
			seenHdrs http.Header
			sawTLS   bool
		)
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			seenHdrs = r.Header.Clone()
			sawTLS = r.TLS != nil
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"ok":true}`)
		}))
		t.Cleanup(srv.Close)

		dl := atls.NewDownloader(
			atls.WithRootCAs(testCertPool(t, srv)),
			atls.WithApplyProfileHeaders(false),
			atls.WithRequestTimeout(5*time.Second),
		)
		t.Cleanup(func() { _ = dl.Close() })

		var capturedTLSKey string
		inspectProfileMW := func(next anansi.DownloadFunc) anansi.DownloadFunc {
			return func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				if attempt.Profile != nil {
					capturedTLSKey = attempt.Profile.TLSKey
				}
				return next(ctx, attempt)
			}
		}

		picker := anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome))
		client, err := anansi.NewClient(
			anansi.WithClientDownloader(dl),
			anansi.WithClientMiddlewares(
				anansi.IdentityMiddleware(
					picker,
					anansi.WithIdentityMode(anansi.ModeTransportOnly),
					anansi.WithOverwriteHeaders(true),
				),
				inspectProfileMW,
			),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		t.Cleanup(func() { _ = client.Close() })

		resp, err := client.Get(
			ctx,
			srv.URL+"/signed-api",
			anansi.CallHeader("User-Agent", "MySignedSDK/2.0"),
			anansi.CallHeader("Authorization", "Bearer signed-token-123"),
			anansi.CallHeader("X-Custom-Sig", "hmac-sha256-xyz"),
		)
		if err != nil {
			t.Fatalf("Client.Get(ModeTransportOnly): %v", err)
		}
		_ = resp.Close()

		if capturedTLSKey == "" {
			t.Fatal("expected IdentityMiddleware in ModeTransportOnly to populate attempt.Profile.TLSKey for ext/tls")
		}
		if stats := dl.PoolStats(); stats.TLSClientPoolSize < 1 {
			t.Fatalf("expected active ext/tls impersonation client in pool, got %+v", stats)
		}

		mu.Lock()
		hdrs := seenHdrs
		tlsActive := sawTLS
		mu.Unlock()
		if !tlsActive {
			t.Fatal("expected TLS handshake to be active")
		}
		if got := hdrs.Get("User-Agent"); got != "MySignedSDK/2.0" {
			t.Fatalf("User-Agent = %q, want MySignedSDK/2.0", got)
		}
		if got := hdrs.Get("Authorization"); got != "Bearer signed-token-123" {
			t.Fatalf("Authorization = %q, want Bearer signed-token-123", got)
		}
		if got := hdrs.Get("X-Custom-Sig"); got != "hmac-sha256-xyz" {
			t.Fatalf("X-Custom-Sig = %q, want hmac-sha256-xyz", got)
		}
		for _, forbidden := range []string{
			"Sec-Fetch-Dest", "Sec-Fetch-Mode", "Sec-Fetch-Site", "Sec-Fetch-User",
			"Sec-Ch-Ua", "Sec-Ch-Ua-Mobile", "Sec-Ch-Ua-Platform", "Upgrade-Insecure-Requests",
		} {
			if v := hdrs.Get(forbidden); v != "" {
				t.Fatalf("ModeTransportOnly leaked browser header %s=%q", forbidden, v)
			}
		}
	})

	t.Run("BodyStreamJSONHonorsTLSMaxBodyBytes", func(t *testing.T) {
		smallJSON := `{"data":"tiny"}`
		largeJSON := fmt.Sprintf(`{"data":"%s"}`, strings.Repeat("x", 256))
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Path == "/small" {
				_, _ = io.WriteString(w, smallJSON)
				return
			}
			_, _ = io.WriteString(w, largeJSON)
		}))
		t.Cleanup(srv.Close)

		dl := atls.NewDownloader(
			atls.WithRootCAs(testCertPool(t, srv)),
			atls.WithMaxBodyBytes(64),
			atls.WithRequestTimeout(5*time.Second),
		)
		t.Cleanup(func() { _ = dl.Close() })

		client, err := anansi.NewClient(anansi.WithClientDownloader(dl))
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		t.Cleanup(func() { _ = client.Close() })

		type doc struct {
			Data string `json:"data"`
		}

		// Small streaming JSON succeeds within MaxBodyBytes.
		respSmall, err := client.Get(ctx, srv.URL+"/small", anansi.CallStreamBody())
		if err != nil {
			t.Fatalf("small stream get: %v", err)
		}
		defer respSmall.Close()
		if respSmall.MaxJSONBytes() != 64 {
			t.Fatalf("small resp.MaxJSONBytes() = %d, want 64", respSmall.MaxJSONBytes())
		}
		gotDoc, err := respSmall.JSON[doc]()
		if err != nil || gotDoc.Data != "tiny" {
			t.Fatalf("small stream JSON = (%+v, %v), want {Data:tiny}", gotDoc, err)
		}

		// Large streaming JSON fails with *anansi.BodyTooLargeError honoring Limit=64.
		respLarge, err := client.Get(ctx, srv.URL+"/large", anansi.CallStreamBody())
		if err != nil {
			t.Fatalf("large stream get: %v", err)
		}
		defer respLarge.Close()
		if respLarge.MaxJSONBytes() != 64 {
			t.Fatalf("large resp.MaxJSONBytes() = %d, want 64", respLarge.MaxJSONBytes())
		}
		_, err = respLarge.JSON[doc]()
		var btl *anansi.BodyTooLargeError
		if !errors.As(err, &btl) {
			t.Fatalf("large stream JSON err = %v, want *anansi.BodyTooLargeError", err)
		}
		if btl.Limit != 64 {
			t.Fatalf("BodyTooLargeError.Limit = %d, want 64", btl.Limit)
		}
	})
}

// -----------------------------------------------------------------------------
// Scenario 3: Engine Wave 10 Ergonomics E2E
// -----------------------------------------------------------------------------

func TestE2EWave10_EngineErgonomics(t *testing.T) {
	ctx := context.Background()

	t.Run("RandomizedIntervalPacingInRealEngineCrawl", func(t *testing.T) {
		var (
			mu       sync.Mutex
			arrivals []time.Time
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			arrivals = append(arrivals, time.Now())
			mu.Unlock()
			w.Header().Set("Content-Type", "text/plain")
			_, _ = io.WriteString(w, "ok")
		}))
		t.Cleanup(srv.Close)

		parsedURL, err := url.Parse(srv.URL)
		if err != nil {
			t.Fatalf("parse srv URL: %v", err)
		}

		const (
			minInterval = 25 * time.Millisecond
			maxInterval = 55 * time.Millisecond
		)
		var jitterCalls atomic.Int32
		var observedSpan atomic.Int64
		rl := anansi.NewMemoryRateLimiter(
			anansi.WithLimiterMaxInlineWait(250*time.Millisecond),
			anansi.WithJitterFunc(func(span time.Duration) time.Duration {
				observedSpan.Store(int64(span))
				switch jitterCalls.Add(1) % 3 {
				case 1:
					return 0 // min bound (25ms)
				case 2:
					return span // max bound (55ms)
				default:
					return span / 2 // midpoint (40ms)
				}
			}),
		)
		t.Cleanup(func() { _ = rl.Close() })

		reg := anansi.NewPolicyRegistry().DomainRule(parsedURL.Hostname(), anansi.RateRule{
			MinInterval: minInterval,
			MaxInterval: maxInterval,
		})
		planner := anansi.NewEgressPlanner(reg, rl)

		dl := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
		t.Cleanup(func() { _ = dl.Close() })

		var parsed atomic.Int32
		seeds := make([]*anansi.Request, 0, 4)
		for i := 1; i <= 4; i++ {
			seeds = append(seeds, anansi.NewRequest(fmt.Sprintf("%s/item/%d", srv.URL, i)))
		}
		spider := &e2eFuncSpider{
			name:  "wave10-rand-pacing",
			seeds: seeds,
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
					parsed.Add(1)
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithFrontier(anansi.NewMemoryFrontier()),
			anansi.WithDownloader(dl),
			anansi.WithEgressPlanner(planner),
			anansi.WithConcurrency(4),
			anansi.WithPollInterval(5*time.Millisecond),
			anansi.WithShutdownTimeout(2*time.Second),
		)

		runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := eng.Run(runCtx, spider); err != nil {
			t.Fatalf("Engine.Run: %v", err)
		}

		if got := parsed.Load(); got != 4 {
			t.Fatalf("parsed = %d, want 4", got)
		}
		if jitterCalls.Load() < 3 {
			t.Fatalf("expected randomized jitter callback >= 3 times, got %d", jitterCalls.Load())
		}
		if gotSpan := time.Duration(observedSpan.Load()); gotSpan != maxInterval-minInterval {
			t.Fatalf("observed jitter span = %v, want %v", gotSpan, maxInterval-minInterval)
		}

		mu.Lock()
		ts := append([]time.Time(nil), arrivals...)
		mu.Unlock()
		if len(ts) != 4 {
			t.Fatalf("server arrivals = %d, want 4", len(ts))
		}
		// 3 gaps = 25ms + 55ms + 40ms = 120ms total minimum; allow small scheduler slack.
		totalSpan := ts[len(ts)-1].Sub(ts[0])
		if totalSpan < 90*time.Millisecond {
			t.Fatalf("randomized pacing collapsed: total elapsed across 4 requests = %v, want >= 90ms", totalSpan)
		}
	})

	t.Run("HostBreakerSharedCooldownStoreAndErrorFallback", func(t *testing.T) {
		var (
			wafHits atomic.Int32
			okHits  atomic.Int32
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/waf" {
				wafHits.Add(1)
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, "blocked")
				return
			}
			okHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "healthy")
		}))
		t.Cleanup(srv.Close)

		parsedURL, err := url.Parse(srv.URL)
		if err != nil {
			t.Fatalf("parse srv URL: %v", err)
		}
		host := parsedURL.Hostname()
		store := newWave10CooldownStore()

		// Engine A hits /waf -> trips breakerA and persists cooldown in shared CooldownStore.
		breakerA := anansi.NewHostBreaker(
			anansi.WithBreakerBase(30*time.Second),
			anansi.WithBreakerCooldownStore(store),
		)
		dlA := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
		t.Cleanup(func() { _ = dlA.Close() })

		spiderA := &e2eFuncSpider{
			name:  "wave10-breaker-a",
			seeds: []*anansi.Request{anansi.NewRequest(srv.URL + "/waf")},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
					return nil
				})
			},
		}
		engA := anansi.NewEngine(
			anansi.WithFrontier(anansi.NewMemoryFrontier()),
			anansi.WithDownloader(dlA),
			anansi.WithMiddleware(anansi.BreakerMiddleware(breakerA)),
			anansi.WithConcurrency(1),
			anansi.WithPollInterval(5*time.Millisecond),
			anansi.WithShutdownTimeout(2*time.Second),
		)
		runCtxA, cancelA := context.WithTimeout(ctx, 5*time.Second)
		defer cancelA()
		if err := engA.Run(runCtxA, spiderA); err != nil {
			t.Fatalf("Engine A Run: %v", err)
		}
		if wafHits.Load() != 1 {
			t.Fatalf("wafHits = %d, want 1", wafHits.Load())
		}

		// Independent Node B (fresh HostBreaker with empty local cache + same CooldownStore)
		// immediately observes persisted cooldown in BOTH Client B and Engine B!
		var (
			errMu     sync.Mutex
			storeErrs []string
		)
		breakerB := anansi.NewHostBreaker(
			anansi.WithBreakerBase(30*time.Second),
			anansi.WithBreakerCooldownStore(store),
			anansi.WithBreakerOnStoreError(func(op, h string, _ error) {
				errMu.Lock()
				storeErrs = append(storeErrs, op+":"+h)
				errMu.Unlock()
			}),
		)

		dlB := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
		t.Cleanup(func() { _ = dlB.Close() })
		clientB, err := anansi.NewClient(
			anansi.WithClientDownloader(dlB),
			anansi.WithClientMiddlewares(anansi.BreakerMiddleware(breakerB)),
			anansi.WithClientMaxRetries(2),
			anansi.WithClientRetryBackoff(5*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("NewClient(B): %v", err)
		}
		t.Cleanup(func() { _ = clientB.Close() })

		if _, err := clientB.Get(ctx, srv.URL+"/ok"); !errors.Is(err, anansi.ErrHostCoolingDown) {
			t.Fatalf("Client B err = %v, want ErrHostCoolingDown from shared store", err)
		}
		if okHits.Load() != 0 {
			t.Fatalf("Client B hit origin while cooling down via shared store: okHits=%d", okHits.Load())
		}

		// Engine B also shares the persisted cooldown and defers without hitting the origin.
		breakerEngB := anansi.NewHostBreaker(
			anansi.WithBreakerBase(30*time.Second),
			anansi.WithBreakerCooldownStore(store),
		)
		dlEngB := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
		t.Cleanup(func() { _ = dlEngB.Close() })
		var parsedB atomic.Int32
		spiderB := &e2eFuncSpider{
			name:  "wave10-breaker-b",
			seeds: []*anansi.Request{anansi.NewRequest(srv.URL + "/ok")},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
					parsedB.Add(1)
					return nil
				})
			},
		}
		engB := anansi.NewEngine(
			anansi.WithFrontier(anansi.NewMemoryFrontier()),
			anansi.WithDownloader(dlEngB),
			anansi.WithMiddleware(anansi.BreakerMiddleware(breakerEngB)),
			anansi.WithConcurrency(1),
			anansi.WithPollInterval(5*time.Millisecond),
			anansi.WithShutdownTimeout(time.Second),
		)
		runCtxB, cancelB := context.WithTimeout(ctx, 120*time.Millisecond)
		defer cancelB()
		_ = engB.Run(runCtxB, spiderB)
		if okHits.Load() != 0 || parsedB.Load() != 0 {
			t.Fatalf("Engine B hit origin while cooling down: okHits=%d parsedB=%d", okHits.Load(), parsedB.Load())
		}

		// Simulate CooldownStore outage: Client B MUST fall back to its synced local cache
		// and continue enforcing ErrHostCoolingDown while reporting the store error.
		store.setFailErr(errors.New("cooldown store unavailable"))
		if _, err := clientB.Get(ctx, srv.URL+"/ok"); !errors.Is(err, anansi.ErrHostCoolingDown) {
			t.Fatalf("Client B during store outage err = %v, want ErrHostCoolingDown via local cache fallback", err)
		}
		if okHits.Load() != 0 {
			t.Fatalf("Client B hit origin during store outage fallback: okHits=%d", okHits.Load())
		}
		errMu.Lock()
		gotErrs := append([]string(nil), storeErrs...)
		errMu.Unlock()
		if len(gotErrs) == 0 || !strings.HasPrefix(gotErrs[0], "get:"+host) {
			t.Fatalf("expected OnStoreError callback for get:%s, got %v", host, gotErrs)
		}

		// Recover store and clear cooldown via breakerA -> Client B immediately succeeds.
		store.setFailErr(nil)
		breakerA.RecordSuccessContext(ctx, host)
		respOK, err := clientB.Get(ctx, srv.URL+"/ok")
		if err != nil {
			t.Fatalf("Client B after cooldown clear failed: %v", err)
		}
		_ = respOK.Close()
		if okHits.Load() != 1 {
			t.Fatalf("okHits = %d, want 1 after cooldown cleared", okHits.Load())
		}
	})

	t.Run("SQLAndMongoClosedPipelinesAndMySQLLockTaskCoordinator", func(t *testing.T) {
		sampleBatch := &anansi.ItemBatch{
			Table:    "wave10_items",
			Op:       anansi.OpSave,
			Columns:  []string{"id"},
			RowCount: 1,
			Values:   [][]any{{"row-1"}},
		}

		// 1. ext/sql PostgresPipeline closed sentinel
		pgPipe, err := asql.NewPostgresPipeline(noopPGExec{}, asql.PostgresPipelineConfig{})
		if err != nil {
			t.Fatalf("NewPostgresPipeline: %v", err)
		}
		_ = pgPipe.Close()
		if err := pgPipe.WriteBatch(ctx, sampleBatch); !errors.Is(err, anansi.ErrPipelineClosed) || !errors.Is(err, asql.ErrPipelineClosed) {
			t.Fatalf("PostgresPipeline closed err = %v, want anansi.ErrPipelineClosed", err)
		}

		// 2. ext/sql MySQLPipeline closed sentinel
		myPipe, err := asql.NewMySQLPipeline(noopSQLExec{}, asql.MySQLPipelineConfig{})
		if err != nil {
			t.Fatalf("NewMySQLPipeline: %v", err)
		}
		_ = myPipe.Close()
		if err := myPipe.WriteBatch(ctx, sampleBatch); !errors.Is(err, anansi.ErrPipelineClosed) || !errors.Is(err, asql.ErrPipelineClosed) {
			t.Fatalf("MySQLPipeline closed err = %v, want anansi.ErrPipelineClosed", err)
		}

		// 3. ext/mongo MongoPipeline closed sentinel (no live Mongo server required)
		mongoClient, err := mongodrv.Connect(mongoopts.Client().ApplyURI("mongodb://127.0.0.1:27017"))
		if err != nil {
			t.Fatalf("mongo.Connect: %v", err)
		}
		t.Cleanup(func() {
			discCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = mongoClient.Disconnect(discCtx)
		})
		mongoPipe, err := amongo.NewMongoPipeline(mongoClient.Database("wave10_closed_e2e"))
		if err != nil {
			t.Fatalf("NewMongoPipeline: %v", err)
		}
		_ = mongoPipe.Close()
		if err := mongoPipe.WriteBatch(ctx, sampleBatch); !errors.Is(err, anansi.ErrPipelineClosed) || !errors.Is(err, amongo.ErrPipelineClosed) {
			t.Fatalf("MongoPipeline WriteBatch closed err = %v, want anansi.ErrPipelineClosed", err)
		}
		if _, err := mongoPipe.EnsureUniqueIndex(ctx, "wave10_items", []string{"id"}); !errors.Is(err, anansi.ErrPipelineClosed) {
			t.Fatalf("MongoPipeline EnsureUniqueIndex closed err = %v, want anansi.ErrPipelineClosed", err)
		}

		// 4. ext/sql.MySQLDistributedLock wired into anansi.TaskCoordinator (leader election & fencing)
		mockSrv := newWave10MockMySQLLockConnector()
		dbA := stdsql.OpenDB(mockSrv)
		t.Cleanup(func() { _ = dbA.Close() })
		dbB := stdsql.OpenDB(mockSrv)
		t.Cleanup(func() { _ = dbB.Close() })

		lockA, err := asql.NewMySQLDistributedLock(dbA, asql.WithMySQLLockPrefix("wave10:e2e"))
		if err != nil {
			t.Fatalf("NewMySQLDistributedLock(A): %v", err)
		}
		t.Cleanup(func() { _ = lockA.Close() })

		lockB, err := asql.NewMySQLDistributedLock(dbB, asql.WithMySQLLockPrefix("wave10:e2e"))
		if err != nil {
			t.Fatalf("NewMySQLDistributedLock(B): %v", err)
		}
		t.Cleanup(func() { _ = lockB.Close() })

		// Direct fencing token check before coordinator startup.
		directLease, ok, err := lockA.Acquire(ctx, "fence-check", "node-a", 5*time.Second)
		if err != nil || !ok {
			t.Fatalf("direct Acquire = (%+v, %v, %v)", directLease, ok, err)
		}
		if _, okB, errB := lockB.Acquire(ctx, "fence-check", "node-b", 5*time.Second); errB != nil || okB {
			t.Fatalf("contended Acquire by lockB = (%v, %v), want (false, nil)", okB, errB)
		}
		staleLease := directLease
		staleLease.Token = "node-a:stale-token"
		if _, err := lockA.Renew(ctx, staleLease, 5*time.Second); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("stale token Renew err = %v, want anansi.ErrLeaseLost", err)
		}
		if err := lockA.Release(ctx, staleLease); !errors.Is(err, anansi.ErrLeaseLost) {
			t.Fatalf("stale token Release err = %v, want anansi.ErrLeaseLost", err)
		}
		if err := lockA.Release(ctx, directLease); err != nil {
			t.Fatalf("valid Release err = %v", err)
		}

		// Wire lockA & lockB into two competing TaskCoordinators sharing TaskStore & Frontier.
		const spiderName = "wave10-mysql-coord"
		taskStore := newChaosMemTaskStore(
			anansi.SeedTask{ID: "t-1", Spider: spiderName, State: anansi.TaskPending, Payload: []byte("https://example.com/1")},
			anansi.SeedTask{ID: "t-2", Spider: spiderName, State: anansi.TaskPending, Payload: []byte("https://example.com/2")},
		)
		frontier := anansi.NewMemoryFrontier()
		t.Cleanup(func() { _ = frontier.Close() })

		builder := func(task anansi.SeedTask) ([]*anansi.Request, error) {
			return []*anansi.Request{anansi.NewRequest(string(task.Payload))}, nil
		}

		coordA := anansi.NewTaskCoordinator(
			anansi.TaskCoordinatorConfig{
				Spider:          spiderName,
				Owner:           "coord-A",
				LockKey:         "leader:" + spiderName,
				LockTTL:         180 * time.Millisecond,
				PollInterval:    15 * time.Millisecond,
				ReclaimInterval: 50 * time.Millisecond,
				TaskLeaseTTL:    5 * time.Second,
				LowWatermark:    100,
				ClaimBatchSize:  10,
			},
			taskStore,
			frontier,
			lockA,
			builder,
		)
		coordB := anansi.NewTaskCoordinator(
			anansi.TaskCoordinatorConfig{
				Spider:          spiderName,
				Owner:           "coord-B",
				LockKey:         "leader:" + spiderName,
				LockTTL:         180 * time.Millisecond,
				PollInterval:    15 * time.Millisecond,
				ReclaimInterval: 50 * time.Millisecond,
				TaskLeaseTTL:    5 * time.Second,
				LowWatermark:    100,
				ClaimBatchSize:  10,
			},
			taskStore,
			frontier,
			lockB,
			builder,
		)

		ctxA, cancelA := context.WithCancel(ctx)
		defer cancelA()
		ctxB, cancelB := context.WithCancel(ctx)
		defer cancelB()

		doneA := make(chan error, 1)
		go func() { doneA <- coordA.Run(ctxA) }()

		// Wait until coord-A elects itself leader and pumps t-1 and t-2.
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			t1 := taskStore.Snapshot("t-1")
			t2 := taskStore.Snapshot("t-2")
			if t1.State == anansi.TaskRunning && t2.State == anansi.TaskRunning {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if got := taskStore.Snapshot("t-1"); got.State != anansi.TaskRunning || got.LeaseOwner != "coord-A" {
			t.Fatalf("t-1 after coord-A election = %+v, want Running owned by coord-A", got)
		}
		if got := taskStore.Snapshot("t-2"); got.State != anansi.TaskRunning || got.LeaseOwner != "coord-A" {
			t.Fatalf("t-2 after coord-A election = %+v, want Running owned by coord-A", got)
		}

		// Start standby coord-B while coord-A holds the MySQL lock.
		doneB := make(chan error, 1)
		go func() { doneB <- coordB.Run(ctxB) }()

		// Add t-3 while coord-A is still leader -> coord-A (not coord-B) must claim it.
		taskStore.mu.Lock()
		taskStore.tasks["t-3"] = &anansi.SeedTask{
			ID: "t-3", Spider: spiderName, State: anansi.TaskPending, Payload: []byte("https://example.com/3"),
		}
		taskStore.mu.Unlock()

		deadline = time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if taskStore.Snapshot("t-3").State == anansi.TaskRunning {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if got := taskStore.Snapshot("t-3"); got.LeaseOwner != "coord-A" {
			t.Fatalf("t-3 claimed by %q while coord-A held lock, want coord-A", got.LeaseOwner)
		}

		// Simulate MySQL server dropping coord-A's lock session (fencing) and stop coord-A
		// so coord-B cleanly takes over leadership and claims t-4.
		mockSrv.dropAllActiveLockSessions()
		cancelA()
		<-doneA

		taskStore.mu.Lock()
		taskStore.tasks["t-4"] = &anansi.SeedTask{
			ID: "t-4", Spider: spiderName, State: anansi.TaskPending, Payload: []byte("https://example.com/4"),
		}
		taskStore.mu.Unlock()

		deadline = time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if taskStore.Snapshot("t-4").State == anansi.TaskRunning {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if got := taskStore.Snapshot("t-4"); got.State != anansi.TaskRunning || got.LeaseOwner != "coord-B" {
			t.Fatalf("t-4 after failover = %+v, want Running owned by coord-B", got)
		}

		cancelB()
		<-doneB

		stats, err := frontier.Stats(ctx)
		if err != nil {
			t.Fatalf("frontier.Stats: %v", err)
		}
		if stats.Ready != 4 {
			t.Fatalf("frontier Ready = %d, want 4 pumped seed requests", stats.Ready)
		}
	})
}
