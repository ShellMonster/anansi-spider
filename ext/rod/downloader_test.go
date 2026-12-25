package rod

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-rod/rod/lib/proto"
)

type fakeSession struct {
	opts             sessionOptions
	navFn            func(ctx context.Context, targetURL string, waitUntil WaitUntil) (navigationResult, error)
	htmlFn           func(ctx context.Context, maxBytes int64, truncate bool) (string, error)
	waitSelectorFn   func(ctx context.Context, selector string, timeout time.Duration) error
	runActionFn      func(ctx context.Context, action RenderAction) error
	enableXHRFn      func(ctx context.Context, patterns []string, maxCount int, maxBytes int64) error
	capturedXHRsFn   func() []CapturedXHR
	screenshotFn     func(ctx context.Context, format string, quality int, fullPage bool, maxBytes int64) ([]byte, error)
	applyStorageFn     func(ctx context.Context, targetURL string, state StorageState) error
	clearStorageInitFn func(ctx context.Context) error
	exportStorageFn    func(ctx context.Context, targetURL string) (*StorageState, error)
	currentURLFn       func(ctx context.Context) string
	closeErr         error
	closeCalls       atomic.Int32
	onClose          func()
}

func (s *fakeSession) Navigate(ctx context.Context, targetURL string, waitUntil WaitUntil) (navigationResult, error) {
	if s.navFn != nil {
		return s.navFn(ctx, targetURL, waitUntil)
	}
	return navigationResult{
		FinalURL:   targetURL,
		StatusCode: http.StatusOK,
		Headers:    http.Header{"Content-Type": {"text/html; charset=utf-8"}},
	}, nil
}

func (s *fakeSession) HTML(ctx context.Context, maxBytes int64, truncate bool) (string, error) {
	if s.htmlFn != nil {
		return s.htmlFn(ctx, maxBytes, truncate)
	}
	return "<html><body>ok</body></html>", nil
}

func (s *fakeSession) WaitSelector(ctx context.Context, selector string, timeout time.Duration) error {
	if s.waitSelectorFn != nil {
		return s.waitSelectorFn(ctx, selector, timeout)
	}
	return nil
}

func (s *fakeSession) RunAction(ctx context.Context, action RenderAction) error {
	if s.runActionFn != nil {
		return s.runActionFn(ctx, action)
	}
	return nil
}

func (s *fakeSession) EnableXHRCapture(ctx context.Context, patterns []string, maxCount int, maxBytes int64) error {
	if s.enableXHRFn != nil {
		return s.enableXHRFn(ctx, patterns, maxCount, maxBytes)
	}
	return nil
}

func (s *fakeSession) CapturedXHRs() []CapturedXHR {
	if s.capturedXHRsFn != nil {
		return s.capturedXHRsFn()
	}
	return nil
}

func (s *fakeSession) CaptureScreenshot(ctx context.Context, format string, quality int, fullPage bool, maxBytes int64) ([]byte, error) {
	if s.screenshotFn != nil {
		return s.screenshotFn(ctx, format, quality, fullPage, maxBytes)
	}
	return nil, nil
}

func (s *fakeSession) ApplyStorageState(ctx context.Context, targetURL string, state StorageState) error {
	if s.applyStorageFn != nil {
		return s.applyStorageFn(ctx, targetURL, state)
	}
	_, _, _, err := prepareStorageStateForTarget(targetURL, state)
	return err
}

func (s *fakeSession) ClearStorageStateInitScript(ctx context.Context) error {
	if s.clearStorageInitFn != nil {
		return s.clearStorageInitFn(ctx)
	}
	return nil
}

func (s *fakeSession) ExportStorageState(ctx context.Context, targetURL string) (*StorageState, error) {
	if s.exportStorageFn != nil {
		return s.exportStorageFn(ctx, targetURL)
	}
	origin, _ := anansi.CanonicalOrigin(targetURL)
	return &StorageState{Origin: origin}, nil
}

func (s *fakeSession) CurrentURL(ctx context.Context) string {
	if s.currentURLFn != nil {
		return s.currentURLFn(ctx)
	}
	return ""
}

func (s *fakeSession) Close(_ context.Context) error {
	if s.closeCalls.Add(1) == 1 && s.onClose != nil {
		s.onClose()
	}
	return s.closeErr
}

type fakeDriver struct {
	id         int
	alive      atomic.Bool
	closeCalls atomic.Int32
	sessionFn  func(ctx context.Context, opts sessionOptions) (pageSession, error)
	closeFn    func(ctx context.Context) error

	mu       sync.Mutex
	sessions []*fakeSession
}

func newFakeDriver(id int, sessionFn func(ctx context.Context, opts sessionOptions) (pageSession, error)) *fakeDriver {
	d := &fakeDriver{
		id:        id,
		sessionFn: sessionFn,
	}
	d.alive.Store(true)
	return d
}

func (d *fakeDriver) NewIncognitoSession(ctx context.Context, opts sessionOptions) (pageSession, error) {
	if d.sessionFn != nil {
		sess, err := d.sessionFn(ctx, opts)
		if err != nil {
			return nil, err
		}
		if fs, ok := sess.(*fakeSession); ok {
			d.mu.Lock()
			d.sessions = append(d.sessions, fs)
			d.mu.Unlock()
		}
		return sess, nil
	}
	fs := &fakeSession{opts: opts}
	d.mu.Lock()
	d.sessions = append(d.sessions, fs)
	d.mu.Unlock()
	return fs, nil
}

func (d *fakeDriver) Alive() bool {
	return d.alive.Load()
}

func (d *fakeDriver) PID() int {
	return 10000 + d.id
}

func (d *fakeDriver) Close(ctx context.Context) error {
	d.alive.Store(false)
	d.closeCalls.Add(1)
	if d.closeFn != nil {
		return d.closeFn(ctx)
	}
	return nil
}

type fakeFactory struct {
	launchCount atomic.Int32
	launchFn    func(ctx context.Context, id int) (browserDriver, error)

	mu      sync.Mutex
	drivers []*fakeDriver
}

func (f *fakeFactory) Launch(ctx context.Context) (browserDriver, error) {
	id := int(f.launchCount.Add(1))
	if f.launchFn != nil {
		drv, err := f.launchFn(ctx, id)
		if err != nil {
			return nil, err
		}
		if fd, ok := drv.(*fakeDriver); ok {
			f.mu.Lock()
			f.drivers = append(f.drivers, fd)
			f.mu.Unlock()
		}
		return drv, nil
	}
	fd := newFakeDriver(id, nil)
	f.mu.Lock()
	f.drivers = append(f.drivers, fd)
	f.mu.Unlock()
	return fd, nil
}

func TestConfigDefaultsAndNormalization(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.PoolSize != defaultPoolSize {
		t.Fatalf("PoolSize = %d, want %d", cfg.PoolSize, defaultPoolSize)
	}
	if cfg.MaxBrowsers != defaultMaxBrowsers {
		t.Fatalf("MaxBrowsers = %d, want %d", cfg.MaxBrowsers, defaultMaxBrowsers)
	}
	if !cfg.Headless {
		t.Fatalf("Headless = false, want true")
	}
	if cfg.WaitUntil != WaitLoad {
		t.Fatalf("WaitUntil = %q, want %q", cfg.WaitUntil, WaitLoad)
	}
	if cfg.MaxBodyBytes != defaultMaxBodyBytes {
		t.Fatalf("MaxBodyBytes = %d, want %d", cfg.MaxBodyBytes, defaultMaxBodyBytes)
	}

	custom := Config{
		PoolSize:             2,
		MaxBrowsers:          10, // should clamp to PoolSize
		MaxUsesPerBrowser:    -5,
		WaitUntil:            "  NETWORKIDLE  ",
		DisableImages:        true,
		BlockedResourceTypes: []ResourceType{ResourceImage, ResourceFont, ResourceFont, ""},
	}
	custom.normalize()

	if custom.MaxBrowsers != 2 {
		t.Fatalf("clamped MaxBrowsers = %d, want 2", custom.MaxBrowsers)
	}
	if custom.MaxUsesPerBrowser != 0 {
		t.Fatalf("normalized MaxUsesPerBrowser = %d, want 0", custom.MaxUsesPerBrowser)
	}
	if custom.WaitUntil != WaitNetworkIdle {
		t.Fatalf("normalized WaitUntil = %q, want %q", custom.WaitUntil, WaitNetworkIdle)
	}
	if len(custom.BlockedResourceTypes) != 2 || custom.BlockedResourceTypes[0] != ResourceImage || custom.BlockedResourceTypes[1] != ResourceFont {
		t.Fatalf("BlockedResourceTypes = %v, want [Image Font]", custom.BlockedResourceTypes)
	}

	fallback := Config{WaitUntil: "unknown-event"}
	fallback.normalize()
	if fallback.WaitUntil != WaitLoad {
		t.Fatalf("unknown WaitUntil = %q, want %q", fallback.WaitUntil, WaitLoad)
	}
}

func TestZeroContextFieldsInStructs(t *testing.T) {
	ctxType := reflect.TypeFor[context.Context]()
	types := []reflect.Type{
		reflect.TypeFor[Config](),
		reflect.TypeFor[RenderDownloader](),
		reflect.TypeFor[browserPool](),
		reflect.TypeFor[pooledBrowser](),
		reflect.TypeFor[rodFactory](),
		reflect.TypeFor[rodBrowserDriver](),
		reflect.TypeFor[rodPageSession](),
		reflect.TypeFor[sessionOptions](),
		reflect.TypeFor[proxyConfig](),
		reflect.TypeFor[devToolsScanner](),
	}
	for _, typ := range types {
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			if f.Type == ctxType || f.Type.Implements(ctxType) {
				t.Fatalf("ADR-05 violation: struct %s stores context.Context in field %s", typ.Name(), f.Name)
			}
		}
	}
}

func TestPrepareRequestHeadersAndCookies(t *testing.T) {
	defaultExtra := http.Header{
		"X-Default":       {"from-default"},
		"X-Override":      {"old"},
		"Accept-Language": {"en-US"},
	}
	reqHeaders := http.Header{
		"User-Agent":        {"AnansiBot/1.0"},
		"X-Override":        {"new-1", "new-2"},
		"Accept-Language":   {"zh-CN,zh;q=0.9"},
		"Cookie":            {"sid=abc123; theme=dark", "lang=en"},
		"Host":              {"ignored.example.com"},
		"Content-Length":    {"42"},
		"Connection":        {"keep-alive"},
		"Transfer-Encoding": {"chunked"},
	}

	ua, lang, extra, cookies := prepareRequestHeaders("FallbackUA/0.1", defaultExtra, reqHeaders, nil)
	if ua != "AnansiBot/1.0" {
		t.Fatalf("ua = %q, want AnansiBot/1.0", ua)
	}
	if lang != "zh-CN,zh;q=0.9" {
		t.Fatalf("acceptLang = %q, want zh-CN,zh;q=0.9", lang)
	}
	if extra["X-Default"] != "from-default" {
		t.Fatalf("extra[X-Default] = %q, want from-default", extra["X-Default"])
	}
	if extra["X-Override"] != "new-1, new-2" {
		t.Fatalf("extra[X-Override] = %q, want 'new-1, new-2'", extra["X-Override"])
	}
	for _, forbidden := range []string{"User-Agent", "Cookie", "Host", "Content-Length", "Connection", "Transfer-Encoding", "Accept-Language"} {
		if _, exists := extra[forbidden]; exists {
			t.Fatalf("forbidden header %q leaked into extra headers: %v", forbidden, extra)
		}
	}
	wantCookies := []cookieSpec{
		{Name: "sid", Value: "abc123"},
		{Name: "theme", Value: "dark"},
		{Name: "lang", Value: "en"},
	}
	if !reflect.DeepEqual(cookies, wantCookies) {
		t.Fatalf("cookies = %+v, want %+v", cookies, wantCookies)
	}

	// Default UA fallback when request has no User-Agent.
	ua2, _, _, cookies2 := prepareRequestHeaders("FallbackUA/0.1", nil, nil, nil)
	if ua2 != "FallbackUA/0.1" {
		t.Fatalf("fallback ua = %q, want FallbackUA/0.1", ua2)
	}
	if len(cookies2) != 0 {
		t.Fatalf("expected no cookies, got %+v", cookies2)
	}
}

func TestResolveProxyConfig(t *testing.T) {
	// Direct when neither attempt proxy nor fallback is provided.
	pc, err := resolveProxyConfig(nil, "", "")
	if err != nil || pc != nil {
		t.Fatalf("direct proxy = (%+v, %v), want (nil, nil)", pc, err)
	}

	// Authenticated attempt proxy with explicit ID.
	pc, err = resolveProxyConfig(&anansi.ProxyEndpoint{
		ID:  "px-01",
		URL: "http://alice:s3cr3t@10.20.30.40:8080",
	}, "http://fallback:9999", "<-loopback>")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if pc.Server != "http://10.20.30.40:8080" {
		t.Fatalf("Server = %q, want http://10.20.30.40:8080 (credentials must be stripped)", pc.Server)
	}
	if pc.Username != "alice" || pc.Password != "s3cr3t" {
		t.Fatalf("creds = (%q, %q), want (alice, s3cr3t)", pc.Username, pc.Password)
	}
	if pc.EgressIP != "px-01" {
		t.Fatalf("EgressIP = %q, want px-01", pc.EgressIP)
	}
	if pc.BypassList != "<-loopback>" {
		t.Fatalf("BypassList = %q, want <-loopback>", pc.BypassList)
	}

	// Fallback proxy without ID uses hostname as EgressIP.
	pc, err = resolveProxyConfig(nil, "socks5://proxy.internal:1080", "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if pc.Server != "socks5://proxy.internal:1080" || pc.EgressIP != "proxy.internal" {
		t.Fatalf("fallback proxy = %+v", pc)
	}

	// Invalid proxy URLs and unsupported schemes.
	for _, bad := range []string{"not-a-url", "://missing", "ftp://127.0.0.1:21", "http://"} {
		if _, err := resolveProxyConfig(&anansi.ProxyEndpoint{URL: bad}, "", ""); err == nil {
			t.Fatalf("expected error for invalid proxy %q", bad)
		}
	}
}

func TestDownloadMaxBodyBytesEnforcement(t *testing.T) {
	largeHTML := "<html><body>" + strings.Repeat("a", 500) + "</body></html>"
	factory := &fakeFactory{
		launchFn: func(_ context.Context, id int) (browserDriver, error) {
			return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
				return &fakeSession{
					opts: opts,
					htmlFn: func(_ context.Context, _ int64, _ bool) (string, error) {
						return largeHTML, nil
					},
				}, nil
			}), nil
		},
	}

	// Default mode: return *anansi.BodyTooLargeError.
	d := NewRenderDownloader(
		withBrowserFactory(factory),
		WithMaxBodyBytes(100),
	)
	defer d.Close()

	_, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/big"),
	})
	if !errors.Is(err, anansi.ErrBodyTooLarge) {
		t.Fatalf("err = %v, want errors.Is(_, anansi.ErrBodyTooLarge)", err)
	}
	var btl *anansi.BodyTooLargeError
	if !errors.As(err, &btl) || btl.Limit != 100 {
		t.Fatalf("expected *BodyTooLargeError{Limit:100}, got %#v", err)
	}

	// Truncate mode: returns truncated HTML of exact length MaxBodyBytes.
	dTrunc := NewRenderDownloader(
		withBrowserFactory(factory),
		WithMaxBodyBytes(100),
		WithTruncateOnMaxBody(true),
	)
	defer dTrunc.Close()

	resp, err := dTrunc.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/big"),
	})
	if err != nil {
		t.Fatalf("truncate Download failed: %v", err)
	}
	if int64(len(resp.Body)) != 100 {
		t.Fatalf("len(Body) = %d, want 100", len(resp.Body))
	}
	if string(resp.Body) != largeHTML[:100] {
		t.Fatalf("truncated body mismatch")
	}
}

func TestPoolConcurrencyLimitAndContextCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			inFlight    atomic.Int32
			maxInFlight atomic.Int32
		)
		gate := make(chan struct{})
		entered := make(chan struct{}, 4)

		factory := &fakeFactory{
			launchFn: func(_ context.Context, id int) (browserDriver, error) {
				return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
					return &fakeSession{
						opts: opts,
						navFn: func(ctx context.Context, targetURL string, _ WaitUntil) (navigationResult, error) {
							cur := inFlight.Add(1)
							for {
								prev := maxInFlight.Load()
								if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
									break
								}
							}
							entered <- struct{}{}
							defer inFlight.Add(-1)
							select {
							case <-gate:
								return navigationResult{FinalURL: targetURL, StatusCode: http.StatusOK}, nil
							case <-ctx.Done():
								return navigationResult{}, ctx.Err()
							}
						},
					}, nil
				}), nil
			},
		}

		d := NewRenderDownloader(
			withBrowserFactory(factory),
			WithPoolSize(2),
			WithMaxBrowsers(1),
		)
		defer d.Close()

		// Start 2 downloads that fill the pool semaphore.
		errCh := make(chan error, 2)
		for i := 0; i < 2; i++ {
			go func() {
				_, err := d.Download(context.Background(), &anansi.Attempt{
					Request: anansi.NewRequest("https://example.com/page"),
				})
				errCh <- err
			}()
		}

		<-entered
		<-entered
		synctest.Wait()

		// 3rd request must block on pool semaphore and fail immediately when ctx cancels.
		ctx3, cancel3 := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel3()
		_, err3 := d.Download(ctx3, &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/blocked"),
		})
		if !errors.Is(err3, context.DeadlineExceeded) {
			t.Fatalf("3rd download err = %v, want context.DeadlineExceeded", err3)
		}

		// Release the 2 in-flight downloads.
		close(gate)
		for i := 0; i < 2; i++ {
			if err := <-errCh; err != nil {
				t.Fatalf("download %d failed: %v", i, err)
			}
		}

		if got := maxInFlight.Load(); got != 2 {
			t.Fatalf("maxInFlight = %d, want 2", got)
		}
		if got := factory.launchCount.Load(); got != 1 {
			t.Fatalf("launchCount = %d, want 1 (shared browser reused across concurrent incognito contexts)", got)
		}
	})
}

func TestSessionClosedOnBothSuccessAndError(t *testing.T) {
	var created []*fakeSession
	var mu sync.Mutex

	failNav := false
	factory := &fakeFactory{
		launchFn: func(_ context.Context, id int) (browserDriver, error) {
			return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
				fs := &fakeSession{
					opts: opts,
					navFn: func(_ context.Context, targetURL string, _ WaitUntil) (navigationResult, error) {
						if failNav {
							return navigationResult{}, errors.New("net::ERR_NAME_NOT_RESOLVED")
						}
						return navigationResult{FinalURL: targetURL, StatusCode: http.StatusOK}, nil
					},
				}
				mu.Lock()
				created = append(created, fs)
				mu.Unlock()
				return fs, nil
			}), nil
		},
	}

	d := NewRenderDownloader(withBrowserFactory(factory))
	defer d.Close()

	if _, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/ok"),
	}); err != nil {
		t.Fatalf("success download failed: %v", err)
	}

	failNav = true
	if _, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/fail"),
	}); err == nil {
		t.Fatalf("expected navigation error")
	}

	if len(created) != 2 {
		t.Fatalf("created sessions = %d, want 2", len(created))
	}
	for i, s := range created {
		if got := s.closeCalls.Load(); got != 1 {
			t.Fatalf("session %d closeCalls = %d, want 1", i, got)
		}
	}
}

func TestBrowserRecyclingAndUnhealthyReplacement(t *testing.T) {
	// Case 1: MaxUsesPerBrowser recycles browser cleanly.
	factory := &fakeFactory{}
	d := NewRenderDownloader(
		withBrowserFactory(factory),
		WithPoolSize(2),
		WithMaxBrowsers(1),
		WithMaxUsesPerBrowser(2),
	)
	defer d.Close()

	for i := 0; i < 3; i++ {
		if _, err := d.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/recycle"),
		}); err != nil {
			t.Fatalf("download %d failed: %v", i, err)
		}
	}

	if got := factory.launchCount.Load(); got != 2 {
		t.Fatalf("launchCount = %d, want 2 after 3 requests with MaxUsesPerBrowser=2", got)
	}
	if factory.drivers[0].closeCalls.Load() != 1 {
		t.Fatalf("retired browser 0 closeCalls = %d, want 1", factory.drivers[0].closeCalls.Load())
	}

	// Case 2: Unhealthy browser is evicted and replaced.
	var failFirst atomic.Bool
	failFirst.Store(true)
	factory2 := &fakeFactory{
		launchFn: func(_ context.Context, id int) (browserDriver, error) {
			return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
				if id == 1 && failFirst.Swap(false) {
					return nil, errors.New("cdp websocket closed")
				}
				return &fakeSession{opts: opts}, nil
			}), nil
		},
	}
	d2 := NewRenderDownloader(withBrowserFactory(factory2), WithPoolSize(2), WithMaxBrowsers(1))
	defer d2.Close()

	if _, err := d2.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/1"),
	}); err == nil {
		t.Fatalf("expected first download to fail on unhealthy browser")
	}
	if _, err := d2.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/2"),
	}); err != nil {
		t.Fatalf("second download after eviction failed: %v", err)
	}
	if got := factory2.launchCount.Load(); got != 2 {
		t.Fatalf("launchCount = %d, want 2 after unhealthy eviction", got)
	}
	if factory2.drivers[0].closeCalls.Load() != 1 {
		t.Fatalf("evicted browser closeCalls = %d, want 1", factory2.drivers[0].closeCalls.Load())
	}
}

func TestCloseIdempotencyAndUnblocksWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		entered := make(chan struct{}, 1)

		factory := &fakeFactory{
			launchFn: func(_ context.Context, id int) (browserDriver, error) {
				return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
					return &fakeSession{
						opts: opts,
						navFn: func(ctx context.Context, targetURL string, _ WaitUntil) (navigationResult, error) {
							entered <- struct{}{}
							select {
							case <-gate:
								return navigationResult{FinalURL: targetURL, StatusCode: http.StatusOK}, nil
							case <-ctx.Done():
								return navigationResult{}, ctx.Err()
							}
						},
					}, nil
				}), nil
			},
		}

		d := NewRenderDownloader(
			withBrowserFactory(factory),
			WithPoolSize(1),
			WithMaxBrowsers(1),
		)

		done1 := make(chan error, 1)
		go func() {
			_, err := d.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest("https://example.com/1"),
			})
			done1 <- err
		}()

		<-entered

		// 2nd caller blocks waiting for the semaphore slot.
		done2 := make(chan error, 1)
		go func() {
			_, err := d.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest("https://example.com/2"),
			})
			done2 <- err
		}()
		synctest.Wait()

		// Close concurrently from multiple goroutines to verify idempotency.
		var closeWG sync.WaitGroup
		for i := 0; i < 4; i++ {
			closeWG.Add(1)
			go func() {
				defer closeWG.Done()
				if err := d.Close(); err != nil {
					t.Errorf("Close returned error: %v", err)
				}
			}()
		}
		closeWG.Wait()

		// Waiter must unblock with ErrClosed immediately.
		if err := <-done2; !errors.Is(err, ErrClosed) {
			t.Fatalf("blocked waiter err = %v, want ErrClosed", err)
		}

		// Subsequent Download must fail with ErrClosed.
		if _, err := d.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/3"),
		}); !errors.Is(err, ErrClosed) {
			t.Fatalf("post-Close Download err = %v, want ErrClosed", err)
		}

		// Unblock in-flight request 1 and verify driver was closed cleanly.
		close(gate)
		<-done1

		if len(factory.drivers) != 1 {
			t.Fatalf("drivers = %d, want 1", len(factory.drivers))
		}
		if got := factory.drivers[0].closeCalls.Load(); got != 1 {
			t.Fatalf("driver closeCalls = %d, want 1", got)
		}
	})
}

func TestRenderWaitAndRequestTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		factory := &fakeFactory{}
		d := NewRenderDownloader(
			withBrowserFactory(factory),
			WithRequestTimeout(10*time.Second),
		)
		defer d.Close()

		// Request with RenderWait succeeds when within Request.Timeout.
		start := time.Now()
		req := anansi.NewRequest(
			"https://example.com/wait",
			anansi.WithRender(true),
			anansi.WithRenderWait(150*time.Millisecond),
			anansi.WithTimeout(500*time.Millisecond),
		)
		resp, err := d.Download(context.Background(), &anansi.Attempt{Request: req})
		if err != nil {
			t.Fatalf("Download with RenderWait failed: %v", err)
		}
		if elapsed := time.Since(start); elapsed < 150*time.Millisecond {
			t.Fatalf("elapsed = %v, want >= 150ms", elapsed)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("StatusCode = %d, want 200", resp.StatusCode)
		}

		// Request whose RenderWait exceeds Request.Timeout aborts with DeadlineExceeded.
		reqTimeout := anansi.NewRequest(
			"https://example.com/timeout",
			anansi.WithRender(true),
			anansi.WithRenderWait(2*time.Second),
			anansi.WithTimeout(100*time.Millisecond),
		)
		_, err = d.Download(context.Background(), &anansi.Attempt{Request: reqTimeout})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want context.DeadlineExceeded", err)
		}
	})
}

func TestSessionOptionsPropagation(t *testing.T) {
	var capturedOpts sessionOptions
	var capturedWait WaitUntil

	factory := &fakeFactory{
		launchFn: func(_ context.Context, id int) (browserDriver, error) {
			return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
				capturedOpts = opts
				return &fakeSession{
					opts: opts,
					navFn: func(_ context.Context, targetURL string, w WaitUntil) (navigationResult, error) {
						capturedWait = w
						return navigationResult{
							FinalURL:   targetURL + "/final",
							StatusCode: http.StatusCreated,
							Headers:    http.Header{"X-Server": {"ok"}},
						}, nil
					},
					htmlFn: func(_ context.Context, _ int64, _ bool) (string, error) {
						return "<html><body>rendered</body></html>", nil
					},
				}, nil
			}), nil
		},
	}

	d := NewRenderDownloader(
		withBrowserFactory(factory),
		WithWaitUntil(WaitNetworkIdle),
		WithDisableImages(true),
		WithStealth(true),
		WithInitScripts("window.__custom = true;"),
		WithUserAgent("DefaultUA/1.0"),
	)
	defer d.Close()

	req := anansi.NewRequest(
		"https://example.com/start",
		anansi.WithHeader("X-Trace", "trace-1"),
		anansi.WithHeader("Cookie", "a=1; b=2"),
	)
	resp, err := d.Download(context.Background(), &anansi.Attempt{
		Request:  req,
		TargetIP: "93.184.216.34",
		Proxy: &anansi.ProxyEndpoint{
			ID:  "proxy-eu-1",
			URL: "http://user:pass@127.0.0.1:8888",
		},
	})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}

	if capturedWait != WaitNetworkIdle {
		t.Fatalf("waitUntil = %q, want %q", capturedWait, WaitNetworkIdle)
	}
	if capturedOpts.UserAgent != "DefaultUA/1.0" {
		t.Fatalf("UserAgent = %q, want DefaultUA/1.0", capturedOpts.UserAgent)
	}
	if capturedOpts.ExtraHeaders["X-Trace"] != "trace-1" {
		t.Fatalf("ExtraHeaders = %+v", capturedOpts.ExtraHeaders)
	}
	if len(capturedOpts.Cookies) != 2 {
		t.Fatalf("Cookies = %+v, want 2", capturedOpts.Cookies)
	}
	if len(capturedOpts.BlockedResources) != 1 || capturedOpts.BlockedResources[0] != ResourceImage {
		t.Fatalf("BlockedResources = %v, want [Image]", capturedOpts.BlockedResources)
	}
	if len(capturedOpts.InitScripts) != 2 || !strings.Contains(capturedOpts.InitScripts[0], "window.chrome") || strings.Contains(capturedOpts.InitScripts[0], "webdriver") || capturedOpts.InitScripts[1] != "window.__custom = true;" {
		t.Fatalf("InitScripts = %+v", capturedOpts.InitScripts)
	}
	if capturedOpts.Proxy == nil || capturedOpts.Proxy.Server != "http://127.0.0.1:8888" || capturedOpts.Proxy.Username != "user" {
		t.Fatalf("Proxy = %+v", capturedOpts.Proxy)
	}

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("StatusCode = %d, want 201", resp.StatusCode)
	}
	if resp.URL != "https://example.com/start/final" {
		t.Fatalf("URL = %q", resp.URL)
	}
	if resp.EgressIP != "proxy-eu-1" {
		t.Fatalf("EgressIP = %q, want proxy-eu-1", resp.EgressIP)
	}
	if resp.TargetIP != "" {
		t.Fatalf("TargetIP = %q, want empty (Chromium does not bind attempt.TargetIP)", resp.TargetIP)
	}
	if resp.Headers.Get("X-Server") != "ok" {
		t.Fatalf("Headers = %v", resp.Headers)
	}
	if resp.Text() != "<html><body>rendered</body></html>" {
		t.Fatalf("Body = %q", resp.Text())
	}
}

func TestDownloadInputValidation(t *testing.T) {
	d := NewRenderDownloader(withBrowserFactory(&fakeFactory{}))
	defer d.Close()

	if _, err := d.Download(context.Background(), nil); err == nil {
		t.Fatalf("expected error for nil attempt")
	}
	if _, err := d.Download(context.Background(), &anansi.Attempt{}); err == nil {
		t.Fatalf("expected error for nil request")
	}
	for _, badURL := range []string{"", "   ", "example.com/no-scheme", "https://"} {
		if _, err := d.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(badURL),
		}); err == nil {
			t.Fatalf("expected error for bad URL %q", badURL)
		}
	}
}

func TestDevToolsScannerAndChromiumArgs(t *testing.T) {
	sc := newDevToolsScanner()
	_, _ = sc.Write([]byte("line 1\nDevTools listen"))
	_, _ = sc.Write([]byte("ing on ws://127.0.0.1:43210/devtools/browser/abc\nline 3\n"))

	select {
	case got := <-sc.wsCh:
		if got != "ws://127.0.0.1:43210/devtools/browser/abc" {
			t.Fatalf("wsURL = %q", got)
		}
	default:
		t.Fatalf("expected wsURL to be extracted")
	}

	if tail := sc.tailString(); !strings.Contains(tail, "line 1") {
		t.Fatalf("tail = %q, want line 1", tail)
	}
	// Post-ready writes must discard immediately without growing buffer or tail.
	if n, err := sc.Write([]byte("post-ready stderr line\n")); err != nil || n != len("post-ready stderr line\n") {
		t.Fatalf("post-ready Write = (%d, %v)", n, err)
	}
	if tail := sc.tailString(); strings.Contains(tail, "post-ready") {
		t.Fatalf("post-ready write should be discarded, tail = %q", tail)
	}

	cfg := DefaultConfig()
	cfg.Stealth = true
	cfg.NoSandbox = true
	cfg.IgnoreCertErrors = true
	cfg.BlockPrivateIPs = true
	cfg.ExtraArgs = []string{"--window-size=1280,720"}
	cfg.normalize()

	args := buildChromiumArgs(cfg, "/tmp/test-profile")
	joined := strings.Join(args, " ")
	for _, want := range []string{
		"--remote-debugging-port=0",
		"--user-data-dir=/tmp/test-profile",
		"--headless=new",
		"--disable-blink-features=AutomationControlled",
		"--no-sandbox",
		"--ignore-certificate-errors",
		"--dns-prefetch-disable",
		"--window-size=1280,720",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("args missing %q: %s", want, joined)
		}
	}
}

func TestSessionCloseErrorEvictsBrowser(t *testing.T) {
	factory := &fakeFactory{
		launchFn: func(_ context.Context, id int) (browserDriver, error) {
			return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
				fs := &fakeSession{opts: opts}
				if id == 1 {
					fs.closeErr = errors.New("rod: dispose browser context timed out")
				}
				return fs, nil
			}), nil
		},
	}

	d := NewRenderDownloader(
		withBrowserFactory(factory),
		WithPoolSize(2),
		WithMaxBrowsers(1),
	)
	defer d.Close()

	// First download returns valid HTML, but sess.Close fails -> browser 1 must be evicted.
	resp1, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/one"),
	})
	if err != nil {
		t.Fatalf("first Download failed unexpectedly: %v", err)
	}
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("resp1.StatusCode = %d, want 200", resp1.StatusCode)
	}
	if len(factory.drivers) != 1 || factory.drivers[0].closeCalls.Load() != 1 {
		t.Fatalf("expected unhealthy browser 1 to be closed on sess.Close error, drivers=%d closeCalls=%d",
			len(factory.drivers), factory.drivers[0].closeCalls.Load())
	}

	// Second download must launch a fresh browser 2 rather than reusing evicted browser 1.
	if _, err := d.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/two"),
	}); err != nil {
		t.Fatalf("second Download failed: %v", err)
	}
	if got := factory.launchCount.Load(); got != 2 {
		t.Fatalf("launchCount = %d, want 2 after sess.Close failure eviction", got)
	}
}

func TestPoolMaxBrowsersCapDuringDrainingAndClosing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			liveBrowsers    atomic.Int32
			maxLiveBrowsers atomic.Int32
		)
		recordLive := func(cur int32) {
			for {
				prev := maxLiveBrowsers.Load()
				if cur <= prev || maxLiveBrowsers.CompareAndSwap(prev, cur) {
					break
				}
			}
		}

		factory := &fakeFactory{
			launchFn: func(_ context.Context, id int) (browserDriver, error) {
				recordLive(liveBrowsers.Add(1))
				drv := newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
					return &fakeSession{
						opts: opts,
						navFn: func(ctx context.Context, targetURL string, _ WaitUntil) (navigationResult, error) {
							if err := anansi.SleepContext(ctx, 20*time.Millisecond); err != nil {
								return navigationResult{}, err
							}
							return navigationResult{FinalURL: targetURL, StatusCode: http.StatusOK}, nil
						},
					}, nil
				})
				drv.closeFn = func(ctx context.Context) error {
					// Simulate slow Chromium teardown while retired browser is closing.
					_ = anansi.SleepContext(ctx, 30*time.Millisecond)
					liveBrowsers.Add(-1)
					return nil
				}
				return drv, nil
			},
		}

		d := NewRenderDownloader(
			withBrowserFactory(factory),
			WithPoolSize(4),
			WithMaxBrowsers(1),
			WithMaxUsesPerBrowser(1),
		)
		defer d.Close()

		const totalRequests = 6
		errCh := make(chan error, totalRequests)
		for i := 0; i < totalRequests; i++ {
			go func() {
				_, err := d.Download(context.Background(), &anansi.Attempt{
					Request: anansi.NewRequest("https://example.com/cap"),
				})
				errCh <- err
			}()
		}

		for i := 0; i < totalRequests; i++ {
			if err := <-errCh; err != nil {
				t.Fatalf("request %d failed: %v", i, err)
			}
		}

		if got := maxLiveBrowsers.Load(); got != 1 {
			t.Fatalf("maxLiveBrowsers = %d, want 1 (MaxBrowsers violated while draining/closing)", got)
		}
		if got := factory.launchCount.Load(); got != totalRequests {
			t.Fatalf("launchCount = %d, want %d", got, totalRequests)
		}
		if got := liveBrowsers.Load(); got != 0 {
			t.Fatalf("liveBrowsers after recycling = %d, want 0", got)
		}

		// Also verify a waiter blocked on a saturated draining browser honors ctx cancellation.
		holdGate := make(chan struct{})
		entered := make(chan struct{}, 1)
		factory2 := &fakeFactory{
			launchFn: func(_ context.Context, id int) (browserDriver, error) {
				drv := newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
					return &fakeSession{
						opts: opts,
						navFn: func(ctx context.Context, targetURL string, _ WaitUntil) (navigationResult, error) {
							entered <- struct{}{}
							select {
							case <-holdGate:
								return navigationResult{FinalURL: targetURL, StatusCode: http.StatusOK}, nil
							case <-ctx.Done():
								return navigationResult{}, ctx.Err()
							}
						},
					}, nil
				})
				return drv, nil
			},
		}
		d2 := NewRenderDownloader(
			withBrowserFactory(factory2),
			WithPoolSize(4),
			WithMaxBrowsers(1),
			WithMaxUsesPerBrowser(1),
		)
		defer d2.Close()

		done1 := make(chan error, 1)
		go func() {
			_, err := d2.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest("https://example.com/hold"),
			})
			done1 <- err
		}()
		<-entered
		synctest.Wait()

		ctx2, cancel2 := context.WithTimeout(context.Background(), 25*time.Millisecond)
		defer cancel2()
		_, err2 := d2.Download(ctx2, &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/wait-canceled"),
		})
		if !errors.Is(err2, context.DeadlineExceeded) {
			t.Fatalf("err2 = %v, want context.DeadlineExceeded", err2)
		}
		if got := factory2.launchCount.Load(); got != 1 {
			t.Fatalf("factory2 launchCount = %d, want 1 while retired browser drains", got)
		}

		close(holdGate)
		if err := <-done1; err != nil {
			t.Fatalf("held download failed: %v", err)
		}
	})
}

func TestAuthChallengeResponse(t *testing.T) {
	proxy := &proxyConfig{
		Server:   "http://127.0.0.1:8080",
		Username: "proxy-user",
		Password: "proxy-secret",
	}

	tests := []struct {
		name      string
		challenge *proto.FetchAuthChallenge
		proxy     *proxyConfig
		attempt   int
		wantResp  proto.FetchAuthChallengeResponseResponse
		wantUser  string
		wantPass  string
	}{
		{
			name: "proxy 407 first attempt provides credentials",
			challenge: &proto.FetchAuthChallenge{
				Source: proto.FetchAuthChallengeSourceProxy,
				Origin: "http://127.0.0.1:8080",
				Scheme: "Basic",
			},
			proxy:    proxy,
			attempt:  1,
			wantResp: proto.FetchAuthChallengeResponseResponseProvideCredentials,
			wantUser: "proxy-user",
			wantPass: "proxy-secret",
		},
		{
			name: "proxy 407 retry cancels auth",
			challenge: &proto.FetchAuthChallenge{
				Source: proto.FetchAuthChallengeSourceProxy,
				Origin: "http://127.0.0.1:8080",
				Scheme: "Basic",
			},
			proxy:    proxy,
			attempt:  2,
			wantResp: proto.FetchAuthChallengeResponseResponseCancelAuth,
		},
		{
			name: "origin server 401 cancels auth without leaking proxy creds",
			challenge: &proto.FetchAuthChallenge{
				Source: proto.FetchAuthChallengeSourceServer,
				Origin: "https://untrusted.example.com",
				Scheme: "Basic",
			},
			proxy:    proxy,
			attempt:  1,
			wantResp: proto.FetchAuthChallengeResponseResponseCancelAuth,
		},
		{
			name:      "nil auth challenge cancels auth",
			challenge: nil,
			proxy:     proxy,
			attempt:   1,
			wantResp:  proto.FetchAuthChallengeResponseResponseCancelAuth,
		},
		{
			name: "empty challenge source cancels auth",
			challenge: &proto.FetchAuthChallenge{
				Source: "",
				Origin: "https://example.com",
			},
			proxy:    proxy,
			attempt:  1,
			wantResp: proto.FetchAuthChallengeResponseResponseCancelAuth,
		},
		{
			name: "nil proxy cancels auth",
			challenge: &proto.FetchAuthChallenge{
				Source: proto.FetchAuthChallengeSourceProxy,
			},
			proxy:    nil,
			attempt:  1,
			wantResp: proto.FetchAuthChallengeResponseResponseCancelAuth,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := authChallengeResponse(tc.challenge, tc.proxy, tc.attempt)
			if got == nil {
				t.Fatalf("got nil response")
			}
			if got.Response != tc.wantResp {
				t.Fatalf("Response = %q, want %q", got.Response, tc.wantResp)
			}
			if got.Username != tc.wantUser || got.Password != tc.wantPass {
				t.Fatalf("creds = (%q, %q), want (%q, %q)", got.Username, got.Password, tc.wantUser, tc.wantPass)
			}
		})
	}
}
