package e2e_test

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/ext/selector"
	atls "github.com/ShellMonster/anansi-spider/ext/tls"
	"github.com/ShellMonster/anansi-spider/testkit"
)

type spyDownloader struct {
	inner anansi.Downloader
	calls atomic.Int32
}

func (s *spyDownloader) Download(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
	s.calls.Add(1)
	return s.inner.Download(ctx, attempt)
}

func (s *spyDownloader) Close() error {
	return s.inner.Close()
}

type observeSpyLimiter struct {
	*anansi.MemoryRateLimiter
	observeCalls atomic.Int32
}

func (l *observeSpyLimiter) Observe(ctx context.Context, fb anansi.RateFeedback) error {
	l.observeCalls.Add(1)
	return l.MemoryRateLimiter.Observe(ctx, fb)
}

func TestE2EClientStack_SSRFAndSchemeIsolationAcrossFallback(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	chaos := testkit.NewChaosServer(t)

	sdStrict := anansi.NewSafeDialer(anansi.WithBlockPrivateHostSuffixes(true))
	tlsSpy := &spyDownloader{inner: atls.NewDownloader(
		atls.WithSafeDialer(sdStrict),
		atls.WithRequestTimeout(5*time.Second),
	)}
	httpSpy := &spyDownloader{inner: anansi.NewHTTPDownloader(
		anansi.WithSafeDialer(sdStrict),
		anansi.WithRequestTimeout(5*time.Second),
	)}

	fb, err := anansi.NewFallbackDownloader([]anansi.Downloader{tlsSpy, httpSpy}, anansi.WithCloseFallbacks(true))
	if err != nil {
		t.Fatalf("NewFallbackDownloader: %v", err)
	}
	t.Cleanup(func() { _ = fb.Close() })
	client, err := anansi.NewClient(
		anansi.WithClientDownloader(fb),
		anansi.WithClientMaxRetries(2),
		anansi.WithClientRetryBackoff(10*time.Millisecond),
		anansi.WithClientMiddlewares(anansi.RandomUAMiddleware(anansi.CategoryChrome)),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	ctx := context.Background()
	ssrfTargets := []string{
		"http://127.0.0.1:8080/secret",
		"http://169.254.169.254/latest/meta-data/",
		"http://db.internal/admin",
	}
	for _, rawURL := range ssrfTargets {
		httpBefore := httpSpy.calls.Load()
		resp, dlErr := client.Get(ctx, rawURL)
		if resp != nil {
			_ = resp.Close()
		}
		if !errors.Is(dlErr, anansi.ErrBlockedAddress) {
			t.Fatalf("client.Get(%q) err = %v, want ErrBlockedAddress", rawURL, dlErr)
		}
		if httpSpy.calls.Load() != httpBefore {
			t.Fatalf("FallbackDownloader escalated ErrBlockedAddress for %q to secondary HTTPDownloader", rawURL)
		}
	}

	// TargetIP SSRF override MUST also fail closed on primary with zero fallback escalation.
	httpBefore := httpSpy.calls.Load()
	_, err = fb.Download(ctx, &anansi.Attempt{
		Request:    anansi.NewRequest("http://public.example.com/resource"),
		TargetIP:   "169.254.169.254:80",
		AttemptNum: 1,
	})
	if !errors.Is(err, anansi.ErrBlockedAddress) {
		t.Fatalf("TargetIP SSRF err = %v, want ErrBlockedAddress", err)
	}
	if httpSpy.calls.Load() != httpBefore {
		t.Fatalf("FallbackDownloader escalated TargetIP SSRF to secondary")
	}

	// Non-HTTP(S) scheme (file://) MUST stop at primary without escalating to secondary.
	httpBefore = httpSpy.calls.Load()
	resp, err := client.Get(ctx, "file:///etc/passwd")
	if resp != nil {
		_ = resp.Close()
	}
	if err == nil {
		t.Fatal("expected file:// scheme rejection")
	}
	if httpSpy.calls.Load() != httpBefore {
		t.Fatalf("FallbackDownloader escalated file:// to secondary HTTPDownloader")
	}

	// 3xx redirect from allowed loopback ChaosServer to IMDS MUST fail closed with ErrBlockedAddress
	// and never escalate past primary.
	sdLoop := anansi.NewSafeDialer(
		anansi.WithAllowLoopback(true),
		anansi.WithBlockPrivateHostSuffixes(true),
	)
	tlsLoop := &spyDownloader{inner: atls.NewDownloader(atls.WithSafeDialer(sdLoop), atls.WithRequestTimeout(5*time.Second))}
	httpLoop := &spyDownloader{inner: anansi.NewHTTPDownloader(anansi.WithSafeDialer(sdLoop), anansi.WithRequestTimeout(5*time.Second))}
	fbLoop, err := anansi.NewFallbackDownloader([]anansi.Downloader{tlsLoop, httpLoop}, anansi.WithCloseFallbacks(true))
	if err != nil {
		t.Fatalf("NewFallbackDownloader(loop): %v", err)
	}
	t.Cleanup(func() { _ = fbLoop.Close() })
	clientLoop, err := anansi.NewClient(anansi.WithClientDownloader(fbLoop))
	if err != nil {
		t.Fatalf("NewClient(loop): %v", err)
	}
	t.Cleanup(func() { _ = clientLoop.Close() })

	rResp, rErr := clientLoop.Get(ctx, chaos.URL()+"/redirect-ssrf/imds")
	if rResp != nil {
		_ = rResp.Close()
	}
	if !errors.Is(rErr, anansi.ErrBlockedAddress) {
		t.Fatalf("redirect SSRF err = %v, want ErrBlockedAddress", rErr)
	}
	if httpLoop.calls.Load() != 0 {
		t.Fatalf("redirect SSRF escalated to secondary HTTPDownloader (%d calls)", httpLoop.calls.Load())
	}

	// Verify HTTPDownloader also blocks SSRF directly when primary.
	httpDirect := anansi.NewHTTPDownloader(anansi.WithSafeDialer(sdLoop), anansi.WithRequestTimeout(5*time.Second))
	t.Cleanup(func() { _ = httpDirect.Close() })
	if _, err := httpDirect.Download(ctx, &anansi.Attempt{
		Request:    anansi.NewRequest(chaos.URL() + "/redirect-ssrf/imds"),
		AttemptNum: 1,
	}); !errors.Is(err, anansi.ErrBlockedAddress) {
		t.Fatalf("HTTPDownloader direct redirect SSRF err = %v, want ErrBlockedAddress", err)
	}
	_ = httpDirect.Close()

	_ = clientLoop.Close()
	_ = fbLoop.Close()
	_ = client.Close()
	_ = fb.Close()
	chaos.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

func TestE2EClientStack_ModeFetchCoherenceAndBreakerIsolation(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	chaos := testkit.NewChaosServer(t)

	picker := anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome))

	// 1. ModeFetch header coherence through IdentityMiddleware -> ext/tls -> fallback HTTPDownloader.
	tlsDL := atls.NewDownloader(atls.WithRequestTimeout(5 * time.Second))
	httpDL := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
	defer tlsDL.Close()
	defer httpDL.Close()

	var forcePrimaryFail atomic.Bool
	primary := testkit.NewFaultyDownloader(tlsDL)
	primary.SetOnDownload(func(_ int64, _ *anansi.Attempt) error {
		if forcePrimaryFail.Load() {
			return errors.New("simulated primary tls failure")
		}
		return nil
	})
	secondarySpy := &spyDownloader{inner: httpDL}

	fb, err := anansi.NewFallbackDownloader([]anansi.Downloader{primary, secondarySpy})
	if err != nil {
		t.Fatalf("NewFallbackDownloader: %v", err)
	}
	defer fb.Close()

	breaker := anansi.NewHostBreaker(anansi.WithBreakerBase(2 * time.Second))
	rl := &observeSpyLimiter{MemoryRateLimiter: anansi.NewMemoryRateLimiter()}
	defer rl.Close()
	policy := anansi.NewPolicyRegistry().DefaultRule(anansi.RateRule{Rate: 100, Burst: 50, MaxConcurrency: 10})
	planner := anansi.NewEgressPlanner(policy, rl)

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(fb),
		anansi.WithClientEgressPlanner(planner),
		anansi.WithClientMiddlewares(
			anansi.BreakerMiddleware(breaker),
			anansi.IdentityMiddleware(picker, anansi.WithIdentityMode(anansi.ModeFetch)),
		),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	type echoResp struct {
		ID      string      `json:"id"`
		Headers http.Header `json:"headers"`
	}

	// Primary (ext/tls) with ModeFetch: Sec-Fetch-Mode=cors, Sec-Fetch-Dest=empty, no Upgrade-Insecure-Requests.
	resp1, err := client.Get(context.Background(), chaos.URL()+"/api/item/tls-fetch")
	if err != nil {
		t.Fatalf("ModeFetch via ext/tls failed: %v", err)
	}
	e1, err := resp1.JSON[echoResp]()
	_ = resp1.Close()
	if err != nil {
		t.Fatalf("parse echoResp 1: %v", err)
	}
	if e1.Headers.Get("Sec-Fetch-Mode") != "cors" || e1.Headers.Get("Sec-Fetch-Dest") != "empty" {
		t.Fatalf("ext/tls ModeFetch headers incoherent: %+v", e1.Headers)
	}
	if e1.Headers.Get("Upgrade-Insecure-Requests") != "" {
		t.Fatalf("ext/tls ModeFetch leaked Upgrade-Insecure-Requests: %q", e1.Headers.Get("Upgrade-Insecure-Requests"))
	}

	// Force fallback from ext/tls -> HTTPDownloader and verify ModeFetch coherence holds across fallback!
	forcePrimaryFail.Store(true)
	resp2, err := client.Get(context.Background(), chaos.URL()+"/api/item/http-fetch")
	if err != nil {
		t.Fatalf("ModeFetch fallback to HTTPDownloader failed: %v", err)
	}
	e2, err := resp2.JSON[echoResp]()
	_ = resp2.Close()
	if err != nil {
		t.Fatalf("parse echoResp 2: %v", err)
	}
	if secondarySpy.calls.Load() != 1 {
		t.Fatalf("expected secondary HTTPDownloader fallback call == 1, got %d", secondarySpy.calls.Load())
	}
	if e2.Headers.Get("Sec-Fetch-Mode") != "cors" || e2.Headers.Get("Sec-Fetch-Dest") != "empty" {
		t.Fatalf("HTTPDownloader fallback ModeFetch headers incoherent: %+v", e2.Headers)
	}
	if e2.Headers.Get("Upgrade-Insecure-Requests") != "" {
		t.Fatalf("HTTPDownloader fallback leaked Upgrade-Insecure-Requests: %q", e2.Headers.Get("Upgrade-Insecure-Requests"))
	}

	// 2. WAF 403 trips HostBreaker; subsequent call short-circuits with ErrHostCoolingDown
	// and MUST NOT call FallbackDownloader or poison EgressPlanner.Observe!
	forcePrimaryFail.Store(false)
	chaos.SetWAFOpen(false)
	wafResp, err := client.Get(context.Background(), chaos.URL()+"/waf-403")
	if err != nil {
		t.Fatalf("initial /waf-403 call failed: %v", err)
	}
	if wafResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 from /waf-403, got %d", wafResp.StatusCode)
	}
	_ = wafResp.Close()

	primaryBefore := primary.DownloadCalls()
	secondaryBefore := secondarySpy.calls.Load()
	observeBefore := rl.observeCalls.Load()

	cdResp, cdErr := client.Get(context.Background(), chaos.URL()+"/waf-403")
	if cdResp != nil {
		_ = cdResp.Close()
	}
	if !errors.Is(cdErr, anansi.ErrHostCoolingDown) {
		t.Fatalf("expected ErrHostCoolingDown after WAF 403 trip, got %v", cdErr)
	}
	if primary.DownloadCalls() != primaryBefore || secondarySpy.calls.Load() != secondaryBefore {
		t.Fatalf("ErrHostCoolingDown must short-circuit before FallbackDownloader (primary=%d/%d secondary=%d/%d)",
			primary.DownloadCalls(), primaryBefore, secondarySpy.calls.Load(), secondaryBefore)
	}
	if rl.observeCalls.Load() != observeBefore {
		t.Fatalf("ErrHostCoolingDown poisoned EgressPlanner.Observe (%d -> %d)", observeBefore, rl.observeCalls.Load())
	}

	// Close resources before leak check.
	_ = client.Close()
	_ = fb.Close()
	_ = rl.Close()
	_ = tlsDL.Close()
	_ = httpDL.Close()
	chaos.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

func TestE2EClientStack_AdversarialBodiesAndSelectorParsing(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	chaos := testkit.NewChaosServer(t)

	// 1. Chained encoding bomb, gzip bomb reject & truncate, stalled stream fast Close(), 204/304/empty-gzip.
	dlReject := atls.NewDownloader(atls.WithMaxBodyBytes(4096), atls.WithRequestTimeout(10*time.Second))
	t.Cleanup(func() { _ = dlReject.Close() })
	dlTrunc := atls.NewDownloader(atls.WithMaxBodyBytes(1024), atls.WithTruncateOnMaxBody(true), atls.WithRequestTimeout(10*time.Second))
	t.Cleanup(func() { _ = dlTrunc.Close() })
	cReject, err := anansi.NewClient(anansi.WithClientDownloader(dlReject))
	if err != nil {
		t.Fatalf("NewClient(reject): %v", err)
	}
	t.Cleanup(func() { _ = cReject.Close() })
	cTrunc, err := anansi.NewClient(anansi.WithClientDownloader(dlTrunc))
	if err != nil {
		t.Fatalf("NewClient(trunc): %v", err)
	}
	t.Cleanup(func() { _ = cTrunc.Close() })

	ctx := context.Background()
	if r, err := cReject.Get(ctx, chaos.URL()+"/chained-gzip"); err == nil {
		_ = r.Close()
		t.Fatal("expected /chained-gzip bomb rejection")
	}
	if r, err := cReject.Get(ctx, chaos.URL()+"/gzip-bomb"); !errors.Is(err, anansi.ErrBodyTooLarge) {
		if r != nil {
			_ = r.Close()
		}
		t.Fatalf("/gzip-bomb reject err = %v, want ErrBodyTooLarge", err)
	}
	truncResp, err := cTrunc.Get(ctx, chaos.URL()+"/gzip-bomb")
	if err != nil {
		t.Fatalf("/gzip-bomb truncate err: %v", err)
	}
	if len(truncResp.Body) != 1024 {
		t.Fatalf("/gzip-bomb truncated len = %d, want 1024", len(truncResp.Body))
	}
	_ = truncResp.Close()

	// Stalled stream fast Close() while another goroutine is blocked in Read().
	stalledResp, err := cReject.Get(ctx, chaos.URL()+"/stalled-stream", anansi.CallStreamBody())
	if err != nil {
		t.Fatalf("/stalled-stream: %v", err)
	}
	headBuf := make([]byte, len("first-chunk\n"))
	if _, err := io.ReadFull(stalledResp.BodyStream, headBuf); err != nil {
		t.Fatalf("ReadFull(first-chunk): %v", err)
	}
	var readWG sync.WaitGroup
	readWG.Add(1)
	go func() {
		defer readWG.Done()
		buf := make([]byte, 32)
		_, _ = stalledResp.BodyStream.Read(buf)
	}()
	time.Sleep(25 * time.Millisecond)
	closeStart := time.Now()
	_ = stalledResp.Close()
	if elapsed := time.Since(closeStart); elapsed >= 500*time.Millisecond {
		t.Fatalf("stalled stream Close() took %s, want < 500ms", elapsed)
	}
	readWG.Wait()

	// 204, 304, empty-gzip.
	for _, tc := range []struct {
		path   string
		status int
	}{
		{"/status/204", http.StatusNoContent},
		{"/status/304", http.StatusNotModified},
		{"/empty-gzip", http.StatusOK},
	} {
		r, dlErr := cReject.Get(ctx, chaos.URL()+tc.path)
		if dlErr != nil {
			t.Fatalf("%s failed: %v", tc.path, dlErr)
		}
		if r.StatusCode != tc.status || len(r.Body) != 0 {
			t.Fatalf("%s got status=%d len=%d", tc.path, r.StatusCode, len(r.Body))
		}
		_ = r.Close()
	}

	// 2. Multi-charset adversarial HTML & link rewriting with ext/selector.
	dlLarge := atls.NewDownloader(atls.WithMaxBodyBytes(1<<20), atls.WithRequestTimeout(10*time.Second))
	t.Cleanup(func() { _ = dlLarge.Close() })
	cLarge, err := anansi.NewClient(anansi.WithClientDownloader(dlLarge))
	if err != nil {
		t.Fatalf("NewClient(large): %v", err)
	}
	t.Cleanup(func() { _ = cLarge.Close() })

	// (a) Lying <meta charset="utf-16"> on valid UTF-8 body from ChaosServer.
	lyingResp, err := cLarge.Get(ctx, chaos.URL()+"/lying-utf16")
	if err != nil {
		t.Fatalf("/lying-utf16: %v", err)
	}
	lyingDoc := selector.New(lyingResp)
	if !strings.Contains(lyingDoc.CSS("p").First(), "Hello 世界") {
		t.Fatalf("lying <meta charset=utf-16> decoded wrong: enc=%q text=%q", lyingDoc.Encoding(), lyingDoc.Text())
	}
	_ = lyingResp.Close()

	// (b) True UTF-16LE BOM takes precedence over lying <meta charset="gbk">.
	utf16HTML := `<!DOCTYPE html><html><head><meta charset="gbk"></head><body><p>BOM&nbsp;Wins 世界</p></body></html>`
	u16 := utf16.Encode([]rune(utf16HTML))
	bomBytes := make([]byte, 2+len(u16)*2)
	bomBytes[0], bomBytes[1] = 0xFF, 0xFE // UTF-16LE BOM
	for i, cp := range u16 {
		binary.LittleEndian.PutUint16(bomBytes[2+i*2:], cp)
	}
	bomDoc := selector.NewFromBytes(bomBytes, chaos.URL()+"/bom", http.Header{"Content-Type": {"text/html"}}, selector.WithNormalizeNBSP(true))
	if got := bomDoc.CSS("p").First(); got != "BOM Wins 世界" {
		t.Fatalf("UTF-16LE BOM + WithNormalizeNBSP got %q (enc=%q), want %q", got, bomDoc.Encoding(), "BOM Wins 世界")
	}

	// (c) >16 KiB headerless GBK heuristic sniffing from ChaosServer.
	gbkResp, err := cLarge.Get(ctx, chaos.URL()+"/gbk-large")
	if err != nil {
		t.Fatalf("/gbk-large: %v", err)
	}
	gbkDoc := selector.New(gbkResp)
	if gbkDoc.CSS("title").First() != "测试标题" {
		t.Fatalf("/gbk-large title = %q (enc=%q), want 测试标题", gbkDoc.CSS("title").First(), gbkDoc.Encoding())
	}
	if !strings.Contains(gbkDoc.CSS("p.row").First(), "中文内容测试数据") {
		t.Fatalf("/gbk-large body missing decoded GBK text: %q", gbkDoc.CSS("p.row").First())
	}
	_ = gbkResp.Close()

	// (d) <base href> first-tag HTTP(S) precedence & non-HTTP scheme ignore.
	evilResp, err := cLarge.Get(ctx, chaos.URL()+"/base-href-evil")
	if err != nil {
		t.Fatalf("/base-href-evil: %v", err)
	}
	evilDoc := selector.New(evilResp, selector.WithMakeAbsoluteLinks(true))
	evilLinks := evilDoc.CSS("a").Links()
	if len(evilLinks) != 1 || evilLinks[0] != chaos.URL()+"/passwd" {
		t.Fatalf("/base-href-evil links = %v, want [%s/passwd]", evilLinks, chaos.URL())
	}
	_ = evilResp.Close()

	emptyBaseResp, err := cLarge.Get(ctx, chaos.URL()+"/base-href-empty")
	if err != nil {
		t.Fatalf("/base-href-empty: %v", err)
	}
	emptyBaseDoc := selector.New(emptyBaseResp, selector.WithMakeAbsoluteLinks(true))
	emptyLinks := emptyBaseDoc.CSS("a").Links()
	if len(emptyLinks) != 1 || emptyLinks[0] != chaos.URL()+"/real" {
		t.Fatalf("/base-href-empty links = %v, want [%s/real] (second <base> hijacked!)", emptyLinks, chaos.URL())
	}
	_ = emptyBaseResp.Close()

	// (e) <base href="javascript:alert(1)"> ignored and relative links resolve against page URL.
	jsBaseHTML := []byte(`<!DOCTYPE html><html><head><base href="javascript:alert(1)"><base href="https://evil.invalid/"></head><body><a href="/safe">safe</a></body></html>`)
	jsBaseDoc := selector.NewFromBytes(jsBaseHTML, "https://good.example.com/dir/page", http.Header{"Content-Type": {"text/html"}}, selector.WithMakeAbsoluteLinks(true))
	jsLinks := jsBaseDoc.CSS("a").Links()
	if len(jsLinks) != 1 || jsLinks[0] != "https://good.example.com/safe" {
		t.Fatalf("javascript: <base> links = %v, want [https://good.example.com/safe]", jsLinks)
	}

	_ = cReject.Close()
	_ = cTrunc.Close()
	_ = cLarge.Close()
	_ = dlReject.Close()
	_ = dlTrunc.Close()
	_ = dlLarge.Close()
	chaos.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}
