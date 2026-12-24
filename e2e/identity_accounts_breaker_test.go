package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	atls "github.com/ShellMonster/anansi-spider/ext/tls"
	"github.com/ShellMonster/anansi-spider/testkit"
)

const (
	e2eChromeJA3  = "771,4865-4866-4867-49195-49199-49196-49200-52393-52392-49171-49172-156-157-47-53,0-23-65281-10-11-35-16-5-13-18-51-45-43-27-17513-21,29-23-24,0"
	e2eChromeH2   = "1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p"
	e2eFirefoxJA3 = "771,4865-4867-4866-49195-49199-49196-49200-49162-49161-49171-49172-156-157-47-53,0-23-65281-10-11-35-16-5-34-51-43-13-45-28-21,29-23-24-25-256-257,0"
	e2eFirefoxH2  = "1:65536;4:131072;5:16384|12517377|3:0:0:201,5:0:0:101,7:0:0:1,9:0:7:1,11:0:3:1,13:0:0:241|m,p,a,s"
)

// TestE2EIdentity_AcceptCHOptInHTTPSOnlyAndStickySession verifies:
// 1. Accept-CH high-entropy Client Hints opt-in works over HTTPS and is strictly
//    suppressed over plain HTTP.
// 2. Session-sticky ProfilePicker keeps identical UA & Sec-CH-UA headers across
//    multi-step pagination on the same (proxyID, host) session while rotating
//    cleanly on distinct sessions or 403 rotation triggers.
func TestE2EIdentity_AcceptCHOptInHTTPSOnlyAndStickySession(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	echoHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/optin":
			w.Header().Set("Accept-CH", "Sec-CH-UA-Full-Version-List, Sec-CH-UA-Platform-Version")
			_, _ = io.WriteString(w, "optin-ok")
		case "/block":
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, "blocked")
		default:
			for _, h := range []string{
				"User-Agent",
				"Sec-Ch-Ua",
				"Sec-Ch-Ua-Platform",
				"Sec-Ch-Ua-Full-Version-List",
				"Sec-Ch-Ua-Platform-Version",
			} {
				w.Header().Set("Echo-"+h, r.Header.Get(h))
			}
			_, _ = io.WriteString(w, "echo-ok")
		}
	})

	httpsSrv := httptest.NewTLSServer(echoHandler)
	t.Cleanup(httpsSrv.Close)
	httpSrv := httptest.NewServer(echoHandler)
	t.Cleanup(httpSrv.Close)

	dl := atls.NewDownloader(
		atls.WithRootCAs(testCertPool(t, httpsSrv)),
		atls.WithRequestTimeout(5*time.Second),
	)
	t.Cleanup(func() { _ = dl.Close() })

	// Deterministic equal-weight Chrome pool so sticky vs rotated profiles are unambiguous.
	var randSeq atomic.Int64
	rawProfiles := anansi.BuiltinProfiles(anansi.CategoryChrome)
	if len(rawProfiles) < 3 {
		t.Fatalf("expected >=3 built-in Chrome profiles, got %d", len(rawProfiles))
	}
	profiles := make([]anansi.BrowserProfile, 0, len(rawProfiles))
	for _, p := range rawProfiles {
		cp := p.Clone()
		cp.Weight = 1
		profiles = append(profiles, cp)
	}
	picker := anansi.NewProfilePicker(
		anansi.WithProfiles(profiles...),
		anansi.WithProfileRand(func(n int) int {
			return int(randSeq.Add(1)-1) % n
		}),
	)
	chCache := anansi.NewAcceptCHCache()
	chain := anansi.Chain(dl.Download, anansi.IdentityMiddleware(picker, anansi.WithAcceptCHCache(chCache)))
	ctx := context.Background()

	// 1. HTTPS Accept-CH opt-in: before /optin, high-entropy hints are absent; after /optin, sent!
	preResp, err := chain(ctx, &anansi.Attempt{Request: anansi.NewRequest(httpsSrv.URL + "/page/1")})
	if err != nil {
		t.Fatalf("HTTPS pre-optin failed: %v", err)
	}
	if got := preResp.Headers.Get("Echo-Sec-Ch-Ua-Full-Version-List"); got != "" {
		t.Fatalf("expected no high-entropy hint before Accept-CH opt-in, got %q", got)
	}
	firstUA := preResp.Headers.Get("Echo-User-Agent")
	firstCH := preResp.Headers.Get("Echo-Sec-Ch-Ua")
	_ = preResp.Close()

	optResp, err := chain(ctx, &anansi.Attempt{Request: anansi.NewRequest(httpsSrv.URL + "/optin")})
	if err != nil {
		t.Fatalf("HTTPS /optin failed: %v", err)
	}
	_ = optResp.Close()

	// Subsequent pagination steps on the same session keep identical UA/Sec-Ch-Ua AND send high-entropy hints.
	for page := 2; page <= 4; page++ {
		resp, pErr := chain(ctx, &anansi.Attempt{
			Request: anansi.NewRequest(fmt.Sprintf("%s/page/%d", httpsSrv.URL, page)),
		})
		if pErr != nil {
			t.Fatalf("HTTPS /page/%d failed: %v", page, pErr)
		}
		if got := resp.Headers.Get("Echo-User-Agent"); got != firstUA {
			t.Fatalf("sticky pagination page %d changed UA: got %q, want %q", page, got, firstUA)
		}
		if got := resp.Headers.Get("Echo-Sec-Ch-Ua"); got != firstCH {
			t.Fatalf("sticky pagination page %d changed Sec-Ch-Ua: got %q, want %q", page, got, firstCH)
		}
		if got := resp.Headers.Get("Echo-Sec-Ch-Ua-Full-Version-List"); got == "" {
			t.Fatalf("HTTPS page %d missing opted-in Sec-CH-UA-Full-Version-List", page)
		}
		if got := resp.Headers.Get("Echo-Sec-Ch-Ua-Platform-Version"); got == "" {
			t.Fatalf("HTTPS page %d missing opted-in Sec-CH-UA-Platform-Version", page)
		}
		_ = resp.Close()
	}

	// 2. Plain HTTP MUST strictly suppress Accept-CH high-entropy hints even after /optin!
	httpOpt, err := chain(ctx, &anansi.Attempt{Request: anansi.NewRequest(httpSrv.URL + "/optin")})
	if err != nil {
		t.Fatalf("HTTP /optin failed: %v", err)
	}
	_ = httpOpt.Close()

	httpPage, err := chain(ctx, &anansi.Attempt{Request: anansi.NewRequest(httpSrv.URL + "/page/1")})
	if err != nil {
		t.Fatalf("HTTP /page/1 failed: %v", err)
	}
	if got := httpPage.Headers.Get("Echo-Sec-Ch-Ua-Full-Version-List"); got != "" {
		t.Fatalf("plain HTTP leaked high-entropy Sec-CH-UA-Full-Version-List=%q", got)
	}
	if got := httpPage.Headers.Get("Echo-Sec-Ch-Ua-Platform-Version"); got != "" {
		t.Fatalf("plain HTTP leaked high-entropy Sec-CH-UA-Platform-Version=%q", got)
	}
	_ = httpPage.Close()

	// 3. Session stickiness per proxyID + automatic rotation on 403 block.
	p1 := startEphemeralForwardProxy(t, "", "")
	p2 := startEphemeralForwardProxy(t, "", "")
	sessAProxy := &anansi.ProxyEndpoint{ID: "session-A", URL: p1.URL()}
	sessBProxy := &anansi.ProxyEndpoint{ID: "session-B", URL: p2.URL()}

	respA1, err := chain(ctx, &anansi.Attempt{Request: anansi.NewRequest(httpSrv.URL + "/s1"), Proxy: sessAProxy})
	if err != nil {
		t.Fatalf("session-A step 1 failed: %v", err)
	}
	uaA1 := respA1.Headers.Get("Echo-User-Agent")
	_ = respA1.Close()

	respA2, err := chain(ctx, &anansi.Attempt{Request: anansi.NewRequest(httpSrv.URL + "/s2"), Proxy: sessAProxy})
	if err != nil {
		t.Fatalf("session-A step 2 failed: %v", err)
	}
	if got := respA2.Headers.Get("Echo-User-Agent"); got != uaA1 {
		t.Fatalf("session-A step 2 drifted UA: got %q, want %q", got, uaA1)
	}
	_ = respA2.Close()

	// Distinct session-B gets a different profile from the deterministic sequence.
	respB1, err := chain(ctx, &anansi.Attempt{Request: anansi.NewRequest(httpSrv.URL + "/s1"), Proxy: sessBProxy})
	if err != nil {
		t.Fatalf("session-B step 1 failed: %v", err)
	}
	uaB1 := respB1.Headers.Get("Echo-User-Agent")
	_ = respB1.Close()
	if uaB1 == uaA1 {
		t.Fatalf("distinct sessions session-A and session-B unexpectedly selected identical UA %q", uaB1)
	}

	// 403 on session-A triggers automatic Rotate -> next request on session-A gets a fresh UA.
	blockResp, err := chain(ctx, &anansi.Attempt{Request: anansi.NewRequest(httpSrv.URL + "/block"), Proxy: sessAProxy})
	if err != nil || blockResp.StatusCode != http.StatusForbidden {
		t.Fatalf("session-A /block failed: resp=%v err=%v", blockResp, err)
	}
	_ = blockResp.Close()

	respA3, err := chain(ctx, &anansi.Attempt{Request: anansi.NewRequest(httpSrv.URL + "/s3"), Proxy: sessAProxy})
	if err != nil {
		t.Fatalf("session-A post-403 failed: %v", err)
	}
	uaA3 := respA3.Headers.Get("Echo-User-Agent")
	_ = respA3.Close()
	if uaA3 == uaA1 {
		t.Fatalf("session-A did not rotate profile after 403 block (remained %q)", uaA3)
	}

	p2.Close()
	p1.Close()
	_ = dl.Close()
	httpSrv.Close()
	httpsSrv.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// TestE2EIdentity_AccountPoolContentionQuotaCooldownAndRelogin verifies
// concurrent exclusive lease contention, daily quota exhaustion, per-host
// cooldown, and relogin failure exponential backoff + recovery.
func TestE2EIdentity_AccountPoolContentionQuotaCooldownAndRelogin(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	var (
		clockMu sync.Mutex
		now     = time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC)
	)
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	var reloginAttempts atomic.Int32
	ap := anansi.NewMemoryAccountPool(
		[]anansi.Account{
			{
				ID:           "acct-single",
				ExclusiveTTL: 5 * time.Second,
				MaxDailyUses: 4,
				Cookies:      []*http.Cookie{{Name: "sid", Value: "v1"}},
				Headers:      http.Header{"X-Acct-Token": {"tok-v1"}},
			},
		},
		anansi.WithAccountClock(clock),
		anansi.WithAccountRelogin(func(_ context.Context, acct anansi.Account) (anansi.Account, error) {
			attempt := reloginAttempts.Add(1)
			if attempt <= 2 {
				return anansi.Account{}, fmt.Errorf("idp transient failure #%d", attempt)
			}
			refreshed := acct.Clone()
			refreshed.Cookies = []*http.Cookie{{Name: "sid", Value: "v2-recovered"}}
			refreshed.Headers = http.Header{"X-Acct-Token": {"tok-v2"}}
			return refreshed, nil
		}),
	)
	t.Cleanup(func() { _ = ap.Close() })

	ctx := context.Background()

	// 1. Concurrent exclusive lease contention: 16 goroutines race for 1 exclusive account.
	var (
		wg            sync.WaitGroup
		winners       atomic.Int32
		contended     atomic.Int32
		leaseMu       sync.Mutex
		winningLease  anansi.AccountLease
		startGate     = make(chan struct{})
	)
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startGate
			lease, err := ap.Acquire(ctx, "shop.example.com")
			if err == nil {
				winners.Add(1)
				leaseMu.Lock()
				winningLease = lease
				leaseMu.Unlock()
				return
			}
			if errors.Is(err, anansi.ErrNoAvailableAccount) {
				if wait, ok := anansi.RetryAfter(err); ok && wait > 0 {
					contended.Add(1)
				}
			}
		}()
	}
	close(startGate)
	wg.Wait()

	if winners.Load() != 1 || contended.Load() != 15 {
		t.Fatalf("exclusive contention: winners=%d contended=%d, want 1 and 15", winners.Load(), contended.Load())
	}
	if err := ap.Release(ctx, winningLease); err != nil {
		t.Fatalf("Release winningLease: %v", err)
	}

	// 2. Per-host cooldown blocks shop.example.com while allowing other.example.com.
	if err := ap.Report(ctx, anansi.AccountOutcome{
		AccountID: "acct-single",
		Host:      "shop.example.com",
		Cooldown:  30 * time.Second,
	}); err != nil {
		t.Fatalf("Report host cooldown: %v", err)
	}
	if _, err := ap.Acquire(ctx, "shop.example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected ErrNoAvailableAccount on cooled host, got %v", err)
	}
	otherLease, err := ap.Acquire(ctx, "other.example.com")
	if err != nil {
		t.Fatalf("Acquire on non-cooled host failed: %v", err)
	}
	_ = ap.Release(ctx, otherLease)

	advance(31 * time.Second)

	// 3. Relogin failure exponential backoff (5s -> 10s) and eventual recovery on attempt #3.
	// Report(NeedRelogin) invokes ReloginFunc synchronously, returning the error and setting backoff.
	err = ap.Report(ctx, anansi.AccountOutcome{
		AccountID:   "acct-single",
		Host:        "shop.example.com",
		StatusCode:  http.StatusUnauthorized,
		NeedRelogin: true,
	})
	if err == nil || !strings.Contains(err.Error(), "idp transient failure #1") {
		t.Fatalf("Report NeedRelogin #1 err = %v, want idp transient failure #1", err)
	}

	// After failure #1 -> 5s backoff enforced on Acquire.
	_, err = ap.Acquire(ctx, "shop.example.com")
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 5*time.Second {
		t.Fatalf("relogin failure #1 RetryAfter = (%v, %v), want (5s, true)", wait, ok)
	}
	// Advancing 4s stays in backoff without invoking ReloginFunc again.
	advance(4 * time.Second)
	if _, err := ap.Acquire(ctx, "shop.example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected backoff hold at +4s, got %v", err)
	}
	if reloginAttempts.Load() != 1 {
		t.Fatalf("ReloginFunc called %d times during backoff, want 1", reloginAttempts.Load())
	}

	// Attempt #2 at +5s fails -> 10s exponential backoff.
	advance(1 * time.Second)
	err = ap.Report(ctx, anansi.AccountOutcome{
		AccountID:   "acct-single",
		Host:        "shop.example.com",
		StatusCode:  http.StatusUnauthorized,
		NeedRelogin: true,
	})
	if err == nil || !strings.Contains(err.Error(), "idp transient failure #2") {
		t.Fatalf("Report NeedRelogin #2 err = %v, want idp transient failure #2", err)
	}
	_, err = ap.Acquire(ctx, "shop.example.com")
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 10*time.Second {
		t.Fatalf("relogin failure #2 RetryAfter = (%v, %v), want (10s, true)", wait, ok)
	}

	// Attempt #3 at +10s succeeds -> returns refreshed cookies & headers!
	advance(10 * time.Second)
	if err := ap.Report(ctx, anansi.AccountOutcome{
		AccountID:   "acct-single",
		Host:        "shop.example.com",
		StatusCode:  http.StatusUnauthorized,
		NeedRelogin: true,
	}); err != nil {
		t.Fatalf("Report NeedRelogin #3 (recovery) failed: %v", err)
	}
	recovered, err := ap.Acquire(ctx, "shop.example.com")
	if err != nil {
		t.Fatalf("relogin recovery Acquire failed: %v", err)
	}
	if len(recovered.Account.Cookies) != 1 || recovered.Account.Cookies[0].Value != "v2-recovered" {
		t.Fatalf("expected refreshed cookie v2-recovered, got %+v", recovered.Account.Cookies)
	}
	_ = ap.Release(ctx, recovered)

	// 4. Daily quota exhaustion (MaxDailyUses=4; we already used 3: contention winner, otherLease, recovered).
	fourth, err := ap.Acquire(ctx, "shop.example.com")
	if err != nil {
		t.Fatalf("4th Acquire (at quota limit) failed: %v", err)
	}
	_ = ap.Release(ctx, fourth)

	_, err = ap.Acquire(ctx, "shop.example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("5th Acquire after MaxDailyUses=4 err = %v, want ErrNoAvailableAccount", err)
	}
	if wait, ok := anansi.RetryAfter(err); !ok || wait <= 0 {
		t.Fatalf("daily quota exhaustion expected positive RetryAfter until next day, got (%v, %v)", wait, ok)
	}

	// Next UTC day resets daily quota cleanly.
	advance(24 * time.Hour)
	nextDay, err := ap.Acquire(ctx, "shop.example.com")
	if err != nil {
		t.Fatalf("Acquire after daily quota rollover failed: %v", err)
	}
	_ = ap.Release(ctx, nextDay)
	_ = ap.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// TestE2EIdentity_HostBreakerLifecycleAndExponentialBackoff deterministically
// verifies HostBreaker open -> cooldown -> half-open probe failure re-opening
// with exponential backoff -> half-open probe recovery resetting backoff.
func TestE2EIdentity_HostBreakerLifecycleAndExponentialBackoff(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	synctest.Test(t, func(t *testing.T) {
		breaker := anansi.NewHostBreaker(
			anansi.WithBreakerBase(100*time.Millisecond),
			anansi.WithBreakerMax(400*time.Millisecond),
		)

		var (
			nextStatus atomic.Int32
			netCalls   atomic.Int32
		)
		nextStatus.Store(http.StatusForbidden)

		stubDL := anansi.DownloadFunc(func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			netCalls.Add(1)
			return &anansi.Response{
				Request:    a.Request,
				StatusCode: int(nextStatus.Load()),
			}, nil
		})
		wrapped := anansi.BreakerMiddleware(breaker)(stubDL)
		ctx := context.Background()
		req := anansi.NewRequest("https://waf.example.com/catalog")

		// 1. First 403 trips breaker -> 100ms cooldown.
		resp, err := wrapped(ctx, &anansi.Attempt{Request: req})
		if err != nil || resp.StatusCode != http.StatusForbidden {
			t.Fatalf("trip #1: resp=%v err=%v", resp, err)
		}
		if _, err := wrapped(ctx, &anansi.Attempt{Request: req}); !errors.Is(err, anansi.ErrHostCoolingDown) {
			t.Fatalf("expected ErrHostCoolingDown during 100ms window, got %v", err)
		}
		if netCalls.Load() != 1 {
			t.Fatalf("cooldown short-circuit must not hit network; netCalls=%d", netCalls.Load())
		}

		// 2. Advance past 100ms -> half-open probe fails with 429 -> re-opens with 200ms (2x) backoff.
		time.Sleep(100 * time.Millisecond)
		nextStatus.Store(http.StatusTooManyRequests)
		resp, err = wrapped(ctx, &anansi.Attempt{Request: req})
		if err != nil || resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("probe #1 (429): resp=%v err=%v", resp, err)
		}
		// At +150ms (inside 200ms backoff), MUST still be cooling down!
		time.Sleep(150 * time.Millisecond)
		_, err = wrapped(ctx, &anansi.Attempt{Request: req})
		if !errors.Is(err, anansi.ErrHostCoolingDown) {
			t.Fatalf("expected ErrHostCoolingDown at +150ms of 200ms backoff, got %v", err)
		}
		if rem, ok := anansi.RetryAfter(err); !ok || rem != 50*time.Millisecond {
			t.Fatalf("remaining backoff = (%v, %v), want (50ms, true)", rem, ok)
		}

		// 3. Advance remaining 50ms -> half-open probe fails again -> 400ms (capped at max).
		time.Sleep(50 * time.Millisecond)
		resp, err = wrapped(ctx, &anansi.Attempt{Request: req})
		if err != nil || resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("probe #2 (429): resp=%v err=%v", resp, err)
		}
		time.Sleep(350 * time.Millisecond)
		if _, err := wrapped(ctx, &anansi.Attempt{Request: req}); !errors.Is(err, anansi.ErrHostCoolingDown) {
			t.Fatalf("expected ErrHostCoolingDown at +350ms of 400ms backoff, got %v", err)
		}

		// 4. Advance remaining 50ms -> half-open probe returns 200 OK -> breaker resets!
		time.Sleep(50 * time.Millisecond)
		nextStatus.Store(http.StatusOK)
		resp, err = wrapped(ctx, &anansi.Attempt{Request: req})
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("recovery probe (200): resp=%v err=%v", resp, err)
		}
		if _, cooling := breaker.Cooldown("waf.example.com"); cooling {
			t.Fatal("expected breaker cleared after successful 200 probe")
		}

		// Next failure starts back at base 100ms (not 400ms), proving failure counter reset.
		nextStatus.Store(http.StatusForbidden)
		_, _ = wrapped(ctx, &anansi.Attempt{Request: req})
		if rem, cooling := breaker.Cooldown("waf.example.com"); !cooling || rem != 100*time.Millisecond {
			t.Fatalf("post-recovery re-trip cooldown = (%v, %v), want (100ms, true)", rem, cooling)
		}
	})

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// TestE2EIdentity_MetaTLSProfileCoherenceAndCustomFingerprintHandshake verifies:
// 1. IdentityMiddleware (Chrome picker + Accept-CH) + ext/tls MetaTLSProfile
//    ("firefox_148") produces coherent Firefox headers (no Chrome-over-Firefox chimera).
// 2. CustomFingerprint (JA3 + Akamai H2) completes real TLS HTTP/2 and HTTP/1.1
//    handshakes against a local httptest.NewTLSServer.
func TestE2EIdentity_MetaTLSProfileCoherenceAndCustomFingerprintHandshake(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	mux := http.NewServeMux()
	mux.HandleFunc("/optin", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Accept-CH", "Sec-CH-UA-Full-Version-List, Sec-CH-UA-Platform-Version")
		_, _ = io.WriteString(w, "ok")
	})
	mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Proto", r.Proto)
		for _, k := range []string{
			"User-Agent",
			"Sec-Ch-Ua",
			"Sec-Ch-Ua-Platform",
			"Sec-Ch-Ua-Full-Version-List",
			"X-Caller-Explicit",
		} {
			w.Header().Set("Echo-"+k, r.Header.Get(k))
		}
		_, _ = io.WriteString(w, "handshake-ok")
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)

	roots := testCertPool(t, srv)
	ctx := context.Background()

	// 1. IdentityMiddleware (Chrome + Accept-CH) + MetaTLSProfile="firefox_148" -> no chimera.
	tlsDL := atls.NewDownloader(atls.WithRootCAs(roots), atls.WithRequestTimeout(5*time.Second))
	t.Cleanup(func() { _ = tlsDL.Close() })

	chromePicker := anansi.NewProfilePicker(anansi.WithBrowserCategories(anansi.CategoryChrome))
	chCache := anansi.NewAcceptCHCache()
	chain := anansi.Chain(tlsDL.Download, anansi.IdentityMiddleware(chromePicker, anansi.WithAcceptCHCache(chCache)))

	optResp, err := chain(ctx, &anansi.Attempt{Request: anansi.NewRequest(srv.URL + "/optin")})
	if err != nil {
		t.Fatalf("optin failed: %v", err)
	}
	_ = optResp.Close()

	ffReq := anansi.NewRequest(srv.URL+"/echo", anansi.WithHeader("X-Caller-Explicit", "preserve-me"))
	if err := ffReq.SetMeta(atls.MetaTLSProfile, "firefox_148"); err != nil {
		t.Fatalf("SetMeta: %v", err)
	}
	ffResp, err := chain(ctx, &anansi.Attempt{Request: ffReq})
	if err != nil {
		t.Fatalf("MetaTLSProfile firefox_148 download failed: %v", err)
	}
	if ua := ffResp.Headers.Get("Echo-User-Agent"); !strings.Contains(ua, "Firefox/148") || strings.Contains(ua, "Chrome/") {
		t.Fatalf("Chrome-over-Firefox chimera detected: UA=%q", ua)
	}
	for _, ch := range []string{"Echo-Sec-Ch-Ua", "Echo-Sec-Ch-Ua-Platform", "Echo-Sec-Ch-Ua-Full-Version-List"} {
		if got := ffResp.Headers.Get(ch); got != "" {
			t.Fatalf("Firefox override leaked Chrome hint %s=%q", ch, got)
		}
	}
	if got := ffResp.Headers.Get("Echo-X-Caller-Explicit"); got != "preserve-me" {
		t.Fatalf("caller explicit header lost: got %q", got)
	}
	_ = ffResp.Close()

	// 2. CustomFingerprint (JA3 + Akamai H2) real TLS handshakes over HTTP/2 and HTTP/1.1.
	customCases := []struct {
		name      string
		fp        atls.CustomFingerprint
		disableH2 bool
		wantProto string
	}{
		{
			name: "chrome_ja3_h2",
			fp: atls.CustomFingerprint{
				Name:                 "e2e_chrome_h2",
				JA3:                  e2eChromeJA3,
				AkamaiH2:             e2eChromeH2,
				ALPNProtocols:        []string{"h2", "http/1.1"},
				GREASE:               true,
				PermuteExtensions:    true,
				CertCompressionAlgos: []string{"brotli"},
				DefaultHeaders:       http.Header{"User-Agent": {"AnansiE2EChrome/1.0"}},
			},
			disableH2: false,
			wantProto: "HTTP/2.0",
		},
		{
			name: "firefox_ja3_h1",
			fp: atls.CustomFingerprint{
				Name:            "e2e_firefox_h1",
				JA3:             e2eFirefoxJA3,
				AkamaiH2:        e2eFirefoxH2,
				RecordSizeLimit: 16385,
				DefaultHeaders:  http.Header{"User-Agent": {"AnansiE2EFirefox/1.0"}},
			},
			disableH2: true,
			wantProto: "HTTP/1.1",
		},
	}

	for _, tc := range customCases {
		t.Run(tc.name, func(t *testing.T) {
			cdl := atls.NewDownloader(
				atls.WithCustomFingerprint(tc.fp),
				atls.WithDisableHTTP2(tc.disableH2),
				atls.WithRootCAs(roots),
				atls.WithRequestTimeout(5*time.Second),
			)
			t.Cleanup(func() { _ = cdl.Close() })
			if cdl.Err() != nil {
				t.Fatalf("CustomFingerprint init err: %v", cdl.Err())
			}
			r, dlErr := cdl.Download(ctx, &anansi.Attempt{
				Request:    anansi.NewRequest(srv.URL + "/echo"),
				AttemptNum: 1,
			})
			if dlErr != nil {
				t.Fatalf("CustomFingerprint download failed: %v", dlErr)
			}
			if string(r.Body) != "handshake-ok" {
				t.Fatalf("body = %q, want handshake-ok", r.Body)
			}
			if got := r.Headers.Get("X-Proto"); got != tc.wantProto {
				t.Fatalf("proto = %q, want %q", got, tc.wantProto)
			}
			if got := r.Headers.Get("Echo-User-Agent"); got != tc.fp.DefaultHeaders.Get("User-Agent") {
				t.Fatalf("UA = %q, want %q", got, tc.fp.DefaultHeaders.Get("User-Agent"))
			}
			_ = r.Close()
			_ = cdl.Close()
		})
	}

	_ = tlsDL.Close()
	srv.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}
