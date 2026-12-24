package anansi_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestParseRobotsTxtRFC9309Vectors(t *testing.T) {
	body := "\xef\xbb\xbf" + `
# Leading comment
Sitemap: https://example.com/sitemap-a.xml

User-agent: *
Disallow: /
Allow: /public/
Disallow: /public/secret # inline comment
Disallow: /*.pdf$
Allow: /tie
Disallow: /tie
Crawl-delay: 1.5

User-agent: Anansi
User-agent: AnansiAlt
Disallow: /anansi-blocked
Allow: /anansi-blocked/open
Crawl-delay: 2

User-agent: Anansi-News
Disallow: /news-private

User-agent: Anansi
Disallow: /anansi-extra

Sitemap: https://example.com/sitemap-b.xml
Sitemap: https://example.com/sitemap-a.xml
`

	// Wildcard "*" fallback group.
	wildcard := anansi.ParseRobotsTxt([]byte(body), "OtherBot/1.0")
	casesWildcard := []struct {
		path string
		want bool
	}{
		{"/", false},
		{"/private", false},
		{"/public/index.html", true},
		{"/public/secret", false},
		{"/public/secret/data", false},
		{"/public/doc.pdf", true}, // /public/ (len 8) > /*.pdf$ (len 7) -> Allow wins
		{"/doc.pdf", false},                  // /*.pdf$ matches end
		{"/doc.pdf?download=1", false},       // Disallow: / still matches
		{"/tie", true},                       // Allow wins equal-length tie over Disallow
		{"https://example.com/public/a", true},
	}
	for _, tc := range casesWildcard {
		if got := wildcard.Allowed(tc.path); got != tc.want {
			t.Errorf("wildcard.Allowed(%q) = %v, want %v", tc.path, got, tc.want)
		}
	}
	if wildcard.CrawlDelay() != 1500*time.Millisecond {
		t.Errorf("wildcard.CrawlDelay() = %v, want 1.5s", wildcard.CrawlDelay())
	}
	if s := wildcard.Sitemaps(); len(s) != 2 || s[0] != "https://example.com/sitemap-a.xml" || s[1] != "https://example.com/sitemap-b.xml" {
		t.Errorf("wildcard.Sitemaps() = %v", s)
	}

	// Prefix/exact match merging multiple groups for "Anansi" and consecutive UA lines.
	anansiPol := anansi.ParseRobotsTxt([]byte(body), "Anansi/2.1")
	if anansiPol.Allowed("/anansi-blocked/x") {
		t.Error("expected /anansi-blocked/x disallowed for Anansi/2.1")
	}
	if !anansiPol.Allowed("/anansi-blocked/open/page") {
		t.Error("expected /anansi-blocked/open/page allowed (longest match)")
	}
	if anansiPol.Allowed("/anansi-extra/1") {
		t.Error("expected merged second Anansi group to disallow /anansi-extra/1")
	}
	if !anansiPol.Allowed("/private") {
		t.Error("specific UA group must not inherit * group rules")
	}
	if anansiPol.CrawlDelay() != 2*time.Second {
		t.Errorf("Anansi CrawlDelay = %v, want 2s", anansiPol.CrawlDelay())
	}

	// Longest specific UA token wins ("Anansi-News" > "Anansi").
	newsPol := anansi.ParseRobotsTxt([]byte(body), "Anansi-News/1.0")
	if newsPol.Allowed("/news-private/item") {
		t.Error("expected /news-private/item disallowed for Anansi-News")
	}
	if !newsPol.Allowed("/anansi-blocked") {
		t.Error("Anansi-News must not inherit shorter Anansi group")
	}

	// End anchor "$" and percent normalization and empty Disallow.
	anchorPol := anansi.ParseRobotsTxt([]byte("User-agent: *\r\nDisallow: /*.pdf$\r\nDisallow: /$\r\nDisallow: /a%2fb\r\nDisallow: /%7Euser\r\n"), "Bot")
	if anchorPol.Allowed("/") {
		t.Error("Disallow: /$ must disallow /")
	}
	if !anchorPol.Allowed("/index.html") {
		t.Error("Disallow: /$ must allow /index.html")
	}
	if anchorPol.Allowed("/docs/file.pdf") {
		t.Error("Disallow: /*.pdf$ must disallow /docs/file.pdf")
	}
	if !anchorPol.Allowed("/docs/file.pdf?v=1") {
		t.Error("Disallow: /*.pdf$ must allow /docs/file.pdf?v=1")
	}
	if anchorPol.Allowed("/a%2Fb/page") {
		t.Error("percent hex case normalization failed for /a%2Fb/page")
	}
	if anchorPol.Allowed("/~user/profile") {
		t.Error("unreserved percent normalization failed for /~user/profile")
	}

	// Empty Disallow matches nothing.
	emptyDisallow := anansi.ParseRobotsTxt([]byte("User-agent: *\nDisallow:\n"), "Bot")
	if !emptyDisallow.Allowed("/anything") {
		t.Error("empty Disallow must allow everything")
	}

	// Pathological wildcard pattern finishes cleanly without ReDoS.
	redosPol := anansi.ParseRobotsTxt([]byte("User-agent: *\nDisallow: /*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*b$\n"), "Bot")
	if !redosPol.Allowed("/" + strings.Repeat("a", 80) + "c") {
		t.Error("expected non-matching pathological pattern to allow")
	}
}

func TestMemoryRobotsStoreLRUAndTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		store := anansi.NewMemoryRobotsStore(2)

		_ = store.Set(ctx, "https://a.example", &anansi.RobotsCacheEntry{StatusCode: 200, Body: []byte("a")}, 10*time.Second)
		_ = store.Set(ctx, "https://b.example", &anansi.RobotsCacheEntry{StatusCode: 200, Body: []byte("b")}, 10*time.Second)
		// Touch a.example so b.example becomes LRU.
		if _, ok, err := store.Get(ctx, "https://a.example"); err != nil || !ok {
			t.Fatalf("expected hit for a.example: ok=%v err=%v", ok, err)
		}
		_ = store.Set(ctx, "https://c.example", &anansi.RobotsCacheEntry{StatusCode: 200, Body: []byte("c")}, 10*time.Second)

		if store.Len() != 2 {
			t.Fatalf("store.Len() = %d, want 2", store.Len())
		}
		if _, ok, _ := store.Get(ctx, "https://b.example"); ok {
			t.Fatal("expected b.example to be LRU-evicted")
		}
		if _, ok, _ := store.Get(ctx, "https://a.example"); !ok {
			t.Fatal("expected a.example to remain cached")
		}

		time.Sleep(11 * time.Second)
		if _, ok, _ := store.Get(ctx, "https://a.example"); ok {
			t.Fatal("expected a.example to expire after TTL")
		}
	})
}

func TestEngineRobotsOffByDefault(t *testing.T) {
	var robotsHits atomic.Int64
	var pageHits atomic.Int64

	dl := &wave13Downloader{
		fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			if strings.HasSuffix(attempt.Request.URL, "/robots.txt") {
				robotsHits.Add(1)
				return &anansi.Response{
					Request:    attempt.Request,
					StatusCode: http.StatusOK,
					URL:        attempt.Request.URL,
					Body:       []byte("User-agent: *\nDisallow: /\n"),
				}, nil
			}
			pageHits.Add(1)
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
				Body:       []byte("ok"),
			}, nil
		},
	}

	spider := &wave13Spider{
		name: "default-no-robots",
		seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
			return anansi.SeedURLs([]string{
				"https://example.com/private/1",
				"https://example.com/private/2",
			})
		},
		register: func(r *anansi.Router) {
			r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
		},
	}

	eng := anansi.NewEngine(
		anansi.WithDownloader(dl),
		anansi.WithConcurrency(2),
		anansi.WithPollInterval(5*time.Millisecond),
	)
	defer eng.Close()

	if err := eng.Run(context.Background(), spider); err != nil {
		t.Fatalf("Engine.Run: %v", err)
	}
	if robotsHits.Load() != 0 {
		t.Fatalf("default Engine fetched /robots.txt %d times, want 0", robotsHits.Load())
	}
	if pageHits.Load() != 2 {
		t.Fatalf("pageHits = %d, want 2", pageHits.Load())
	}
}

func TestRobotsGuardPreSlotSingleflightAndIsolation(t *testing.T) {
	// Verify:
	// 1. Pre-slot execution with MaxConcurrency: 1 + Concurrency: 4 -> ZERO deadlock!
	// 2. Singleflight coalesces concurrent cache misses into exactly 1 /robots.txt fetch.
	// 3. ErrRobotsDisallowed does NOT retry, fallback, or poison ProxyPool / AccountPool.
	if anansi.IsRetryable(anansi.ErrRobotsDisallowed) {
		t.Fatal("ErrRobotsDisallowed must not be retryable")
	}
	if !anansi.IsNonFallbackError(anansi.ErrRobotsDisallowed) {
		t.Fatal("ErrRobotsDisallowed must be non-fallback")
	}

	var robotsHits atomic.Int64
	var allowedHits atomic.Int64
	var disallowedPageHits atomic.Int64
	var fallbackHits atomic.Int64

	// Release /robots.txt once at least 2 workers enter fetch/wait or short timer.
	robotsGate := make(chan struct{})
	var gateOnce sync.Once

	var activeSlots atomic.Int64
	var robotsSawActiveSlots atomic.Int64
	baseRL := anansi.NewMemoryRateLimiter()
	defer baseRL.Close()
	rl := &slotTrackingRateLimiter{
		RateLimiter: baseRL,
		active:      &activeSlots,
	}

	primary := &wave13Downloader{
		fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			if attempt.Request.URL == "https://example.com/robots.txt" {
				robotsHits.Add(1)
				if n := activeSlots.Load(); n > 0 {
					robotsSawActiveSlots.Add(n)
				}
				// Briefly block to let concurrent workers coalesce into singleflight.
				select {
				case <-robotsGate:
				case <-time.After(30 * time.Millisecond):
				}
				return &anansi.Response{
					Request:    attempt.Request,
					StatusCode: http.StatusOK,
					URL:        attempt.Request.URL,
					BodyStream: io.NopCloser(strings.NewReader("User-agent: TestBot\nDisallow: /secret\n")),
				}, nil
			}
			if strings.Contains(attempt.Request.URL, "/secret") {
				disallowedPageHits.Add(1)
			} else {
				allowedHits.Add(1)
			}
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
				Body:       []byte("ok"),
			}, nil
		},
	}
	secondary := &wave13Downloader{
		fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			fallbackHits.Add(1)
			return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
		},
	}
	fb, err := anansi.NewFallbackDownloader([]anansi.Downloader{primary, secondary})
	if err != nil {
		t.Fatalf("NewFallbackDownloader: %v", err)
	}

	// Wrap ProxyPool and AccountPool to assert zero failure reports for disallowed URLs.
	baseProxyPool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{{
		ID:  "p1",
		URL: "http://proxy.internal:8080",
	}})
	var proxyFailReports atomic.Int64
	proxyPool := &countingProxyPool{ProxyPool: baseProxyPool, onReport: func(o anansi.ProxyOutcome) {
		if !o.Success {
			proxyFailReports.Add(1)
		}
	}}

	baseAcctPool := anansi.NewMemoryAccountPool(
		[]anansi.Account{{ID: "acct-1"}, {ID: "acct-2"}, {ID: "acct-3"}, {ID: "acct-4"}},
		anansi.WithDefaultExclusiveTTL(50*time.Millisecond),
	)
	var acctFailReports atomic.Int64
	acctPool := &countingAccountPool{AccountPool: baseAcctPool, onReport: func(o anansi.AccountOutcome) {
		if !o.Success {
			acctFailReports.Add(1)
		}
	}}

	guard := anansi.NewRobotsGuard(
		anansi.WithRobotsUserAgent("TestBot/1.0"),
		anansi.WithRobotsTTL(10*time.Minute),
	)

	urls := []string{
		"https://example.com/ok/1",
		"https://example.com/ok/2",
		"https://example.com/ok/3",
		"https://example.com/secret/1",
		"https://example.com/secret/2",
	}

	spider := &wave13Spider{
		name: "robots-pre-slot",
		seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
			return anansi.SeedURLs(urls)
		},
		register: func(r *anansi.Router) {
			r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
		},
	}

	dlq := anansi.NewMemoryDeadLetterSink(100)
	eng := anansi.NewEngine(
		anansi.WithDownloader(fb),
		anansi.WithRobotsGuard(guard),
		anansi.WithProxyPool(proxyPool),
		anansi.WithAccountPool(acctPool),
		anansi.WithDeadLetterSink(dlq),
		anansi.WithDefaultMaxRetries(3),
		anansi.WithRateLimiter(rl),
		anansi.WithRateLimit(anansi.DomainPolicyRule("example.com", anansi.RateRule{
			MaxConcurrency: 1,
		})),
		anansi.WithLeaseTTL(100*time.Millisecond),
		anansi.WithConcurrency(4),
		anansi.WithPollInterval(5*time.Millisecond),
	)
	defer eng.Close()

	go func() {
		time.Sleep(15 * time.Millisecond)
		gateOnce.Do(func() { close(robotsGate) })
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := eng.Run(ctx, spider); err != nil {
		t.Fatalf("Engine.Run with MaxConcurrency=1 + RobotsGuard failed (deadlock?): %v", err)
	}

	if robotsHits.Load() != 1 {
		t.Fatalf("/robots.txt fetched %d times, want exactly 1 (singleflight coalescing)", robotsHits.Load())
	}
	if robotsSawActiveSlots.Load() != 0 {
		t.Fatalf("/robots.txt fetch ran while %d concurrency slots were held (Invariant 1 violation)", robotsSawActiveSlots.Load())
	}
	if allowedHits.Load() != 3 {
		t.Fatalf("allowedHits = %d, want 3", allowedHits.Load())
	}
	if disallowedPageHits.Load() != 0 {
		t.Fatalf("disallowedPageHits = %d, want 0", disallowedPageHits.Load())
	}
	if fallbackHits.Load() != 0 {
		t.Fatalf("fallbackHits = %d, want 0", fallbackHits.Load())
	}
	if proxyFailReports.Load() != 0 {
		t.Fatalf("proxyFailReports = %d, want 0", proxyFailReports.Load())
	}
	if acctFailReports.Load() != 0 {
		t.Fatalf("acctFailReports = %d, want 0", acctFailReports.Load())
	}

	recs, err := dlq.ReadBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("dlq.ReadBatch: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("DLQ records = %d, want 2 disallowed URLs", len(recs))
	}
	for _, rec := range recs {
		if rec.Failures != 1 || !strings.Contains(rec.Reason, anansi.ErrRobotsDisallowed.Error()) {
			t.Fatalf("unexpected DLQ record: %+v", rec)
		}
	}
}

func TestRobotsGuardFailOpenClosedSSRFAndMaxBody(t *testing.T) {
	t.Run("5xxFailOpenVsFailClosedAndSSRF", func(t *testing.T) {
		runCase := func(status int, fetchErr error, failOpen bool) (int64, int) {
			var pageHits atomic.Int64
			dl := &wave13Downloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					if strings.HasSuffix(attempt.Request.URL, "/robots.txt") {
						if fetchErr != nil {
							return nil, fetchErr
						}
						return &anansi.Response{Request: attempt.Request, StatusCode: status}, nil
					}
					pageHits.Add(1)
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				},
			}
			dlq := anansi.NewMemoryDeadLetterSink(10)
			eng := anansi.NewEngine(
				anansi.WithDownloader(dl),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithRobotsGuard(anansi.NewRobotsGuard(anansi.WithRobotsFailOpen(failOpen))),
				anansi.WithConcurrency(1),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()
			spider := &wave13Spider{
				name: "robots-status",
				seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
					return anansi.SeedURLs([]string{"https://example.com/page"})
				},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
				},
			}
			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run: %v", err)
			}
			recs, _ := dlq.ReadBatch(context.Background(), 10)
			return pageHits.Load(), len(recs)
		}

		// 404 -> allow all.
		if hits, dlqN := runCase(http.StatusNotFound, nil, false); hits != 1 || dlqN != 0 {
			t.Fatalf("404: hits=%d dlq=%d, want 1, 0", hits, dlqN)
		}
		// 500 fail-open -> allow.
		if hits, dlqN := runCase(http.StatusInternalServerError, nil, true); hits != 1 || dlqN != 0 {
			t.Fatalf("500 fail-open: hits=%d dlq=%d, want 1, 0", hits, dlqN)
		}
		// 500 fail-closed -> disallow.
		if hits, dlqN := runCase(http.StatusInternalServerError, nil, false); hits != 0 || dlqN != 1 {
			t.Fatalf("500 fail-closed: hits=%d dlq=%d, want 0, 1", hits, dlqN)
		}
		// SSRF ErrBlockedAddress -> ALWAYS fail closed even when failOpen=true.
		if hits, dlqN := runCase(0, fmt.Errorf("ssrf: %w", anansi.ErrBlockedAddress), true); hits != 0 || dlqN != 1 {
			t.Fatalf("SSRF fail-open: hits=%d dlq=%d, want 0, 1", hits, dlqN)
		}
	})

	t.Run("500KiBTruncatedRead", func(t *testing.T) {
		// Rule at start disallows /blocked; huge comment padding exceeds 500 KiB.
		huge := bytes.Repeat([]byte("# pad\n"), 100_000) // 600 KB
		body := append([]byte("User-agent: *\nDisallow: /blocked\n"), huge...)
		body = append(body, []byte("Disallow: /beyond-500k\n")...)

		var allowedHits atomic.Int64
		dl := &wave13Downloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				if strings.HasSuffix(attempt.Request.URL, "/robots.txt") {
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusOK,
						BodyStream: io.NopCloser(bytes.NewReader(body)),
					}, nil
				}
				allowedHits.Add(1)
				return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
			},
		}
		dlq := anansi.NewMemoryDeadLetterSink(10)
		eng := anansi.NewEngine(
			anansi.WithDownloader(dl),
			anansi.WithDeadLetterSink(dlq),
			anansi.WithRobotsGuard(anansi.NewRobotsGuard()),
			anansi.WithConcurrency(2),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		defer eng.Close()
		spider := &wave13Spider{
			name: "robots-500k",
			seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
				return anansi.SeedURLs([]string{
					"https://example.com/blocked",
					"https://example.com/beyond-500k",
				})
			},
			register: func(r *anansi.Router) {
				r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
			},
		}
		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run: %v", err)
		}
		if allowedHits.Load() != 1 {
			t.Fatalf("allowedHits = %d, want 1 (/beyond-500k allowed after 500KiB truncation)", allowedHits.Load())
		}
	})
}

func TestRobotsGuardCrawlDelayPacingSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var fetchTimes []time.Time

		dl := &wave13Downloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				if strings.HasSuffix(attempt.Request.URL, "/robots.txt") {
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusOK,
						Body:       []byte("User-agent: *\nCrawl-delay: 1\n"),
					}, nil
				}
				mu.Lock()
				fetchTimes = append(fetchTimes, time.Now())
				mu.Unlock()
				return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
			},
		}

		guard := anansi.NewRobotsGuard(anansi.WithRobotsRespectCrawlDelay(true))
		eng := anansi.NewEngine(
			anansi.WithDownloader(dl),
			anansi.WithRobotsGuard(guard),
			anansi.WithConcurrency(3),
			anansi.WithMaxInlineWait(200*time.Millisecond), // forces NackDefer path for 1s delay
			anansi.WithPollInterval(25*time.Millisecond),
		)
		defer eng.Close()

		spider := &wave13Spider{
			name: "robots-delay",
			seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
				return anansi.SeedURLs([]string{
					"https://example.com/1",
					"https://example.com/2",
					"https://example.com/3",
				})
			},
			register: func(r *anansi.Router) {
				r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
			},
		}

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run: %v", err)
		}
		if len(fetchTimes) != 3 {
			t.Fatalf("got %d fetches, want 3", len(fetchTimes))
		}
		totalSpan := fetchTimes[2].Sub(fetchTimes[0])
		if totalSpan < 2*time.Second {
			t.Fatalf("totalSpan = %v, want >= 2s for 3 requests with Crawl-delay: 1", totalSpan)
		}
		if snap := eng.Stats(); snap.Defers == 0 || snap.Retries != 0 {
			t.Fatalf("expected deferrals without retries (Invariant 3), stats = %+v", snap)
		}
	})
}

type countingProxyPool struct {
	anansi.ProxyPool
	onReport func(anansi.ProxyOutcome)
}

func (p *countingProxyPool) Report(ctx context.Context, outcome anansi.ProxyOutcome) {
	if p.onReport != nil {
		p.onReport(outcome)
	}
	p.ProxyPool.Report(ctx, outcome)
}

type countingAccountPool struct {
	anansi.AccountPool
	onReport func(anansi.AccountOutcome)
}

func (a *countingAccountPool) Report(ctx context.Context, outcome anansi.AccountOutcome) error {
	if a.onReport != nil {
		a.onReport(outcome)
	}
	return a.AccountPool.Report(ctx, outcome)
}

type slotTrackingRateLimiter struct {
	anansi.RateLimiter
	active *atomic.Int64
}

func (l *slotTrackingRateLimiter) AcquireSlot(ctx context.Context, constraints []anansi.RateConstraint, ttl time.Duration) (func(context.Context) error, error) {
	rel, err := l.RateLimiter.AcquireSlot(ctx, constraints, ttl)
	if err != nil {
		return nil, err
	}
	l.active.Add(1)
	var once sync.Once
	return func(rctx context.Context) error {
		once.Do(func() { l.active.Add(-1) })
		return rel(rctx)
	}, nil
}

type wave13ModifyingSpider struct {
	wave13Spider
	modify func(context.Context, *anansi.Request) error
}

func (s *wave13ModifyingSpider) ModifyRequest(ctx context.Context, req *anansi.Request) error {
	if s.modify != nil {
		return s.modify(ctx, req)
	}
	return nil
}

func TestRobotsGuardTrimsWhitespaceURL(t *testing.T) {
	var pageHits atomic.Int64
	dl := &wave13Downloader{
		fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			if strings.HasSuffix(attempt.Request.URL, "/robots.txt") {
				return &anansi.Response{
					Request:    attempt.Request,
					StatusCode: http.StatusOK,
					Body:       []byte("User-agent: *\nDisallow: /secret$\n"),
				}, nil
			}
			pageHits.Add(1)
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
			}, nil
		},
	}

	dlq := anansi.NewMemoryDeadLetterSink(10)
	eng := anansi.NewEngine(
		anansi.WithDownloader(dl),
		anansi.WithDeadLetterSink(dlq),
		anansi.WithRobotsGuard(anansi.NewRobotsGuard()),
		anansi.WithConcurrency(2),
		anansi.WithPollInterval(5*time.Millisecond),
	)
	defer eng.Close()

	var subLeadingErr, subTrailingErr error
	spider := &wave13ModifyingSpider{
		wave13Spider: wave13Spider{
			name: "robots-trim-url",
			seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
				return anansi.SeedURLs([]string{
					"https://example.com/rewrite-leading",
					"https://example.com/rewrite-trailing",
					"https://example.com/allowed",
				})
			},
			register: func(r *anansi.Router) {
				r.Default(func(ctx context.Context, scope *anansi.Scope, _ *anansi.Response) error {
					_, subLeadingErr = scope.Fetch(ctx, anansi.NewRequest(" https://example.com/secret"))
					_, subTrailingErr = scope.Fetch(ctx, anansi.NewRequest("https://example.com/secret "))
					return nil
				})
			},
		},
		modify: func(_ context.Context, req *anansi.Request) error {
			switch req.URL {
			case "https://example.com/rewrite-leading":
				req.URL = " https://example.com/secret"
			case "https://example.com/rewrite-trailing":
				req.URL = "https://example.com/secret "
			}
			return nil
		},
	}

	if err := eng.Run(context.Background(), spider); err != nil {
		t.Fatalf("Engine.Run: %v", err)
	}
	if pageHits.Load() != 1 {
		t.Fatalf("pageHits = %d, want 1 (only /allowed)", pageHits.Load())
	}
	if !errors.Is(subLeadingErr, anansi.ErrRobotsDisallowed) {
		t.Fatalf("Scope.Fetch leading-space err = %v, want ErrRobotsDisallowed", subLeadingErr)
	}
	if !errors.Is(subTrailingErr, anansi.ErrRobotsDisallowed) {
		t.Fatalf("Scope.Fetch trailing-space err = %v, want ErrRobotsDisallowed", subTrailingErr)
	}
	recs, err := dlq.ReadBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("dlq.ReadBatch: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("DLQ records = %d, want 2 whitespace-padded /secret URLs", len(recs))
	}
	for _, rec := range recs {
		if !strings.Contains(rec.Reason, anansi.ErrRobotsDisallowed.Error()) {
			t.Fatalf("unexpected DLQ reason for %q: %s", rec.Request.URL, rec.Reason)
		}
	}
}

func TestRobotsGuardScopeFetchPreSlotAndCrawlDelay(t *testing.T) {
	t.Run("DisallowedAndFailClosedNoSlotOrPoolPoison", func(t *testing.T) {
		var secretHits atomic.Int64
		var publicHits atomic.Int64
		var failClosedHits atomic.Int64
		var activeSlots atomic.Int64
		var robotsSawSlots atomic.Int64
		var slotAcquires atomic.Int64

		baseRL := anansi.NewMemoryRateLimiter()
		defer baseRL.Close()
		rl := &countingSlotRateLimiter{
			RateLimiter: baseRL,
			active:      &activeSlots,
			acquires:    &slotAcquires,
		}

		dl := &wave13Downloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				u := attempt.Request.URL
				switch u {
				case "https://example.com/robots.txt":
					if n := activeSlots.Load(); n > 0 {
						robotsSawSlots.Add(n)
					}
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusOK,
						Body:       []byte("User-agent: *\nDisallow: /secret\n"),
					}, nil
				case "https://down.example/robots.txt":
					if n := activeSlots.Load(); n > 0 {
						robotsSawSlots.Add(n)
					}
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusServiceUnavailable,
					}, nil
				case "https://example.com/secret/data":
					secretHits.Add(1)
				case "https://example.com/public/ok":
					publicHits.Add(1)
				case "https://down.example/page":
					failClosedHits.Add(1)
				}
				return &anansi.Response{
					Request:    attempt.Request,
					StatusCode: http.StatusOK,
					URL:        u,
				}, nil
			},
		}

		baseProxy := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{{ID: "p1", URL: "http://proxy.internal:8080"}})
		var proxyFailReports atomic.Int64
		proxyPool := &countingProxyPool{ProxyPool: baseProxy, onReport: func(o anansi.ProxyOutcome) {
			if !o.Success {
				proxyFailReports.Add(1)
			}
		}}

		baseAcct := anansi.NewMemoryAccountPool([]anansi.Account{{ID: "a1"}}, anansi.WithDefaultExclusiveTTL(50*time.Millisecond))
		var acctFailReports atomic.Int64
		acctPool := &countingAccountPool{AccountPool: baseAcct, onReport: func(o anansi.AccountOutcome) {
			if !o.Success {
				acctFailReports.Add(1)
			}
		}}

		var subDisallowedErr, subFailClosedErr, subAllowedErr error
		var subDisallowedResp, subFailClosedResp *anansi.Response
		var subAllowedStatus int

		spider := &wave13Spider{
			name: "robots-subfetch",
			seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
				return anansi.SeedURLs([]string{"https://example.com/start"})
			},
			register: func(r *anansi.Router) {
				r.Default(func(ctx context.Context, scope *anansi.Scope, _ *anansi.Response) error {
					subDisallowedResp, subDisallowedErr = scope.Fetch(ctx, anansi.NewRequest("https://example.com/secret/data"))
					subFailClosedResp, subFailClosedErr = scope.Fetch(ctx, anansi.NewRequest("https://down.example/page"))
					resp, err := scope.Fetch(ctx, anansi.NewRequest("https://example.com/public/ok"))
					subAllowedErr = err
					if resp != nil {
						subAllowedStatus = resp.StatusCode
						_ = resp.Close()
					}
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithDownloader(dl),
			anansi.WithRobotsGuard(anansi.NewRobotsGuard(anansi.WithRobotsFailOpen(false))),
			anansi.WithProxyPool(proxyPool),
			anansi.WithAccountPool(acctPool),
			anansi.WithRateLimiter(rl),
			anansi.WithRateLimit(anansi.DomainPolicyRule("example.com", anansi.RateRule{MaxConcurrency: 1})),
			anansi.WithRateLimit(anansi.DomainPolicyRule("down.example", anansi.RateRule{MaxConcurrency: 1})),
			anansi.WithConcurrency(1),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		defer eng.Close()

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run: %v", err)
		}
		if !errors.Is(subDisallowedErr, anansi.ErrRobotsDisallowed) || subDisallowedResp != nil {
			t.Fatalf("disallowed Scope.Fetch = (%v, %v), want (nil, ErrRobotsDisallowed)", subDisallowedResp, subDisallowedErr)
		}
		if !errors.Is(subFailClosedErr, anansi.ErrRobotsDisallowed) || subFailClosedResp != nil {
			t.Fatalf("fail-closed Scope.Fetch = (%v, %v), want (nil, ErrRobotsDisallowed)", subFailClosedResp, subFailClosedErr)
		}
		if subAllowedErr != nil || subAllowedStatus != http.StatusOK {
			t.Fatalf("allowed Scope.Fetch = (status=%d, err=%v), want (200, nil)", subAllowedStatus, subAllowedErr)
		}
		if secretHits.Load() != 0 || failClosedHits.Load() != 0 {
			t.Fatalf("origin hit for disallowed subfetch: secret=%d failClosed=%d", secretHits.Load(), failClosedHits.Load())
		}
		if publicHits.Load() != 1 {
			t.Fatalf("publicHits = %d, want 1", publicHits.Load())
		}
		// Only /start and /public/ok should ever acquire a concurrency slot (2 total).
		if slotAcquires.Load() != 2 {
			t.Fatalf("slotAcquires = %d, want 2 (disallowed sub-fetches must not acquire slots)", slotAcquires.Load())
		}
		if robotsSawSlots.Load() != 0 {
			t.Fatalf("/robots.txt fetched while %d slots active (Invariant 1 violation)", robotsSawSlots.Load())
		}
		if proxyFailReports.Load() != 0 || acctFailReports.Load() != 0 {
			t.Fatalf("pool poisoned: proxyFails=%d acctFails=%d", proxyFailReports.Load(), acctFailReports.Load())
		}
	})

	t.Run("CrawlDelayPreSlotSynctest", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var activeSlots atomic.Int64
			var subFetchTimes []time.Time
			var sleepSawSlots atomic.Int64

			baseRL := anansi.NewMemoryRateLimiter()
			defer baseRL.Close()
			rl := &slotTrackingRateLimiter{RateLimiter: baseRL, active: &activeSlots}

			dl := &wave13Downloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					u := attempt.Request.URL
					switch u {
					case "https://seed.example/robots.txt":
						return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusNotFound}, nil
					case "https://delay.example/robots.txt":
						if n := activeSlots.Load(); n > 0 {
							sleepSawSlots.Add(n)
						}
						return &anansi.Response{
							Request:    attempt.Request,
							StatusCode: http.StatusOK,
							Body:       []byte("User-agent: *\nCrawl-delay: 1\n"),
						}, nil
					}
					if strings.HasPrefix(u, "https://delay.example/") {
						subFetchTimes = append(subFetchTimes, time.Now())
					}
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK, URL: u}, nil
				},
			}

			spider := &wave13Spider{
				name: "robots-subfetch-delay",
				seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
					return anansi.SeedURLs([]string{"https://seed.example/start"})
				},
				register: func(r *anansi.Router) {
					r.Default(func(ctx context.Context, scope *anansi.Scope, _ *anansi.Response) error {
						for _, target := range []string{"https://delay.example/1", "https://delay.example/2"} {
							resp, err := scope.Fetch(ctx, anansi.NewRequest(target))
							if err != nil {
								return err
							}
							_ = resp.Close()
						}
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithDownloader(dl),
				anansi.WithRobotsGuard(anansi.NewRobotsGuard(anansi.WithRobotsRespectCrawlDelay(true))),
				anansi.WithRateLimiter(rl),
				anansi.WithRateLimit(anansi.DomainPolicyRule("delay.example", anansi.RateRule{MaxConcurrency: 1})),
				anansi.WithConcurrency(1),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run: %v", err)
			}
			if len(subFetchTimes) != 2 {
				t.Fatalf("got %d sub-fetches, want 2", len(subFetchTimes))
			}
			if gap := subFetchTimes[1].Sub(subFetchTimes[0]); gap < time.Second {
				t.Fatalf("sub-fetch crawl-delay gap = %v, want >= 1s", gap)
			}
			if sleepSawSlots.Load() != 0 {
				t.Fatalf("saw %d active slots during robots fetch", sleepSawSlots.Load())
			}
		})
	})
}

func TestRobotsGuardMidLineTruncationAndRuleCap(t *testing.T) {
	t.Run("MidLineTruncationDropsPartialDirective", func(t *testing.T) {
		rawRobots := "User-agent: *\nDisallow: /exact-block\nDisallow: /private-legacy\n"
		// Truncate right after "Disallow: /" inside "Disallow: /private-legacy".
		// Without line-boundary stripping, "Disallow: /" would block "/public"!
		cutLen := int64(len("User-agent: *\nDisallow: /exact-block\nDisallow: /"))

		for _, useStream := range []bool{true, false} {
			name := "Body"
			if useStream {
				name = "BodyStream"
			}
			t.Run(name, func(t *testing.T) {
				var mu sync.Mutex
				var fetched []string
				dl := &wave13Downloader{
					fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
						if strings.HasSuffix(attempt.Request.URL, "/robots.txt") {
							resp := &anansi.Response{
								Request:    attempt.Request,
								StatusCode: http.StatusOK,
							}
							if useStream {
								resp.BodyStream = io.NopCloser(strings.NewReader(rawRobots))
							} else {
								resp.Body = []byte(rawRobots)
							}
							return resp, nil
						}
						mu.Lock()
						fetched = append(fetched, attempt.Request.URL)
						mu.Unlock()
						return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
					},
				}

				dlq := anansi.NewMemoryDeadLetterSink(10)
				eng := anansi.NewEngine(
					anansi.WithDownloader(dl),
					anansi.WithDeadLetterSink(dlq),
					anansi.WithRobotsGuard(anansi.NewRobotsGuard(anansi.WithRobotsMaxBodyBytes(cutLen))),
					anansi.WithConcurrency(2),
					anansi.WithPollInterval(5*time.Millisecond),
				)
				defer eng.Close()

				spider := &wave13Spider{
					name: "robots-midline",
					seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
						return anansi.SeedURLs([]string{
							"https://example.com/exact-block",
							"https://example.com/public",
							"https://example.com/private-legacy",
						})
					},
					register: func(r *anansi.Router) {
						r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
					},
				}

				if err := eng.Run(context.Background(), spider); err != nil {
					t.Fatalf("Engine.Run: %v", err)
				}
				if len(fetched) != 2 {
					t.Fatalf("fetched = %v, want [/public, /private-legacy] (partial 'Disallow: /' must be dropped)", fetched)
				}
				recs, _ := dlq.ReadBatch(context.Background(), 10)
				if len(recs) != 1 || recs[0].Request.URL != "https://example.com/exact-block" {
					t.Fatalf("DLQ = %+v, want only /exact-block", recs)
				}
			})
		}
	})

	t.Run("ExactFitWithoutTrailingNewlinePreserved", func(t *testing.T) {
		rawRobots := "User-agent: *\nDisallow: /only"
		var pageHits atomic.Int64
		dl := &wave13Downloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				if strings.HasSuffix(attempt.Request.URL, "/robots.txt") {
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusOK,
						BodyStream: io.NopCloser(strings.NewReader(rawRobots)),
					}, nil
				}
				pageHits.Add(1)
				return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
			},
		}
		eng := anansi.NewEngine(
			anansi.WithDownloader(dl),
			anansi.WithRobotsGuard(anansi.NewRobotsGuard(anansi.WithRobotsMaxBodyBytes(int64(len(rawRobots))))),
			anansi.WithConcurrency(1),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		defer eng.Close()
		spider := &wave13Spider{
			name: "robots-exact-fit",
			seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
				return anansi.SeedURLs([]string{"https://example.com/only", "https://example.com/ok"})
			},
			register: func(r *anansi.Router) {
				r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
			},
		}
		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run: %v", err)
		}
		if pageHits.Load() != 1 {
			t.Fatalf("pageHits = %d, want 1 (exact-fit /only must remain disallowed)", pageHits.Load())
		}
	})

	t.Run("ParseRobotsTxtCapsRulesAndSitemaps", func(t *testing.T) {
		var b strings.Builder
		b.WriteString("User-agent: *\n")
		for i := range 10_000 {
			fmt.Fprintf(&b, "Disallow: /blocked-%05d$\n", i)
		}
		for i := range 200 {
			fmt.Fprintf(&b, "Sitemap: https://example.com/s-%d.xml\n", i)
		}

		pol := anansi.ParseRobotsTxt([]byte(b.String()), "AnansiSpider")
		if pol.Allowed("/blocked-00000") {
			t.Fatal("expected /blocked-00000 disallowed")
		}
		if pol.Allowed("/blocked-04095") {
			t.Fatal("expected 4096th rule /blocked-04095 disallowed")
		}
		if !pol.Allowed("/blocked-04096") {
			t.Fatal("expected 4097th rule /blocked-04096 allowed after maxRobotsRules cap")
		}
		if !pol.Allowed("/blocked-09999") {
			t.Fatal("expected /blocked-09999 allowed after maxRobotsRules cap")
		}
		if got := len(pol.Sitemaps()); got != 128 {
			t.Fatalf("len(Sitemaps) = %d, want 128 cap", got)
		}

		// Verify total cap also spans multiple matched User-agent groups.
		var multi strings.Builder
		multi.WriteString("User-agent: *\n")
		for i := range 3000 {
			fmt.Fprintf(&multi, "Disallow: /g1-%05d$\n", i)
		}
		multi.WriteString("User-agent: *\n")
		for i := range 3000 {
			fmt.Fprintf(&multi, "Disallow: /g2-%05d$\n", i)
		}
		multiPol := anansi.ParseRobotsTxt([]byte(multi.String()), "AnansiSpider")
		if multiPol.Allowed("/g1-02999") {
			t.Fatal("expected /g1-02999 disallowed")
		}
		if multiPol.Allowed("/g2-01095") {
			t.Fatal("expected 4096th total rule /g2-01095 disallowed")
		}
		if !multiPol.Allowed("/g2-01096") {
			t.Fatal("expected 4097th total rule /g2-01096 allowed after multi-group cap")
		}
	})
}

type countingSlotRateLimiter struct {
	anansi.RateLimiter
	active   *atomic.Int64
	acquires *atomic.Int64
}

func (l *countingSlotRateLimiter) AcquireSlot(ctx context.Context, constraints []anansi.RateConstraint, ttl time.Duration) (func(context.Context) error, error) {
	rel, err := l.RateLimiter.AcquireSlot(ctx, constraints, ttl)
	if err != nil {
		return nil, err
	}
	l.acquires.Add(1)
	l.active.Add(1)
	var once sync.Once
	return func(rctx context.Context) error {
		once.Do(func() { l.active.Add(-1) })
		return rel(rctx)
	}, nil
}
