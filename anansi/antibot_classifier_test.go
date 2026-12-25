package anansi_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestAntiBotClassifierStatusAndBodyRules(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("429DefaultCooldownAndRetryAfterOverride", func(t *testing.T) {
		cls := anansi.NewAntiBotClassifier(anansi.WithAntiBotCooldown(10 * time.Second))

		// No Retry-After -> base cooldown (10s), Defer=true, RetireSession=true.
		err := cls(ctx, nil, &anansi.Response{StatusCode: http.StatusTooManyRequests})
		sb, ok := anansi.IsSoftBlock(err)
		if !ok || sb == nil {
			t.Fatalf("expected SoftBlockError on 429, got %v", err)
		}
		if sb.StatusCode != http.StatusTooManyRequests || sb.Reason != "rate limited" || sb.Cooldown != 10*time.Second || !sb.Defer || !sb.RetireSession {
			t.Fatalf("unexpected 429 SoftBlockError: %+v", sb)
		}

		// Longer Retry-After delta-seconds overrides base cooldown.
		err = cls(ctx, nil, &anansi.Response{
			StatusCode: http.StatusTooManyRequests,
			Headers:    http.Header{"Retry-After": []string{"45"}},
		})
		sb, ok = anansi.IsSoftBlock(err)
		if !ok || sb.Cooldown != 45*time.Second {
			t.Fatalf("expected Retry-After=45s override, got %+v", sb)
		}

		// Shorter Retry-After keeps base cooldown.
		err = cls(ctx, nil, &anansi.Response{
			StatusCode: http.StatusTooManyRequests,
			Headers:    http.Header{"Retry-After": []string{"3"}},
		})
		sb, ok = anansi.IsSoftBlock(err)
		if !ok || sb.Cooldown != 10*time.Second {
			t.Fatalf("expected base cooldown 10s when Retry-After is shorter, got %+v", sb)
		}

		// Longer HTTP-date Retry-After overrides base cooldown.
		future := time.Now().UTC().Add(2 * time.Minute).Truncate(time.Second)
		err = cls(ctx, nil, &anansi.Response{
			StatusCode: http.StatusTooManyRequests,
			Headers:    http.Header{"Retry-After": []string{future.Format(http.TimeFormat)}},
		})
		sb, ok = anansi.IsSoftBlock(err)
		if !ok || sb.Cooldown < time.Minute {
			t.Fatalf("expected HTTP-date Retry-After > 1m, got %+v", sb)
		}
	})

	t.Run("403RateVsBlocked", func(t *testing.T) {
		cls := anansi.NewAntiBotClassifier(anansi.WithAntiBotCooldown(15 * time.Second))

		errRate := cls(ctx, nil, &anansi.Response{
			StatusCode: http.StatusForbidden,
			Headers:    http.Header{"Content-Type": []string{"application/json"}},
			Body:       []byte(`{"error":"Too Many Requests"}`),
		})
		sb, ok := anansi.IsSoftBlock(errRate)
		if !ok || sb.StatusCode != http.StatusForbidden || sb.Reason != "rate limited" || sb.Cooldown != 15*time.Second {
			t.Fatalf("expected 403 rate limited, got %+v", sb)
		}

		errBlock := cls(ctx, nil, &anansi.Response{
			StatusCode: http.StatusForbidden,
			Body:       []byte("<html>Access Denied</html>"),
		})
		sb, ok = anansi.IsSoftBlock(errBlock)
		if !ok || sb.StatusCode != http.StatusForbidden || sb.Reason != "blocked" {
			t.Fatalf("expected 403 blocked, got %+v", sb)
		}

		errEmpty := cls(ctx, nil, &anansi.Response{StatusCode: http.StatusForbidden})
		sb, ok = anansi.IsSoftBlock(errEmpty)
		if !ok || sb.StatusCode != http.StatusForbidden || sb.Reason != "blocked" {
			t.Fatalf("expected empty 403 blocked, got %+v", sb)
		}
	})

	t.Run("503MatchesPatternsOnly", func(t *testing.T) {
		cls := anansi.NewAntiBotClassifier()

		if err := cls(ctx, nil, &anansi.Response{StatusCode: http.StatusServiceUnavailable}); err != nil {
			t.Fatalf("expected nil on empty 503, got %v", err)
		}
		if err := cls(ctx, nil, &anansi.Response{
			StatusCode: http.StatusServiceUnavailable,
			Body:       []byte("<html>Scheduled maintenance, back shortly</html>"),
		}); err != nil {
			t.Fatalf("expected nil on benign 503, got %v", err)
		}

		errChallenge := cls(ctx, nil, &anansi.Response{
			StatusCode: http.StatusServiceUnavailable,
			Body:       []byte("<html><title>Just a moment...</title><div id='cf-browser-verification'>Checking your browser</div></html>"),
		})
		sb, ok := anansi.IsSoftBlock(errChallenge)
		if !ok || sb.StatusCode != http.StatusServiceUnavailable || sb.Reason != "blocked" {
			t.Fatalf("expected 503 blocked, got %+v", sb)
		}

		errRate := cls(ctx, nil, &anansi.Response{
			StatusCode: http.StatusServiceUnavailable,
			Body:       []byte("<html>请求过于频繁，请稍后再试</html>"),
		})
		sb, ok = anansi.IsSoftBlock(errRate)
		if !ok || sb.StatusCode != http.StatusServiceUnavailable || sb.Reason != "rate limited" {
			t.Fatalf("expected 503 rate limited, got %+v", sb)
		}
	})

	t.Run("200HTMLChallengeAndRatePhrases", func(t *testing.T) {
		cls := anansi.NewAntiBotClassifier()

		cases := []struct {
			name       string
			body       string
			wantReason string
		}{
			{"en_rate_mixed_case", "<html><p>Too Many Requests from your IP</p></html>", "rate limited"},
			{"zh_rate", "<html><body>您的操作过于频繁，请稍后重试</body></html>", "rate limited"},
			{"cf_challenge", "<html><div class=\"cf-challenge-running\">Just a Moment...</div></html>", "blocked"},
			{"robot_check", "<html><h1>Robot Check</h1><p>Are you a robot?</p></html>", "blocked"},
			{"zh_captcha", "<html><title>安全验证</title><p>请完成滑动验证</p></html>", "blocked"},
			{"zh_abnormal", "<html>检测到异常流量，访问被拒绝</html>", "blocked"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := cls(ctx, nil, &anansi.Response{
					StatusCode: http.StatusOK,
					Headers:    http.Header{"Content-Type": []string{"text/html; charset=utf-8"}},
					Body:       []byte(tc.body),
				})
				sb, ok := anansi.IsSoftBlock(err)
				if !ok || sb.StatusCode != http.StatusOK || sb.Reason != tc.wantReason || sb.Cooldown != 30*time.Second || !sb.Defer || !sb.RetireSession {
					t.Fatalf("case %s: got (%+v, %v), want reason=%q", tc.name, sb, ok, tc.wantReason)
				}
			})
		}

		// Normal HTML and non-curated markers (e.g. Akamai _abck/bm_sz) must NOT false-positive.
		for _, safeBody := range []string{
			"<html><body><h1>Product Detail</h1><p>In stock</p></body></html>",
			"<html><script>document.cookie='_abck=abc; bm_sz=xyz';</script></html>",
		} {
			if err := cls(ctx, nil, &anansi.Response{
				StatusCode: http.StatusOK,
				Headers:    http.Header{"Content-Type": []string{"text/html"}},
				Body:       []byte(safeBody),
			}); err != nil {
				t.Fatalf("expected nil for safe HTML %q, got %v", safeBody, err)
			}
		}
	})

	t.Run("200JSONAndBOMSkippedByDefault", func(t *testing.T) {
		cls := anansi.NewAntiBotClassifier()

		jsonCases := []*anansi.Response{
			{
				StatusCode: http.StatusOK,
				Headers:    http.Header{"Content-Type": []string{"application/json; charset=utf-8"}},
				Body:       []byte(`{"title":"How Cloudflare cf-browser-verification works","note":"Too Many Requests & 人机验证"}`),
			},
			{
				StatusCode: http.StatusOK,
				Headers:    http.Header{"Content-Type": []string{"application/javascript"}},
				Body:       []byte(`window.__DATA__ = "checking your browser / rate limit / 访问过于频繁";`),
			},
			{
				StatusCode: http.StatusOK,
				Headers:    http.Header{"Content-Type": []string{"text/plain"}},
				Body:       []byte("  \n\t {\"docs\":\"Just a moment... Robot Check\"}"),
			},
			{
				StatusCode: http.StatusOK,
				Body:       append([]byte{0xEF, 0xBB, 0xBF}, []byte("  \t [\"人机验证\", \"too many requests\"]")...),
			},
		}
		for i, resp := range jsonCases {
			if err := cls(ctx, nil, resp); err != nil {
				t.Fatalf("json case %d falsely classified as soft-block: %v", i, err)
			}
		}

		// Opting out via WithAntiBotSkipJSON(false) enables scanning JSON bodies.
		clsNoSkip := anansi.NewAntiBotClassifier(anansi.WithAntiBotSkipJSON(false))
		err := clsNoSkip(ctx, nil, &anansi.Response{
			StatusCode: http.StatusOK,
			Headers:    http.Header{"Content-Type": []string{"application/json"}},
			Body:       []byte(`{"msg":"人机验证"}`),
		})
		if sb, ok := anansi.IsSoftBlock(err); !ok || sb.Reason != "blocked" {
			t.Fatalf("expected SoftBlock when SkipJSON=false, got (%+v, %v)", sb, ok)
		}
	})

	t.Run("SampleBoundaryAndExtraPatternsAndOptions", func(t *testing.T) {
		cls := anansi.NewAntiBotClassifier(
			anansi.WithAntiBotCooldown(5*time.Second),
			anansi.WithAntiBotMaxSampleBytes(8192),
			anansi.WithAntiBotDefer(false),
			anansi.WithAntiBotRetireSession(false),
			anansi.WithAntiBotExtraRatePatterns(regexp.MustCompile(`X-Custom-RateLimit-\d+`)),
			anansi.WithAntiBotExtraBlockPatterns(regexp.MustCompile(`CUSTOM_WAF_GATE`)),
		)

		// Marker after 8192 bytes must NOT be scanned.
		beyond := append(bytes.Repeat([]byte("a"), 8192), []byte("cf-browser-verification")...)
		if err := cls(ctx, nil, &anansi.Response{StatusCode: http.StatusOK, Body: beyond}); err != nil {
			t.Fatalf("expected marker beyond 8192-byte sample cap to be ignored, got %v", err)
		}

		// Marker inside 8192 bytes matches and honors Defer=false / RetireSession=false.
		within := append(bytes.Repeat([]byte("a"), 8192-len("CUSTOM_WAF_GATE")), []byte("CUSTOM_WAF_GATE")...)
		err := cls(ctx, nil, &anansi.Response{StatusCode: http.StatusOK, Body: within})
		sb, ok := anansi.IsSoftBlock(err)
		if !ok || sb.Reason != "blocked" || sb.Defer || sb.RetireSession || sb.Cooldown != 5*time.Second {
			t.Fatalf("unexpected custom block result: %+v", sb)
		}

		// Custom rate pattern matches case-sensitively.
		errRate := cls(ctx, nil, &anansi.Response{StatusCode: http.StatusOK, Body: []byte("<html>X-Custom-RateLimit-42</html>")})
		if sb, ok := anansi.IsSoftBlock(errRate); !ok || sb.Reason != "rate limited" {
			t.Fatalf("expected custom rate pattern match, got (%+v, %v)", sb, ok)
		}
	})

	t.Run("UTF8BoundarySafeTruncation", func(t *testing.T) {
		// "中文字体" is 4 valid 3-byte CJK runes (12 bytes total).
		// Truncating at 4 or 5 bytes slices through the middle of '文';
		// truncating at 1 or 2 bytes slices through '中'.
		cjkBody := []byte("中文字体")
		for _, maxBytes := range []int{1, 2, 4, 5, 6} {
			clsNoFFFD := anansi.NewAntiBotClassifier(
				anansi.WithAntiBotMaxSampleBytes(maxBytes),
				anansi.WithAntiBotExtraBlockPatterns(regexp.MustCompile("\uFFFD")),
				anansi.WithAntiBotExtraRatePatterns(regexp.MustCompile("\uFFFD")),
			)
			if err := clsNoFFFD(ctx, nil, &anansi.Response{StatusCode: http.StatusOK, Body: cjkBody}); err != nil {
				t.Fatalf("maxBytes=%d: truncated valid UTF-8 body synthesized U+FFFD: %v", maxBytes, err)
			}
		}

		// Both 1-byte (maxBytes=4) and 2-byte (maxBytes=5) mid-rune cuts trim
		// cleanly back to "中", so '$'-anchored patterns match the last full rune.
		for _, maxBytes := range []int{4, 5} {
			clsBlock := anansi.NewAntiBotClassifier(
				anansi.WithAntiBotMaxSampleBytes(maxBytes),
				anansi.WithAntiBotExtraBlockPatterns(regexp.MustCompile("中$")),
			)
			err := clsBlock(ctx, nil, &anansi.Response{StatusCode: http.StatusOK, Body: cjkBody})
			if sb, ok := anansi.IsSoftBlock(err); !ok || sb.Reason != "blocked" {
				t.Fatalf("maxBytes=%d: expected $-anchored block match on trimmed CJK rune, got (%+v, %v)", maxBytes, sb, ok)
			}

			clsRate := anansi.NewAntiBotClassifier(
				anansi.WithAntiBotMaxSampleBytes(maxBytes),
				anansi.WithAntiBotExtraRatePatterns(regexp.MustCompile("中$")),
			)
			err = clsRate(ctx, nil, &anansi.Response{StatusCode: http.StatusOK, Body: cjkBody})
			if sb, ok := anansi.IsSoftBlock(err); !ok || sb.Reason != "rate limited" {
				t.Fatalf("maxBytes=%d: expected $-anchored rate match on trimmed CJK rune, got (%+v, %v)", maxBytes, sb, ok)
			}
		}

		// Exact 3-byte rune boundary (maxBytes=6 -> "中文") stays intact.
		clsExact := anansi.NewAntiBotClassifier(
			anansi.WithAntiBotMaxSampleBytes(6),
			anansi.WithAntiBotExtraBlockPatterns(regexp.MustCompile("文$")),
		)
		if sb, ok := anansi.IsSoftBlock(clsExact(ctx, nil, &anansi.Response{StatusCode: http.StatusOK, Body: cjkBody})); !ok || sb.Reason != "blocked" {
			t.Fatalf("maxBytes=6: expected exact rune boundary match, got (%+v, %v)", sb, ok)
		}

		// 4-byte UTF-8 rune truncation ("正常😀结束": '正'=0..2, '常'=3..5, '😀'=6..9).
		emojiBody := []byte("正常😀结束")
		for _, maxBytes := range []int{7, 8, 9} {
			clsNoFFFD := anansi.NewAntiBotClassifier(
				anansi.WithAntiBotMaxSampleBytes(maxBytes),
				anansi.WithAntiBotExtraBlockPatterns(regexp.MustCompile("\uFFFD")),
			)
			if err := clsNoFFFD(ctx, nil, &anansi.Response{StatusCode: http.StatusOK, Body: emojiBody}); err != nil {
				t.Fatalf("emoji maxBytes=%d synthesized U+FFFD: %v", maxBytes, err)
			}
			clsAnchored := anansi.NewAntiBotClassifier(
				anansi.WithAntiBotMaxSampleBytes(maxBytes),
				anansi.WithAntiBotExtraBlockPatterns(regexp.MustCompile("常$")),
			)
			if sb, ok := anansi.IsSoftBlock(clsAnchored(ctx, nil, &anansi.Response{StatusCode: http.StatusOK, Body: emojiBody})); !ok || sb.Reason != "blocked" {
				t.Fatalf("emoji maxBytes=%d expected trimmed $-anchored match, got (%+v, %v)", maxBytes, sb, ok)
			}
		}
	})

	t.Run("NeverMutatesBodyOrReadsBodyStream", func(t *testing.T) {
		cls := anansi.NewAntiBotClassifier()

		orig := []byte("<html><TITLE>Just A Moment...</TITLE></html>")
		snapshot := bytes.Clone(orig)
		_ = cls(ctx, nil, &anansi.Response{StatusCode: http.StatusOK, Body: orig})
		if !bytes.Equal(orig, snapshot) {
			t.Fatalf("classifier mutated resp.Body: got %q want %q", string(orig), string(snapshot))
		}

		var readCalled atomic.Bool
		stream := &panicOnReadCloser{onRead: func() { readCalled.Store(true) }}
		if err := cls(ctx, nil, &anansi.Response{StatusCode: http.StatusOK, BodyStream: stream}); err != nil {
			t.Fatalf("expected nil for streaming 200 without buffered Body, got %v", err)
		}
		if readCalled.Load() {
			t.Fatal("classifier must NEVER read or drain resp.BodyStream")
		}

		// Unhandled status codes and nil response return nil.
		if err := cls(ctx, nil, nil); err != nil {
			t.Fatalf("nil response returned %v", err)
		}
		for _, code := range []int{http.StatusUnauthorized, http.StatusNotFound, http.StatusInternalServerError} {
			if err := cls(ctx, nil, &anansi.Response{StatusCode: code, Body: []byte("cf-browser-verification")}); err != nil {
				t.Fatalf("status %d unexpectedly classified: %v", code, err)
			}
		}
	})
}

type panicOnReadCloser struct {
	onRead func()
}

func (p *panicOnReadCloser) Read(_ []byte) (int, error) {
	if p.onRead != nil {
		p.onRead()
	}
	return 0, io.EOF
}

func (p *panicOnReadCloser) Close() error { return nil }

func TestAntiBotClassifierMiddlewareEngineIntegrationSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		var seenSIDs []string
		var sidMu sync.Mutex

		var evicted []string
		var evictMu sync.Mutex
		sp := anansi.NewSessionPool(anansi.WithSessionEvictors(sessionEvictorFunc(func(id string) {
			evictMu.Lock()
			evicted = append(evicted, id)
			evictMu.Unlock()
		})))
		defer sp.Close()

		var attemptTimes []time.Time
		dl := &stubDownloader{fn: func(_ context.Context, att *anansi.Attempt) (*anansi.Response, error) {
			sidMu.Lock()
			seenSIDs = append(seenSIDs, anansi.RequestSessionID(att.Request))
			attemptTimes = append(attemptTimes, time.Now())
			sidMu.Unlock()

			if attempts.Add(1) == 1 {
				return &anansi.Response{
					Request:    att.Request,
					StatusCode: http.StatusOK,
					Headers:    http.Header{"Content-Type": []string{"text/html; charset=utf-8"}},
					Body:       []byte("<html><title>Just a moment...</title><p>请完成人机验证</p></html>"),
				}, nil
			}
			// Second attempt returns 200 JSON containing challenge text: must NOT false-positive.
			return &anansi.Response{
				Request:    att.Request,
				StatusCode: http.StatusOK,
				Headers:    http.Header{"Content-Type": []string{"application/json"}},
				Body:       []byte(`{"status":"ok","doc":"Just a moment... 人机验证"}`),
			}, nil
		}}

		var gotBody string
		spider := &funcSpider{
			name:  "antibot-engine-e2e",
			seeds: []*anansi.Request{anansi.NewRequest("https://shop.example.com/item/1")},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
					gotBody = string(resp.Body)
					return nil
				})
			},
		}

		// MaxRetries=0 proves AntiBotClassifierMiddleware (Defer=true by default)
		// defers via NackDefer without consuming retry budget!
		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(dl),
			anansi.WithSessionPool(sp),
			anansi.WithMiddleware(anansi.AntiBotClassifierMiddleware(
				anansi.WithAntiBotCooldown(2*time.Second),
			)),
			anansi.WithDefaultMaxRetries(0),
			anansi.WithPollInterval(10*time.Millisecond),
		)
		defer eng.Close()

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}

		if attempts.Load() != 2 {
			t.Fatalf("attempts = %d, want 2", attempts.Load())
		}
		if !strings.Contains(gotBody, `"status":"ok"`) {
			t.Fatalf("unexpected final body: %q", gotBody)
		}
		if len(attemptTimes) != 2 || attemptTimes[1].Sub(attemptTimes[0]) < 2*time.Second {
			t.Fatalf("expected >= 2s cooldown deferral between attempts, got %v", attemptTimes)
		}
		if len(seenSIDs) != 2 || seenSIDs[0] == "" || seenSIDs[1] == "" || seenSIDs[0] == seenSIDs[1] {
			t.Fatalf("expected session retirement & rotation on soft-block, got sids=%v", seenSIDs)
		}
		evictMu.Lock()
		defer evictMu.Unlock()
		if len(evicted) == 0 || evicted[0] != seenSIDs[0] {
			t.Fatalf("expected first session %q to be evicted, got %v", seenSIDs[0], evicted)
		}
	})
}

func BenchmarkAntiBotClassifier(b *testing.B) {
	cls := anansi.NewAntiBotClassifier()
	ctx := context.Background()

	jsonResp := &anansi.Response{
		StatusCode: http.StatusOK,
		Headers:    http.Header{"Content-Type": []string{"application/json"}},
		Body:       bytes.Repeat([]byte(`{"ok":true}`), 512),
	}
	htmlResp := &anansi.Response{
		StatusCode: http.StatusOK,
		Headers:    http.Header{"Content-Type": []string{"text/html; charset=utf-8"}},
		Body:       bytes.Repeat([]byte("<p>Normal page content without anti-bot markers.</p>"), 256),
	}

	b.Run("SkipJSON", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := cls(ctx, nil, jsonResp); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ScanCleanHTML8KiB", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := cls(ctx, nil, htmlResp); err != nil {
				b.Fatal(err)
			}
		}
	})
}
