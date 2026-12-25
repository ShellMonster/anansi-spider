package anansi

import (
	"bytes"
	"context"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/internal/strutil"
)

const (
	defaultAntiBotCooldown       = 30 * time.Second
	defaultAntiBotMaxSampleBytes = 8192
)

var (
	utf8BOM = []byte{0xEF, 0xBB, 0xBF}

	defaultAntiBotRatePhrases = [][]byte{
		[]byte("too many requests"),
		[]byte("rate limit"),
		[]byte("访问过于频繁"),
		[]byte("请求过于频繁"),
		[]byte("操作过于频繁"),
		[]byte("频繁访问"),
		[]byte("访问太频繁"),
	}

	defaultAntiBotBlockPhrases = [][]byte{
		[]byte("cf-browser-verification"),
		[]byte("cf-challenge-running"),
		[]byte("just a moment..."),
		[]byte("checking your browser"),
		[]byte("attention required"),
		[]byte("enable javascript and cookies"),
		[]byte("robot check"),
		[]byte("are you a robot"),
		[]byte("人机验证"),
		[]byte("安全验证"),
		[]byte("滑动验证"),
		[]byte("异常流量"),
		[]byte("访问被拒绝"),
		[]byte("访问被禁止"),
	}
)

// AntiBotOption configures NewAntiBotClassifier and AntiBotClassifierMiddleware.
type AntiBotOption func(*antiBotConfig)

type antiBotConfig struct {
	cooldown           time.Duration
	maxSampleBytes     int
	skipJSON           bool
	deferBudget        bool
	retireSession      bool
	extraRatePatterns  []*regexp.Regexp
	extraBlockPatterns []*regexp.Regexp
}

// WithAntiBotCooldown sets the base cooldown duration attached to classified
// *SoftBlockError values. When a response includes a longer Retry-After header,
// the longer Retry-After delay takes precedence. Defaults to 30s.
func WithAntiBotCooldown(d time.Duration) AntiBotOption {
	return func(c *antiBotConfig) {
		if d >= 0 {
			c.cooldown = d
		}
	}
}

// WithAntiBotMaxSampleBytes sets the maximum prefix length (in bytes) of
// resp.Body inspected for rate-limit and challenge markers. Defaults to 8192.
func WithAntiBotMaxSampleBytes(n int) AntiBotOption {
	return func(c *antiBotConfig) {
		if n > 0 {
			c.maxSampleBytes = n
		}
	}
}

// WithAntiBotSkipJSON controls whether 200..399 JSON/JavaScript responses
// (by Content-Type or BOM/whitespace-trimmed '{'/'[' body prefix) bypass body
// keyword scanning to avoid false positives on structured API payloads.
// Defaults to true.
func WithAntiBotSkipJSON(skip bool) AntiBotOption {
	return func(c *antiBotConfig) {
		c.skipJSON = skip
	}
}

// WithAntiBotDefer controls whether classified *SoftBlockError values set
// Defer=true so Engine defers leases via NackDefer without consuming
// Lease.Failures (Invariant 3). Defaults to true.
func WithAntiBotDefer(deferBudget bool) AntiBotOption {
	return func(c *antiBotConfig) {
		c.deferBudget = deferBudget
	}
}

// WithAntiBotRetireSession controls whether classified *SoftBlockError values
// set RetireSession=true so SessionPool rotates the burned session immediately.
// Defaults to true.
func WithAntiBotRetireSession(retire bool) AntiBotOption {
	return func(c *antiBotConfig) {
		c.retireSession = retire
	}
}

// WithAntiBotExtraRatePatterns appends custom regular expressions matched
// against the bounded response body sample as rate-limit signals.
func WithAntiBotExtraRatePatterns(patterns ...*regexp.Regexp) AntiBotOption {
	return func(c *antiBotConfig) {
		for _, p := range patterns {
			if p != nil {
				c.extraRatePatterns = append(c.extraRatePatterns, p)
			}
		}
	}
}

// WithAntiBotExtraBlockPatterns appends custom regular expressions matched
// against the bounded response body sample as WAF/challenge block signals.
func WithAntiBotExtraBlockPatterns(patterns ...*regexp.Regexp) AntiBotOption {
	return func(c *antiBotConfig) {
		for _, p := range patterns {
			if p != nil {
				c.extraBlockPatterns = append(c.extraBlockPatterns, p)
			}
		}
	}
}

// NewAntiBotClassifier returns an opt-in, JSON-safe response classifier
// compatible with ResponseClassifierMiddleware. It never mutates resp.Body or
// reads/drains resp.BodyStream.
func NewAntiBotClassifier(opts ...AntiBotOption) func(ctx context.Context, req *Request, resp *Response) error {
	cfg := antiBotConfig{
		cooldown:       defaultAntiBotCooldown,
		maxSampleBytes: defaultAntiBotMaxSampleBytes,
		skipJSON:       true,
		deferBudget:    true,
		retireSession:  true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	makeErr := func(reason string, resp *Response) error {
		cooldown := cfg.cooldown
		if ra, ok := ParseRetryAfter(resp.Headers, time.Now()); ok && ra > cooldown {
			cooldown = ra
		}
		return SoftBlock(
			reason,
			WithSoftBlockStatus(resp.StatusCode),
			WithSoftBlockCooldown(cooldown),
			WithSoftBlockDefer(cfg.deferBudget),
			WithSoftBlockRetireSession(cfg.retireSession),
		)
	}

	return func(_ context.Context, _ *Request, resp *Response) error {
		if resp == nil {
			return nil
		}

		switch resp.StatusCode {
		case http.StatusTooManyRequests:
			return makeErr("rate limited", resp)

		case http.StatusForbidden:
			if sample := boundedAntiBotSample(resp.Body, cfg.maxSampleBytes); len(sample) > 0 {
				lower := asciiLowerCopy(sample)
				if matchesAntiBotPatterns(lower, sample, defaultAntiBotRatePhrases, cfg.extraRatePatterns) {
					return makeErr("rate limited", resp)
				}
			}
			return makeErr("blocked", resp)

		case http.StatusServiceUnavailable:
			sample := boundedAntiBotSample(resp.Body, cfg.maxSampleBytes)
			if len(sample) == 0 {
				return nil
			}
			lower := asciiLowerCopy(sample)
			if matchesAntiBotPatterns(lower, sample, defaultAntiBotRatePhrases, cfg.extraRatePatterns) {
				return makeErr("rate limited", resp)
			}
			if matchesAntiBotPatterns(lower, sample, defaultAntiBotBlockPhrases, cfg.extraBlockPatterns) {
				return makeErr("blocked", resp)
			}
			return nil
		}

		if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusBadRequest {
			if len(resp.Body) == 0 {
				return nil
			}
			if cfg.skipJSON && isJSONOrJSResponse(resp) {
				return nil
			}
			sample := boundedAntiBotSample(resp.Body, cfg.maxSampleBytes)
			lower := asciiLowerCopy(sample)
			if matchesAntiBotPatterns(lower, sample, defaultAntiBotRatePhrases, cfg.extraRatePatterns) {
				return makeErr("rate limited", resp)
			}
			if matchesAntiBotPatterns(lower, sample, defaultAntiBotBlockPhrases, cfg.extraBlockPatterns) {
				return makeErr("blocked", resp)
			}
		}

		return nil
	}
}

// AntiBotClassifierMiddleware wraps NewAntiBotClassifier(opts...) inside
// ResponseClassifierMiddleware so classified anti-bot responses close cleanly
// and propagate as *SoftBlockError through Engine, Client, EgressPlanner, and
// SessionPool.
func AntiBotClassifierMiddleware(opts ...AntiBotOption) Middleware {
	return ResponseClassifierMiddleware(NewAntiBotClassifier(opts...))
}

func boundedAntiBotSample(body []byte, maxBytes int) []byte {
	if len(body) == 0 {
		return nil
	}
	if maxBytes > 0 && len(body) > maxBytes {
		return strutil.TrimIncompleteUTF8(body[:maxBytes])
	}
	return body
}

func isJSONOrJSResponse(resp *Response) bool {
	if ct := firstHeaderValue(resp.Headers, "Content-Type"); ct != "" {
		ctLower := strings.ToLower(ct)
		if strings.Contains(ctLower, "json") || strings.Contains(ctLower, "javascript") {
			return true
		}
	}
	b := resp.Body
	for len(b) > 0 && isASCIIWhitespace(b[0]) {
		b = b[1:]
	}
	b = bytes.TrimPrefix(b, utf8BOM)
	for len(b) > 0 && isASCIIWhitespace(b[0]) {
		b = b[1:]
	}
	return len(b) > 0 && (b[0] == '{' || b[0] == '[')
}

func asciiLowerCopy(src []byte) []byte {
	hasUpper := false
	for _, b := range src {
		if b >= 'A' && b <= 'Z' {
			hasUpper = true
			break
		}
	}
	if !hasUpper {
		return src
	}
	out := make([]byte, len(src))
	for i, b := range src {
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		out[i] = b
	}
	return out
}

func matchesAntiBotPatterns(lower, raw []byte, phrases [][]byte, extra []*regexp.Regexp) bool {
	for _, phrase := range phrases {
		if bytes.Contains(lower, phrase) {
			return true
		}
	}
	for _, re := range extra {
		if re.Match(raw) {
			return true
		}
	}
	return false
}
