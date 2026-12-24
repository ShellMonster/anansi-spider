package redis

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

const (
	defaultRLMaxInlineWait = 2 * time.Second
	defaultRLColdKeyTTL    = 10 * time.Minute
	defaultRLSlotTTL       = 30 * time.Second
	slotReleaseTimeout     = 5 * time.Second
)

// RateLimiterConfig configures the Redis two-phase RateLimiter (ADR-03).
type RateLimiterConfig struct {
	Client         goredis.UniversalClient
	Spider         string
	MaxInlineWait  time.Duration // defaults to 2s when 0 (unless NoInlineWait is true or < 0)
	NoInlineWait   bool          // when true, forces MaxInlineWait = 0
	ColdKeyTTL     time.Duration // defaults to 10m when <= 0
	DefaultSlotTTL time.Duration // defaults to 30s when <= 0
	Clock          func() time.Time
	JitterFunc     func(maxJitter time.Duration) time.Duration
}

// RateLimiter implements anansi.RateLimiter and anansi.PacingPeeker using
// atomic dry-run batch GCRA Lua scripts and TTL-leased ZSET concurrency slots
// sharing a single Redis Cluster Hash Tag {anansi:<spider>:rl} (ADR-03, Invariant 1).
type RateLimiter struct {
	client         goredis.UniversalClient
	spider         string
	tag            string
	maxInlineWait  time.Duration
	coldKeyTTL     time.Duration
	defaultSlotTTL time.Duration
	clock          func() time.Time
	jitterFn       func(time.Duration) time.Duration
	closed         atomic.Bool
}

var (
	_ anansi.RateLimiter  = (*RateLimiter)(nil)
	_ anansi.PacingPeeker = (*RateLimiter)(nil)
)

// NewRateLimiter constructs a Redis-backed two-phase RateLimiter.
func NewRateLimiter(cfg RateLimiterConfig) (*RateLimiter, error) {
	if cfg.Client == nil {
		return nil, ErrNilClient
	}
	maxInline := cfg.MaxInlineWait
	if cfg.NoInlineWait || maxInline < 0 {
		maxInline = 0
	} else if maxInline == 0 {
		maxInline = defaultRLMaxInlineWait
	}
	coldTTL := cfg.ColdKeyTTL
	if coldTTL <= 0 {
		coldTTL = defaultRLColdKeyTTL
	}
	slotTTL := cfg.DefaultSlotTTL
	if slotTTL <= 0 {
		slotTTL = defaultRLSlotTTL
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	jitterFn := cfg.JitterFunc
	if jitterFn == nil {
		jitterFn = func(maxJitter time.Duration) time.Duration {
			if maxJitter <= 0 {
				return 0
			}
			return time.Duration(rand.Int64N(int64(maxJitter)))
		}
	}
	spider := normalizeSpider(cfg.Spider)
	return &RateLimiter{
		client:         cfg.Client,
		spider:         spider,
		tag:            featureTag(spider, "rl"),
		maxInlineWait:  maxInline,
		coldKeyTTL:     coldTTL,
		defaultSlotTTL: slotTTL,
		clock:          clock,
		jitterFn:       jitterFn,
	}, nil
}

func (r *RateLimiter) gcraKey(c anansi.RateConstraint) string {
	return r.tag + ":gcra:" + c.Scope.String() + ":" + c.Key
}

func (r *RateLimiter) slotKey(c anansi.RateConstraint) string {
	return r.tag + ":slots:" + c.Scope.String() + ":" + c.Key
}

// PeekPacing evaluates GCRA pacing across constraints without mutating any TATs.
func (r *RateLimiter) PeekPacing(ctx context.Context, constraints []anansi.RateConstraint) (anansi.PaceDecision, error) {
	return r.evalPacing(ctx, constraints, true)
}

// ReservePacing executes an atomic dry-run batch GCRA Lua script across all
// constraints. If ANY constraint requires waiting longer than MaxInlineWait,
// ZERO TATs advance and Allowed=false is returned.
func (r *RateLimiter) ReservePacing(ctx context.Context, constraints []anansi.RateConstraint) (anansi.PaceDecision, error) {
	return r.evalPacing(ctx, constraints, false)
}

func (r *RateLimiter) evalPacing(ctx context.Context, constraints []anansi.RateConstraint, peek bool) (anansi.PaceDecision, error) {
	if err := ctx.Err(); err != nil {
		return anansi.PaceDecision{}, err
	}
	if r.closed.Load() {
		return anansi.PaceDecision{}, anansi.ErrRateLimiterClosed
	}
	if len(constraints) == 0 {
		return anansi.PaceDecision{Allowed: true}, nil
	}
	for _, c := range constraints {
		if err := anansi.ValidateRateRule(c.Rule); err != nil {
			return anansi.PaceDecision{}, err
		}
	}

	items := canonicalizeConstraints(constraints)
	keys := make([]string, len(items))
	args := make([]any, 0, 4+len(items)*4)

	nowUs := r.clock().UnixMicro()
	maxInlineUs := r.maxInlineWait.Microseconds()
	coldKeyMs := r.coldKeyTTL.Milliseconds()
	peekFlag := 0
	if peek {
		peekFlag = 1
	}
	args = append(args, nowUs, maxInlineUs, coldKeyMs, peekFlag)

	for i, c := range items {
		keys[i] = r.gcraKey(c)
		var jitterUs int64
		if !peek && c.Rule.Jitter > 0 && r.jitterFn != nil {
			if j := r.jitterFn(c.Rule.Jitter); j > 0 {
				jitterUs = j.Microseconds()
			}
		}
		adaptiveFlag := 0
		if c.Rule.Adaptive.Enabled {
			adaptiveFlag = 1
		}
		args = append(args,
			strconv.FormatFloat(c.Rule.Rate, 'e', 16, 64),
			c.Rule.Burst,
			jitterUs,
			adaptiveFlag,
		)
	}

	res, err := rlPacingScript.Run(ctx, r.client, keys, args...).Int64Slice()
	if err != nil {
		return anansi.PaceDecision{}, fmt.Errorf("anansi/redis: reserve pacing: %w", err)
	}
	if len(res) < 3 {
		return anansi.PaceDecision{}, fmt.Errorf("anansi/redis: unexpected pacing script response len=%d", len(res))
	}

	dec := anansi.PaceDecision{
		Allowed: res[0] == 1,
		Wait:    time.Duration(res[1]) * time.Microsecond,
	}
	if res[2] >= 1 && int(res[2]) <= len(items) {
		dec.LimitedBy = items[res[2]-1]
	}
	return dec, nil
}

// AcquireSlot atomically acquires TTL-leased ZSET concurrency slots across all
// constraints with MaxConcurrency > 0. If ANY constraint is saturated, ZERO
// slots are acquired and *anansi.EgressSaturatedError is returned.
// The returned release callback is idempotent and removes only its own slot token.
func (r *RateLimiter) AcquireSlot(ctx context.Context, constraints []anansi.RateConstraint, ttl time.Duration) (func(context.Context) error, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.closed.Load() {
		return nil, anansi.ErrRateLimiterClosed
	}
	if ttl <= 0 {
		ttl = r.defaultSlotTTL
	}

	filtered := make([]anansi.RateConstraint, 0, len(constraints))
	for _, c := range constraints {
		if c.Rule.MaxConcurrency > 0 {
			filtered = append(filtered, c)
		}
	}
	if len(filtered) == 0 {
		return func(context.Context) error { return nil }, nil
	}

	items := canonicalizeConstraints(filtered)
	keys := make([]string, len(items))
	ttlMs := ttl.Milliseconds()
	if ttlMs <= 0 {
		ttlMs = 1
	}
	nowMs := r.clock().UnixMilli()
	expireMs := nowMs + ttlMs
	pexpireMs := ttlMs + 60_000
	slotToken := uuid.NewV7().String()

	args := make([]any, 0, 4+len(items))
	args = append(args, nowMs, expireMs, pexpireMs, slotToken)
	for i, c := range items {
		keys[i] = r.slotKey(c)
		args = append(args, c.Rule.MaxConcurrency)
	}

	res, err := rlAcquireSlotScript.Run(ctx, r.client, keys, args...).Int64Slice()
	if err != nil {
		return nil, fmt.Errorf("anansi/redis: acquire slot: %w", err)
	}
	if len(res) < 2 {
		return nil, fmt.Errorf("anansi/redis: unexpected acquire slot response len=%d", len(res))
	}
	if res[0] != 1 {
		retryAfter := time.Duration(res[1]) * time.Millisecond
		if retryAfter <= 0 {
			retryAfter = time.Millisecond
		}
		return nil, &anansi.EgressSaturatedError{RetryAfter: retryAfter}
	}

	var released atomic.Bool
	release := func(releaseCtx context.Context) error {
		if !released.CompareAndSwap(false, true) {
			return nil
		}
		var ctxErr error
		execCtx := releaseCtx
		var cancel context.CancelFunc
		if execCtx == nil {
			execCtx, cancel = context.WithTimeout(context.Background(), slotReleaseTimeout)
			defer cancel()
		} else if err := execCtx.Err(); err != nil {
			// Still release slot to prevent leaking concurrency capacity on canceled contexts.
			ctxErr = err
			execCtx, cancel = context.WithTimeout(context.WithoutCancel(execCtx), slotReleaseTimeout)
			defer cancel()
		}
		if err := rlReleaseSlotScript.Run(execCtx, r.client, keys, slotToken).Err(); err != nil {
			if ctxErr != nil {
				return ctxErr
			}
			return fmt.Errorf("anansi/redis: release slot: %w", err)
		}
		return ctxErr
	}
	return release, nil
}

// Observe applies AIMD rate adaptation and Retry-After / CooldownWindow TAT
// pushback atomically in Redis for all constraints in feedback.
func (r *RateLimiter) Observe(ctx context.Context, feedback anansi.RateFeedback) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.closed.Load() {
		return anansi.ErrRateLimiterClosed
	}
	if len(feedback.Constraints) == 0 {
		return nil
	}
	for _, c := range feedback.Constraints {
		if err := anansi.ValidateRateRule(c.Rule); err != nil {
			return err
		}
	}

	items := canonicalizeConstraints(feedback.Constraints)
	nowUs := r.clock().UnixMicro()
	coldKeyMs := r.coldKeyTTL.Milliseconds()

	_, isSoftBlock := anansi.IsSoftBlock(feedback.Err)
	softBlock := feedback.SoftBlock || isSoftBlock
	throttled := 0
	if feedback.StatusCode == 429 || feedback.StatusCode == 503 || feedback.RetryAfter > 0 || softBlock {
		throttled = 1
	}
	healthy := 0
	if throttled == 0 && feedback.Err == nil && feedback.StatusCode >= 200 && feedback.StatusCode < 300 {
		healthy = 1
	}
	retryAfterUs := feedback.RetryAfter.Microseconds()
	if retryAfterUs < 0 {
		retryAfterUs = 0
	}

	keys := make([]string, len(items))
	args := make([]any, 0, 5+len(items)*8)
	args = append(args, nowUs, coldKeyMs, throttled, healthy, retryAfterUs)

	for i, c := range items {
		keys[i] = r.gcraKey(c)
		minRate, maxRate, beta, step, enabled := c.Rule.EffectiveAdaptiveBounds()
		adEnabled := 0
		if enabled {
			adEnabled = 1
		}
		cdWinUs := c.Rule.Adaptive.CooldownWindow.Microseconds()
		if cdWinUs < 0 {
			cdWinUs = 0
		}
		args = append(args,
			strconv.FormatFloat(c.Rule.Rate, 'e', 16, 64),
			c.Rule.Burst,
			adEnabled,
			strconv.FormatFloat(minRate, 'e', 16, 64),
			strconv.FormatFloat(maxRate, 'e', 16, 64),
			strconv.FormatFloat(beta, 'e', 16, 64),
			strconv.FormatFloat(step, 'e', 16, 64),
			cdWinUs,
		)
	}

	if err := rlObserveScript.Run(ctx, r.client, keys, args...).Err(); err != nil {
		return fmt.Errorf("anansi/redis: observe rate feedback: %w", err)
	}
	return nil
}

// EffectiveRate reads the current AIMD effective rate stored in Redis for (scope, key).
func (r *RateLimiter) EffectiveRate(ctx context.Context, scope anansi.RateScope, key string) (float64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	k := r.gcraKey(anansi.RateConstraint{Scope: scope, Key: key})
	val, err := r.client.HGet(ctx, k, "rate").Result()
	if err == goredis.Nil {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("anansi/redis: effective rate: %w", err)
	}
	f, err := strconv.ParseFloat(val, 64)
	if err != nil {
		return 0, false, err
	}
	return f, true, nil
}

// Close marks the RateLimiter closed. It does not close the caller-owned Redis client.
func (r *RateLimiter) Close() error {
	r.closed.Store(true)
	return nil
}
