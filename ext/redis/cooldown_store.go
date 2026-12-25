package redis

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

// ErrCooldownStoreClosed is returned when an operation is attempted on a
// closed CooldownStore.
var ErrCooldownStoreClosed = errors.New("anansi/redis: cooldown store closed")

// CooldownStoreOption configures optional behavior on CooldownStore.
type CooldownStoreOption func(*CooldownStore)

// WithCooldownClock overrides the clock used by CooldownStore for expiry
// checks and TTL computation. Defaults to time.Now.
func WithCooldownClock(fn func() time.Time) CooldownStoreOption {
	return func(s *CooldownStore) {
		if fn != nil {
			s.clock = fn
		}
	}
}

// CooldownStore implements anansi.CooldownStore backed by Redis using
// Cluster-safe keys {anansi:<escapedSpider>:cooldown}:<sha256(normalizedHost)>
// and atomic monotonic Lua deadline/TTL updates.
//
// Close is idempotent and non-owning (never closes the caller-injected Redis
// client); subsequent operations fail closed with ErrCooldownStoreClosed.
type CooldownStore struct {
	client goredis.UniversalClient
	prefix string
	clock  func() time.Time
	closed atomic.Bool
}

var _ anansi.CooldownStore = (*CooldownStore)(nil)

// NewCooldownStore constructs a Redis-backed anansi.CooldownStore.
func NewCooldownStore(client goredis.UniversalClient, spider string, opts ...CooldownStoreOption) (*CooldownStore, error) {
	if client == nil {
		return nil, ErrNilClient
	}
	s := &CooldownStore{
		client: client,
		prefix: featureTag(spider, "cooldown"),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}

// Prefix returns the Redis key prefix (including Cluster hash tag) used by the store.
func (s *CooldownStore) Prefix() string { return s.prefix }

func (s *CooldownStore) redisKey(normHost string) string {
	sum := sha256.Sum256([]byte(normHost))
	return s.prefix + ":" + hex.EncodeToString(sum[:])
}

// ceilUnixMilli converts t to UTC Unix epoch milliseconds, rounding any
// non-zero sub-millisecond remainder upward so a future deadline is never
// truncated downward into the past.
func ceilUnixMilli(t time.Time) (int64, time.Time) {
	u := t.UTC()
	ms := u.UnixMilli()
	if u.Nanosecond()%int(time.Millisecond) != 0 && ms < math.MaxInt64 {
		ms++
	}
	return ms, time.UnixMilli(ms).UTC()
}

// ceilDurationMillis performs overflow-safe ceiling division of d by 1ms,
// clamped to at least 1ms.
func ceilDurationMillis(d time.Duration) int64 {
	if d <= 0 {
		return 1
	}
	const ms = int64(time.Millisecond)
	q := int64(d) / ms
	if int64(d)%ms != 0 {
		q++
	}
	if q < 1 {
		return 1
	}
	return q
}

// GetCooldown returns the active UTC cooldown deadline for host, or
// (time.Time{}, false, nil) if no valid unexpired cooldown is present.
func (s *CooldownStore) GetCooldown(ctx context.Context, host string) (time.Time, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return time.Time{}, false, err
	}
	if s.closed.Load() {
		return time.Time{}, false, ErrCooldownStoreClosed
	}
	norm := anansi.CanonicalHost(host)
	if norm == "" {
		return time.Time{}, false, nil
	}

	raw, err := s.client.Get(ctx, s.redisKey(norm)).Result()
	if errors.Is(err, goredis.Nil) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("anansi/redis: cooldown get: %w", err)
	}

	ms, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return time.Time{}, false, nil
	}
	until := time.UnixMilli(ms).UTC()
	if !until.After(nowOrClock(s.clock)) {
		return time.Time{}, false, nil
	}
	return until, true, nil
}

// SetCooldown atomically and monotonically persists a host cooldown deadline
// in Redis. Non-future deadlines (!until.After(now)) are ignored without
// shortening any existing deadline.
func (s *CooldownStore) SetCooldown(ctx context.Context, host string, until time.Time) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return ErrCooldownStoreClosed
	}
	norm := anansi.CanonicalHost(host)
	if norm == "" {
		return nil
	}
	now := nowOrClock(s.clock)
	if !until.After(now) {
		return nil
	}

	untilMs, ceiledUntil := ceilUnixMilli(until)
	ttlMs := ceilDurationMillis(ceiledUntil.Sub(now))
	nowMs := now.UTC().UnixMilli()
	if err := cooldownSetScript.Run(ctx, s.client, []string{s.redisKey(norm)}, untilMs, ttlMs, nowMs).Err(); err != nil {
		return fmt.Errorf("anansi/redis: cooldown set: %w", err)
	}
	return nil
}

// ClearCooldown removes any stored cooldown entry for host.
func (s *CooldownStore) ClearCooldown(ctx context.Context, host string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return ErrCooldownStoreClosed
	}
	norm := anansi.CanonicalHost(host)
	if norm == "" {
		return nil
	}
	if err := s.client.Del(ctx, s.redisKey(norm)).Err(); err != nil {
		return fmt.Errorf("anansi/redis: cooldown clear: %w", err)
	}
	return nil
}

// Close marks CooldownStore closed idempotently without closing the
// caller-injected Redis client.
func (s *CooldownStore) Close() error {
	s.closed.Store(true)
	return nil
}
