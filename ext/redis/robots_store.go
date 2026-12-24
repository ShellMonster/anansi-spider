package redis

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

const (
	defaultRobotsMaxBodyBytes = 512 << 10 // 512 KiB hard body cap (RFC 9309 §2.5 allows 500 KiB)
	robotsWireOverheadBytes   = 16 << 10  // JSON envelope + timestamp metadata headroom
)

// RobotsStoreConfig configures a Redis-backed anansi.RobotsStore.
type RobotsStoreConfig struct {
	Client       goredis.UniversalClient
	Spider       string
	KeyPrefix    string           // optional override; defaults to {anansi:<spider>:robots}
	MaxBodyBytes int              // optional body cap (defaults to and never exceeds 512 KiB)
	Clock        func() time.Time // optional clock for ExpiresAt checks
}

// RobotsStoreOption configures optional behavior on RobotsStore.
type RobotsStoreOption func(*RobotsStoreConfig)

// WithRobotsKeyPrefix overrides the Redis key prefix for RobotsStore.
// Defaults to {anansi:<escapedSpider>:robots}.
func WithRobotsKeyPrefix(prefix string) RobotsStoreOption {
	return func(cfg *RobotsStoreConfig) {
		if prefix != "" {
			cfg.KeyPrefix = prefix
		}
	}
}

// WithRobotsMaxBodyBytes configures the maximum robots.txt body size accepted
// by RobotsStore, clamped to the 512 KiB upper bound.
func WithRobotsMaxBodyBytes(limit int) RobotsStoreOption {
	return func(cfg *RobotsStoreConfig) {
		if limit > 0 {
			cfg.MaxBodyBytes = limit
		}
	}
}

// RobotsStore implements anansi.RobotsStore backed by Redis using Cluster-safe
// keys {anansi:<escapedSpider>:robots}:<sha256(canonicalOrigin)>, bounded
// payload size (<= 512 KiB body cap), and versioned WireEnvelope payloads.
//
// Close is idempotent and non-owning (never closes the caller-injected Redis
// client); subsequent Get/Set calls fail closed with ErrClosed.
type RobotsStore struct {
	client       goredis.UniversalClient
	prefix       string
	maxBodyBytes int
	maxWireBytes int
	clock        func() time.Time
	closed       atomic.Bool
}

var _ anansi.RobotsStore = (*RobotsStore)(nil)

// NewRobotsStore constructs a Redis-backed RobotsStore.
func NewRobotsStore(cfg RobotsStoreConfig, opts ...RobotsStoreOption) (*RobotsStore, error) {
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.Client == nil {
		return nil, ErrNilClient
	}
	prefix := cfg.KeyPrefix
	if prefix == "" {
		prefix = featureTag(cfg.Spider, "robots")
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 || maxBody > defaultRobotsMaxBodyBytes {
		maxBody = defaultRobotsMaxBodyBytes
	}
	// JSON base64-encodes []byte (~4/3 expansion); add fixed metadata headroom.
	maxWire := (maxBody*4)/3 + robotsWireOverheadBytes
	return &RobotsStore{
		client:       cfg.Client,
		prefix:       prefix,
		maxBodyBytes: maxBody,
		maxWireBytes: maxWire,
		clock:        cfg.Clock,
	}, nil
}

// Prefix returns the Redis key prefix (including Cluster hash tag) used by the store.
func (s *RobotsStore) Prefix() string { return s.prefix }

func canonicalRobotsOrigin(origin string) (string, bool) {
	trimmed := strings.TrimSpace(origin)
	if trimmed == "" {
		return "", false
	}
	if canon, ok := anansi.CanonicalOrigin(trimmed); ok {
		return canon, true
	}
	return strings.ToLower(trimmed), true
}

func (s *RobotsStore) redisKey(canonOrigin string) string {
	sum := sha256.Sum256([]byte(canonOrigin))
	return s.prefix + ":" + hex.EncodeToString(sum[:])
}

// Get retrieves a defensive copy of the cached RobotsCacheEntry for origin if
// present and unexpired. Fails closed with ErrClosed after Close.
func (s *RobotsStore) Get(ctx context.Context, origin string) (*anansi.RobotsCacheEntry, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if s.closed.Load() {
		return nil, false, ErrClosed
	}
	canon, ok := canonicalRobotsOrigin(origin)
	if !ok {
		return nil, false, nil
	}

	raw, err := s.client.Get(ctx, s.redisKey(canon)).Bytes()
	if errors.Is(err, goredis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("anansi/redis: robots get: %w", err)
	}
	if len(raw) > s.maxWireBytes {
		return nil, false, fmt.Errorf("%w: robots payload %d > %d bytes", ErrPayloadTooLarge, len(raw), s.maxWireBytes)
	}

	entry, err := anansi.UnmarshalWire[anansi.RobotsCacheEntry](raw)
	if err != nil {
		return nil, false, fmt.Errorf("anansi/redis: robots unmarshal: %w", err)
	}
	if len(entry.Body) > s.maxBodyBytes {
		return nil, false, fmt.Errorf("%w: robots body %d > %d bytes", ErrPayloadTooLarge, len(entry.Body), s.maxBodyBytes)
	}
	if !entry.ExpiresAt.IsZero() && !nowOrClock(s.clock).Before(entry.ExpiresAt) {
		return nil, false, nil
	}
	return &entry, true, nil
}

// Set stores entry under origin's canonicalized Redis key with optional
// expiration ttl, enforcing the <= 512 KiB body cap. Fails closed with
// ErrClosed after Close.
func (s *RobotsStore) Set(ctx context.Context, origin string, entry *anansi.RobotsCacheEntry, ttl time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return ErrClosed
	}
	canon, ok := canonicalRobotsOrigin(origin)
	if !ok || entry == nil {
		return nil
	}
	if len(entry.Body) > s.maxBodyBytes {
		return fmt.Errorf("%w: robots body %d > %d bytes", ErrPayloadTooLarge, len(entry.Body), s.maxBodyBytes)
	}

	cp := *entry
	if len(entry.Body) > 0 {
		cp.Body = append([]byte(nil), entry.Body...)
	}
	if cp.ExpiresAt.IsZero() && ttl > 0 {
		cp.ExpiresAt = nowOrClock(s.clock).Add(ttl)
	}

	wireBytes, err := anansi.MarshalWire(cp)
	if err != nil {
		return fmt.Errorf("anansi/redis: robots marshal: %w", err)
	}
	if len(wireBytes) > s.maxWireBytes {
		return fmt.Errorf("%w: robots payload %d > %d bytes", ErrPayloadTooLarge, len(wireBytes), s.maxWireBytes)
	}

	var exp time.Duration
	if ttl > 0 {
		ttlMs := ttl.Milliseconds()
		if ttlMs <= 0 {
			ttlMs = 1
		}
		exp = time.Duration(ttlMs) * time.Millisecond
	}
	if err := s.client.Set(ctx, s.redisKey(canon), wireBytes, exp).Err(); err != nil {
		return fmt.Errorf("anansi/redis: robots set: %w", err)
	}
	return nil
}

// Close marks RobotsStore closed idempotently without closing the
// caller-injected Redis client.
func (s *RobotsStore) Close() error {
	s.closed.Store(true)
	return nil
}
