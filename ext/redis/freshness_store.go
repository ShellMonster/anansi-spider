package redis

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

// FreshnessStoreConfig configures a Redis-backed anansi.FreshnessStore.
type FreshnessStoreConfig struct {
	Client    goredis.UniversalClient
	Spider    string
	KeyPrefix string // optional override; defaults to {anansi:<spider>:freshness}
}

// FreshnessStoreOption configures optional behavior on FreshnessStore.
type FreshnessStoreOption func(*FreshnessStoreConfig)

// WithFreshnessKeyPrefix overrides the Redis key prefix for FreshnessStore.
// Defaults to {anansi:<escapedSpider>:freshness}.
func WithFreshnessKeyPrefix(prefix string) FreshnessStoreOption {
	return func(cfg *FreshnessStoreConfig) {
		if prefix != "" {
			cfg.KeyPrefix = prefix
		}
	}
}

// FreshnessStore implements anansi.FreshnessStore backed by Redis using
// Cluster-safe keys {anansi:<escapedSpider>:freshness}:<sha256(key)> and
// versioned WireEnvelope payloads (ADR-08).
//
// Close uses non-owning semantics and never closes the caller-injected Redis
// client.
type FreshnessStore struct {
	client goredis.UniversalClient
	prefix string
	closed atomic.Bool
}

var _ anansi.FreshnessStore = (*FreshnessStore)(nil)

// NewFreshnessStore constructs a Redis-backed FreshnessStore.
func NewFreshnessStore(cfg FreshnessStoreConfig, opts ...FreshnessStoreOption) (*FreshnessStore, error) {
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
		prefix = featureTag(cfg.Spider, "freshness")
	}
	return &FreshnessStore{
		client: cfg.Client,
		prefix: prefix,
	}, nil
}

// Prefix returns the Redis key prefix (including Cluster hash tag) used by the store.
func (s *FreshnessStore) Prefix() string { return s.prefix }

func (s *FreshnessStore) redisKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return s.prefix + ":" + hex.EncodeToString(sum[:])
}

// Get retrieves a defensive copy of the FreshnessEntry stored under key if
// present and unexpired. Returns anansi.ErrFreshnessStoreClosed after Close.
func (s *FreshnessStore) Get(ctx context.Context, key string) (*anansi.FreshnessEntry, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if s.closed.Load() {
		return nil, false, anansi.ErrFreshnessStoreClosed
	}
	if key == "" {
		return nil, false, nil
	}

	raw, err := s.client.Get(ctx, s.redisKey(key)).Bytes()
	if errors.Is(err, goredis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("anansi/redis: freshness get: %w", err)
	}
	if len(raw) > maxDecompressedPayload {
		return nil, false, fmt.Errorf("%w: freshness payload %d > %d bytes", ErrPayloadTooLarge, len(raw), maxDecompressedPayload)
	}

	entry, err := anansi.UnmarshalWire[anansi.FreshnessEntry](raw)
	if err != nil {
		return nil, false, fmt.Errorf("anansi/redis: freshness unmarshal: %w", err)
	}
	return &entry, true, nil
}

// Set stores entry under key serialized as a versioned WireEnvelope. When
// ttl > 0, Redis stores the entry with millisecond PX expiration (clamped to
// >= 1ms); when ttl <= 0, the entry is stored without expiration. Returns
// anansi.ErrFreshnessStoreClosed after Close.
func (s *FreshnessStore) Set(ctx context.Context, key string, entry *anansi.FreshnessEntry, ttl time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return anansi.ErrFreshnessStoreClosed
	}
	if key == "" || entry == nil {
		return nil
	}

	wireBytes, err := anansi.MarshalWire(*entry)
	if err != nil {
		return fmt.Errorf("anansi/redis: freshness marshal: %w", err)
	}
	if len(wireBytes) > maxDecompressedPayload {
		return fmt.Errorf("%w: freshness payload %d > %d bytes", ErrPayloadTooLarge, len(wireBytes), maxDecompressedPayload)
	}

	rkey := s.redisKey(key)
	var exp time.Duration
	if ttl > 0 {
		ttlMs := ttl.Milliseconds()
		if ttlMs <= 0 {
			ttlMs = 1
		}
		exp = time.Duration(ttlMs) * time.Millisecond
	}
	if err := s.client.Set(ctx, rkey, wireBytes, exp).Err(); err != nil {
		return fmt.Errorf("anansi/redis: freshness set: %w", err)
	}
	return nil
}

// Close marks FreshnessStore closed idempotently without closing the
// caller-injected Redis client.
func (s *FreshnessStore) Close() error {
	s.closed.Store(true)
	return nil
}
