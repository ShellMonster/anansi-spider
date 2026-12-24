package redis

import (
	"context"
	"fmt"
	"sync"
	"time"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

const (
	defaultLockTTL        = 15 * time.Second
	minWatchdogInterval   = 10 * time.Millisecond
	watchdogRenewTimeout  = 5 * time.Second
)

// LockConfig configures the Redis fencing DistributedLock.
type LockConfig struct {
	Client goredis.UniversalClient
	Spider string
	Prefix string // optional key prefix override; defaults to {anansi:<spider>:lock}
	Clock  func() time.Time
}

// DistributedLock implements anansi.DistributedLock using Redis SET NX PX
// with Lua-verified fencing tokens on Renew and Release (ADR-09).
type DistributedLock struct {
	client goredis.UniversalClient
	prefix string
	clock  func() time.Time
}

var _ anansi.DistributedLock = (*DistributedLock)(nil)

// NewDistributedLock constructs a fencing-token Redis DistributedLock.
func NewDistributedLock(cfg LockConfig) (*DistributedLock, error) {
	if cfg.Client == nil {
		return nil, ErrNilClient
	}
	prefix := cfg.Prefix
	if prefix == "" {
		prefix = featureTag(cfg.Spider, "lock")
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &DistributedLock{
		client: cfg.Client,
		prefix: prefix,
		clock:  clock,
	}, nil
}

func (l *DistributedLock) lockKey(key string) string {
	return l.prefix + ":" + key
}

// Acquire attempts to acquire key with a unique fencing token and lease TTL.
func (l *DistributedLock) Acquire(ctx context.Context, key, owner string, ttl time.Duration) (anansi.LockLease, bool, error) {
	if err := ctx.Err(); err != nil {
		return anansi.LockLease{}, false, err
	}
	if key == "" {
		return anansi.LockLease{}, false, fmt.Errorf("anansi/redis: lock key must not be empty")
	}
	if ttl <= 0 {
		ttl = defaultLockTTL
	}

	token := uuid.NewV7().String()
	if owner != "" {
		token = owner + ":" + token
	}

	now := l.clock()
	acquired, err := l.client.SetNX(ctx, l.lockKey(key), token, ttl).Result()
	if err != nil {
		return anansi.LockLease{}, false, fmt.Errorf("anansi/redis: acquire lock %q: %w", key, err)
	}
	if !acquired {
		return anansi.LockLease{}, false, nil
	}

	return anansi.LockLease{
		Key:       key,
		Owner:     owner,
		Token:     token,
		ExpiresAt: now.Add(ttl),
	}, true, nil
}

// Renew verifies the fencing token atomically in Lua before extending the lock TTL.
// Returns anansi.ErrLeaseLost if the lock expired or is held by another owner.
func (l *DistributedLock) Renew(ctx context.Context, lease anansi.LockLease, ttl time.Duration) (anansi.LockLease, error) {
	if err := ctx.Err(); err != nil {
		return anansi.LockLease{}, err
	}
	if lease.Key == "" || lease.Token == "" {
		return anansi.LockLease{}, anansi.ErrLeaseLost
	}
	if ttl <= 0 {
		ttl = defaultLockTTL
	}
	ttlMs := ttl.Milliseconds()
	if ttlMs <= 0 {
		ttlMs = 1
	}

	now := l.clock()
	ok, err := lockRenewScript.Run(ctx, l.client, []string{l.lockKey(lease.Key)}, lease.Token, ttlMs).Int64()
	if err != nil {
		return anansi.LockLease{}, fmt.Errorf("anansi/redis: renew lock %q: %w", lease.Key, err)
	}
	if ok != 1 {
		return anansi.LockLease{}, anansi.ErrLeaseLost
	}

	updated := lease
	if exp := now.Add(ttl); exp.After(updated.ExpiresAt) {
		updated.ExpiresAt = exp
	}
	return updated, nil
}

// Release verifies the fencing token atomically in Lua before deleting the lock key.
// Returns anansi.ErrLeaseLost if the lock expired or is held by another owner.
func (l *DistributedLock) Release(ctx context.Context, lease anansi.LockLease) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if lease.Key == "" || lease.Token == "" {
		return anansi.ErrLeaseLost
	}

	ok, err := lockReleaseScript.Run(ctx, l.client, []string{l.lockKey(lease.Key)}, lease.Token).Int64()
	if err != nil {
		return fmt.Errorf("anansi/redis: release lock %q: %w", lease.Key, err)
	}
	if ok != 1 {
		return anansi.ErrLeaseLost
	}
	return nil
}

// StartWatchdog launches a background renewal goroutine that renews lease every
// ttl/3 until ctx is canceled, stop is called, or the lease is lost. Calling stop
// cancels the watchdog and waits for the goroutine to exit cleanly.
func (l *DistributedLock) StartWatchdog(
	ctx context.Context,
	lease anansi.LockLease,
	ttl time.Duration,
	onLost func(error),
) (stop func()) {
	if ttl <= 0 {
		ttl = defaultLockTTL
	}
	interval := ttl / 3
	if interval < minWatchdogInterval {
		interval = minWatchdogInterval
	}

	wdCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)

	go func(cur anansi.LockLease) {
		defer wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-wdCtx.Done():
				return
			case <-ticker.C:
				renewTimeout := min(ttl, watchdogRenewTimeout)
				if renewTimeout < minWatchdogInterval {
					renewTimeout = minWatchdogInterval
				}
				rCtx, rCancel := context.WithTimeout(wdCtx, renewTimeout)
				next, err := l.Renew(rCtx, cur, ttl)
				rCancel()
				if err != nil {
					if wdCtx.Err() == nil && onLost != nil {
						onLost(err)
					}
					return
				}
				cur = next
			}
		}
	}(lease)

	var stopOnce sync.Once
	return func() {
		stopOnce.Do(func() {
			cancel()
			wg.Wait()
		})
	}
}
