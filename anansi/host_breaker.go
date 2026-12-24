package anansi

import (
	"container/list"
	"context"
	"sync"
	"time"
)

type hostBreakerEntry struct {
	host     string
	failures int
	until    time.Time
	elem     *list.Element
}

// HostBreaker tracks per-host exponential-backoff cooldowns (e.g. WAF or
// anti-bot block protection) in a bounded, thread-safe LRU table, with
// optional persistent CooldownStore backing.
type HostBreaker struct {
	base         time.Duration
	max          time.Duration
	maxHosts     int
	now          func() time.Time
	store        CooldownStore
	onStoreError func(op, host string, err error)

	mu    sync.Mutex
	hosts map[string]*hostBreakerEntry
	lru   *list.List // front = most recently updated
}

// NewHostBreaker constructs a HostBreaker with production defaults customized
// by opts.
func NewHostBreaker(opts ...HostBreakerOption) *HostBreaker {
	b := &HostBreaker{
		base:     defaultBreakerBase,
		max:      defaultBreakerMax,
		maxHosts: defaultBreakerMaxHosts,
		now:      time.Now,
		hosts:    make(map[string]*hostBreakerEntry),
		lru:      list.New(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(b)
		}
	}
	if b.max < b.base {
		b.max = b.base
	}
	return b
}

func (b *HostBreaker) reportStoreError(op, host string, err error) {
	if err != nil && b.onStoreError != nil {
		b.onStoreError(op, host, err)
	}
}

// Cooldown reports whether host is currently cooling down and returns the
// remaining duration. If a prior cooldown has expired, Cooldown returns
// (0, false) while preserving the failure counter so repeat failures continue
// to escalate until RecordSuccess or Reset is called.
func (b *HostBreaker) Cooldown(host string) (time.Duration, bool) {
	if b == nil {
		return 0, false
	}
	if b.store == nil {
		return b.localCooldown(host)
	}
	return b.CooldownContext(context.Background(), host)
}

// CooldownContext is the context-aware form of Cooldown that consults an
// optional CooldownStore, falling back to the local cache on store errors.
func (b *HostBreaker) CooldownContext(ctx context.Context, host string) (time.Duration, bool) {
	if b == nil {
		return 0, false
	}
	if b.store == nil {
		return b.localCooldown(host)
	}
	key := normalizeBreakerHost(host)
	if key == "" {
		return 0, false
	}
	if ctx == nil {
		ctx = context.Background()
	}

	until, ok, err := b.store.GetCooldown(ctx, key)
	now := b.now()
	if err != nil {
		b.reportStoreError("get", key, err)
		return b.localCooldownNormalized(key, now)
	}
	if ok && now.Before(until) {
		b.syncLocalCooldown(key, until, now)
		return until.Sub(now), true
	}
	b.clearExpiredLocalCooldown(key)
	return 0, false
}

// Allow reports whether host is currently permitted (not cooling down).
func (b *HostBreaker) Allow(host string) bool {
	_, cooling := b.Cooldown(host)
	return !cooling
}

// AllowContext reports whether host is currently permitted (not cooling down),
// consulting any configured CooldownStore with ctx.
func (b *HostBreaker) AllowContext(ctx context.Context, host string) bool {
	_, cooling := b.CooldownContext(ctx, host)
	return !cooling
}

func (b *HostBreaker) localCooldown(host string) (time.Duration, bool) {
	key := normalizeBreakerHost(host)
	if key == "" {
		return 0, false
	}
	return b.localCooldownNormalized(key, b.now())
}

func (b *HostBreaker) localCooldownNormalized(key string, now time.Time) (time.Duration, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	ent, ok := b.hosts[key]
	if !ok || !now.Before(ent.until) {
		return 0, false
	}
	return ent.until.Sub(now), true
}

func (b *HostBreaker) syncLocalCooldown(key string, until, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()

	ent, ok := b.hosts[key]
	if !ok {
		b.evictForInsertLocked(now)
		ent = &hostBreakerEntry{host: key, until: until}
		ent.elem = b.lru.PushFront(ent)
		b.hosts[key] = ent
		return
	}
	b.lru.MoveToFront(ent.elem)
	if until.After(ent.until) {
		ent.until = until
	}
}

func (b *HostBreaker) clearExpiredLocalCooldown(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ent, ok := b.hosts[key]; ok {
		ent.until = time.Time{}
	}
}

// Trip increments the consecutive failure count for host, computes an
// overflow-safe exponential backoff min(base << (failures-1), max), sets the
// host cooldown deadline to now + cooldown, and returns the cooldown duration.
func (b *HostBreaker) Trip(host string) time.Duration {
	if b == nil {
		return 0
	}
	if b.store == nil {
		cooldown, _ := b.localTrip(host)
		return cooldown
	}
	return b.TripContext(context.Background(), host)
}

// TripContext is the context-aware form of Trip that persists the computed
// cooldown deadline to any configured CooldownStore.
func (b *HostBreaker) TripContext(ctx context.Context, host string) time.Duration {
	if b == nil {
		return 0
	}
	key := normalizeBreakerHost(host)
	if key == "" {
		return 0
	}
	cooldown, until := b.localTripNormalized(key)
	if b.store != nil {
		if ctx == nil {
			ctx = context.Background()
		}
		if err := b.store.SetCooldown(ctx, key, until); err != nil {
			b.reportStoreError("set", key, err)
		}
	}
	return cooldown
}

// RecordFailure records a failure for host by tripping the breaker and
// returning the applied cooldown duration.
func (b *HostBreaker) RecordFailure(host string) time.Duration {
	return b.Trip(host)
}

// RecordFailureContext records a failure for host using ctx to persist the
// cooldown to any configured CooldownStore.
func (b *HostBreaker) RecordFailureContext(ctx context.Context, host string) time.Duration {
	return b.TripContext(ctx, host)
}

func (b *HostBreaker) localTrip(host string) (time.Duration, time.Time) {
	key := normalizeBreakerHost(host)
	if key == "" {
		return 0, time.Time{}
	}
	return b.localTripNormalized(key)
}

func (b *HostBreaker) localTripNormalized(key string) (time.Duration, time.Time) {
	now := b.now()
	b.mu.Lock()
	defer b.mu.Unlock()

	ent, ok := b.hosts[key]
	if !ok {
		b.evictForInsertLocked(now)
		ent = &hostBreakerEntry{host: key}
		ent.elem = b.lru.PushFront(ent)
		b.hosts[key] = ent
	} else {
		b.lru.MoveToFront(ent.elem)
	}

	ent.failures++
	cooldown := computeBreakerBackoff(b.base, b.max, ent.failures)
	until := now.Add(cooldown)
	ent.until = until
	return cooldown, until
}

// RecordSuccess clears all failure and cooldown state for host.
func (b *HostBreaker) RecordSuccess(host string) {
	b.Reset(host)
}

// RecordSuccessContext clears all failure and cooldown state for host in both
// local memory and any configured CooldownStore.
func (b *HostBreaker) RecordSuccessContext(ctx context.Context, host string) {
	b.ResetContext(ctx, host)
}

// Reset removes host state from the breaker.
func (b *HostBreaker) Reset(host string) {
	if b == nil {
		return
	}
	if b.store == nil {
		b.localReset(host)
		return
	}
	b.ResetContext(context.Background(), host)
}

// ResetContext removes host state from local memory and any configured
// CooldownStore.
func (b *HostBreaker) ResetContext(ctx context.Context, host string) {
	if b == nil {
		return
	}
	key := normalizeBreakerHost(host)
	if key == "" {
		return
	}
	b.mu.Lock()
	if ent, ok := b.hosts[key]; ok {
		b.removeLocked(ent)
	}
	b.mu.Unlock()

	if b.store != nil {
		if ctx == nil {
			ctx = context.Background()
		}
		if err := b.store.ClearCooldown(ctx, key); err != nil {
			b.reportStoreError("clear", key, err)
		}
	}
}

func (b *HostBreaker) localReset(host string) {
	key := normalizeBreakerHost(host)
	if key == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if ent, ok := b.hosts[key]; ok {
		b.removeLocked(ent)
	}
}

// Len returns the number of hosts currently tracked in the breaker.
func (b *HostBreaker) Len() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.hosts)
}

func (b *HostBreaker) evictForInsertLocked(now time.Time) {
	if len(b.hosts) < b.maxHosts {
		return
	}
	for e := b.lru.Back(); e != nil && len(b.hosts) >= b.maxHosts; {
		prev := e.Prev()
		ent := e.Value.(*hostBreakerEntry)
		if !now.Before(ent.until) {
			b.removeLocked(ent)
		}
		e = prev
	}
	for len(b.hosts) >= b.maxHosts {
		back := b.lru.Back()
		if back == nil {
			break
		}
		b.removeLocked(back.Value.(*hostBreakerEntry))
	}
}

func (b *HostBreaker) removeLocked(ent *hostBreakerEntry) {
	if ent.elem != nil {
		b.lru.Remove(ent.elem)
		ent.elem = nil
	}
	delete(b.hosts, ent.host)
}
