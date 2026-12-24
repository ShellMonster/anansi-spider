package dns

import (
	"container/list"
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	defaultTTL             = 60 * time.Second
	defaultNegativeTTL     = 30 * time.Second
	defaultLookupTimeout   = 5 * time.Second
	defaultMaxCacheEntries = 4096
)

// ErrNoAddresses is returned when DNS resolution succeeds with zero IP addresses.
var ErrNoAddresses = errors.New("anansi/dns: no addresses found")

// LookupFunc resolves a host into IP addresses.
type LookupFunc func(ctx context.Context, host string) ([]netip.Addr, error)

// Option configures a Resolver.
type Option func(*Resolver)

// WithTTL configures the positive cache entry TTL. Defaults to 60s.
func WithTTL(ttl time.Duration) Option {
	return func(r *Resolver) {
		if ttl > 0 {
			r.ttl = ttl
		}
	}
}

// WithNegativeTTL configures the negative cache TTL for NXDOMAIN (*net.DNSError
// with IsNotFound) and ErrNoAddresses lookup failures. Defaults to 30s. Set
// <= 0 to disable negative caching.
func WithNegativeTTL(ttl time.Duration) Option {
	return func(r *Resolver) {
		if ttl <= 0 {
			r.negativeTTL = 0
			return
		}
		r.negativeTTL = ttl
	}
}

// WithLookupFunc overrides the underlying DNS lookup function.
func WithLookupFunc(fn LookupFunc) Option {
	return func(r *Resolver) {
		if fn != nil {
			r.lookup = fn
		}
	}
}

// WithClock overrides the clock used for cache TTL checks. Defaults to time.Now.
func WithClock(fn func() time.Time) Option {
	return func(r *Resolver) {
		if fn != nil {
			r.now = fn
		}
	}
}

// WithLookupTimeout configures the timeout bounding each coalesced upstream
// DNS lookup. Defaults to 5s when unset.
func WithLookupTimeout(timeout time.Duration) Option {
	return func(r *Resolver) {
		if timeout > 0 {
			r.lookupTimeout = timeout
		}
	}
}

// WithMaxCacheEntries configures the maximum number of host entries retained
// in the positive DNS cache before expired/LRU eviction occurs. Defaults to 4096.
func WithMaxCacheEntries(n int) Option {
	return func(r *Resolver) {
		if n > 0 {
			r.maxEntries = n
		}
	}
}

type cacheEntry struct {
	host      string
	ips       []string
	err       error
	expiresAt time.Time
	elem      *list.Element
}

type inflightCall struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	ips     []string
	err     error
}

// Resolver is a stdlib-only coalescing (channel-based singleflight) and
// bounded LRU TTL-cached IP address resolver used for ScopeTargetIP rate
// limiting (ADR-04).
type Resolver struct {
	mu            sync.Mutex
	cache         map[string]*cacheEntry
	lru           *list.List
	inflight      map[string]*inflightCall
	ttl           time.Duration
	negativeTTL   time.Duration
	maxEntries    int
	lookupTimeout time.Duration
	lookup        LookupFunc
	now           func() time.Time
}

// NewResolver constructs a coalescing TTL-cached DNS Resolver.
func NewResolver(opts ...Option) *Resolver {
	r := &Resolver{
		cache:         make(map[string]*cacheEntry),
		lru:           list.New(),
		inflight:      make(map[string]*inflightCall),
		ttl:           defaultTTL,
		negativeTTL:   defaultNegativeTTL,
		maxEntries:    defaultMaxCacheEntries,
		lookupTimeout: defaultLookupTimeout,
		lookup: func(ctx context.Context, host string) ([]netip.Addr, error) {
			return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		},
		now: time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r
}

// Resolve returns a single cached or freshly resolved IP address for host.
func (r *Resolver) Resolve(ctx context.Context, host string) (string, error) {
	ips, err := r.ResolveAll(ctx, host)
	if err != nil {
		return "", err
	}
	return ips[0], nil
}

// ResolveAll returns all cached or freshly resolved IP addresses for host.
// Concurrent misses for the same host are coalesced into a single upstream lookup.
func (r *Resolver) ResolveAll(ctx context.Context, host string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	normalized := normalizeHost(host)
	if normalized == "" {
		return nil, ErrNoAddresses
	}

	// Fast path for IP literals: no DNS lookup or cache entry needed.
	if addr, err := netip.ParseAddr(normalized); err == nil {
		return []string{addr.Unmap().String()}, nil
	}

	now := r.now()

	r.mu.Lock()
	if entry, ok := r.cache[normalized]; ok {
		if now.Before(entry.expiresAt) {
			if entry.err != nil {
				r.lru.MoveToFront(entry.elem)
				cachedErr := entry.err
				r.mu.Unlock()
				return nil, cachedErr
			}
			if len(entry.ips) > 0 {
				r.lru.MoveToFront(entry.elem)
				ips := slices.Clone(entry.ips)
				r.mu.Unlock()
				return ips, nil
			}
		}
		r.removeCacheEntryLocked(entry)
	}

	call, ok := r.inflight[normalized]
	if ok {
		call.waiters++
		r.mu.Unlock()
	} else {
		lookupCtx, lookupCancel := r.newLookupContext(ctx)
		call = &inflightCall{
			done:    make(chan struct{}),
			cancel:  lookupCancel,
			waiters: 1,
		}
		r.inflight[normalized] = call
		r.mu.Unlock()

		// Execute the shared lookup under a detached ref-counted context so
		// neither cancellation nor DeadlineExceeded on one waiter can poison
		// other live waiters sharing the flight.
		go r.runFlight(lookupCtx, lookupCancel, normalized, call)
	}

	select {
	case <-call.done:
		if call.err != nil {
			return nil, call.err
		}
		return slices.Clone(call.ips), nil
	case <-ctx.Done():
		var cancel context.CancelFunc
		r.mu.Lock()
		call.waiters--
		if call.waiters == 0 {
			if r.inflight[normalized] == call {
				delete(r.inflight, normalized)
			}
			cancel = call.cancel
		}
		r.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		return nil, ctx.Err()
	}
}

func (r *Resolver) newLookupContext(parent context.Context) (context.Context, context.CancelFunc) {
	detached := context.WithoutCancel(parent)
	if r.lookupTimeout > 0 {
		return context.WithTimeout(detached, r.lookupTimeout)
	}
	return context.WithCancel(detached)
}

func (r *Resolver) runFlight(lookupCtx context.Context, lookupCancel context.CancelFunc, host string, call *inflightCall) {
	defer lookupCancel()

	ips, err := r.doLookup(lookupCtx, host)

	r.mu.Lock()
	if r.inflight[host] == call {
		delete(r.inflight, host)
	}
	if err == nil && len(ips) > 0 {
		r.putCacheLocked(host, ips, nil, r.ttl, r.now())
	} else if r.negativeTTL > 0 && isNegativeCacheableError(err) {
		r.putCacheLocked(host, nil, err, r.negativeTTL, r.now())
	}
	call.ips = ips
	call.err = err
	close(call.done)
	r.mu.Unlock()
}

func isNegativeCacheableError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrNoAddresses) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) && dnsErr.IsNotFound {
		return true
	}
	return false
}

func (r *Resolver) doLookup(ctx context.Context, host string) ([]string, error) {
	addrs, err := r.lookup(ctx, host)
	if err != nil {
		return nil, err
	}
	if len(addrs) == 0 {
		return nil, ErrNoAddresses
	}
	ips := make([]string, 0, len(addrs))
	for _, a := range addrs {
		if !a.IsValid() {
			continue
		}
		ips = append(ips, a.Unmap().String())
	}
	if len(ips) == 0 {
		return nil, ErrNoAddresses
	}
	return ips, nil
}

// Clear removes all cached DNS entries.
func (r *Resolver) Clear() {
	r.mu.Lock()
	clear(r.cache)
	r.lru.Init()
	r.mu.Unlock()
}

// CacheLen returns the number of entries currently stored in the DNS cache.
func (r *Resolver) CacheLen() int {
	r.mu.Lock()
	n := len(r.cache)
	r.mu.Unlock()
	return n
}

func (r *Resolver) putCacheLocked(host string, ips []string, negErr error, ttl time.Duration, now time.Time) {
	expiresAt := now.Add(ttl)
	if existing, ok := r.cache[host]; ok {
		existing.ips = ips
		existing.err = negErr
		existing.expiresAt = expiresAt
		r.lru.MoveToFront(existing.elem)
		return
	}
	if r.maxEntries > 0 && len(r.cache) >= r.maxEntries {
		for e := r.lru.Back(); e != nil && len(r.cache) >= r.maxEntries; {
			prev := e.Prev()
			ent := e.Value.(*cacheEntry)
			if !now.Before(ent.expiresAt) {
				r.removeCacheEntryLocked(ent)
			}
			e = prev
		}
		for len(r.cache) >= r.maxEntries {
			back := r.lru.Back()
			if back == nil {
				break
			}
			r.removeCacheEntryLocked(back.Value.(*cacheEntry))
		}
	}
	ent := &cacheEntry{
		host:      host,
		ips:       ips,
		err:       negErr,
		expiresAt: expiresAt,
	}
	ent.elem = r.lru.PushFront(ent)
	r.cache[host] = ent
}

func (r *Resolver) removeCacheEntryLocked(ent *cacheEntry) {
	if ent.elem != nil {
		r.lru.Remove(ent.elem)
		ent.elem = nil
	}
	delete(r.cache, ent.host)
}

func normalizeHost(host string) string {
	h := strings.TrimSpace(host)
	if h == "" {
		return ""
	}
	if parsedHost, _, err := net.SplitHostPort(h); err == nil {
		h = parsedHost
	}
	if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = strings.TrimSpace(h[1 : len(h)-1])
	}
	return strings.TrimRight(strings.ToLower(h), ".")
}
