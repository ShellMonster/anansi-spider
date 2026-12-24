package anansi

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	// ErrProxyPoolClosed is returned when an operation is attempted on a closed ProxyPool.
	ErrProxyPoolClosed = errors.New("anansi: proxy pool closed")
)

const (
	defaultMaxFailedTimes          = 5
	initialProxyScore              = 1.0
	defaultMaxTrackedHostsPerProxy = 4096
)

// MemoryProxyPoolOption configures a MemoryProxyPool.
type MemoryProxyPoolOption func(*MemoryProxyPool)

// WithMaxFailedTimes configures how many consecutive failed outcomes trigger
// automatic eviction of a proxy from the pool. Set <= 0 to disable eviction.
// Defaults to 5.
func WithMaxFailedTimes(n int) MemoryProxyPoolOption {
	return func(p *MemoryProxyPool) {
		p.maxFailedTimes = n
	}
}

// WithProxyDefaultCooldown sets an optional fallback cooldown duration applied
// on failed outcomes when ProxyOutcome.Cooldown is zero. Defaults to 0.
func WithProxyDefaultCooldown(d time.Duration) MemoryProxyPoolOption {
	return func(p *MemoryProxyPool) {
		if d >= 0 {
			p.defaultCooldown = d
		}
	}
}

// WithProxyClock overrides the clock used by MemoryProxyPool. Defaults to time.Now.
func WithProxyClock(fn func() time.Time) MemoryProxyPoolOption {
	return func(p *MemoryProxyPool) {
		if fn != nil {
			p.now = fn
		}
	}
}

// WithProxyMaxTrackedHosts sets the maximum number of per-host health records
// retained per proxy before oldest-access eviction runs (defaults to 4096).
func WithProxyMaxTrackedHosts(n int) MemoryProxyPoolOption {
	return func(p *MemoryProxyPool) {
		if n > 0 {
			p.maxTrackedHosts = n
		}
	}
}

type hostProxyHealth struct {
	score         float64
	ewmaLatency   time.Duration
	cooldownUntil time.Time
	lastAccess    time.Time
}

type proxyRecord struct {
	endpoint            ProxyEndpoint
	consecutiveFailures int
	globalScore         float64
	globalCooldownUntil time.Time
	hosts               map[string]*hostProxyHealth
}

// MemoryProxyPool is an in-memory ProxyPool tracking per-(proxy, host) health
// scores, cooldown windows, and consecutive-failure eviction, with Power-of-K
// candidate sampling and zero coupling to RateLimiter (ADR-04).
type MemoryProxyPool struct {
	mu              sync.RWMutex
	closed          bool
	proxies         map[string]*proxyRecord
	order           []string // dense slice of active proxy IDs for O(1) random sampling
	indexByID       map[string]int
	maxFailedTimes  int
	maxTrackedHosts int
	defaultCooldown time.Duration
	now             func() time.Time
}

var _ ProxyPool = (*MemoryProxyPool)(nil)

// NewMemoryProxyPool creates a new MemoryProxyPool initialized with proxies.
func NewMemoryProxyPool(proxies []ProxyEndpoint, opts ...MemoryProxyPoolOption) *MemoryProxyPool {
	p := &MemoryProxyPool{
		proxies:         make(map[string]*proxyRecord, len(proxies)),
		indexByID:       make(map[string]int, len(proxies)),
		maxFailedTimes:  defaultMaxFailedTimes,
		maxTrackedHosts: defaultMaxTrackedHostsPerProxy,
		now:             time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	p.Add(proxies...)
	return p
}

// Add inserts or updates one or more ProxyEndpoints in the pool.
func (p *MemoryProxyPool) Add(proxies ...ProxyEndpoint) {
	if len(proxies) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	for _, ep := range proxies {
		id := ep.ID
		if id == "" {
			id = DeriveProxyID(ep.URL)
			ep.ID = id
		}
		if id == "" {
			continue
		}
		if rec, exists := p.proxies[id]; exists {
			rec.endpoint = ep
			continue
		}
		p.proxies[id] = &proxyRecord{
			endpoint:    ep,
			globalScore: initialProxyScore,
			hosts:       make(map[string]*hostProxyHealth),
		}
		p.indexByID[id] = len(p.order)
		p.order = append(p.order, id)
	}
}

// Remove deletes a proxy by ID from the pool.
func (p *MemoryProxyPool) Remove(proxyID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.removeLocked(proxyID)
}

func (p *MemoryProxyPool) removeLocked(proxyID string) {
	idx, ok := p.indexByID[proxyID]
	if !ok {
		return
	}
	lastIdx := len(p.order) - 1
	lastID := p.order[lastIdx]
	p.order[idx] = lastID
	p.indexByID[lastID] = idx
	p.order[lastIdx] = ""
	p.order = p.order[:lastIdx]
	delete(p.indexByID, proxyID)
	delete(p.proxies, proxyID)
}

// Len returns the number of proxies currently registered in the pool.
func (p *MemoryProxyPool) Len() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.order)
}

// SampleCandidates returns up to k eligible (unexpired, non-cooled-down) proxy
// candidates for host using randomized Power-of-K-Choices sampling, ordered by
// descending health score so healthier candidates break ties first.
func (p *MemoryProxyPool) SampleCandidates(ctx context.Context, host string, k int) ([]ProxyEndpoint, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if k <= 0 {
		return nil, nil
	}

	normHost := canonicalHost(host)
	now := p.now()

	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return nil, ErrProxyPoolClosed
	}
	if len(p.order) == 0 {
		return nil, nil
	}

	eligible := make([]ScoredProxyCandidate, 0, len(p.order))
	for _, id := range p.order {
		rec := p.proxies[id]
		if !rec.endpoint.ExpiresAt.IsZero() && !rec.endpoint.ExpiresAt.After(now) {
			continue
		}
		if rec.globalCooldownUntil.After(now) {
			continue
		}
		score := rec.globalScore
		if normHost != "" {
			if hh := rec.hosts[normHost]; hh != nil {
				if hh.cooldownUntil.After(now) {
					continue
				}
				score = hh.score
			}
		}
		eligible = append(eligible, ScoredProxyCandidate{
			Endpoint: rec.endpoint,
			Score:    score,
		})
	}

	return SampleScoredProxies(eligible, k), nil
}

func (p *MemoryProxyPool) lookupEligibleProxy(ctx context.Context, host, proxyID string) (ProxyEndpoint, bool, error) {
	if err := ctx.Err(); err != nil {
		return ProxyEndpoint{}, false, err
	}
	if proxyID == "" {
		return ProxyEndpoint{}, false, nil
	}
	normHost := canonicalHost(host)
	now := p.now()

	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return ProxyEndpoint{}, false, ErrProxyPoolClosed
	}
	rec, ok := p.proxies[proxyID]
	if !ok {
		return ProxyEndpoint{}, false, nil
	}
	if !rec.endpoint.ExpiresAt.IsZero() && !rec.endpoint.ExpiresAt.After(now) {
		return ProxyEndpoint{}, false, nil
	}
	if rec.globalCooldownUntil.After(now) {
		return ProxyEndpoint{}, false, nil
	}
	if normHost != "" {
		if hh := rec.hosts[normHost]; hh != nil && hh.cooldownUntil.After(now) {
			return ProxyEndpoint{}, false, nil
		}
	}
	return rec.endpoint, true, nil
}

// Report updates proxy health score, cooldown_until, and consecutive failure count.
// Proxies reaching MaxFailedTimes consecutive failures are automatically evicted.
func (p *MemoryProxyPool) Report(ctx context.Context, outcome ProxyOutcome) {
	if ctx != nil && ctx.Err() != nil {
		return
	}
	if outcome.ProxyID == "" {
		return
	}

	normHost := canonicalHost(outcome.Host)
	now := p.now()

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return
	}
	rec, ok := p.proxies[outcome.ProxyID]
	if !ok {
		return
	}

	if outcome.Success {
		rec.consecutiveFailures = 0
		rec.globalScore = ComputeProxyScore(rec.globalScore, true, outcome.Latency)
		if normHost != "" {
			hh := p.getOrCreateHostHealthLocked(rec, normHost, now)
			if hh.ewmaLatency == 0 {
				hh.ewmaLatency = outcome.Latency
			} else if outcome.Latency > 0 {
				hh.ewmaLatency = time.Duration(float64(hh.ewmaLatency)*(1-ProxyEWMAAlpha) + float64(outcome.Latency)*ProxyEWMAAlpha)
			}
			hh.score = ComputeProxyScore(hh.score, true, outcome.Latency)
		}
	} else {
		rec.consecutiveFailures++
		if p.maxFailedTimes > 0 && rec.consecutiveFailures >= p.maxFailedTimes {
			p.removeLocked(outcome.ProxyID)
			return
		}
		rec.globalScore = ComputeProxyScore(rec.globalScore, false, outcome.Latency)
		if normHost != "" {
			hh := p.getOrCreateHostHealthLocked(rec, normHost, now)
			hh.score = ComputeProxyScore(hh.score, false, outcome.Latency)
		}
	}

	cooldown := outcome.Cooldown
	if !outcome.Success && cooldown <= 0 {
		cooldown = p.defaultCooldown
	}
	if cooldown > 0 {
		until := now.Add(cooldown)
		if normHost != "" {
			hh := p.getOrCreateHostHealthLocked(rec, normHost, now)
			if until.After(hh.cooldownUntil) {
				hh.cooldownUntil = until
			}
		} else if until.After(rec.globalCooldownUntil) {
			rec.globalCooldownUntil = until
		}
	}
}

func (p *MemoryProxyPool) getOrCreateHostHealthLocked(rec *proxyRecord, host string, now time.Time) *hostProxyHealth {
	if hh := rec.hosts[host]; hh != nil {
		hh.lastAccess = now
		return hh
	}
	maxHosts := p.maxTrackedHosts
	if maxHosts <= 0 {
		maxHosts = defaultMaxTrackedHostsPerProxy
	}
	if len(rec.hosts) >= maxHosts {
		evictHostHealthLocked(rec, now, maxHosts)
	}
	hh := &hostProxyHealth{
		score:      initialProxyScore,
		lastAccess: now,
	}
	rec.hosts[host] = hh
	return hh
}

func evictHostHealthLocked(rec *proxyRecord, now time.Time, maxHosts int) {
	// Prefer evicting the oldest non-cooling-down entry; fall back to oldest overall.
	for len(rec.hosts) >= maxHosts {
		var victimKey string
		var victimTime time.Time
		victimCooling := true
		first := true
		for k, hh := range rec.hosts {
			cooling := hh.cooldownUntil.After(now)
			if first || (!cooling && victimCooling) || (cooling == victimCooling && hh.lastAccess.Before(victimTime)) {
				first = false
				victimKey = k
				victimTime = hh.lastAccess
				victimCooling = cooling
			}
		}
		if victimKey == "" {
			break
		}
		delete(rec.hosts, victimKey)
	}
}

// Close marks the proxy pool closed and releases stored records.
func (p *MemoryProxyPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	p.proxies = nil
	p.order = nil
	p.indexByID = nil
	return nil
}
