package anansi

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
	"uuid"
)

const (
	defaultAccountExclusiveTTL  = 30 * time.Second
	defaultReloginRetryCooldown = 5 * time.Second
	maxReloginRetryCooldown     = 5 * time.Minute
	maxAccountHostCooldowns     = 4096
)

// MemoryAccountPoolOption configures a MemoryAccountPool.
type MemoryAccountPoolOption func(*MemoryAccountPool)

// WithAccountClock overrides the clock used by MemoryAccountPool.
func WithAccountClock(fn func() time.Time) MemoryAccountPoolOption {
	return func(p *MemoryAccountPool) {
		if fn != nil {
			p.now = fn
		}
	}
}

// WithAccountLocation sets the time.Location used for WorkHours and daily
// usage rollover. Defaults to time.UTC.
func WithAccountLocation(loc *time.Location) MemoryAccountPoolOption {
	return func(p *MemoryAccountPool) {
		if loc != nil {
			p.loc = loc
		}
	}
}

// WithAccountRelogin registers a callback invoked asynchronously (outside the
// pool lock) whenever Report receives AccountOutcome.NeedRelogin == true.
func WithAccountRelogin(fn ReloginFunc) MemoryAccountPoolOption {
	return func(p *MemoryAccountPool) {
		p.reloginFn = fn
	}
}

// WithAccountJitterFunc overrides the jitter generator used for Account.UseJitter.
func WithAccountJitterFunc(fn func(time.Duration) time.Duration) MemoryAccountPoolOption {
	return func(p *MemoryAccountPool) {
		if fn != nil {
			p.jitterFn = fn
		}
	}
}

// WithDefaultExclusiveTTL sets the fallback exclusive lease TTL used when
// Account.ExclusiveTTL <= 0. Defaults to 30s.
func WithDefaultExclusiveTTL(ttl time.Duration) MemoryAccountPoolOption {
	return func(p *MemoryAccountPool) {
		if ttl > 0 {
			p.defaultExclusiveTTL = ttl
		}
	}
}

type accountState struct {
	acct            Account
	leaseToken      string
	leaseExpiresAt  time.Time
	dailyUses       int
	dayYear         int
	dayYearDay      int
	nextAvailableAt time.Time
	cooldownUntil   time.Time
	hostCooldowns   map[string]time.Time
	banned          bool
	relogging       bool
	needsRelogin    bool
	reloginFailures int
}

// MemoryAccountPool is a thread-safe in-memory AccountPool enforcing exclusive
// lease TTLs with automatic expiry reclamation, daily usage caps with calendar
// date rollover, per-account UseInterval + UseJitter pacing, optional
// WorkHours windows, per-host/global cooldowns, permanent bans, and optional
// ReloginFunc callbacks.
type MemoryAccountPool struct {
	mu                  sync.Mutex
	accounts            []*accountState
	byID                map[string]*accountState
	rrCursor            int
	closed              bool
	now                 func() time.Time
	loc                 *time.Location
	reloginFn           ReloginFunc
	jitterFn            func(time.Duration) time.Duration
	defaultExclusiveTTL time.Duration
}

var _ AccountPool = (*MemoryAccountPool)(nil)

// NewMemoryAccountPool creates a MemoryAccountPool pre-populated with accounts.
func NewMemoryAccountPool(accounts []Account, opts ...MemoryAccountPoolOption) *MemoryAccountPool {
	p := &MemoryAccountPool{
		byID:                make(map[string]*accountState, len(accounts)),
		now:                 time.Now,
		loc:                 time.UTC,
		defaultExclusiveTTL: defaultAccountExclusiveTTL,
		jitterFn: func(maxJitter time.Duration) time.Duration {
			if maxJitter <= 0 {
				return 0
			}
			return time.Duration(rand.Int64N(int64(maxJitter)))
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	p.Add(accounts...)
	return p
}

// Add inserts or replaces one or more accounts in the pool. Rotating an
// existing account resets needsRelogin, reloginFailures, and active cooldowns
// so refreshed credentials become immediately usable (matching ext/redis R-03).
func (p *MemoryAccountPool) Add(accounts ...Account) {
	if len(accounts) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, acct := range accounts {
		cp := acct.Clone()
		if cp.ID == "" {
			cp.ID = uuid.NewV7().String()
		}
		if existing, ok := p.byID[cp.ID]; ok {
			existing.acct = cp
			existing.needsRelogin = false
			existing.reloginFailures = 0
			existing.cooldownUntil = time.Time{}
			clear(existing.hostCooldowns)
			continue
		}
		st := &accountState{
			acct:          cp,
			hostCooldowns: make(map[string]time.Time),
		}
		p.accounts = append(p.accounts, st)
		p.byID[cp.ID] = st
	}
}

// Remove deletes the account with the given ID from the pool.
func (p *MemoryAccountPool) Remove(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if _, ok := p.byID[id]; !ok {
		return
	}
	delete(p.byID, id)
	for i, st := range p.accounts {
		if st.acct.ID == id {
			p.accounts = append(p.accounts[:i], p.accounts[i+1:]...)
			if p.rrCursor >= len(p.accounts) {
				p.rrCursor = 0
			}
			return
		}
	}
}

// Acquire claims an exclusive TTL-bounded lease on an eligible Account for host.
func (p *MemoryAccountPool) Acquire(ctx context.Context, host string) (AccountLease, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return AccountLease{}, err
		}
	}

	now := p.now()
	nowLoc := now.In(p.loc)
	curYear, curYearDay := nowLoc.Year(), nowLoc.YearDay()
	normHost := canonicalHost(host)

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return AccountLease{}, ErrAccountPoolClosed
	}
	n := len(p.accounts)
	if n == 0 {
		return AccountLease{}, ErrNoAvailableAccount
	}

	var earliestWait time.Duration
	hasTempUnavailable := false

	for offset := range n {
		idx := (p.rrCursor + offset) % n
		st := p.accounts[idx]

		// Permanently banned or stuck needing manual relogin.
		if st.banned || st.needsRelogin {
			continue
		}

		// Reset daily usage counter on date rollover.
		if st.dayYear != curYear || st.dayYearDay != curYearDay {
			st.dayYear = curYear
			st.dayYearDay = curYearDay
			st.dailyUses = 0
		}

		// Reclaim expired exclusive lease automatically.
		if st.leaseToken != "" && !now.Before(st.leaseExpiresAt) {
			st.leaseToken = ""
			st.leaseExpiresAt = time.Time{}
		}

		if st.relogging {
			wait := 100 * time.Millisecond
			if !hasTempUnavailable || wait < earliestWait {
				hasTempUnavailable = true
				earliestWait = wait
			}
			continue
		}

		if wait, blocked := p.accountBlockWaitLocked(st, normHost, now, nowLoc); blocked {
			if !hasTempUnavailable || wait < earliestWait {
				hasTempUnavailable = true
				earliestWait = wait
			}
			continue
		}

		// Eligible! Mint fencing token and claim exclusive lease.
		ttl := st.acct.ExclusiveTTL
		if ttl <= 0 {
			ttl = p.defaultExclusiveTTL
		}
		token := uuid.NewV7().String()
		expiresAt := now.Add(ttl)

		st.leaseToken = token
		st.leaseExpiresAt = expiresAt
		st.dailyUses++

		interval := st.acct.UseInterval
		if st.acct.UseJitter > 0 {
			interval += p.jitterFn(st.acct.UseJitter)
		}
		if interval > 0 {
			st.nextAvailableAt = now.Add(interval)
		}

		p.rrCursor = (idx + 1) % n
		return AccountLease{
			Account:   st.acct.Clone(),
			Token:     token,
			ExpiresAt: expiresAt,
		}, nil
	}

	if hasTempUnavailable {
		if earliestWait <= 0 {
			earliestWait = 10 * time.Millisecond
		}
		return AccountLease{}, fmt.Errorf("%w: %w", ErrNoAvailableAccount, &EgressSaturatedError{RetryAfter: earliestWait})
	}
	return AccountLease{}, ErrNoAvailableAccount
}

// Release releases an active exclusive AccountLease if its fencing Token
// matches the current lease holder.
func (p *MemoryAccountPool) Release(ctx context.Context, lease AccountLease) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if lease.Account.ID == "" {
		return nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrAccountPoolClosed
	}
	st, ok := p.byID[lease.Account.ID]
	if !ok {
		return nil
	}
	if st.leaseToken == lease.Token {
		st.leaseToken = ""
		st.leaseExpiresAt = time.Time{}
	}
	return nil
}

// Close marks the pool closed and clears internal state.
func (p *MemoryAccountPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	p.accounts = nil
	clear(p.byID)
	return nil
}
