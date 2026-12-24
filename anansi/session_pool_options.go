package anansi

import "time"

// SessionPoolOption configures a SessionPool constructed by NewSessionPool.
type SessionPoolOption func(*SessionPool)

// WithSessionMaxUses sets the maximum number of completed outcomes before a
// session automatically retires and rotates. Values <= 0 disable the cap
// (default 0).
func WithSessionMaxUses(n int) SessionPoolOption {
	return func(p *SessionPool) {
		p.maxUses = n
	}
}

// WithSessionMaxErrors sets the cumulative error threshold that automatically
// retires a session. Values <= 0 disable the error-count cap (default 3).
func WithSessionMaxErrors(n int) SessionPoolOption {
	return func(p *SessionPool) {
		p.maxErrors = n
	}
}

// WithSessionPoolTTL sets the maximum lifetime of an active session before it
// expires and rotates. Values <= 0 disable TTL expiration (default 30m).
// Named WithSessionPoolTTL because WithSessionTTL is already exported as a
// ProfilePickerOption.
func WithSessionPoolTTL(d time.Duration) SessionPoolOption {
	return func(p *SessionPool) {
		p.ttl = d
	}
}

// WithSessionMaxActive bounds the maximum number of concurrently active
// sessions tracked in the LRU table before evicting the least-recently-used
// session (default 1024).
func WithSessionMaxActive(n int) SessionPoolOption {
	return func(p *SessionPool) {
		if n > 0 {
			p.maxActive = n
		}
	}
}

// WithSessionEvictors registers one or more SessionEvictors notified whenever a
// session retires, expires, is evicted for capacity, or when Close is called.
func WithSessionEvictors(evictors ...SessionEvictor) SessionPoolOption {
	return func(p *SessionPool) {
		for _, ev := range evictors {
			p.appendEvictorLocked(ev)
		}
	}
}

// WithSessionClock overrides the clock used for session creation timestamps
// and TTL expiration checks. Defaults to time.Now.
func WithSessionClock(fn func() time.Time) SessionPoolOption {
	return func(p *SessionPool) {
		if fn != nil {
			p.now = fn
		}
	}
}
