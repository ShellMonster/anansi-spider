package anansi

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"strings"
	"time"
)

var (
	// ErrNoAvailableAccount indicates that no account in the AccountPool is
	// currently eligible for acquisition. When unavailability is temporary
	// (active lease, cooldown, use interval, daily quota, or work-hours
	// window), the returned error also wraps *EgressSaturatedError with a
	// RetryAfter hint.
	ErrNoAvailableAccount = errors.New("anansi: no available account")

	// ErrAccountPoolClosed is returned when an operation is attempted on a
	// closed AccountPool.
	ErrAccountPoolClosed = errors.New("anansi: account pool closed")
)

// AccountIDMetaKey stores the active leased Account.ID on an attempt's cloned
// Request so PolicyProvider.ResolveConstraints can enforce ScopeAccountDomain
// rate limits without altering the PolicyProvider interface.
var AccountIDMetaKey = NewMetaKey[string]("_anansi_account_id")

// accountProxyIDMetaKey stores an Account's optional pinned ProxyID on an
// attempt's cloned Request so EgressPlanner can prefer the pinned proxy.
var accountProxyIDMetaKey = NewMetaKey[string]("_anansi_account_proxy_id")

// accountHeaderKeysMetaKey records the header names stamped from Account.Headers
// so downloaders strip them on cross-origin or HTTPS->HTTP redirects (F-02).
var accountHeaderKeysMetaKey = NewMetaKey[[]string]("_anansi_account_header_keys")

// RequestAccountID returns the Account ID stamped on req, or "" if none.
func RequestAccountID(req *Request) string {
	if req == nil {
		return ""
	}
	id, _ := req.Meta(AccountIDMetaKey)
	return id
}

// AccountHeaderKeys returns a copy of the header names stamped onto req from
// Account.Headers, or nil if none were recorded.
func AccountHeaderKeys(req *Request) []string {
	if req == nil {
		return nil
	}
	keys, ok := req.Meta(accountHeaderKeysMetaKey)
	if !ok || len(keys) == 0 {
		return nil
	}
	out := make([]string, len(keys))
	copy(out, keys)
	return out
}

// Account represents a credentialed crawling identity managed by an AccountPool.
type Account struct {
	ID           string            `json:"id"`
	Username     string            `json:"username,omitempty"`
	Password     string            `json:"password,omitempty"`
	Cookies      []*http.Cookie    `json:"cookies,omitempty"`
	Headers      http.Header       `json:"headers,omitempty"`
	ProxyID      string            `json:"proxy_id,omitempty"`
	UserAgent    string            `json:"user_agent,omitempty"`
	MaxDailyUses int               `json:"max_daily_uses,omitzero"`
	UseInterval  time.Duration     `json:"use_interval,omitzero"`
	UseJitter    time.Duration     `json:"use_jitter,omitzero"`
	WorkHours    [2]int            `json:"work_hours,omitzero"` // [startHour, endHour) in [0..24); [0,0] = always active
	ExclusiveTTL time.Duration     `json:"exclusive_ttl,omitzero"`
	Meta         map[string]string `json:"meta,omitempty"`
}

// Clone returns a deep copy of a so callers cannot mutate pool-owned state.
func (a Account) Clone() Account {
	cp := a
	if len(a.Cookies) > 0 {
		cp.Cookies = make([]*http.Cookie, 0, len(a.Cookies))
		for _, c := range a.Cookies {
			if c == nil {
				continue
			}
			cc := *c
			cp.Cookies = append(cp.Cookies, &cc)
		}
	}
	if a.Headers != nil {
		cp.Headers = a.Headers.Clone()
	}
	if a.Meta != nil {
		cp.Meta = maps.Clone(a.Meta)
	}
	return cp
}

// AccountLease represents an exclusive, TTL-bounded lease on an Account.
type AccountLease struct {
	Account   Account
	Token     string
	ExpiresAt time.Time
}

// AccountOutcome reports the execution outcome of an attempt using a leased
// Account so the AccountPool can apply cooldowns, relogin, or permanent bans.
type AccountOutcome struct {
	AccountID   string
	Host        string
	Success     bool
	StatusCode  int
	Cooldown    time.Duration
	NeedRelogin bool
	Ban         bool
	Err         error
}

// AccountPool is the SPI managing leased crawling accounts, quotas, cooldowns,
// and re-authentication.
type AccountPool interface {
	Acquire(ctx context.Context, host string) (AccountLease, error)
	Report(ctx context.Context, outcome AccountOutcome) error
	Release(ctx context.Context, lease AccountLease) error
	Close() error
}

// ReloginFunc refreshes an account's session (cookies/headers/tokens) when
// AccountOutcome.NeedRelogin is reported.
type ReloginFunc func(ctx context.Context, account Account) (Account, error)

// applyAccountToRequest stamps AccountIDMetaKey, optional accountProxyIDMetaKey,
// account headers, User-Agent, and cookies onto an attempt-scoped Request copy
// without clobbering headers or cookies already explicitly specified on req.
func applyAccountToRequest(req *Request, acct Account) {
	if req == nil {
		return
	}
	if acct.ID != "" {
		_ = req.SetMeta(AccountIDMetaKey, acct.ID)
	}
	if acct.ProxyID != "" {
		_ = req.SetMeta(accountProxyIDMetaKey, acct.ProxyID)
	}

	if len(acct.Headers) > 0 || acct.UserAgent != "" || len(acct.Cookies) > 0 {
		if req.Headers == nil {
			req.Headers = make(http.Header)
		}
	}

	var stampedKeys []string
	for k, vals := range acct.Headers {
		if len(vals) == 0 {
			continue
		}
		if req.Headers.Get(k) == "" {
			for _, v := range vals {
				req.Headers.Add(k, v)
			}
			stampedKeys = append(stampedKeys, http.CanonicalHeaderKey(k))
		}
	}
	if len(stampedKeys) > 0 {
		_ = req.SetMeta(accountHeaderKeysMetaKey, stampedKeys)
	}

	if acct.UserAgent != "" && req.Headers.Get("User-Agent") == "" {
		req.Headers.Set("User-Agent", acct.UserAgent)
	}

	if len(acct.Cookies) > 0 {
		existingCookieHeader := req.Headers.Get("Cookie")
		existingNames := make(map[string]struct{})
		if existingCookieHeader != "" {
			for part := range strings.SplitSeq(existingCookieHeader, ";") {
				if name, _, ok := strings.Cut(strings.TrimSpace(part), "="); ok && name != "" {
					existingNames[name] = struct{}{}
				}
			}
		}

		var parts []string
		if existingCookieHeader != "" {
			parts = append(parts, strings.TrimSpace(existingCookieHeader))
		}
		for _, c := range acct.Cookies {
			if c == nil || c.Name == "" {
				continue
			}
			if _, exists := existingNames[c.Name]; exists {
				continue
			}
			existingNames[c.Name] = struct{}{}
			parts = append(parts, c.Name+"="+c.Value)
		}
		if len(parts) > 0 {
			req.Headers.Set("Cookie", strings.Join(parts, "; "))
		}
	}
}

func pruneAccountHostCooldownsLocked(cooldowns map[string]time.Time, now time.Time) {
	if len(cooldowns) < 64 {
		return
	}
	for h, exp := range cooldowns {
		if !now.Before(exp) {
			delete(cooldowns, h)
		}
	}
	for len(cooldowns) >= maxAccountHostCooldowns {
		var oldestHost string
		var oldestExp time.Time
		first := true
		for h, exp := range cooldowns {
			if first || exp.Before(oldestExp) {
				first = false
				oldestHost = h
				oldestExp = exp
			}
		}
		if oldestHost == "" {
			break
		}
		delete(cooldowns, oldestHost)
	}
}
