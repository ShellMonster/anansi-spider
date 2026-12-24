package redis

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

const (
	defaultAccountExclusiveTTL = 30 * time.Second
	defaultAccountReloginTTL   = 30 * time.Second
	reloginFinishTimeout       = 5 * time.Second
)

// AccountPoolConfig configures the distributed Lua-fenced Redis AccountPool.
type AccountPoolConfig struct {
	Client              goredis.UniversalClient
	Spider              string
	Clock               func() time.Time
	Location            *time.Location                    // defaults to time.UTC (WorkHours & daily rollover)
	ReloginFunc         anansi.ReloginFunc                // optional; invoked outside Redis lock on NeedRelogin
	ReloginTTL          time.Duration                     // TTL on distributed relogging lock (default 30s)
	JitterFunc          func(time.Duration) time.Duration // optional; defaults to uniform [0, maxJitter)
	DefaultExclusiveTTL time.Duration                     // fallback lease TTL when Account.ExclusiveTTL <= 0 (default 30s)
}

// AccountPool is a distributed, Redis Cluster-compatible anansi.AccountPool
// using atomic Lua scripts under a single Hash Tag {anansi:<spider>:accounts}.
// It enforces exclusive TTL leasing with monotonic fencing tokens, LRU/fair
// acquisition, daily usage quotas with calendar-day rollover, UseInterval +
// UseJitter pacing, daytime and overnight WorkHours windows, monotonic global
// and per-host cooldowns, permanent bans, and lock-free ReloginFunc execution.
type AccountPool struct {
	client              goredis.UniversalClient
	tag                 string
	dataKey             string
	configKey           string
	stateKey            string
	hostCDKey           string
	idsKey              string
	seqKey              string
	clock               func() time.Time
	loc                 *time.Location
	reloginFn           anansi.ReloginFunc
	reloginTTL          time.Duration
	jitterFn            func(time.Duration) time.Duration
	defaultExclusiveTTL time.Duration

	closed atomic.Bool
}

var _ anansi.AccountPool = (*AccountPool)(nil)

// NewAccountPool constructs a distributed Redis AccountPool.
func NewAccountPool(cfg AccountPoolConfig) (*AccountPool, error) {
	if cfg.Client == nil {
		return nil, ErrNilClient
	}

	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	loc := cfg.Location
	if loc == nil {
		loc = time.UTC
	}
	defaultTTL := cfg.DefaultExclusiveTTL
	if defaultTTL <= 0 {
		defaultTTL = defaultAccountExclusiveTTL
	}
	reloginTTL := cfg.ReloginTTL
	if reloginTTL <= 0 {
		reloginTTL = defaultAccountReloginTTL
	}

	tag := featureTag(cfg.Spider, "accounts")
	return &AccountPool{
		client:              cfg.Client,
		tag:                 tag,
		dataKey:             tag + ":data",
		configKey:           tag + ":config",
		stateKey:            tag + ":state",
		hostCDKey:           tag + ":host_cd",
		idsKey:              tag + ":ids",
		seqKey:              tag + ":seq",
		clock:               clock,
		loc:                 loc,
		reloginFn:           cfg.ReloginFunc,
		reloginTTL:          reloginTTL,
		jitterFn:            cfg.JitterFunc,
		defaultExclusiveTTL: defaultTTL,
	}, nil
}

// Add inserts or updates accounts atomically in Redis (idempotent: existing
// runtime state and LRU position are preserved when updating an existing ID).
func (p *AccountPool) Add(ctx context.Context, accounts ...anansi.Account) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	} else {
		ctx = context.Background()
	}
	if p.closed.Load() {
		return anansi.ErrAccountPoolClosed
	}
	if len(accounts) == 0 {
		return nil
	}

	args := make([]any, 0, 1+len(accounts)*3)
	args = append(args, len(accounts))
	for _, acct := range accounts {
		cp := acct.Clone()
		if cp.ID == "" {
			cp.ID = uuid.NewV7().String()
		}
		raw, err := anansi.MarshalWire(cp)
		if err != nil {
			return fmt.Errorf("anansi/redis: marshal account %q: %w", cp.ID, err)
		}
		args = append(args, cp.ID, string(raw), formatAccountConfig(cp))
	}

	keys := []string{p.dataKey, p.configKey, p.stateKey, p.idsKey}
	if err := accountAddScript.Run(ctx, p.client, keys, args...).Err(); err != nil {
		return fmt.Errorf("anansi/redis: add accounts: %w", err)
	}
	return nil
}

// Remove atomically deletes an account's data, config, state, per-host
// cooldowns, and LRU index entry from Redis.
func (p *AccountPool) Remove(ctx context.Context, accountID string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	} else {
		ctx = context.Background()
	}
	if p.closed.Load() {
		return anansi.ErrAccountPoolClosed
	}
	if accountID == "" {
		return nil
	}

	keys := []string{p.dataKey, p.configKey, p.stateKey, p.hostCDKey, p.idsKey}
	if err := accountRemoveScript.Run(ctx, p.client, keys, accountID).Err(); err != nil {
		return fmt.Errorf("anansi/redis: remove account %q: %w", accountID, err)
	}
	return nil
}

// Acquire atomically claims an exclusive TTL-bounded lease on the
// least-recently-used eligible Account for host.
func (p *AccountPool) Acquire(ctx context.Context, host string) (anansi.AccountLease, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return anansi.AccountLease{}, err
		}
	} else {
		ctx = context.Background()
	}
	if p.closed.Load() {
		return anansi.AccountLease{}, anansi.ErrAccountPoolClosed
	}

	now := p.clock()
	nowMs := now.UnixMilli()
	nowLoc := now.In(p.loc)
	todayDate := nowLoc.Format("20060102")
	curHour := nowLoc.Hour()
	msIntoHour := int64(nowLoc.Minute())*60_000 + int64(nowLoc.Second())*1_000 + int64(nowLoc.Nanosecond())/1_000_000
	nextMidnightMs := time.Date(nowLoc.Year(), nowLoc.Month(), nowLoc.Day()+1, 0, 0, 0, 0, p.loc).UnixMilli()
	normHost := anansi.CanonicalHost(host)

	var jitterRatio float64
	if p.jitterFn != nil {
		const sampleBase = time.Second
		jitterRatio = float64(p.jitterFn(sampleBase)) / float64(sampleBase)
		if jitterRatio < 0 {
			jitterRatio = 0
		} else if jitterRatio > 1 {
			jitterRatio = 1
		}
	} else {
		jitterRatio = rand.Float64()
	}

	keys := []string{p.dataKey, p.configKey, p.stateKey, p.hostCDKey, p.idsKey, p.seqKey}
	waitTable := computeWorkHoursWaitTable(nowLoc)
	args := make([]any, 0, 8+24)
	args = append(args,
		normHost,
		nowMs,
		todayDate,
		curHour,
		msIntoHour,
		nextMidnightMs,
		p.defaultExclusiveTTL.Milliseconds(),
		strconv.FormatFloat(jitterRatio, 'f', 6, 64),
	)
	for h := range 24 {
		args = append(args, waitTable[h])
	}
	res, err := accountAcquireScript.Run(ctx, p.client, keys, args...).StringSlice()
	if err != nil {
		return anansi.AccountLease{}, fmt.Errorf("anansi/redis: acquire account: %w", err)
	}
	if len(res) == 0 {
		return anansi.AccountLease{}, anansi.ErrNoAvailableAccount
	}

	switch res[0] {
	case "ok":
		if len(res) < 5 {
			return anansi.AccountLease{}, fmt.Errorf("anansi/redis: unexpected acquire response length %d", len(res))
		}
		acct, err := anansi.UnmarshalWire[anansi.Account]([]byte(res[4]))
		if err != nil {
			return anansi.AccountLease{}, fmt.Errorf("anansi/redis: unmarshal account %q: %w", res[1], err)
		}
		if acct.ID == "" {
			acct.ID = res[1]
		}
		expMs, err := strconv.ParseInt(res[3], 10, 64)
		if err != nil {
			return anansi.AccountLease{}, fmt.Errorf("anansi/redis: parse lease expiry: %w", err)
		}
		return anansi.AccountLease{
			Account:   acct,
			Token:     res[2],
			ExpiresAt: time.UnixMilli(expMs),
		}, nil
	case "temp":
		var waitMs int64 = 10
		if len(res) >= 2 {
			if parsed, err := strconv.ParseInt(res[1], 10, 64); err == nil && parsed > 0 {
				waitMs = parsed
			}
		}
		return anansi.AccountLease{}, fmt.Errorf("%w: %w", anansi.ErrNoAvailableAccount, &anansi.EgressSaturatedError{
			RetryAfter: time.Duration(waitMs) * time.Millisecond,
		})
	default:
		return anansi.AccountLease{}, anansi.ErrNoAvailableAccount
	}
}

// Close marks the AccountPool closed (idempotent). It does not close the
// caller-owned Redis client.
func (p *AccountPool) Close() error {
	p.closed.Store(true)
	return nil
}

// computeWorkHoursWaitTable computes, for each WorkHours start hour h in [0..23],
// the exact millisecond wait from nowLoc until the next h:00 in nowLoc.Location(),
// honoring DST spring-forward and fall-back transitions via anansi.WorkHoursWait (R-07).
func computeWorkHoursWaitTable(nowLoc time.Time) [24]int64 {
	var table [24]int64
	for h := range 24 {
		wait, outside := anansi.WorkHoursWait([2]int{h, h + 1}, nowLoc)
		if !outside {
			continue
		}
		ms := int64((wait + time.Millisecond - 1) / time.Millisecond)
		if ms < 1 {
			ms = 1
		}
		table[h] = ms
	}
	return table
}
