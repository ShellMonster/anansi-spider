# Rate Limits & Egress

**Modules:** `anansi`, `ext/redis`, `ext/sql` · **GoDoc:** [pkg.go.dev/anansi](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

Anansi Spider decouples rate limiting, proxy selection, and credentialed account leasing so each subsystem can be tuned or swapped between in-memory and Redis without cross-coupling (ADR-03 & ADR-04).

## Two-Phase Rate Limiting

1. **Phase 1 — Atomic Dry-Run Batch GCRA (`PeekPacing` / `ReservePacing`)**: Evaluates all `RateConstraint`s across scopes (`ScopeGlobal`, `ScopeDomain`, `ScopeTargetIP`, `ScopeAccountDomain`, `ScopeEgressIP`, `ScopeEgressDomain`). TATs are committed only if every constraint fits within `MaxInlineWait`; otherwise the lease is deferred via `NackDefer` without incrementing `Lease.Failures` (Invariant 3).
2. **Phase 2 — TTL-Leased Concurrency Slot (`AcquireSlot`)**: Wraps **only** `Downloader.Download` — never `Sleep`, `Parse`, or `ItemBuffer` (Invariant 1). In `ext/redis`, slots live in a ZSET keyed by UUIDv7 lease ID with automatic TTL expiry on worker crash.
3. **Feedback — AIMD & `Retry-After` (`Observe`)**: Adjusts rate dynamically via `AdaptiveConfig` (`MinRate`, `MaxRate`, `AdditiveStep`, `Beta`, `CooldownWindow`), honors HTTP `Retry-After`, and enforces SoftBlock AIMD parity across both `MemoryRateLimiter` and `ext/redis.RateLimiter`.

### `RateRule` & Declarative Policies

`RateRule` supports token-bucket-equivalent GCRA `Rate`/`Burst`, `MaxConcurrency`, optional `Jitter`, randomized per-bucket spacing (`MinInterval`/`MaxInterval`), and AIMD `Adaptive`. Combine rules via `anansi.WithRateLimit(...)` or a hot-swappable `PolicyRegistry` / `ext/redis.RedisPolicyProvider`:

```go
package main

import (
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func buildRatePolicy() []anansi.PolicyRule {
	return []anansi.PolicyRule{
		anansi.GlobalPolicyRule(anansi.RateRule{
			Rate:           200,
			Burst:          40,
			MaxConcurrency: 64,
		}),
		anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           5,
			Burst:          5,
			MaxConcurrency: 4,
			MinInterval:    150 * time.Millisecond,
			MaxInterval:    400 * time.Millisecond,
			Adaptive: anansi.AdaptiveConfig{
				Enabled:        true,
				MinRate:        1,
				MaxRate:        20,
				AdditiveStep:   0.5,
				Beta:           0.5,
				CooldownWindow: 15 * time.Second,
			},
		}),
		anansi.DomainPolicyRule("*.api.example.com", anansi.RateRule{
			Rate:           10,
			Burst:          10,
			MaxConcurrency: 8,
		}),
	}
}
```

> [!NOTE]
> `StricterRateRule` merges overlapping rules conservatively, and `ValidateRateRule` / `EffectiveAdaptiveBounds` ensure shared SSOT bounds across memory and Redis limiters.

## Decoupled Egress & `ProxyPool`

`ProxyPool` and `RateLimiter` have **zero references to each other**. `EgressPlanner` orchestrates them unidirectionally via **Power-of-K-Choices**:

1. Samples `K` healthy proxy candidates from `ProxyPool` (`MemoryProxyPool` or `ext/redis.ProxyPool` backed by a zero-RTT local atomic snapshot cache and optional leader-locked HTTP API refresher).
2. Ranks candidates non-mutatingly with `PacingPeeker.PeekPacing`.
3. Commits `RateLimiter.ReservePacing` on the best candidate and returns an `EgressPlan`.

```go
package main

import (
	"context"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

func buildRedisEgress(ctx context.Context, rdb goredis.UniversalClient) (*anansi.EgressPlanner, func(), error) {
	proxies, err := extredis.NewProxyPool(ctx, extredis.ProxyPoolConfig{
		Client:          rdb,
		Spider:          "catalog",
		MaxFailedTimes:  5,
		DefaultCooldown: 30 * time.Second,
		RefreshInterval: time.Second,
	})
	if err != nil {
		return nil, nil, err
	}

	limiter, err := extredis.NewRateLimiter(extredis.RateLimiterConfig{
		Client:        rdb,
		Spider:        "catalog",
		MaxInlineWait: 2 * time.Second,
	})
	if err != nil {
		_ = proxies.Close()
		return nil, nil, err
	}

	policy := anansi.NewPolicyRegistry().
		DefaultRule(anansi.RateRule{Rate: 5, Burst: 5, MaxConcurrency: 4}).
		EgressDomainRule(anansi.RateRule{Rate: 2, Burst: 2, MaxConcurrency: 2})

	planner := anansi.NewEgressPlanner(
		policy,
		limiter,
		anansi.WithPlannerProxyPool(proxies),
		anansi.WithChoiceK(3),
	)
	return planner, func() {
		_ = limiter.Close()
		_ = proxies.Close()
	}, nil
}
```

## Credentialed Accounts (`AccountPool`)

Use `MemoryAccountPool` (single-node) or Lua-fenced `ext/redis.AccountPool` (distributed) when targets require logged-in sessions. Each `Account` enforces exclusive TTL leases (`ExclusiveTTL`), daily quotas (`MaxDailyUses`), spacing (`UseInterval` + `UseJitter`), DST-aware `WorkHours` (`[startHour, endHour)`), lock-free `ReloginFunc`, and optional `Account.ProxyID` affinity:

```go
package main

import (
	"net/http"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func buildMemoryAccountPool() *anansi.MemoryAccountPool {
	return anansi.NewMemoryAccountPool(
		[]anansi.Account{
			{
				ID:           "acct-1",
				Headers:      http.Header{"Authorization": []string{"Bearer token-1"}},
				MaxDailyUses: 500,
				UseInterval:  2 * time.Second,
				UseJitter:    500 * time.Millisecond,
				WorkHours:    [2]int{8, 22},
				ExclusiveTTL: 30 * time.Second,
			},
		},
		anansi.WithDefaultExclusiveTTL(30*time.Second),
	)
}
```

## Circuit Breaking (`HostBreaker`)

Attach `anansi.BreakerMiddleware(breaker)` to trip exponential host cooldowns (`WithBreakerBase`, `WithBreakerMax`, bounded host map via `WithBreakerMaxHosts`). Optionally attach a distributed `CooldownStore` (`WithBreakerCooldownStore`) backed by `ext/redis.NewCooldownStore`, `ext/sql.NewPostgresCooldownStore`, or `ext/sql.NewMySQLCooldownStore` to share monotonic cooldown deadlines across restarts and replicas.

> [!TIP]
> Local `ErrHostCoolingDown` short-circuits never hit the network and never poison `EgressPlanner`, `ProxyPool`, or `AccountPool`; in `Engine`, they defer cleanly via `NackDefer` + `CooldownBucket` (Invariant 3).

## Next Steps

- [Anti-Bot, Sessions & TLS](anti-bot-sessions.md) — Feed `SoftBlockError` signals into AIMD backoff, `SessionPool`, and distributed `CooldownStore`
- [Pipelines, Delta & Blobs](pipelines-storage.md) — Wire PostgreSQL/MySQL relational frontiers & cooldown stores
- [Architecture v5](/reference/architecture.md) — Review ADR-03, ADR-04, and Redis Lua rate-limit layouts
