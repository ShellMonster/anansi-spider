# 限速、代理池与账号池

Anansi Spider 将限速、代理选择与登录态账号租约彻底解耦，各子系统均可独立调优或在内存版与 Redis 分布式版之间自由替换，零双向耦合（ADR-03 与 ADR-04）。

## 两阶段限速（GCRA + TTL 并发槽）

1. **阶段一 —— 原子干跑批量 GCRA（`PeekPacing` / `ReservePacing`）**：统一评估多维度 `RateConstraint`（`ScopeGlobal`、`ScopeDomain`、`ScopeTargetIP`、`ScopeAccountDomain`、`ScopeEgressIP`、`ScopeEgressDomain`）。仅当所有约束均在 `MaxInlineWait` 内可满足时才原子提交 TAT；否则通过 `NackDefer` 延迟调度，且不递增 `Lease.Failures`（不变量 3）。
2. **阶段二 —— TTL 租约并发槽（`AcquireSlot`）**：严格**只包裹** `Downloader.Download`——绝不包裹 `Sleep`、`Parse` 或 `ItemBuffer`（不变量 1）。在 `ext/redis` 中并发槽存储于以 UUIDv7 租约 ID 为成员的 ZSET 中，Worker 崩溃后按 TTL 自动过期释放。
3. **反馈环 —— AIMD 与 `Retry-After`（`Observe`）**：通过 `AdaptiveConfig`（`MinRate`、`MaxRate`、`AdditiveStep`、`Beta`、`CooldownWindow`）自适应调整速率，遵循 HTTP `Retry-After`，并在 `MemoryRateLimiter` 与 `ext/redis.RateLimiter` 间保持一致的 SoftBlock AIMD 降速语义。

### `RateRule` 与声明式限速策略

`RateRule` 支持等价令牌桶的 GCRA `Rate`/`Burst`、`MaxConcurrency`、可选抖动 `Jitter`、单桶随机请求间隔（`MinInterval`/`MaxInterval`）及 AIMD `Adaptive`。可通过 `anansi.WithRateLimit(...)` 静态声明，或接入支持热更新的 `PolicyRegistry` / `ext/redis.RedisPolicyProvider`：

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

> 重叠规则通过 `StricterRateRule` 按更严格策略合并，`ValidateRateRule` 与 `EffectiveAdaptiveBounds` 确保内存版与 Redis 版限速器共用同一套 SSOT 校验与边界规则。

## 解耦出口编排（`EgressPlanner` + `ProxyPool`）

`ProxyPool` 与 `RateLimiter` 之间**零直接引用**，由 `EgressPlanner` 通过 **Power-of-K-Choices** 单向编排：

1. 从 `ProxyPool` 采样 `K` 个健康代理候选（单机 `MemoryProxyPool`，或内置零 RTT 本地原子快照缓存与可选选主 HTTP API 刷新器的 `ext/redis.ProxyPool`）。
2. 调用无副作用的 `PacingPeeker.PeekPacing` 对候选代理评分排序。
3. 对最优候选原子提交 `RateLimiter.ReservePacing` 并返回 `EgressPlan`。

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

## 登录态账号池（`AccountPool`）

当目标站点需要带凭证会话时，使用单机 `MemoryAccountPool` 或 Lua 围栏保护的分布式 `ext/redis.AccountPool`。每个 `Account` 支持：

- **独占 TTL 租约**（`ExclusiveTTL` / `DefaultExclusiveTTL`）与单调围栏 Token，防止多个并发 Worker 冲突复用同一账号。
- **按日配额**（`MaxDailyUses`），支持按时区自然日自动清零。
- **使用间隔与工作时段**：`UseInterval` + `UseJitter` 及兼容夏令时的 `WorkHours`（`[startHour, endHour)`）。
- **无锁重登**：当账号上报 `NeedRelogin` 时，`ReloginFunc` 在池锁与 Redis 锁之外执行，不阻塞其他账号调度。
- **代理亲和**：配置 `Account.ProxyID` 后，优先绑定账号专属出口代理（优先级高于 `SessionPool` 亲和）。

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

## 域名熔断（`HostBreaker` + `CooldownStore`）

挂载 `anansi.BreakerMiddleware(breaker)` 即可在源站异常时触发指数退避冷却（`WithBreakerBase`、`WithBreakerMax`，并通过 `WithBreakerMaxHosts` 限制内存表上限）。可选挂载分布式 `CooldownStore`（`WithBreakerCooldownStore`）——支持 `ext/redis.NewCooldownStore`、`ext/sql.NewPostgresCooldownStore` 与 `ext/sql.NewMySQLCooldownStore`——在进程重启或多副本间共享单调冷却截止时间（参见 [软封禁、会话与 TLS 指纹](anti-bot-sessions.md) 与 [管线、增量与 Blob 存储](pipelines-storage.md)）。

本地 `ErrHostCoolingDown` 短路绝不会污染 `EgressPlanner`、`ProxyPool` 或 `AccountPool`；在 `Engine` 中会干净地走 `NackDefer` + `CooldownBucket` 延后重排（不变量 3）。
