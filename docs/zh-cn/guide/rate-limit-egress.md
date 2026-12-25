# 限速与代理池

**模块：** `anansi`、`ext/redis`、`ext/sql` · **GoDoc：** [pkg.go.dev/anansi](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

Anansi Spider 将限速、代理选择与登录态账号租约彻底解耦，每个子系统都可独立调优，或在单机内存版与分布式 Redis 版之间无缝替换，没有任何双向耦合（ADR-03 与 ADR-04）。

## 两阶段限速

1. **阶段一 —— 原子预检批量 GCRA（`PeekPacing` / `ReservePacing`）**：统一评估多维度 `RateConstraint`（`ScopeGlobal`、`ScopeDomain`、`ScopeTargetIP`、`ScopeAccountDomain`、`ScopeEgressIP`、`ScopeEgressDomain`）。只有全部约束都能在 `MaxInlineWait` 内满足时才原子提交配额；否则走 `NackDefer` 延迟重排，绝不扣减重试次数（不变量 3）。
2. **阶段二 —— TTL 租约并发槽（`AcquireSlot`）**：严格**只包裹** `Downloader.Download`——绝不占用在 `Sleep`、页面解析或 `ItemBuffer` 上（不变量 1）。在 `ext/redis` 中，并发槽以 UUIDv7 租约 ID 写入 ZSET，即便 Worker 宕机也能按 TTL 自动释放。
3. **反馈闭环 —— AIMD 与 `Retry-After`（`Observe`）**：通过 `AdaptiveConfig`（`MinRate`、`MaxRate`、`AdditiveStep`、`Beta`、`CooldownWindow`）动态加减速，优先遵循 HTTP `Retry-After`，并在内存版与 Redis 版限速器之间保持一致的软封禁 AIMD 降速语义。

### `RateRule` 与声明式限速策略

`RateRule` 支持等价令牌桶的 GCRA `Rate`/`Burst`、`MaxConcurrency`、可选随机抖动 `Jitter`、单桶随机请求间隔（`MinInterval`/`MaxInterval`）及 AIMD 自适应限速 `Adaptive`。既可通过 `anansi.WithRateLimit(...)` 静态声明，也可接入支持热更新的 `PolicyRegistry` / `ext/redis.RedisPolicyProvider`：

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
> 多条规则重叠时，框架通过 `StricterRateRule` 自动取更严约束；`ValidateRateRule` 与 `EffectiveAdaptiveBounds` 保证内存版与 Redis 版限速器共用同一套 SSOT 校验与边界逻辑。

## 代理与限速协同（`EgressPlanner` + `ProxyPool`）

`ProxyPool` 与 `RateLimiter` 之间**零直接依赖**，由 `EgressPlanner` 通过 **Power-of-K-Choices** 统一编排：

1. 从 `ProxyPool` 采样 `K` 个健康候选代理（单机使用 `MemoryProxyPool`，分布式使用内置零 RTT 本地原子快照缓存与可选选主 HTTP 定时刷新的 `ext/redis.ProxyPool`）。
2. 调用无副作用的 `PacingPeeker.PeekPacing` 评估并排序候选代理的预计等待时长。
3. 为最优候选代理原子提交 `RateLimiter.ReservePacing` 并返回最终 `EgressPlan`。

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

当目标站点需要带凭证抓取时，可选用单机 `MemoryAccountPool` 或带 Lua 原子令牌校验（防止超时租约误释放）的分布式 `ext/redis.AccountPool`。每个 `Account` 支持独占 TTL 租约（`ExclusiveTTL`）、每日配额（`MaxDailyUses`）、调用间隔（`UseInterval` + `UseJitter`）、支持夏令时的工作时段 `WorkHours`（`[startHour, endHour)`）、无锁自动重登 `ReloginFunc` 以及可选代理亲和 `Account.ProxyID`：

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

## 域名熔断（`HostBreaker`）

挂载 `anansi.BreakerMiddleware(breaker)` 即可在源站持续报错时触发指数退避冷却（通过 `WithBreakerBase`、`WithBreakerMax` 调优，并通过 `WithBreakerMaxHosts` 控制内存表上限）。如需多副本或重启后共享域名冷却状态，可接入分布式 `CooldownStore`（`WithBreakerCooldownStore`）——开箱支持 `ext/redis.NewCooldownStore`、`ext/sql.NewPostgresCooldownStore` 与 `ext/sql.NewMySQLCooldownStore`。

> [!TIP]
> 本地 `ErrHostCoolingDown` 短路不会发出真实网络请求，也绝不会污染 `EgressPlanner`、`ProxyPool` 或 `AccountPool`；在 `Engine` 中会自动转为 `NackDefer` + `CooldownBucket` 延后重试（不扣减重试次数，不变量 3）。

## 下一步

- [反爬、会话与 TLS 指纹](anti-bot-sessions.md) — 将软封禁反馈联动至 AIMD 降速、`SessionPool` 与分布式 `CooldownStore`
- [数据入库与文件下载](pipelines-storage.md) — 配置 PostgreSQL/MySQL 关系型队列与冷却存储
- [架构设计 v5](/zh-cn/reference/architecture.md) — 查阅 ADR-03、ADR-04 与 Redis Lua 限速设计
