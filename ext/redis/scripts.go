package redis

import (
	"embed"
	"fmt"
	"strings"

	goredis "github.com/redis/go-redis/v9"
)

//go:embed lua/*.lua lua/_common.lua lua/_account_state.lua
var luaScriptsFS embed.FS

func mustReadLuaSource(name string) string {
	src, err := luaScriptsFS.ReadFile("lua/" + name)
	if err != nil {
		panic(fmt.Sprintf("anansi/redis: missing embedded lua script %q: %v", name, err))
	}
	return string(src)
}

func mustLoadLuaScript(name string, preambles ...string) *goredis.Script {
	if len(preambles) == 0 {
		return goredis.NewScript(mustReadLuaSource(name))
	}
	var sb strings.Builder
	for _, p := range preambles {
		sb.WriteString(mustReadLuaSource(p))
		sb.WriteByte('\n')
	}
	sb.WriteString(mustReadLuaSource(name))
	return goredis.NewScript(sb.String())
}

// --- Mercator Frontier Lua Scripts (EVALSHA auto-cached by go-redis) ---

var (
	// frontierPushScript atomically deduplicates (by reqID and active_fp), writes
	// payload/meta, pushes into the per-bucket priority ZSET, and schedules the bucket.
	frontierPushScript = mustLoadLuaScript("frontier_push.lua")

	// frontierPopScript atomically reclaims expired inflight leases, promotes due
	// delayed items, and round-robin pops from eligible buckets with fresh fencing tokens.
	frontierPopScript = mustLoadLuaScript("frontier_pop.lua")

	// frontierExtendScript verifies Lease.Token atomically before extending expiry.
	frontierExtendScript = mustLoadLuaScript("frontier_extend.lua", "_common.lua")

	// frontierAckScript verifies Lease.Token atomically and deletes inflight,
	// payload, meta, and active_fp entries in the same script.
	frontierAckScript = mustLoadLuaScript("frontier_ack.lua")

	// frontierNackScript verifies Lease.Token atomically and disposes each lease:
	// action 0 = NackDefer (preserves failures), 1 = NackRetry (increments failures
	// and optionally replaces payload/fingerprint/bucket on the same shard),
	// 2 = NackDeadLetter (atomic full cleanup), 3 = cross-shard NackRetry move-out
	// (fencing-verified cleanup on old shard returning {idx, del, fail+1}).
	frontierNackScript = mustLoadLuaScript("frontier_nack.lua")

	// frontierMoveInScript atomically inserts cross-shard moved NackRetry requests
	// into their destination shard, preserving deliveries/failures and ref-counting active_fp.
	frontierMoveInScript = mustLoadLuaScript("frontier_move_in.lua")

	// frontierCooldownScript updates bucket cooldown in O(log B) without touching :payload.
	frontierCooldownScript = mustLoadLuaScript("frontier_cooldown.lua")
)

// --- ProxyPool Lua Scripts (single-slot Hash Tag {anansi:<spider>:proxy}) ---

var (
	// proxyReportScript atomically updates consecutive failures, global/host EWMA
	// scores, per-host tag_proxy cooldown, and evicts proxies reaching maxFailed
	// along with all of their per-host cooldown and score entries.
	// Returns:
	//   - {"0"} when proxyID is absent from poolKey
	//   - {"-1"} when proxyID is evicted
	//   - {"1", gScore, gCD, hScore, hCD} on update
	proxyReportScript = mustLoadLuaScript("proxy_report.lua")

	// proxyRemoveScript atomically removes a proxy from poolKey and metaKey along
	// with all of its per-host fields in hostCooldownKey and hostScoreKey.
	proxyRemoveScript = mustLoadLuaScript("proxy_remove.lua")

	// proxyPruneScript atomically deletes expired poolKey entries matching the
	// exact observed JSON value (preventing races with concurrent Add updates) and
	// prunes orphaned meta/host_cd/host_score fields as well as expired cooldowns.
	proxyPruneScript = mustLoadLuaScript("proxy_prune.lua")
)

// --- Distributed AccountPool Lua Scripts (single-slot Hash Tag {anansi:<spider>:accounts}) ---

var (
	accountAddScript           = mustLoadLuaScript("account_add.lua", "_account_state.lua")
	accountRemoveScript        = mustLoadLuaScript("account_remove.lua")
	accountAcquireScript       = mustLoadLuaScript("account_acquire.lua", "_account_state.lua")
	accountReportScript        = mustLoadLuaScript("account_report.lua", "_account_state.lua")
	accountReloginFinishScript = mustLoadLuaScript("account_relogin_finish.lua", "_account_state.lua")
	accountReleaseScript       = mustLoadLuaScript("account_release.lua", "_account_state.lua")
)

// --- Deduplication Lua Scripts (BloomFilter & ExpireFilter) ---

var (
	bloomPinMetaScript        = mustLoadLuaScript("dedup_bloom_pin_meta.lua")
	bloomNativeContainsScript = mustLoadLuaScript("dedup_bloom_native_contains.lua")
	bloomNativeAddScript      = mustLoadLuaScript("dedup_bloom_native_add.lua")
	expireContainsScript      = mustLoadLuaScript("dedup_expire_contains.lua")
	expireAddScript           = mustLoadLuaScript("dedup_expire_add.lua", "_common.lua")
)

// --- Two-Phase RateLimiter Lua Scripts (EVALSHA auto-cached) ---

var (
	// rlPacingScript executes dry-run atomic batch GCRA across KEYS[1..N].
	// Uses microsecond timestamps formatted via "%.0f" to preserve exact 53-bit integer precision.
	rlPacingScript = mustLoadLuaScript("ratelimit_pacing.lua", "_common.lua")

	// rlAcquireSlotScript prunes expired slots, verifies capacity across ALL keys,
	// and only adds the slot token if EVERY key has available capacity.
	rlAcquireSlotScript = mustLoadLuaScript("ratelimit_acquire_slot.lua", "_common.lua")

	// rlReleaseSlotScript removes only the caller's unique slot token from all keys.
	rlReleaseSlotScript = mustLoadLuaScript("ratelimit_release_slot.lua")

	// rlObserveScript updates AIMD rate and Retry-After/CooldownWindow TAT pushback.
	rlObserveScript = mustLoadLuaScript("ratelimit_observe.lua", "_common.lua")
)

// --- Fencing DistributedLock Lua Scripts ---

var (
	// lockRenewScript verifies fencing token and monotonically extends lock TTL.
	lockRenewScript = mustLoadLuaScript("lock_renew.lua", "_common.lua")

	// lockReleaseScript verifies fencing token atomically before deleting the lock.
	lockReleaseScript = mustLoadLuaScript("lock_release.lua")
)

// --- HostBreaker CooldownStore Lua Scripts (EVALSHA auto-cached) ---

var (
	// cooldownSetScript atomically and monotonically updates a host cooldown
	// deadline and its key TTL without ever shortening an existing longer
	// deadline or TTL.
	cooldownSetScript = mustLoadLuaScript("cooldown_set.lua", "_common.lua")
)
