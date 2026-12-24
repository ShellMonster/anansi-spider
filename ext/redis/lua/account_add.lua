-- Requires _account_state.lua preamble for parse_state / format_state.
local dataKey   = KEYS[1]
local configKey = KEYS[2]
local stateKey  = KEYS[3]
local idsKey    = KEYS[4]

local count = tonumber(ARGV[1])
for i = 0, count - 1 do
	local base = 2 + i * 3
	local id   = ARGV[base]
	local raw  = ARGV[base + 1]
	local cfg  = ARGV[base + 2]

	redis.call("HSET", dataKey, id, raw)
	redis.call("HSET", configKey, id, cfg)

	local existing = redis.call("HGET", stateKey, id)
	if not existing then
		redis.call("HSET", stateKey, id, "0|0||0|0||0|0|0||0|0")
	else
		local banned, needsRelogin, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
			cdUntilMs, nextAvailMs, reloginUntilMs, reloginTok, failCount, lastUsedMs = parse_state(existing)
		-- R-03: Credential rotation via Add clears parked needsRelogin, stale relogin
		-- lock, and stale relogin failure state/cooldown so manually refreshed accounts
		-- become usable immediately while preserving banned, active leases, daily quota,
		-- host cooldowns, and LRU position.
		if needsRelogin ~= 0 or reloginTok ~= "" or failCount > 0 then
			cdUntilMs = 0
		end
		redis.call("HSET", stateKey, id, format_state(
			banned, 0, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
			cdUntilMs, nextAvailMs, 0, "", 0, lastUsedMs
		))
	end

	redis.call("ZADD", idsKey, "NX", 0, id)
end
return count
