-- Atomic monotonic host cooldown deadline & TTL update (requires _common.lua preamble).
-- KEYS[1]: cooldown key
-- ARGV[1]: untilUnixMs (int64 Unix epoch milliseconds)
-- ARGV[2]: ttlMs (positive integer milliseconds)
local new_until = tonumber(ARGV[1])
local ttl_ms = tonumber(ARGV[2])
if not new_until or not ttl_ms or ttl_ms <= 0 then
	return 0
end

local cur_raw = redis.call("GET", KEYS[1])
local cur = nil
if cur_raw then
	cur = tonumber(cur_raw)
end

if cur == nil or new_until > cur then
	local cur_ttl = redis.call("PTTL", KEYS[1])
	local eff_ttl = ttl_ms
	if cur_ttl > eff_ttl then
		eff_ttl = cur_ttl
	end
	redis.call("SET", KEYS[1], ARGV[1], "PX", eff_ttl)
	return 1
end

pexpire_monotonic(KEYS[1], ttl_ms)
return 0
