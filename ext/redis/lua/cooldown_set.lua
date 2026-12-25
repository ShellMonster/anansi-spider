-- Atomic monotonic host cooldown deadline & TTL update (requires _common.lua preamble).
-- KEYS[1]: cooldown key
-- ARGV[1]: untilUnixMs (positive base-10 integer Unix epoch milliseconds)
-- ARGV[2]: ttlMs (positive base-10 integer milliseconds)
-- ARGV[3]: nowUnixMs (optional base-10 integer Unix epoch milliseconds)

local max_safe_int = 9007199254740991 -- 2^53 - 1 (exact IEEE-754 integer bound)
local max_pexpire_ms = 9223372036854  -- floor(MaxInt64 / 1e6), ~292 years

local function parse_base10_int(raw)
	if type(raw) ~= "string" then
		return nil
	end
	if not string.match(raw, "^%s*%-?%d+%s*$") then
		return nil
	end
	local n = tonumber(raw)
	if not n or n ~= n or n >= math.huge or n <= -math.huge then
		return nil
	end
	if n < -max_safe_int or n > max_safe_int then
		return nil
	end
	return n
end

local new_until = parse_base10_int(ARGV[1])
local ttl_ms = parse_base10_int(ARGV[2])
if not new_until or new_until <= 0 or not ttl_ms or ttl_ms <= 0 then
	return 0
end
if ttl_ms > max_pexpire_ms then
	ttl_ms = max_pexpire_ms
end

local now_ms = parse_base10_int(ARGV[3])

local cur_raw = redis.call("GET", KEYS[1])
local cur = parse_base10_int(cur_raw)

if cur == nil or new_until > cur then
	local cur_ttl = redis.call("PTTL", KEYS[1])
	local eff_ttl = ttl_ms
	if cur ~= nil and cur_ttl > eff_ttl then
		eff_ttl = cur_ttl
	end
	redis.call("SET", KEYS[1], string.format("%.0f", new_until), "PX", eff_ttl)
	return 1
end

-- Existing valid deadline cur >= new_until: preserve cur and ensure TTL never
-- expires before cur (including when the existing key is persistent, PTTL == -1).
if now_ms ~= nil then
	local target_ttl = ttl_ms
	if cur > now_ms then
		local rem = cur - now_ms
		if rem > target_ttl then
			target_ttl = rem
		end
	end
	if target_ttl <= max_pexpire_ms then
		pexpire_monotonic(KEYS[1], target_ttl)
	else
		pexpire_monotonic_if_finite(KEYS[1], max_pexpire_ms)
	end
else
	pexpire_monotonic_if_finite(KEYS[1], ttl_ms)
end
return 0
