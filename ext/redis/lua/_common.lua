-- Shared Lua utilities prepended at load time by scripts.go (SSOT-22).

-- Monotonically extends key's TTL so a shorter lease never shortens a longer
-- existing TTL. Keys without a TTL (PTTL == -1) receive ttl_ms.
local function pexpire_monotonic(key, ttl_ms)
	if not ttl_ms or ttl_ms <= 0 then
		return 0
	end
	local cur_ttl = redis.call("PTTL", key)
	if cur_ttl < ttl_ms then
		return redis.call("PEXPIRE", key, ttl_ms)
	end
	return 1
end

-- Monotonically extends key's TTL only when key already has a finite TTL
-- (cur_ttl >= 0), leaving persistent keys (cur_ttl == -1) untouched.
local function pexpire_monotonic_if_finite(key, ttl_ms)
	if not ttl_ms or ttl_ms <= 0 then
		return 0
	end
	local cur_ttl = redis.call("PTTL", key)
	if cur_ttl >= 0 and cur_ttl < ttl_ms then
		return redis.call("PEXPIRE", key, ttl_ms)
	end
	return 1
end
