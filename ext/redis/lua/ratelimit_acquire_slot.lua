local nowMs     = tonumber(ARGV[1])
local expireMs  = tonumber(ARGV[2])
local pexpireMs = tonumber(ARGV[3])
local token     = ARGV[4]
local n         = #KEYS

-- Phase 1: Prune expired entries and check capacity across ALL constraints.
for i = 1, n do
	local maxConc = tonumber(ARGV[4 + i]) or 0
	redis.call("ZREMRANGEBYSCORE", KEYS[i], "-inf", nowMs)
	local current = redis.call("ZCARD", KEYS[i])
	if current >= maxConc then
		local earliest = redis.call("ZRANGE", KEYS[i], 0, 0, "WITHSCORES")
		local retryMs = 1
		if #earliest >= 2 then
			local exp = tonumber(earliest[2]) or 0
			if exp > nowMs then
				retryMs = exp - nowMs
			end
		end
		return {0, retryMs}
	end
end

-- Phase 2: All constraints have room; acquire atomically across all keys.
for i = 1, n do
	redis.call("ZADD", KEYS[i], expireMs, token)
	local targetPexpireMs = pexpireMs
	local latest = redis.call("ZRANGE", KEYS[i], -1, -1, "WITHSCORES")
	if #latest >= 2 then
		local maxExp = tonumber(latest[2]) or 0
		if maxExp > nowMs then
			local neededMs = (maxExp - nowMs) + 60000
			if neededMs > targetPexpireMs then
				targetPexpireMs = neededMs
			end
		end
	end
	pexpire_monotonic(KEYS[i], targetPexpireMs)
end

return {1, 0}
