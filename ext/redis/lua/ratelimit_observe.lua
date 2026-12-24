local nowUs         = tonumber(ARGV[1])
local coldKeyMs     = tonumber(ARGV[2])
local throttled     = tonumber(ARGV[3])
local healthy       = tonumber(ARGV[4])
if throttled == 1 then
	healthy = 0
end
local retryAfterUs  = tonumber(ARGV[5])
local n             = #KEYS
local maxIntervalUs = 31536000000000 -- 1 year in us (exact in IEEE-754 float64)
local maxPexpireMs  = 31536000000    -- 1 year in ms (safe Redis PEXPIRE bound)

for i = 1, n do
	local base      = 6 + (i - 1) * 8
	local ruleRate  = tonumber(ARGV[base]) or 0
	local burst     = tonumber(ARGV[base + 1]) or 1
	local adEnabled = tonumber(ARGV[base + 2]) or 0
	local minRate   = tonumber(ARGV[base + 3]) or 0
	local maxRate   = tonumber(ARGV[base + 4]) or 0
	local beta      = tonumber(ARGV[base + 5]) or 0.5
	local step      = tonumber(ARGV[base + 6]) or 0.1
	local cdWinUs   = tonumber(ARGV[base + 7]) or 0

	if ruleRate ~= ruleRate or ruleRate == math.huge or ruleRate == -math.huge or ruleRate < 0 then
		return redis.error_reply("ERR invalid non-finite or negative rate")
	end

	local vals = redis.call("HMGET", KEYS[i], "tat", "cd", "rate")
	local storedTAT  = tonumber(vals[1]) or 0
	local storedCD   = tonumber(vals[2]) or 0
	local storedRate = tonumber(vals[3]) or 0

	if storedRate ~= storedRate or storedRate == math.huge or storedRate <= 0 then
		if ruleRate > 0 then
			storedRate = ruleRate
		else
			storedRate = 0
		end
	end

	local cooldownUs = retryAfterUs
	local changed = false

	if adEnabled == 1 and ruleRate > 0 then
		if maxRate > 0 and minRate > maxRate then
			minRate = maxRate
		end
		if maxRate > 0 and storedRate > maxRate then
			storedRate = maxRate
		end
		if throttled == 1 then
			local nextRate = storedRate * beta
			if nextRate < minRate then nextRate = minRate end
			if maxRate > 0 and nextRate > maxRate then nextRate = maxRate end
			if nextRate <= 0 then nextRate = 1e-300 end
			storedRate = nextRate
			-- Use "%.16e" (17 sig figs with explicit decimal point) so tiny rates
			-- never truncate to zero and parse identically in Redis Lua 5.1 and gopher-lua.
			redis.call("HSET", KEYS[i], "rate", string.format("%.16e", storedRate))
			changed = true
			if cooldownUs <= 0 and cdWinUs > 0 then
				cooldownUs = cdWinUs
			end
		elseif healthy == 1 then
			local nextRate = storedRate + step
			if maxRate > 0 and nextRate > maxRate then nextRate = maxRate end
			if minRate > 0 and nextRate < minRate then nextRate = minRate end
			if nextRate <= 0 then nextRate = 1e-300 end
			storedRate = nextRate
			redis.call("HSET", KEYS[i], "rate", string.format("%.16e", storedRate))
			changed = true
		end
	end

	local maxExpireUs = math.max(nowUs, storedTAT, storedCD)
	if cooldownUs > 0 then
		local untilUs = nowUs + cooldownUs
		if untilUs > storedCD then
			storedCD = untilUs
			redis.call("HSET", KEYS[i], "cd", string.format("%.0f", storedCD))
			changed = true
		end
		if storedCD > maxExpireUs then maxExpireUs = storedCD end

		local effRate = ruleRate
		if adEnabled == 1 and storedRate > 0 then
			effRate = storedRate
		end
		if effRate > 0 then
			local intervalUs = math.floor(1000000 / effRate)
			if intervalUs < 1 then intervalUs = 1 end
			if intervalUs > maxIntervalUs or intervalUs ~= intervalUs then
				intervalUs = maxIntervalUs
			end
			if burst < 1 then burst = 1 end
			local tauUs = (burst - 1) * intervalUs
			if tauUs > maxIntervalUs or tauUs ~= tauUs then
				tauUs = maxIntervalUs
			end
			local targetTAT = untilUs + tauUs
			if targetTAT > storedTAT then
				storedTAT = targetTAT
				redis.call("HSET", KEYS[i], "tat", string.format("%.0f", storedTAT))
				changed = true
			end
			if storedTAT > maxExpireUs then maxExpireUs = storedTAT end
		end
	end

	if changed then
		local pexpireMs = math.ceil((maxExpireUs - nowUs) / 1000) + 60000
		if pexpireMs < coldKeyMs then
			pexpireMs = coldKeyMs
		end
		if pexpireMs > maxPexpireMs or pexpireMs ~= pexpireMs then
			pexpireMs = maxPexpireMs
		end
		pexpire_monotonic(KEYS[i], pexpireMs)
	end
end

return 1
