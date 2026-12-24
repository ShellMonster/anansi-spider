local nowUs         = tonumber(ARGV[1])
local maxInlineUs   = tonumber(ARGV[2])
local coldKeyMs     = tonumber(ARGV[3])
local peekOnly      = tonumber(ARGV[4])
local n             = #KEYS
local maxIntervalUs = 31536000000000 -- 1 year in us (exact in IEEE-754 float64)
local maxPexpireMs  = 31536000000    -- 1 year in ms (safe Redis PEXPIRE bound)

local proposed = {}
local active   = {}
local maxWait  = 0
local limIdx   = 0

-- Phase 1: Dry-run across all constraints.
for i = 1, n do
	local base       = 5 + (i - 1) * 4
	local ruleRate   = tonumber(ARGV[base]) or 0
	local burst      = tonumber(ARGV[base + 1]) or 1
	local jitterUs   = tonumber(ARGV[base + 2]) or 0
	local adaptiveOn = tonumber(ARGV[base + 3]) or 0

	if ruleRate ~= ruleRate or ruleRate == math.huge or ruleRate == -math.huge or ruleRate < 0 then
		return redis.error_reply("ERR invalid non-finite or negative rate")
	end

	local vals = redis.call("HMGET", KEYS[i], "tat", "cd", "rate")
	local storedTAT  = tonumber(vals[1])
	local storedCD   = tonumber(vals[2])
	local storedRate = tonumber(vals[3])

	local effRate = ruleRate
	if adaptiveOn == 1 and storedRate and storedRate == storedRate and storedRate > 0 and storedRate ~= math.huge then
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

		local baseTAT = nowUs
		if storedTAT and storedTAT > nowUs then
			baseTAT = storedTAT
		end

		local allowAt = baseTAT - tauUs
		if storedCD and storedCD > allowAt then
			allowAt = storedCD
			local cdFloor = storedCD + tauUs
			if cdFloor > baseTAT then
				baseTAT = cdFloor
			end
		end

		local waitUs = 0
		if allowAt > nowUs then
			waitUs = allowAt - nowUs
		end

		proposed[i] = baseTAT + intervalUs + jitterUs
		active[i] = true

		if waitUs > maxWait then
			maxWait = waitUs
			limIdx = i
		end
	else
		active[i] = false
	end
end

-- Abort without advancing ANY TAT if wait exceeds MaxInlineWait.
if maxWait > maxInlineUs then
	return {0, maxWait, limIdx}
end

if peekOnly == 1 then
	return {1, maxWait, limIdx}
end

-- Phase 2: Atomically commit all TATs and set PEXPIRE without shortening existing TTL.
for i = 1, n do
	if active[i] then
		local newTAT = proposed[i]
		redis.call("HSET", KEYS[i], "tat", string.format("%.0f", newTAT))
		local pexpireMs = math.ceil((newTAT - nowUs) / 1000) + 60000
		if pexpireMs < coldKeyMs then
			pexpireMs = coldKeyMs
		end
		if pexpireMs > maxPexpireMs or pexpireMs ~= pexpireMs then
			pexpireMs = maxPexpireMs
		end
		pexpire_monotonic(KEYS[i], pexpireMs)
	end
end

return {1, maxWait, limIdx}
