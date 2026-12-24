local dataKey   = KEYS[1]
local stateKey  = KEYS[2]
local hostCDKey = KEYS[3]
local seqKey    = KEYS[4]

local id              = ARGV[1]
local normHost        = ARGV[2]
local nowMs           = tonumber(ARGV[3])
local banFlag         = tonumber(ARGV[4])
local successFlag     = tonumber(ARGV[5])
local cooldownUntilMs = tonumber(ARGV[6]) or 0
local needReloginFlag = tonumber(ARGV[7])
local hasReloginFn    = tonumber(ARGV[8])
local reloginTTLMs    = tonumber(ARGV[9])

local rawData = redis.call("HGET", dataKey, id)
local rawSt   = redis.call("HGET", stateKey, id)
if not rawData or not rawSt then
	return {"missing"}
end

local banned, needsRelogin, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
	cdUntilMs, nextAvailMs, reloginUntilMs, reloginTok, failCount, lastUsedMs = parse_state(rawSt)

if banFlag == 1 then
	redis.call("HSET", stateKey, id, format_state(
		1, needsRelogin, "", 0, dailyUsed, dailyDate,
		cdUntilMs, nextAvailMs, 0, "", failCount + 1, lastUsedMs
	))
	return {"ok"}
end

if banned == 1 then
	return {"banned"}
end

if successFlag == 1 then
	failCount = 0
else
	failCount = failCount + 1
end

-- Monotonic cooldown discipline: never shorten an active longer cooldown.
if cooldownUntilMs > 0 then
	if normHost ~= "" then
		local hField = tostring(#id) .. ":" .. id .. ":" .. normHost
		local cur = tonumber(redis.call("HGET", hostCDKey, hField)) or 0
		if cooldownUntilMs > cur then
			redis.call("HSET", hostCDKey, hField, cooldownUntilMs)
		end
	else
		if cooldownUntilMs > cdUntilMs then
			cdUntilMs = cooldownUntilMs
		end
	end
end

if needReloginFlag == 1 then
	if hasReloginFn == 0 then
		needsRelogin = 1
		redis.call("HSET", stateKey, id, format_state(
			banned, needsRelogin, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
			cdUntilMs, nextAvailMs, reloginUntilMs, reloginTok, failCount, lastUsedMs
		))
		return {"ok"}
	end

	-- Another worker already holds a live relogin lock.
	if reloginTok ~= "" and nowMs < reloginUntilMs then
		redis.call("HSET", stateKey, id, format_state(
			banned, needsRelogin, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
			cdUntilMs, nextAvailMs, reloginUntilMs, reloginTok, failCount, lastUsedMs
		))
		return {"already_relogging"}
	end

	-- Claim distributed relogin lock with monotonic fencing token.
	local rtok = tostring(redis.call("INCR", seqKey))
	reloginTok = rtok
	reloginUntilMs = nowMs + reloginTTLMs
	redis.call("HSET", stateKey, id, format_state(
		banned, needsRelogin, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
		cdUntilMs, nextAvailMs, reloginUntilMs, reloginTok, failCount, lastUsedMs
	))
	return {"relogin", rtok, rawData}
end

redis.call("HSET", stateKey, id, format_state(
	banned, needsRelogin, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
	cdUntilMs, nextAvailMs, reloginUntilMs, reloginTok, failCount, lastUsedMs
))
return {"ok"}
