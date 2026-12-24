local dataKey   = KEYS[1]
local configKey = KEYS[2]
local stateKey  = KEYS[3]
local hostCDKey = KEYS[4]

local id           = ARGV[1]
local expectedRTok = ARGV[2]
local succeeded    = tonumber(ARGV[3])
local newRawData   = ARGV[4]
local newCfg       = ARGV[5]
local nowMs        = tonumber(ARGV[6]) or 0

local rawSt = redis.call("HGET", stateKey, id)
if not rawSt then
	return 0
end

local banned, needsRelogin, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
	cdUntilMs, nextAvailMs, reloginUntilMs, reloginTok, failCount, lastUsedMs = parse_state(rawSt)

if reloginTok ~= expectedRTok or expectedRTok == "" then
	return 0
end

-- Enforce relogin lease expiry (P1-7): a stalled worker whose relogin lock
-- expired must never overwrite fresh credentials or wipe cooldowns.
if nowMs >= reloginUntilMs then
	if succeeded == 0 and banned == 0 then
		if failCount < 1 then
			failCount = 1
		end
		local targetCD = nowMs + relogin_backoff_ms(failCount)
		if targetCD > cdUntilMs then
			cdUntilMs = targetCD
		end
	end
	redis.call("HSET", stateKey, id, format_state(
		banned, needsRelogin, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
		cdUntilMs, nextAvailMs, 0, "", failCount, lastUsedMs
	))
	return 0
end

if succeeded == 1 and banned == 0 then
	redis.call("HSET", dataKey, id, newRawData)
	redis.call("HSET", configKey, id, newCfg)
	-- Clear global and per-host cooldowns so the refreshed session is immediately usable.
	cdUntilMs = 0
	local prefix = tostring(#id) .. ":" .. id .. ":"
	local prefixLen = #prefix
	local fields = redis.call("HKEYS", hostCDKey)
	for i = 1, #fields do
		local f = fields[i]
		if string.sub(f, 1, prefixLen) == prefix then
			redis.call("HDEL", hostCDKey, f)
		end
	end
	redis.call("HSET", stateKey, id, format_state(
		0, 0, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
		cdUntilMs, nextAvailMs, 0, "", 0, lastUsedMs
	))
	return 1
end

-- Relogin failed or account was banned concurrently (R-02): release relogin lock
-- and apply monotonic exponential backoff cooldown so broken 401 accounts are not
-- immediately re-dispensed in a tight hot-loop.
if banned == 0 then
	if failCount < 1 then
		failCount = 1
	end
	local targetCD = nowMs + relogin_backoff_ms(failCount)
	if targetCD > cdUntilMs then
		cdUntilMs = targetCD
	end
end
redis.call("HSET", stateKey, id, format_state(
	banned, needsRelogin, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
	cdUntilMs, nextAvailMs, 0, "", failCount, lastUsedMs
))
return 0
