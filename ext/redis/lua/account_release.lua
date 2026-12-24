-- Requires _account_state.lua preamble for parse_state / format_state.
local stateKey = KEYS[1]

local id          = ARGV[1]
local expectedTok = ARGV[2]

local rawSt = redis.call("HGET", stateKey, id)
if not rawSt then
	return 0
end

local banned, needsRelogin, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
	cdUntilMs, nextAvailMs, reloginUntilMs, reloginTok, failCount, lastUsedMs = parse_state(rawSt)

if leaseTok ~= expectedTok or expectedTok == "" then
	return 0
end

redis.call("HSET", stateKey, id, format_state(
	banned, needsRelogin, "", 0, dailyUsed, dailyDate,
	cdUntilMs, nextAvailMs, reloginUntilMs, reloginTok, failCount, lastUsedMs
))
return 1
