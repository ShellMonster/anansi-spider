local poolKey      = KEYS[1]
local metaKey      = KEYS[2]
local hostCDKey    = KEYS[3]
local hostScoreKey = KEYS[4]

local proxyID      = ARGV[1]
local host         = ARGV[2]
local success      = tonumber(ARGV[3]) or 0
local maxFailed    = tonumber(ARGV[4]) or 0
local latFactor    = tonumber(ARGV[5]) or 1.0
local cdUntilMs    = tonumber(ARGV[6]) or 0
local alpha        = tonumber(ARGV[7]) or 0.25
local minScore     = tonumber(ARGV[8]) or 0.05

if redis.call("HEXISTS", poolKey, proxyID) == 0 then
	return {"0"}
end

local rawMeta = redis.call("HGET", metaKey, proxyID)
local failures = 0
local gScore   = 1.0
local gCD      = 0
if rawMeta then
	local f, s, c = string.match(rawMeta, "^([^|]*)|([^|]*)|([^|]*)$")
	failures = tonumber(f) or 0
	gScore   = tonumber(s) or 1.0
	gCD      = tonumber(c) or 0
end

local hostField = ""
if host ~= "" then
	hostField = tostring(#proxyID) .. ":" .. proxyID .. ":" .. host
end

local function hdelProxyFields(key, pid)
	local prefix = tostring(#pid) .. ":" .. pid .. ":"
	local prefixLen = #prefix
	local fields = redis.call("HKEYS", key)
	local del = {}
	for _, f in ipairs(fields) do
		if string.sub(f, 1, prefixLen) == prefix then
			del[#del + 1] = f
		end
	end
	for j = 1, #del, 1000 do
		redis.call("HDEL", key, unpack(del, j, math.min(j + 999, #del)))
	end
end

local hScoreStr = ""
local hCDStr = "0"

if success == 1 then
	failures = 0
	gScore = gScore * (1 - alpha) + latFactor * alpha + 0.05
	if gScore > 1.0 then gScore = 1.0 end
	if hostField ~= "" then
		local hScore = tonumber(redis.call("HGET", hostScoreKey, hostField)) or 1.0
		hScore = hScore * (1 - alpha) + latFactor * alpha + 0.05
		if hScore > 1.0 then hScore = 1.0 end
		hScoreStr = string.format("%.6f", hScore)
		redis.call("HSET", hostScoreKey, hostField, hScoreStr)
	end
else
	failures = failures + 1
	if maxFailed > 0 and failures >= maxFailed then
		redis.call("HDEL", poolKey, proxyID)
		redis.call("HDEL", metaKey, proxyID)
		hdelProxyFields(hostCDKey, proxyID)
		hdelProxyFields(hostScoreKey, proxyID)
		return {"-1"}
	end
	gScore = gScore * 0.5
	if gScore < minScore then gScore = minScore end
	if hostField ~= "" then
		local hScore = tonumber(redis.call("HGET", hostScoreKey, hostField)) or 1.0
		hScore = hScore * 0.5
		if hScore < minScore then hScore = minScore end
		hScoreStr = string.format("%.6f", hScore)
		redis.call("HSET", hostScoreKey, hostField, hScoreStr)
	end
end

if cdUntilMs > 0 then
	if hostField ~= "" then
		local curCD = tonumber(redis.call("HGET", hostCDKey, hostField)) or 0
		if cdUntilMs > curCD then
			hCDStr = string.format("%.0f", cdUntilMs)
			redis.call("HSET", hostCDKey, hostField, hCDStr)
		else
			hCDStr = string.format("%.0f", curCD)
		end
	else
		if cdUntilMs > gCD then
			gCD = cdUntilMs
		end
	end
elseif hostField ~= "" then
	local curCD = tonumber(redis.call("HGET", hostCDKey, hostField)) or 0
	if curCD > 0 then
		hCDStr = string.format("%.0f", curCD)
	end
end

local gScoreStr = string.format("%.6f", gScore)
local gCDStr = string.format("%.0f", gCD)
local nextMeta = tostring(failures) .. "|" .. gScoreStr .. "|" .. gCDStr
redis.call("HSET", metaKey, proxyID, nextMeta)
return {"1", gScoreStr, gCDStr, hScoreStr, hCDStr}
