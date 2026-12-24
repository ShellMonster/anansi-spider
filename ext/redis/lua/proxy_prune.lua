local poolKey      = KEYS[1]
local metaKey      = KEYS[2]
local hostCDKey    = KEYS[3]
local hostScoreKey = KEYS[4]

local nowMs    = tonumber(ARGV[1]) or 0
local sweepAll = tonumber(ARGV[2]) or 1
local pruned   = 0

local function hdelChunked(key, fields)
	for j = 1, #fields, 1000 do
		redis.call("HDEL", key, unpack(fields, j, math.min(j + 999, #fields)))
	end
	return #fields
end

local function parseProxyID(field)
	local lenStr, rest = string.match(field, "^(%d+):(.*)$")
	if not lenStr then
		return nil
	end
	local idLen = tonumber(lenStr)
	if not idLen or idLen <= 0 or #rest < idLen + 2 then
		return nil
	end
	if string.sub(rest, idLen + 1, idLen + 1) ~= ":" then
		return nil
	end
	return string.sub(rest, 1, idLen)
end

-- Step 1: CAS-delete expired poolKey entries matching exact observed JSON payload.
local i = 3
while i + 1 <= #ARGV do
	local pid = ARGV[i]
	local expectedRaw = ARGV[i + 1]
	local cur = redis.call("HGET", poolKey, pid)
	if cur == expectedRaw then
		redis.call("HDEL", poolKey, pid)
		redis.call("HDEL", metaKey, pid)
		pruned = pruned + 1
	end
	i = i + 2
end

if sweepAll == 0 then
	return pruned
end

-- Step 2: Build live proxyID set from poolKey.
local live = {}
local liveIDs = redis.call("HKEYS", poolKey)
for _, pid in ipairs(liveIDs) do
	live[pid] = true
end

-- Step 3: Prune orphaned metaKey entries.
local metaIDs = redis.call("HKEYS", metaKey)
local delMeta = {}
for _, pid in ipairs(metaIDs) do
	if not live[pid] then
		delMeta[#delMeta + 1] = pid
	end
end
pruned = pruned + hdelChunked(metaKey, delMeta)

-- Step 4: Prune orphaned or expired hostCooldownKey entries.
local cdPairs = redis.call("HGETALL", hostCDKey)
local delCD = {}
for idx = 1, #cdPairs, 2 do
	local field = cdPairs[idx]
	local val = cdPairs[idx + 1]
	local pid = parseProxyID(field)
	local untilMs = tonumber(val)
	if (not pid) or (not live[pid]) or (not untilMs) or (untilMs <= nowMs) then
		delCD[#delCD + 1] = field
	end
end
pruned = pruned + hdelChunked(hostCDKey, delCD)

-- Step 5: Prune orphaned hostScoreKey entries.
local scoreFields = redis.call("HKEYS", hostScoreKey)
local delScore = {}
for _, field in ipairs(scoreFields) do
	local pid = parseProxyID(field)
	if (not pid) or (not live[pid]) then
		delScore[#delScore + 1] = field
	end
end
pruned = pruned + hdelChunked(hostScoreKey, delScore)

return pruned
