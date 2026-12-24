local poolKey      = KEYS[1]
local metaKey      = KEYS[2]
local hostCDKey    = KEYS[3]
local hostScoreKey = KEYS[4]
local targetID     = ARGV[1]

redis.call("HDEL", poolKey, targetID)
redis.call("HDEL", metaKey, targetID)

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

hdelProxyFields(hostCDKey, targetID)
hdelProxyFields(hostScoreKey, targetID)
return 1
