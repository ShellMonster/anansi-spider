local dataKey   = KEYS[1]
local configKey = KEYS[2]
local stateKey  = KEYS[3]
local hostCDKey = KEYS[4]
local idsKey    = KEYS[5]

local id = ARGV[1]

redis.call("HDEL", dataKey, id)
redis.call("HDEL", configKey, id)
redis.call("HDEL", stateKey, id)
redis.call("ZREM", idsKey, id)

local prefix = tostring(#id) .. ":" .. id .. ":"
local prefixLen = #prefix
local fields = redis.call("HKEYS", hostCDKey)
for i = 1, #fields do
	local f = fields[i]
	if string.sub(f, 1, prefixLen) == prefix then
		redis.call("HDEL", hostCDKey, f)
	end
end
return 1
