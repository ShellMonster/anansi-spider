local inflightKey = KEYS[1]
local payloadKey  = KEYS[2]
local metaKey     = KEYS[3]
local activeFP    = KEYS[4]

local count = tonumber(ARGV[1])
local lost  = 0

for i = 0, count - 1 do
	local base = 2 + i * 2
	local reqID = ARGV[base]
	local expectedTok = ARGV[base + 1]

	local score = redis.call("ZSCORE", inflightKey, reqID)
	local m = redis.call("HGET", metaKey, reqID)
	if not score or not m or expectedTok == "" then
		lost = lost + 1
	else
		local tok, _, _, _, fp, _ = string.match(m, "^([^|]*)|([^|]*)|([^|]*)|([^|]*)|([^|]*)|(.*)$")
		if tok ~= expectedTok then
			lost = lost + 1
		else
			redis.call("ZREM", inflightKey, reqID)
			redis.call("HDEL", payloadKey, reqID)
			redis.call("HDEL", metaKey, reqID)
			if fp and fp ~= "" then
				local rem = redis.call("HINCRBY", activeFP, fp, -1)
				if rem <= 0 then
					redis.call("HDEL", activeFP, fp)
				end
			end
		end
	end
end

return lost
