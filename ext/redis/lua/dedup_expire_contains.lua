local zkey     = KEYS[1]
local cutoffMs = tonumber(ARGV[1])

redis.call("ZREMRANGEBYSCORE", zkey, "-inf", cutoffMs)

local out = {}
for i = 2, #ARGV do
	if redis.call("ZSCORE", zkey, ARGV[i]) then
		out[i - 1] = 1
	else
		out[i - 1] = 0
	end
end
return out
