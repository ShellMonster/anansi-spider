local schedKey = KEYS[1]
local cdKey    = KEYS[2]

local bucket  = ARGV[1]
local untilMs = tonumber(ARGV[2])

local curCD = tonumber(redis.call("HGET", cdKey, bucket)) or 0
if untilMs > curCD then
	redis.call("HSET", cdKey, bucket, untilMs)
end

local curSched = redis.call("ZSCORE", schedKey, bucket)
if curSched then
	if untilMs > tonumber(curSched) then
		redis.call("ZADD", schedKey, untilMs, bucket)
	end
end

return 1
