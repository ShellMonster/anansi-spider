local zkey     = KEYS[1]
local nowMs    = tonumber(ARGV[1])
local cutoffMs = tonumber(ARGV[2])
local ttlMs    = tonumber(ARGV[3])

redis.call("ZREMRANGEBYSCORE", zkey, "-inf", cutoffMs)

for i = 4, #ARGV do
	redis.call("ZADD", zkey, nowMs, ARGV[i])
end

pexpire_monotonic(zkey, ttlMs)
return 1
