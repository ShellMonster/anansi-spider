-- Monotonically extends a fenced DistributedLock TTL without shortening an
-- existing longer TTL (requires _common.lua preamble).
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return pexpire_monotonic(KEYS[1], tonumber(ARGV[2]))
end
return 0
