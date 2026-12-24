local schedKey   = KEYS[1]
local payloadKey = KEYS[2]
local metaKey    = KEYS[3]
local activeFP   = KEYS[4]
local delayedKey = KEYS[5]
local cdKey      = KEYS[6]
local enqSeqKey  = KEYS[7]

local tag   = ARGV[1]
local nowMs = tonumber(ARGV[2])
local count = tonumber(ARGV[3])

local function format_meta(tok, del, fail, prio, fp, bucket)
	return tok .. "|" .. tostring(del) .. "|" .. tostring(fail) .. "|" .. prio .. "|" .. fp .. "|" .. bucket
end

local function ensure_scheduled(bucket)
	local sched = 0
	local cd = redis.call("HGET", cdKey, bucket)
	if cd then
		local cdNum = tonumber(cd)
		if cdNum and cdNum > nowMs then
			sched = cdNum
		else
			redis.call("HDEL", cdKey, bucket)
		end
	end
	redis.call("ZADD", schedKey, "NX", sched, bucket)
end

for i = 0, count - 1 do
	local base       = 4 + i * 8
	local reqID      = ARGV[base]
	local bucket     = ARGV[base + 1]
	local prio       = ARGV[base + 2]
	local fp         = ARGV[base + 3]
	local payload    = ARGV[base + 4]
	local del        = tonumber(ARGV[base + 5]) or 0
	local fail       = tonumber(ARGV[base + 6]) or 0
	local delayMs    = tonumber(ARGV[base + 7]) or 0

	if not prio or prio == "" then
		prio = "8000000000000000"
	end

	-- Idempotency guard (P0-1): never double-increment active_fp or duplicate
	-- ZSET members if move-in is retried after a timeout/crash.
	if redis.call("HEXISTS", metaKey, reqID) == 0 then
		if fp ~= "" then
			redis.call("HINCRBY", activeFP, fp, 1)
		end
		redis.call("HSET", payloadKey, reqID, payload)
		redis.call("HSET", metaKey, reqID, format_meta("", del, fail, prio, fp, bucket))
		if delayMs > 0 then
			redis.call("ZADD", delayedKey, nowMs + delayMs, reqID)
		else
			local seq = redis.call("INCR", enqSeqKey)
			local member = prio .. ":" .. string.format("%016.0f", seq) .. ":" .. reqID
			redis.call("ZADD", tag .. ":bucket:" .. bucket .. ":ready", 0, member)
			ensure_scheduled(bucket)
		end
	end
end

return count
