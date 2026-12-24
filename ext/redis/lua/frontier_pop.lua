local schedKey    = KEYS[1]
local inflightKey = KEYS[2]
local payloadKey  = KEYS[3]
local metaKey     = KEYS[4]
local delayedKey  = KEYS[5]
local cdKey       = KEYS[6]
local tokenSeqKey = KEYS[7]
local enqSeqKey   = KEYS[8]

local tag          = ARGV[1]
local nowMs        = tonumber(ARGV[2])
local leaseTTLs    = tonumber(ARGV[3])
local limit        = tonumber(ARGV[4])
local reclaimLimit = tonumber(ARGV[5])

local function parse_meta(val)
	local tok, del, fail, prio, fp, bucket = string.match(val, "^([^|]*)|([^|]*)|([^|]*)|([^|]*)|([^|]*)|(.*)$")
	if not prio or prio == "" then
		prio = "8000000000000000"
	end
	return tok, tonumber(del) or 0, tonumber(fail) or 0, prio, fp, bucket
end

local function format_meta(tok, del, fail, prio, fp, bucket)
	return tok .. "|" .. tostring(del) .. "|" .. tostring(fail) .. "|" .. prio .. "|" .. fp .. "|" .. bucket
end

local function make_ready_member(prioKey, reqID)
	local seq = redis.call("INCR", enqSeqKey)
	return prioKey .. ":" .. string.format("%016.0f", seq) .. ":" .. reqID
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

-- 1. Reclaim expired in-flight leases (increments failures).
local expired = redis.call("ZRANGEBYSCORE", inflightKey, "-inf", nowMs, "LIMIT", 0, reclaimLimit)
for i = 1, #expired do
	local reqID = expired[i]
	redis.call("ZREM", inflightKey, reqID)
	local m = redis.call("HGET", metaKey, reqID)
	if m then
		local _, del, fail, prio, fp, bucket = parse_meta(m)
		fail = fail + 1
		redis.call("HSET", metaKey, reqID, format_meta("", del, fail, prio, fp, bucket))
		redis.call("ZADD", tag .. ":bucket:" .. bucket .. ":ready", 0, make_ready_member(prio, reqID))
		ensure_scheduled(bucket)
	end
end

-- 2. Promote due delayed items back to their bucket ready ZSET.
local due = redis.call("ZRANGEBYSCORE", delayedKey, "-inf", nowMs, "LIMIT", 0, reclaimLimit)
for i = 1, #due do
	local reqID = due[i]
	redis.call("ZREM", delayedKey, reqID)
	local m = redis.call("HGET", metaKey, reqID)
	if m then
		local _, del, fail, prio, fp, bucket = parse_meta(m)
		redis.call("ZADD", tag .. ":bucket:" .. bucket .. ":ready", 0, make_ready_member(prio, reqID))
		ensure_scheduled(bucket)
	end
end

-- 3. Pop up to limit items round-robin from eligible buckets.
local results = {}
if limit <= 0 then
	return results
end

local scanLimit = limit
if scanLimit < 32 then
	scanLimit = 32
end
local buckets = redis.call("ZRANGEBYSCORE", schedKey, "-inf", nowMs, "LIMIT", 0, scanLimit)
if #buckets == 0 then
	return results
end

local active = {}
for i = 1, #buckets do
	active[i] = buckets[i]
end

local popped = 0
while popped < limit and #active > 0 do
	local nextActive = {}
	for i = 1, #active do
		local bucket = active[i]
		if popped >= limit then
			table.insert(nextActive, bucket)
		else
			-- Clear expired cooldown metadata if present.
			local cd = redis.call("HGET", cdKey, bucket)
			if cd and tonumber(cd) <= nowMs then
				redis.call("HDEL", cdKey, bucket)
			end

			local bkey = tag .. ":bucket:" .. bucket .. ":ready"
			local items = redis.call("ZRANGE", bkey, 0, 0)
			if #items == 0 then
				redis.call("ZREM", schedKey, bucket)
			else
				local member = items[1]
				redis.call("ZREM", bkey, member)
				local reqID = string.sub(member, 35)
				if reqID == "" then
					reqID = member
				end
				if redis.call("ZCARD", bkey) == 0 then
					redis.call("ZREM", schedKey, bucket)
				else
					-- Rotate bucket behind untouched buckets for fair round-robin.
					redis.call("ZADD", schedKey, nowMs, bucket)
					table.insert(nextActive, bucket)
				end

				local m = redis.call("HGET", metaKey, reqID)
				local payload = redis.call("HGET", payloadKey, reqID)
				if m and payload then
					local _, del, fail, prio, fp, bk = parse_meta(m)
					local tok = tostring(redis.call("INCR", tokenSeqKey))
					del = del + 1
					redis.call("HSET", metaKey, reqID, format_meta(tok, del, fail, prio, fp, bk))
					redis.call("ZADD", inflightKey, nowMs + leaseTTLs, reqID)

					table.insert(results, reqID)
					table.insert(results, bk)
					table.insert(results, tok)
					table.insert(results, tostring(del))
					table.insert(results, tostring(fail))
					table.insert(results, payload)
					popped = popped + 1
				end
			end
		end
	end
	active = nextActive
end

return results
