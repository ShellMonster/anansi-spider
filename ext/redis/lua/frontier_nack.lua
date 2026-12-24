local schedKey    = KEYS[1]
local inflightKey = KEYS[2]
local payloadKey  = KEYS[3]
local metaKey     = KEYS[4]
local activeFP    = KEYS[5]
local delayedKey  = KEYS[6]
local cdKey       = KEYS[7]
local enqSeqKey   = KEYS[8]

local tag         = ARGV[1]
local nowMs       = tonumber(ARGV[2])
local count       = tonumber(ARGV[3])
local moveGraceMs = 30000 -- > frontierCleanupTimeout (5s) so oldShard cannot expire mid-move
local lost        = 0
local out         = {"0"}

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

local function dec_fp(fp)
	if fp and fp ~= "" then
		local rem = redis.call("HINCRBY", activeFP, fp, -1)
		if rem <= 0 then
			redis.call("HDEL", activeFP, fp)
		end
	end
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

local function prune_empty_bucket(bucket)
	if bucket and bucket ~= "" then
		local bkey = tag .. ":bucket:" .. bucket .. ":ready"
		if redis.call("ZCARD", bkey) == 0 then
			redis.call("ZREM", schedKey, bucket)
		end
	end
end

for i = 0, count - 1 do
	local base        = 4 + i * 9
	local reqID       = ARGV[base]
	local expectedTok = ARGV[base + 1]
	local action      = tonumber(ARGV[base + 2])
	local delayMs     = tonumber(ARGV[base + 3]) or 0
	local hasReplace  = tonumber(ARGV[base + 4]) or 0
	local newBucket   = ARGV[base + 5]
	local newPrio     = ARGV[base + 6]
	local newFP       = ARGV[base + 7]
	local newPayload  = ARGV[base + 8]

	local score = redis.call("ZSCORE", inflightKey, reqID)
	local m = redis.call("HGET", metaKey, reqID)
	if not score or not m or expectedTok == "" then
		lost = lost + 1
	else
		local tok, del, fail, prio, fp, bucket = parse_meta(m)
		if tok ~= expectedTok then
			lost = lost + 1
		elseif action == 3 then
			-- Cross-shard NackRetry Phase 1 (R-01): reject already-expired leases
			-- and monotonically extend oldShard's inflight lease so PopBatch cannot
			-- reclaim oldShard during Phase 2 (dstShard move-in) + Phase 3 (cleanup).
			local scoreNum = tonumber(score)
			if not scoreNum or scoreNum <= nowMs then
				lost = lost + 1
			else
				local minMoveExpire = nowMs + moveGraceMs
				if scoreNum < minMoveExpire then
					redis.call("ZADD", inflightKey, minMoveExpire, reqID)
				end
				table.insert(out, tostring(i))
				table.insert(out, tostring(del))
				table.insert(out, tostring(fail + 1))
			end
		else
			redis.call("ZREM", inflightKey, reqID)
			if action == 2 then
				redis.call("HDEL", payloadKey, reqID)
				redis.call("HDEL", metaKey, reqID)
				dec_fp(fp)
				prune_empty_bucket(bucket)
			else
				if action == 1 then
					fail = fail + 1
					if hasReplace == 1 then
						redis.call("HSET", payloadKey, reqID, newPayload)
						if newPrio and newPrio ~= "" then
							prio = newPrio
						end
						if newFP ~= fp then
							dec_fp(fp)
							if newFP ~= "" then
								redis.call("HINCRBY", activeFP, newFP, 1)
							end
							fp = newFP
						end
						if newBucket ~= "" and newBucket ~= bucket then
							prune_empty_bucket(bucket)
							bucket = newBucket
						end
					end
				end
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
	end
end

out[1] = tostring(lost)
return out
