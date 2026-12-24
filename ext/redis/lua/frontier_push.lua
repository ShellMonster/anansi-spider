local schedKey   = KEYS[1]
local payloadKey = KEYS[2]
local metaKey    = KEYS[3]
local activeFP   = KEYS[4]
local cdKey      = KEYS[5]
local enqSeqKey  = KEYS[6]

local tag   = ARGV[1]
local count = tonumber(ARGV[2])
local inserted = 0

for i = 0, count - 1 do
	local base    = 3 + i * 5
	local reqID   = ARGV[base]
	local bucket  = ARGV[base + 1]
	local prioKey = ARGV[base + 2]
	local fp      = ARGV[base + 3]
	local payload = ARGV[base + 4]

	if not prioKey or prioKey == "" then
		prioKey = "8000000000000000"
	end

	local dup = false
	if redis.call("HEXISTS", metaKey, reqID) == 1 then
		dup = true
	elseif fp ~= "" and redis.call("HEXISTS", activeFP, fp) == 1 then
		dup = true
	end

	if not dup then
		if fp ~= "" then
			redis.call("HINCRBY", activeFP, fp, 1)
		end
		local seq = redis.call("INCR", enqSeqKey)
		local member = prioKey .. ":" .. string.format("%016.0f", seq) .. ":" .. reqID

		redis.call("HSET", payloadKey, reqID, payload)
		local meta = "|0|0|" .. prioKey .. "|" .. fp .. "|" .. bucket
		redis.call("HSET", metaKey, reqID, meta)

		local bkey = tag .. ":bucket:" .. bucket .. ":ready"
		redis.call("ZADD", bkey, 0, member)

		local schedScore = 0
		local cd = redis.call("HGET", cdKey, bucket)
		if cd then
			local cdNum = tonumber(cd)
			if cdNum and cdNum > 0 then
				schedScore = cdNum
			end
		end
		redis.call("ZADD", schedKey, "NX", schedScore, bucket)
		inserted = inserted + 1
	end
end

return inserted
