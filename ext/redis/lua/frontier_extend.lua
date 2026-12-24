local inflightKey = KEYS[1]
local metaKey     = KEYS[2]

local newExpireMs = tonumber(ARGV[1])
local nowMs       = tonumber(ARGV[2])
local count       = tonumber(ARGV[3])
local lost        = 0
local maxExpireMs = 0

for i = 0, count - 1 do
	local base = 4 + i * 2
	local reqID = ARGV[base]
	local expectedTok = ARGV[base + 1]

	local score = redis.call("ZSCORE", inflightKey, reqID)
	local m = redis.call("HGET", metaKey, reqID)
	if not score or not m or expectedTok == "" then
		lost = lost + 1
	else
		local tok = string.match(m, "^([^|]*)|")
		if tok ~= expectedTok then
			lost = lost + 1
		else
			local curScore = tonumber(score)
			local targetExpireMs = newExpireMs
			if curScore then
				targetExpireMs = math.max(curScore, newExpireMs)
			end
			if not curScore or targetExpireMs > curScore then
				redis.call("ZADD", inflightKey, targetExpireMs, reqID)
			end
			if targetExpireMs > maxExpireMs then
				maxExpireMs = targetExpireMs
			end
		end
	end
end

-- Monotonically extend any existing finite key TTL (curTTL >= 0; leave
-- persistent keys with curTTL == -1 untouched) so keys never expire earlier
-- than an extended lease and shorter leases never shorten an existing TTL.
if maxExpireMs > 0 and nowMs then
	local targetTTLMs = maxExpireMs - nowMs
	if targetTTLMs > 0 then
		pexpire_monotonic_if_finite(inflightKey, targetTTLMs)
		pexpire_monotonic_if_finite(metaKey, targetTTLMs)
	end
end

return lost
