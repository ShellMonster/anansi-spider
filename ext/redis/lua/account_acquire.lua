local dataKey   = KEYS[1]
local configKey = KEYS[2]
local stateKey  = KEYS[3]
local hostCDKey = KEYS[4]
local idsKey    = KEYS[5]
local seqKey    = KEYS[6]

local normHost        = ARGV[1]
local nowMs           = tonumber(ARGV[2])
local todayDate       = ARGV[3]
local curHour         = tonumber(ARGV[4])
local msIntoHour      = tonumber(ARGV[5])
local nextMidnightMs  = tonumber(ARGV[6])
local defaultTTLMs    = tonumber(ARGV[7])
local jitterRatio     = tonumber(ARGV[8]) or 0

local function parse_config(val)
	local md, ui, uj, ws, we, ttl = string.match(
		val,
		"^([^|]*)|([^|]*)|([^|]*)|([^|]*)|([^|]*)|(.*)$"
	)
	return tonumber(md) or 0, tonumber(ui) or 0, tonumber(uj) or 0,
		tonumber(ws) or 0, tonumber(we) or 0, tonumber(ttl) or 0
end

local function work_hours_wait_ms(whStart, whEnd)
	if whStart == whEnd then
		return 0
	end
	if whStart < 0 or whStart >= 24 or whEnd < 0 or whEnd > 24 then
		return 0
	end
	local active
	if whStart < whEnd then
		active = (curHour >= whStart and curHour < whEnd)
	else
		active = (curHour >= whStart or curHour < whEnd)
	end
	if active then
		return 0
	end
	-- R-07: Use exact timezone-aware wait table (ARGV[9..32]) so DST transitions
	-- (both spring-forward and fall-back) compute exact elapsed milliseconds.
	local exactWait = tonumber(ARGV[9 + whStart])
	if exactWait and exactWait > 0 then
		return exactWait
	end
	local hoursAhead = (whStart - curHour + 24) % 24
	if hoursAhead == 0 then
		hoursAhead = 24
	end
	return hoursAhead * 3600000 - msIntoHour
end

local ids = redis.call("ZRANGE", idsKey, 0, -1)
if #ids == 0 then
	return {"none"}
end

local hasTemp = false
local earliestWait = 0

local function record_temp(w)
	if w < 1 then
		w = 1
	end
	if not hasTemp or w < earliestWait then
		hasTemp = true
		earliestWait = w
	end
end

for i = 1, #ids do
	local id = ids[i]
	local rawData = redis.call("HGET", dataKey, id)
	local rawCfg  = redis.call("HGET", configKey, id)
	local rawSt   = redis.call("HGET", stateKey, id)

	if rawData and rawCfg and rawSt then
		local banned, needsRelogin, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
			cdUntilMs, nextAvailMs, reloginUntilMs, reloginTok, failCount, lastUsedMs = parse_state(rawSt)
		local maxDailyUses, useIntervalMs, useJitterMs, whStart, whEnd, exclusiveTTLMs = parse_config(rawCfg)

		if banned == 0 and needsRelogin == 0 then
			-- Date rollover resets daily usage count.
			if dailyDate ~= todayDate then
				dailyDate = todayDate
				dailyUsed = 0
			end

			-- Reclaim expired exclusive lease automatically.
			if leaseTok ~= "" and nowMs >= leaseUntilMs then
				leaseTok = ""
				leaseUntilMs = 0
			end

			-- Reclaim expired relogin lock automatically with failure backoff (R-02)
			-- so a worker crash mid-relogin cannot immediately re-dispense a dead 401 account.
			if reloginTok ~= "" and nowMs >= reloginUntilMs then
				reloginTok = ""
				reloginUntilMs = 0
				if failCount < 1 then
					failCount = 1
				end
				local targetCD = nowMs + relogin_backoff_ms(failCount)
				if targetCD > cdUntilMs then
					cdUntilMs = targetCD
				end
				redis.call("HSET", stateKey, id, format_state(
					banned, needsRelogin, leaseTok, leaseUntilMs, dailyUsed, dailyDate,
					cdUntilMs, nextAvailMs, 0, "", failCount, lastUsedMs
				))
			end

			if reloginTok ~= "" and nowMs < reloginUntilMs then
				local w = 100
				local rem = reloginUntilMs - nowMs
				if rem < w then
					w = rem
				end
				record_temp(w)
			else
				local maxWait = 0

				-- 1. Active exclusive lease.
				if leaseTok ~= "" and nowMs < leaseUntilMs then
					local w = leaseUntilMs - nowMs
					if w > maxWait then maxWait = w end
				end

				-- 2. Global cooldown.
				if nowMs < cdUntilMs then
					local w = cdUntilMs - nowMs
					if w > maxWait then maxWait = w end
				end

				-- 3. Per-host cooldown (length-prefixed composite field: <len(id)>:<id>:<host>).
				if normHost ~= "" then
					local hField = tostring(#id) .. ":" .. id .. ":" .. normHost
					local hcd = tonumber(redis.call("HGET", hostCDKey, hField))
					if hcd then
						if nowMs < hcd then
							local w = hcd - nowMs
							if w > maxWait then maxWait = w end
						else
							redis.call("HDEL", hostCDKey, hField)
						end
					end
				end

				-- 4. UseInterval + UseJitter pacing.
				if nowMs < nextAvailMs then
					local w = nextAvailMs - nowMs
					if w > maxWait then maxWait = w end
				end

				-- 5. Daily usage limit -> available at next midnight in configured location.
				if maxDailyUses > 0 and dailyUsed >= maxDailyUses then
					local w = nextMidnightMs - nowMs
					if w < 1 then w = 1 end
					if w > maxWait then maxWait = w end
				end

				-- 6. WorkHours window [start, end).
				local whWait = work_hours_wait_ms(whStart, whEnd)
				if whWait > maxWait then
					maxWait = whWait
				end

				if maxWait > 0 then
					record_temp(maxWait)
				else
					-- Eligible! Mint monotonic fencing token and claim exclusive lease.
					local seq = redis.call("INCR", seqKey)
					local tok = tostring(seq)
					local ttlMs = exclusiveTTLMs
					if ttlMs <= 0 then
						ttlMs = defaultTTLMs
					end
					local newLeaseUntilMs = nowMs + ttlMs
					dailyUsed = dailyUsed + 1

					local intervalMs = useIntervalMs
					if useJitterMs > 0 then
						intervalMs = intervalMs + math.floor(useJitterMs * jitterRatio)
					end
					if intervalMs > 0 then
						nextAvailMs = nowMs + intervalMs
					end
					lastUsedMs = nowMs

					redis.call("HSET", stateKey, id, format_state(
						0, 0, tok, newLeaseUntilMs, dailyUsed, dailyDate,
						cdUntilMs, nextAvailMs, 0, "", failCount, lastUsedMs
					))
					redis.call("ZADD", idsKey, seq, id)
					return {"ok", id, tok, tostring(newLeaseUntilMs), rawData}
				end
			end
		end
	end
end

if hasTemp then
	if earliestWait <= 0 then
		earliestWait = 10
	end
	return {"temp", tostring(earliestWait)}
end
return {"none"}
