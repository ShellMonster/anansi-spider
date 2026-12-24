-- Shared AccountPool :state HASH codec & relogin backoff prepended at load time
-- by scripts.go (SSOT-22).
-- State layout (12 pipe-delimited fields):
-- banned|needsRelogin|leaseTok|leaseUntilMs|dailyUsed|dailyDate|cdUntilMs|nextAvailMs|reloginUntilMs|reloginTok|failCount|lastUsedMs

local function parse_state(val)
	local b, nr, lt, lu, du, dd, cd, na, ru, rt, fc, lm = string.match(
		val,
		"^([^|]*)|([^|]*)|([^|]*)|([^|]*)|([^|]*)|([^|]*)|([^|]*)|([^|]*)|([^|]*)|([^|]*)|([^|]*)|(.*)$"
	)
	return tonumber(b) or 0, tonumber(nr) or 0, lt or "", tonumber(lu) or 0,
		tonumber(du) or 0, dd or "", tonumber(cd) or 0, tonumber(na) or 0,
		tonumber(ru) or 0, rt or "", tonumber(fc) or 0, tonumber(lm) or 0
end

local function format_state(b, nr, lt, lu, du, dd, cd, na, ru, rt, fc, lm)
	return tostring(b) .. "|" .. tostring(nr) .. "|" .. lt .. "|" .. tostring(lu) .. "|" ..
		tostring(du) .. "|" .. dd .. "|" .. tostring(cd) .. "|" .. tostring(na) .. "|" ..
		tostring(ru) .. "|" .. rt .. "|" .. tostring(fc) .. "|" .. tostring(lm)
end

-- Exponential relogin retry backoff (5s..5m, matching MemoryAccountPool, R-02).
local function relogin_backoff_ms(fails)
	local base = 5000
	local maxB = 300000
	if fails <= 1 then
		return base
	end
	local d = base
	for _ = 2, fails do
		if d >= maxB / 2 then
			return maxB
		end
		d = d * 2
	end
	return d
end
