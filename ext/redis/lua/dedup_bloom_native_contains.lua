local bfKey = KEYS[1]
local k     = tonumber(ARGV[1])
local count = tonumber(ARGV[2])
local out   = {}

for i = 0, count - 1 do
	local base = 3 + i * k
	local present = 1
	for j = 0, k - 1 do
		if redis.call("GETBIT", bfKey, tonumber(ARGV[base + j])) == 0 then
			present = 0
			break
		end
	end
	out[i + 1] = present
end

return out
