local bfKey = KEYS[1]
for i = 1, #ARGV do
	redis.call("SETBIT", bfKey, tonumber(ARGV[i]), 1)
end
return 1
