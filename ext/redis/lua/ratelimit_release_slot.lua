local token = ARGV[1]
for i = 1, #KEYS do
	redis.call("ZREM", KEYS[i], token)
end
return 1
