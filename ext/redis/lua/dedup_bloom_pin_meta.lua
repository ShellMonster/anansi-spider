local metaKey = KEYS[1]
if redis.call("HSETNX", metaKey, "backend", ARGV[1]) == 0 then
	return 0
end
redis.call("HSET", metaKey,
	"version", ARGV[2],
	"shards", ARGV[3],
	"bits_per_shard", ARGV[4],
	"hash_k", ARGV[5],
	"expected_items", ARGV[6],
	"fp_rate", ARGV[7],
	"created_at", ARGV[8]
)
return 1
