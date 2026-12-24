package redis

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

const (
	defaultFrontierShards        = 1
	defaultFrontierLeaseTTL      = 30 * time.Second
	frontierCleanupTimeout       = 5 * time.Second
	defaultVersionSkewDeferDelay = 5 * time.Second
)

// FrontierConfig configures a sharded Mercator two-level Redis Frontier (ADR-02).
type FrontierConfig struct {
	Client                goredis.UniversalClient
	Spider                string
	Shards                int
	Policy                anansi.PolicyProvider
	DefaultLeaseTTL       time.Duration
	CompressThreshold     int // bytes; defaults to 4096 when 0; negative disables compression
	Clock                 func() time.Time
	DeadLetterSink        anansi.DeadLetterSink // optional: records quarantined corrupt payloads
	OnCorruptPayload      func(ctx context.Context, reqID, bucketKey string, rawPayload []byte, err error)
	VersionSkewDeferDelay time.Duration // defaults to 5s when <= 0
}

// Frontier is a Redis Cluster-compatible, sharded Mercator two-level Frontier
// implementing anansi.Frontier with Lua-enforced fencing tokens (Invariant 2)
// and failure-budget-preserving deferrals (Invariant 3).
type Frontier struct {
	client                goredis.UniversalClient
	spider                string
	shards                int
	shardKeyTable         []frontierShardKeys
	policy                anansi.PolicyProvider
	defaultLeaseTTL       time.Duration
	compressThreshold     int
	clock                 func() time.Time
	deadLetter            anansi.DeadLetterSink
	onCorruptPayload      func(ctx context.Context, reqID, bucketKey string, rawPayload []byte, err error)
	versionSkewDeferDelay time.Duration

	shardCursor atomic.Uint64
	closed      atomic.Bool
}

var (
	_ anansi.Frontier         = (*Frontier)(nil)
	_ anansi.CountingFrontier = (*Frontier)(nil)
)

// NewFrontier constructs a sharded Mercator two-level Redis Frontier.
func NewFrontier(cfg FrontierConfig) (*Frontier, error) {
	if cfg.Client == nil {
		return nil, ErrNilClient
	}
	shards := cfg.Shards
	if shards <= 0 {
		shards = defaultFrontierShards
	}
	leaseTTL := cfg.DefaultLeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = defaultFrontierLeaseTTL
	}
	threshold := cfg.CompressThreshold
	if threshold == 0 {
		threshold = defaultCompressThreshold
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	skewDelay := cfg.VersionSkewDeferDelay
	if skewDelay <= 0 {
		skewDelay = defaultVersionSkewDeferDelay
	}
	spider := normalizeSpider(cfg.Spider)
	shardKeyTable := make([]frontierShardKeys, shards)
	for s := range shards {
		shardKeyTable[s] = buildFrontierShardKeys(spider, s)
	}
	return &Frontier{
		client:                cfg.Client,
		spider:                spider,
		shards:                shards,
		shardKeyTable:         shardKeyTable,
		policy:                cfg.Policy,
		defaultLeaseTTL:       leaseTTL,
		compressThreshold:     threshold,
		clock:                 clock,
		deadLetter:            cfg.DeadLetterSink,
		onCorruptPayload:      cfg.OnCorruptPayload,
		versionSkewDeferDelay: skewDelay,
	}, nil
}

// PushBatch enqueues requests into their sharded Mercator buckets. Active
// duplicates by Request.ID or Fingerprint (when FilterRepeat is true) are
// atomically deduplicated inside Lua.
func (f *Frontier) PushBatch(ctx context.Context, reqs []*anansi.Request) error {
	_, err := f.PushBatchWithCount(ctx, reqs)
	return err
}

// PushBatchWithCount implements anansi.CountingFrontier, returning the exact
// number of newly enqueued requests across all shards (excluding nil entries
// and active duplicates dropped atomically inside Lua). On a partial error
// across shards, the count of requests already committed to earlier shards is
// returned alongside the error.
func (f *Frontier) PushBatchWithCount(ctx context.Context, reqs []*anansi.Request) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if f.closed.Load() {
		return 0, anansi.ErrFrontierClosed
	}
	if len(reqs) == 0 {
		return 0, nil
	}

	byShard, err := f.preparePushByShard(reqs)
	if err != nil {
		return 0, err
	}

	inserted := 0
	for shard := 0; shard < f.shards; shard++ {
		items := byShard[shard]
		if len(items) == 0 {
			continue
		}
		sk := f.shardKeys(shard)
		args := make([]any, 0, 2+len(items)*5)
		args = append(args, sk.tag, len(items))
		for _, it := range items {
			args = append(args, it.id, it.bucket, encodePriorityKey(it.priority), it.fp, it.payload)
		}
		n, err := frontierPushScript.Run(ctx, f.client, sk.pushKeys, args...).Int64()
		if err != nil {
			return inserted, fmt.Errorf("anansi/redis: frontier push shard %d: %w", shard, err)
		}
		inserted += int(n)
	}
	return inserted, nil
}

// PopBatch reclaims expired in-flight leases, promotes due delayed requests,
// and pops up to params.Limit leases across shards with fresh fencing tokens.
func (f *Frontier) PopBatch(ctx context.Context, params anansi.PopParams) ([]anansi.Lease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f.closed.Load() {
		return nil, anansi.ErrFrontierClosed
	}
	if params.Limit <= 0 {
		return nil, nil
	}

	now := params.Now
	if now.IsZero() {
		now = f.clock()
	}
	nowMs := now.UnixMilli()

	ttl := params.LeaseTTL
	if ttl <= 0 {
		ttl = f.defaultLeaseTTL
	}
	ttlMs := ttl.Milliseconds()
	if ttlMs <= 0 {
		ttlMs = 1
	}

	startShard := 0
	if f.shards > 1 {
		startShard = int((f.shardCursor.Add(1) - 1) % uint64(f.shards))
	}

	var leases []anansi.Lease
	var firstPoisonErr error
	remaining := params.Limit

	for offset := 0; offset < f.shards && remaining > 0; offset++ {
		shard := (startShard + offset) % f.shards
		sk := f.shardKeys(shard)
		reclaimLimit := max(remaining*4, 64)
		res, err := frontierPopScript.Run(ctx, f.client, sk.popKeys,
			sk.tag, nowMs, ttlMs, remaining, reclaimLimit,
		).Result()
		if err != nil {
			if len(leases) > 0 {
				if ctx.Err() != nil {
					f.deferPoppedLeases(ctx, leases)
					return nil, fmt.Errorf("anansi/redis: frontier pop shard %d: %w", shard, err)
				}
				return leases, firstPoisonErr
			}
			return nil, fmt.Errorf("anansi/redis: frontier pop shard %d: %w", shard, err)
		}

		flat, ok := res.([]any)
		if !ok || len(flat) == 0 {
			continue
		}
		if len(flat)%6 != 0 {
			if len(leases) > 0 {
				return leases, firstPoisonErr
			}
			return nil, fmt.Errorf("anansi/redis: unexpected pop result length %d", len(flat))
		}

		for i := 0; i < len(flat); i += 6 {
			reqID := asString(flat[i])
			bucketKey := asString(flat[i+1])
			token := asString(flat[i+2])
			deliveries, _ := strconv.Atoi(asString(flat[i+3]))
			failures, _ := strconv.Atoi(asString(flat[i+4]))
			rawPayload := []byte(asString(flat[i+5]))

			wireBytes, err := decodePayload(rawPayload)
			if err != nil {
				f.quarantineCorruptLease(ctx, shard, reqID, bucketKey, token, deliveries, failures, now, rawPayload, err)
				if firstPoisonErr == nil {
					firstPoisonErr = fmt.Errorf("%w: %w: decode request %q payload: %w", ErrCorruptPayload, anansi.ErrLeaseLost, reqID, err)
				}
				continue
			}
			req, err := anansi.UnmarshalWire[*anansi.Request](wireBytes)
			if err != nil {
				if isHigherWireVersion(wireBytes) {
					f.deferVersionSkewLease(ctx, shard, reqID, token)
					if firstPoisonErr == nil {
						firstPoisonErr = fmt.Errorf("%w: defer request %q: %w", ErrUnsupportedWireVersion, reqID, err)
					}
					continue
				}
				f.quarantineCorruptLease(ctx, shard, reqID, bucketKey, token, deliveries, failures, now, rawPayload, err)
				if firstPoisonErr == nil {
					firstPoisonErr = fmt.Errorf("%w: %w: unmarshal request %q: %w", ErrCorruptPayload, anansi.ErrLeaseLost, reqID, err)
				}
				continue
			}

			leases = append(leases, anansi.Lease{
				ID:         reqID,
				BucketKey:  bucketKey,
				Token:      token,
				Deliveries: deliveries,
				Failures:   failures,
				Request:    req,
			})
			remaining--
		}
	}

	if firstPoisonErr != nil {
		return leases, firstPoisonErr
	}
	return leases, nil
}

func (f *Frontier) deferPoppedLeases(ctx context.Context, leases []anansi.Lease) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), frontierCleanupTimeout)
	defer cancel()
	decisions := make([]anansi.NackDecision, len(leases))
	for i, l := range leases {
		decisions[i] = anansi.NackDecision{
			Lease:  l,
			Action: anansi.NackDefer,
		}
	}
	_ = f.NackBatch(cleanupCtx, decisions)
}

// Stats aggregates point-in-time queue depth metrics across all Frontier shards.
// Expired un-reclaimed leases (score <= nowMs) are excluded from InFlight and
// counted in Ready (R-09).
func (f *Frontier) Stats(ctx context.Context) (anansi.FrontierStats, error) {
	if err := ctx.Err(); err != nil {
		return anansi.FrontierStats{}, err
	}
	if f.closed.Load() {
		return anansi.FrontierStats{}, anansi.ErrFrontierClosed
	}

	minActiveScore := "(" + strconv.FormatInt(f.clock().UnixMilli(), 10)
	var stats anansi.FrontierStats
	for shard := 0; shard < f.shards; shard++ {
		sk := f.shardKeys(shard)
		pipe := f.client.Pipeline()
		metaLen := pipe.HLen(ctx, sk.meta)
		inflightCard := pipe.ZCount(ctx, sk.inflight, minActiveScore, "+inf")
		bucketCard := pipe.ZCard(ctx, sk.schedule)
		if _, err := pipe.Exec(ctx); err != nil {
			return anansi.FrontierStats{}, fmt.Errorf("anansi/redis: frontier stats shard %d: %w", shard, err)
		}
		total := metaLen.Val()
		inf := inflightCard.Val()
		ready := total - inf
		if ready < 0 {
			ready = 0
		}
		stats.Ready += ready
		stats.InFlight += inf
		stats.Buckets += bucketCard.Val()
	}
	return stats, nil
}

// Close marks the Frontier closed. It does not close the caller-owned Redis client.
func (f *Frontier) Close() error {
	f.closed.Store(true)
	return nil
}
