package redis

import (
	"context"
	json "encoding/json/v2"
	"fmt"
	"strconv"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func (f *Frontier) storedRequestURL(ctx context.Context, shard int, reqID string) (string, bool) {
	sk := f.shardKeys(shard)
	raw, err := f.client.HGet(ctx, sk.payload, reqID).Bytes()
	if err != nil {
		return "", false
	}
	wireBytes, err := decodePayload(raw)
	if err != nil {
		return "", false
	}
	orig, err := anansi.UnmarshalWire[*anansi.Request](wireBytes)
	if err != nil || orig == nil {
		return "", false
	}
	return orig.URL, true
}

// CooldownBucket updates the bucket's readiness timestamp in O(log B) without
// touching :payload or :meta.
func (f *Frontier) CooldownBucket(ctx context.Context, bucketKey string, until time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.closed.Load() {
		return anansi.ErrFrontierClosed
	}
	if bucketKey == "" {
		return nil
	}
	shard := shardForBucket(bucketKey, f.shards)
	sk := f.shardKeys(shard)
	if err := frontierCooldownScript.Run(ctx, f.client,
		sk.cooldownKeys,
		bucketKey, until.UnixMilli(),
	).Err(); err != nil {
		return fmt.Errorf("anansi/redis: frontier cooldown bucket %q: %w", bucketKey, err)
	}
	return nil
}

func (f *Frontier) deferVersionSkewLease(ctx context.Context, shard int, reqID, token string) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), frontierCleanupTimeout)
	defer cancel()
	sk := f.shardKeys(shard)
	_ = frontierNackScript.Run(cleanupCtx, f.client, sk.nackKeys,
		sk.tag, f.clock().UnixMilli(), 1,
		reqID, token, int(anansi.NackDefer), f.versionSkewDeferDelay.Milliseconds(), 0, "", "", "", "",
	).Err()
}

func (f *Frontier) quarantineCorruptLease(
	ctx context.Context,
	shard int,
	reqID, bucketKey, token string,
	deliveries, failures int,
	failedAt time.Time,
	rawPayload []byte,
	cause error,
) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), frontierCleanupTimeout)
	defer cancel()
	if f.deadLetter != nil {
		_ = f.deadLetter.WriteBatch(cleanupCtx, []anansi.DeadLetterRecord{{
			ID:         reqID,
			Spider:     f.spider,
			BucketKey:  bucketKey,
			Reason:     cause.Error(),
			Failures:   failures,
			Deliveries: deliveries,
			FailedAt:   failedAt,
		}})
	}
	if f.onCorruptPayload != nil {
		f.onCorruptPayload(cleanupCtx, reqID, bucketKey, rawPayload, cause)
	}
	sk := f.shardKeys(shard)
	_ = frontierNackScript.Run(cleanupCtx, f.client, sk.nackKeys,
		sk.tag, f.clock().UnixMilli(), 1,
		reqID, token, int(anansi.NackDeadLetter), 0, 0, "", "", "", "",
	).Err()
}

func isHigherWireVersion(wireBytes []byte) bool {
	var env anansi.WireEnvelope
	if err := json.Unmarshal(wireBytes, &env, anansi.JSONUnmarshalOptions()); err != nil {
		return false
	}
	return env.Version > anansi.WireVersion
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case int64:
		return strconv.FormatInt(x, 10)
	default:
		return fmt.Sprint(v)
	}
}
