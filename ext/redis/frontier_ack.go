package redis

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// ExtendBatch extends active leases whose fencing tokens match atomically in Lua.
// Any stale or missing token leaves that lease untouched and returns anansi.ErrLeaseLost.
func (f *Frontier) ExtendBatch(ctx context.Context, leases []anansi.Lease, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.closed.Load() {
		return anansi.ErrFrontierClosed
	}
	if len(leases) == 0 {
		return nil
	}
	if ttl <= 0 {
		ttl = f.defaultLeaseTTL
	}
	now := f.clock()
	nowMs := now.UnixMilli()
	newExpireMs := now.Add(ttl).UnixMilli()

	byShard := make(map[int][]anansi.Lease)
	for _, l := range leases {
		shard := shardForBucket(l.BucketKey, f.shards)
		byShard[shard] = append(byShard[shard], l)
	}

	var lostCount int64
	for shard, group := range byShard {
		sk := f.shardKeys(shard)
		args := make([]any, 0, 3+len(group)*2)
		args = append(args, newExpireMs, nowMs, len(group))
		for _, l := range group {
			args = append(args, l.ID, l.Token)
		}
		lost, err := frontierExtendScript.Run(ctx, f.client, sk.extendKeys, args...).Int64()
		if err != nil {
			return fmt.Errorf("anansi/redis: frontier extend shard %d: %w", shard, err)
		}
		lostCount += lost
	}
	if lostCount > 0 {
		return anansi.ErrLeaseLost
	}
	return nil
}

// AckBatch verifies fencing tokens atomically in Lua and removes :inflight,
// :payload, :meta, and :active_fp entries in the same script (zero Hash leaks).
func (f *Frontier) AckBatch(ctx context.Context, leases []anansi.Lease) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.closed.Load() {
		return anansi.ErrFrontierClosed
	}
	if len(leases) == 0 {
		return nil
	}

	byShard := make(map[int][]anansi.Lease)
	for _, l := range leases {
		shard := shardForBucket(l.BucketKey, f.shards)
		byShard[shard] = append(byShard[shard], l)
	}

	var lostCount int64
	for shard, group := range byShard {
		sk := f.shardKeys(shard)
		args := make([]any, 0, 1+len(group)*2)
		args = append(args, len(group))
		for _, l := range group {
			args = append(args, l.ID, l.Token)
		}
		lost, err := frontierAckScript.Run(ctx, f.client, sk.ackKeys, args...).Int64()
		if err != nil {
			return fmt.Errorf("anansi/redis: frontier ack shard %d: %w", shard, err)
		}
		lostCount += lost
	}
	if lostCount > 0 {
		return anansi.ErrLeaseLost
	}
	return nil
}

// NackBatch verifies fencing tokens atomically in Lua and applies NackDefer
// (preserving Failures, Invariant 3), NackRetry (incrementing Failures and
// persisting any replacement Request payload/fingerprint/bucket atomically), or
// NackDeadLetter (cleaning up all keys atomically).
func (f *Frontier) NackBatch(ctx context.Context, decisions []anansi.NackDecision) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.closed.Load() {
		return anansi.ErrFrontierClosed
	}
	if len(decisions) == 0 {
		return nil
	}

	type preparedNack struct {
		lease      anansi.Lease
		oldShard   int
		action     int // 0=Defer, 1=Retry(same-shard), 2=DeadLetter, 3=Retry(cross-shard verify+extend)
		delayMs    int64
		hasReplace int
		newBucket  string
		newShard   int
		newPrioKey string
		newFP      string
		newPayload []byte
	}

	nowMs := f.clock().UnixMilli()
	byShard := make(map[int][]preparedNack)

	for _, d := range decisions {
		oldShard := shardForBucket(d.Lease.BucketKey, f.shards)
		delayMs := max(d.Delay.Milliseconds(), 0)
		pn := preparedNack{
			lease:    d.Lease,
			oldShard: oldShard,
			action:   int(d.Action),
			delayMs:  delayMs,
			newShard: oldShard,
		}

		if d.Action == anansi.NackRetry && d.Lease.Request != nil {
			cp := d.Lease.Request.CloneForAttempt()
			cp.ID = d.Lease.ID

			switch {
			case cp.BucketKey == "":
				cp.BucketKey = f.resolveBucketKey(cp)
			case cp.BucketKey == d.Lease.BucketKey:
				// Detect direct callers who cloned Lease.Request and mutated URL
				// while leaving the old BucketKey intact, without clobbering an
				// explicit custom BucketKey when the URL is unchanged.
				probe := *cp
				probe.BucketKey = ""
				if candidateBK := f.resolveBucketKey(&probe); candidateBK != d.Lease.BucketKey {
					if origURL, ok := f.storedRequestURL(ctx, oldShard, d.Lease.ID); ok && origURL != cp.URL {
						cp.BucketKey = candidateBK
					}
				}
			}

			var newFP string
			if cp.FilterRepeat {
				var err error
				newFP, err = cp.Fingerprint()
				if err != nil {
					return err
				}
			}

			wireBytes, err := anansi.MarshalWire(cp)
			if err != nil {
				return fmt.Errorf("anansi/redis: marshal retry request %q: %w", cp.ID, err)
			}
			stored, err := encodePayload(wireBytes, f.compressThreshold)
			if err != nil {
				return err
			}

			newShard := shardForBucket(cp.BucketKey, f.shards)
			pn.hasReplace = 1
			pn.newBucket = cp.BucketKey
			pn.newShard = newShard
			pn.newPrioKey = encodePriorityKey(cp.Priority)
			pn.newFP = newFP
			pn.newPayload = stored
			if newShard != oldShard {
				pn.action = 3 // Phase 1: fencing-verify & extend oldShard lease before move-in
			}
		}

		byShard[oldShard] = append(byShard[oldShard], pn)
	}

	type moveInItem struct {
		pn      preparedNack
		del     int
		newFail int
	}
	moveInsByShard := make(map[int][]moveInItem)

	var lostCount int64
	for shard := 0; shard < f.shards; shard++ {
		group := byShard[shard]
		if len(group) == 0 {
			continue
		}
		sk := f.shardKeys(shard)
		args := make([]any, 0, 3+len(group)*9)
		args = append(args, sk.tag, nowMs, len(group))
		for _, pn := range group {
			args = append(args,
				pn.lease.ID,
				pn.lease.Token,
				pn.action,
				pn.delayMs,
				pn.hasReplace,
				pn.newBucket,
				pn.newPrioKey,
				pn.newFP,
				pn.newPayload,
			)
		}
		res, err := frontierNackScript.Run(ctx, f.client, sk.nackKeys, args...).StringSlice()
		if err != nil {
			return fmt.Errorf("anansi/redis: frontier nack shard %d: %w", shard, err)
		}
		if len(res) == 0 || (len(res)-1)%3 != 0 {
			return fmt.Errorf("anansi/redis: unexpected nack result length %d", len(res))
		}
		lost, err := strconv.ParseInt(res[0], 10, 64)
		if err != nil {
			return fmt.Errorf("anansi/redis: parse nack lost count: %w", err)
		}
		lostCount += lost

		for i := 1; i < len(res); i += 3 {
			idx, err := strconv.Atoi(res[i])
			if err != nil || idx < 0 || idx >= len(group) {
				return fmt.Errorf("anansi/redis: invalid moved item index %q", res[i])
			}
			del, _ := strconv.Atoi(res[i+1])
			newFail, _ := strconv.Atoi(res[i+2])
			pn := group[idx]
			moveInsByShard[pn.newShard] = append(moveInsByShard[pn.newShard], moveInItem{
				pn:      pn,
				del:     del,
				newFail: newFail,
			})
		}
	}

	// Phase 2: Idempotently insert moved items into their destination shards BEFORE
	// deleting from old shards so crashes/errors yield at-least-once redelivery.
	cleanupByOldShard := make(map[int][]anansi.Lease)
	var moveErr error
	for dstShard := 0; dstShard < f.shards; dstShard++ {
		items := moveInsByShard[dstShard]
		if len(items) == 0 {
			continue
		}
		sk := f.shardKeys(dstShard)
		args := make([]any, 0, 3+len(items)*8)
		args = append(args, sk.tag, nowMs, len(items))
		for _, it := range items {
			args = append(args,
				it.pn.lease.ID,
				it.pn.newBucket,
				it.pn.newPrioKey,
				it.pn.newFP,
				it.pn.newPayload,
				it.del,
				it.newFail,
				it.pn.delayMs,
			)
		}
		if err := frontierMoveInScript.Run(ctx, f.client, sk.moveInKeys, args...).Err(); err != nil {
			moveErr = fmt.Errorf("anansi/redis: frontier move-in shard %d: %w", dstShard, err)
			break
		}
		for _, it := range items {
			cleanupByOldShard[it.pn.oldShard] = append(cleanupByOldShard[it.pn.oldShard], it.pn.lease)
		}
	}

	// Phase 3: Fencing-delete moved items from old shards under WithoutCancel
	// so destination commits are cleaned up even if ctx was canceled mid-flight.
	var cleanupErr error
	if len(cleanupByOldShard) > 0 {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), frontierCleanupTimeout)
		defer cancel()
		for oldShard := 0; oldShard < f.shards; oldShard++ {
			group := cleanupByOldShard[oldShard]
			if len(group) == 0 {
				continue
			}
			sk := f.shardKeys(oldShard)
			args := make([]any, 0, 3+len(group)*9)
			args = append(args, sk.tag, nowMs, len(group))
			for _, l := range group {
				args = append(args, l.ID, l.Token, int(anansi.NackDeadLetter), 0, 0, "", "", "", "")
			}
			res, err := frontierNackScript.Run(cleanupCtx, f.client, sk.nackKeys, args...).StringSlice()
			if err != nil {
				if cleanupErr == nil {
					cleanupErr = fmt.Errorf("anansi/redis: frontier move-out cleanup shard %d: %w", oldShard, err)
				}
				continue
			}
			if len(res) > 0 {
				if lost, err := strconv.ParseInt(res[0], 10, 64); err == nil {
					lostCount += lost
				}
			}
		}
	}

	if moveErr != nil {
		return moveErr
	}
	if cleanupErr != nil {
		return cleanupErr
	}
	if lostCount > 0 {
		return anansi.ErrLeaseLost
	}
	return nil
}
