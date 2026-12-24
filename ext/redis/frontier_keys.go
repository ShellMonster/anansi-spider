package redis

import (
	"fmt"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type frontierShardKeys struct {
	tag            string
	schedule       string
	inflight       string
	payload        string
	meta           string
	activeFP       string
	delayed        string
	bucketCooldown string
	tokenSeq       string
	enqSeq         string

	pushKeys     []string
	popKeys      []string
	extendKeys   []string
	ackKeys      []string
	nackKeys     []string
	moveInKeys   []string
	cooldownKeys []string
}

func buildFrontierShardKeys(spider string, shard int) frontierShardKeys {
	tag := shardTag(spider, shard)
	sk := frontierShardKeys{
		tag:            tag,
		schedule:       tag + ":frontier:schedule",
		inflight:       tag + ":inflight",
		payload:        tag + ":payload",
		meta:           tag + ":meta",
		activeFP:       tag + ":active_fp",
		delayed:        tag + ":delayed",
		bucketCooldown: tag + ":bucket_cooldown",
		tokenSeq:       tag + ":token_seq",
		enqSeq:         tag + ":enq_seq",
	}
	sk.pushKeys = []string{sk.schedule, sk.payload, sk.meta, sk.activeFP, sk.bucketCooldown, sk.enqSeq}
	sk.popKeys = []string{sk.schedule, sk.inflight, sk.payload, sk.meta, sk.delayed, sk.bucketCooldown, sk.tokenSeq, sk.enqSeq}
	sk.extendKeys = []string{sk.inflight, sk.meta}
	sk.ackKeys = []string{sk.inflight, sk.payload, sk.meta, sk.activeFP}
	sk.nackKeys = []string{sk.schedule, sk.inflight, sk.payload, sk.meta, sk.activeFP, sk.delayed, sk.bucketCooldown, sk.enqSeq}
	sk.moveInKeys = []string{sk.schedule, sk.payload, sk.meta, sk.activeFP, sk.delayed, sk.bucketCooldown, sk.enqSeq}
	sk.cooldownKeys = []string{sk.schedule, sk.bucketCooldown}
	return sk
}

func (f *Frontier) shardKeys(shard int) *frontierShardKeys {
	return &f.shardKeyTable[shard]
}

func (f *Frontier) resolveBucketKey(req *anansi.Request) string {
	return anansi.ResolveBucketKey(req, f.policy)
}

type encodedFrontierReq struct {
	id       string
	bucket   string
	priority int
	fp       string
	payload  []byte
}

func (f *Frontier) preparePushByShard(reqs []*anansi.Request) (map[int][]encodedFrontierReq, error) {
	byShard := make(map[int][]encodedFrontierReq)
	var seenIDs map[string]struct{}
	var seenFPs map[string]struct{}
	if len(reqs) > 1 {
		seenIDs = make(map[string]struct{}, len(reqs))
		seenFPs = make(map[string]struct{}, len(reqs))
	}
	for _, r := range reqs {
		if r == nil {
			continue
		}
		var fp string
		if r.FilterRepeat {
			var err error
			fp, err = r.Fingerprint()
			if err != nil {
				return nil, err
			}
		}
		if seenIDs != nil {
			if r.ID != "" {
				if _, dup := seenIDs[r.ID]; dup {
					continue
				}
			}
			if fp != "" {
				if _, dup := seenFPs[fp]; dup {
					continue
				}
			}
		}
		cp := r.CloneForAttempt()
		if cp.ID == "" {
			cp.ID = uuid.NewV7().String()
		}
		if seenIDs != nil {
			seenIDs[cp.ID] = struct{}{}
			if fp != "" {
				seenFPs[fp] = struct{}{}
			}
		}
		bk := f.resolveBucketKey(cp)
		cp.BucketKey = bk

		wireBytes, err := anansi.MarshalWire(cp)
		if err != nil {
			return nil, fmt.Errorf("anansi/redis: marshal request %q: %w", cp.ID, err)
		}
		stored, err := encodePayload(wireBytes, f.compressThreshold)
		if err != nil {
			return nil, err
		}

		shard := shardForBucket(bk, f.shards)
		byShard[shard] = append(byShard[shard], encodedFrontierReq{
			id:       cp.ID,
			bucket:   bk,
			priority: cp.Priority,
			fp:       fp,
			payload:  stored,
		})
	}
	return byShard, nil
}
