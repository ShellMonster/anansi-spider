package redis

import (
	"context"
	json "encoding/json/v2"
	"fmt"
	"strconv"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type proxySnapEntry struct {
	endpoint         anansi.ProxyEndpoint
	globalScore      float64
	globalCooldownMs int64
	hostCooldownMs   map[string]int64
	hostScore        map[string]float64
}

type proxySnapshot struct {
	entries []proxySnapEntry
	byID    map[string]int
}

// RefreshSnapshot pulls all proxy endpoints, health metadata, and per-host
// cooldowns from Redis in a single pipelined RTT, replays any concurrent local
// mutations recorded while the fetch was in flight (preventing stale snapshots
// from resurrecting evicted or cooled-down proxies), swaps the local read-only
// snapshot cache, and atomically prunes expired/orphaned Hash fields in Redis.
func (p *ProxyPool) RefreshSnapshot(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.closed.Load() {
		return anansi.ErrProxyPoolClosed
	}

	p.snapMu.Lock()
	startGen := p.mutGen
	p.nextRefreshSeq++
	mySeq := p.nextRefreshSeq
	if p.refreshReaders == nil {
		p.refreshReaders = make(map[uint64]int)
	}
	p.refreshReaders[startGen]++
	p.snapMu.Unlock()

	readerReleased := false
	releaseReaderLocked := func() {
		if readerReleased {
			return
		}
		readerReleased = true
		if c := p.refreshReaders[startGen]; c <= 1 {
			delete(p.refreshReaders, startGen)
		} else {
			p.refreshReaders[startGen] = c - 1
		}
		p.trimMutationLogLocked()
	}
	defer func() {
		if !readerReleased {
			p.snapMu.Lock()
			releaseReaderLocked()
			p.snapMu.Unlock()
		}
	}()

	pipe := p.client.Pipeline()
	poolCmd := pipe.HGetAll(ctx, p.poolKey)
	metaCmd := pipe.HGetAll(ctx, p.metaKey)
	cdCmd := pipe.HGetAll(ctx, p.hostCooldownKey)
	scoreCmd := pipe.HGetAll(ctx, p.hostScoreKey)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("anansi/redis: refresh proxy snapshot: %w", err)
	}

	now := p.clock()
	nowMs := now.UnixMilli()

	poolMap := poolCmd.Val()
	metaMap := metaCmd.Val()
	cdMap := cdCmd.Val()
	scoreMap := scoreCmd.Val()

	snap := &proxySnapshot{
		entries: make([]proxySnapEntry, 0, len(poolMap)),
		byID:    make(map[string]int, len(poolMap)),
	}

	var expiredPairs []string
	needsPrune := false

	for id, rawEP := range poolMap {
		var ep anansi.ProxyEndpoint
		if err := json.Unmarshal([]byte(rawEP), &ep, anansi.JSONUnmarshalOptions()); err != nil {
			continue
		}
		if ep.ID == "" {
			ep.ID = id
		}
		if !ep.ExpiresAt.IsZero() && !ep.ExpiresAt.After(now) {
			expiredPairs = append(expiredPairs, id, rawEP)
			needsPrune = true
			continue
		}

		globalScore := initialProxyHealthScore
		var globalCooldownMs int64
		if m, ok := metaMap[id]; ok {
			_, gs, gcd := parseProxyMeta(m)
			if gs > 0 {
				globalScore = gs
			}
			globalCooldownMs = gcd
		}

		idx := len(snap.entries)
		snap.byID[id] = idx
		snap.entries = append(snap.entries, proxySnapEntry{
			endpoint:         ep,
			globalScore:      globalScore,
			globalCooldownMs: globalCooldownMs,
		})
	}

	if !needsPrune {
		for id := range metaMap {
			if _, exists := snap.byID[id]; !exists {
				needsPrune = true
				break
			}
		}
	}

	for field, val := range cdMap {
		pid, host, ok := splitProxyHostField(field)
		if !ok {
			needsPrune = true
			continue
		}
		idx, exists := snap.byID[pid]
		if !exists {
			needsPrune = true
			continue
		}
		untilMs, err := strconv.ParseInt(val, 10, 64)
		if err != nil || untilMs <= nowMs {
			needsPrune = true
			continue
		}
		if snap.entries[idx].hostCooldownMs == nil {
			snap.entries[idx].hostCooldownMs = make(map[string]int64)
		}
		snap.entries[idx].hostCooldownMs[host] = untilMs
	}

	for field, val := range scoreMap {
		pid, host, ok := splitProxyHostField(field)
		if !ok {
			needsPrune = true
			continue
		}
		idx, exists := snap.byID[pid]
		if !exists {
			needsPrune = true
			continue
		}
		sc, err := strconv.ParseFloat(val, 64)
		if err != nil || sc <= 0 {
			continue
		}
		if snap.entries[idx].hostScore == nil {
			snap.entries[idx].hostScore = make(map[string]float64)
		}
		snap.entries[idx].hostScore[host] = sc
	}

	p.snapMu.Lock()
	if mySeq > p.committedRefreshSeq {
		for _, m := range p.mutLog {
			if m.gen > startGen {
				applyMutationInPlace(snap, m)
			}
		}
		p.snapshot.Store(snap)
		p.committedRefreshSeq = mySeq
	}
	releaseReaderLocked()
	p.snapMu.Unlock()

	if needsPrune {
		if err := p.pruneRedis(ctx, nowMs, expiredPairs); err != nil {
			return fmt.Errorf("anansi/redis: prune proxy pool: %w", err)
		}
	}
	return nil
}

func (p *ProxyPool) pruneRedis(ctx context.Context, nowMs int64, expiredPairs []string) error {
	keys := []string{p.poolKey, p.metaKey, p.hostCooldownKey, p.hostScoreKey}
	const maxPairsPerCall = 500 // 1000 ARGV strings per Lua invocation

	if len(expiredPairs) == 0 {
		return proxyPruneScript.Run(ctx, p.client, keys, nowMs, 1).Err()
	}

	for start := 0; start < len(expiredPairs); start += maxPairsPerCall * 2 {
		end := min(start+maxPairsPerCall*2, len(expiredPairs))
		sweepAll := 0
		if end == len(expiredPairs) {
			sweepAll = 1
		}
		args := make([]any, 0, 2+(end-start))
		args = append(args, nowMs, sweepAll)
		for _, s := range expiredPairs[start:end] {
			args = append(args, s)
		}
		if err := proxyPruneScript.Run(ctx, p.client, keys, args...).Err(); err != nil {
			return err
		}
	}
	return nil
}
