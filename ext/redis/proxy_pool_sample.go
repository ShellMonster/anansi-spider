package redis

import (
	"context"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// SampleCandidates selects up to k eligible (unexpired, non-cooled-down) proxy
// candidates for host purely from the local read-only snapshot cache (ZERO
// per-request Redis RTT) using Power-of-K-Choices sampling.
func (p *ProxyPool) SampleCandidates(ctx context.Context, host string, k int) ([]anansi.ProxyEndpoint, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.closed.Load() {
		return nil, anansi.ErrProxyPoolClosed
	}
	if k <= 0 {
		return nil, nil
	}

	snap := p.snapshot.Load()
	if snap == nil || len(snap.entries) == 0 {
		return nil, nil
	}

	normHost := anansi.CanonicalHost(host)
	now := p.clock()
	nowMs := now.UnixMilli()

	eligible := make([]anansi.ScoredProxyCandidate, 0, len(snap.entries))
	for i := range snap.entries {
		e := &snap.entries[i]
		if !e.endpoint.ExpiresAt.IsZero() && !e.endpoint.ExpiresAt.After(now) {
			continue
		}
		if e.globalCooldownMs > nowMs {
			continue
		}
		score := e.globalScore
		if normHost != "" {
			if e.hostCooldownMs != nil && e.hostCooldownMs[normHost] > nowMs {
				continue
			}
			if e.hostScore != nil {
				if hs, ok := e.hostScore[normHost]; ok && hs > 0 {
					score = hs
				}
			}
		}
		eligible = append(eligible, anansi.ScoredProxyCandidate{
			Endpoint: e.endpoint,
			Score:    score,
		})
	}

	return anansi.SampleScoredProxies(eligible, k), nil
}
