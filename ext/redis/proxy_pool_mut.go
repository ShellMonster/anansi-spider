package redis

import (
	"maps"
	"strconv"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type proxyMutKind uint8

const (
	proxyMutEvict proxyMutKind = iota + 1
	proxyMutReport
	proxyMutAdd
)

type proxySnapMutation struct {
	gen       uint64
	kind      proxyMutKind
	proxyID   string
	normHost  string
	hasGScore bool
	gScore    float64
	hasGCD    bool
	gCD       int64
	hasHScore bool
	hScore    float64
	hasHCD    bool
	hCD       int64
	endpoint  anansi.ProxyEndpoint
}

func (p *ProxyPool) recordMutationLocked(m proxySnapMutation) {
	p.mutGen++
	m.gen = p.mutGen
	if len(p.refreshReaders) > 0 {
		p.mutLog = append(p.mutLog, m)
	}
}

func (p *ProxyPool) trimMutationLogLocked() {
	if len(p.refreshReaders) == 0 {
		p.mutLog = nil
		return
	}
	var minGen uint64
	first := true
	for g := range p.refreshReaders {
		if first || g < minGen {
			minGen = g
			first = false
		}
	}
	cut := 0
	for cut < len(p.mutLog) && p.mutLog[cut].gen <= minGen {
		cut++
	}
	if cut > 0 {
		remaining := make([]proxySnapMutation, len(p.mutLog)-cut)
		copy(remaining, p.mutLog[cut:])
		p.mutLog = remaining
	}
}

func (p *ProxyPool) applyLocalAdd(endpoints []anansi.ProxyEndpoint) {
	if len(endpoints) == 0 {
		return
	}
	p.snapMu.Lock()
	defer p.snapMu.Unlock()

	cur := p.snapshot.Load()
	for _, ep := range endpoints {
		m := proxySnapMutation{
			kind:     proxyMutAdd,
			proxyID:  ep.ID,
			endpoint: ep,
		}
		p.recordMutationLocked(m)
		if cur != nil {
			cur = applyMutationCopyOnWrite(cur, m)
		}
	}
	if cur != nil {
		p.snapshot.Store(cur)
	}
}

func (p *ProxyPool) applyLocalRemove(proxyID string) {
	p.snapMu.Lock()
	defer p.snapMu.Unlock()

	m := proxySnapMutation{
		kind:    proxyMutEvict,
		proxyID: proxyID,
	}
	p.recordMutationLocked(m)
	if cur := p.snapshot.Load(); cur != nil {
		if next := applyMutationCopyOnWrite(cur, m); next != cur {
			p.snapshot.Store(next)
		}
	}
}

// applyLocalReportUpdate publishes a copy-on-write snapshot update reflecting
// the result returned by proxyReportScript, keeping SampleCandidates lock-free
// and avoiding 4x HGETALL amplification on every HTTP response.
func (p *ProxyPool) applyLocalReportUpdate(proxyID, normHost string, res []string) {
	if len(res) == 0 {
		return
	}

	var m proxySnapMutation
	switch res[0] {
	case "0", "-1":
		m = proxySnapMutation{
			kind:    proxyMutEvict,
			proxyID: proxyID,
		}
	case "1":
		if len(res) < 5 {
			return
		}
		m = proxySnapMutation{
			kind:     proxyMutReport,
			proxyID:  proxyID,
			normHost: normHost,
		}
		if gs, err := strconv.ParseFloat(res[1], 64); err == nil && gs > 0 {
			m.hasGScore = true
			m.gScore = gs
		}
		if gcd, err := strconv.ParseInt(res[2], 10, 64); err == nil && gcd >= 0 {
			m.hasGCD = true
			m.gCD = gcd
		}
		if normHost != "" {
			if res[3] != "" {
				if hs, err := strconv.ParseFloat(res[3], 64); err == nil && hs > 0 {
					m.hasHScore = true
					m.hScore = hs
				}
			}
			if hcd, err := strconv.ParseInt(res[4], 10, 64); err == nil && hcd > 0 {
				m.hasHCD = true
				m.hCD = hcd
			}
		}
	default:
		return
	}

	p.snapMu.Lock()
	defer p.snapMu.Unlock()

	p.recordMutationLocked(m)
	cur := p.snapshot.Load()
	if cur == nil {
		return
	}
	if next := applyMutationCopyOnWrite(cur, m); next != cur {
		p.snapshot.Store(next)
	}
}

func applyMutationInPlace(snap *proxySnapshot, m proxySnapMutation) {
	switch m.kind {
	case proxyMutEvict:
		idx, ok := snap.byID[m.proxyID]
		if !ok {
			return
		}
		last := len(snap.entries) - 1
		if idx != last {
			snap.entries[idx] = snap.entries[last]
			snap.byID[snap.entries[idx].endpoint.ID] = idx
		}
		snap.entries = snap.entries[:last]
		delete(snap.byID, m.proxyID)
	case proxyMutReport:
		idx, ok := snap.byID[m.proxyID]
		if !ok {
			return
		}
		e := &snap.entries[idx]
		if m.hasGScore {
			e.globalScore = m.gScore
		}
		if m.hasGCD && m.gCD > e.globalCooldownMs {
			e.globalCooldownMs = m.gCD
		}
		if m.normHost != "" {
			if m.hasHScore {
				if e.hostScore == nil {
					e.hostScore = make(map[string]float64, 1)
				}
				e.hostScore[m.normHost] = m.hScore
			}
			if m.hasHCD {
				if e.hostCooldownMs == nil {
					e.hostCooldownMs = make(map[string]int64, 1)
				}
				if m.hCD > e.hostCooldownMs[m.normHost] {
					e.hostCooldownMs[m.normHost] = m.hCD
				}
			}
		}
	case proxyMutAdd:
		if idx, ok := snap.byID[m.proxyID]; ok {
			snap.entries[idx].endpoint = m.endpoint
			return
		}
		snap.byID[m.proxyID] = len(snap.entries)
		snap.entries = append(snap.entries, proxySnapEntry{
			endpoint:    m.endpoint,
			globalScore: initialProxyHealthScore,
		})
	}
}

func applyMutationCopyOnWrite(cur *proxySnapshot, m proxySnapMutation) *proxySnapshot {
	switch m.kind {
	case proxyMutEvict:
		idx, ok := cur.byID[m.proxyID]
		if !ok {
			return cur
		}
		newEntries := make([]proxySnapEntry, 0, len(cur.entries)-1)
		newByID := make(map[string]int, len(cur.entries)-1)
		for i, e := range cur.entries {
			if i == idx {
				continue
			}
			newByID[e.endpoint.ID] = len(newEntries)
			newEntries = append(newEntries, e)
		}
		return &proxySnapshot{entries: newEntries, byID: newByID}
	case proxyMutReport:
		idx, ok := cur.byID[m.proxyID]
		if !ok {
			return cur
		}
		newEntries := make([]proxySnapEntry, len(cur.entries))
		copy(newEntries, cur.entries)
		entry := newEntries[idx]

		if m.hasGScore {
			entry.globalScore = m.gScore
		}
		if m.hasGCD && m.gCD > entry.globalCooldownMs {
			entry.globalCooldownMs = m.gCD
		}
		if m.normHost != "" {
			if m.hasHScore {
				cloned := maps.Clone(entry.hostScore)
				if cloned == nil {
					cloned = make(map[string]float64, 1)
				}
				cloned[m.normHost] = m.hScore
				entry.hostScore = cloned
			}
			if m.hasHCD {
				cloned := maps.Clone(entry.hostCooldownMs)
				if cloned == nil {
					cloned = make(map[string]int64, 1)
				}
				if m.hCD > cloned[m.normHost] {
					cloned[m.normHost] = m.hCD
				}
				entry.hostCooldownMs = cloned
			}
		}
		newEntries[idx] = entry
		return &proxySnapshot{entries: newEntries, byID: cur.byID}
	case proxyMutAdd:
		if idx, ok := cur.byID[m.proxyID]; ok {
			newEntries := make([]proxySnapEntry, len(cur.entries))
			copy(newEntries, cur.entries)
			newEntries[idx].endpoint = m.endpoint
			return &proxySnapshot{entries: newEntries, byID: cur.byID}
		}
		newEntries := make([]proxySnapEntry, len(cur.entries)+1)
		copy(newEntries, cur.entries)
		newEntries[len(cur.entries)] = proxySnapEntry{
			endpoint:    m.endpoint,
			globalScore: initialProxyHealthScore,
		}
		newByID := maps.Clone(cur.byID)
		if newByID == nil {
			newByID = make(map[string]int, 1)
		}
		newByID[m.proxyID] = len(cur.entries)
		return &proxySnapshot{entries: newEntries, byID: newByID}
	default:
		return cur
	}
}

func parseProxyMeta(val string) (failures int, score float64, globalCooldownMs int64) {
	parts := strings.Split(val, "|")
	if len(parts) >= 1 {
		failures, _ = strconv.Atoi(parts[0])
	}
	if len(parts) >= 2 {
		score, _ = strconv.ParseFloat(parts[1], 64)
	}
	if len(parts) >= 3 {
		globalCooldownMs, _ = strconv.ParseInt(parts[2], 10, 64)
	}
	return failures, score, globalCooldownMs
}

// splitProxyHostField parses length-prefixed composite Hash fields of the form
// "<len(proxyID)>:<proxyID>:<host>" so arbitrary delimiters inside proxyID or
// host (including '|' and ':') are preserved unambiguously.
func splitProxyHostField(field string) (proxyID, host string, ok bool) {
	colon := strings.IndexByte(field, ':')
	if colon <= 0 {
		return "", "", false
	}
	idLen, err := strconv.Atoi(field[:colon])
	if err != nil || idLen <= 0 {
		return "", "", false
	}
	rest := field[colon+1:]
	if len(rest) < idLen+2 || rest[idLen] != ':' {
		return "", "", false
	}
	return rest[:idLen], rest[idLen+1:], true
}
