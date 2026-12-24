package anansi

import (
	"container/list"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"
	"unique"
)

type sessionKey struct {
	proxyID unique.Handle[string]
	host    unique.Handle[string]
}

type sessionEntry struct {
	key        sessionKey
	sessionTag unique.Handle[string]
	profileIdx int
	expiresAt  time.Time
	elem       *list.Element
}

func extractProfileSessionTag(stickyKey string) string {
	if idx := strings.IndexByte(stickyKey, '\x00'); idx >= 0 {
		return stickyKey[idx+1:]
	}
	return stickyKey
}

// ProfilePicker selects coherent BrowserProfiles using either session-sticky
// mode (default: sticky per (proxyID, host) with bounded LRU/TTL eviction and
// Rotate on block) or weighted per-request random mode.
type ProfilePicker struct {
	profiles         []BrowserProfile
	cumWeights       []int
	totalWeight      int
	sessionTTL       time.Duration
	maxSessions      int
	perRequestRandom bool
	now              func() time.Time
	randIntN         func(int) int

	mu        sync.Mutex
	sessions  map[sessionKey]*sessionEntry
	bySession map[unique.Handle[string]]map[sessionKey]*sessionEntry
	lru       *list.List // front = most recently used
}

// NewProfilePicker builds a ProfilePicker. Without explicit categories or
// custom profiles, it selects built-in desktop Chrome profiles aligned to
// runtime.GOOS.
func NewProfilePicker(opts ...ProfilePickerOption) *ProfilePicker {
	cfg := profilePickerConfig{
		sessionTTL:  defaultProfileSessionTTL,
		maxSessions: defaultProfileMaxSessions,
		clock:       time.Now,
		randIntN:    rand.IntN,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	pool := buildProfilePool(cfg)
	if len(pool) == 0 {
		// Guaranteed non-empty fallback to host-aligned Chrome profiles.
		pool = filterByOS(BuiltinProfiles(CategoryChrome), []string{hostProfileOS()})
		if len(pool) == 0 {
			pool = BuiltinProfiles(CategoryChrome)
		}
	}

	if cfg.acceptLanguage != "" {
		for i := range pool {
			if pool[i].Headers == nil {
				pool[i].Headers = make(map[string]string)
			}
			pool[i].Headers["Accept-Language"] = cfg.acceptLanguage
		}
	}

	cum := make([]int, len(pool))
	total := 0
	for i := range pool {
		w := pool[i].Weight
		if w <= 0 {
			w = 1
		}
		total += w
		cum[i] = total
	}

	p := &ProfilePicker{
		profiles:         pool,
		cumWeights:       cum,
		totalWeight:      total,
		sessionTTL:       cfg.sessionTTL,
		maxSessions:      cfg.maxSessions,
		perRequestRandom: cfg.perRequestRandom,
		now:              cfg.clock,
		randIntN:         cfg.randIntN,
	}
	if !cfg.perRequestRandom {
		p.sessions = make(map[sessionKey]*sessionEntry)
		p.bySession = make(map[unique.Handle[string]]map[sessionKey]*sessionEntry)
		p.lru = list.New()
	}
	return p
}

func buildProfilePool(cfg profilePickerConfig) []BrowserProfile {
	if len(cfg.customProfiles) > 0 {
		pool := make([]BrowserProfile, len(cfg.customProfiles))
		for i, p := range cfg.customProfiles {
			pool[i] = p.Clone()
		}
		if cfg.osFilterSet && len(cfg.osFilter) > 0 && !slices.Contains(cfg.osFilter, "*") {
			filtered := filterByOS(pool, cfg.osFilter)
			if len(filtered) > 0 {
				return filtered
			}
		}
		return pool
	}

	cats := cfg.categories
	if len(cats) == 0 {
		cats = []BrowserCategory{CategoryChrome}
	}

	// Explicit OS filter set by caller.
	if cfg.osFilterSet && len(cfg.osFilter) > 0 {
		all := BuiltinProfiles(cats...)
		if slices.Contains(cfg.osFilter, "*") {
			return all
		}
		return filterByOS(all, cfg.osFilter)
	}

	// Default OS alignment: align categories that support the host OS (e.g.
	// desktop Chrome/Firefox/Edge) to runtime.GOOS while preserving categories
	// that do not have a variant on the host OS (e.g. Safari on Linux, Mobile,
	// Crawlers).
	hostOS := hostProfileOS()
	seen := make(map[BrowserCategory]struct{}, len(cats))
	var out []BrowserProfile
	for _, cat := range cats {
		if _, dup := seen[cat]; dup {
			continue
		}
		seen[cat] = struct{}{}
		catProfiles := BuiltinProfiles(cat)
		matched := filterByOS(catProfiles, []string{hostOS})
		if len(matched) > 0 {
			out = append(out, matched...)
		} else {
			out = append(out, catProfiles...)
		}
	}
	return out
}

func filterByOS(profiles []BrowserProfile, allowed []string) []BrowserProfile {
	var out []BrowserProfile
	for _, p := range profiles {
		pOS := normalizeProfileOS(p.OS)
		if slices.Contains(allowed, pOS) {
			out = append(out, p)
		}
	}
	return out
}

// Profiles returns a cloned snapshot of the active profile pool.
func (p *ProfilePicker) Profiles() []BrowserProfile {
	out := make([]BrowserProfile, len(p.profiles))
	for i := range p.profiles {
		out[i] = p.profiles[i].Clone()
	}
	return out
}

// Pick returns a BrowserProfile for (proxyID, host). In session-sticky mode,
// the same profile is returned for SessionTTL unless Rotate is called.
func (p *ProfilePicker) Pick(proxyID, host string) BrowserProfile {
	if p.perRequestRandom {
		idx := p.pickWeightedIndex(-1)
		return p.profiles[idx].Clone()
	}

	key := sessionKey{
		proxyID: unique.Make(proxyID),
		host:    unique.Make(canonicalHost(host)),
	}
	now := p.now()

	p.mu.Lock()
	if ent, ok := p.sessions[key]; ok {
		if now.Before(ent.expiresAt) {
			p.lru.MoveToFront(ent.elem)
			idx := ent.profileIdx
			p.mu.Unlock()
			return p.profiles[idx].Clone()
		}
		p.removeSessionLocked(ent)
	}

	idx := p.pickWeightedIndex(-1)
	p.putSessionLocked(key, idx, now.Add(p.sessionTTL))
	p.mu.Unlock()
	return p.profiles[idx].Clone()
}

// Rotate evicts the current sticky profile for (proxyID, host) and selects a
// new BrowserProfile (avoiding the previous profile when the pool has > 1).
func (p *ProfilePicker) Rotate(proxyID, host string) BrowserProfile {
	if p.perRequestRandom {
		idx := p.pickWeightedIndex(-1)
		return p.profiles[idx].Clone()
	}

	key := sessionKey{
		proxyID: unique.Make(proxyID),
		host:    unique.Make(canonicalHost(host)),
	}
	now := p.now()

	p.mu.Lock()
	prevIdx := -1
	if ent, ok := p.sessions[key]; ok {
		prevIdx = ent.profileIdx
		p.removeSessionLocked(ent)
	}
	idx := p.pickWeightedIndex(prevIdx)
	p.putSessionLocked(key, idx, now.Add(p.sessionTTL))
	p.mu.Unlock()
	return p.profiles[idx].Clone()
}

// EvictSession removes all cached sticky profiles tied to sessionID
// (implementing SessionEvictor).
func (p *ProfilePicker) EvictSession(sessionID string) {
	if p == nil || p.perRequestRandom || sessionID == "" {
		return
	}
	tag := unique.Make(sessionID)
	p.mu.Lock()
	defer p.mu.Unlock()
	bucket := p.bySession[tag]
	if len(bucket) == 0 {
		return
	}
	for _, ent := range bucket {
		p.removeSessionLocked(ent)
	}
}

func (p *ProfilePicker) sessionCount() int {
	if p.perRequestRandom {
		return 0
	}
	p.mu.Lock()
	n := len(p.sessions)
	p.mu.Unlock()
	return n
}

func (p *ProfilePicker) pickWeightedIndex(excludeIdx int) int {
	n := len(p.profiles)
	if n <= 1 {
		return 0
	}
	if excludeIdx < 0 || excludeIdx >= n {
		target := p.randIntN(p.totalWeight)
		for i, c := range p.cumWeights {
			if target < c {
				return i
			}
		}
		return n - 1
	}

	excludedWeight := p.profiles[excludeIdx].Weight
	if excludedWeight <= 0 {
		excludedWeight = 1
	}
	remaining := p.totalWeight - excludedWeight
	if remaining <= 0 {
		return (excludeIdx + 1) % n
	}
	target := p.randIntN(remaining)
	acc := 0
	for i := range p.profiles {
		if i == excludeIdx {
			continue
		}
		w := p.profiles[i].Weight
		if w <= 0 {
			w = 1
		}
		acc += w
		if target < acc {
			return i
		}
	}
	return (excludeIdx + 1) % n
}

func (p *ProfilePicker) putSessionLocked(key sessionKey, idx int, expiresAt time.Time) {
	tag := unique.Make(extractProfileSessionTag(key.proxyID.Value()))
	ent := &sessionEntry{
		key:        key,
		sessionTag: tag,
		profileIdx: idx,
		expiresAt:  expiresAt,
	}
	ent.elem = p.lru.PushFront(ent)
	p.sessions[key] = ent
	if tag.Value() != "" {
		bucket := p.bySession[tag]
		if bucket == nil {
			bucket = make(map[sessionKey]*sessionEntry)
			p.bySession[tag] = bucket
		}
		bucket[key] = ent
	}

	for len(p.sessions) > p.maxSessions {
		back := p.lru.Back()
		if back == nil {
			break
		}
		p.removeSessionLocked(back.Value.(*sessionEntry))
	}
}

func (p *ProfilePicker) removeSessionLocked(ent *sessionEntry) {
	if ent.elem != nil {
		p.lru.Remove(ent.elem)
		ent.elem = nil
	}
	delete(p.sessions, ent.key)
	if ent.sessionTag.Value() != "" {
		if bucket := p.bySession[ent.sessionTag]; bucket != nil {
			delete(bucket, ent.key)
			if len(bucket) == 0 {
				delete(p.bySession, ent.sessionTag)
			}
		}
	}
}
