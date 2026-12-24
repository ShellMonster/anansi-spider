package anansi

import (
	"container/list"
	"net/http"
	"reflect"
	"slices"
	"sync"
	"time"
	"uuid"
)

const (
	defaultSessionMaxActive = 1024
	defaultSessionMaxErrors = 3
	defaultSessionPoolTTL   = 30 * time.Minute
)

// sessionProxyIDMetaKey stores an active SessionPool session's preferred
// ProxyID on an attempt-scoped Request clone so EgressPlanner.Plan prioritizes
// the sticky proxy pre-plan (mirroring accountProxyIDMetaKey) without coupling
// ProxyPool and RateLimiter (ADR-04) or swapping proxies inside Middleware.
var sessionProxyIDMetaKey = NewMetaKey[string]("_anansi_session_proxy_id")

// SessionEvictor is implemented by stateful components (such as HTTPDownloader
// cookie jars, FallbackDownloader chains, ProfilePicker, or ext/tls Downloaders)
// that hold per-session state which must be purged when a session retires.
type SessionEvictor interface {
	EvictSession(sessionID string)
}

var (
	_ SessionEvictor = (*HTTPDownloader)(nil)
	_ SessionEvictor = (*FallbackDownloader)(nil)
	_ SessionEvictor = (*ProfilePicker)(nil)
)

// Session captures a point-in-time snapshot of a logical crawling session
// coordinated by SessionPool.
type Session struct {
	ID               string
	PreferredProxyID string
	Uses             int
	Errors           int
	CreatedAt        time.Time
	Retired          bool
}

type sessionNode struct {
	host string
	sess Session
	elem *list.Element
}

// SessionPool coordinates sticky logical sessions across pre-plan proxy
// affinity, cookie jars, and browser identity profiles with bounded LRU
// capacity and atomic retirement on soft-blocks (401/403/*SoftBlockError).
type SessionPool struct {
	mu        sync.Mutex
	closed    bool
	maxUses   int
	maxErrors int
	ttl       time.Duration
	maxActive int
	now       func() time.Time

	byID     map[string]*sessionNode
	byHost   map[string]*sessionNode
	lru      *list.List // front = most recently used
	evictors []SessionEvictor
}

// NewSessionPool constructs a bounded SessionPool configured with opts.
func NewSessionPool(opts ...SessionPoolOption) *SessionPool {
	p := &SessionPool{
		maxErrors: defaultSessionMaxErrors,
		ttl:       defaultSessionPoolTTL,
		maxActive: defaultSessionMaxActive,
		now:       time.Now,
		byID:      make(map[string]*sessionNode),
		byHost:    make(map[string]*sessionNode),
		lru:       list.New(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p
}

// RegisterEvictor adds ev to the pool's SessionEvictor list if non-nil and not
// already registered. Safe for concurrent use.
func (p *SessionPool) RegisterEvictor(ev SessionEvictor) {
	if p == nil || ev == nil {
		return
	}
	p.mu.Lock()
	p.appendEvictorLocked(ev)
	p.mu.Unlock()
}

func (p *SessionPool) appendEvictorLocked(ev SessionEvictor) {
	if ev == nil {
		return
	}
	comparable := reflect.TypeOf(ev).Comparable()
	if comparable {
		for _, existing := range p.evictors {
			if reflect.TypeOf(existing).Comparable() && existing == ev {
				return
			}
		}
	}
	p.evictors = append(p.evictors, ev)
}

// Acquire returns the active non-expired, non-retired session ID and sticky
// preferred proxy ID for host (or the global scope when host is empty),
// creating a fresh UUIDv7 session when none is active.
func (p *SessionPool) Acquire(host string) (sessionID string, preferredProxyID string) {
	if p == nil {
		return "", ""
	}
	normHost := canonicalHost(host)
	now := p.now()

	var evictedIDs []string
	var evictors []SessionEvictor

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return "", ""
	}

	if node, ok := p.byHost[normHost]; ok {
		if !p.isNodeExhaustedLocked(node, now) {
			p.lru.MoveToFront(node.elem)
			sid := node.sess.ID
			pid := node.sess.PreferredProxyID
			p.mu.Unlock()
			return sid, pid
		}
		p.detachNodeLocked(node)
		evictedIDs = append(evictedIDs, node.sess.ID)
	}

	id := uuid.NewV7().String()
	node := &sessionNode{
		host: normHost,
		sess: Session{
			ID:        id,
			CreatedAt: now,
		},
	}
	node.elem = p.lru.PushFront(node)
	p.byID[id] = node
	p.byHost[normHost] = node

	for len(p.byID) > p.maxActive {
		back := p.lru.Back()
		if back == nil {
			break
		}
		old := back.Value.(*sessionNode)
		p.detachNodeLocked(old)
		evictedIDs = append(evictedIDs, old.sess.ID)
	}
	if len(evictedIDs) > 0 && len(p.evictors) > 0 {
		evictors = slices.Clone(p.evictors)
	}
	p.mu.Unlock()

	for _, eid := range evictedIDs {
		notifySessionEvictors(evictors, eid)
	}
	return id, ""
}

// BindProxy records proxyID as the preferred sticky proxy for sessionID on
// first use so subsequent requests sharing sessionID prefer the same proxy
// pre-plan via EgressPlanner.Plan.
func (p *SessionPool) BindProxy(sessionID, proxyID string) {
	if p == nil || sessionID == "" || proxyID == "" {
		return
	}
	p.mu.Lock()
	if !p.closed {
		if node, ok := p.byID[sessionID]; ok && !node.sess.Retired && node.sess.PreferredProxyID == "" {
			node.sess.PreferredProxyID = proxyID
		}
	}
	p.mu.Unlock()
}

// RecordOutcome updates usage/error counters for sessionID and retires the
// session when err is a *SoftBlockError with RetireSession=true, when status is
// 401/403 (unless a *SoftBlockError explicitly opted out via
// WithSoftBlockRetireSession(false)), or when MaxErrors, MaxUses, or TTL limits
// are reached. Local non-egress poison errors are ignored.
func (p *SessionPool) RecordOutcome(sessionID string, statusCode int, err error) {
	if p == nil || sessionID == "" || isNonEgressPoisonError(err) {
		return
	}

	sb, isSB := IsSoftBlock(err)
	now := p.now()

	var evictors []SessionEvictor
	retired := false

	p.mu.Lock()
	if !p.closed {
		if node, ok := p.byID[sessionID]; ok && !node.sess.Retired {
			node.sess.Uses++
			isErr := (err != nil && !IsDrop(err)) ||
				statusCode == http.StatusUnauthorized ||
				statusCode == http.StatusForbidden ||
				statusCode == http.StatusTooManyRequests ||
				statusCode >= http.StatusInternalServerError
			if isErr {
				node.sess.Errors++
			}

			retireOnBlock := (isSB && sb.RetireSession) ||
				(!isSB && (statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden))
			if retireOnBlock || p.isNodeExhaustedLocked(node, now) {
				p.detachNodeLocked(node)
				retired = true
				if len(p.evictors) > 0 {
					evictors = slices.Clone(p.evictors)
				}
			}
		}
	}
	p.mu.Unlock()

	if retired {
		notifySessionEvictors(evictors, sessionID)
	}
}

// Retire marks sessionID retired, removes it from the active pool, and invokes
// EvictSession on all registered SessionEvictors outside the pool mutex.
func (p *SessionPool) Retire(sessionID string) {
	if p == nil || sessionID == "" {
		return
	}

	var evictors []SessionEvictor
	retired := false

	p.mu.Lock()
	if node, ok := p.byID[sessionID]; ok {
		p.detachNodeLocked(node)
		retired = true
		if len(p.evictors) > 0 {
			evictors = slices.Clone(p.evictors)
		}
	}
	p.mu.Unlock()

	if retired {
		notifySessionEvictors(evictors, sessionID)
	}
}

// Get returns a snapshot of an active session by ID, or (Session{}, false) if
// not active or already retired.
func (p *SessionPool) Get(sessionID string) (Session, bool) {
	if p == nil || sessionID == "" {
		return Session{}, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if node, ok := p.byID[sessionID]; ok {
		return node.sess, true
	}
	return Session{}, false
}

// Len returns the number of currently active sessions in the pool.
func (p *SessionPool) Len() int {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	n := len(p.byID)
	p.mu.Unlock()
	return n
}

// Close retires all active sessions and invokes registered SessionEvictors
// outside the internal mutex. Calling Close multiple times is safe and
// idempotent.
func (p *SessionPool) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	ids := make([]string, 0, len(p.byID))
	for id, node := range p.byID {
		node.sess.Retired = true
		node.elem = nil
		ids = append(ids, id)
	}
	clear(p.byID)
	clear(p.byHost)
	p.lru.Init()
	evictors := slices.Clone(p.evictors)
	p.mu.Unlock()

	for _, id := range ids {
		notifySessionEvictors(evictors, id)
	}
	return nil
}

func (p *SessionPool) isNodeExhaustedLocked(node *sessionNode, now time.Time) bool {
	if node == nil || node.sess.Retired {
		return true
	}
	if p.ttl > 0 && !now.Before(node.sess.CreatedAt.Add(p.ttl)) {
		return true
	}
	if p.maxUses > 0 && node.sess.Uses >= p.maxUses {
		return true
	}
	if p.maxErrors > 0 && node.sess.Errors >= p.maxErrors {
		return true
	}
	return false
}

func (p *SessionPool) detachNodeLocked(node *sessionNode) {
	if node == nil {
		return
	}
	node.sess.Retired = true
	if node.elem != nil {
		p.lru.Remove(node.elem)
		node.elem = nil
	}
	delete(p.byID, node.sess.ID)
	if p.byHost[node.host] == node {
		delete(p.byHost, node.host)
	}
}

func notifySessionEvictors(evictors []SessionEvictor, sessionID string) {
	for _, ev := range evictors {
		if ev != nil {
			ev.EvictSession(sessionID)
		}
	}
}
