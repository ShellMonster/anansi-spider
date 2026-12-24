package anansi

import (
	"container/list"
	"context"
	"sync"
	"time"

	internalrobots "github.com/ShellMonster/anansi-spider/internal/robots"
)

const defaultRobotsMaxEntries = 4096

// RobotsPolicy represents the parsed RFC 9309 robots.txt rules effective for a
// specific crawler User-Agent on an origin.
type RobotsPolicy struct {
	inner *internalrobots.Policy
}

func disallowAllRobotsPolicy() *RobotsPolicy {
	return &RobotsPolicy{inner: internalrobots.DisallowAll()}
}

// Allowed reports whether path (a request path with optional query string, or
// a full HTTP(S) URL) is permitted by this policy under RFC 9309 longest-match
// precedence with Allow winning ties over Disallow.
func (p *RobotsPolicy) Allowed(path string) bool {
	if p == nil || p.inner == nil {
		return true
	}
	return p.inner.Allowed(path)
}

// CrawlDelay returns the Crawl-delay duration specified for the matched
// User-Agent group, or 0 if unset.
func (p *RobotsPolicy) CrawlDelay() time.Duration {
	if p == nil || p.inner == nil {
		return 0
	}
	return p.inner.CrawlDelay()
}

// Sitemaps returns a copy of all Sitemap URLs declared in the robots.txt file.
func (p *RobotsPolicy) Sitemaps() []string {
	if p == nil || p.inner == nil {
		return nil
	}
	return p.inner.Sitemaps()
}

// ParseRobotsTxt parses a robots.txt document according to RFC 9309 for the
// specified userAgent (exact/prefix case-insensitive matching falling back to
// "*"). Supports UTF-8 BOM stripping, longest-match precedence, Allow/Disallow
// tie-breaking, "*" wildcards, "$" end anchors, Crawl-delay, and Sitemap.
func ParseRobotsTxt(body []byte, userAgent string) *RobotsPolicy {
	return &RobotsPolicy{inner: internalrobots.Parse(body, userAgent)}
}

// RobotsCacheEntry is the serializable cached robots.txt fetch result stored
// in a RobotsStore (in-memory LRU or external distributed store such as Redis).
type RobotsCacheEntry struct {
	Body        []byte    `json:"body,omitempty"`
	StatusCode  int       `json:"status_code"`
	DisallowAll bool      `json:"disallow_all,omitempty"`
	FetchedAt   time.Time `json:"fetched_at"`
	ExpiresAt   time.Time `json:"expires_at"`
}

func (e *RobotsCacheEntry) clone() *RobotsCacheEntry {
	if e == nil {
		return nil
	}
	cp := *e
	if len(e.Body) > 0 {
		cp.Body = make([]byte, len(e.Body))
		copy(cp.Body, e.Body)
	}
	return &cp
}

// RobotsStore caches fetched robots.txt entries keyed by canonical origin
// (e.g. "https://example.com").
type RobotsStore interface {
	Get(ctx context.Context, origin string) (*RobotsCacheEntry, bool, error)
	Set(ctx context.Context, origin string, entry *RobotsCacheEntry, ttl time.Duration) error
}

type memoryRobotsItem struct {
	origin string
	entry  *RobotsCacheEntry
	elem   *list.Element
}

// MemoryRobotsStore is a bounded, thread-safe in-memory LRU implementation of
// RobotsStore (default capacity 4,096 origins).
type MemoryRobotsStore struct {
	mu         sync.Mutex
	maxEntries int
	items      map[string]*memoryRobotsItem
	lru        *list.List
}

// NewMemoryRobotsStore constructs a bounded LRU MemoryRobotsStore. Values <= 0
// default to 4,096 origins.
func NewMemoryRobotsStore(maxEntries int) *MemoryRobotsStore {
	if maxEntries <= 0 {
		maxEntries = defaultRobotsMaxEntries
	}
	return &MemoryRobotsStore{
		maxEntries: maxEntries,
		items:      make(map[string]*memoryRobotsItem),
		lru:        list.New(),
	}
}

// Get retrieves the cached RobotsCacheEntry for origin if present and unexpired.
func (s *MemoryRobotsStore) Get(ctx context.Context, origin string) (*RobotsCacheEntry, bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()

	it, ok := s.items[origin]
	if !ok {
		return nil, false, nil
	}
	if !it.entry.ExpiresAt.IsZero() && !now.Before(it.entry.ExpiresAt) {
		s.removeLocked(it)
		return nil, false, nil
	}
	s.lru.MoveToFront(it.elem)
	return it.entry.clone(), true, nil
}

// Set stores entry for origin with expiration ttl, evicting expired entries
// first and then the least-recently-used origin when at capacity.
func (s *MemoryRobotsStore) Set(ctx context.Context, origin string, entry *RobotsCacheEntry, ttl time.Duration) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if origin == "" || entry == nil {
		return nil
	}
	cp := entry.clone()
	now := time.Now()
	if cp.ExpiresAt.IsZero() && ttl > 0 {
		cp.ExpiresAt = now.Add(ttl)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, ok := s.items[origin]; ok {
		existing.entry = cp
		s.lru.MoveToFront(existing.elem)
		return nil
	}

	if len(s.items) >= s.maxEntries {
		for e := s.lru.Back(); e != nil && len(s.items) >= s.maxEntries; {
			prev := e.Prev()
			old := e.Value.(*memoryRobotsItem)
			if !old.entry.ExpiresAt.IsZero() && !now.Before(old.entry.ExpiresAt) {
				s.removeLocked(old)
			}
			e = prev
		}
		for len(s.items) >= s.maxEntries {
			back := s.lru.Back()
			if back == nil {
				break
			}
			s.removeLocked(back.Value.(*memoryRobotsItem))
		}
	}

	it := &memoryRobotsItem{
		origin: origin,
		entry:  cp,
	}
	it.elem = s.lru.PushFront(it)
	s.items[origin] = it
	return nil
}

// Len returns the number of origins currently stored in MemoryRobotsStore.
func (s *MemoryRobotsStore) Len() int {
	s.mu.Lock()
	n := len(s.items)
	s.mu.Unlock()
	return n
}

func (s *MemoryRobotsStore) removeLocked(it *memoryRobotsItem) {
	if it.elem != nil {
		s.lru.Remove(it.elem)
		it.elem = nil
	}
	delete(s.items, it.origin)
}

type robotsDelayEntry struct {
	origin      string
	nextAllowed time.Time
	elem        *list.Element
}

// robotsDelayTracker enforces bounded per-origin Crawl-delay pacing floors
// outside AcquireSlot (Invariant 1).
type robotsDelayTracker struct {
	mu    sync.Mutex
	max   int
	items map[string]*robotsDelayEntry
	lru   *list.List
}

func newRobotsDelayTracker(maxEntries int) *robotsDelayTracker {
	if maxEntries <= 0 {
		maxEntries = defaultRobotsMaxEntries
	}
	return &robotsDelayTracker{
		max:   maxEntries,
		items: make(map[string]*robotsDelayEntry),
		lru:   list.New(),
	}
}

func (t *robotsDelayTracker) reserve(origin string, delay, maxInlineWait time.Duration) (time.Duration, bool) {
	if origin == "" || delay <= 0 {
		return 0, true
	}
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()

	if ent, ok := t.items[origin]; ok {
		t.lru.MoveToFront(ent.elem)
		wait := ent.nextAllowed.Sub(now)
		if wait <= 0 {
			ent.nextAllowed = now.Add(delay)
			return 0, true
		}
		if wait <= maxInlineWait {
			ent.nextAllowed = ent.nextAllowed.Add(delay)
			return wait, true
		}
		return wait, false
	}

	if len(t.items) >= t.max {
		for e := t.lru.Back(); e != nil && len(t.items) >= t.max; {
			prev := e.Prev()
			old := e.Value.(*robotsDelayEntry)
			if !now.Before(old.nextAllowed) {
				t.lru.Remove(e)
				delete(t.items, old.origin)
			}
			e = prev
		}
		for len(t.items) >= t.max {
			back := t.lru.Back()
			if back == nil {
				break
			}
			old := back.Value.(*robotsDelayEntry)
			t.lru.Remove(back)
			delete(t.items, old.origin)
		}
	}

	ent := &robotsDelayEntry{
		origin:      origin,
		nextAllowed: now.Add(delay),
	}
	ent.elem = t.lru.PushFront(ent)
	t.items[origin] = ent
	return 0, true
}
