package anansi

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"
)

// ErrFreshnessStoreClosed is returned when Get or Set is invoked on a closed
// FreshnessStore.
var ErrFreshnessStoreClosed = errors.New("anansi: freshness store closed")

// FreshnessEntry records HTTP validator metadata (ETag, Last-Modified) and/or
// canonical item content hashes for incremental delta crawling. JSON tags are
// compatible with JSONMarshalOptions and JSONUnmarshalOptions.
type FreshnessEntry struct {
	ETag         string    `json:"etag,omitempty"`
	LastModified string    `json:"last_modified,omitempty"`
	ContentHash  string    `json:"content_hash,omitempty"`
	UpdatedAt    time.Time `json:"updated_at,omitzero"`
}

func (e *FreshnessEntry) clone() *FreshnessEntry {
	if e == nil {
		return nil
	}
	cp := *e
	return &cp
}

// FreshnessStore persists FreshnessEntry metadata keyed by request cache key
// (for ConditionalFetchMiddleware) or item identity key (for DeltaPipeline).
type FreshnessStore interface {
	Get(ctx context.Context, key string) (*FreshnessEntry, bool, error)
	Set(ctx context.Context, key string, entry *FreshnessEntry, ttl time.Duration) error
	Close() error
}

const (
	defaultFreshnessMaxEntries   = 100_000
	freshnessExpiredPruneScanCap = 64
)

// MemoryFreshnessOption configures a MemoryFreshnessStore.
type MemoryFreshnessOption func(*MemoryFreshnessStore)

// WithFreshnessMaxEntries sets the maximum number of entries retained in a
// MemoryFreshnessStore before LRU eviction occurs. Defaults to 100,000.
func WithFreshnessMaxEntries(n int) MemoryFreshnessOption {
	return func(s *MemoryFreshnessStore) {
		if n > 0 {
			s.maxEntries = n
		}
	}
}

// WithFreshnessClock overrides the clock used for TTL expiration checks in a
// MemoryFreshnessStore (useful for deterministic unit tests).
func WithFreshnessClock(fn func() time.Time) MemoryFreshnessOption {
	return func(s *MemoryFreshnessStore) {
		if fn != nil {
			s.nowFn = fn
		}
	}
}

type memoryFreshnessItem struct {
	key       string
	entry     *FreshnessEntry
	expiresAt time.Time
	elem      *list.Element
}

// MemoryFreshnessStore is a bounded, concurrency-safe in-memory LRU
// implementation of FreshnessStore (default capacity 100,000 entries).
type MemoryFreshnessStore struct {
	mu         sync.Mutex
	maxEntries int
	nowFn      func() time.Time
	closed     bool
	items      map[string]*memoryFreshnessItem
	lru        *list.List
}

var _ FreshnessStore = (*MemoryFreshnessStore)(nil)

// NewMemoryFreshnessStore constructs a bounded LRU MemoryFreshnessStore.
func NewMemoryFreshnessStore(opts ...MemoryFreshnessOption) *MemoryFreshnessStore {
	s := &MemoryFreshnessStore{
		maxEntries: defaultFreshnessMaxEntries,
		items:      make(map[string]*memoryFreshnessItem),
		lru:        list.New(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

func (s *MemoryFreshnessStore) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now()
}

func (s *MemoryFreshnessStore) ensureInitLocked() {
	if s.maxEntries <= 0 {
		s.maxEntries = defaultFreshnessMaxEntries
	}
	if s.items == nil {
		s.items = make(map[string]*memoryFreshnessItem)
	}
	if s.lru == nil {
		s.lru = list.New()
	}
}

// Get retrieves a defensive copy of the FreshnessEntry stored under key if
// present and unexpired. Returns ErrFreshnessStoreClosed after Close.
func (s *MemoryFreshnessStore) Get(ctx context.Context, key string) (*FreshnessEntry, bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, false, ErrFreshnessStoreClosed
	}
	if key == "" || len(s.items) == 0 {
		return nil, false, nil
	}
	it, ok := s.items[key]
	if !ok {
		return nil, false, nil
	}
	now := s.now()
	if !it.expiresAt.IsZero() && !now.Before(it.expiresAt) {
		s.removeLocked(it)
		return nil, false, nil
	}
	s.lru.MoveToFront(it.elem)
	return it.entry.clone(), true, nil
}

// Set stores a defensive copy of entry under key with optional expiration ttl.
// Non-positive ttl stores the entry without time-based expiration. Returns
// ErrFreshnessStoreClosed after Close.
func (s *MemoryFreshnessStore) Set(ctx context.Context, key string, entry *FreshnessEntry, ttl time.Duration) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrFreshnessStoreClosed
	}
	if key == "" || entry == nil {
		return nil
	}
	s.ensureInitLocked()

	cp := entry.clone()
	now := s.now()
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = now.Add(ttl)
	}

	if existing, ok := s.items[key]; ok {
		existing.entry = cp
		existing.expiresAt = expiresAt
		s.lru.MoveToFront(existing.elem)
		return nil
	}

	if len(s.items) >= s.maxEntries {
		// Opportunistically reclaim expired tail entries (bounded scan for O(1)
		// amortized insertion even at 100k+ entries), then evict LRU.
		scanned := 0
		for e := s.lru.Back(); e != nil && len(s.items) >= s.maxEntries && scanned < freshnessExpiredPruneScanCap; scanned++ {
			prev := e.Prev()
			old := e.Value.(*memoryFreshnessItem)
			if !old.expiresAt.IsZero() && !now.Before(old.expiresAt) {
				s.removeLocked(old)
			}
			e = prev
		}
		for len(s.items) >= s.maxEntries {
			back := s.lru.Back()
			if back == nil {
				break
			}
			s.removeLocked(back.Value.(*memoryFreshnessItem))
		}
	}

	it := &memoryFreshnessItem{
		key:       key,
		entry:     cp,
		expiresAt: expiresAt,
	}
	it.elem = s.lru.PushFront(it)
	s.items[key] = it
	return nil
}

// Len returns the number of entries currently held in MemoryFreshnessStore.
func (s *MemoryFreshnessStore) Len() int {
	s.mu.Lock()
	n := len(s.items)
	s.mu.Unlock()
	return n
}

// Close releases all stored entries and transitions the store to a closed
// state where subsequent Get/Set calls fail with ErrFreshnessStoreClosed.
func (s *MemoryFreshnessStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true
	s.items = nil
	s.lru = nil
	return nil
}

func (s *MemoryFreshnessStore) removeLocked(it *memoryFreshnessItem) {
	if it.elem != nil && s.lru != nil {
		s.lru.Remove(it.elem)
		it.elem = nil
	}
	delete(s.items, it.key)
}
