package anansi

import (
	"context"
	"sync"
	"time"
)

// DeadLetterRecord captures a terminally failed or retry-exhausted Request
// persisted for inspection or replay.
type DeadLetterRecord struct {
	ID         string    `json:"id"`
	Spider     string    `json:"spider"`
	BucketKey  string    `json:"bucket_key,omitempty"`
	Request    *Request  `json:"request"`
	Reason     string    `json:"reason"`
	Failures   int       `json:"failures"`
	Deliveries int       `json:"deliveries"`
	FailedAt   time.Time `json:"failed_at"`
}

// DeadLetterSink stores and reads terminally failed DeadLetterRecords.
type DeadLetterSink interface {
	WriteBatch(ctx context.Context, records []DeadLetterRecord) error
	ReadBatch(ctx context.Context, limit int) ([]DeadLetterRecord, error)
	Close() error
}

// MemoryDeadLetterSink is a thread-safe in-memory DeadLetterSink suitable for
// local development and deterministic unit tests. When maxSize > 0, it acts as
// a bounded ring retaining the most recent maxSize records.
type MemoryDeadLetterSink struct {
	mu      sync.RWMutex
	maxSize int
	closed  bool
	records []DeadLetterRecord
}

// NewMemoryDeadLetterSink constructs an in-memory DeadLetterSink. A maxSize <= 0
// keeps all written records without eviction.
func NewMemoryDeadLetterSink(maxSize int) *MemoryDeadLetterSink {
	return &MemoryDeadLetterSink{
		maxSize: maxSize,
	}
}

// WriteBatch appends cloned DeadLetterRecords to the sink.
func (s *MemoryDeadLetterSink) WriteBatch(ctx context.Context, records []DeadLetterRecord) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if len(records) == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrDeadLetterSinkClosed
	}

	for _, rec := range records {
		cp := rec
		if rec.Request != nil {
			cp.Request = rec.Request.CloneForAttempt()
		}
		s.records = append(s.records, cp)
	}
	if s.maxSize > 0 && len(s.records) > s.maxSize {
		excess := len(s.records) - s.maxSize
		// Copy into a fresh backing slice to avoid retaining evicted record pointers.
		trimmed := make([]DeadLetterRecord, s.maxSize)
		copy(trimmed, s.records[excess:])
		s.records = trimmed
	}
	return nil
}

// ReadBatch returns up to limit cloned DeadLetterRecords in oldest-first order.
// If limit <= 0, all stored records are returned.
func (s *MemoryDeadLetterSink) ReadBatch(ctx context.Context, limit int) ([]DeadLetterRecord, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return nil, ErrDeadLetterSinkClosed
	}

	n := len(s.records)
	if limit > 0 && limit < n {
		n = limit
	}
	out := make([]DeadLetterRecord, n)
	for i := range n {
		cp := s.records[i]
		if cp.Request != nil {
			cp.Request = cp.Request.CloneForAttempt()
		}
		out[i] = cp
	}
	return out, nil
}

// Len returns the number of stored dead-letter records.
func (s *MemoryDeadLetterSink) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.records)
}

// Reset removes all stored dead-letter records.
func (s *MemoryDeadLetterSink) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = nil
}

// Close marks the sink closed. Calling Close multiple times is safe.
func (s *MemoryDeadLetterSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}
