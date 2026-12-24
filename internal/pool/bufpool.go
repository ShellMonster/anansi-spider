package pool

import (
	"bytes"
	"io"
	"sync"
)

const (
	// TierSmall is the initial buffer capacity for small responses (16 KiB).
	TierSmall = 16 << 10
	// TierMedium is the initial buffer capacity for medium responses (64 KiB).
	TierMedium = 64 << 10
	// TierLarge is the initial buffer capacity for large responses (256 KiB).
	TierLarge = 256 << 10
	// DefaultMaxReturnCap is the maximum buffer capacity returned to the pool (1 MiB).
	// Buffers that grew beyond this threshold are dropped so the GC can reclaim them (ADR-12).
	DefaultMaxReturnCap = 1 << 20
)

// BufferPool manages a 3-tier sync.Pool of *bytes.Buffer instances with a
// strict max-return capacity cap to prevent memory retention spikes.
type BufferPool struct {
	maxReturnCap int
	small        sync.Pool
	medium       sync.Pool
	large        sync.Pool
}

// Default is the process-wide tiered BufferPool using DefaultMaxReturnCap.
var Default = NewBufferPool(DefaultMaxReturnCap)

// NewBufferPool constructs a tiered BufferPool that drops buffers whose
// capacity exceeds maxReturnCap. If maxReturnCap <= 0, DefaultMaxReturnCap is used.
func NewBufferPool(maxReturnCap int) *BufferPool {
	if maxReturnCap <= 0 {
		maxReturnCap = DefaultMaxReturnCap
	}
	p := &BufferPool{
		maxReturnCap: maxReturnCap,
	}
	p.small.New = func() any {
		return bytes.NewBuffer(make([]byte, 0, TierSmall))
	}
	p.medium.New = func() any {
		return bytes.NewBuffer(make([]byte, 0, TierMedium))
	}
	p.large.New = func() any {
		return bytes.NewBuffer(make([]byte, 0, TierLarge))
	}
	return p
}

// MaxReturnCap returns the maximum buffer capacity accepted by Put.
func (p *BufferPool) MaxReturnCap() int {
	if p == nil {
		return DefaultMaxReturnCap
	}
	return p.maxReturnCap
}

// Get retrieves a reset *bytes.Buffer sized for sizeHint from the appropriate tier.
func (p *BufferPool) Get(sizeHint int) *bytes.Buffer {
	if p == nil {
		return Default.Get(sizeHint)
	}
	var buf *bytes.Buffer
	switch {
	case sizeHint <= TierSmall:
		buf = p.small.Get().(*bytes.Buffer)
	case sizeHint <= TierMedium:
		buf = p.medium.Get().(*bytes.Buffer)
	default:
		buf = p.large.Get().(*bytes.Buffer)
	}
	buf.Reset()
	return buf
}

// Put resets buf and returns it to the matching tier unless buf is nil, empty
// capacity, or exceeds MaxReturnCap (in which case it is dropped for GC).
func (p *BufferPool) Put(buf *bytes.Buffer) {
	if p == nil {
		Default.Put(buf)
		return
	}
	if buf == nil {
		return
	}
	c := buf.Cap()
	if c == 0 || c > p.maxReturnCap {
		return
	}
	buf.Reset()
	switch {
	case c <= TierSmall:
		p.small.Put(buf)
	case c <= TierMedium:
		p.medium.Put(buf)
	default:
		p.large.Put(buf)
	}
}

// Get retrieves a reset *bytes.Buffer from Default sized for sizeHint.
func Get(sizeHint int) *bytes.Buffer {
	return Default.Get(sizeHint)
}

// Put returns buf to Default if within DefaultMaxReturnCap.
func Put(buf *bytes.Buffer) {
	Default.Put(buf)
}

var drainScratchPool = sync.Pool{
	New: func() any { return new([2048]byte) },
}

// DrainAndClose drains up to maxBytes from r using a pooled 2 KiB scratch
// buffer (breaking on error or zero-byte read to avoid infinite loops on
// misbehaving readers) and closes r so HTTP keep-alive connections can be
// reused cleanly. If r is nil it returns nil.
func DrainAndClose(r io.ReadCloser, maxBytes int64) error {
	if r == nil {
		return nil
	}
	if maxBytes > 0 {
		scratch := drainScratchPool.Get().(*[2048]byte)
		var drained int64
		for drained < maxBytes {
			want := len(scratch)
			if rem := maxBytes - drained; int64(want) > rem {
				want = int(rem)
			}
			n, err := r.Read(scratch[:want])
			drained += int64(n)
			if err != nil || n == 0 {
				break
			}
		}
		drainScratchPool.Put(scratch)
	}
	return r.Close()
}
