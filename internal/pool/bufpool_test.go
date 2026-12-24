package pool_test

import (
	"bytes"
	"sync"
	"testing"

	"github.com/ShellMonster/anansi-spider/internal/pool"
)

func TestBufferPoolTiersAndReset(t *testing.T) {
	p := pool.NewBufferPool(pool.DefaultMaxReturnCap)

	cases := []struct {
		name   string
		hint   int
		minCap int
	}{
		{name: "negative_hint", hint: -1, minCap: pool.TierSmall},
		{name: "zero_hint", hint: 0, minCap: pool.TierSmall},
		{name: "small_hint", hint: pool.TierSmall, minCap: pool.TierSmall},
		{name: "medium_hint", hint: pool.TierSmall + 1, minCap: pool.TierMedium},
		{name: "medium_exact", hint: pool.TierMedium, minCap: pool.TierMedium},
		{name: "large_hint", hint: pool.TierMedium + 1, minCap: pool.TierLarge},
		{name: "huge_hint", hint: 4 << 20, minCap: pool.TierLarge},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := p.Get(tc.hint)
			if buf.Len() != 0 {
				t.Fatalf("expected empty buffer, got len=%d", buf.Len())
			}
			if buf.Cap() < tc.minCap {
				t.Fatalf("expected cap >= %d, got %d", tc.minCap, buf.Cap())
			}
			buf.WriteString("dirty-data")
			p.Put(buf)

			reused := p.Get(tc.hint)
			if reused.Len() != 0 {
				t.Fatalf("expected reset buffer on reuse, got len=%d", reused.Len())
			}
			p.Put(reused)
		})
	}
}

func TestBufferPoolMaxReturnCapDropsOversized(t *testing.T) {
	p := pool.NewBufferPool(pool.DefaultMaxReturnCap)

	oversized := bytes.NewBuffer(make([]byte, 0, pool.DefaultMaxReturnCap+1024))
	oversized.WriteString("huge")
	p.Put(oversized)

	// An immediate Get for the large tier must not return the oversized buffer.
	got := p.Get(pool.TierLarge)
	if got.Cap() > pool.DefaultMaxReturnCap {
		t.Fatalf("oversized buffer was retained in pool: cap=%d > max=%d", got.Cap(), pool.DefaultMaxReturnCap)
	}
	p.Put(got)

	// Nil and zero-cap buffers must be safely ignored.
	p.Put(nil)
	p.Put(&bytes.Buffer{})
}

func TestBufferPoolConcurrentAccess(t *testing.T) {
	p := pool.NewBufferPool(0) // default 1 MiB
	if p.MaxReturnCap() != pool.DefaultMaxReturnCap {
		t.Fatalf("MaxReturnCap() = %d, want %d", p.MaxReturnCap(), pool.DefaultMaxReturnCap)
	}

	const workers = 16
	const iters = 200
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			hints := []int{1024, 32 << 10, 128 << 10, 512 << 10}
			for i := range iters {
				hint := hints[(id+i)%len(hints)]
				buf := p.Get(hint)
				if buf.Len() != 0 {
					t.Errorf("non-empty buffer from pool: len=%d", buf.Len())
				}
				buf.WriteString("payload")
				if (id+i)%25 == 0 {
					// Simulate occasional oversized response exceeding cap.
					buf.Grow(pool.DefaultMaxReturnCap + 4096)
				}
				p.Put(buf)
			}
		}(w)
	}
	wg.Wait()
}

func BenchmarkBufPool(b *testing.B) {
	b.Run("Small_16KB", func(b *testing.B) {
		payload := make([]byte, 8<<10)
		b.ReportAllocs()
		for b.Loop() {
			buf := pool.Get(len(payload))
			_, _ = buf.Write(payload)
			pool.Put(buf)
		}
	})

	b.Run("Medium_64KB", func(b *testing.B) {
		payload := make([]byte, 48<<10)
		b.ReportAllocs()
		for b.Loop() {
			buf := pool.Get(len(payload))
			_, _ = buf.Write(payload)
			pool.Put(buf)
		}
	})

	b.Run("Large_256KB", func(b *testing.B) {
		payload := make([]byte, 200<<10)
		b.ReportAllocs()
		for b.Loop() {
			buf := pool.Get(len(payload))
			_, _ = buf.Write(payload)
			pool.Put(buf)
		}
	})

	b.Run("Parallel", func(b *testing.B) {
		payload := make([]byte, 12<<10)
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				buf := pool.Get(len(payload))
				_, _ = buf.Write(payload)
				pool.Put(buf)
			}
		})
	})
}
