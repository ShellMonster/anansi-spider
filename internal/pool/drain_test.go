package pool

import (
	"bytes"
	"io"
	"sync"
	"testing"
)

type zeroReadCloser struct {
	reads  int
	closed bool
}

func (z *zeroReadCloser) Read(_ []byte) (int, error) {
	z.reads++
	return 0, nil
}

func (z *zeroReadCloser) Close() error {
	z.closed = true
	return nil
}

type trackingReadCloser struct {
	r      io.Reader
	readN  int64
	closed bool
}

func (t *trackingReadCloser) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	t.readN += int64(n)
	return n, err
}

func (t *trackingReadCloser) Close() error {
	t.closed = true
	return nil
}

func TestDrainAndClose(t *testing.T) {
	if err := DrainAndClose(nil, 1024); err != nil {
		t.Fatalf("DrainAndClose(nil) = %v", err)
	}

	// Zero-byte non-error Read must break immediately (no infinite loop).
	zr := &zeroReadCloser{}
	if err := DrainAndClose(zr, 4096); err != nil {
		t.Fatalf("DrainAndClose(zeroReadCloser) = %v", err)
	}
	if zr.reads != 1 || !zr.closed {
		t.Fatalf("zeroReadCloser reads=%d closed=%v, want 1/true", zr.reads, zr.closed)
	}

	// Bounded drain stops at maxBytes and still closes.
	tr := &trackingReadCloser{r: bytes.NewReader(bytes.Repeat([]byte("x"), 10000))}
	if err := DrainAndClose(tr, 3000); err != nil {
		t.Fatalf("DrainAndClose(bounded) = %v", err)
	}
	if tr.readN != 3000 || !tr.closed {
		t.Fatalf("trackingReadCloser readN=%d closed=%v, want 3000/true", tr.readN, tr.closed)
	}

	// Concurrent safety under -race.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				rc := &trackingReadCloser{r: bytes.NewReader(bytes.Repeat([]byte("a"), 5000))}
				if err := DrainAndClose(rc, 2500); err != nil {
					t.Errorf("DrainAndClose concurrent error: %v", err)
				}
			}
		}()
	}
	wg.Wait()
}
