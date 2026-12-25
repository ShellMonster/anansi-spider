package rod

import (
	"bufio"
	"bytes"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	devToolsPrefix           = "DevTools listening on "
	devToolsMaxStartupBufLen = 64 << 10 // 64 KiB cap during startup
)

// devToolsScanner implements io.Writer for Chromium's stderr, extracting the
// DevTools WebSocket URL without blocking stderr writes. Once the DevTools URL
// is extracted, subsequent writes discard immediately via an atomic fast path.
type devToolsScanner struct {
	found atomic.Bool

	mu      sync.Mutex
	buf     bytes.Buffer
	wsCh    chan string
	tail    []string
	maxTail int
}

func newDevToolsScanner() *devToolsScanner {
	return &devToolsScanner{
		wsCh:    make(chan string, 1),
		maxTail: 32,
	}
}

func (s *devToolsScanner) Write(p []byte) (int, error) {
	if s.found.Load() {
		return len(p), nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.found.Load() {
		return len(p), nil
	}

	remaining := p
	for len(remaining) > 0 && !s.found.Load() {
		chunk := remaining
		if len(chunk) > devToolsMaxStartupBufLen {
			chunk = chunk[:devToolsMaxStartupBufLen]
		}
		remaining = remaining[len(chunk):]

		s.buf.Write(chunk)
		for {
			data := s.buf.Bytes()
			idx := bytes.IndexByte(data, '\n')
			if idx < 0 {
				break
			}
			line := strings.TrimSpace(string(data[:idx]))
			s.buf.Next(idx + 1)
			s.consumeLineLocked(line)
			if s.found.Load() {
				s.buf.Reset()
				return len(p), nil
			}
		}
		if s.buf.Len() > devToolsMaxStartupBufLen {
			// Retain trailing half so a split devToolsPrefix across chunk
			// boundaries still matches while capping startup memory at 64 KiB.
			keep := devToolsMaxStartupBufLen / 2
			data := s.buf.Bytes()
			trimmed := append([]byte(nil), data[len(data)-keep:]...)
			s.buf.Reset()
			s.buf.Write(trimmed)
		}
	}
	return len(p), nil
}

func (s *devToolsScanner) consumeLineLocked(line string) {
	if line == "" {
		return
	}
	if len(s.tail) >= s.maxTail {
		copy(s.tail, s.tail[1:])
		s.tail[len(s.tail)-1] = line
	} else {
		s.tail = append(s.tail, line)
	}
	if !s.found.Load() {
		if pos := strings.Index(line, devToolsPrefix); pos >= 0 {
			wsURL := strings.TrimSpace(line[pos+len(devToolsPrefix):])
			if wsURL != "" {
				s.found.Store(true)
				s.wsCh <- wsURL
			}
		}
	}
}

func (s *devToolsScanner) tailString() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buf.Len() > 0 {
		sc := bufio.NewScanner(bytes.NewReader(s.buf.Bytes()))
		for sc.Scan() {
			s.consumeLineLocked(strings.TrimSpace(sc.Text()))
		}
		s.buf.Reset()
	}
	return strings.Join(s.tail, " | ")
}
