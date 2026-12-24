package anansi

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/internal/pool"
)

// filterSupportedAcceptEncoding narrows a profile-stamped Accept-Encoding
// header down to codings HTTPDownloader can transparently decode.
func filterSupportedAcceptEncoding(vals []string) (string, bool) {
	var hasGzip, hasIdentity bool
	for _, raw := range vals {
		for part := range strings.SplitSeq(raw, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			coding := part
			allowed := true
			if semi := strings.IndexByte(part, ';'); semi >= 0 {
				coding = strings.TrimSpace(part[:semi])
				params := part[semi+1:]
				for param := range strings.SplitSeq(params, ";") {
					k, v, ok := strings.Cut(param, "=")
					if !ok {
						continue
					}
					if strings.EqualFold(strings.TrimSpace(k), "q") {
						if q, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil && (q <= 0 || math.IsNaN(q)) {
							allowed = false
						}
					}
				}
			}
			if !allowed {
				continue
			}
			switch strings.ToLower(coding) {
			case "gzip", "x-gzip":
				hasGzip = true
			case "identity":
				hasIdentity = true
			}
		}
	}
	if hasGzip {
		return "gzip", true
	}
	if hasIdentity {
		return "identity", true
	}
	return "", false
}

func isGzipResponse(req *http.Request, resp *http.Response) bool {
	if resp == nil || resp.Uncompressed {
		return false
	}
	if hasNoResponseBody(req, resp) {
		return false
	}
	ce := strings.TrimSpace(resp.Header.Get("Content-Encoding"))
	return strings.EqualFold(ce, "gzip") || strings.EqualFold(ce, "x-gzip")
}

// HasNoResponseBody reports whether an HTTP response with statusCode carries
// no message body per RFC 9110 (1xx informational, 204 No Content, 304 Not
// Modified).
func HasNoResponseBody(statusCode int) bool {
	return (statusCode >= 100 && statusCode < 200) ||
		statusCode == http.StatusNoContent ||
		statusCode == http.StatusNotModified
}

func hasNoResponseBody(req *http.Request, resp *http.Response) bool {
	if resp == nil {
		return true
	}
	method := ""
	if resp.Request != nil && resp.Request.Method != "" {
		method = resp.Request.Method
	} else if req != nil {
		method = req.Method
	}
	if method == http.MethodHead {
		return true
	}
	if HasNoResponseBody(resp.StatusCode) {
		return true
	}
	if resp.ContentLength == 0 {
		return true
	}
	return false
}

func drainAndClose(rc io.ReadCloser) error {
	return pool.DrainAndClose(rc, keepAliveDrainLimit)
}

// readExactBodyFast reads an uncompressed response with known Content-Length
// directly into the exact destination slice, avoiding BufferPool churn and the
// extra buffer copy while strictly preserving io.LimitReader bounds (H5).
func readExactBodyFast(rc io.Reader, cl, maxBytes int64, truncate bool, finalURL string) ([]byte, bool, error) {
	body := make([]byte, cl)
	limited := io.LimitReader(rc, maxBytes+1)
	n, err := io.ReadFull(limited, body)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return body[:n], true, nil
		}
		return nil, false, fmt.Errorf("anansi: read response body: %w", err)
	}
	// Confirm EOF so net/http marks the keep-alive connection reusable and detect
	// any unexpected bytes past Content-Length.
	var probe [1]byte
	pn, perr := limited.Read(probe[:])
	if pn == 0 {
		if perr == nil || errors.Is(perr, io.EOF) {
			return body, errors.Is(perr, io.EOF), nil
		}
		return nil, false, fmt.Errorf("anansi: read response body: %w", perr)
	}
	// Unexpected trailing bytes past Content-Length: read remainder bounded by maxBytes+1.
	rest, rerr := io.ReadAll(io.LimitReader(limited, maxBytes-cl))
	if rerr != nil {
		return nil, false, fmt.Errorf("anansi: read response body: %w", rerr)
	}
	combined := make([]byte, 0, int(cl)+1+len(rest))
	combined = append(combined, body...)
	combined = append(combined, probe[0])
	combined = append(combined, rest...)
	if int64(len(combined)) > maxBytes {
		if !truncate {
			return nil, false, &BodyTooLargeError{
				Limit: maxBytes,
				URL:   finalURL,
			}
		}
		return combined[:maxBytes], false, nil
	}
	return combined, true, nil
}

type streamBodyCloser struct {
	reader        io.Reader
	gz            *gzip.Reader
	rawBody       io.ReadCloser
	cancel        context.CancelFunc
	maxBodyBytes  int64
	truncateOnMax bool
	finalURL      string

	closed       atomic.Bool
	eofReached   atomic.Bool
	cancelOnce   sync.Once
	rawCloseOnce sync.Once
	rawCloseErr  error

	mu        sync.Mutex
	bytesRead int64
	exceeded  bool
	closeOnce sync.Once
	closeErr  error
}

func (s *streamBodyCloser) cancelReq() {
	s.cancelOnce.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
	})
}

func (s *streamBodyCloser) closeRawBody(drain bool) error {
	s.rawCloseOnce.Do(func() {
		if s.rawBody == nil {
			return
		}
		if drain {
			s.rawCloseErr = drainAndClose(s.rawBody)
		} else {
			s.rawCloseErr = s.rawBody.Close()
		}
	})
	return s.rawCloseErr
}

func (s *streamBodyCloser) Read(p []byte) (int, error) {
	if s.closed.Load() {
		return 0, http.ErrBodyReadAfterClose
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return 0, http.ErrBodyReadAfterClose
	}
	if s.maxBodyBytes <= 0 {
		n, err := s.reader.Read(p)
		if errors.Is(err, io.EOF) {
			s.eofReached.Store(true)
		}
		return n, err
	}

	if s.exceeded {
		if s.truncateOnMax {
			return 0, io.EOF
		}
		return 0, &BodyTooLargeError{
			Limit: s.maxBodyBytes,
			URL:   s.finalURL,
		}
	}

	remaining := s.maxBodyBytes - s.bytesRead
	if remaining <= 0 {
		if s.truncateOnMax {
			s.exceeded = true
			return 0, io.EOF
		}
		var probe [1]byte
		n, err := s.reader.Read(probe[:])
		if n > 0 {
			s.exceeded = true
			return 0, &BodyTooLargeError{
				Limit: s.maxBodyBytes,
				URL:   s.finalURL,
			}
		}
		if errors.Is(err, io.EOF) {
			s.eofReached.Store(true)
			return 0, io.EOF
		}
		return 0, err
	}

	dst := p
	if s.truncateOnMax {
		if int64(len(dst)) > remaining {
			dst = dst[:remaining]
		}
	} else if remaining < math.MaxInt64 && int64(len(dst)) > remaining+1 {
		dst = dst[:remaining+1]
	}

	n, err := s.reader.Read(dst)
	if !s.truncateOnMax && int64(n) > remaining {
		s.exceeded = true
		return 0, &BodyTooLargeError{
			Limit: s.maxBodyBytes,
			URL:   s.finalURL,
		}
	}
	s.bytesRead += int64(n)
	if errors.Is(err, io.EOF) {
		s.eofReached.Store(true)
	}
	return n, err
}

func (s *streamBodyCloser) Close() error {
	s.closed.Store(true)

	// If EOF has not been reached, a concurrent Read may be blocked inside
	// rawBody.Read while holding s.mu (and net/http.(*body).mu). Cancel the
	// request context first so net/http aborts the blocked socket read, then
	// close rawBody directly without draining 64 KiB.
	if !s.eofReached.Load() {
		s.cancelReq()
		_ = s.closeRawBody(false)
	}

	s.closeOnce.Do(func() {
		s.mu.Lock()
		var gzErr error
		if s.gz != nil {
			gzErr = s.gz.Close()
		}
		s.mu.Unlock()

		// When EOF was reached, drain up to 64 KiB before closing rawBody so
		// HTTP keep-alive connections can be reused cleanly, then cancel ctx.
		rawErr := s.closeRawBody(true)
		s.cancelReq()
		s.closeErr = errors.Join(gzErr, rawErr)
	})
	return s.closeErr
}

// ParseRetryAfter parses an HTTP Retry-After header supporting both
// delta-seconds (e.g. "120") and HTTP-date formats (RFC 1123, RFC 850, ANSIC).
// If now is zero, time.Now() is used.
func ParseRetryAfter(h http.Header, now time.Time) (time.Duration, bool) {
	if h == nil {
		return 0, false
	}
	raw := strings.TrimSpace(h.Get("Retry-After"))
	if raw == "" {
		return 0, false
	}

	const maxRetryAfterSeconds = math.MaxInt64 / int64(time.Second)

	if secs, err := strconv.ParseInt(raw, 10, 64); err == nil {
		if secs < 0 {
			return 0, false
		}
		if secs > maxRetryAfterSeconds {
			return time.Duration(math.MaxInt64), true
		}
		return time.Duration(secs) * time.Second, true
	} else if errors.Is(err, strconv.ErrRange) && secs > 0 {
		return time.Duration(math.MaxInt64), true
	}

	t, err := http.ParseTime(raw)
	if err != nil {
		return 0, false
	}
	if now.IsZero() {
		now = time.Now()
	}
	delta := t.Sub(now)
	if delta < 0 {
		delta = 0
	}
	return delta, true
}

// NormalizeContentTypePrefixes trims and lowercases media-type prefixes,
// dropping empty entries. Returns nil when no non-empty prefixes remain.
func NormalizeContentTypePrefixes(prefixes []string) []string {
	if len(prefixes) == 0 {
		return nil
	}
	out := make([]string, 0, len(prefixes))
	for _, raw := range prefixes {
		p := strings.ToLower(strings.TrimSpace(raw))
		if p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
