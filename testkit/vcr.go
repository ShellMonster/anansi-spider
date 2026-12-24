package testkit

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

const (
	defaultVCRMaxBodyBytes int64 = 16 << 20 // 16 MiB
	minVCRScannerBytes           = 4 << 20  // 4 MiB
	maxVCRLineOverhead           = 1 << 20  // 1 MiB header/envelope headroom
)

var (
	// ErrVCRMiss is returned in VCRReplayOnly mode when no recorded entry matches.
	ErrVCRMiss = errors.New("testkit: vcr cassette miss")
	// ErrVCRClosed is returned when a Cassette is used after Close.
	ErrVCRClosed = errors.New("testkit: vcr cassette closed")
)

// VCRMode controls how a Cassette handles hits and misses.
type VCRMode uint8

const (
	// VCRReplayOnly serves strictly from recorded entries and fails closed with ErrVCRMiss.
	VCRReplayOnly VCRMode = iota
	// VCRRecord invokes upstream for every request and overwrites the cassette on Close.
	VCRRecord
	// VCRRecordMissing replays hits and records misses from upstream, persisting on Close.
	VCRRecordMissing
)

// VCREntry is an SSOT-scrubbed request/response fixture stored as a WireEnvelope JSONL line.
type VCREntry struct {
	Key             string        `json:"key"`
	Method          string        `json:"method"`
	RequestURL      string        `json:"request_url"`
	RequestHeaders  http.Header   `json:"request_headers,omitempty"`
	StatusCode      int           `json:"status_code"`
	ResponseURL     string        `json:"response_url,omitempty"`
	ResponseHeaders http.Header   `json:"response_headers,omitempty"`
	Body            []byte        `json:"body,omitempty"`
	Elapsed         time.Duration `json:"elapsed,omitzero"`
	RecordedAt      time.Time     `json:"recorded_at,omitzero"`
}

// VCROption customizes a Cassette opened with OpenCassette.
type VCROption func(*Cassette)

// WithVCRKeyFunc overrides the default canonical req.Fingerprint() ("fp1:") lookup key.
func WithVCRKeyFunc(fn func(*anansi.Request) (string, error)) VCROption {
	return func(c *Cassette) { c.keyFunc = fn }
}

// WithVCRMaxBodyBytes sets the max recorded/replayed body size (default 16 MiB).
func WithVCRMaxBodyBytes(n int64) VCROption {
	return func(c *Cassette) {
		if n > 0 {
			c.maxBodyBytes = min(n, math.MaxInt64-1)
		}
	}
}

// WithVCRExtraScrubHeaders adds extra header names stripped before persistence.
func WithVCRExtraScrubHeaders(keys ...string) VCROption {
	return func(c *Cassette) {
		for _, k := range keys {
			if trimmed := strings.TrimSpace(k); trimmed != "" {
				c.extraScrubHeaders = append(c.extraScrubHeaders, trimmed)
			}
		}
	}
}

// Cassette manages deterministic, concurrency-safe VCR recording and replay
// backed by JSONL lines of SSOT-scrubbed anansi.WireEnvelope[VCREntry].
type Cassette struct {
	path              string
	mode              VCRMode
	keyFunc           func(*anansi.Request) (string, error)
	maxBodyBytes      int64
	extraScrubHeaders []string

	mu      sync.RWMutex
	entries map[string]VCREntry
	dirty   bool
	closed  bool
}

// OpenCassette opens (or prepares for recording) a VCR cassette at path.
func OpenCassette(path string, mode VCRMode, opts ...VCROption) (*Cassette, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" || mode > VCRRecordMissing {
		return nil, fmt.Errorf("testkit: invalid vcr cassette path %q or mode %d", path, mode)
	}
	c := &Cassette{path: filepath.Clean(trimmed), mode: mode, maxBodyBytes: defaultVCRMaxBodyBytes, entries: make(map[string]VCREntry)}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if mode != VCRRecord {
		if err := c.loadFromDisk(mode == VCRReplayOnly); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// Middleware returns an anansi.Middleware enforcing the Cassette's VCRMode.
func (c *Cassette) Middleware() anansi.Middleware {
	return func(next anansi.DownloadFunc) anansi.DownloadFunc {
		return func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			return c.execute(ctx, attempt, next)
		}
	}
}

func (c *Cassette) execute(ctx context.Context, attempt *anansi.Attempt, next anansi.DownloadFunc) (*anansi.Response, error) {
	if c == nil {
		return nil, ErrVCRClosed
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if attempt == nil || attempt.Request == nil {
		return nil, errors.New("testkit: vcr attempt or request is nil")
	}
	key, err := c.resolveKey(attempt.Request)
	if err != nil {
		return nil, fmt.Errorf("testkit: vcr resolve key: %w", err)
	}
	c.mu.RLock()
	closed := c.closed
	entry, hit := c.entries[key]
	c.mu.RUnlock()
	if closed {
		return nil, ErrVCRClosed
	}
	if c.mode != VCRRecord {
		if hit {
			return buildReplayedResponse(attempt.Request, entry), nil
		}
		if c.mode == VCRReplayOnly {
			return nil, fmt.Errorf("%w: key=%s url=%s", ErrVCRMiss, key, anansi.RedactURL(attempt.Request.URL))
		}
	}
	if next == nil {
		return nil, errors.New("testkit: vcr upstream download func is nil")
	}
	resp, err := next(ctx, attempt)
	if err != nil || resp == nil {
		if err == nil {
			err = errors.New("testkit: vcr upstream returned nil response")
		}
		return resp, err
	}
	recEntry, err := c.buildScrubbedEntry(key, attempt.Request, resp)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrVCRClosed
	}
	c.entries[key], c.dirty = recEntry, true
	return resp, nil
}

// Downloader adapts Cassette into an anansi.Downloader wrapping upstream.
// In VCRReplayOnly mode, upstream may be nil and is never invoked.
// Closing the returned Downloader does not close the shared Cassette or upstream.
func (c *Cassette) Downloader(upstream anansi.Downloader) anansi.Downloader {
	var base anansi.DownloadFunc
	if upstream != nil {
		base = upstream.Download
	}
	return &cassetteDownloader{download: c.Middleware()(base)}
}

type cassetteDownloader struct {
	download anansi.DownloadFunc
	closed   atomic.Bool
}

func (d *cassetteDownloader) Download(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
	if d == nil || d.closed.Load() {
		return nil, anansi.ErrDownloaderClosed
	}
	return d.download(ctx, attempt)
}

func (d *cassetteDownloader) Close() error {
	if d != nil {
		d.closed.Store(true)
	}
	return nil
}

// Close atomically persists recorded entries (sorted by key) and marks the Cassette closed.
func (c *Cassette) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.mode == VCRReplayOnly || (c.mode == VCRRecordMissing && !c.dirty) {
		return nil
	}
	return c.persistLocked()
}

func (c *Cassette) resolveKey(req *anansi.Request) (string, error) {
	if c.keyFunc == nil {
		return req.Fingerprint()
	}
	k, err := c.keyFunc(req)
	if err == nil && strings.TrimSpace(k) == "" {
		err = errors.New("vcr key func returned empty key")
	}
	return strings.TrimSpace(k), err
}

func (c *Cassette) buildScrubbedEntry(key string, req *anansi.Request, resp *anansi.Response) (VCREntry, error) {
	body, err := c.captureBoundedBody(resp)
	if err != nil {
		return VCREntry{}, err
	}
	extraKeys := append(anansi.AccountHeaderKeys(req), c.extraScrubHeaders...)
	method := strings.ToUpper(strings.TrimSpace(req.Method))
	if method == "" {
		method = http.MethodGet
	}
	respURL := resp.URL
	if strings.TrimSpace(respURL) == "" {
		respURL = req.URL
	}
	return VCREntry{
		Key: key, Method: method, RequestURL: anansi.RedactURL(req.URL),
		RequestHeaders: scrubHeaders(req.Headers, extraKeys, false),
		StatusCode:     resp.StatusCode, ResponseURL: anansi.RedactURL(respURL),
		ResponseHeaders: scrubHeaders(resp.Headers, extraKeys, true),
		Body:            body, Elapsed: resp.Elapsed, RecordedAt: time.Now().UTC(),
	}, nil
}

func (c *Cassette) captureBoundedBody(resp *anansi.Response) ([]byte, error) {
	redactedURL := anansi.RedactURL(resp.URL)
	if resp.BodyStream != nil && len(resp.Body) == 0 {
		orig := resp.BodyStream
		data, err := io.ReadAll(io.LimitReader(orig, c.maxBodyBytes+1))
		_ = orig.Close()
		if err != nil {
			return nil, fmt.Errorf("testkit: vcr read response body stream: %w", err)
		}
		if int64(len(data)) > c.maxBodyBytes {
			return nil, &anansi.BodyTooLargeError{Limit: c.maxBodyBytes, URL: redactedURL}
		}
		resp.BodyStream = io.NopCloser(bytes.NewReader(data))
		return bytes.Clone(data), nil
	}
	if int64(len(resp.Body)) > c.maxBodyBytes {
		return nil, &anansi.BodyTooLargeError{Limit: c.maxBodyBytes, URL: redactedURL}
	}
	return bytes.Clone(resp.Body), nil
}

func buildReplayedResponse(req *anansi.Request, entry VCREntry) *anansi.Response {
	respURL := entry.ResponseURL
	if respURL == "" {
		respURL = anansi.RedactURL(req.URL)
	}
	bodyCopy := bytes.Clone(entry.Body)
	resp := &anansi.Response{Request: req, StatusCode: entry.StatusCode, URL: respURL, Headers: entry.ResponseHeaders.Clone(), Elapsed: entry.Elapsed}
	if req.BodyMode == anansi.BodyStream {
		resp.BodyStream = io.NopCloser(bytes.NewReader(bodyCopy))
	} else {
		resp.Body = bodyCopy
	}
	return resp
}

func (c *Cassette) loadFromDisk(mustExist bool) error {
	f, err := os.Open(c.path)
	if err != nil {
		if !mustExist && errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("testkit: open vcr cassette %q: %w", c.path, err)
	}
	defer f.Close()

	maxLine := int(min(max(max(c.maxBodyBytes, defaultVCRMaxBodyBytes)*2+maxVCRLineOverhead, int64(minVCRScannerBytes)), int64(^uint(0)>>1)))
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64<<10), maxLine)
	for lineNum := 1; scanner.Scan(); lineNum++ {
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		entry, err := anansi.UnmarshalWire[VCREntry](raw)
		if err != nil {
			return fmt.Errorf("testkit: vcr cassette %q line %d: %w", c.path, lineNum, err)
		}
		if strings.TrimSpace(entry.Key) == "" {
			return fmt.Errorf("testkit: vcr cassette %q line %d: empty key", c.path, lineNum)
		}
		if int64(len(entry.Body)) > c.maxBodyBytes {
			return fmt.Errorf("testkit: vcr cassette %q line %d: %w", c.path, lineNum, &anansi.BodyTooLargeError{Limit: c.maxBodyBytes, URL: anansi.RedactURL(entry.RequestURL)})
		}
		c.entries[entry.Key] = entry
	}
	return scanner.Err()
}

func (c *Cassette) persistLocked() (retErr error) {
	dir := filepath.Dir(c.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("testkit: create vcr cassette directory: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".anansi-vcr-*.tmp")
	if err != nil {
		return fmt.Errorf("testkit: create vcr temp file: %w", err)
	}
	tmpPath, tmpClosed := tmp.Name(), false
	defer func() {
		if !tmpClosed {
			_ = tmp.Close()
		}
		if retErr != nil {
			_ = os.Remove(tmpPath)
		}
	}()
	bw := bufio.NewWriterSize(tmp, 64<<10)
	for _, k := range slices.Sorted(maps.Keys(c.entries)) {
		raw, err := anansi.MarshalWire(c.entries[k])
		if err != nil {
			return fmt.Errorf("testkit: marshal vcr entry %q: %w", k, err)
		}
		if _, err := bw.Write(append(raw, '\n')); err != nil {
			return fmt.Errorf("testkit: write vcr temp file: %w", err)
		}
	}
	if err := errors.Join(bw.Flush(), tmp.Chmod(0o644), tmp.Sync()); err != nil {
		return fmt.Errorf("testkit: finalize vcr temp file: %w", err)
	}
	tmpClosed = true
	if err := errors.Join(tmp.Close(), os.Rename(tmpPath, c.path)); err != nil {
		return fmt.Errorf("testkit: commit vcr cassette: %w", err)
	}
	return nil
}

func scrubHeaders(src http.Header, extraKeys []string, isResponse bool) http.Header {
	if len(src) == 0 {
		return nil
	}
	hdr := src.Clone()
	anansi.StripSensitiveRedirectHeaders(hdr, extraKeys)
	if isResponse {
		for k, vals := range hdr {
			if strings.EqualFold(k, "Set-Cookie") || strings.EqualFold(k, "Set-Cookie2") {
				delete(hdr, k)
			} else if strings.EqualFold(k, "Location") {
				for i, v := range vals {
					vals[i] = anansi.RedactURL(v)
				}
			}
		}
	}
	if len(hdr) == 0 {
		return nil
	}
	return hdr
}
