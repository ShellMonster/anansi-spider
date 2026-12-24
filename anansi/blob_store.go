package anansi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	defaultBlobMaxBytes  int64       = 128 << 20 // 128 MiB
	defaultBlobFilePerm  os.FileMode = 0o644
	blobStreamChunkBytes             = 32 << 10 // 32 KiB fixed streaming buffer
	maxSanitizedBlobExt              = 16
	blobCommitShardCount             = 64
)

var (
	// ErrBlobStoreClosed is returned when PutStream is called on a closed BlobStore.
	ErrBlobStoreClosed = errors.New("anansi: blob store closed")

	// ErrBlobTooLarge is returned (wrapped alongside *BodyTooLargeError) when a
	// blob stream exceeds the configured maximum byte size.
	ErrBlobTooLarge = errors.New("anansi: blob exceeds max size")
)

var blobCopyBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, blobStreamChunkBytes)
		return &buf
	},
}

// BlobMeta describes a content-addressed blob persisted by a BlobStore.
type BlobMeta struct {
	Key         string `json:"key"`
	Path        string `json:"path"`
	SHA256      string `json:"sha256"`
	Size        int64  `json:"size"`
	ContentType string `json:"content_type,omitempty"`
	Deduped     bool   `json:"deduped,omitempty"`
}

// BlobStore persists binary streams synchronously (for example, media or
// document downloads from Response.BodyStream) with content-addressed storage.
type BlobStore interface {
	PutStream(ctx context.Context, keyHint string, r io.Reader) (BlobMeta, error)
	Close() error
}

// FSBlobOption customizes an FSBlobStore constructed by NewFSBlobStore.
type FSBlobOption func(*FSBlobStore)

// WithBlobMaxBytes sets the maximum permitted byte size per PutStream call
// (default 128 MiB). Values <= 0 are ignored.
func WithBlobMaxBytes(n int64) FSBlobOption {
	return func(s *FSBlobStore) {
		if n <= 0 {
			return
		}
		if n > math.MaxInt64-1 {
			n = math.MaxInt64 - 1
		}
		s.maxBytes = n
	}
}

// WithBlobPermissions sets the file permission bits applied to stored blobs
// (default 0o644). Zero values are ignored.
func WithBlobPermissions(perm os.FileMode) FSBlobOption {
	return func(s *FSBlobStore) {
		p := perm & os.ModePerm
		if p == 0 {
			return
		}
		s.filePerm = p
		s.dirPerm = deriveBlobDirPerm(p)
	}
}

// FSBlobStore is a concurrency-safe, O(1)-RAM, content-addressed filesystem
// BlobStore that writes streams to <dir>/<sha256[0:2]>/<sha256><safeExt>.
type FSBlobStore struct {
	dir      string
	maxBytes int64
	filePerm os.FileMode
	dirPerm  os.FileMode

	closed      atomic.Bool
	commitLocks [blobCommitShardCount]sync.Mutex
}

var _ BlobStore = (*FSBlobStore)(nil)

// NewFSBlobStore constructs an FSBlobStore rooted at dir, creating dir if it
// does not already exist.
func NewFSBlobStore(dir string, opts ...FSBlobOption) (*FSBlobStore, error) {
	trimmed := strings.TrimSpace(dir)
	if trimmed == "" {
		return nil, errors.New("anansi: blob store directory must not be empty")
	}
	cleanDir := filepath.Clean(trimmed)

	s := &FSBlobStore{
		dir:      cleanDir,
		maxBytes: defaultBlobMaxBytes,
		filePerm: defaultBlobFilePerm,
		dirPerm:  deriveBlobDirPerm(defaultBlobFilePerm),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}

	if err := os.MkdirAll(s.dir, s.dirPerm); err != nil {
		return nil, fmt.Errorf("anansi: create blob store directory %q: %w", s.dir, err)
	}
	fi, err := os.Stat(s.dir)
	if err != nil {
		return nil, fmt.Errorf("anansi: stat blob store directory %q: %w", s.dir, err)
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("anansi: blob store path %q is not a directory", s.dir)
	}
	return s, nil
}

// PutStream streams r into a temporary file inside the store directory while
// hashing with SHA-256 in O(1) memory, enforces maxBytes and ctx cancellation,
// deduplicates identical content-addressed blobs without overwriting, and
// atomically commits new blobs via Sync, Close, and os.Rename.
func (s *FSBlobStore) PutStream(ctx context.Context, keyHint string, r io.Reader) (BlobMeta, error) {
	if s == nil || s.closed.Load() {
		return BlobMeta{}, ErrBlobStoreClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return BlobMeta{}, err
	}
	if r == nil {
		return BlobMeta{}, errors.New("anansi: blob reader must not be nil")
	}

	tmp, err := os.CreateTemp(s.dir, ".anansi-blob-*.tmp")
	if err != nil {
		return BlobMeta{}, fmt.Errorf("anansi: create blob temp file: %w", err)
	}
	tmpPath := tmp.Name()
	tmpClosed := false
	committed := false
	defer func() {
		if !tmpClosed {
			_ = tmp.Close()
		}
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := sha256.New()
	limited := io.LimitReader(r, s.maxBytes+1)
	tee := io.TeeReader(limited, hasher)

	bufPtr := blobCopyBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer blobCopyBufPool.Put(bufPtr)

	var (
		sniff   [512]byte
		sniffN  int
		written int64
	)

	for {
		if err := ctx.Err(); err != nil {
			return BlobMeta{}, err
		}
		n, readErr := tee.Read(buf)
		if n > 0 {
			if sniffN < len(sniff) {
				sniffN += copy(sniff[sniffN:], buf[:n])
			}
			written += int64(n)
			if written > s.maxBytes {
				return BlobMeta{}, fmt.Errorf("%w: %w", ErrBlobTooLarge, &BodyTooLargeError{
					Limit: s.maxBytes,
					URL:   RedactURL(keyHint),
				})
			}
			if _, writeErr := tmp.Write(buf[:n]); writeErr != nil {
				return BlobMeta{}, fmt.Errorf("anansi: write blob temp file: %w", writeErr)
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return BlobMeta{}, fmt.Errorf("anansi: read blob stream: %w", readErr)
		}
	}

	if err := ctx.Err(); err != nil {
		return BlobMeta{}, err
	}
	if err := tmp.Chmod(s.filePerm); err != nil {
		return BlobMeta{}, fmt.Errorf("anansi: chmod blob temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return BlobMeta{}, fmt.Errorf("anansi: sync blob temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		tmpClosed = true
		return BlobMeta{}, fmt.Errorf("anansi: close blob temp file: %w", err)
	}
	tmpClosed = true

	var sum [sha256.Size]byte
	hasher.Sum(sum[:0])
	sumHex := hex.EncodeToString(sum[:])
	prefix := sumHex[:2]
	safeExt := sanitizeBlobExt(keyHint)
	fileName := sumHex + safeExt
	relKey := prefix + "/" + fileName
	subDir := filepath.Join(s.dir, prefix)
	destPath := filepath.Join(subDir, fileName)

	contentType := detectBlobContentType(sniff[:sniffN], safeExt)

	shard := &s.commitLocks[sum[0]&(blobCommitShardCount-1)]
	shard.Lock()
	defer shard.Unlock()

	if s.closed.Load() {
		return BlobMeta{}, ErrBlobStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return BlobMeta{}, err
	}

	if fi, statErr := os.Stat(destPath); statErr == nil {
		if fi.IsDir() {
			return BlobMeta{}, fmt.Errorf("anansi: blob destination %q is a directory", destPath)
		}
		return BlobMeta{
			Key:         relKey,
			Path:        destPath,
			SHA256:      sumHex,
			Size:        written,
			ContentType: contentType,
			Deduped:     true,
		}, nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return BlobMeta{}, fmt.Errorf("anansi: stat blob destination: %w", statErr)
	}

	if err := os.MkdirAll(subDir, s.dirPerm); err != nil {
		return BlobMeta{}, fmt.Errorf("anansi: create blob shard directory: %w", err)
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		return BlobMeta{}, fmt.Errorf("anansi: commit blob file: %w", err)
	}
	committed = true

	return BlobMeta{
		Key:         relKey,
		Path:        destPath,
		SHA256:      sumHex,
		Size:        written,
		ContentType: contentType,
		Deduped:     false,
	}, nil
}

// Close marks the FSBlobStore closed so subsequent PutStream calls return
// ErrBlobStoreClosed. Calling Close multiple times is safe and idempotent.
func (s *FSBlobStore) Close() error {
	if s == nil {
		return nil
	}
	s.closed.Store(true)
	return nil
}

func deriveBlobDirPerm(filePerm os.FileMode) os.FileMode {
	dirPerm := filePerm | 0o700
	if filePerm&0o040 != 0 {
		dirPerm |= 0o010
	}
	if filePerm&0o004 != 0 {
		dirPerm |= 0o001
	}
	return dirPerm & os.ModePerm
}

func detectBlobContentType(head []byte, ext string) string {
	if len(head) > 0 {
		return http.DetectContentType(head)
	}
	if ext != "" {
		if ct := mime.TypeByExtension(ext); ct != "" {
			return ct
		}
	}
	return "application/octet-stream"
}

// sanitizeBlobExt extracts a strict lowercase ASCII alphanumeric file extension
// (e.g. ".png", ".pdf") from keyHint with zero path traversal surface.
func sanitizeBlobExt(keyHint string) string {
	s := strings.TrimSpace(keyHint)
	if s == "" {
		return ""
	}
	if strings.Contains(s, "://") {
		if u, err := url.Parse(s); err == nil && u != nil {
			s = u.Path
		}
	}
	if idx := strings.IndexAny(s, "?#"); idx >= 0 {
		s = s[:idx]
	}
	s = strings.ReplaceAll(s, "\\", "/")
	s = strings.TrimRight(s, "/")
	if slash := strings.LastIndexByte(s, '/'); slash >= 0 {
		s = s[slash+1:]
	}
	if s == "" || s == "." || s == ".." {
		return ""
	}
	dot := strings.LastIndexByte(s, '.')
	if dot <= 0 || dot >= len(s)-1 {
		return ""
	}
	raw := s[dot+1:]
	if len(raw) == 0 || len(raw) > maxSanitizedBlobExt {
		return ""
	}
	var b strings.Builder
	b.Grow(len(raw) + 1)
	b.WriteByte('.')
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
			b.WriteByte(c)
		case c >= 'A' && c <= 'Z':
			b.WriteByte(c + ('a' - 'A'))
		default:
			return ""
		}
	}
	return b.String()
}
