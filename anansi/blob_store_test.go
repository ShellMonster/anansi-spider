package anansi_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func assertNoTempBlobFiles(t *testing.T, dir string) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !d.IsDir() && strings.HasPrefix(d.Name(), ".anansi-blob-") {
			t.Errorf("leaked temp blob file found: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
}

func TestFSBlobStoreStreamingWriteAndDedup(t *testing.T) {
	dir := t.TempDir()
	store, err := anansi.NewFSBlobStore(dir, anansi.WithBlobPermissions(0o600))
	if err != nil {
		t.Fatalf("NewFSBlobStore: %v", err)
	}
	defer store.Close()

	// Minimal valid PNG signature + payload.
	payload := append([]byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}, bytes.Repeat([]byte("pixel-data"), 256)...)
	sum := sha256.Sum256(payload)
	wantHex := hex.EncodeToString(sum[:])

	meta1, err := store.PutStream(context.Background(), "https://user:pass@cdn.example.com/media/Hero.PNG?token=secret#top", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("first PutStream: %v", err)
	}
	if meta1.Deduped {
		t.Fatal("first PutStream reported Deduped=true, want false")
	}
	if meta1.SHA256 != wantHex {
		t.Fatalf("SHA256 = %q, want %q", meta1.SHA256, wantHex)
	}
	if meta1.Size != int64(len(payload)) {
		t.Fatalf("Size = %d, want %d", meta1.Size, len(payload))
	}
	if meta1.ContentType != "image/png" {
		t.Fatalf("ContentType = %q, want image/png", meta1.ContentType)
	}
	wantKey := wantHex[:2] + "/" + wantHex + ".png"
	if meta1.Key != wantKey {
		t.Fatalf("Key = %q, want %q", meta1.Key, wantKey)
	}
	wantPath := filepath.Join(dir, wantHex[:2], wantHex+".png")
	if meta1.Path != wantPath {
		t.Fatalf("Path = %q, want %q", meta1.Path, wantPath)
	}

	gotBytes, err := os.ReadFile(meta1.Path)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", meta1.Path, err)
	}
	if !bytes.Equal(gotBytes, payload) {
		t.Fatal("stored blob content mismatch")
	}
	fi1, err := os.Stat(meta1.Path)
	if err != nil {
		t.Fatalf("Stat(%s): %v", meta1.Path, err)
	}
	if runtime.GOOS != "windows" && fi1.Mode().Perm() != 0o600 {
		t.Fatalf("file perm = %o, want 0600", fi1.Mode().Perm())
	}

	// Second PutStream with identical content & extension must deduplicate without overwriting.
	meta2, err := store.PutStream(context.Background(), "other-name.png", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("second PutStream: %v", err)
	}
	if !meta2.Deduped {
		t.Fatal("second PutStream reported Deduped=false, want true")
	}
	if meta2.Path != meta1.Path || meta2.SHA256 != meta1.SHA256 || meta2.Size != meta1.Size {
		t.Fatalf("deduped meta mismatch: %+v vs %+v", meta2, meta1)
	}
	fi2, err := os.Stat(meta2.Path)
	if err != nil {
		t.Fatalf("Stat after dedup: %v", err)
	}
	if !os.SameFile(fi1, fi2) {
		t.Fatal("deduped PutStream replaced existing file instead of skipping overwrite")
	}
	assertNoTempBlobFiles(t, dir)
}

func TestFSBlobStoreTooLargeAndCleanup(t *testing.T) {
	dir := t.TempDir()
	store, err := anansi.NewFSBlobStore(dir, anansi.WithBlobMaxBytes(1024))
	if err != nil {
		t.Fatalf("NewFSBlobStore: %v", err)
	}
	defer store.Close()

	oversized := bytes.Repeat([]byte("A"), 2048)
	_, err = store.PutStream(context.Background(), "https://alice:pw@example.com/big.bin", bytes.NewReader(oversized))
	if !errors.Is(err, anansi.ErrBlobTooLarge) {
		t.Fatalf("err = %v, want errors.Is(ErrBlobTooLarge)", err)
	}
	var btl *anansi.BodyTooLargeError
	if !errors.As(err, &btl) || btl.Limit != 1024 {
		t.Fatalf("err = %v, want *BodyTooLargeError{Limit:1024}", err)
	}
	if strings.Contains(err.Error(), "alice") || strings.Contains(err.Error(), "pw@") {
		t.Fatalf("error leaked URL credentials: %v", err)
	}

	// Exact boundary (1024 bytes) must succeed.
	exact := bytes.Repeat([]byte("B"), 1024)
	meta, err := store.PutStream(context.Background(), "exact.bin", bytes.NewReader(exact))
	if err != nil {
		t.Fatalf("exact maxBytes PutStream failed: %v", err)
	}
	if meta.Size != 1024 {
		t.Fatalf("Size = %d, want 1024", meta.Size)
	}
	assertNoTempBlobFiles(t, dir)
}

type cancelAfterNReader struct {
	chunksLeft int
	cancel     context.CancelFunc
}

func (r *cancelAfterNReader) Read(p []byte) (int, error) {
	if r.chunksLeft <= 0 {
		r.cancel()
		return 0, context.Canceled
	}
	r.chunksLeft--
	n := min(len(p), 1024)
	for i := range n {
		p[i] = 'x'
	}
	return n, nil
}

type failingReader struct {
	delivered bool
	err       error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if !r.delivered {
		r.delivered = true
		n := copy(p, "partial-chunk")
		return n, nil
	}
	return 0, r.err
}

func TestFSBlobStoreContextCancelAndReadErrorCleanup(t *testing.T) {
	dir := t.TempDir()
	store, err := anansi.NewFSBlobStore(dir)
	if err != nil {
		t.Fatalf("NewFSBlobStore: %v", err)
	}
	defer store.Close()

	ctx, cancel := context.WithCancel(context.Background())
	_, err = store.PutStream(ctx, "video.mp4", &cancelAfterNReader{chunksLeft: 3, cancel: cancel})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ctx cancel PutStream err = %v, want context.Canceled", err)
	}

	boom := errors.New("simulated network reset")
	_, err = store.PutStream(context.Background(), "doc.pdf", &failingReader{err: boom})
	if !errors.Is(err, boom) {
		t.Fatalf("failing reader PutStream err = %v, want %v", err, boom)
	}

	// Verify directory has zero committed files and zero leaked temp files.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected empty store dir after failed/canceled puts, found %d entries", len(entries))
	}
	assertNoTempBlobFiles(t, dir)
}

func TestFSBlobStorePathTraversalSanitization(t *testing.T) {
	dir := t.TempDir()
	store, err := anansi.NewFSBlobStore(dir)
	if err != nil {
		t.Fatalf("NewFSBlobStore: %v", err)
	}
	defer store.Close()

	cases := []struct {
		name    string
		keyHint string
		wantExt string
	}{
		{"unix traversal no ext", "../../etc/passwd", ""},
		{"unix traversal with ext", "../../etc/passwd.txt", ".txt"},
		{"windows traversal", `..\..\windows\system32\cmd.EXE`, ".exe"},
		{"ext before traversal", "foo.png/../../evil", ""},
		{"hidden dotfile", ".env", ""},
		{"invalid chars in ext", "file.p!ng", ""},
		{"overlong ext", "file." + strings.Repeat("a", 24), ""},
		{"query and fragment", "https://example.com/a/b/report.PDF?dl=1#p2", ".pdf"},
		{"empty hint", "", ""},
	}

	absDir, err := filepath.Abs(dir)
	if err != nil {
		t.Fatalf("Abs: %v", err)
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := []byte("blob-payload-" + tc.name + "-" + string(rune('0'+i)))
			meta, err := store.PutStream(context.Background(), tc.keyHint, bytes.NewReader(data))
			if err != nil {
				t.Fatalf("PutStream(%q): %v", tc.keyHint, err)
			}
			absPath, err := filepath.Abs(meta.Path)
			if err != nil {
				t.Fatalf("Abs(meta.Path): %v", err)
			}
			rel, err := filepath.Rel(absDir, absPath)
			if err != nil || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
				t.Fatalf("blob escaped root dir: path=%q rel=%q err=%v", absPath, rel, err)
			}
			if !strings.HasSuffix(meta.Key, meta.SHA256+tc.wantExt) {
				t.Fatalf("Key = %q, want suffix %q", meta.Key, meta.SHA256+tc.wantExt)
			}
		})
	}
	assertNoTempBlobFiles(t, dir)
}

func TestFSBlobStoreConcurrentPutsAndClose(t *testing.T) {
	dir := t.TempDir()
	store, err := anansi.NewFSBlobStore(dir)
	if err != nil {
		t.Fatalf("NewFSBlobStore: %v", err)
	}

	const workers = 16
	sharedPayload := bytes.Repeat([]byte("concurrent-shared-blob"), 512)
	var (
		wg          sync.WaitGroup
		createdCnt  atomic.Int32
		dedupedCnt  atomic.Int32
		firstErrors = make(chan error, workers*2)
	)

	for i := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			// 1. Contend on the exact same content-addressed key.
			meta, err := store.PutStream(context.Background(), "shared.dat", bytes.NewReader(sharedPayload))
			if err != nil {
				firstErrors <- err
				return
			}
			if meta.Deduped {
				dedupedCnt.Add(1)
			} else {
				createdCnt.Add(1)
			}
			// 2. Write unique per-worker content concurrently.
			uniqueData := []byte("unique-worker-payload-" + string(rune('a'+id)))
			umeta, err := store.PutStream(context.Background(), "item.txt", bytes.NewReader(uniqueData))
			if err != nil {
				firstErrors <- err
				return
			}
			if umeta.Deduped || umeta.Size != int64(len(uniqueData)) {
				firstErrors <- errors.New("unexpected unique blob metadata")
			}
		}(i)
	}
	wg.Wait()
	close(firstErrors)
	for err := range firstErrors {
		t.Fatalf("concurrent PutStream error: %v", err)
	}
	if createdCnt.Load() != 1 || dedupedCnt.Load() != workers-1 {
		t.Fatalf("shared dedup counts: created=%d deduped=%d, want 1 and %d",
			createdCnt.Load(), dedupedCnt.Load(), workers-1)
	}
	assertNoTempBlobFiles(t, dir)

	// Close is idempotent and subsequent PutStream returns ErrBlobStoreClosed.
	if err := store.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	_, err = store.PutStream(context.Background(), "after-close.txt", io.NopCloser(strings.NewReader("nope")))
	if !errors.Is(err, anansi.ErrBlobStoreClosed) {
		t.Fatalf("PutStream after Close err = %v, want ErrBlobStoreClosed", err)
	}
	assertNoTempBlobFiles(t, dir)
}
