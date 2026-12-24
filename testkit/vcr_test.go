package testkit_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/testkit"
)

type funcDownloader struct {
	fn func(context.Context, *anansi.Attempt) (*anansi.Response, error)
}

func (f funcDownloader) Download(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
	return f.fn(ctx, attempt)
}

func (f funcDownloader) Close() error { return nil }

func TestVCRRecordScrubAndReplayOnly(t *testing.T) {
	dir := t.TempDir()
	cassettePath := filepath.Join(dir, "fixtures", "api.vcr.jsonl")

	// 1. Record mode: capture response while sending sensitive credentials/headers.
	recCassette, err := testkit.OpenCassette(
		cassettePath,
		testkit.VCRRecord,
		testkit.WithVCRExtraScrubHeaders("X-Extra-Secret"),
	)
	if err != nil {
		t.Fatalf("OpenCassette(VCRRecord): %v", err)
	}

	var upstreamHits atomic.Int32
	upstream := funcDownloader{fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		upstreamHits.Add(1)
		return &anansi.Response{
			Request:    attempt.Request,
			StatusCode: http.StatusOK,
			URL:        "https://bob:respsecret@api.example.com/v1/items?a=1&b=2",
			Headers: http.Header{
				"Content-Type":  {"application/json"},
				"X-Safe-Header": {"keep-me"},
				"Set-Cookie":    {"session=resp-cookie-secret; HttpOnly"},
				"set-cookie2":   {"legacy=resp-cookie2-secret"},
				"Location":      {"https://charlie:locpass@api.example.com/next"},
				"X-Auth-Token":  {"resp-token-secret"},
			},
			Body:    []byte(`{"items":[1,2,3]}`),
			Elapsed: 42 * time.Millisecond,
		}, nil
	}}

	req := anansi.NewRequest(
		"https://alice:supersecretpass@api.example.com/v1/items?b=2&a=1",
		anansi.WithHeader("Authorization", "Bearer top-secret-jwt"),
		anansi.WithHeader("Cookie", "sid=req-cookie-secret"),
		anansi.WithHeader("X-Api-Key", "req-apikey-secret"),
		anansi.WithHeader("X-Tenant-Custom", "account-custom-secret"),
		anansi.WithHeader("X-Extra-Secret", "extra-header-secret"),
		anansi.WithHeader("Accept", "application/json"),
	)
	// Stamp custom Account.Headers metadata key matching AccountHeaderKeys SSOT.
	if err := req.SetMeta(anansi.NewMetaKey[[]string]("_anansi_account_header_keys"), []string{"X-Tenant-Custom"}); err != nil {
		t.Fatalf("SetMeta account header keys: %v", err)
	}

	recDL := recCassette.Downloader(upstream)
	resp, err := recDL.Download(context.Background(), &anansi.Attempt{Request: req, AttemptNum: 1})
	if err != nil {
		t.Fatalf("record Download: %v", err)
	}
	if resp.StatusCode != http.StatusOK || string(resp.Body) != `{"items":[1,2,3]}` {
		t.Fatalf("unexpected recorded response: status=%d body=%q", resp.StatusCode, string(resp.Body))
	}
	// Ensure caller's in-memory headers were NOT mutated by scrubbing.
	if got := req.Headers.Get("Authorization"); got != "Bearer top-secret-jwt" {
		t.Fatalf("caller request Authorization was mutated: %q", got)
	}
	if got := resp.Headers.Get("Set-Cookie"); got == "" {
		t.Fatal("caller response Set-Cookie was mutated")
	}

	if err := recCassette.Close(); err != nil {
		t.Fatalf("Close record cassette: %v", err)
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("upstream hits = %d, want 1", upstreamHits.Load())
	}

	// 2. Verify raw cassette file on disk has ZERO leaked secrets and valid WireEnvelope lines.
	rawDisk, err := os.ReadFile(cassettePath)
	if err != nil {
		t.Fatalf("ReadFile cassette: %v", err)
	}
	diskText := string(rawDisk)
	forbiddenSecrets := []string{
		"alice", "supersecretpass", "bob", "respsecret", "charlie", "locpass",
		"top-secret-jwt", "req-cookie-secret", "req-apikey-secret",
		"account-custom-secret", "extra-header-secret",
		"resp-cookie-secret", "resp-cookie2-secret", "resp-token-secret",
		"Authorization", "Set-Cookie", "X-Tenant-Custom", "X-Extra-Secret",
	}
	for _, secret := range forbiddenSecrets {
		if strings.Contains(diskText, secret) {
			t.Fatalf("cassette on disk leaked secret %q:\n%s", secret, diskText)
		}
	}
	if !strings.Contains(diskText, "REDACTED:REDACTED@") {
		t.Fatalf("expected REDACTED:REDACTED@ in scrubbed cassette:\n%s", diskText)
	}

	sc := bufio.NewScanner(bytes.NewReader(rawDisk))
	lines := 0
	for sc.Scan() {
		lines++
		entry, err := anansi.UnmarshalWire[testkit.VCREntry](sc.Bytes())
		if err != nil {
			t.Fatalf("UnmarshalWire line %d: %v", lines, err)
		}
		if !strings.HasPrefix(entry.Key, "fp1:") {
			t.Fatalf("entry.Key = %q, want fp1: prefix", entry.Key)
		}
		if entry.RequestHeaders.Get("Accept") != "application/json" {
			t.Fatalf("safe request header Accept lost: %+v", entry.RequestHeaders)
		}
		if entry.ResponseHeaders.Get("X-Safe-Header") != "keep-me" {
			t.Fatalf("safe response header X-Safe-Header lost: %+v", entry.ResponseHeaders)
		}
	}
	if lines != 1 {
		t.Fatalf("cassette lines = %d, want 1", lines)
	}

	// 3. Replay in VCRReplayOnly mode with nil upstream AND panicking middleware next.
	replayCassette, err := testkit.OpenCassette(cassettePath, testkit.VCRReplayOnly)
	if err != nil {
		t.Fatalf("OpenCassette(VCRReplayOnly): %v", err)
	}
	defer replayCassette.Close()

	// Canonical equivalent URL (different query param order & host case) matches fp1: key!
	replayReq := anansi.NewRequest("https://alice:supersecretpass@API.EXAMPLE.COM:443/v1/items?a=1&b=2#frag")
	nilDL := replayCassette.Downloader(nil)
	replayed, err := nilDL.Download(context.Background(), &anansi.Attempt{Request: replayReq, AttemptNum: 1})
	if err != nil {
		t.Fatalf("replay Download with nil upstream: %v", err)
	}
	if replayed.StatusCode != http.StatusOK || string(replayed.Body) != `{"items":[1,2,3]}` || replayed.Elapsed != 42*time.Millisecond {
		t.Fatalf("unexpected replayed response: %+v", replayed)
	}

	// Unknown URL must fail closed with ErrVCRMiss without calling panicking upstream!
	panickingNext := func(context.Context, *anansi.Attempt) (*anansi.Response, error) {
		panic("VCRReplayOnly must NEVER call upstream")
	}
	wrapped := replayCassette.Middleware()(panickingNext)
	_, err = wrapped(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://user:pass@api.example.com/v1/never-recorded"),
	})
	if !errors.Is(err, testkit.ErrVCRMiss) {
		t.Fatalf("miss err = %v, want ErrVCRMiss", err)
	}
	if strings.Contains(err.Error(), "user:pass") {
		t.Fatalf("ErrVCRMiss leaked credentials: %v", err)
	}
}

func TestVCRRecordMissingKeyFuncAndMaxBodyBytes(t *testing.T) {
	dir := t.TempDir()
	cassettePath := filepath.Join(dir, "missing.vcr.jsonl")

	stripTimestampKey := func(req *anansi.Request) (string, error) {
		u, err := url.Parse(req.URL)
		if err != nil {
			return "", err
		}
		q := u.Query()
		q.Del("ts")
		u.RawQuery = q.Encode()
		cp := req.CloneForAttempt()
		cp.URL = u.String()
		return cp.Fingerprint()
	}

	var hits atomic.Int32
	upstream := funcDownloader{fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		n := hits.Add(1)
		if strings.Contains(attempt.Request.URL, "/huge-buffered") {
			return &anansi.Response{StatusCode: 200, URL: attempt.Request.URL, Body: bytes.Repeat([]byte("Z"), 2048)}, nil
		}
		if strings.Contains(attempt.Request.URL, "/huge-stream") {
			return &anansi.Response{StatusCode: 200, URL: attempt.Request.URL, BodyStream: io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("S"), 2048)))}, nil
		}
		if strings.Contains(attempt.Request.URL, "/ok-stream") {
			return &anansi.Response{StatusCode: 200, URL: attempt.Request.URL, BodyStream: io.NopCloser(strings.NewReader("stream-ok"))}, nil
		}
		return &anansi.Response{
			StatusCode: 200,
			URL:        attempt.Request.URL,
			Body:       []byte("hit-" + string(rune('0'+n))),
		}, nil
	}}

	c1, err := testkit.OpenCassette(cassettePath, testkit.VCRRecordMissing,
		testkit.WithVCRKeyFunc(stripTimestampKey),
		testkit.WithVCRMaxBodyBytes(512),
	)
	if err != nil {
		t.Fatalf("OpenCassette(VCRRecordMissing #1): %v", err)
	}
	dl1 := c1.Downloader(upstream)

	// Record first URL (with ts=100), then hit same key with ts=200 -> should replay!
	r1, err := dl1.Download(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://example.com/item?id=1&ts=100")})
	if err != nil || string(r1.Body) != "hit-1" {
		t.Fatalf("r1 = %+v, err=%v", r1, err)
	}
	r2, err := dl1.Download(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://example.com/item?id=1&ts=200")})
	if err != nil || string(r2.Body) != "hit-1" {
		t.Fatalf("r2 should have replayed hit-1, got %q err=%v", string(r2.Body), err)
	}
	if hits.Load() != 1 {
		t.Fatalf("hits = %d, want 1", hits.Load())
	}

	// Oversized buffered body and oversized BodyStream must both return *BodyTooLargeError.
	for _, path := range []string{"/huge-buffered", "/huge-stream"} {
		_, err := dl1.Download(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://example.com" + path)})
		var btl *anansi.BodyTooLargeError
		if !errors.As(err, &btl) || btl.Limit != 512 {
			t.Fatalf("%s err = %v, want *BodyTooLargeError{Limit:512}", path, err)
		}
	}

	// Bounded BodyStream within limit records cleanly AND remains readable by caller.
	streamReq := anansi.NewRequest("https://example.com/ok-stream", anansi.WithBodyMode(anansi.BodyStream))
	streamResp, err := dl1.Download(context.Background(), &anansi.Attempt{Request: streamReq})
	if err != nil {
		t.Fatalf("ok-stream Download: %v", err)
	}
	gotStream, err := io.ReadAll(streamResp.BodyStream)
	if err != nil || string(gotStream) != "stream-ok" {
		t.Fatalf("caller BodyStream read = %q, err=%v", string(gotStream), err)
	}
	if err := c1.Close(); err != nil {
		t.Fatalf("c1.Close: %v", err)
	}

	// Re-open in VCRReplayOnly and verify BodyStream replay works too!
	c2, err := testkit.OpenCassette(cassettePath, testkit.VCRReplayOnly,
		testkit.WithVCRKeyFunc(stripTimestampKey),
		testkit.WithVCRMaxBodyBytes(512),
	)
	if err != nil {
		t.Fatalf("OpenCassette(VCRReplayOnly): %v", err)
	}
	defer c2.Close()
	dl2 := c2.Downloader(nil)
	replayedStream, err := dl2.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/ok-stream", anansi.WithBodyMode(anansi.BodyStream)),
	})
	if err != nil {
		t.Fatalf("replay ok-stream: %v", err)
	}
	gotReplay, err := io.ReadAll(replayedStream.BodyStream)
	if err != nil || string(gotReplay) != "stream-ok" {
		t.Fatalf("replayed BodyStream = %q, err=%v", string(gotReplay), err)
	}

	// Closed downloader / cassette errors.
	if err := dl2.Close(); err != nil {
		t.Fatalf("dl2.Close: %v", err)
	}
	if _, err := dl2.Download(context.Background(), &anansi.Attempt{Request: streamReq}); !errors.Is(err, anansi.ErrDownloaderClosed) {
		t.Fatalf("closed downloader err = %v, want ErrDownloaderClosed", err)
	}
	if err := c2.Close(); err != nil {
		t.Fatalf("c2.Close: %v", err)
	}
	if _, err := c2.Middleware()(nil)(context.Background(), &anansi.Attempt{Request: streamReq}); !errors.Is(err, testkit.ErrVCRClosed) {
		t.Fatalf("closed cassette err = %v, want ErrVCRClosed", err)
	}
}

func TestVCRConcurrent16WorkerReplayAndRecord(t *testing.T) {
	dir := t.TempDir()
	cassettePath := filepath.Join(dir, "concurrent.vcr.jsonl")

	const numURLs = 16
	urls := make([]string, numURLs)
	for i := range numURLs {
		urls[i] = "https://example.com/page/" + string(rune('a'+i))
	}

	// Record concurrently with 16 workers.
	recC, err := testkit.OpenCassette(cassettePath, testkit.VCRRecord)
	if err != nil {
		t.Fatalf("OpenCassette(VCRRecord): %v", err)
	}
	upstream := funcDownloader{fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		return &anansi.Response{
			StatusCode: http.StatusOK,
			URL:        attempt.Request.URL,
			Headers:    http.Header{"Content-Type": {"text/plain"}},
			Body:       []byte("body:" + attempt.Request.URL),
		}, nil
	}}
	recDL := recC.Downloader(upstream)

	var wg sync.WaitGroup
	errCh := make(chan error, numURLs*8)
	for i := range numURLs {
		wg.Add(1)
		go func(u string) {
			defer wg.Done()
			resp, err := recDL.Download(context.Background(), &anansi.Attempt{Request: anansi.NewRequest(u)})
			if err != nil {
				errCh <- err
				return
			}
			if string(resp.Body) != "body:"+u {
				errCh <- errors.New("record body mismatch")
			}
		}(urls[i])
	}
	wg.Wait()
	if err := recC.Close(); err != nil {
		t.Fatalf("recC.Close: %v", err)
	}

	// Replay concurrently across 16 goroutines x 8 iterations each.
	repC, err := testkit.OpenCassette(cassettePath, testkit.VCRReplayOnly)
	if err != nil {
		t.Fatalf("OpenCassette(VCRReplayOnly): %v", err)
	}
	defer repC.Close()
	repDL := repC.Downloader(nil)

	for i := range numURLs {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := range 8 {
				u := urls[(worker+j)%numURLs]
				resp, err := repDL.Download(context.Background(), &anansi.Attempt{Request: anansi.NewRequest(u)})
				if err != nil {
					errCh <- err
					return
				}
				if string(resp.Body) != "body:"+u {
					errCh <- errors.New("replay body mismatch")
					return
				}
				// Mutate returned slice/headers to prove replay returns isolated copies.
				resp.Body[0] = 'X'
				resp.Headers.Set("Content-Type", "mutated")
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent VCR error: %v", err)
	}
}
