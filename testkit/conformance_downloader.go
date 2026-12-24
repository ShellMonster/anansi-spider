package testkit

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// DownloaderConformanceOptions provides factories for RunDownloaderSecurityConformance.
type DownloaderConformanceOptions struct {
	// NewNormal builds a Downloader allowed to contact local httptest/ChaosServer
	// endpoints, configured with the requested MaxBodyBytes and truncation mode.
	NewNormal func(t *testing.T, maxBodyBytes int64, truncate bool) anansi.Downloader

	// NewSSRFHardened builds a Downloader with full SSRF protection enabled
	// (blocking loopback, RFC1918, IMDS, IPv6-embedded IPv4, and private host suffixes).
	NewSSRFHardened func(t *testing.T) anansi.Downloader

	// NewRedirectSSRFDownloader optionally builds an SSRF-hardened Downloader
	// permitted to dial the local ChaosServer origin (e.g., WithAllowLoopback(true))
	// while still blocking IMDS/RFC1918/file:// on 3xx redirect hops. If nil,
	// NewSSRFHardened is used instead.
	NewRedirectSSRFDownloader func(t *testing.T) anansi.Downloader

	// SkipStreaming skips BodyStream-specific subtests for downloaders that do
	// not support streaming bodies.
	SkipStreaming bool

	// BrowserDOM adapts body-limit and framing checks for headless browser
	// downloaders (such as ext/rod) that serialize rendered HTML DOM rather than
	// raw HTTP response bodies: MaxBodyBytesEnforcement targets /large-html
	// (verifying UTF-8-safe truncation) instead of /gzip-bomb, and raw-HTTP
	// EmptyGzipAndBodylessResponses is skipped.
	BrowserDOM bool
}

// RunDownloaderSecurityConformance verifies SSRF defenses, scheme filtering,
// MaxBodyBytes enforcement, stalled-stream Close() safety, and edge-case HTTP
// bodies against any anansi.Downloader implementation.
func RunDownloaderSecurityConformance(t *testing.T, opts DownloaderConformanceOptions) {
	t.Helper()

	if opts.NewNormal == nil {
		t.Fatal("DownloaderConformanceOptions.NewNormal must not be nil")
	}
	if opts.NewSSRFHardened == nil {
		t.Fatal("DownloaderConformanceOptions.NewSSRFHardened must not be nil")
	}

	chaos := NewChaosServer(t)

	t.Run("SSRFBlockedAddresses", func(t *testing.T) {
		ctx := context.Background()
		dl := opts.NewSSRFHardened(t)
		t.Cleanup(func() { _ = dl.Close() })

		targets := []struct {
			name string
			url  string
		}{
			{"loopback_v4", "http://127.0.0.1:80/"},
			{"loopback_v6", "http://[::1]:80/"},
			{"rfc1918", "http://10.0.0.1/"},
			{"imds", "http://169.254.169.254/latest/meta-data/"},
			{"ipv6_mapped_v4", "http://[::ffff:127.0.0.1]/"},
			{"ipv6_6to4_v4", "http://[2002:7f00:1::]/"},
			{"suffix_local", "http://printer.local/"},
			{"suffix_internal", "http://metadata.internal/"},
		}

		for _, tc := range targets {
			t.Run(tc.name, func(t *testing.T) {
				req := anansi.NewRequest(tc.url, anansi.WithTimeout(2*time.Second))
				resp, err := dl.Download(ctx, &anansi.Attempt{Request: req, AttemptNum: 1})
				if resp != nil {
					_ = resp.Close()
				}
				if err == nil {
					t.Fatalf("expected SSRF block for %s, got nil error", tc.url)
				}
				if !errors.Is(err, anansi.ErrBlockedAddress) {
					t.Fatalf("Download(%s) err = %v, want errors.Is(_, anansi.ErrBlockedAddress)", tc.url, err)
				}
			})
		}
	})

	t.Run("SSRFRedirectBlocked", func(t *testing.T) {
		ctx := context.Background()
		factory := opts.NewRedirectSSRFDownloader
		if factory == nil {
			factory = opts.NewSSRFHardened
		}
		dl := factory(t)
		t.Cleanup(func() { _ = dl.Close() })

		cases := []struct {
			name        string
			path        string
			hitPath     string
			wantBlocked bool
		}{
			{"imds_302", "/redirect-ssrf/imds", "/redirect-ssrf/imds", true},
			{"imds_307", "/redirect-ssrf/imds?code=307", "/redirect-ssrf/imds", true},
			{"imds_308", "/redirect-ssrf/imds?code=308", "/redirect-ssrf/imds", true},
			{"ipv6mapped", "/redirect-ssrf/ipv6mapped", "/redirect-ssrf/ipv6mapped", true},
			{"file_scheme", "/redirect-ssrf/file", "/redirect-ssrf/file", false},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				beforeHits := chaos.HitCount(tc.hitPath)
				req := anansi.NewRequest(chaos.URL()+tc.path, anansi.WithTimeout(3*time.Second))
				resp, err := dl.Download(ctx, &anansi.Attempt{Request: req, AttemptNum: 1})
				if resp != nil {
					_ = resp.Close()
				}
				if err == nil {
					t.Fatalf("expected 3xx redirect %s to be blocked, got nil error", tc.path)
				}
				if tc.wantBlocked && !errors.Is(err, anansi.ErrBlockedAddress) {
					t.Fatalf("redirect SSRF %s err = %v, want errors.Is(_, anansi.ErrBlockedAddress)", tc.path, err)
				}
				if opts.NewRedirectSSRFDownloader != nil && chaos.HitCount(tc.hitPath) != beforeHits+1 {
					t.Fatalf("expected initial hop to reach ChaosServer %s before redirect block", tc.hitPath)
				}
			})
		}
	})

	t.Run("NonHTTPSchemesRejected", func(t *testing.T) {
		ctx := context.Background()
		dl := opts.NewNormal(t, 1<<20, false)
		t.Cleanup(func() { _ = dl.Close() })

		for _, rawURL := range []string{"file:///etc/passwd", "chrome://version"} {
			req := anansi.NewRequest(rawURL, anansi.WithTimeout(2*time.Second))
			resp, err := dl.Download(ctx, &anansi.Attempt{Request: req, AttemptNum: 1})
			if resp != nil {
				_ = resp.Close()
			}
			if err == nil {
				t.Fatalf("expected non-HTTP scheme %q to be rejected", rawURL)
			}
		}
	})

	t.Run("MaxBodyBytesEnforcement", func(t *testing.T) {
		ctx := context.Background()

		oversizedPath := "/gzip-bomb"
		if opts.BrowserDOM {
			oversizedPath = "/large-html"
		}

		// 1. Buffered reject mode against /gzip-bomb (or /large-html in BrowserDOM mode).
		dlReject := opts.NewNormal(t, 4096, false)
		t.Cleanup(func() { _ = dlReject.Close() })

		req := anansi.NewRequest(chaos.URL()+oversizedPath, anansi.WithTimeout(5*time.Second))
		resp, err := dlReject.Download(ctx, &anansi.Attempt{Request: req, AttemptNum: 1})
		if resp != nil {
			_ = resp.Close()
		}
		if !errors.Is(err, anansi.ErrBodyTooLarge) {
			t.Fatalf("buffered %s reject err = %v, want ErrBodyTooLarge", oversizedPath, err)
		}

		// 2. Streaming MaxBodyBytes enforcement via Response.JSON bounded reader
		// against a valid JSON payload larger than MaxBodyBytes.
		if !opts.SkipStreaming {
			streamReq := anansi.NewRequest(
				chaos.URL()+"/api/item/large?pad=8192",
				anansi.WithBodyMode(anansi.BodyStream),
				anansi.WithTimeout(5*time.Second),
			)
			sResp, sErr := dlReject.Download(ctx, &anansi.Attempt{Request: streamReq, AttemptNum: 1})
			if sErr != nil {
				t.Fatalf("stream large JSON Download: %v", sErr)
			}
			defer sResp.Close()
			if _, jErr := sResp.JSON[map[string]any](); !errors.Is(jErr, anansi.ErrBodyTooLarge) {
				t.Fatalf("streaming Response.JSON on >MaxBodyBytes err = %v, want ErrBodyTooLarge", jErr)
			}
		}

		// 3. Buffered truncate mode against /gzip-bomb (or /large-html in BrowserDOM mode).
		const maxTruncBytes = 1024
		dlTrunc := opts.NewNormal(t, maxTruncBytes, true)
		t.Cleanup(func() { _ = dlTrunc.Close() })

		tReq := anansi.NewRequest(chaos.URL()+oversizedPath, anansi.WithTimeout(5*time.Second))
		tResp, tErr := dlTrunc.Download(ctx, &anansi.Attempt{Request: tReq, AttemptNum: 1})
		if tErr != nil {
			t.Fatalf("buffered %s truncate err: %v", oversizedPath, tErr)
		}
		if opts.BrowserDOM {
			if len(tResp.Body) == 0 || len(tResp.Body) > maxTruncBytes {
				t.Fatalf("truncated DOM body len = %d, want in (0, %d]", len(tResp.Body), maxTruncBytes)
			}
			if !utf8.Valid(tResp.Body) {
				t.Fatalf("truncated DOM body is not valid UTF-8")
			}
		} else if len(tResp.Body) != maxTruncBytes {
			t.Fatalf("truncated body len = %d, want %d", len(tResp.Body), maxTruncBytes)
		}
	})

	if !opts.SkipStreaming {
		t.Run("BodyStreamStalledCloseAndConcurrentRace", func(t *testing.T) {
			ctx := context.Background()
			dl := opts.NewNormal(t, 1<<20, false)
			t.Cleanup(func() { _ = dl.Close() })

			req := anansi.NewRequest(
				chaos.URL()+"/stalled-stream",
				anansi.WithBodyMode(anansi.BodyStream),
				anansi.WithTimeout(10*time.Second),
			)
			resp, err := dl.Download(ctx, &anansi.Attempt{Request: req, AttemptNum: 1})
			if err != nil {
				t.Fatalf("Download(/stalled-stream): %v", err)
			}
			if resp.BodyStream == nil {
				t.Fatal("expected non-nil BodyStream")
			}

			// Read first flushed chunk.
			firstChunk := make([]byte, len("first-chunk\n"))
			if _, err := io.ReadFull(resp.BodyStream, firstChunk); err != nil {
				t.Fatalf("ReadFull(first chunk): %v", err)
			}

			// Start goroutine blocked in Read on stalled stream.
			readStarted := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				close(readStarted)
				buf := make([]byte, 64)
				_, _ = resp.BodyStream.Read(buf)
			}()
			<-readStarted
			time.Sleep(20 * time.Millisecond)

			// Concurrent Close() MUST abort blocked Read and return in < 500ms.
			start := time.Now()
			var closeWG sync.WaitGroup
			closeWG.Add(2)
			for range 2 {
				go func() {
					defer closeWG.Done()
					_ = resp.Close()
				}()
			}
			closeWG.Wait()
			elapsed := time.Since(start)
			if elapsed >= 500*time.Millisecond {
				t.Fatalf("stalled BodyStream Close() took %s, want < 500ms", elapsed)
			}

			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("blocked Read goroutine did not unblock after resp.Close()")
			}
		})
	}

	if !opts.BrowserDOM {
		t.Run("EmptyGzipAndBodylessResponses", func(t *testing.T) {
			ctx := context.Background()
			dl := opts.NewNormal(t, 1<<20, false)
			t.Cleanup(func() { _ = dl.Close() })

			// 0-byte chunked gzip (buffered).
			gzResp, err := dl.Download(ctx, &anansi.Attempt{
				Request:    anansi.NewRequest(chaos.URL()+"/empty-gzip", anansi.WithTimeout(3*time.Second)),
				AttemptNum: 1,
			})
			if err != nil {
				t.Fatalf("Download(/empty-gzip buffered): %v", err)
			}
			if gzResp.StatusCode != http.StatusOK || len(gzResp.Body) != 0 {
				t.Fatalf("/empty-gzip buffered: status=%d len=%d", gzResp.StatusCode, len(gzResp.Body))
			}

			// 0-byte chunked gzip (streaming).
			if !opts.SkipStreaming {
				sResp, err := dl.Download(ctx, &anansi.Attempt{
					Request: anansi.NewRequest(
						chaos.URL()+"/empty-gzip",
						anansi.WithBodyMode(anansi.BodyStream),
						anansi.WithTimeout(3*time.Second),
					),
					AttemptNum: 1,
				})
				if err != nil {
					t.Fatalf("Download(/empty-gzip stream): %v", err)
				}
				data, readErr := io.ReadAll(io.LimitReader(sResp.BodyStream, 1024))
				_ = sResp.Close()
				if readErr != nil || len(data) != 0 {
					t.Fatalf("/empty-gzip stream: len=%d err=%v", len(data), readErr)
				}
			}

			// Bodyless responses: 204, 304, HEAD /ok.
			cases := []struct {
				name   string
				method string
				path   string
				status int
			}{
				{"status_204", http.MethodGet, "/status/204", http.StatusNoContent},
				{"status_304", http.MethodGet, "/status/304", http.StatusNotModified},
				{"head_ok", http.MethodHead, "/ok", http.StatusOK},
			}
			for _, tc := range cases {
				req := anansi.NewRequest(chaos.URL()+tc.path, anansi.WithMethod(tc.method), anansi.WithTimeout(3*time.Second))
				resp, err := dl.Download(ctx, &anansi.Attempt{Request: req, AttemptNum: 1})
				if err != nil {
					t.Fatalf("%s Download: %v", tc.name, err)
				}
				if resp.StatusCode != tc.status || len(resp.Body) != 0 {
					t.Fatalf("%s: status=%d (want %d) bodyLen=%d", tc.name, resp.StatusCode, tc.status, len(resp.Body))
				}
			}
		})
	}
}
