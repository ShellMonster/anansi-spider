package tls

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

func compressBytes(t *testing.T, encoding string, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	switch encoding {
	case "gzip":
		w := gzip.NewWriter(&buf)
		if _, err := w.Write(raw); err != nil {
			t.Fatalf("gzip write: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("gzip close: %v", err)
		}
	case "deflate":
		w := zlib.NewWriter(&buf)
		if _, err := w.Write(raw); err != nil {
			t.Fatalf("zlib write: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("zlib close: %v", err)
		}
	case "deflate-raw":
		w, err := flate.NewWriter(&buf, flate.DefaultCompression)
		if err != nil {
			t.Fatalf("flate new: %v", err)
		}
		if _, err := w.Write(raw); err != nil {
			t.Fatalf("flate write: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("flate close: %v", err)
		}
	case "br":
		w := brotli.NewWriter(&buf)
		if _, err := w.Write(raw); err != nil {
			t.Fatalf("brotli write: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("brotli close: %v", err)
		}
	case "zstd":
		w, err := zstd.NewWriter(&buf)
		if err != nil {
			t.Fatalf("zstd new: %v", err)
		}
		if _, err := w.Write(raw); err != nil {
			t.Fatalf("zstd write: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("zstd close: %v", err)
		}
	default:
		t.Fatalf("unknown test encoding %q", encoding)
	}
	return buf.Bytes()
}

func TestDecompressionAllEncodings(t *testing.T) {
	payload := []byte(strings.Repeat("anansi-spider-tls-decompression-check-", 64))

	mux := http.NewServeMux()
	mux.HandleFunc("/gzip", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(compressBytes(t, "gzip", payload))
	})
	mux.HandleFunc("/deflate", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "deflate")
		_, _ = w.Write(compressBytes(t, "deflate", payload))
	})
	mux.HandleFunc("/deflate-raw", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "deflate")
		_, _ = w.Write(compressBytes(t, "deflate-raw", payload))
	})
	mux.HandleFunc("/br", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "br")
		_, _ = w.Write(compressBytes(t, "br", payload))
	})
	mux.HandleFunc("/zstd", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "zstd")
		_, _ = w.Write(compressBytes(t, "zstd", payload))
	})
	mux.HandleFunc("/multi", func(w http.ResponseWriter, r *http.Request) {
		// Applied gzip first, then brotli.
		w.Header().Set("Content-Encoding", "gzip, br")
		step1 := compressBytes(t, "gzip", payload)
		step2 := compressBytes(t, "br", step1)
		_, _ = w.Write(step2)
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	dl := NewDownloader(WithInsecureSkipVerify(true))
	defer dl.Close()

	for _, path := range []string{"/gzip", "/deflate", "/deflate-raw", "/br", "/zstd", "/multi"} {
		// Run twice to exercise decoder pool reuse.
		for iter := range 2 {
			resp, err := dl.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(srv.URL + path),
			})
			if err != nil {
				t.Fatalf("%s iter=%d: Download error: %v", path, iter, err)
			}
			if !bytes.Equal(resp.Body, payload) {
				t.Fatalf("%s iter=%d: body mismatch: got %d bytes, want %d", path, iter, len(resp.Body), len(payload))
			}
			if ce := resp.Headers.Get("Content-Encoding"); ce != "" {
				t.Fatalf("%s iter=%d: expected Content-Encoding stripped, got %q", path, iter, ce)
			}
		}
	}
}

func TestDecompressionBombMaxBodyBytesProtection(t *testing.T) {
	// 1 MiB of zeroes compresses to < 2 KiB in gzip/br/zstd.
	bombPayload := bytes.Repeat([]byte("A"), 1<<20)

	mux := http.NewServeMux()
	for _, enc := range []string{"gzip", "br", "zstd"} {
		compressed := compressBytes(t, enc, bombPayload)
		if len(compressed) > 4096 {
			t.Fatalf("%s bomb did not compress small enough: %d bytes", enc, len(compressed))
		}
		encName := enc
		mux.HandleFunc("/"+encName, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Encoding", encName)
			_, _ = w.Write(compressed)
		})
	}

	srv := httptest.NewTLSServer(mux)
	defer srv.Close()

	const limit int64 = 4096
	dlStrict := NewDownloader(
		WithInsecureSkipVerify(true),
		WithMaxBodyBytes(limit),
		WithTruncateOnMaxBody(false),
	)
	defer dlStrict.Close()

	dlTrunc := NewDownloader(
		WithInsecureSkipVerify(true),
		WithMaxBodyBytes(limit),
		WithTruncateOnMaxBody(true),
	)
	defer dlTrunc.Close()

	for _, enc := range []string{"gzip", "br", "zstd"} {
		t.Run("reject_"+enc, func(t *testing.T) {
			_, err := dlStrict.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(srv.URL + "/" + enc),
			})
			if !errors.Is(err, anansi.ErrBodyTooLarge) {
				t.Fatalf("expected ErrBodyTooLarge for %s bomb, got %v", enc, err)
			}
			var tooLarge *anansi.BodyTooLargeError
			if !errors.As(err, &tooLarge) || tooLarge.Limit != limit {
				t.Fatalf("expected *BodyTooLargeError with Limit=%d, got %v", limit, err)
			}
		})

		t.Run("truncate_"+enc, func(t *testing.T) {
			resp, err := dlTrunc.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(srv.URL + "/" + enc),
			})
			if err != nil {
				t.Fatalf("truncate %s error: %v", enc, err)
			}
			if int64(len(resp.Body)) != limit {
				t.Fatalf("truncate %s body len=%d, want %d", enc, len(resp.Body), limit)
			}
		})
	}
}

func TestBodylessAndZeroByteChunkedCompressedResponses(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/head", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", "12345")
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/204", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "br")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/304", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "zstd")
		w.WriteHeader(http.StatusNotModified)
	})
	mux.HandleFunc("/empty-cl0", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusOK)
	})
	for _, enc := range []string{"gzip", "deflate", "br", "zstd"} {
		encName := enc
		mux.HandleFunc("/chunked-empty-"+encName, func(w http.ResponseWriter, r *http.Request) {
			// Force chunked transfer with unknown ContentLength (-1) and 0 body bytes.
			w.Header().Set("Content-Encoding", encName)
			w.WriteHeader(http.StatusOK)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
		})
	}

	srv := httptest.NewTLSServer(mux)
	defer srv.Close()

	dl := NewDownloader(WithInsecureSkipVerify(true))
	defer dl.Close()

	cases := []struct {
		name       string
		method     string
		path       string
		wantStatus int
	}{
		{"HEAD_gzip", http.MethodHead, "/head", http.StatusOK},
		{"204_br", http.MethodGet, "/204", http.StatusNoContent},
		{"304_zstd", http.MethodGet, "/304", http.StatusNotModified},
		{"CL0_gzip", http.MethodGet, "/empty-cl0", http.StatusOK},
		{"chunked_0byte_gzip", http.MethodGet, "/chunked-empty-gzip", http.StatusOK},
		{"chunked_0byte_deflate", http.MethodGet, "/chunked-empty-deflate", http.StatusOK},
		{"chunked_0byte_br", http.MethodGet, "/chunked-empty-br", http.StatusOK},
		{"chunked_0byte_zstd", http.MethodGet, "/chunked-empty-zstd", http.StatusOK},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := anansi.NewRequest(srv.URL+tc.path, anansi.WithMethod(tc.method))
			resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
			if err != nil {
				t.Fatalf("%s: unexpected error: %v", tc.name, err)
			}
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("%s: status=%d, want %d", tc.name, resp.StatusCode, tc.wantStatus)
			}
			if len(resp.Body) != 0 {
				t.Fatalf("%s: expected empty body, got %d bytes", tc.name, len(resp.Body))
			}
		})
	}
}

func TestBodyStreamModeAndCloseCleanup(t *testing.T) {
	payload := []byte(strings.Repeat("streaming-chunk-data-", 128))

	mux := http.NewServeMux()
	mux.HandleFunc("/stream-zstd", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "zstd")
		_, _ = w.Write(compressBytes(t, "zstd", payload))
	})
	mux.HandleFunc("/stream-plain", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	})

	srv := httptest.NewTLSServer(mux)
	defer srv.Close()

	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithRequestTimeout(10*time.Second),
	)
	defer dl.Close()

	for _, path := range []string{"/stream-zstd", "/stream-plain"} {
		req := anansi.NewRequest(srv.URL+path, anansi.WithBodyMode(anansi.BodyStream))
		resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
		if err != nil {
			t.Fatalf("%s: Download error: %v", path, err)
		}
		if len(resp.Body) != 0 {
			t.Fatalf("%s: expected nil/empty buffered Body in BodyStream mode", path)
		}
		if resp.BodyStream == nil {
			t.Fatalf("%s: expected non-nil BodyStream", path)
		}
		got, err := io.ReadAll(resp.BodyStream)
		if err != nil {
			t.Fatalf("%s: ReadAll BodyStream: %v", path, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("%s: stream payload mismatch: got %d bytes, want %d", path, len(got), len(payload))
		}
		// Calling Close multiple times must be safe and cancel per-request timeout.
		if err := resp.Close(); err != nil {
			t.Fatalf("%s: first Close error: %v", path, err)
		}
		if err := resp.Close(); err != nil {
			t.Fatalf("%s: second Close error: %v", path, err)
		}
	}

	// Verify streamBodyCloser cancels its context on Close().
	var canceled atomic.Bool
	rawBody := io.NopCloser(strings.NewReader("hello"))
	s := &streamBodyCloser{
		reader:  rawBody,
		rawBody: rawBody,
		cancel:  func() { canceled.Store(true) },
	}
	if err := s.Close(); err != nil {
		t.Fatalf("streamBodyCloser.Close error: %v", err)
	}
	if !canceled.Load() {
		t.Fatal("streamBodyCloser.Close did not invoke cancel func")
	}
}

func TestRawDeflateWithWarmZlibPool(t *testing.T) {
	zlibPayload := []byte(strings.Repeat("rfc1950-zlib-deflate-", 64))
	rawPayload := []byte(strings.Repeat("rfc1951-raw-deflate-", 64))

	zlibBytes := compressBytes(t, "deflate", zlibPayload)
	rawBytes := compressBytes(t, "deflate-raw", rawPayload)

	// 1. Warm zlibReaderPool with a valid RFC 1950 zlib stream.
	r, closeDec, decoded, err := openDecodedStream(
		http.MethodGet,
		http.StatusOK,
		int64(len(zlibBytes)),
		false,
		http.Header{"Content-Encoding": {"deflate"}},
		io.NopCloser(bytes.NewReader(zlibBytes)),
	)
	if err != nil || !decoded {
		t.Fatalf("warm zlib open failed: decoded=%v err=%v", decoded, err)
	}
	got, err := io.ReadAll(r)
	if err != nil || !bytes.Equal(got, zlibPayload) {
		t.Fatalf("warm zlib read mismatch: err=%v len=%d", err, len(got))
	}
	if err := closeDec(); err != nil {
		t.Fatalf("warm zlib closeDec: %v", err)
	}
	// Verify closeDec is idempotent (sync.Once guarded).
	if err := closeDec(); err != nil {
		t.Fatalf("second closeDec: %v", err)
	}

	// 2. Now concurrently decode raw RFC 1951 deflate and zlib RFC 1950 deflate
	// while zlibReaderPool is warm. Prior bug returned an errored zlib.Reader
	// still pointing at hdr back into zlibReaderPool.
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for i := range 32 {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			isRaw := n%2 == 0
			wire := zlibBytes
			want := zlibPayload
			if isRaw {
				wire = rawBytes
				want = rawPayload
			}
			for range 10 {
				rd, closer, dec, openErr := openDecodedStream(
					http.MethodGet,
					http.StatusOK,
					int64(len(wire)),
					false,
					http.Header{"Content-Encoding": {"deflate"}},
					io.NopCloser(bytes.NewReader(wire)),
				)
				if openErr != nil || !dec {
					errCh <- errors.New("openDecodedStream failed")
					return
				}
				body, readErr := io.ReadAll(rd)
				if closer != nil {
					_ = closer()
					_ = closer()
				}
				if readErr != nil {
					errCh <- readErr
					return
				}
				if !bytes.Equal(body, want) {
					errCh <- errors.New("deflate payload mismatch")
					return
				}
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestStreamBodyCloserPostCloseReadAllEncodings(t *testing.T) {
	payload := []byte(strings.Repeat("post-close-read-safety-check-", 64))

	encodings := []struct {
		name     string
		header   string
		compress string
	}{
		{"br", "br", "br"},
		{"gzip", "gzip", "gzip"},
		{"zstd", "zstd", "zstd"},
		{"deflate_zlib", "deflate", "deflate"},
		{"deflate_raw", "deflate", "deflate-raw"},
		{"plain", "", ""},
	}

	for _, tc := range encodings {
		t.Run(tc.name, func(t *testing.T) {
			wire := payload
			hdrs := http.Header{}
			if tc.compress != "" {
				wire = compressBytes(t, tc.compress, payload)
				hdrs.Set("Content-Encoding", tc.header)
			}

			rawBody := io.NopCloser(bytes.NewReader(wire))
			reader, closeDec, _, err := openDecodedStream(
				http.MethodGet,
				http.StatusOK,
				int64(len(wire)),
				false,
				hdrs,
				rawBody,
			)
			if err != nil {
				t.Fatalf("openDecodedStream(%s): %v", tc.name, err)
			}

			var released atomic.Int32
			stream := &streamBodyCloser{
				reader:        reader,
				closeDecoders: closeDec,
				rawBody:       rawBody,
				releaseClient: func() { released.Add(1) },
			}

			// Read partial prefix so decoder is actively mid-stream.
			var chunk [16]byte
			n, err := stream.Read(chunk[:])
			if err != nil || n == 0 {
				t.Fatalf("%s initial read: n=%d err=%v", tc.name, n, err)
			}

			if err := stream.Close(); err != nil {
				t.Fatalf("%s Close: %v", tc.name, err)
			}
			// Calling Close a second time must be idempotent and not double-release.
			if err := stream.Close(); err != nil {
				t.Fatalf("%s second Close: %v", tc.name, err)
			}
			if released.Load() != 1 {
				t.Fatalf("%s releaseClient called %d times, want 1", tc.name, released.Load())
			}

			// Post-Close Read MUST return http.ErrBodyReadAfterClose without panicking.
			n, err = stream.Read(chunk[:])
			if n != 0 || !errors.Is(err, http.ErrBodyReadAfterClose) {
				t.Fatalf("%s post-Close Read = (%d, %v), want (0, http.ErrBodyReadAfterClose)", tc.name, n, err)
			}
		})
	}
}

func TestStreamBodyCloserConcurrentReadAndCloseStress(t *testing.T) {
	payload := []byte(strings.Repeat("concurrent-stream-read-close-stress-data-", 512))

	encodings := []struct {
		name     string
		header   string
		compress string
	}{
		{"br", "br", "br"},
		{"gzip", "gzip", "gzip"},
		{"zstd", "zstd", "zstd"},
		{"deflate", "deflate", "deflate"},
		{"deflate_raw", "deflate", "deflate-raw"},
	}

	for _, tc := range encodings {
		t.Run(tc.name, func(t *testing.T) {
			wire := compressBytes(t, tc.compress, payload)

			for range 20 {
				pr, pw := io.Pipe()
				// Write first chunk asynchronously so openDecodedStream's 1-2 byte
				// peek succeeds and subsequent Reads may block until Close unblocks them.
				writerDone := make(chan struct{})
				go func() {
					defer close(writerDone)
					defer pw.Close()
					mid := len(wire) / 2
					if mid < 32 && len(wire) >= 32 {
						mid = 32
					}
					if _, err := pw.Write(wire[:mid]); err != nil {
						return
					}
					// Small yield so concurrent Close races with an active/blocked Read.
					time.Sleep(time.Millisecond)
					_, _ = pw.Write(wire[mid:])
				}()

				hdrs := http.Header{"Content-Encoding": {tc.header}}
				reader, closeDec, _, err := openDecodedStream(
					http.MethodGet,
					http.StatusOK,
					-1,
					false,
					hdrs,
					pr,
				)
				if err != nil {
					_ = pr.Close()
					<-writerDone
					t.Fatalf("%s openDecodedStream: %v", tc.name, err)
				}

				var released atomic.Int32
				stream := &streamBodyCloser{
					reader:        reader,
					closeDecoders: closeDec,
					rawBody:       pr,
					releaseClient: func() { released.Add(1) },
				}

				var wg sync.WaitGroup
				wg.Add(3)
				go func() {
					defer wg.Done()
					buf := make([]byte, 64)
					for {
						_, rerr := stream.Read(buf)
						if rerr != nil {
							return
						}
					}
				}()
				go func() {
					defer wg.Done()
					_ = stream.Close()
				}()
				go func() {
					defer wg.Done()
					_ = stream.Close()
				}()

				wg.Wait()
				<-writerDone

				if released.Load() != 1 {
					t.Fatalf("%s releaseClient called %d times, want 1", tc.name, released.Load())
				}
				var tail [8]byte
				if _, rerr := stream.Read(tail[:]); !errors.Is(rerr, http.ErrBodyReadAfterClose) {
					t.Fatalf("%s read after concurrent Close: got %v, want http.ErrBodyReadAfterClose", tc.name, rerr)
				}
			}
		})
	}
}
