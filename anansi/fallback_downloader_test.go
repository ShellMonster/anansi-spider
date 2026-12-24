package anansi_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type mockFallbackDownloader struct {
	fn     func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error)
	closed atomic.Int32
	calls  atomic.Int32
}

func (s *mockFallbackDownloader) Download(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
	s.calls.Add(1)
	return s.fn(ctx, attempt)
}

func (s *mockFallbackDownloader) Close() error {
	s.closed.Add(1)
	return nil
}

type fallbackTrackingReadCloser struct {
	r      io.Reader
	closed atomic.Int32
}

func (t *fallbackTrackingReadCloser) Read(p []byte) (int, error) { return t.r.Read(p) }
func (t *fallbackTrackingReadCloser) Close() error {
	t.closed.Add(1)
	return nil
}

func TestNewFallbackDownloaderValidation(t *testing.T) {
	if _, err := anansi.NewFallbackDownloader(nil); err == nil {
		t.Fatal("expected error for empty downloaders slice")
	}
	if _, err := anansi.NewFallbackDownloader([]anansi.Downloader{}); err == nil {
		t.Fatal("expected error for zero-length downloaders slice")
	}
	okDL := &mockFallbackDownloader{fn: func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
		return &anansi.Response{StatusCode: 200}, nil
	}}
	if _, err := anansi.NewFallbackDownloader([]anansi.Downloader{okDL, nil}); err == nil {
		t.Fatal("expected error when a downloader entry is nil")
	}
}

func TestFallbackDownloaderDefaultErrorHandling(t *testing.T) {
	t.Run("FallsBackOnTransientError", func(t *testing.T) {
		primary := &mockFallbackDownloader{fn: func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
			return nil, errors.New("connection reset by peer")
		}}
		secondary := &mockFallbackDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{Request: a.Request, StatusCode: 200, Body: []byte("ok-fallback")}, nil
		}}

		fd, err := anansi.NewFallbackDownloader([]anansi.Downloader{primary, secondary})
		if err != nil {
			t.Fatalf("NewFallbackDownloader failed: %v", err)
		}
		defer fd.Close()

		resp, err := fd.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/item"),
		})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		if resp.Text() != "ok-fallback" {
			t.Fatalf("body = %q, want %q", resp.Text(), "ok-fallback")
		}
		if primary.calls.Load() != 1 || secondary.calls.Load() != 1 {
			t.Fatalf("calls = (%d, %d), want (1, 1)", primary.calls.Load(), secondary.calls.Load())
		}
	})

	nonFallbackErrors := []struct {
		name string
		err  error
	}{
		{"Canceled", context.Canceled},
		{"DeadlineExceeded", context.DeadlineExceeded},
		{"ErrDrop", anansi.ErrDrop},
		{"ErrBlockedAddress", anansi.ErrBlockedAddress},
		{"Fatal", anansi.Fatal(errors.New("permanent failure"))},
	}

	for _, tc := range nonFallbackErrors {
		t.Run("DoesNotFallbackOn_"+tc.name, func(t *testing.T) {
			primary := &mockFallbackDownloader{fn: func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
				return nil, tc.err
			}}
			secondary := &mockFallbackDownloader{fn: func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{StatusCode: 200}, nil
			}}

			fd, err := anansi.NewFallbackDownloader([]anansi.Downloader{primary, secondary})
			if err != nil {
				t.Fatalf("NewFallbackDownloader failed: %v", err)
			}
			_, err = fd.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest("https://example.com/item"),
			})
			if !errors.Is(err, tc.err) {
				t.Fatalf("err = %v, want %v", err, tc.err)
			}
			if secondary.calls.Load() != 0 {
				t.Fatalf("secondary called %d times, want 0", secondary.calls.Load())
			}
		})
	}
}

func TestFallbackDownloaderStatusFallbackClosesDiscardedResponseAndIsolatesHeaders(t *testing.T) {
	discardedStream := &fallbackTrackingReadCloser{r: strings.NewReader("cloudflare challenge")}

	primary := &mockFallbackDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
		// Mutate headers to verify fallback receives a clean clone.
		if a.Request.Headers == nil {
			a.Request.Headers = make(http.Header)
		}
		a.Request.Headers.Set("X-Mutated-By-Primary", "leaked")
		a.Request.Headers.Set("X-Orig", "overwritten")
		return &anansi.Response{
			Request:    a.Request,
			StatusCode: http.StatusForbidden,
			BodyStream: discardedStream,
		}, nil
	}}

	var secondarySawMutated, secondarySawOrig string
	secondary := &mockFallbackDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
		secondarySawMutated = a.Request.Headers.Get("X-Mutated-By-Primary")
		secondarySawOrig = a.Request.Headers.Get("X-Orig")
		return &anansi.Response{
			Request:    a.Request,
			StatusCode: http.StatusOK,
			Body:       []byte("rendered-ok"),
		}, nil
	}}

	fd, err := anansi.NewFallbackDownloader(
		[]anansi.Downloader{primary, secondary},
		anansi.WithFallbackWhen(func(req *anansi.Request, resp *anansi.Response, err error) bool {
			return anansi.DefaultShouldFallback(req, resp, err) || (resp != nil && resp.StatusCode == http.StatusForbidden)
		}),
	)
	if err != nil {
		t.Fatalf("NewFallbackDownloader failed: %v", err)
	}

	req := anansi.NewRequest("https://example.com/protected", anansi.WithHeader("X-Orig", "initial"))
	resp, err := fd.Download(context.Background(), &anansi.Attempt{Request: req})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK || resp.Text() != "rendered-ok" {
		t.Fatalf("unexpected response: status=%d body=%q", resp.StatusCode, resp.Text())
	}
	if discardedStream.closed.Load() != 1 {
		t.Fatalf("discarded primary response stream Close() count = %d, want 1", discardedStream.closed.Load())
	}
	if secondarySawMutated != "" {
		t.Fatalf("primary header mutation leaked into fallback: X-Mutated-By-Primary=%q", secondarySawMutated)
	}
	if secondarySawOrig != "initial" {
		t.Fatalf("secondary saw X-Orig=%q, want %q", secondarySawOrig, "initial")
	}
	if req.Headers.Get("X-Orig") != "initial" || req.Headers.Get("X-Mutated-By-Primary") != "" {
		t.Fatalf("caller Request.Headers was mutated: %v", req.Headers)
	}
}

func TestFallbackDownloaderIdempotencyGuard(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		t.Run("DefaultBlocks_"+method, func(t *testing.T) {
			primary := &mockFallbackDownloader{fn: func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
				return nil, errors.New("network blip")
			}}
			secondary := &mockFallbackDownloader{fn: func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{StatusCode: 200}, nil
			}}

			fd, err := anansi.NewFallbackDownloader([]anansi.Downloader{primary, secondary})
			if err != nil {
				t.Fatalf("NewFallbackDownloader failed: %v", err)
			}
			_, err = fd.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest("https://example.com/mutate", anansi.WithMethod(method)),
			})
			if err == nil {
				t.Fatalf("expected primary error for %s", method)
			}
			if secondary.calls.Load() != 0 {
				t.Fatalf("secondary called %d times for %s, want 0", secondary.calls.Load(), method)
			}
		})
	}

	t.Run("OptInAllowsNonIdempotent", func(t *testing.T) {
		primary := &mockFallbackDownloader{fn: func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
			return nil, errors.New("network blip")
		}}
		secondary := &mockFallbackDownloader{fn: func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{StatusCode: 201, Body: []byte("created")}, nil
		}}

		fd, err := anansi.NewFallbackDownloader(
			[]anansi.Downloader{primary, secondary},
			anansi.WithFallbackNonIdempotent(true),
		)
		if err != nil {
			t.Fatalf("NewFallbackDownloader failed: %v", err)
		}
		resp, err := fd.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://example.com/mutate", anansi.WithMethod(http.MethodPost)),
		})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		if resp.StatusCode != 201 || secondary.calls.Load() != 1 {
			t.Fatalf("unexpected fallback result: status=%d calls=%d", resp.StatusCode, secondary.calls.Load())
		}
	})
}

func TestFallbackDownloaderRespectsContextBeforeNextStep(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	primary := &mockFallbackDownloader{fn: func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
		cancel()
		return nil, errors.New("transient failure just before cancel")
	}}
	secondary := &mockFallbackDownloader{fn: func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
		return &anansi.Response{StatusCode: 200}, nil
	}}

	fd, err := anansi.NewFallbackDownloader([]anansi.Downloader{primary, secondary})
	if err != nil {
		t.Fatalf("NewFallbackDownloader failed: %v", err)
	}
	_, err = fd.Download(ctx, &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/cancel"),
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if secondary.calls.Load() != 0 {
		t.Fatalf("secondary called %d times after cancel, want 0", secondary.calls.Load())
	}
}

func TestFallbackDownloaderCloseOwnership(t *testing.T) {
	t.Run("DefaultDoesNotCloseUnderlying", func(t *testing.T) {
		d1 := &mockFallbackDownloader{}
		d2 := &mockFallbackDownloader{}
		fd, err := anansi.NewFallbackDownloader([]anansi.Downloader{d1, d2})
		if err != nil {
			t.Fatalf("NewFallbackDownloader failed: %v", err)
		}
		if err := fd.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		if d1.closed.Load() != 0 || d2.closed.Load() != 0 {
			t.Fatalf("expected underlying downloaders untouched, got closes (%d, %d)", d1.closed.Load(), d2.closed.Load())
		}
	})

	t.Run("WithCloseFallbacksClosesOnce", func(t *testing.T) {
		d1 := &mockFallbackDownloader{}
		d2 := &mockFallbackDownloader{}
		fd, err := anansi.NewFallbackDownloader([]anansi.Downloader{d1, d2}, anansi.WithCloseFallbacks(true))
		if err != nil {
			t.Fatalf("NewFallbackDownloader failed: %v", err)
		}
		_ = fd.Close()
		_ = fd.Close()
		if d1.closed.Load() != 1 || d2.closed.Load() != 1 {
			t.Fatalf("expected each underlying downloader closed once, got (%d, %d)", d1.closed.Load(), d2.closed.Load())
		}
	})
}
