package anansi_test

import (
	"context"
	"errors"
	"iter"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestBeforeRequestAndHeaderMiddlewares(t *testing.T) {
	t.Run("BeforeRequestMutatesAndShortCircuits", func(t *testing.T) {
		var calls atomic.Int32
		base := func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			calls.Add(1)
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
			}, nil
		}

		mw := anansi.BeforeRequest(func(_ context.Context, req *anansi.Request) error {
			if req.Headers == nil {
				req.Headers = make(http.Header)
			}
			req.Headers.Set("X-Signed", "sig-1")
			return nil
		})
		fn := anansi.Chain(base, mw)

		req := anansi.NewRequest("https://example.com/item")
		resp, err := fn(context.Background(), &anansi.Attempt{Request: req})
		if err != nil {
			t.Fatalf("BeforeRequest err = %v", err)
		}
		if got := resp.Request.Headers.Get("X-Signed"); got != "sig-1" {
			t.Fatalf("X-Signed = %q, want sig-1", got)
		}

		sentinel := errors.New("sign failed")
		failFn := anansi.Chain(base, anansi.BeforeRequest(func(_ context.Context, _ *anansi.Request) error {
			return sentinel
		}))
		_, err = failFn(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://example.com/item")})
		if !errors.Is(err, sentinel) {
			t.Fatalf("expected sentinel err, got %v", err)
		}
		if calls.Load() != 1 {
			t.Fatalf("base calls = %d, want 1 (short-circuited on error)", calls.Load())
		}
	})

	t.Run("DefaultHeadersMiddlewareClonesAndPreservesExisting", func(t *testing.T) {
		src := http.Header{
			"X-Default": []string{"v1"},
			"X-Keep":    []string{"fallback"},
		}
		mw := anansi.DefaultHeadersMiddleware(src)
		// Mutating caller's map after construction must not affect middleware.
		src.Set("X-Default", "mutated")

		fn := anansi.Chain(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
		}, mw)

		req := anansi.NewRequest("https://example.com", anansi.WithHeader("X-Keep", "caller"))
		resp, err := fn(context.Background(), &anansi.Attempt{Request: req})
		if err != nil {
			t.Fatalf("err = %v", err)
		}
		if got := resp.Request.Headers.Get("X-Default"); got != "v1" {
			t.Fatalf("X-Default = %q, want v1", got)
		}
		if got := resp.Request.Headers.Get("X-Keep"); got != "caller" {
			t.Fatalf("X-Keep = %q, want caller", got)
		}
	})

	t.Run("SetHeadersMiddlewareOverwritesAndClones", func(t *testing.T) {
		src := http.Header{"X-Override": []string{"forced"}}
		mw := anansi.SetHeadersMiddleware(src)
		src.Set("X-Override", "mutated")

		fn := anansi.Chain(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
		}, mw)

		req := anansi.NewRequest("https://example.com", anansi.WithHeader("X-Override", "original"))
		resp, err := fn(context.Background(), &anansi.Attempt{Request: req})
		if err != nil {
			t.Fatalf("err = %v", err)
		}
		if got := resp.Request.Headers.Get("X-Override"); got != "forced" {
			t.Fatalf("X-Override = %q, want forced", got)
		}
	})

	t.Run("HeaderFuncMiddlewareDynamicAndError", func(t *testing.T) {
		var seq atomic.Int32
		mw := anansi.HeaderFuncMiddleware(func(_ context.Context, req *anansi.Request) (http.Header, error) {
			if req.URL == "https://example.com/fail" {
				return nil, errors.New("token unavailable")
			}
			n := seq.Add(1)
			return http.Header{"X-Token": []string{"tok-" + string(rune('0'+n))}}, nil
		})
		fn := anansi.Chain(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
		}, mw)

		resp, err := fn(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://example.com/ok")})
		if err != nil {
			t.Fatalf("err = %v", err)
		}
		if got := resp.Request.Headers.Get("X-Token"); got != "tok-1" {
			t.Fatalf("X-Token = %q, want tok-1", got)
		}

		if _, err := fn(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://example.com/fail")}); err == nil {
			t.Fatal("expected error from HeaderFuncMiddleware")
		}
	})
}

type modifierSpider struct {
	reqs       []*anansi.Request
	modifyFn   func(ctx context.Context, req *anansi.Request) error
	onResponse func(resp *anansi.Response)
}

func (s *modifierSpider) Name() string { return "modifier-spider" }

func (s *modifierSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		for _, r := range s.reqs {
			if !yield(r, nil) {
				return
			}
		}
	}
}

func (s *modifierSpider) Register(r *anansi.Router) {
	r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
		if s.onResponse != nil {
			s.onResponse(resp)
		}
		return nil
	})
}

func (s *modifierSpider) ModifyRequest(ctx context.Context, req *anansi.Request) error {
	return s.modifyFn(ctx, req)
}

type funcDownloader struct {
	fn func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error)
}

func (d funcDownloader) Download(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
	return d.fn(ctx, attempt)
}

func (d funcDownloader) Close() error { return nil }

func TestEngineSpiderRequestModifier(t *testing.T) {
	t.Run("MutatesHeadersAndPreservesIdentityInvariants", func(t *testing.T) {
		var seenHeader string
		var seenID, seenRootTaskID string
		origReq := anansi.NewRequest("https://example.com/a", anansi.WithID("req-fixed-id"), anansi.WithRootTaskID("task-42"))

		spider := &modifierSpider{
			reqs: []*anansi.Request{origReq},
			modifyFn: func(_ context.Context, req *anansi.Request) error {
				if req.Headers == nil {
					req.Headers = make(http.Header)
				}
				req.Headers.Set("X-Modified", "yes")
				// Attempt to clobber Engine-owned identity fields: must be restored.
				req.ID = "tampered-id"
				req.RootTaskID = "tampered-root"
				return nil
			},
			onResponse: func(resp *anansi.Response) {
				seenHeader = resp.Request.Headers.Get("X-Modified")
				seenID = resp.Request.ID
				seenRootTaskID = resp.Request.RootTaskID
			},
		}

		dl := funcDownloader{fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
			}, nil
		}}

		eng := anansi.NewEngine(
			anansi.WithDownloader(dl),
			anansi.WithConcurrency(1),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		defer eng.Close()

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run err = %v", err)
		}
		if seenHeader != "yes" {
			t.Fatalf("X-Modified = %q, want yes", seenHeader)
		}
		if seenID != "req-fixed-id" {
			t.Fatalf("ID = %q, want req-fixed-id", seenID)
		}
		if seenRootTaskID != "task-42" {
			t.Fatalf("RootTaskID = %q, want task-42", seenRootTaskID)
		}
	})

	t.Run("DropAndRetryableErrorsRoutedProperly", func(t *testing.T) {
		var dlCalls atomic.Int32
		var retryAttempts atomic.Int32

		dropReq := anansi.NewRequest("https://example.com/drop")
		retryReq := anansi.NewRequest("https://example.com/retry", anansi.WithMaxRetries(2))

		spider := &modifierSpider{
			reqs: []*anansi.Request{dropReq, retryReq},
			modifyFn: func(_ context.Context, req *anansi.Request) error {
				if req.URL == "https://example.com/drop" {
					return anansi.ErrDrop
				}
				if retryAttempts.Add(1) == 1 {
					return errors.New("temporary signer outage")
				}
				if req.Headers == nil {
					req.Headers = make(http.Header)
				}
				req.Headers.Set("X-Retry-Signed", "ok")
				return nil
			},
		}

		var gotHeader string
		dl := funcDownloader{fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			dlCalls.Add(1)
			gotHeader = attempt.Request.Headers.Get("X-Retry-Signed")
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
			}, nil
		}}

		dlq := anansi.NewMemoryDeadLetterSink(10)
		eng := anansi.NewEngine(
			anansi.WithDownloader(dl),
			anansi.WithDeadLetterSink(dlq),
			anansi.WithConcurrency(1),
			anansi.WithRetryBackoff(1*time.Millisecond),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		defer eng.Close()

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run err = %v", err)
		}
		if dlCalls.Load() != 1 {
			t.Fatalf("downloader calls = %d, want 1 (dropped skipped, retried succeeded on 2nd attempt)", dlCalls.Load())
		}
		if retryAttempts.Load() != 2 {
			t.Fatalf("retry attempts = %d, want 2", retryAttempts.Load())
		}
		if gotHeader != "ok" {
			t.Fatalf("X-Retry-Signed = %q, want ok", gotHeader)
		}
		if dlq.Len() != 0 {
			t.Fatalf("dead letters = %d, want 0", dlq.Len())
		}
	})

	t.Run("RunsInScopeFetchAndBlocksMetadataForgery", func(t *testing.T) {
		bvKey := anansi.NewMetaKey[int64]("_anansi_batch_version")
		var mainSeenHeader, subSeenHeader string
		var mainRootID, subRootID string
		var mainHasBV, subHasBV bool

		spider := &modifierSpider{
			reqs: []*anansi.Request{anansi.NewRequest("https://example.com/main")},
			modifyFn: func(_ context.Context, req *anansi.Request) error {
				if req.Headers == nil {
					req.Headers = make(http.Header)
				}
				req.Headers.Set("X-Sub-Signed", "true")
				// Attempt to forge task metadata on non-task requests: must be cleared.
				req.RootTaskID = "forged-task"
				_ = req.SetMeta(bvKey, int64(999))
				return nil
			},
		}
		var subFetchResp *anansi.Response
		var subFetchErr error

		dl := funcDownloader{fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			if attempt.Request.URL == "https://example.com/main" {
				mainSeenHeader = attempt.Request.Headers.Get("X-Sub-Signed")
				mainRootID = attempt.Request.RootTaskID
				_, mainHasBV = attempt.Request.Meta(bvKey)
			} else {
				subSeenHeader = attempt.Request.Headers.Get("X-Sub-Signed")
				subRootID = attempt.Request.RootTaskID
				_, subHasBV = attempt.Request.Meta(bvKey)
			}
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
			}, nil
		}}

		spiderWrapper := &scopeFetchModifierSpider{
			modifierSpider: spider,
			onHandler: func(ctx context.Context, scope *anansi.Scope, _ *anansi.Response) error {
				subFetchResp, subFetchErr = scope.Fetch(ctx, anansi.NewRequest("https://example.com/sub"))
				return nil
			},
		}

		eng := anansi.NewEngine(
			anansi.WithDownloader(dl),
			anansi.WithConcurrency(1),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		defer eng.Close()

		if err := eng.Run(context.Background(), spiderWrapper); err != nil {
			t.Fatalf("Engine.Run err = %v", err)
		}
		if subFetchErr != nil || subFetchResp == nil || subFetchResp.StatusCode != http.StatusOK {
			t.Fatalf("Scope.Fetch = (%v, %v), want 200 nil", subFetchResp, subFetchErr)
		}
		if mainSeenHeader != "true" || subSeenHeader != "true" {
			t.Fatalf("X-Sub-Signed main=%q sub=%q, want both true", mainSeenHeader, subSeenHeader)
		}
		if mainRootID != "" || subRootID != "" {
			t.Fatalf("forged RootTaskID leaked: main=%q sub=%q, want empty", mainRootID, subRootID)
		}
		if mainHasBV || subHasBV {
			t.Fatalf("forged _anansi_batch_version leaked: main=%v sub=%v, want false", mainHasBV, subHasBV)
		}
	})
}

type scopeFetchModifierSpider struct {
	*modifierSpider
	onHandler func(ctx context.Context, scope *anansi.Scope, resp *anansi.Response) error
}

func (s *scopeFetchModifierSpider) Register(r *anansi.Router) {
	r.Default(func(ctx context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		return s.onHandler(ctx, scope, resp)
	})
}
