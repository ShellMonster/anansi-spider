package anansi_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type testItem struct {
	ID    int64  `json:"id"`
	Title string `json:"title"`
}

func (testItem) TableName() string { return "test_items" }

type recordingSink struct {
	emittedReqs   []*anansi.Request
	emittedOps    []anansi.WriteOp
	emittedItems  []any
	emittedCols   [][]string
	fetchedReqs   []*anansi.Request
	afterItems    []func(context.Context) error
	afterRequests []func(context.Context) error
	fetchResp     *anansi.Response
	fetchErr      error
}

func (s *recordingSink) EmitRequest(req *anansi.Request) error {
	s.emittedReqs = append(s.emittedReqs, req)
	return nil
}

func (s *recordingSink) EmitItem(op anansi.WriteOp, item any, updateCols []string) error {
	s.emittedOps = append(s.emittedOps, op)
	s.emittedItems = append(s.emittedItems, item)
	s.emittedCols = append(s.emittedCols, slices.Clone(updateCols))
	return nil
}

func (s *recordingSink) Fetch(_ context.Context, req *anansi.Request) (*anansi.Response, error) {
	s.fetchedReqs = append(s.fetchedReqs, req)
	return s.fetchResp, s.fetchErr
}

func (s *recordingSink) AfterItems(fn func(context.Context) error) {
	s.afterItems = append(s.afterItems, fn)
}

func (s *recordingSink) AfterRequests(fn func(context.Context) error) {
	s.afterRequests = append(s.afterRequests, fn)
}

type trackingReadCloser struct {
	r      io.Reader
	closed int
}

func (t *trackingReadCloser) Read(p []byte) (int, error) { return t.r.Read(p) }
func (t *trackingReadCloser) Close() error {
	t.closed++
	return nil
}

func TestRequestNewAndGenericMeta(t *testing.T) {
	req := anansi.NewRequest(
		"https://example.com/items",
		anansi.WithMethod(http.MethodPost),
		anansi.WithHeader("X-Trace", "abc"),
		anansi.WithBody([]byte(`{"k":"v"}`)),
		anansi.WithPriority(5),
		anansi.WithBucketKey("example.com"),
		anansi.WithHandler("parse_detail"),
		anansi.WithMaxRetries(3),
		anansi.WithTimeout(10*time.Second),
		anansi.WithBodyMode(anansi.BodyBuffered),
		anansi.WithFilterRepeat(false),
		anansi.WithRender(true),
		anansi.WithRenderWait(2*time.Second),
		anansi.WithRootTaskID("task-42"),
	)

	if _, err := uuid.Parse(req.ID); err != nil {
		t.Fatalf("expected valid UUIDv7 Request.ID, got %q: %v", req.ID, err)
	}
	if req.Method != http.MethodPost || req.Priority != 5 || req.Handler != "parse_detail" {
		t.Fatalf("unexpected request options: %+v", req)
	}
	if req.FilterRepeat || !req.Render || req.RenderWait != 2*time.Second || req.RootTaskID != "task-42" {
		t.Fatalf("unexpected flags on request: %+v", req)
	}

	pageKey := anansi.NewMetaKey[int]("page")
	ctxKey := anansi.NewMetaKey[testItem]("seed_item")
	missingKey := anansi.NewMetaKey[string]("missing")
	wrongTypeKey := anansi.NewMetaKey[string]("page")

	if pageKey.Name() != "page" {
		t.Fatalf("expected meta key name 'page', got %q", pageKey.Name())
	}
	if err := req.SetMeta(pageKey, 7); err != nil {
		t.Fatalf("SetMeta(page) failed: %v", err)
	}
	if err := req.SetMeta(ctxKey, testItem{ID: 99, Title: "anansi"}); err != nil {
		t.Fatalf("SetMeta(seed_item) failed: %v", err)
	}

	gotPage, ok := req.Meta(pageKey)
	if !ok || gotPage != 7 {
		t.Fatalf("Meta(page) = (%d, %v), want (7, true)", gotPage, ok)
	}
	gotItem, ok := req.Meta(ctxKey)
	if !ok || gotItem != (testItem{ID: 99, Title: "anansi"}) {
		t.Fatalf("Meta(seed_item) = (%+v, %v), want ({99 anansi}, true)", gotItem, ok)
	}
	if _, ok := req.Meta(missingKey); ok {
		t.Fatal("expected missing meta key to return ok=false")
	}
	if _, ok := req.Meta(wrongTypeKey); ok {
		t.Fatal("expected mismatched meta type to return ok=false")
	}

	if err := req.SetMeta(anansi.NewMetaKey[int](""), 1); err == nil {
		t.Fatal("expected error for empty meta key name")
	}
	var nilReq *anansi.Request
	if err := nilReq.SetMeta(pageKey, 1); err == nil {
		t.Fatal("expected error setting meta on nil request")
	}
	if _, ok := nilReq.Meta(pageKey); ok {
		t.Fatal("expected ok=false reading meta from nil request")
	}
}

func TestRequestFingerprintCanonicalization(t *testing.T) {
	r1 := anansi.NewRequest("HTTPS://Example.COM:443/products?b=2&a=1&a=0#section-top")
	r2 := anansi.NewRequest("https://example.com/products?a=0&a=1&b=2#other")
	r3 := anansi.NewRequest("https://example.com/products?a=0&a=1&b=2", anansi.WithMethod(http.MethodPost))
	r4 := anansi.NewRequest("https://example.com/products?a=0&a=1&b=2", anansi.WithMethod(http.MethodPost), anansi.WithBody([]byte("payload")))
	r5 := anansi.NewRequest("http://EXAMPLE.COM:80")
	r6 := anansi.NewRequest("http://example.com/")
	r7 := anansi.NewRequest("https://example.com:8443/products?a=0&a=1&b=2")

	fp1, err := r1.Fingerprint()
	if err != nil {
		t.Fatalf("r1.Fingerprint() error: %v", err)
	}
	if !strings.HasPrefix(fp1, "fp1:") {
		t.Fatalf("expected fp1: prefix, got %q", fp1)
	}
	if len(fp1) != len("fp1:")+64 {
		t.Fatalf("expected 64-char sha256 hex digest after fp1:, got len=%d (%q)", len(fp1), fp1)
	}

	fp2, err := r2.Fingerprint()
	if err != nil {
		t.Fatalf("r2.Fingerprint() error: %v", err)
	}
	if fp1 != fp2 {
		t.Fatalf("canonical URLs must match: %q != %q", fp1, fp2)
	}

	fp3, err := r3.Fingerprint()
	if err != nil {
		t.Fatalf("r3.Fingerprint() error: %v", err)
	}
	if fp2 == fp3 {
		t.Fatal("different HTTP methods must produce different fingerprints")
	}

	fp4, err := r4.Fingerprint()
	if err != nil {
		t.Fatalf("r4.Fingerprint() error: %v", err)
	}
	if fp3 == fp4 {
		t.Fatal("different request bodies must produce different fingerprints")
	}

	fp5, err := r5.Fingerprint()
	if err != nil {
		t.Fatalf("r5.Fingerprint() error: %v", err)
	}
	fp6, err := r6.Fingerprint()
	if err != nil {
		t.Fatalf("r6.Fingerprint() error: %v", err)
	}
	if fp5 != fp6 {
		t.Fatalf("default port and empty path should normalize identically: %q != %q", fp5, fp6)
	}

	fp7, err := r7.Fingerprint()
	if err != nil {
		t.Fatalf("r7.Fingerprint() error: %v", err)
	}
	if fp2 == fp7 {
		t.Fatal("non-default port must produce distinct fingerprint")
	}

	// Empty method defaults to GET.
	bare := &anansi.Request{URL: "https://example.com/products?a=0&a=1&b=2"}
	fpBare, err := bare.Fingerprint()
	if err != nil {
		t.Fatalf("bare.Fingerprint() error: %v", err)
	}
	if fpBare != fp2 {
		t.Fatalf("empty method should default to GET: %q != %q", fpBare, fp2)
	}

	if _, err := (&anansi.Request{}).Fingerprint(); err == nil {
		t.Fatal("expected error for empty URL")
	}
	var nilReq *anansi.Request
	if _, err := nilReq.Fingerprint(); err == nil {
		t.Fatal("expected error for nil Request")
	}
}

func TestRequestCloneForAttemptIsolation(t *testing.T) {
	body := []byte("immutable-body")
	orig := anansi.NewRequest(
		"https://example.com/item",
		anansi.WithHeader("Authorization", "Bearer orig"),
		anansi.WithBody(body),
	)
	metaKey := anansi.NewMetaKey[string]("cursor")
	if err := orig.SetMeta(metaKey, "c1"); err != nil {
		t.Fatalf("SetMeta failed: %v", err)
	}

	clone := orig.CloneForAttempt()
	if clone == nil || clone == orig {
		t.Fatalf("expected distinct non-nil clone")
	}

	// Body MUST be shallow-copied (shared backing array).
	if unsafe.SliceData(clone.Body) != unsafe.SliceData(orig.Body) {
		t.Fatal("expected CloneForAttempt to shallow-copy immutable Body slice")
	}

	// Mutating clone Headers must not affect original.
	clone.Headers.Set("Authorization", "Bearer mutated")
	clone.Headers.Set("X-Retry", "1")
	if orig.Headers.Get("Authorization") != "Bearer orig" {
		t.Fatalf("original Header was mutated: %q", orig.Headers.Get("Authorization"))
	}
	if orig.Headers.Get("X-Retry") != "" {
		t.Fatal("original Headers gained clone key")
	}

	// Mutating clone RawMeta map and underlying byte slices must not affect original.
	clone.RawMeta["cursor"][0] = 'X'
	if err := clone.SetMeta(anansi.NewMetaKey[int]("attempt"), 2); err != nil {
		t.Fatalf("SetMeta on clone failed: %v", err)
	}
	gotCursor, ok := orig.Meta(metaKey)
	if !ok || gotCursor != "c1" {
		t.Fatalf("original meta was mutated: (%q, %v)", gotCursor, ok)
	}
	if _, ok := orig.Meta(anansi.NewMetaKey[int]("attempt")); ok {
		t.Fatal("original RawMeta gained clone key")
	}

	var nilReq *anansi.Request
	if nilReq.CloneForAttempt() != nil {
		t.Fatal("expected nil clone for nil Request")
	}
}

func TestWireEnvelopeRoundTrip(t *testing.T) {
	orig := anansi.NewRequest(
		"https://example.com/wire",
		anansi.WithHeader("Accept", "application/json"),
		anansi.WithHandler("list"),
		anansi.WithTimeout(15*time.Second),
		anansi.WithRender(true),
		anansi.WithRenderWait(2500*time.Millisecond),
	)
	if err := orig.SetMeta(anansi.NewMetaKey[int]("depth"), 3); err != nil {
		t.Fatalf("SetMeta failed: %v", err)
	}

	raw, err := anansi.MarshalWire(orig)
	if err != nil {
		t.Fatalf("MarshalWire failed: %v", err)
	}

	decoded, err := anansi.UnmarshalWire[*anansi.Request](raw)
	if err != nil {
		t.Fatalf("UnmarshalWire failed: %v", err)
	}
	if decoded.ID != orig.ID || decoded.URL != orig.URL || decoded.Handler != orig.Handler || decoded.Timeout != orig.Timeout || decoded.RenderWait != orig.RenderWait {
		t.Fatalf("decoded request mismatch: got %+v, want %+v", decoded, orig)
	}
	depth, ok := decoded.Meta(anansi.NewMetaKey[int]("depth"))
	if !ok || depth != 3 {
		t.Fatalf("decoded meta mismatch: got (%d, %v), want (3, true)", depth, ok)
	}

	if _, err := anansi.UnmarshalWire[*anansi.Request]([]byte(`{"v":999,"p":{}}`)); err == nil {
		t.Fatal("expected error for unsupported wire version")
	}
}

func TestResponseJSONAndHelpers(t *testing.T) {
	resp := &anansi.Response{
		StatusCode: http.StatusOK,
		Body:       []byte(`{"id":42,"title":"spider"}`),
	}

	if resp.Text() != `{"id":42,"title":"spider"}` {
		t.Fatalf("unexpected Text(): %q", resp.Text())
	}
	if string(resp.Bytes()) != resp.Text() {
		t.Fatalf("Bytes() mismatch")
	}

	got, err := resp.JSON[testItem]()
	if err != nil {
		t.Fatalf("Response.JSON failed: %v", err)
	}
	if got != (testItem{ID: 42, Title: "spider"}) {
		t.Fatalf("Response.JSON = %+v, want {42 spider}", got)
	}

	// Stream decoding + idempotent Close.
	rc := &trackingReadCloser{r: strings.NewReader(`{"id":7,"title":"streamed"}`)}
	streamResp := &anansi.Response{
		StatusCode: http.StatusOK,
		BodyStream: rc,
	}
	streamed, err := streamResp.JSON[testItem]()
	if err != nil {
		t.Fatalf("stream Response.JSON failed: %v", err)
	}
	if streamed != (testItem{ID: 7, Title: "streamed"}) {
		t.Fatalf("stream Response.JSON = %+v, want {7 streamed}", streamed)
	}
	if err := streamResp.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := streamResp.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
	if rc.closed != 1 {
		t.Fatalf("expected BodyStream closed once, got %d", rc.closed)
	}

	var nilResp *anansi.Response
	if _, err := nilResp.JSON[testItem](); err == nil {
		t.Fatal("expected error decoding nil Response")
	}
	if nilResp.Bytes() != nil || nilResp.Text() != "" || nilResp.Close() != nil {
		t.Fatal("nil Response helpers should be nil-safe")
	}
}

func TestRouterLookupAndRoutes(t *testing.T) {
	r := anansi.NewRouter()

	var called string
	defRoute := r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
		called = "default"
		return nil
	})
	listRoute := r.Handle("list", func(context.Context, *anansi.Scope, *anansi.Response) error {
		called = "list"
		return nil
	})
	detailRoute := r.Handle("detail", func(context.Context, *anansi.Scope, *anansi.Response) error {
		called = "detail"
		return nil
	})

	if defRoute.ID != anansi.DefaultHandler || listRoute.ID != "list" || detailRoute.ID != "detail" {
		t.Fatalf("unexpected route IDs: %v %v %v", defRoute, listRoute, detailRoute)
	}

	fn, ok := r.Lookup(anansi.DefaultHandler)
	if !ok {
		t.Fatal("expected default route to resolve")
	}
	_ = fn(context.Background(), nil, nil)
	if called != "default" {
		t.Fatalf("expected default handler, got %q", called)
	}

	fn, ok = r.Lookup("detail")
	if !ok {
		t.Fatal("expected detail route to resolve")
	}
	_ = fn(context.Background(), nil, nil)
	if called != "detail" {
		t.Fatalf("expected detail handler, got %q", called)
	}

	if _, ok := r.Lookup("nonexistent"); ok {
		t.Fatal("unknown named HandlerID must not fall back to default")
	}

	wantRoutes := []anansi.HandlerID{anansi.DefaultHandler, "detail", "list"}
	if got := r.Routes(); !slices.Equal(got, wantRoutes) {
		t.Fatalf("Routes() = %v, want %v", got, wantRoutes)
	}
}

func TestScopeGenericEmitAndHooks(t *testing.T) {
	parent := anansi.NewRequest("https://example.com/parent")
	child := anansi.NewRequest("https://example.com/child")
	subReq := anansi.NewRequest("https://example.com/sub")
	subResp := &anansi.Response{StatusCode: http.StatusOK, Body: []byte("ok")}

	sink := &recordingSink{fetchResp: subResp}
	scope := anansi.NewScope(parent, sink)

	if scope.Request() != parent {
		t.Fatal("Scope.Request() mismatch")
	}
	if err := scope.EmitRequest(child); err != nil {
		t.Fatalf("EmitRequest failed: %v", err)
	}
	if err := scope.EmitItem(testItem{ID: 1, Title: "saved"}); err != nil {
		t.Fatalf("EmitItem failed: %v", err)
	}
	if err := scope.EmitUpdateItem(testItem{ID: 1, Title: "updated"}, "title"); err != nil {
		t.Fatalf("EmitUpdateItem failed: %v", err)
	}
	gotResp, err := scope.Fetch(context.Background(), subReq)
	if err != nil || gotResp != subResp {
		t.Fatalf("Fetch = (%v, %v), want (%v, nil)", gotResp, err, subResp)
	}

	var hooksCalled []string
	scope.AfterItems(func(context.Context) error {
		hooksCalled = append(hooksCalled, "items")
		return nil
	})
	scope.AfterRequests(func(context.Context) error {
		hooksCalled = append(hooksCalled, "requests")
		return nil
	})

	if len(sink.emittedReqs) != 1 || sink.emittedReqs[0] != child {
		t.Fatalf("unexpected emitted requests: %+v", sink.emittedReqs)
	}
	if len(sink.emittedItems) != 2 {
		t.Fatalf("expected 2 emitted items, got %d", len(sink.emittedItems))
	}
	if sink.emittedOps[0] != anansi.OpSave || sink.emittedItems[0] != (testItem{ID: 1, Title: "saved"}) {
		t.Fatalf("unexpected save item: op=%v item=%+v", sink.emittedOps[0], sink.emittedItems[0])
	}
	if sink.emittedOps[1] != anansi.OpUpdate || !slices.Equal(sink.emittedCols[1], []string{"title"}) {
		t.Fatalf("unexpected update item: op=%v cols=%v", sink.emittedOps[1], sink.emittedCols[1])
	}

	for _, fn := range sink.afterItems {
		_ = fn(context.Background())
	}
	for _, fn := range sink.afterRequests {
		_ = fn(context.Background())
	}
	if !slices.Equal(hooksCalled, []string{"items", "requests"}) {
		t.Fatalf("hooksCalled = %v, want [items requests]", hooksCalled)
	}
}

func TestMiddlewareChainOrder(t *testing.T) {
	var trace []string
	makeMW := func(name string) anansi.Middleware {
		return func(next anansi.DownloadFunc) anansi.DownloadFunc {
			return func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				trace = append(trace, "before:"+name)
				resp, err := next(ctx, attempt)
				trace = append(trace, "after:"+name)
				return resp, err
			}
		}
	}

	base := func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		trace = append(trace, "base")
		return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
	}

	chained := anansi.Chain(base, makeMW("m1"), nil, makeMW("m2"))
	resp, err := chained(context.Background(), &anansi.Attempt{
		Request:    anansi.NewRequest("https://example.com"),
		AttemptNum: 1,
	})
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("Chain invocation failed: resp=%+v err=%v", resp, err)
	}

	want := []string{"before:m1", "before:m2", "base", "after:m2", "after:m1"}
	if !slices.Equal(trace, want) {
		t.Fatalf("middleware order = %v, want %v", trace, want)
	}
}

func TestErrorClassificationHelpers(t *testing.T) {
	baseErr := errors.New("upstream 503")
	retryErr := anansi.Retry(baseErr, anansi.WithRetryAfter(3*time.Second))
	fatalErr := anansi.Fatal(errors.New("schema invalid"))
	satErr := &anansi.EgressSaturatedError{RetryAfter: 500 * time.Millisecond}

	if !anansi.IsDrop(anansi.ErrDrop) || !anansi.IsDrop(fmt.Errorf("wrap: %w", anansi.ErrDrop)) {
		t.Fatal("IsDrop should match ErrDrop and wrapped ErrDrop")
	}
	if anansi.IsDrop(baseErr) || anansi.IsDrop(nil) {
		t.Fatal("IsDrop false positive")
	}

	if !anansi.IsFatal(fatalErr) || !anansi.IsFatal(fmt.Errorf("wrap: %w", fatalErr)) {
		t.Fatal("IsFatal should match FatalError")
	}
	if anansi.IsFatal(retryErr) || anansi.IsFatal(anansi.ErrDrop) || anansi.IsFatal(nil) {
		t.Fatal("IsFatal false positive")
	}

	if !anansi.IsRetryable(retryErr) || !anansi.IsRetryable(satErr) || !anansi.IsRetryable(baseErr) || !anansi.IsRetryable(context.DeadlineExceeded) {
		t.Fatal("expected retryable errors to return IsRetryable=true")
	}
	for _, nonRetryable := range []error{
		nil,
		anansi.ErrDrop,
		fatalErr,
		anansi.ErrLeaseLost,
		anansi.ErrHandlerNotFound,
		context.Canceled,
		anansi.Fatal(retryErr),
	} {
		if anansi.IsRetryable(nonRetryable) {
			t.Fatalf("expected IsRetryable=false for %v", nonRetryable)
		}
	}

	if d, ok := anansi.RetryAfter(retryErr); !ok || d != 3*time.Second {
		t.Fatalf("RetryAfter(retryErr) = (%v, %v), want (3s, true)", d, ok)
	}
	if d, ok := anansi.RetryAfter(satErr); !ok || d != 500*time.Millisecond {
		t.Fatalf("RetryAfter(satErr) = (%v, %v), want (500ms, true)", d, ok)
	}
	if _, ok := anansi.RetryAfter(baseErr); ok {
		t.Fatal("expected RetryAfter=false for plain error")
	}
	if anansi.Retry(nil) != nil || anansi.Fatal(nil) != nil {
		t.Fatal("Retry(nil) and Fatal(nil) must return nil")
	}
	if !errors.Is(retryErr, baseErr) {
		t.Fatal("RetryError must unwrap to underlying error")
	}
}

func BenchmarkRequestFingerprint(b *testing.B) {
	req := anansi.NewRequest(
		"HTTPS://Example.COM:443/catalog/items?page=2&sort=asc&tag=go&tag=crawler#top",
		anansi.WithMethod(http.MethodGet),
	)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := req.Fingerprint(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRequestCloneForAttempt(b *testing.B) {
	req := anansi.NewRequest(
		"https://example.com/items",
		anansi.WithHeader("User-Agent", "anansi/1.0"),
		anansi.WithHeader("Accept", "application/json"),
		anansi.WithBody(make([]byte, 4096)),
	)
	_ = req.SetMeta(anansi.NewMetaKey[int]("page"), 1)
	b.ReportAllocs()
	for b.Loop() {
		_ = req.CloneForAttempt()
	}
}
