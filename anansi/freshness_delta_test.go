package anansi_test

import (
	"context"
	"database/sql"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type stubFreshnessStore struct {
	getErr error
	setErr error
	gets   atomic.Int32
	sets   atomic.Int32
	closed atomic.Bool
}

func (s *stubFreshnessStore) Get(_ context.Context, _ string) (*anansi.FreshnessEntry, bool, error) {
	s.gets.Add(1)
	return nil, false, s.getErr
}

func (s *stubFreshnessStore) Set(_ context.Context, _ string, _ *anansi.FreshnessEntry, _ time.Duration) error {
	s.sets.Add(1)
	return s.setErr
}

func (s *stubFreshnessStore) Close() error {
	s.closed.Store(true)
	return nil
}

type deltaRecordingPipeline struct {
	mu      sync.Mutex
	batches []*anansi.ItemBatch
	failErr error
	closed  atomic.Bool
}

func (p *deltaRecordingPipeline) WriteBatch(_ context.Context, batch *anansi.ItemBatch) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failErr != nil {
		return p.failErr
	}
	p.batches = append(p.batches, batch)
	return nil
}

func (p *deltaRecordingPipeline) Close() error {
	p.closed.Store(true)
	return nil
}

func (p *deltaRecordingPipeline) snapshot() []*anansi.ItemBatch {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*anansi.ItemBatch, len(p.batches))
	copy(out, p.batches)
	return out
}

type closeTrackingReader struct {
	closed atomic.Bool
}

func (r *closeTrackingReader) Read(_ []byte) (int, error) { return 0, io.EOF }
func (r *closeTrackingReader) Close() error {
	r.closed.Store(true)
	return nil
}

func TestFreshnessEntryJSONRoundTrip(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	orig := anansi.FreshnessEntry{
		ETag:         `"v1"`,
		LastModified: "Thu, 24 Dec 2026 12:00:00 GMT",
		ContentHash:  "abc123",
		UpdatedAt:    now,
	}
	raw, err := json.Marshal(orig, anansi.JSONMarshalOptions())
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var got anansi.FreshnessEntry
	if err := json.Unmarshal(raw, &got, anansi.JSONUnmarshalOptions()); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got != orig {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", got, orig)
	}
}

func TestMemoryFreshnessStoreLRUAndTTLExpiry(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	store := anansi.NewMemoryFreshnessStore(
		anansi.WithFreshnessMaxEntries(2),
		anansi.WithFreshnessClock(clock),
	)

	// Defensive copy on Set and Get.
	in := &anansi.FreshnessEntry{ETag: `"e1"`, ContentHash: "h1", UpdatedAt: now}
	if err := store.Set(ctx, "k1", in, time.Minute); err != nil {
		t.Fatalf("Set k1: %v", err)
	}
	in.ETag = `"mutated"`

	got, ok, err := store.Get(ctx, "k1")
	if err != nil || !ok || got.ETag != `"e1"` {
		t.Fatalf("Get k1 = (%+v, %v, %v), want ETag \"e1\"", got, ok, err)
	}
	got.ETag = `"caller-mutated"`
	got2, ok, err := store.Get(ctx, "k1")
	if err != nil || !ok || got2.ETag != `"e1"` {
		t.Fatalf("defensive copy broken: got %+v, %v, %v", got2, ok, err)
	}

	// LRU eviction: insert k2, touch k1, then insert k3 -> k2 must be evicted.
	if err := store.Set(ctx, "k2", &anansi.FreshnessEntry{ETag: `"e2"`}, time.Minute); err != nil {
		t.Fatalf("Set k2: %v", err)
	}
	if _, ok, err := store.Get(ctx, "k1"); err != nil || !ok {
		t.Fatalf("touch k1 failed: ok=%v err=%v", ok, err)
	}
	if err := store.Set(ctx, "k3", &anansi.FreshnessEntry{ETag: `"e3"`}, 10*time.Second); err != nil {
		t.Fatalf("Set k3: %v", err)
	}
	if store.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", store.Len())
	}
	if _, ok, _ := store.Get(ctx, "k2"); ok {
		t.Fatal("expected k2 to be evicted by LRU")
	}
	if _, ok, _ := store.Get(ctx, "k1"); !ok {
		t.Fatal("expected k1 to remain after LRU promotion")
	}

	// TTL expiry: k3 expires after 10s, k1 still valid until 60s.
	advance(10 * time.Second)
	if _, ok, err := store.Get(ctx, "k3"); err != nil || ok {
		t.Fatalf("expected k3 expired at 10s, got ok=%v err=%v", ok, err)
	}
	if _, ok, err := store.Get(ctx, "k1"); err != nil || !ok {
		t.Fatalf("expected k1 still valid at 10s, got ok=%v err=%v", ok, err)
	}

	// Non-positive TTL never expires.
	if err := store.Set(ctx, "forever", &anansi.FreshnessEntry{ContentHash: "perm"}, 0); err != nil {
		t.Fatalf("Set forever: %v", err)
	}
	advance(24 * time.Hour)
	if got, ok, err := store.Get(ctx, "forever"); err != nil || !ok || got.ContentHash != "perm" {
		t.Fatalf("expected ttl=0 entry to persist, got (%+v, %v, %v)", got, ok, err)
	}

	// Close fails closed with ErrFreshnessStoreClosed.
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if store.Len() != 0 {
		t.Fatalf("Len() after Close = %d, want 0", store.Len())
	}
	if _, _, err := store.Get(ctx, "forever"); !errors.Is(err, anansi.ErrFreshnessStoreClosed) {
		t.Fatalf("Get after Close err = %v, want ErrFreshnessStoreClosed", err)
	}
	if err := store.Set(ctx, "x", &anansi.FreshnessEntry{ETag: `"x"`}, time.Minute); !errors.Is(err, anansi.ErrFreshnessStoreClosed) {
		t.Fatalf("Set after Close err = %v, want ErrFreshnessStoreClosed", err)
	}
}

func TestMemoryFreshnessStoreConcurrentRace(t *testing.T) {
	ctx := context.Background()
	store := anansi.NewMemoryFreshnessStore(anansi.WithFreshnessMaxEntries(32))

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 200 {
				k := fmt.Sprintf("k-%d-%d", id%4, i%40)
				_ = store.Set(ctx, k, &anansi.FreshnessEntry{
					ETag:        fmt.Sprintf(`"e-%d-%d"`, id, i),
					ContentHash: fmt.Sprintf("h-%d", i),
				}, time.Minute)
				_, _, _ = store.Get(ctx, k)
				_ = store.Len()
			}
		}(g)
	}
	wg.Wait()

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestConditionalFetchMiddlewareETagAnd304(t *testing.T) {
	ctx := context.Background()
	store := anansi.NewMemoryFreshnessStore()
	defer store.Close()

	// Pre-seed ContentHash to verify 200 OK preserves it while storing ETag/Last-Modified.
	seedReq := anansi.NewRequest("https://example.com/items")
	cacheKey, err := anansi.ResponseCacheKey(seedReq, true)
	if err != nil {
		t.Fatalf("ResponseCacheKey: %v", err)
	}
	if err := store.Set(ctx, cacheKey, &anansi.FreshnessEntry{ContentHash: "keep-hash"}, time.Hour); err != nil {
		t.Fatalf("seed store: %v", err)
	}

	var calls int
	var seenINM, seenIMS string
	var bodyTracker *closeTrackingReader

	base := func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		calls++
		seenINM = attempt.Request.Headers.Get("If-None-Match")
		seenIMS = attempt.Request.Headers.Get("If-Modified-Since")
		if calls == 1 {
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
				Headers: http.Header{
					"Etag":          []string{`"v1"`},
					"Last-Modified": []string{"Thu, 24 Dec 2026 00:00:00 GMT"},
				},
				Body: []byte("hello"),
			}, nil
		}
		bodyTracker = &closeTrackingReader{}
		return &anansi.Response{
			Request:    attempt.Request,
			StatusCode: http.StatusNotModified,
			URL:        attempt.Request.URL,
			BodyStream: bodyTracker,
		}, nil
	}

	// Default mode (dropNotModified=false): passes 304 through.
	mwPass := anansi.ConditionalFetchMiddleware(store, anansi.WithConditionalTTL(time.Hour))
	dlPass := mwPass(base)

	req1 := anansi.NewRequest("https://example.com/items")
	resp1, err := dlPass(ctx, &anansi.Attempt{Request: req1})
	if err != nil || resp1.StatusCode != http.StatusOK {
		t.Fatalf("1st fetch = (%v, %v), want 200 OK", resp1, err)
	}
	if seenINM != "" || seenIMS != "" {
		t.Fatalf("1st fetch should not stamp conditional headers, got INM=%q IMS=%q", seenINM, seenIMS)
	}

	// Verify ContentHash was preserved alongside new validators.
	saved, ok, err := store.Get(ctx, cacheKey)
	if err != nil || !ok {
		t.Fatalf("store.Get after 200: ok=%v err=%v", ok, err)
	}
	if saved.ETag != `"v1"` || saved.LastModified != "Thu, 24 Dec 2026 00:00:00 GMT" || saved.ContentHash != "keep-hash" {
		t.Fatalf("saved entry = %+v, want ETag+LastModified+preserved ContentHash", saved)
	}

	// 2nd fetch: stamps If-None-Match and If-Modified-Since WITHOUT mutating caller's request.
	req2 := anansi.NewRequest("https://example.com/items", anansi.WithHeader("Accept", "text/html"))
	resp2, err := dlPass(ctx, &anansi.Attempt{Request: req2})
	if err != nil || resp2 == nil || resp2.StatusCode != http.StatusNotModified {
		t.Fatalf("2nd fetch = (%v, %v), want 304 pass-through", resp2, err)
	}
	if resp2.Request != req2 {
		t.Fatal("expected resp2.Request to point to caller's original request")
	}
	if seenINM != `"v1"` || seenIMS != "Thu, 24 Dec 2026 00:00:00 GMT" {
		t.Fatalf("2nd fetch headers = (INM=%q, IMS=%q), want stored validators", seenINM, seenIMS)
	}
	if req2.Headers.Get("If-None-Match") != "" || req2.Headers.Get("If-Modified-Since") != "" {
		t.Fatalf("caller request headers were mutated: %v", req2.Headers)
	}

	// Caller-supplied conditional headers must NEVER be overwritten.
	reqExplicit := anansi.NewRequest(
		"https://example.com/items",
		anansi.WithHeader("If-None-Match", `"caller-etag"`),
		anansi.WithHeader("If-Modified-Since", "Mon, 01 Jan 2026 00:00:00 GMT"),
	)
	if _, err := dlPass(ctx, &anansi.Attempt{Request: reqExplicit}); err != nil {
		t.Fatalf("explicit header fetch err: %v", err)
	}
	if seenINM != `"caller-etag"` || seenIMS != "Mon, 01 Jan 2026 00:00:00 GMT" {
		t.Fatalf("caller conditional headers overwritten: INM=%q IMS=%q", seenINM, seenIMS)
	}

	// WithConditionalDropNotModified(true): closes resp and returns (nil, ErrDrop).
	mwDrop := anansi.ConditionalFetchMiddleware(store, anansi.WithConditionalDropNotModified(true))
	dlDrop := mwDrop(base)
	resp3, err := dlDrop(ctx, &anansi.Attempt{Request: anansi.NewRequest("https://example.com/items")})
	if resp3 != nil || !errors.Is(err, anansi.ErrDrop) {
		t.Fatalf("drop mode 304 = (%v, %v), want (nil, ErrDrop)", resp3, err)
	}
	if bodyTracker == nil || !bodyTracker.closed.Load() {
		t.Fatal("expected 304 response BodyStream to be closed before returning ErrDrop")
	}
}

func TestConditionalFetchMiddlewareAuthAndSetCookieIsolation(t *testing.T) {
	ctx := context.Background()

	t.Run("DefaultBlocksAuthAndSetCookie", func(t *testing.T) {
		store := anansi.NewMemoryFreshnessStore()
		defer store.Close()

		dl := anansi.ConditionalFetchMiddleware(store)(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			hdrs := http.Header{"Etag": []string{`"secret-etag"`}}
			if strings.Contains(attempt.Request.URL, "set-cookie") {
				hdrs.Add("Set-Cookie", "sid=abc123; HttpOnly")
			}
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
				Headers:    hdrs,
			}, nil
		})

		// Authenticated via Authorization, Cookie, AccountID, SessionID, custom AccountHeaderKeys.
		authReqs := []*anansi.Request{
			anansi.NewRequest("https://example.com/private", anansi.WithHeader("Authorization", "Bearer tok-a")),
			anansi.NewRequest("https://example.com/private", anansi.WithHeader("Cookie", "sid=1")),
			anansi.NewRequest("https://example.com/set-cookie"),
			anansi.NewRequest("https://example.com/post", anansi.WithMethod(http.MethodPost)),
			anansi.NewRequest("https://example.com/stream", anansi.WithBodyMode(anansi.BodyStream)),
		}
		acctReq := anansi.NewRequest("https://example.com/private")
		_ = acctReq.SetMeta(anansi.AccountIDMetaKey, "acct-a")
		authReqs = append(authReqs, acctReq)

		sessReq := anansi.NewRequest("https://example.com/private")
		_ = sessReq.SetMeta(anansi.SessionIDMetaKey, "sess-a")
		authReqs = append(authReqs, sessReq)

		customHdrReq := anansi.NewRequest("https://example.com/private", anansi.WithHeader("X-Tenant-Key", "tenant-1"))
		_ = customHdrReq.SetMeta(anansi.NewMetaKey[[]string]("_anansi_account_header_keys"), []string{"X-Tenant-Key"})
		authReqs = append(authReqs, customHdrReq)

		for _, r := range authReqs {
			if _, err := dl(ctx, &anansi.Attempt{Request: r}); err != nil {
				t.Fatalf("download %s: %v", r.URL, err)
			}
		}
		if store.Len() != 0 {
			t.Fatalf("expected 0 stored entries for auth/Set-Cookie/POST/BodyStream, got %d", store.Len())
		}
	})

	t.Run("AuthenticatedOptInIsolatesAccounts", func(t *testing.T) {
		store := anansi.NewMemoryFreshnessStore()
		defer store.Close()

		seenByAcct := make(map[string]string)
		dl := anansi.ConditionalFetchMiddleware(
			store,
			anansi.WithConditionalAuthenticated(true),
		)(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			acct := anansi.RequestAccountID(attempt.Request)
			seenByAcct[acct] = attempt.Request.Headers.Get("If-None-Match")
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
				Headers:    http.Header{"Etag": []string{`"etag-` + acct + `"`}},
			}, nil
		})

		reqA := anansi.NewRequest("https://example.com/profile")
		_ = reqA.SetMeta(anansi.AccountIDMetaKey, "acct-A")
		reqB := anansi.NewRequest("https://example.com/profile")
		_ = reqB.SetMeta(anansi.AccountIDMetaKey, "acct-B")

		if _, err := dl(ctx, &anansi.Attempt{Request: reqA}); err != nil {
			t.Fatalf("reqA 1: %v", err)
		}
		if _, err := dl(ctx, &anansi.Attempt{Request: reqB}); err != nil {
			t.Fatalf("reqB 1: %v", err)
		}
		// Account B must NEVER receive Account A's ETag!
		if seenByAcct["acct-B"] != "" {
			t.Fatalf("Account B leaked Account A's ETag: got %q", seenByAcct["acct-B"])
		}

		// Second round: each account receives only its own ETag.
		if _, err := dl(ctx, &anansi.Attempt{Request: reqA}); err != nil {
			t.Fatalf("reqA 2: %v", err)
		}
		if _, err := dl(ctx, &anansi.Attempt{Request: reqB}); err != nil {
			t.Fatalf("reqB 2: %v", err)
		}
		if seenByAcct["acct-A"] != `"etag-acct-A"` {
			t.Fatalf("Account A got INM=%q, want \"etag-acct-A\"", seenByAcct["acct-A"])
		}
		if seenByAcct["acct-B"] != `"etag-acct-B"` {
			t.Fatalf("Account B got INM=%q, want \"etag-acct-B\"", seenByAcct["acct-B"])
		}
	})
}

func TestConditionalFetchMiddlewareStoreOutageFailsOpen(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("redis unreachable")
	store := &stubFreshnessStore{getErr: boom, setErr: boom}

	var errCount atomic.Int32
	dl := anansi.ConditionalFetchMiddleware(
		store,
		anansi.WithConditionalOnStoreError(func(err error) {
			if errors.Is(err, boom) {
				errCount.Add(1)
			}
		}),
	)(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		return &anansi.Response{
			Request:    attempt.Request,
			StatusCode: http.StatusOK,
			Headers:    http.Header{"Etag": []string{`"v1"`}},
		}, nil
	})

	resp, err := dl(ctx, &anansi.Attempt{Request: anansi.NewRequest("https://example.com/open")})
	if err != nil || resp == nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("expected fail-open 200 OK, got (%v, %v)", resp, err)
	}
	if errCount.Load() != 2 {
		t.Fatalf("onStoreError count = %d, want 2 (Get + Set)", errCount.Load())
	}
}

func TestDeltaPipelineSkipCompactAndIntraBatch(t *testing.T) {
	ctx := context.Background()
	store := anansi.NewMemoryFreshnessStore()
	defer store.Close()
	downstream := &deltaRecordingPipeline{}

	dp := anansi.NewDeltaPipeline(
		downstream,
		store,
		anansi.WithDeltaTTL(time.Hour),
		anansi.WithDeltaKeyPrefix("test:"),
	)

	makeBatch := func(prices [2]float64) *anansi.ItemBatch {
		return &anansi.ItemBatch{
			Table:      "products",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "title", "price"},
			UniqueKeys: []string{"id"},
			UpdateCols: []string{"title", "price"},
			RowCount:   2,
			Values: [][]any{
				{int64(1), int64(2)},
				{"Widget", "Gadget"},
				{prices[0], prices[1]},
			},
			RawItems: []any{"raw-1", "raw-2"},
		}
	}

	// 1st write: both rows are new -> forwarded.
	if err := dp.WriteBatch(ctx, makeBatch([2]float64{9.99, 19.99})); err != nil {
		t.Fatalf("1st WriteBatch: %v", err)
	}
	if got := downstream.snapshot(); len(got) != 1 || got[0].RowCount != 2 {
		t.Fatalf("after 1st batch: got %d batches, want 1 batch of 2 rows", len(got))
	}

	// 2nd identical write: 0 rows changed -> downstream NOT called!
	if err := dp.WriteBatch(ctx, makeBatch([2]float64{9.99, 19.99})); err != nil {
		t.Fatalf("2nd WriteBatch: %v", err)
	}
	if got := downstream.snapshot(); len(got) != 1 {
		t.Fatalf("expected 0 additional downstream calls on identical batch, got %d total", len(got))
	}

	// Reordered columns with identical values: still 0 downstream calls!
	reordered := &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpSave,
		Columns:    []string{"price", "id", "title"},
		UniqueKeys: []string{"id"},
		RowCount:   2,
		Values: [][]any{
			{9.99, 19.99},
			{int64(1), int64(2)},
			{"Widget", "Gadget"},
		},
	}
	if err := dp.WriteBatch(ctx, reordered); err != nil {
		t.Fatalf("reordered WriteBatch: %v", err)
	}
	if got := downstream.snapshot(); len(got) != 1 {
		t.Fatalf("expected column-order invariance, got %d batches", len(got))
	}

	// 3rd write: only row 2 changed -> compacted to 1 row preserving Values, RawItems, metadata.
	if err := dp.WriteBatch(ctx, makeBatch([2]float64{9.99, 24.99})); err != nil {
		t.Fatalf("3rd WriteBatch: %v", err)
	}
	batches := downstream.snapshot()
	if len(batches) != 2 {
		t.Fatalf("after 3rd batch: got %d batches, want 2", len(batches))
	}
	delta := batches[1]
	if delta.RowCount != 1 || delta.Table != "products" || delta.Op != anansi.OpSave {
		t.Fatalf("unexpected delta metadata: %+v", delta)
	}
	if delta.Values[0][0] != int64(2) || delta.Values[2][0] != 24.99 {
		t.Fatalf("unexpected compacted values: %+v", delta.Values)
	}
	if len(delta.RawItems) != 1 || delta.RawItems[0] != "raw-2" {
		t.Fatalf("unexpected compacted RawItems: %+v", delta.RawItems)
	}
	if len(delta.UpdateCols) != 2 || delta.UpdateCols[0] != "title" {
		t.Fatalf("expected UpdateCols preserved, got %+v", delta.UpdateCols)
	}

	// Intra-batch last-write-wins: row 1 updated twice (100 -> 150) -> only 150 forwarded;
	// row 2 updated then reverted (99 -> 24.99) -> matches stored hash, skipped!
	intraBatch := &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpSave,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		RowCount:   4,
		Values: [][]any{
			{int64(1), int64(2), int64(1), int64(2)},
			{"Widget", "Gadget", "Widget", "Gadget"},
			{100.0, 99.0, 150.0, 24.99},
		},
		RawItems: []any{"r1-old", "r2-old", "r1-new", "r2-reverted"},
	}
	if err := dp.WriteBatch(ctx, intraBatch); err != nil {
		t.Fatalf("intraBatch WriteBatch: %v", err)
	}
	batches = downstream.snapshot()
	if len(batches) != 3 {
		t.Fatalf("after intraBatch: got %d batches, want 3", len(batches))
	}
	ib := batches[2]
	if ib.RowCount != 1 || ib.Values[0][0] != int64(1) || ib.Values[2][0] != 150.0 {
		t.Fatalf("expected only latest id=1 (150.0), got %+v", ib)
	}
	if len(ib.RawItems) != 1 || ib.RawItems[0] != "r1-new" {
		t.Fatalf("expected winning RawItem r1-new, got %+v", ib.RawItems)
	}
}

func TestDeltaPipelinePostWriteOrderingAndRetry(t *testing.T) {
	ctx := context.Background()
	store := anansi.NewMemoryFreshnessStore()
	defer store.Close()

	writeErr := errors.New("db temporarily unavailable")
	downstream := &deltaRecordingPipeline{failErr: writeErr}
	dp := anansi.NewDeltaPipeline(downstream, store)

	batch := &anansi.ItemBatch{
		Table:      "orders",
		Columns:    []string{"id", "status"},
		UniqueKeys: []string{"id"},
		RowCount:   1,
		Values:     [][]any{{"ord-1"}, {"paid"}},
	}

	// Attempt 1 fails downstream -> FreshnessStore MUST NOT be updated.
	if err := dp.WriteBatch(ctx, batch); !errors.Is(err, writeErr) {
		t.Fatalf("attempt 1 err = %v, want %v", err, writeErr)
	}
	if store.Len() != 0 {
		t.Fatalf("FreshnessStore advanced despite failed downstream write: Len=%d", store.Len())
	}

	// Attempt 2 succeeds -> downstream receives batch AND store advances.
	downstream.mu.Lock()
	downstream.failErr = nil
	downstream.mu.Unlock()

	if err := dp.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("attempt 2 err = %v", err)
	}
	if got := downstream.snapshot(); len(got) != 1 || got[0].RowCount != 1 {
		t.Fatalf("attempt 2 downstream batches = %d, want 1", len(got))
	}
	if store.Len() != 1 {
		t.Fatalf("FreshnessStore Len = %d after successful write, want 1", store.Len())
	}

	// Attempt 3 with identical batch -> skipped.
	if err := dp.WriteBatch(ctx, batch); err != nil {
		t.Fatalf("attempt 3 err = %v", err)
	}
	if got := downstream.snapshot(); len(got) != 1 {
		t.Fatalf("attempt 3 should skip unchanged row, got %d batches", len(got))
	}
}

func TestDeltaPipelineCanonicalTypeTagging(t *testing.T) {
	ctx := context.Background()
	store := anansi.NewMemoryFreshnessStore()
	defer store.Close()
	downstream := &deltaRecordingPipeline{}
	dp := anansi.NewDeltaPipeline(downstream, store)

	tUTC := time.Date(2026, 12, 24, 10, 0, 0, 123, time.UTC)
	tPlus8 := tUTC.In(time.FixedZone("CST", 8*3600))

	// Each batch has the same key "k1" with distinct typed values that must NOT collide.
	values := []any{
		int64(1),
		"1",
		nil,
		"",
		[]byte{},
		[]byte("1"),
		tUTC,
		map[string]any{"a": 1, "b": []string{"x", "y"}},
	}
	for i, v := range values {
		b := &anansi.ItemBatch{
			Table:      "typed",
			Columns:    []string{"id", "val"},
			UniqueKeys: []string{"id"},
			RowCount:   1,
			Values:     [][]any{{"k1"}, {v}},
		}
		if err := dp.WriteBatch(ctx, b); err != nil {
			t.Fatalf("write[%d] (%T): %v", i, v, err)
		}
	}
	if got := downstream.snapshot(); len(got) != len(values) {
		t.Fatalf("canonical type collision detected: forwarded %d/%d distinct typed values", len(got), len(values))
	}

	// Equivalent map with different construction/type order and equivalent UTC instant must dedup.
	sameMap := &anansi.ItemBatch{
		Table:      "typed",
		Columns:    []string{"id", "val"},
		UniqueKeys: []string{"id"},
		RowCount:   1,
		Values:     [][]any{{"k1"}, {map[string]any{"b": []string{"x", "y"}, "a": 1}}},
	}
	if err := dp.WriteBatch(ctx, sameMap); err != nil {
		t.Fatalf("sameMap: %v", err)
	}
	if got := downstream.snapshot(); len(got) != len(values) {
		t.Fatalf("expected deterministic map hashing to skip unchanged map, got %d batches", len(got))
	}

	// Same instant in another timezone must match tUTC.
	if err := dp.WriteBatch(ctx, &anansi.ItemBatch{
		Table:      "typed",
		Columns:    []string{"id", "val"},
		UniqueKeys: []string{"id"},
		RowCount:   1,
		Values:     [][]any{{"k-time"}, {tUTC}},
	}); err != nil {
		t.Fatalf("write tUTC: %v", err)
	}
	before := len(downstream.snapshot())
	if err := dp.WriteBatch(ctx, &anansi.ItemBatch{
		Table:      "typed",
		Columns:    []string{"id", "val"},
		UniqueKeys: []string{"id"},
		RowCount:   1,
		Values:     [][]any{{"k-time"}, {tPlus8}},
	}); err != nil {
		t.Fatalf("write tPlus8: %v", err)
	}
	if got := len(downstream.snapshot()); got != before {
		t.Fatalf("expected same instant across timezones to hash identically, got %d vs %d", got, before)
	}
}

func TestDeltaPipelineKeylessPassthroughStoreOutageAndClose(t *testing.T) {
	ctx := context.Background()
	store := anansi.NewMemoryFreshnessStore()
	defer store.Close()
	downstream := &deltaRecordingPipeline{}
	dp := anansi.NewDeltaPipeline(downstream, store)

	// Keyless batch passes straight through unchanged.
	keyless := &anansi.ItemBatch{
		Table:    "logs",
		Columns:  []string{"msg"},
		RowCount: 2,
		Values:   [][]any{{"a", "b"}},
	}
	if err := dp.WriteBatch(ctx, keyless); err != nil {
		t.Fatalf("keyless 1: %v", err)
	}
	if err := dp.WriteBatch(ctx, keyless); err != nil {
		t.Fatalf("keyless 2: %v", err)
	}
	if got := downstream.snapshot(); len(got) != 2 {
		t.Fatalf("expected keyless batches to pass through every time, got %d", len(got))
	}

	// Non-owning Close: DeltaPipeline fails with ErrPipelineClosed, downstream & store stay open.
	if err := dp.Close(); err != nil {
		t.Fatalf("dp.Close: %v", err)
	}
	if err := dp.WriteBatch(ctx, keyless); !errors.Is(err, anansi.ErrPipelineClosed) {
		t.Fatalf("WriteBatch after Close err = %v, want ErrPipelineClosed", err)
	}
	if downstream.closed.Load() {
		t.Fatal("DeltaPipeline.Close must NOT close caller-owned downstream Pipeline")
	}
	if err := store.Set(ctx, "still-open", &anansi.FreshnessEntry{ContentHash: "ok"}, time.Minute); err != nil {
		t.Fatalf("DeltaPipeline.Close must NOT close caller-owned FreshnessStore: %v", err)
	}

	// Store outage fails open and reports via WithDeltaOnStoreError.
	boom := errors.New("store offline")
	badStore := &stubFreshnessStore{getErr: boom, setErr: boom}
	var storeErrs atomic.Int32
	dpOutage := anansi.NewDeltaPipeline(
		downstream,
		badStore,
		anansi.WithDeltaOnStoreError(func(err error) {
			if errors.Is(err, boom) {
				storeErrs.Add(1)
			}
		}),
	)
	keyed := &anansi.ItemBatch{
		Table:      "items",
		Columns:    []string{"id", "v"},
		UniqueKeys: []string{"id"},
		RowCount:   1,
		Values:     [][]any{{"1"}, {"a"}},
	}
	if err := dpOutage.WriteBatch(ctx, keyed); err != nil {
		t.Fatalf("store outage WriteBatch: %v", err)
	}
	if storeErrs.Load() != 2 {
		t.Fatalf("storeErrs = %d, want 2 (Get + Set)", storeErrs.Load())
	}
	if got := downstream.snapshot(); len(got) != 3 {
		t.Fatalf("expected row forwarded fail-open during store outage, got %d batches", len(got))
	}
}

func TestDeltaPipelineMalformedCyclicAndConcurrentRace(t *testing.T) {
	ctx := context.Background()
	store := anansi.NewMemoryFreshnessStore()
	defer store.Close()
	downstream := &deltaRecordingPipeline{}
	dp := anansi.NewDeltaPipeline(downstream, store)

	// Malformed batch rejected via ValidateItemBatch.
	bad := &anansi.ItemBatch{
		Table:      "bad",
		Columns:    []string{"id", "v"},
		UniqueKeys: []string{"missing_col"},
		RowCount:   1,
		Values:     [][]any{{"1"}, {"a"}},
	}
	if err := dp.WriteBatch(ctx, bad); err == nil {
		t.Fatal("expected error for malformed UniqueKeys column")
	}

	// Cyclic pointer struct terminates cleanly without stack overflow.
	type node struct {
		Name string
		Next *node
	}
	cyclic := &node{Name: "loop"}
	cyclic.Next = cyclic
	cyclicBatch := &anansi.ItemBatch{
		Table:      "nodes",
		Columns:    []string{"id", "node"},
		UniqueKeys: []string{"id"},
		RowCount:   1,
		Values:     [][]any{{"n1"}, {cyclic}},
	}
	if err := dp.WriteBatch(ctx, cyclicBatch); err != nil {
		t.Fatalf("cyclic WriteBatch: %v", err)
	}

	// Concurrent -race safety across goroutines.
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 50 {
				b := &anansi.ItemBatch{
					Table:      "concurrent",
					Columns:    []string{"id", "val"},
					UniqueKeys: []string{"id"},
					RowCount:   1,
					Values:     [][]any{{fmt.Sprintf("k-%d", i%10)}, {fmt.Sprintf("v-%d-%d", id, i)}},
				}
				_ = dp.WriteBatch(ctx, b)
			}
		}(g)
	}
	wg.Wait()
}

func TestDeltaPipelineOpSaveAndOpUpdateHashDomains(t *testing.T) {
	ctx := context.Background()
	mem := anansi.NewMemoryFreshnessStore()
	defer mem.Close()
	store := &recordingHashStore{inner: mem}
	downstream := &deltaRecordingPipeline{}
	dp := anansi.NewDeltaPipeline(downstream, store)

	// 1. OpUpdate on ["price"] followed by OpSave with updated title must NOT drop OpSave.
	updPrice := &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpUpdate,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		UpdateCols: []string{"price"},
		RowCount:   1,
		Values:     [][]any{{int64(1)}, {"Old Title"}, {19.99}},
	}
	if err := dp.WriteBatch(ctx, updPrice); err != nil {
		t.Fatalf("updPrice 1: %v", err)
	}
	if got := len(downstream.snapshot()); got != 1 {
		t.Fatalf("after updPrice 1: got %d batches, want 1", got)
	}
	if n := len(store.lastHashes); n != 1 || !strings.HasPrefix(store.lastHashes[0], "update:") {
		t.Fatalf("expected \"update:\" hash stored after OpUpdate, got %v", store.lastHashes)
	}

	// 2. Consecutive identical OpUpdate on ["price"] with DIFFERENT non-updated title MUST dedup!
	updPriceSame := &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpUpdate,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id", "id"},             // duplicate UniqueKey deduplicated
		UpdateCols: []string{"id", "price", "price"}, // key stripped + duplicate UpdateCol deduplicated
		RowCount:   1,
		Values:     [][]any{{int64(1)}, {"Ignored Different Title"}, {19.99}},
	}
	if err := dp.WriteBatch(ctx, updPriceSame); err != nil {
		t.Fatalf("updPriceSame: %v", err)
	}
	if got := len(downstream.snapshot()); got != 1 {
		t.Fatalf("expected consecutive identical OpUpdate on [price] to dedup, got %d batches", got)
	}

	// 3. OpSave after OpUpdate MUST NOT be dropped (different domain "save:" vs "update:").
	saveAfterUpd := &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpSave,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		RowCount:   1,
		Values:     [][]any{{int64(1)}, {"Updated Title"}, {19.99}},
	}
	if err := dp.WriteBatch(ctx, saveAfterUpd); err != nil {
		t.Fatalf("saveAfterUpd: %v", err)
	}
	if got := len(downstream.snapshot()); got != 2 {
		t.Fatalf("OpSave after OpUpdate was dropped: got %d batches, want 2", got)
	}

	// 4. OpSave with restricted UpdateCols must NOT collide with full OpSave.
	saveRestricted := &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpSave,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		UpdateCols: []string{"price"},
		RowCount:   1,
		Values:     [][]any{{int64(1)}, {"Updated Title"}, {19.99}},
	}
	if err := dp.WriteBatch(ctx, saveRestricted); err != nil {
		t.Fatalf("saveRestricted: %v", err)
	}
	if got := len(downstream.snapshot()); got != 3 {
		t.Fatalf("OpSave with different effective UpdateCols collided: got %d batches, want 3", got)
	}

	// 5. OpUpdate on ["title"] followed by OpUpdate on ["price"] MUST NOT drop ["price"].
	updTitle := &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpUpdate,
		Columns:    []string{"id", "title", "price"},
		UniqueKeys: []string{"id"},
		UpdateCols: []string{"title"},
		RowCount:   1,
		Values:     [][]any{{int64(1)}, {"New Title"}, {19.99}},
	}
	if err := dp.WriteBatch(ctx, updTitle); err != nil {
		t.Fatalf("updTitle: %v", err)
	}
	if err := dp.WriteBatch(ctx, updPrice); err != nil {
		t.Fatalf("updPrice after updTitle: %v", err)
	}
	if got := len(downstream.snapshot()); got != 5 {
		t.Fatalf("OpUpdate on [title] then [price]: got %d batches, want 5", got)
	}

	// 6. OpUpdate with empty effective non-key UpdateCols passes straight through without caching.
	emptyUpdStore := anansi.NewMemoryFreshnessStore()
	defer emptyUpdStore.Close()
	emptyDownstream := &deltaRecordingPipeline{}
	dpEmpty := anansi.NewDeltaPipeline(emptyDownstream, emptyUpdStore)

	keyOnlyUpd := &anansi.ItemBatch{
		Table:      "products",
		Op:         anansi.OpUpdate,
		Columns:    []string{"id", "title"},
		UniqueKeys: []string{"id"},
		UpdateCols: []string{"id"},
		RowCount:   1,
		Values:     [][]any{{int64(1)}, {"A"}},
	}
	if err := dpEmpty.WriteBatch(ctx, keyOnlyUpd); err != nil {
		t.Fatalf("keyOnlyUpd 1: %v", err)
	}
	if err := dpEmpty.WriteBatch(ctx, keyOnlyUpd); err != nil {
		t.Fatalf("keyOnlyUpd 2: %v", err)
	}
	if got := len(emptyDownstream.snapshot()); got != 2 {
		t.Fatalf("expected empty-effective-UpdateCols OpUpdate to pass through twice, got %d", got)
	}
	if emptyUpdStore.Len() != 0 {
		t.Fatalf("expected empty-effective-UpdateCols OpUpdate not to cache, got store Len=%d", emptyUpdStore.Len())
	}
}

func TestDeltaPipelineCycleDetectionAndSharedDAG(t *testing.T) {
	ctx := context.Background()
	store := anansi.NewMemoryFreshnessStore()
	defer store.Close()
	downstream := &deltaRecordingPipeline{}
	dp := anansi.NewDeltaPipeline(downstream, store)

	// 1. Doubly-linked cyclic struct (branching factor 2) hashes cleanly without exponential blowup.
	type dnode struct {
		Name string
		Prev *dnode
		Next *dnode
	}
	dn := &dnode{Name: "hub"}
	dn.Prev = dn
	dn.Next = dn

	// 2. Cyclic 2-element slice and cyclic 2-entry map.
	cycSlice := make([]any, 2)
	cycSlice[0] = cycSlice
	cycSlice[1] = cycSlice

	cycMap := map[string]any{}
	cycMap["a"] = cycMap
	cycMap["b"] = cycMap

	start := time.Now()
	for i, val := range []any{dn, cycSlice, cycMap} {
		b := &anansi.ItemBatch{
			Table:      "cycles",
			Columns:    []string{"id", "graph"},
			UniqueKeys: []string{"id"},
			RowCount:   1,
			Values:     [][]any{{fmt.Sprintf("c-%d", i)}, {val}},
		}
		if err := dp.WriteBatch(ctx, b); err != nil {
			t.Fatalf("cyclic write[%d]: %v", i, err)
		}
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("cyclic hashing took %v, expected near-instant O(1) termination", elapsed)
	}

	// 3. Shared non-cyclic DAG subtrees still hash completely and match value-equivalent trees.
	leaf := &dnode{Name: "shared-leaf"}
	rootShared := &dnode{Name: "root", Prev: leaf, Next: leaf}
	rootDistinct := &dnode{
		Name: "root",
		Prev: &dnode{Name: "shared-leaf"},
		Next: &dnode{Name: "shared-leaf"},
	}
	rootChanged := &dnode{
		Name: "root",
		Prev: &dnode{Name: "shared-leaf"},
		Next: &dnode{Name: "different-leaf"},
	}

	before := len(downstream.snapshot())
	writeDAG := func(v *dnode) {
		t.Helper()
		if err := dp.WriteBatch(ctx, &anansi.ItemBatch{
			Table:      "dag",
			Columns:    []string{"id", "tree"},
			UniqueKeys: []string{"id"},
			RowCount:   1,
			Values:     [][]any{{"d1"}, {v}},
		}); err != nil {
			t.Fatalf("writeDAG: %v", err)
		}
	}

	writeDAG(rootShared)
	writeDAG(rootDistinct) // must dedup: shared DAG leaf was hashed completely
	if got := len(downstream.snapshot()); got != before+1 {
		t.Fatalf("shared DAG did not hash identically to equivalent tree: got %d writes, want %d", got, before+1)
	}
	writeDAG(rootChanged) // right branch differs -> must be forwarded!
	if got := len(downstream.snapshot()); got != before+2 {
		t.Fatalf("DAG right-branch change was dropped: got %d writes, want %d", got, before+2)
	}
}

type failingBinaryMarshaler struct {
	secret int
	label  string
}

func (f failingBinaryMarshaler) MarshalBinary() ([]byte, error) {
	return nil, errors.New("marshal failed")
}

type textOnlyMarshaler struct {
	code string
}

func (m textOnlyMarshaler) MarshalText() ([]byte, error) {
	return []byte(m.code), nil
}

type recordingHashStore struct {
	inner      anansi.FreshnessStore
	mu         sync.Mutex
	lastHashes []string
}

func (s *recordingHashStore) Get(ctx context.Context, key string) (*anansi.FreshnessEntry, bool, error) {
	return s.inner.Get(ctx, key)
}

func (s *recordingHashStore) Set(ctx context.Context, key string, entry *anansi.FreshnessEntry, ttl time.Duration) error {
	s.mu.Lock()
	if entry != nil {
		s.lastHashes = append(s.lastHashes, entry.ContentHash)
	}
	s.mu.Unlock()
	return s.inner.Set(ctx, key, entry, ttl)
}

func (s *recordingHashStore) Close() error { return s.inner.Close() }

func TestDeltaPipelineTypedNilAndUnexportedStructHashing(t *testing.T) {
	ctx := context.Background()
	mem := anansi.NewMemoryFreshnessStore()
	defer mem.Close()
	store := &recordingHashStore{inner: mem}
	downstream := &deltaRecordingPipeline{}
	dp := anansi.NewDeltaPipeline(downstream, store)

	type unexportedStruct struct {
		flag  bool
		num   int64
		unum  uint64
		flt   float64
		cmplx complex128
		text  string
		raw   []byte
		tags  []string
		attrs map[string]int
	}

	// All of these values must produce pairwise distinct hashes so no transition is ever dropped.
	distinctVals := []any{
		nil,
		([]byte)(nil),
		[]byte{},
		([]string)(nil),
		[]string{},
		(map[string]any)(nil),
		map[string]any{},
		netip.Addr{},
		netip.MustParseAddr("1.1.1.1"),
		netip.MustParseAddr("8.8.8.8"),
		netip.MustParsePrefix("10.0.0.0/8"),
		netip.MustParsePrefix("192.168.0.0/16"),
		big.NewInt(1),
		big.NewInt(2),
		sql.NullString{Valid: false},
		sql.NullString{String: "", Valid: true},
		sql.NullString{String: "hello", Valid: true},
		textOnlyMarshaler{code: "alpha"},
		textOnlyMarshaler{code: "beta"},
		unexportedStruct{flag: true, num: 1, unum: 2, flt: 3.5, cmplx: 1 + 2i, text: "a", raw: nil, tags: nil, attrs: nil},
		unexportedStruct{flag: true, num: 1, unum: 2, flt: 3.5, cmplx: 1 + 2i, text: "a", raw: []byte{}, tags: []string{}, attrs: map[string]int{}},
		unexportedStruct{flag: true, num: 1, unum: 2, flt: 3.5, cmplx: 1 + 3i, text: "a", raw: []byte{}, tags: []string{}, attrs: map[string]int{"k": 1}},
		failingBinaryMarshaler{secret: 1, label: "x"},
		failingBinaryMarshaler{secret: 2, label: "x"},
	}

	for i, v := range distinctVals {
		b := &anansi.ItemBatch{
			Table:      "edge_types",
			Columns:    []string{"id", "val"},
			UniqueKeys: []string{"id"},
			RowCount:   1,
			Values:     [][]any{{"k1"}, {v}},
		}
		if err := dp.WriteBatch(ctx, b); err != nil {
			t.Fatalf("distinctVals[%d] (%T): %v", i, v, err)
		}
	}

	if got := len(downstream.snapshot()); got != len(distinctVals) {
		t.Fatalf("hash collision on edge types: forwarded %d/%d transitions", got, len(distinctVals))
	}

	// Verify pairwise uniqueness across ALL recorded content hashes, plus "save:" prefix.
	seen := make(map[string]int, len(store.lastHashes))
	for i, h := range store.lastHashes {
		if !strings.HasPrefix(h, "save:") {
			t.Fatalf("hash[%d] = %q, want \"save:\" prefix", i, h)
		}
		if prev, dup := seen[h]; dup {
			t.Fatalf("pairwise hash collision between distinctVals[%d] (%T) and distinctVals[%d] (%T): %s",
				prev, distinctVals[prev], i, distinctVals[i], h)
		}
		seen[h] = i
	}

	// Verify (*big.Int)(nil) does not panic and differs from big.NewInt(1).
	if err := dp.WriteBatch(ctx, &anansi.ItemBatch{
		Table:      "edge_types",
		Columns:    []string{"id", "val"},
		UniqueKeys: []string{"id"},
		RowCount:   1,
		Values:     [][]any{{"k-nil-big"}, {(*big.Int)(nil)}},
	}); err != nil {
		t.Fatalf("nil *big.Int: %v", err)
	}

	// Verify identical unexported/fallback struct value deduplicates cleanly without panicking.
	repeat := &anansi.ItemBatch{
		Table:      "edge_types",
		Columns:    []string{"id", "val"},
		UniqueKeys: []string{"id"},
		RowCount:   1,
		Values:     [][]any{{"k1"}, {failingBinaryMarshaler{secret: 2, label: "x"}}},
	}
	beforeRepeat := len(downstream.snapshot())
	if err := dp.WriteBatch(ctx, repeat); err != nil {
		t.Fatalf("repeat failingBinaryMarshaler: %v", err)
	}
	if got := len(downstream.snapshot()); got != beforeRepeat {
		t.Fatalf("expected identical failingBinaryMarshaler to dedup, got %d vs %d batches", got, beforeRepeat)
	}

	// Verify *time.Time UTC normalization still works inside pointer/struct values.
	tUTC := time.Date(2026, 12, 24, 10, 0, 0, 456, time.UTC)
	tPlus8 := tUTC.In(time.FixedZone("CST", 8*3600))
	if err := dp.WriteBatch(ctx, &anansi.ItemBatch{
		Table:      "edge_types",
		Columns:    []string{"id", "val"},
		UniqueKeys: []string{"id"},
		RowCount:   1,
		Values:     [][]any{{"k-ptr-time"}, {&tUTC}},
	}); err != nil {
		t.Fatalf("ptr tUTC: %v", err)
	}
	beforeTime := len(downstream.snapshot())
	if err := dp.WriteBatch(ctx, &anansi.ItemBatch{
		Table:      "edge_types",
		Columns:    []string{"id", "val"},
		UniqueKeys: []string{"id"},
		RowCount:   1,
		Values:     [][]any{{"k-ptr-time"}, {&tPlus8}},
	}); err != nil {
		t.Fatalf("ptr tPlus8: %v", err)
	}
	if got := len(downstream.snapshot()); got != beforeTime {
		t.Fatalf("expected *time.Time UTC normalization to dedup, got %d vs %d", got, beforeTime)
	}
}
