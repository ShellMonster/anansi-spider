package anansi_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// --- Lightweight SPI test doubles (zero coupling to PR #2 / PR #3 implementations) ---

type stubFrontierEntry struct {
	req        *anansi.Request
	readyAt    time.Time
	deliveries int
	failures   int
}

type stubInFlight struct {
	lease      anansi.Lease
	entry      stubFrontierEntry
	expiresAt  time.Time
}

type stubFrontier struct {
	mu           sync.Mutex
	ready        []stubFrontierEntry
	inflight     map[string]stubInFlight
	bucketCool   map[string]time.Time
	nextToken    int64
	acked        []anansi.Lease
	nacked       []anansi.NackDecision
	extended     []anansi.Lease
	extendCalls  [][]anansi.Lease
	cooldowns    []string
	onPush       func(ctx context.Context, reqs []*anansi.Request) error
	onAck        func(leases []anansi.Lease) error
	onNack       func(ctx context.Context, decisions []anansi.NackDecision) error
	onEvent      func(event string)
}

func newStubFrontier() *stubFrontier {
	return &stubFrontier{
		inflight:   make(map[string]stubInFlight),
		bucketCool: make(map[string]time.Time),
	}
}

func (f *stubFrontier) PushBatch(ctx context.Context, reqs []*anansi.Request) error {
	f.mu.Lock()
	onPush := f.onPush
	f.mu.Unlock()
	if onPush != nil {
		if err := onPush(ctx, reqs); err != nil {
			return err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range reqs {
		f.ready = append(f.ready, stubFrontierEntry{req: r})
	}
	if f.onEvent != nil {
		f.onEvent("frontier_push")
	}
	return nil
}

func (f *stubFrontier) PopBatch(_ context.Context, params anansi.PopParams) ([]anansi.Lease, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := params.Now
	if now.IsZero() {
		now = time.Now()
	}

	limit := params.Limit
	if limit <= 0 {
		limit = 1
	}

	var out []anansi.Lease
	remaining := f.ready[:0]
	for _, e := range f.ready {
		if len(out) >= limit {
			remaining = append(remaining, e)
			continue
		}
		if !e.readyAt.IsZero() && e.readyAt.After(now) {
			remaining = append(remaining, e)
			continue
		}
		if cool, ok := f.bucketCool[e.req.BucketKey]; ok && cool.After(now) {
			remaining = append(remaining, e)
			continue
		}
		f.nextToken++
		e.deliveries++
		lease := anansi.Lease{
			ID:         e.req.ID,
			BucketKey:  e.req.BucketKey,
			Token:      fmt.Sprintf("tok-%d", f.nextToken),
			Deliveries: e.deliveries,
			Failures:   e.failures,
			Request:    e.req,
		}
		f.inflight[lease.ID] = stubInFlight{
			lease:     lease,
			entry:     e,
			expiresAt: now.Add(params.LeaseTTL),
		}
		out = append(out, lease)
	}
	f.ready = remaining
	return out, nil
}

func (f *stubFrontier) ExtendBatch(_ context.Context, leases []anansi.Lease, ttl time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.extendCalls = append(f.extendCalls, slices.Clone(leases))
	now := time.Now()
	for _, l := range leases {
		cur, ok := f.inflight[l.ID]
		if !ok || cur.lease.Token != l.Token {
			return anansi.ErrLeaseLost
		}
	}
	for _, l := range leases {
		cur := f.inflight[l.ID]
		cur.expiresAt = now.Add(ttl)
		f.inflight[l.ID] = cur
		f.extended = append(f.extended, l)
	}
	return nil
}

func (f *stubFrontier) AckBatch(_ context.Context, leases []anansi.Lease) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.onAck != nil {
		if err := f.onAck(leases); err != nil {
			return err
		}
	}
	for _, l := range leases {
		cur, ok := f.inflight[l.ID]
		if !ok || cur.lease.Token != l.Token {
			return anansi.ErrLeaseLost
		}
		delete(f.inflight, l.ID)
		f.acked = append(f.acked, l)
	}
	if f.onEvent != nil {
		f.onEvent("ack")
	}
	return nil
}

func (f *stubFrontier) NackBatch(ctx context.Context, decisions []anansi.NackDecision) error {
	f.mu.Lock()
	onNack := f.onNack
	f.mu.Unlock()
	if onNack != nil {
		if err := onNack(ctx, decisions); err != nil {
			return err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now()
	for _, d := range decisions {
		cur, ok := f.inflight[d.Lease.ID]
		if !ok || cur.lease.Token != d.Lease.Token {
			return anansi.ErrLeaseLost
		}
		delete(f.inflight, d.Lease.ID)
		f.nacked = append(f.nacked, d)
		switch d.Action {
		case anansi.NackDefer:
			// Invariant 3: NackDefer MUST NOT increment Failures.
			entry := cur.entry
			if d.Delay > 0 {
				entry.readyAt = now.Add(d.Delay)
			} else {
				entry.readyAt = time.Time{}
			}
			f.ready = append(f.ready, entry)
		case anansi.NackRetry:
			entry := cur.entry
			entry.failures++
			if d.Delay > 0 {
				entry.readyAt = now.Add(d.Delay)
			} else {
				entry.readyAt = time.Time{}
			}
			f.ready = append(f.ready, entry)
		case anansi.NackDeadLetter:
			// Removed permanently.
		}
	}
	return nil
}

func (f *stubFrontier) CooldownBucket(_ context.Context, bucketKey string, until time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bucketCool[bucketKey] = until
	f.cooldowns = append(f.cooldowns, bucketKey)
	return nil
}

func (f *stubFrontier) Stats(_ context.Context) (anansi.FrontierStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return anansi.FrontierStats{
		Ready:    int64(len(f.ready)),
		InFlight: int64(len(f.inflight)),
	}, nil
}

func (f *stubFrontier) Close() error { return nil }

type stubFilter struct {
	mu      sync.Mutex
	seen    map[string]bool
	added   []string
	onEvent func(string)
}

func newStubFilter() *stubFilter {
	return &stubFilter{seen: make(map[string]bool)}
}

func (f *stubFilter) ContainsBatch(_ context.Context, keys []string) ([]bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]bool, len(keys))
	for i, k := range keys {
		out[i] = f.seen[k]
	}
	return out, nil
}

func (f *stubFilter) AddBatch(_ context.Context, keys []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, k := range keys {
		f.seen[k] = true
		f.added = append(f.added, k)
	}
	if f.onEvent != nil {
		f.onEvent("filter_add")
	}
	return nil
}

func (f *stubFilter) Close() error { return nil }

type stubDownloader struct {
	fn func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error)
}

func (d *stubDownloader) Download(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
	return d.fn(ctx, attempt)
}

func (d *stubDownloader) Close() error { return nil }

type stubPipeline struct {
	fn func(ctx context.Context, batch *anansi.ItemBatch) error
}

func (p *stubPipeline) WriteBatch(ctx context.Context, batch *anansi.ItemBatch) error {
	return p.fn(ctx, batch)
}

func (p *stubPipeline) Close() error { return nil }

type stubDLQ struct {
	mu      sync.Mutex
	records []anansi.DeadLetterRecord
}

func (d *stubDLQ) WriteBatch(_ context.Context, records []anansi.DeadLetterRecord) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.records = append(d.records, records...)
	return nil
}

func (d *stubDLQ) ReadBatch(_ context.Context, limit int) ([]anansi.DeadLetterRecord, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := min(limit, len(d.records))
	out := make([]anansi.DeadLetterRecord, n)
	copy(out, d.records[:n])
	return out, nil
}

func (d *stubDLQ) Close() error { return nil }

type stubEventListener struct {
	mu      sync.Mutex
	events  []anansi.TaskEvent
	onEvent func(anansi.TaskEvent)
}

func (l *stubEventListener) OnTaskEvent(_ context.Context, ev anansi.TaskEvent) error {
	l.mu.Lock()
	l.events = append(l.events, ev)
	l.mu.Unlock()
	if l.onEvent != nil {
		l.onEvent(ev)
	}
	return nil
}

type stubPolicyProvider struct {
	constraintsFn func(req *anansi.Request, proxy *anansi.ProxyEndpoint, targetIP string) []anansi.RateConstraint
}

func (p *stubPolicyProvider) ResolveBucket(req *anansi.Request) string {
	return "example.com"
}

func (p *stubPolicyProvider) ResolveConstraints(req *anansi.Request, proxy *anansi.ProxyEndpoint, targetIP string) []anansi.RateConstraint {
	if p.constraintsFn != nil {
		return p.constraintsFn(req, proxy, targetIP)
	}
	return []anansi.RateConstraint{{
		Scope: anansi.ScopeDomain,
		Key:   "example.com",
		Rule:  anansi.RateRule{Rate: 10, Burst: 10, MaxConcurrency: 1},
	}}
}

type stubRateLimiter struct {
	reserveFn func(ctx context.Context, constraints []anansi.RateConstraint) (anansi.PaceDecision, error)
	acquireFn func(ctx context.Context, constraints []anansi.RateConstraint, ttl time.Duration) (func(context.Context) error, error)
	mu        sync.Mutex
	feedbacks []anansi.RateFeedback
}

func (r *stubRateLimiter) ReservePacing(ctx context.Context, constraints []anansi.RateConstraint) (anansi.PaceDecision, error) {
	if r.reserveFn != nil {
		return r.reserveFn(ctx, constraints)
	}
	return anansi.PaceDecision{Allowed: true}, nil
}

func (r *stubRateLimiter) AcquireSlot(ctx context.Context, constraints []anansi.RateConstraint, ttl time.Duration) (func(context.Context) error, error) {
	if r.acquireFn != nil {
		return r.acquireFn(ctx, constraints, ttl)
	}
	return func(context.Context) error { return nil }, nil
}

func (r *stubRateLimiter) Observe(_ context.Context, fb anansi.RateFeedback) error {
	r.mu.Lock()
	r.feedbacks = append(r.feedbacks, fb)
	r.mu.Unlock()
	return nil
}

func (r *stubRateLimiter) Close() error { return nil }

type stubProxyPool struct {
	cands    []anansi.ProxyEndpoint
	mu       sync.Mutex
	outcomes []anansi.ProxyOutcome
	sampled  atomic.Int32
}

func (p *stubProxyPool) SampleCandidates(_ context.Context, _ string, k int) ([]anansi.ProxyEndpoint, error) {
	p.sampled.Add(1)
	if len(p.cands) == 0 {
		return nil, nil
	}
	n := min(k, len(p.cands))
	out := make([]anansi.ProxyEndpoint, n)
	copy(out, p.cands[:n])
	return out, nil
}

func (p *stubProxyPool) Report(_ context.Context, outcome anansi.ProxyOutcome) {
	p.mu.Lock()
	p.outcomes = append(p.outcomes, outcome)
	p.mu.Unlock()
}

func (p *stubProxyPool) Close() error { return nil }

type funcSpider struct {
	name     string
	seeds    []*anansi.Request
	register func(r *anansi.Router)
	validate func(ctx context.Context, resp *anansi.Response) error
}

func (s *funcSpider) Name() string { return s.name }

func (s *funcSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		for _, req := range s.seeds {
			if !yield(req, nil) {
				return
			}
		}
	}
}

func (s *funcSpider) Register(r *anansi.Router) { s.register(r) }

type validatingSpider struct {
	*funcSpider
}

func (v *validatingSpider) Validate(ctx context.Context, resp *anansi.Response) error {
	if v.validate != nil {
		return v.validate(ctx, resp)
	}
	return nil
}

type tableAItem struct {
	ID   int64  `anansi:"id,pk"`
	Name string `anansi:"name"`
}

func (tableAItem) TableName() string { return "table_a" }

type tableBItem struct {
	ID    int64  `anansi:"id,pk"`
	Label string `anansi:"label"`
}

func (tableBItem) TableName() string { return "table_b" }

// --- Deterministic synctest Engine tests ---

func TestEngineMultiTableCommitBarrierAndPostAckDedup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logMu sync.Mutex
		var timeline []string
		record := func(ev string) {
			logMu.Lock()
			timeline = append(timeline, ev)
			logMu.Unlock()
		}

		frontier := newStubFrontier()
		frontier.onEvent = record
		filter := newStubFilter()
		filter.onEvent = record
		events := &stubEventListener{
			onEvent: func(ev anansi.TaskEvent) {
				record("event:" + ev.Kind.String())
			},
		}

		tableBStarted := make(chan struct{})
		releaseTableB := make(chan struct{})
		var batchesMu sync.Mutex
		var writtenBatches []*anansi.ItemBatch

		pipe := &stubPipeline{
			fn: func(_ context.Context, batch *anansi.ItemBatch) error {
				if batch.Table == "table_b" {
					close(tableBStarted)
					<-releaseTableB
				}
				batchesMu.Lock()
				writtenBatches = append(writtenBatches, batch)
				batchesMu.Unlock()
				record("write:" + batch.Table)
				return nil
			},
		}

		dl := &stubDownloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{
					Request:    attempt.Request,
					StatusCode: http.StatusOK,
					Body:       []byte("ok"),
				}, nil
			},
		}

		parentReq := anansi.NewRequest("https://example.com/parent", anansi.WithRootTaskID("root-1"))
		spider := &funcSpider{
			name:  "multi-table",
			seeds: []*anansi.Request{parentReq},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, scope *anansi.Scope, _ *anansi.Response) error {
					if scope.Request().URL == "https://example.com/child" {
						return nil
					}
					if err := scope.EmitItem(tableAItem{ID: 1, Name: "alpha"}); err != nil {
						return err
					}
					if err := scope.EmitItem(tableBItem{ID: 2, Label: "beta"}); err != nil {
						return err
					}
					if err := scope.EmitRequest(anansi.NewRequest("https://example.com/child")); err != nil {
						return err
					}
					scope.AfterItems(func(context.Context) error {
						record("after_items")
						return nil
					})
					scope.AfterRequests(func(context.Context) error {
						record("after_requests")
						return nil
					})
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(2),
			anansi.WithFrontier(frontier),
			anansi.WithDownloader(dl),
			anansi.WithPipeline(pipe),
			anansi.WithFilter(filter),
			anansi.WithEventListener(events),
			anansi.WithItemBatchSize(2),
			anansi.WithItemFlushInterval(50*time.Millisecond),
			anansi.WithRequestBatchSize(1),
			anansi.WithRequestFlushInterval(50*time.Millisecond),
			anansi.WithPollInterval(10*time.Millisecond),
		)

		runDone := make(chan error, 1)
		go func() {
			runDone <- eng.Run(context.Background(), spider)
		}()

		// Wait until table_b is blocked inside Pipeline.WriteBatch.
		<-tableBStarted
		synctest.Wait()

		// Parent lease MUST NOT be acked or added to BloomFilter while table_b is uncommitted!
		frontier.mu.Lock()
		parentAckedEarly := false
		for _, a := range frontier.acked {
			if a.ID == parentReq.ID {
				parentAckedEarly = true
			}
		}
		frontier.mu.Unlock()
		if parentAckedEarly {
			t.Fatal("parent lease was Acked BEFORE table_b committed")
		}

		parentFP, _ := parentReq.Fingerprint()
		filter.mu.Lock()
		parentFilteredEarly := filter.seen[parentFP]
		filter.mu.Unlock()
		if parentFilteredEarly {
			t.Fatal("Filter.AddBatch was called BEFORE AckBatch succeeded (Invariant 4 violation)")
		}

		// Release table_b and wait for full completion.
		close(releaseTableB)
		if err := <-runDone; err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}

		// Verify columnar ItemBatches were constructed for both tables.
		batchesMu.Lock()
		if len(writtenBatches) != 2 {
			batchesMu.Unlock()
			t.Fatalf("expected 2 columnar batches, got %d", len(writtenBatches))
		}
		batchesMu.Unlock()

		// Verify strict ordering for parent:
		// write:table_b -> after_items -> ack -> filter_add (never filter_add before ack).
		logMu.Lock()
		tl := slices.Clone(timeline)
		logMu.Unlock()

		idxWriteB := slices.Index(tl, "write:table_b")
		idxAfterItems := slices.Index(tl, "after_items")
		if idxWriteB == -1 || idxAfterItems == -1 || idxWriteB > idxAfterItems {
			t.Fatalf("expected write:table_b before after_items; timeline=%v", tl)
		}

		// Find first ack AFTER write:table_b (the parent's ack) and its subsequent filter_add.
		idxParentAck := -1
		for i := idxAfterItems + 1; i < len(tl); i++ {
			if tl[i] == "ack" {
				idxParentAck = i
				break
			}
		}
		if idxParentAck == -1 {
			t.Fatalf("expected parent ack strictly after after_items; timeline=%v", tl)
		}

		// Verify every filter_add follows an ack (count of acks >= count of filter_adds at every prefix).
		acks, adds := 0, 0
		for _, ev := range tl {
			if ev == "ack" {
				acks++
			}
			if ev == "filter_add" {
				adds++
				if adds > acks {
					t.Fatalf("Filter.AddBatch observed before AckBatch; timeline=%v", tl)
				}
			}
		}
		if adds != 2 {
			t.Fatalf("expected 2 post-ack filter adds (parent + child), got %d; timeline=%v", adds, tl)
		}
	})
}

func TestEngineNackDeferPreservesFailuresAndNackRetryExhaustsToDLQ(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontier := newStubFrontier()
		filter := newStubFilter()
		dlq := &stubDLQ{}
		events := &stubEventListener{}

		var paceCalls atomic.Int32
		var slotCalls atomic.Int32
		rl := &stubRateLimiter{
			reserveFn: func(_ context.Context, constraints []anansi.RateConstraint) (anansi.PaceDecision, error) {
				n := paceCalls.Add(1)
				if n == 1 {
					// Not allowed -> NackDefer + CooldownBucket.
					return anansi.PaceDecision{
						Allowed:   false,
						Wait:      50 * time.Millisecond,
						LimitedBy: constraints[0],
					}, nil
				}
				if n == 2 {
					// Wait > MaxInlineWait -> NackDefer + CooldownBucket.
					return anansi.PaceDecision{
						Allowed:   true,
						Wait:      500 * time.Millisecond,
						LimitedBy: constraints[0],
					}, nil
				}
				return anansi.PaceDecision{Allowed: true}, nil
			},
			acquireFn: func(_ context.Context, _ []anansi.RateConstraint, _ time.Duration) (func(context.Context) error, error) {
				if slotCalls.Add(1) == 1 {
					// Slot saturated -> NackDefer.
					return nil, &anansi.EgressSaturatedError{RetryAfter: 20 * time.Millisecond}
				}
				return func(context.Context) error { return nil }, nil
			},
		}

		var downloadAttempts atomic.Int32
		var seenHeaders []string
		dl := &stubDownloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				downloadAttempts.Add(1)
				seenHeaders = append(seenHeaders, attempt.Request.Headers.Get("X-Attempt-Mutated"))
				return nil, anansi.Retry(errors.New("upstream 503"), anansi.WithRetryAfter(10*time.Millisecond))
			},
		}

		// Middleware mutates Headers on attempt.Request; CloneForAttempt must prevent pollution across retries!
		mutatingMW := func(next anansi.DownloadFunc) anansi.DownloadFunc {
			return func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				if attempt.Request.Headers == nil {
					attempt.Request.Headers = make(http.Header)
				}
				resp, err := next(ctx, attempt)
				attempt.Request.Headers.Set("X-Attempt-Mutated", "polluted")
				return resp, err
			}
		}

		req := anansi.NewRequest(
			"https://example.com/flaky",
			anansi.WithMaxRetries(2),
			anansi.WithRootTaskID("task-flaky"),
		)

		spider := &funcSpider{
			name:  "retry-spider",
			seeds: []*anansi.Request{req},
			register: func(r *anansi.Router) {
				r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithMaxInlineWait(100*time.Millisecond),
			anansi.WithFrontier(frontier),
			anansi.WithPolicyProvider(&stubPolicyProvider{}),
			anansi.WithRateLimiter(rl),
			anansi.WithDownloader(dl),
			anansi.WithMiddleware(mutatingMW),
			anansi.WithFilter(filter),
			anansi.WithDeadLetterSink(dlq),
			anansi.WithEventListener(events),
			anansi.WithPollInterval(10*time.Millisecond),
		)

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}

		// 3 deferrals + 3 failed download attempts (initial + 2 retries).
		if got := downloadAttempts.Load(); got != 3 {
			t.Fatalf("downloadAttempts = %d, want 3 (1 initial + 2 retries)", got)
		}

		// Verify CloneForAttempt prevented middleware mutations from leaking to retries.
		for i, hdr := range seenHeaders {
			if hdr != "" {
				t.Fatalf("attempt %d saw mutated header %q; CloneForAttempt isolation broken", i+1, hdr)
			}
		}

		frontier.mu.Lock()
		nacked := slices.Clone(frontier.nacked)
		cooldowns := slices.Clone(frontier.cooldowns)
		frontier.mu.Unlock()

		var defers, retries, deadLetters int
		for _, n := range nacked {
			switch n.Action {
			case anansi.NackDefer:
				defers++
				if n.Lease.Failures != 0 {
					t.Fatalf("Invariant 3 violated: NackDefer saw Failures=%d, want 0", n.Lease.Failures)
				}
			case anansi.NackRetry:
				retries++
			case anansi.NackDeadLetter:
				deadLetters++
			}
		}
		if defers != 3 || retries != 2 || deadLetters != 1 {
			t.Fatalf("nack counts: defers=%d retries=%d deadLetters=%d, want 3, 2, 1", defers, retries, deadLetters)
		}
		if len(cooldowns) != 2 {
			t.Fatalf("expected 2 domain CooldownBucket calls, got %d", len(cooldowns))
		}

		// DeadLetterSink recorded the exhausted request and Filter was NEVER written.
		if len(dlq.records) != 1 || dlq.records[0].Request.ID != req.ID || dlq.records[0].Failures != 3 {
			t.Fatalf("unexpected DLQ records: %+v", dlq.records)
		}
		if len(filter.added) != 0 {
			t.Fatalf("Filter.AddBatch must NOT be called for dead-lettered requests, got %v", filter.added)
		}
		if len(events.events) != 1 || events.events[0].Kind != anansi.TaskDeadLettered || events.events[0].RootTaskID != "task-flaky" {
			t.Fatalf("unexpected events: %+v", events.events)
		}
	})
}

func TestEngineValidatorDropAndFatal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontier := newStubFrontier()
		dlq := &stubDLQ{}

		dl := &stubDownloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
			},
		}

		var handlerCalls atomic.Int32
		spider := &validatingSpider{
			funcSpider: &funcSpider{
				name: "validator-spider",
				seeds: []*anansi.Request{
					anansi.NewRequest("https://example.com/drop"),
					anansi.NewRequest("https://example.com/fatal"),
				},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
						handlerCalls.Add(1)
						return nil
					})
				},
				validate: func(_ context.Context, resp *anansi.Response) error {
					if resp.Request.URL == "https://example.com/drop" {
						return anansi.ErrDrop
					}
					return anansi.Fatal(errors.New("blocked permanently"))
				},
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(2),
			anansi.WithFrontier(frontier),
			anansi.WithDownloader(dl),
			anansi.WithDeadLetterSink(dlq),
			anansi.WithPollInterval(10*time.Millisecond),
		)

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}
		if handlerCalls.Load() != 0 {
			t.Fatalf("handler must not run when Validator rejects response, got %d calls", handlerCalls.Load())
		}
		if len(frontier.acked) != 1 || frontier.acked[0].Request.URL != "https://example.com/drop" {
			t.Fatalf("expected ErrDrop request to be Acked, got %+v", frontier.acked)
		}
		if len(dlq.records) != 1 || dlq.records[0].Request.URL != "https://example.com/fatal" {
			t.Fatalf("expected Fatal request in DLQ without retries, got %+v", dlq.records)
		}
	})
}

func TestEngineScopeFetchNoDeadlockAtConcurrencyOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontier := newStubFrontier()

		// Strict 1-slot concurrency limiter to verify Invariant 1 (slot released BEFORE Handler/Scope.Fetch).
		var activeSlots atomic.Int32
		rl := &stubRateLimiter{
			acquireFn: func(_ context.Context, _ []anansi.RateConstraint, _ time.Duration) (func(context.Context) error, error) {
				if activeSlots.Add(1) > 1 {
					activeSlots.Add(-1)
					return nil, &anansi.EgressSaturatedError{RetryAfter: 10 * time.Millisecond}
				}
				return func(context.Context) error {
					activeSlots.Add(-1)
					return nil
				}, nil
			},
		}

		dl := &stubDownloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				if activeSlots.Load() != 1 {
					t.Errorf("expected concurrency slot held during Download, active=%d", activeSlots.Load())
				}
				return &anansi.Response{
					Request:    attempt.Request,
					StatusCode: http.StatusOK,
					Body:       []byte("body:" + attempt.Request.URL),
				}, nil
			},
		}

		var subFetchBody string
		spider := &funcSpider{
			name:  "subfetch-spider",
			seeds: []*anansi.Request{anansi.NewRequest("https://example.com/main")},
			register: func(r *anansi.Router) {
				r.Default(func(ctx context.Context, scope *anansi.Scope, _ *anansi.Response) error {
					// Slot MUST already be released before Handler runs!
					if activeSlots.Load() != 0 {
						t.Errorf("Invariant 1 violated: concurrency slot still held inside Handler")
					}
					subResp, err := scope.Fetch(ctx, anansi.NewRequest("https://example.com/api/sub"))
					if err != nil {
						return err
					}
					defer subResp.Close()
					subFetchBody = subResp.Text()
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithFrontier(frontier),
			anansi.WithPolicyProvider(&stubPolicyProvider{}),
			anansi.WithRateLimiter(rl),
			anansi.WithDownloader(dl),
			anansi.WithPollInterval(10*time.Millisecond),
		)

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}
		if subFetchBody != "body:https://example.com/api/sub" {
			t.Fatalf("Scope.Fetch body = %q, want %q", subFetchBody, "body:https://example.com/api/sub")
		}
	})
}

func TestEngineLeaseHeartbeatExtendBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontier := newStubFrontier()
		dl := &stubDownloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
			},
		}

		req := anansi.NewRequest("https://example.com/slow-parse")
		spider := &funcSpider{
			name:  "heartbeat-spider",
			seeds: []*anansi.Request{req},
			register: func(r *anansi.Router) {
				r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
					// LeaseTTL is 300ms -> heartbeat interval is 100ms.
					// Sleeping 350ms in virtual time must trigger >= 3 ExtendBatch calls.
					time.Sleep(350 * time.Millisecond)
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithLeaseTTL(300*time.Millisecond),
			anansi.WithFrontier(frontier),
			anansi.WithDownloader(dl),
			anansi.WithPollInterval(10*time.Millisecond),
		)

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}

		frontier.mu.Lock()
		extCount := len(frontier.extended)
		frontier.mu.Unlock()
		if extCount < 3 {
			t.Fatalf("expected >= 3 ExtendBatch heartbeat renewals, got %d", extCount)
		}
	})
}

func TestEngineTwoPhaseGracefulShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontier := newStubFrontier()
		filter := newStubFilter()

		worker1InHandler := make(chan struct{})
		worker2InDownload := make(chan struct{})
		releaseHandler := make(chan struct{})

		var itemsWritten atomic.Int32
		var pipeSawCanceled atomic.Bool

		pipe := &stubPipeline{
			fn: func(ctx context.Context, batch *anansi.ItemBatch) error {
				// Simulate slow pipeline write during Phase 2 drain.
				time.Sleep(150 * time.Millisecond)
				if ctx.Err() != nil {
					pipeSawCanceled.Store(true)
				}
				itemsWritten.Add(int32(batch.RowCount))
				return nil
			},
		}

		dl := &stubDownloader{
			fn: func(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				if attempt.Request.URL == "https://example.com/slow-download" {
					close(worker2InDownload)
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
			},
		}

		req1 := anansi.NewRequest("https://example.com/in-flight-parse")
		req2 := anansi.NewRequest("https://example.com/slow-download")

		spider := &funcSpider{
			name:  "shutdown-spider",
			seeds: []*anansi.Request{req1, req2},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, scope *anansi.Scope, _ *anansi.Response) error {
					close(worker1InHandler)
					<-releaseHandler
					return scope.EmitItem(tableAItem{ID: 10, Name: "drained"})
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(2),
			anansi.WithShutdownTimeout(2*time.Second),
			anansi.WithItemBatchSize(10),
			anansi.WithItemFlushInterval(10*time.Second),
			anansi.WithFrontier(frontier),
			anansi.WithDownloader(dl),
			anansi.WithPipeline(pipe),
			anansi.WithFilter(filter),
			anansi.WithPollInterval(10*time.Millisecond),
		)

		rootCtx, cancelRoot := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() {
			runDone <- eng.Run(rootCtx, spider)
		}()

		// Wait until req1 is in Handler and req2 is blocked in Download.
		<-worker1InHandler
		<-worker2InDownload

		// Phase 1: cancel rootCtx -> req2 download aborts & defers; req1 finishes and drains under drainCtx!
		cancelRoot()
		close(releaseHandler)

		err := <-runDone
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Engine.Run err = %v, want context.Canceled", err)
		}

		if itemsWritten.Load() != 1 {
			t.Fatalf("itemsWritten = %d, want 1 (in-flight item must drain)", itemsWritten.Load())
		}
		if pipeSawCanceled.Load() {
			t.Fatal("Pipeline.WriteBatch saw canceled context during Phase 2 drain")
		}

		// Verify req1 was Acked + added to Filter, and req2 was NackDefer'd with Failures == 0.
		frontier.mu.Lock()
		acked := slices.Clone(frontier.acked)
		nacked := slices.Clone(frontier.nacked)
		frontier.mu.Unlock()

		if len(acked) != 1 || acked[0].ID != req1.ID {
			t.Fatalf("expected req1 Acked during drain, got %+v", acked)
		}
		if len(nacked) != 1 || nacked[0].Lease.ID != req2.ID || nacked[0].Action != anansi.NackDefer || nacked[0].Lease.Failures != 0 {
			t.Fatalf("expected req2 NackDefer with Failures=0, got %+v", nacked)
		}
		fp1, _ := req1.Fingerprint()
		if !filter.seen[fp1] {
			t.Fatal("expected drained req1 to be recorded in Filter post-Ack")
		}
	})
}

func TestEngineDebugModeAndProxyPowerOfKAndRenderDownloader(t *testing.T) {
	t.Run("WithDebug overrides concurrency, disables filter/proxy, injects single request", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := newStubFrontier()
			filter := newStubFilter()
			proxyPool := &stubProxyPool{cands: []anansi.ProxyEndpoint{{ID: "p1", URL: "http://p1"}}}

			debugReq := anansi.NewRequest("https://example.com/debug-only")
			fp, _ := debugReq.Fingerprint()
			// Pre-mark debugReq as already seen in Filter: Debug mode must disable Filter!
			filter.seen[fp] = true

			var handledURLs []string
			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				},
			}
			spider := &funcSpider{
				name:  "debug-spider",
				seeds: []*anansi.Request{anansi.NewRequest("https://example.com/ignored-seed")},
				register: func(r *anansi.Router) {
					r.Default(func(_ context.Context, scope *anansi.Scope, _ *anansi.Response) error {
						handledURLs = append(handledURLs, scope.Request().URL)
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(8),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithFilter(filter),
				anansi.WithProxyPool(proxyPool),
				anansi.WithDebug(anansi.DebugOptions{
					MaxRequests: 1,
					Request:     debugReq,
				}),
				anansi.WithPollInterval(10*time.Millisecond),
			)

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			if !slices.Equal(handledURLs, []string{"https://example.com/debug-only"}) {
				t.Fatalf("handledURLs = %v, want [https://example.com/debug-only]", handledURLs)
			}
			if proxyPool.sampled.Load() != 0 {
				t.Fatal("ProxyPool must be disabled in Debug mode")
			}
		})
	})

	t.Run("Power-of-K proxy selection and RenderDownloader routing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := newStubFrontier()
			proxyPool := &stubProxyPool{
				cands: []anansi.ProxyEndpoint{
					{ID: "proxy-throttled", URL: "http://10.0.0.1:8080"},
					{ID: "proxy-healthy", URL: "http://10.0.0.2:8080"},
				},
			}
			policy := &stubPolicyProvider{
				constraintsFn: func(_ *anansi.Request, proxy *anansi.ProxyEndpoint, _ string) []anansi.RateConstraint {
					key := "direct"
					if proxy != nil {
						key = proxy.ID
					}
					return []anansi.RateConstraint{{Scope: anansi.ScopeEgressIP, Key: key}}
				},
			}
			rl := &stubRateLimiter{
				reserveFn: func(_ context.Context, constraints []anansi.RateConstraint) (anansi.PaceDecision, error) {
					if constraints[0].Key == "proxy-throttled" {
						return anansi.PaceDecision{Allowed: false, Wait: time.Second, LimitedBy: constraints[0]}, nil
					}
					return anansi.PaceDecision{Allowed: true}, nil
				},
			}

			var httpUsed, renderUsed atomic.Int32
			var chosenProxyID string
			httpDL := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					httpUsed.Add(1)
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				},
			}
			renderDL := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					renderUsed.Add(1)
					if attempt.Proxy != nil {
						chosenProxyID = attempt.Proxy.ID
					}
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				},
			}

			spider := &funcSpider{
				name: "render-proxy-spider",
				seeds: []*anansi.Request{
					anansi.NewRequest("https://example.com/spa", anansi.WithRender(true)),
				},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFrontier(frontier),
				anansi.WithPolicyProvider(policy),
				anansi.WithRateLimiter(rl),
				anansi.WithProxyPool(proxyPool),
				anansi.WithDownloader(httpDL),
				anansi.WithRenderDownloader(renderDL),
				anansi.WithPollInterval(10*time.Millisecond),
			)

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			if renderUsed.Load() != 1 || httpUsed.Load() != 0 {
				t.Fatalf("renderUsed=%d httpUsed=%d, want 1 and 0", renderUsed.Load(), httpUsed.Load())
			}
			if chosenProxyID != "proxy-healthy" {
				t.Fatalf("Power-of-K chose %q, want proxy-healthy", chosenProxyID)
			}
			if len(proxyPool.outcomes) != 1 || !proxyPool.outcomes[0].Success || proxyPool.outcomes[0].ProxyID != "proxy-healthy" {
				t.Fatalf("unexpected proxy outcomes: %+v", proxyPool.outcomes)
			}
			if len(rl.feedbacks) != 1 || rl.feedbacks[0].StatusCode != http.StatusOK {
				t.Fatalf("unexpected rate feedback: %+v", rl.feedbacks)
			}
		})
	})
}

func TestEngineReentrantAfterItemsAndAfterRequestsNoDeadlockOrPanic(t *testing.T) {
	t.Run("AfterItems emits cross-group child Request and >ChannelSize same-group Items at MaxFlushWorkers=1", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := newStubFrontier()
			childPushStarted := make(chan struct{})
			releaseChildPush := make(chan struct{})

			frontier.onPush = func(_ context.Context, reqs []*anansi.Request) error {
				for _, r := range reqs {
					if r.URL == "https://example.com/reentrant-child" {
						close(childPushStarted)
						<-releaseChildPush
					}
				}
				return nil
			}

			var itemsWritten atomic.Int32
			pipe := &stubPipeline{
				fn: func(_ context.Context, batch *anansi.ItemBatch) error {
					itemsWritten.Add(int32(batch.RowCount))
					return nil
				},
			}
			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				},
			}

			const extraItems = 300 // exceeds default ChannelSize (256) with MaxFlushWorkers=1
			var childHandled atomic.Bool
			parentReq := anansi.NewRequest("https://example.com/parent")

			spider := &funcSpider{
				name:  "reentrant-hooks",
				seeds: []*anansi.Request{parentReq},
				register: func(r *anansi.Router) {
					r.Default(func(_ context.Context, scope *anansi.Scope, _ *anansi.Response) error {
						if scope.Request().URL == "https://example.com/reentrant-child" {
							childHandled.Store(true)
							return nil
						}
						// Emit 1 item and 0 requests so reqGroup settles immediately on handler return.
						if err := scope.EmitItem(tableAItem{ID: 1, Name: "seed"}); err != nil {
							return err
						}
						scope.AfterItems(func(context.Context) error {
							// Cross-group emit after reqGroup already settled!
							if err := scope.EmitRequest(anansi.NewRequest("https://example.com/reentrant-child")); err != nil {
								return err
							}
							// Same-group emit exceeding ChannelSize at MaxFlushWorkers=1!
							for i := range extraItems {
								if err := scope.EmitItem(tableAItem{ID: int64(i + 2), Name: "follow"}); err != nil {
									return err
								}
							}
							return nil
						})
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFlushWorkers(1),
				anansi.WithItemBatchSize(1),
				anansi.WithRequestBatchSize(1),
				anansi.WithItemFlushInterval(20*time.Millisecond),
				anansi.WithRequestFlushInterval(20*time.Millisecond),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithPipeline(pipe),
				anansi.WithPollInterval(10*time.Millisecond),
			)

			runDone := make(chan error, 1)
			go func() { runDone <- eng.Run(context.Background(), spider) }()

			// Wait until the re-entrant child request is in-flight inside Frontier.PushBatch.
			<-childPushStarted
			synctest.Wait()

			// Parent lease MUST NOT be acked before the cross-group child request commits!
			frontier.mu.Lock()
			for _, a := range frontier.acked {
				if a.ID == parentReq.ID {
					frontier.mu.Unlock()
					t.Fatal("parent lease was Acked BEFORE cross-group AfterItems request committed")
				}
			}
			frontier.mu.Unlock()

			close(releaseChildPush)
			if err := <-runDone; err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}

			if got := itemsWritten.Load(); got != 1+extraItems {
				t.Fatalf("itemsWritten = %d, want %d", got, 1+extraItems)
			}
			if !childHandled.Load() {
				t.Fatal("re-entrant child request was not processed (PendingWork settled prematurely)")
			}
		})
	})

	t.Run("Phase 2 Drain drains cross-buffer AfterItems -> EmitRequest -> AfterRequests -> EmitItem chain", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := newStubFrontier()
			var itemsWritten atomic.Int32
			pipe := &stubPipeline{
				fn: func(_ context.Context, batch *anansi.ItemBatch) error {
					itemsWritten.Add(int32(batch.RowCount))
					return nil
				},
			}
			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				},
			}

			inHandler := make(chan struct{})
			releaseHandler := make(chan struct{})
			parentReq := anansi.NewRequest("https://example.com/drain-chain")

			spider := &funcSpider{
				name:  "drain-reentrant",
				seeds: []*anansi.Request{parentReq},
				register: func(r *anansi.Router) {
					r.Default(func(_ context.Context, scope *anansi.Scope, _ *anansi.Response) error {
						close(inHandler)
						<-releaseHandler
						if err := scope.EmitItem(tableAItem{ID: 1, Name: "wave1"}); err != nil {
							return err
						}
						scope.AfterItems(func(context.Context) error {
							scope.AfterRequests(func(context.Context) error {
								return scope.EmitItem(tableBItem{ID: 2, Label: "wave3-from-after-requests"})
							})
							return scope.EmitRequest(anansi.NewRequest("https://example.com/wave2-req"))
						})
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFlushWorkers(1),
				anansi.WithItemBatchSize(10),
				anansi.WithItemFlushInterval(10*time.Second),
				anansi.WithRequestBatchSize(10),
				anansi.WithRequestFlushInterval(10*time.Second),
				anansi.WithShutdownTimeout(2*time.Second),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithPipeline(pipe),
				anansi.WithPollInterval(10*time.Millisecond),
			)

			runDone := make(chan error, 1)
			go func() { runDone <- eng.Run(context.Background(), spider) }()

			<-inHandler
			eng.Stop()
			close(releaseHandler)

			if err := <-runDone; err != nil {
				t.Fatalf("Engine.Run after Stop failed: %v", err)
			}

			if got := itemsWritten.Load(); got != 2 {
				t.Fatalf("itemsWritten = %d, want 2 (wave1 + wave3)", got)
			}
			frontier.mu.Lock()
			ackedCount := len(frontier.acked)
			readyCount := len(frontier.ready)
			frontier.mu.Unlock()
			if ackedCount != 1 || readyCount != 1 {
				t.Fatalf("acked=%d ready=%d, want 1 acked parent and 1 persisted wave2 child", ackedCount, readyCount)
			}
		})
	})
}

func TestEngineShutdownTimeoutBoundsSlowHandlerAndBackpressuredSubmitWithNackDefer(t *testing.T) {
	t.Run("Slow handler bounded by ShutdownTimeout routes to NackDefer with live cleanup ctx", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := newStubFrontier()
			dlq := &stubDLQ{}

			var nackSawCanceledCtx atomic.Bool
			frontier.onNack = func(ctx context.Context, _ []anansi.NackDecision) error {
				if ctx.Err() != nil {
					nackSawCanceledCtx.Store(true)
					return ctx.Err()
				}
				return nil
			}

			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				},
			}

			inHandler := make(chan struct{})
			req := anansi.NewRequest("https://example.com/slow-handler")
			spider := &funcSpider{
				name:  "slow-handler-shutdown",
				seeds: []*anansi.Request{req},
				register: func(r *anansi.Router) {
					r.Default(func(ctx context.Context, _ *anansi.Scope, _ *anansi.Response) error {
						close(inHandler)
						<-ctx.Done()
						return ctx.Err()
					})
				},
			}

			const shutdownTimeout = 150 * time.Millisecond
			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithShutdownTimeout(shutdownTimeout),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithPollInterval(10*time.Millisecond),
			)

			runDone := make(chan error, 1)
			go func() { runDone <- eng.Run(context.Background(), spider) }()

			<-inHandler
			startStop := time.Now()
			eng.Stop()

			err := <-runDone
			elapsed := time.Since(startStop)

			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Engine.Run err = %v, want DeadlineExceeded", err)
			}
			if elapsed != shutdownTimeout {
				t.Fatalf("shutdown elapsed = %v, want exactly %v", elapsed, shutdownTimeout)
			}
			if nackSawCanceledCtx.Load() {
				t.Fatal("Frontier.NackBatch received an expired/canceled context during shutdown cleanup")
			}

			frontier.mu.Lock()
			nacked := slices.Clone(frontier.nacked)
			frontier.mu.Unlock()
			if len(nacked) != 1 || nacked[0].Action != anansi.NackDefer || nacked[0].Lease.Failures != 0 {
				t.Fatalf("expected 1 NackDefer with Failures=0, got %+v", nacked)
			}
			if len(dlq.records) != 0 {
				t.Fatalf("shutdown-interrupted lease MUST NOT be dead-lettered, got DLQ=%+v", dlq.records)
			}
		})
	})

	t.Run("Backpressured EmitItem during shutdown respects ShutdownTimeout and defers lease", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := newStubFrontier()
			dlq := &stubDLQ{}

			var nackSawCanceledCtx atomic.Bool
			frontier.onNack = func(ctx context.Context, _ []anansi.NackDecision) error {
				if ctx.Err() != nil {
					nackSawCanceledCtx.Store(true)
					return ctx.Err()
				}
				return nil
			}

			pipeBlocked := make(chan struct{})
			pipe := &stubPipeline{
				fn: func(ctx context.Context, _ *anansi.ItemBatch) error {
					select {
					case <-pipeBlocked:
					default:
						close(pipeBlocked)
					}
					<-ctx.Done()
					return ctx.Err()
				},
			}
			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				},
			}

			req := anansi.NewRequest("https://example.com/backpressure")
			spider := &funcSpider{
				name:  "backpressure-shutdown",
				seeds: []*anansi.Request{req},
				register: func(r *anansi.Router) {
					r.Default(func(_ context.Context, scope *anansi.Scope, _ *anansi.Response) error {
						// Emit enough items to saturate MaxFlushWorkers=1 + ChannelSize=256 and block Submit.
						for i := range 300 {
							if err := scope.EmitItem(tableAItem{ID: int64(i + 1), Name: "bp"}); err != nil {
								return err
							}
						}
						return nil
					})
				},
			}

			const shutdownTimeout = 100 * time.Millisecond
			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFlushWorkers(1),
				anansi.WithItemBatchSize(1),
				anansi.WithShutdownTimeout(shutdownTimeout),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithPipeline(pipe),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithPollInterval(10*time.Millisecond),
			)

			runDone := make(chan error, 1)
			go func() { runDone <- eng.Run(context.Background(), spider) }()

			// Wait until Pipeline is blocked and handler's EmitItem is blocked under backpressure.
			<-pipeBlocked
			synctest.Wait()

			startStop := time.Now()
			eng.Stop()

			err := <-runDone
			elapsed := time.Since(startStop)

			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Engine.Run err = %v, want DeadlineExceeded", err)
			}
			if elapsed != shutdownTimeout {
				t.Fatalf("shutdown elapsed = %v, want exactly %v", elapsed, shutdownTimeout)
			}
			if nackSawCanceledCtx.Load() {
				t.Fatal("Frontier.NackBatch received canceled context")
			}

			frontier.mu.Lock()
			nacked := slices.Clone(frontier.nacked)
			frontier.mu.Unlock()
			if len(nacked) != 1 || nacked[0].Action != anansi.NackDefer || nacked[0].Lease.Failures != 0 {
				t.Fatalf("expected 1 NackDefer with Failures=0, got %+v", nacked)
			}
			if len(dlq.records) != 0 {
				t.Fatalf("backpressured shutdown-interrupted lease MUST NOT be dead-lettered, got DLQ=%+v", dlq.records)
			}
		})
	})
}

func TestEngineHeartbeatIsolatesAndEvictsLostLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontier := newStubFrontier()
		dl := &stubDownloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
			},
		}

		reqLost := anansi.NewRequest("https://example.com/lost")
		reqHealthy1 := anansi.NewRequest("https://example.com/healthy-1")
		reqHealthy2 := anansi.NewRequest("https://example.com/healthy-2")

		var inHandler atomic.Int32
		allStarted := make(chan struct{})
		releaseHandlers := make(chan struct{})

		spider := &funcSpider{
			name:  "heartbeat-isolation",
			seeds: []*anansi.Request{reqLost, reqHealthy1, reqHealthy2},
			register: func(r *anansi.Router) {
				r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
					if inHandler.Add(1) == 3 {
						close(allStarted)
					}
					<-releaseHandlers
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(3),
			anansi.WithLeaseTTL(300*time.Millisecond), // heartbeat every 100ms
			anansi.WithFrontier(frontier),
			anansi.WithDownloader(dl),
			anansi.WithPollInterval(10*time.Millisecond),
		)

		runDone := make(chan error, 1)
		go func() { runDone <- eng.Run(context.Background(), spider) }()

		<-allStarted

		// Invalidate reqLost's fencing token in Frontier before the first heartbeat tick.
		frontier.mu.Lock()
		delete(frontier.inflight, reqLost.ID)
		frontier.mu.Unlock()

		// Advance across 3 heartbeat ticks (350ms at 100ms interval).
		time.Sleep(350 * time.Millisecond)
		synctest.Wait()

		close(releaseHandlers)
		if err := <-runDone; err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}

		frontier.mu.Lock()
		extended := slices.Clone(frontier.extended)
		extendCalls := make([][]anansi.Lease, len(frontier.extendCalls))
		copy(extendCalls, frontier.extendCalls)
		frontier.mu.Unlock()

		extCount := make(map[string]int)
		for _, l := range extended {
			extCount[l.ID]++
		}
		if extCount[reqLost.ID] != 0 {
			t.Fatalf("expected 0 renewals for lost lease, got %d", extCount[reqLost.ID])
		}
		if extCount[reqHealthy1.ID] < 3 || extCount[reqHealthy2.ID] < 3 {
			t.Fatalf("expected >= 3 renewals for both healthy leases despite lost sibling, got healthy1=%d healthy2=%d",
				extCount[reqHealthy1.ID], extCount[reqHealthy2.ID])
		}

		// After tick 1 evicts reqLost, later ticks must NOT include reqLost in ExtendBatch calls.
		seenLaterBatchWithoutLost := false
		for _, call := range extendCalls {
			if len(call) == 2 {
				hasLost := false
				for _, l := range call {
					if l.ID == reqLost.ID {
						hasLost = true
					}
				}
				if !hasLost {
					seenLaterBatchWithoutLost = true
				}
			}
		}
		if !seenLaterBatchWithoutLost {
			t.Fatalf("expected reqLost to be evicted so subsequent batch ExtendBatch calls only contain the 2 healthy leases; calls=%d", len(extendCalls))
		}
	})
}

func TestEnginePermanent429WithoutRetryAfterAppliesDefaultCooldownAndBoundsDefers(t *testing.T) {
	t.Run("direct egress applies default cooldown and dead-letters after maxThrottleDefers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := newStubFrontier()
			rl := &stubRateLimiter{}
			dlq := &stubDLQ{}

			var hits atomic.Int32
			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					hits.Add(1)
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusTooManyRequests,
						Headers:    make(http.Header),
					}, nil
				},
			}

			spider := &funcSpider{
				name:  "perm-429-direct",
				seeds: []*anansi.Request{anansi.NewRequest("https://example.com/always-429")},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
						t.Error("handler must not be invoked on 429")
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFrontier(frontier),
				anansi.WithPolicyProvider(&stubPolicyProvider{}),
				anansi.WithRateLimiter(rl),
				anansi.WithDownloader(dl),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithPollInterval(5*time.Millisecond),
				anansi.WithMaxThrottleDefers(3),
			)

			start := time.Now()
			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			elapsed := time.Since(start)

			if got := hits.Load(); got != 4 {
				t.Fatalf("download hits = %d, want 4 (3 bounded defers + 1 terminal delivery)", got)
			}
			if elapsed < 3*time.Second {
				t.Fatalf("elapsed = %v, want >= 3s (3 x 1s default throttle cooldown, no 0ms/pollInterval spin)", elapsed)
			}

			frontier.mu.Lock()
			nacked := slices.Clone(frontier.nacked)
			cooldowns := slices.Clone(frontier.cooldowns)
			frontier.mu.Unlock()

			var defers, deadLetters int
			for _, d := range nacked {
				switch d.Action {
				case anansi.NackDefer:
					defers++
					if d.Lease.Failures != 0 {
						t.Fatalf("Invariant 3 violated: NackDefer had Failures=%d, want 0", d.Lease.Failures)
					}
					if d.Delay != time.Second {
						t.Fatalf("NackDefer delay = %v, want 1s default throttle cooldown", d.Delay)
					}
				case anansi.NackDeadLetter:
					deadLetters++
				}
			}
			if defers != 3 || deadLetters != 1 {
				t.Fatalf("nack counts: defers=%d deadLetters=%d, want 3, 1", defers, deadLetters)
			}
			if len(cooldowns) != 3 {
				t.Fatalf("CooldownBucket calls = %d, want 3", len(cooldowns))
			}

			rl.mu.Lock()
			fbs := slices.Clone(rl.feedbacks)
			rl.mu.Unlock()
			if len(fbs) != 4 {
				t.Fatalf("RateLimiter.Observe calls = %d, want 4", len(fbs))
			}
			for i, fb := range fbs {
				if fb.RetryAfter != time.Second {
					t.Fatalf("Observe[%d].RetryAfter = %v, want 1s default throttle cooldown", i, fb.RetryAfter)
				}
			}

			if len(dlq.records) != 1 || dlq.records[0].Deliveries != 4 {
				t.Fatalf("unexpected DLQ records: %+v", dlq.records)
			}
		})
	})

	t.Run("proxy pool applies default cooldown and bounds saturation after proxy eviction", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := newStubFrontier()
			dlq := &stubDLQ{}

			// No WithProxyDefaultCooldown: Engine must pass effective throttle cooldown via Observe -> Report.
			pool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
				{ID: "p1", URL: "http://10.0.0.1:8080"},
			}, anansi.WithMaxFailedTimes(2))
			defer pool.Close()

			var hitTimes []time.Time
			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					hitTimes = append(hitTimes, time.Now())
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusTooManyRequests,
						Headers:    make(http.Header),
					}, nil
				},
			}

			spider := &funcSpider{
				name:  "perm-429-proxy",
				seeds: []*anansi.Request{anansi.NewRequest("https://example.com/proxy-429")},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
						t.Error("handler must not be invoked on 429")
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFrontier(frontier),
				anansi.WithProxyPool(pool),
				anansi.WithDownloader(dl),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithPollInterval(5*time.Millisecond),
				anansi.WithMaxThrottleDefers(5),
			)

			start := time.Now()
			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			elapsed := time.Since(start)

			// Proxy fails twice and is evicted (MaxFailedTimes=2); remaining deferrals hit
			// EgressSaturatedError until maxThrottleDefers=5 is exhausted.
			if len(hitTimes) != 2 {
				t.Fatalf("proxy download hits = %d, want 2 (evicted on 2nd 429)", len(hitTimes))
			}
			if gap := hitTimes[1].Sub(hitTimes[0]); gap < time.Second {
				t.Fatalf("gap between 429 proxy hits = %v, want >= 1s (default cooldown missing)", gap)
			}
			if pool.Len() != 0 {
				t.Fatalf("expected proxy to be evicted (Len=0), got %d", pool.Len())
			}
			if elapsed < 3*time.Second {
				t.Fatalf("elapsed = %v, want >= 3s (cooldown + saturation backoff)", elapsed)
			}

			frontier.mu.Lock()
			nacked := slices.Clone(frontier.nacked)
			frontier.mu.Unlock()
			var defers, deadLetters int
			for _, d := range nacked {
				switch d.Action {
				case anansi.NackDefer:
					defers++
					if d.Lease.Failures != 0 {
						t.Fatalf("Invariant 3 violated: NackDefer had Failures=%d, want 0", d.Lease.Failures)
					}
				case anansi.NackDeadLetter:
					deadLetters++
				}
			}
			if defers != 5 || deadLetters != 1 {
				t.Fatalf("nack counts: defers=%d deadLetters=%d, want 5, 1", defers, deadLetters)
			}
			if len(dlq.records) != 1 || dlq.records[0].Deliveries != 6 {
				t.Fatalf("unexpected DLQ records: %+v", dlq.records)
			}
		})
	})
}

type countingStubFrontier struct {
	*stubFrontier
	dedupMu     sync.Mutex
	activeIDs   map[string]struct{}
	activeFPs   map[string]struct{}
	countCalls  atomic.Int32
	dropped     atomic.Int32
	partialOnce func(reqs []*anansi.Request) (int, error)
}

var _ anansi.CountingFrontier = (*countingStubFrontier)(nil)

func newCountingStubFrontier() *countingStubFrontier {
	return &countingStubFrontier{
		stubFrontier: newStubFrontier(),
		activeIDs:    make(map[string]struct{}),
		activeFPs:    make(map[string]struct{}),
	}
}

func (f *countingStubFrontier) PushBatchWithCount(ctx context.Context, reqs []*anansi.Request) (int, error) {
	f.countCalls.Add(1)
	if f.partialOnce != nil {
		fn := f.partialOnce
		f.partialOnce = nil
		n, err := fn(reqs)
		if n > 0 {
			pushed, _ := f.pushDeduped(ctx, reqs[:n])
			return pushed, err
		}
		return 0, err
	}
	return f.pushDeduped(ctx, reqs)
}

func (f *countingStubFrontier) pushDeduped(ctx context.Context, reqs []*anansi.Request) (int, error) {
	f.dedupMu.Lock()
	var unique []*anansi.Request
	for _, r := range reqs {
		if r == nil {
			continue
		}
		if _, dup := f.activeIDs[r.ID]; dup {
			f.dropped.Add(1)
			continue
		}
		var fp string
		if r.FilterRepeat {
			var err error
			fp, err = r.Fingerprint()
			if err != nil {
				f.dedupMu.Unlock()
				return 0, err
			}
			if _, dup := f.activeFPs[fp]; dup {
				f.dropped.Add(1)
				continue
			}
			f.activeFPs[fp] = struct{}{}
		}
		f.activeIDs[r.ID] = struct{}{}
		unique = append(unique, r)
	}
	f.dedupMu.Unlock()

	if len(unique) == 0 {
		return 0, nil
	}
	if err := f.stubFrontier.PushBatch(ctx, unique); err != nil {
		return 0, err
	}
	return len(unique), nil
}

func (f *countingStubFrontier) AckBatch(ctx context.Context, leases []anansi.Lease) error {
	if err := f.stubFrontier.AckBatch(ctx, leases); err != nil {
		return err
	}
	f.dedupMu.Lock()
	for _, l := range leases {
		delete(f.activeIDs, l.ID)
		if l.Request != nil && l.Request.FilterRepeat {
			if fp, err := l.Request.Fingerprint(); err == nil {
				delete(f.activeFPs, fp)
			}
		}
	}
	f.dedupMu.Unlock()
	return nil
}

func TestEngineCountingFrontierDeduplicationAndPartialPushReconciliation(t *testing.T) {
	t.Run("custom CountingFrontier dedup and intra-batch duplicates terminate cleanly", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := newCountingStubFrontier()
			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				},
			}

			var handledMu sync.Mutex
			handled := make(map[string]int)

			// All 5 seeds fit in one seed batch (RequestBatchSize=5):
			// - filterRequests intra-batch deduplicates /seed-a (FP) and fixed-id (ID), pushing 3 unique seeds.
			// - /seed-a emits duplicate /child-1 (intra-batch dedup) + /seed-b (still active in CountingFrontier).
			// - /seed-b waits on childrenFlushed while in-flight so CountingFrontier deterministically drops
			//   the duplicate /seed-b and returns pushed < len(toPush), exercising PendingWork reconciliation.
			seeds := []*anansi.Request{
				anansi.NewRequest("https://example.com/seed-a", anansi.WithHandler("seed")),
				anansi.NewRequest("https://example.com/seed-a", anansi.WithHandler("seed")), // intra-batch FP dup
				anansi.NewRequest("https://example.com/dup-id-1", anansi.WithID("fixed-id"), anansi.WithHandler("leaf")),
				anansi.NewRequest("https://example.com/dup-id-2", anansi.WithID("fixed-id"), anansi.WithHandler("leaf")), // intra-batch ID dup
				anansi.NewRequest("https://example.com/seed-b", anansi.WithHandler("leaf")),
			}

			childrenFlushed := make(chan struct{})
			var flushCloseOnce sync.Once

			spider := &funcSpider{
				name:  "counting-frontier-spider",
				seeds: seeds,
				register: func(r *anansi.Router) {
					r.Handle("seed", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
						handledMu.Lock()
						handled[resp.Request.URL]++
						handledMu.Unlock()
						_ = scope.EmitRequest(anansi.NewRequest("https://example.com/child-1", anansi.WithHandler("leaf")))
						_ = scope.EmitRequest(anansi.NewRequest("https://example.com/child-1", anansi.WithHandler("leaf")))
						_ = scope.EmitRequest(anansi.NewRequest("https://example.com/seed-b", anansi.WithHandler("leaf")))
						scope.AfterRequests(func(context.Context) error {
							flushCloseOnce.Do(func() { close(childrenFlushed) })
							return nil
						})
						return nil
					})
					r.Handle("leaf", func(ctx context.Context, _ *anansi.Scope, resp *anansi.Response) error {
						if resp.Request.URL == "https://example.com/seed-b" {
							select {
							case <-childrenFlushed:
							case <-ctx.Done():
								return ctx.Err()
							}
						}
						handledMu.Lock()
						handled[resp.Request.URL]++
						handledMu.Unlock()
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithRequestBatchSize(5),
				anansi.WithRequestFlushInterval(10*time.Millisecond),
				anansi.WithPollInterval(5*time.Millisecond),
			)

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			if frontier.countCalls.Load() == 0 {
				t.Fatal("expected CountingFrontier.PushBatchWithCount to be called")
			}
			if frontier.dropped.Load() != 1 {
				t.Fatalf("expected CountingFrontier to drop exactly 1 active duplicate (/seed-b), dropped=%d", frontier.dropped.Load())
			}

			want := map[string]int{
				"https://example.com/seed-a":   1,
				"https://example.com/dup-id-1": 1,
				"https://example.com/seed-b":   1,
				"https://example.com/child-1":  1,
			}
			if len(handled) != len(want) {
				t.Fatalf("handled = %v, want %v", handled, want)
			}
			for u, c := range want {
				if handled[u] != c {
					t.Fatalf("handled[%q] = %d, want %d", u, handled[u], c)
				}
			}
		})
	})

	t.Run("intra-batch dedup works on non-CountingFrontier without Filter", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := newStubFrontier() // does NOT implement CountingFrontier
			var pushedCount atomic.Int32
			frontier.onPush = func(_ context.Context, reqs []*anansi.Request) error {
				pushedCount.Add(int32(len(reqs)))
				return nil
			}
			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				},
			}

			var handled atomic.Int32
			spider := &funcSpider{
				name: "intra-batch-non-counting",
				seeds: []*anansi.Request{
					anansi.NewRequest("https://example.com/a"),
					anansi.NewRequest("https://example.com/a"),
					anansi.NewRequest("https://example.com/b", anansi.WithID("dup-id")),
					anansi.NewRequest("https://example.com/c", anansi.WithID("dup-id")),
				},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
						handled.Add(1)
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithRequestBatchSize(10),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			if got := pushedCount.Load(); got != 2 {
				t.Fatalf("PushBatch received %d requests, want 2 after intra-batch dedup", got)
			}
			if got := handled.Load(); got != 2 {
				t.Fatalf("handled = %d, want 2", got)
			}
		})
	})

	t.Run("partial push failure reconciles PendingWork without hang or underflow", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := newCountingStubFrontier()
			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				},
			}

			// First child-batch push (size 2) succeeds for 1 request and fails for the 2nd.
			var armed atomic.Bool
			var handledMu sync.Mutex
			handled := make(map[string]int)

			spider := &funcSpider{
				name:  "partial-push-spider",
				seeds: []*anansi.Request{anansi.NewRequest("https://example.com/parent", anansi.WithHandler("parent"))},
				register: func(r *anansi.Router) {
					r.Handle("parent", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
						if armed.CompareAndSwap(false, true) {
							frontier.partialOnce = func(reqs []*anansi.Request) (int, error) {
								if len(reqs) < 2 {
									return len(reqs), nil
								}
								return 1, errors.New("partial shard failure")
							}
						}
						handledMu.Lock()
						handled[resp.Request.URL]++
						handledMu.Unlock()
						_ = scope.EmitRequest(anansi.NewRequest("https://example.com/child-1", anansi.WithHandler("leaf")))
						_ = scope.EmitRequest(anansi.NewRequest("https://example.com/child-2", anansi.WithHandler("leaf")))
						return nil
					})
					r.Handle("leaf", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
						handledMu.Lock()
						handled[resp.Request.URL]++
						handledMu.Unlock()
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithRequestBatchSize(2),
				anansi.WithRequestFlushInterval(10*time.Millisecond),
				anansi.WithRetryBackoff(10*time.Millisecond),
				anansi.WithPollInterval(5*time.Millisecond),
			)

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}

			if handled["https://example.com/parent"] != 2 {
				t.Fatalf("expected parent to run twice (initial partial failure + retry), got %d", handled["https://example.com/parent"])
			}
			if handled["https://example.com/child-1"] < 1 || handled["https://example.com/child-2"] != 1 {
				t.Fatalf("unexpected child handled counts: %v", handled)
			}
		})
	})
}

func TestEngineNilPointerItemCleanErrorThroughCommitBarrier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontier := newStubFrontier()
		dlq := &stubDLQ{}
		var pipeWrites atomic.Int32
		pipe := &stubPipeline{
			fn: func(context.Context, *anansi.ItemBatch) error {
				pipeWrites.Add(1)
				return nil
			},
		}
		dl := &stubDownloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
			},
		}

		var afterItemsRan atomic.Bool
		spider := &funcSpider{
			name: "nil-ptr-item-spider",
			seeds: []*anansi.Request{
				anansi.NewRequest("https://example.com/typed-nil"),
				anansi.NewRequest("https://example.com/mixed-nil"),
			},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
					scope.AfterItems(func(context.Context) error {
						afterItemsRan.Store(true)
						return nil
					})
					if resp.Request.URL == "https://example.com/mixed-nil" {
						if err := scope.EmitItem(&tableAItem{ID: 1, Name: "valid"}); err != nil {
							return err
						}
					}
					var nilPtr *tableAItem
					return scope.EmitItem(nilPtr)
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithFrontier(frontier),
			anansi.WithDownloader(dl),
			anansi.WithPipeline(pipe),
			anansi.WithDeadLetterSink(dlq),
			anansi.WithDefaultMaxRetries(0),
			anansi.WithItemBatchSize(4),
			anansi.WithItemFlushInterval(10*time.Millisecond),
			anansi.WithPollInterval(5*time.Millisecond),
		)

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}
		if afterItemsRan.Load() {
			t.Fatal("AfterItems must NOT run when item batch fails validation")
		}
		if pipeWrites.Load() != 0 {
			t.Fatalf("pipeline must not be called for invalid nil-pointer batch, got %d writes", pipeWrites.Load())
		}
		if len(dlq.records) != 2 {
			t.Fatalf("expected 2 dead-lettered requests, got %+v", dlq.records)
		}
		for i, rec := range dlq.records {
			if rec.Reason != "anansi: cannot emit nil pointer item" {
				t.Fatalf("dlq[%d].Reason = %q, want %q", i, rec.Reason, "anansi: cannot emit nil pointer item")
			}
		}
	})
}

func TestEngineLocalPacingAndSlotContentionNeverTripMaxThrottleDefers(t *testing.T) {
	t.Run("GlobalPolicyRule with 18 distinct domains where 1/Rate > MaxInlineWait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const totalReqs = 18
			frontier := newStubFrontier()
			dlq := &stubDLQ{}

			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusOK,
						Headers:    make(http.Header),
					}, nil
				},
			}

			seeds := make([]*anansi.Request, totalReqs)
			for i := range totalReqs {
				seeds[i] = anansi.NewRequest(fmt.Sprintf("https://d%02d.example.com/page", i+1))
			}

			var (
				mu      sync.Mutex
				handled = make(map[string]int, totalReqs)
			)
			spider := &funcSpider{
				name:  "global-pacing-healthy",
				seeds: seeds,
				register: func(r *anansi.Router) {
					r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
						mu.Lock()
						handled[resp.Request.URL]++
						mu.Unlock()
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(6),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithMaxThrottleDefers(3),
				anansi.WithMaxInlineWait(20*time.Millisecond),
				anansi.WithPollInterval(10*time.Millisecond),
				anansi.WithRateLimit(anansi.GlobalPolicyRule(anansi.RateRule{
					Rate:  10, // 1/Rate = 100ms > 20ms MaxInlineWait
					Burst: 1,
				})),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}

			if len(handled) != totalReqs {
				t.Fatalf("handled %d unique requests, want %d", len(handled), totalReqs)
			}
			for u, c := range handled {
				if c != 1 {
					t.Fatalf("url %q handled %d times, want 1", u, c)
				}
			}
			if len(dlq.records) != 0 {
				t.Fatalf("expected 0 dead letters for healthy GlobalPolicyRule pacing, got %+v", dlq.records)
			}

			frontier.mu.Lock()
			nacked := slices.Clone(frontier.nacked)
			frontier.mu.Unlock()
			defersByID := make(map[string]int)
			maxDefers := 0
			for _, d := range nacked {
				if d.Action == anansi.NackDeadLetter {
					t.Fatalf("unexpected NackDeadLetter: %+v", d)
				}
				if d.Action == anansi.NackDefer {
					if d.Lease.Failures != 0 {
						t.Fatalf("Invariant 3 violated: NackDefer had Failures=%d, want 0", d.Lease.Failures)
					}
					defersByID[d.Lease.ID]++
					if defersByID[d.Lease.ID] > maxDefers {
						maxDefers = defersByID[d.Lease.ID]
					}
				}
			}
			if maxDefers <= 3 {
				t.Fatalf("expected at least one lease to exceed maxThrottleDefers=3 local pacing deferrals, maxDefers=%d", maxDefers)
			}
		})
	})

	t.Run("EgressDomainPolicyRule and MaxConcurrency 1 where 1/Rate > MaxInlineWait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const totalReqs = 18
			frontier := newStubFrontier()
			dlq := &stubDLQ{}
			pool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{
				{ID: "p1", URL: "http://10.0.0.1:8080"},
			})
			defer pool.Close()

			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					time.Sleep(15 * time.Millisecond)
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusOK,
						Headers:    make(http.Header),
					}, nil
				},
			}

			seeds := make([]*anansi.Request, totalReqs)
			for i := range totalReqs {
				seeds[i] = anansi.NewRequest(fmt.Sprintf("https://target.example.com/item/%02d", i+1))
			}

			var (
				mu      sync.Mutex
				handled = make(map[string]int, totalReqs)
			)
			spider := &funcSpider{
				name:  "egress-domain-pacing-healthy",
				seeds: seeds,
				register: func(r *anansi.Router) {
					r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
						mu.Lock()
						handled[resp.Request.URL]++
						mu.Unlock()
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(6),
				anansi.WithFrontier(frontier),
				anansi.WithProxyPool(pool),
				anansi.WithDownloader(dl),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithMaxThrottleDefers(3),
				anansi.WithMaxInlineWait(20*time.Millisecond),
				anansi.WithPollInterval(10*time.Millisecond),
				anansi.WithRateLimit(anansi.EgressDomainPolicyRule(anansi.RateRule{
					Rate:           10, // 1/Rate = 100ms > 20ms MaxInlineWait
					Burst:          1,
					MaxConcurrency: 1,
				})),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}

			if len(handled) != totalReqs {
				t.Fatalf("handled %d unique requests, want %d", len(handled), totalReqs)
			}
			if len(dlq.records) != 0 {
				t.Fatalf("expected 0 dead letters for healthy EgressDomainPolicyRule pacing, got %+v", dlq.records)
			}

			frontier.mu.Lock()
			nacked := slices.Clone(frontier.nacked)
			frontier.mu.Unlock()
			defersByID := make(map[string]int)
			maxDefers := 0
			for _, d := range nacked {
				if d.Action == anansi.NackDeadLetter {
					t.Fatalf("unexpected NackDeadLetter: %+v", d)
				}
				if d.Action == anansi.NackDefer {
					if d.Lease.Failures != 0 {
						t.Fatalf("Invariant 3 violated: NackDefer had Failures=%d, want 0", d.Lease.Failures)
					}
					defersByID[d.Lease.ID]++
					if defersByID[d.Lease.ID] > maxDefers {
						maxDefers = defersByID[d.Lease.ID]
					}
				}
			}
			if maxDefers <= 3 {
				t.Fatalf("expected at least one lease to exceed maxThrottleDefers=3 local deferrals, maxDefers=%d", maxDefers)
			}
		})
	})

	t.Run("AcquireSlot MaxConcurrency 1 contention never trips MaxThrottleDefers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const totalReqs = 16
			frontier := newStubFrontier()
			dlq := &stubDLQ{}

			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					time.Sleep(60 * time.Millisecond)
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusOK,
						Headers:    make(http.Header),
					}, nil
				},
			}

			seeds := make([]*anansi.Request, totalReqs)
			for i := range totalReqs {
				seeds[i] = anansi.NewRequest(fmt.Sprintf("https://slot.example.com/item/%02d", i+1))
			}

			var handled atomic.Int32
			spider := &funcSpider{
				name:  "slot-contention-healthy",
				seeds: seeds,
				register: func(r *anansi.Router) {
					r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
						handled.Add(1)
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(6),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithMaxThrottleDefers(3),
				anansi.WithPollInterval(5*time.Millisecond),
				anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
					Rate:           1000,
					Burst:          1000,
					MaxConcurrency: 1,
				})),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}

			if got := handled.Load(); got != totalReqs {
				t.Fatalf("handled = %d, want %d", got, totalReqs)
			}
			if len(dlq.records) != 0 {
				t.Fatalf("expected 0 dead letters for AcquireSlot contention, got %+v", dlq.records)
			}

			frontier.mu.Lock()
			nacked := slices.Clone(frontier.nacked)
			frontier.mu.Unlock()
			defersByID := make(map[string]int)
			maxDefers := 0
			for _, d := range nacked {
				if d.Action == anansi.NackDefer {
					if d.Lease.Failures != 0 {
						t.Fatalf("Invariant 3 violated: NackDefer had Failures=%d, want 0", d.Lease.Failures)
					}
					defersByID[d.Lease.ID]++
					if defersByID[d.Lease.ID] > maxDefers {
						maxDefers = defersByID[d.Lease.ID]
					}
				}
			}
			if maxDefers <= 3 {
				t.Fatalf("expected at least one lease to exceed maxThrottleDefers=3 AcquireSlot deferrals, maxDefers=%d", maxDefers)
			}
		})
	})

	t.Run("non-consecutive 429 streaks reset after a 200 OK download", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := newStubFrontier()
			dlq := &stubDLQ{}

			var dlCalls atomic.Int32
			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					n := dlCalls.Add(1)
					// 1,2 -> 429; 3 -> 200 (handler fails retryably, resetting streak);
					// 4,5 -> 429; 6 -> 200 (handler succeeds). Total 429s = 4 > maxThrottleDefers=3!
					if n == 1 || n == 2 || n == 4 || n == 5 {
						return &anansi.Response{
							Request:    attempt.Request,
							StatusCode: http.StatusTooManyRequests,
							Headers:    make(http.Header),
						}, nil
					}
					return &anansi.Response{
						Request:    attempt.Request,
						StatusCode: http.StatusOK,
						Headers:    make(http.Header),
					}, nil
				},
			}

			var handlerCalls atomic.Int32
			spider := &funcSpider{
				name:  "throttle-streak-reset",
				seeds: []*anansi.Request{anansi.NewRequest("https://example.com/reset")},
				register: func(r *anansi.Router) {
					r.Default(func(_ context.Context, _ *anansi.Scope, _ *anansi.Response) error {
						if handlerCalls.Add(1) == 1 {
							return errors.New("transient parse failure")
						}
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithMaxThrottleDefers(3),
				anansi.WithDefaultMaxRetries(2),
				anansi.WithThrottleCooldown(10*time.Millisecond),
				anansi.WithRetryBackoff(10*time.Millisecond),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			if got := dlCalls.Load(); got != 6 {
				t.Fatalf("download calls = %d, want 6", got)
			}
			if got := handlerCalls.Load(); got != 2 {
				t.Fatalf("handler calls = %d, want 2", got)
			}
			if len(dlq.records) != 0 {
				t.Fatalf("expected 0 dead letters when 429 streak resets on 200 OK, got %+v", dlq.records)
			}
		})
	})

	t.Run("downloader EgressSaturatedError still bounded by MaxThrottleDefers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			frontier := newStubFrontier()
			dlq := &stubDLQ{}

			var dlCalls atomic.Int32
			dl := &stubDownloader{
				fn: func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
					dlCalls.Add(1)
					return nil, &anansi.EgressSaturatedError{RetryAfter: 10 * time.Millisecond}
				},
			}

			spider := &funcSpider{
				name:  "downloader-egress-sat",
				seeds: []*anansi.Request{anansi.NewRequest("https://example.com/sat")},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
						t.Error("handler must not be invoked when downloader returns EgressSaturatedError")
						return nil
					})
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFrontier(frontier),
				anansi.WithDownloader(dl),
				anansi.WithDeadLetterSink(dlq),
				anansi.WithMaxThrottleDefers(3),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), spider); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			if got := dlCalls.Load(); got != 4 {
				t.Fatalf("download calls = %d, want 4 (3 defers + 1 terminal)", got)
			}
			if len(dlq.records) != 1 || dlq.records[0].Deliveries != 4 {
				t.Fatalf("expected 1 DLQ record with Deliveries=4, got %+v", dlq.records)
			}
		})
	})
}

type hookedSpider struct {
	*funcSpider
	onStart     func(ctx context.Context) error
	onEnd       func(ctx context.Context) error
	onException func(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) (*anansi.Request, error)
	onFailed    func(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) error
}

func (s *hookedSpider) OnStart(ctx context.Context) error {
	if s.onStart != nil {
		return s.onStart(ctx)
	}
	return nil
}

func (s *hookedSpider) OnEnd(ctx context.Context) error {
	if s.onEnd != nil {
		return s.onEnd(ctx)
	}
	return nil
}

func (s *hookedSpider) OnException(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) (*anansi.Request, error) {
	if s.onException != nil {
		return s.onException(ctx, req, resp, err)
	}
	return nil, nil
}

func (s *hookedSpider) OnFailed(ctx context.Context, req *anansi.Request, resp *anansi.Response, err error) error {
	if s.onFailed != nil {
		return s.onFailed(ctx, req, resp, err)
	}
	return nil
}

type orderedDLQ struct {
	mu      sync.Mutex
	records []anansi.DeadLetterRecord
	onWrite func()
}

func (d *orderedDLQ) WriteBatch(_ context.Context, recs []anansi.DeadLetterRecord) error {
	d.mu.Lock()
	d.records = append(d.records, recs...)
	cb := d.onWrite
	d.mu.Unlock()
	if cb != nil {
		cb()
	}
	return nil
}

func (d *orderedDLQ) ReadBatch(_ context.Context, _ int) ([]anansi.DeadLetterRecord, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.records), nil
}

func (d *orderedDLQ) Close() error { return nil }

type nackRecordingFrontier struct {
	*anansi.MemoryFrontier
	mu        sync.Mutex
	decisions []anansi.NackDecision
}

func (f *nackRecordingFrontier) NackBatch(ctx context.Context, decisions []anansi.NackDecision) error {
	f.mu.Lock()
	for _, d := range decisions {
		cp := d
		if d.Lease.Request != nil {
			cp.Lease.Request = d.Lease.Request.CloneForAttempt()
		}
		f.decisions = append(f.decisions, cp)
	}
	f.mu.Unlock()
	return f.MemoryFrontier.NackBatch(ctx, decisions)
}

func TestEngineSpiderLifecycleExceptionAndFailedHooks(t *testing.T) {
	t.Run("LifecycleHooks OnStart and OnEnd ordering", func(t *testing.T) {
		var mu sync.Mutex
		var events []string
		record := func(e string) {
			mu.Lock()
			events = append(events, e)
			mu.Unlock()
		}

		dl := &stubDownloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				record("download")
				return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
			},
		}

		sp := &hookedSpider{
			funcSpider: &funcSpider{
				name:  "lifecycle",
				seeds: []*anansi.Request{anansi.NewRequest("https://example.com/1")},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
						record("handler")
						return nil
					})
				},
			},
			onStart: func(context.Context) error {
				record("on_start")
				return nil
			},
			onEnd: func(context.Context) error {
				record("on_end")
				return nil
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(dl),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		defer eng.Close()

		if err := eng.Run(context.Background(), sp); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}

		want := []string{"on_start", "download", "handler", "on_end"}
		if !slices.Equal(events, want) {
			t.Fatalf("lifecycle order=%v, want %v", events, want)
		}
	})

	t.Run("LifecycleHooks OnStart error aborts without OnEnd", func(t *testing.T) {
		startErr := errors.New("init failed")
		var endCalled atomic.Bool
		sp := &hookedSpider{
			funcSpider: &funcSpider{
				name:  "lifecycle-fail",
				seeds: []*anansi.Request{anansi.NewRequest("https://example.com/1")},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
				},
			},
			onStart: func(context.Context) error { return startErr },
			onEnd: func(context.Context) error {
				endCalled.Store(true)
				return nil
			},
		}

		eng := anansi.NewEngine(anansi.WithConcurrency(1))
		defer eng.Close()
		if err := eng.Run(context.Background(), sp); !errors.Is(err, startErr) {
			t.Fatalf("expected OnStart error %v, got %v", startErr, err)
		}
		if endCalled.Load() {
			t.Fatalf("OnEnd must not be called when OnStart fails")
		}
	})

	t.Run("ExceptionHandler modifies request before NackRetry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var seenURLs []string
			var seenAuth []string
			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					seenURLs = append(seenURLs, attempt.Request.URL)
					seenAuth = append(seenAuth, attempt.Request.Headers.Get("X-Retry-Token"))
					if len(seenURLs) == 1 {
						return nil, errors.New("temporary block")
					}
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				},
			}

			var handlerOK atomic.Bool
			sp := &hookedSpider{
				funcSpider: &funcSpider{
					name:  "exception-hook",
					seeds: []*anansi.Request{anansi.NewRequest("https://example.com/old")},
					register: func(r *anansi.Router) {
						r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
							handlerOK.Store(resp.Request.URL == "https://example.com/fallback")
							return nil
						})
					},
				},
				onException: func(_ context.Context, req *anansi.Request, _ *anansi.Response, _ error) (*anansi.Request, error) {
					updated := req.CloneForAttempt()
					updated.URL = "https://example.com/fallback"
					if updated.Headers == nil {
						updated.Headers = make(http.Header)
					}
					updated.Headers.Set("X-Retry-Token", "refreshed")
					return updated, nil
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithDownloader(dl),
				anansi.WithDefaultMaxRetries(2),
				anansi.WithRetryBackoff(10*time.Millisecond),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), sp); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}
			if !handlerOK.Load() {
				t.Fatalf("expected handler to see fallback URL, saw URLs=%v auth=%v", seenURLs, seenAuth)
			}
			if len(seenAuth) != 2 || seenAuth[1] != "refreshed" {
				t.Fatalf("expected modified header on retry, got %v", seenAuth)
			}
		})
	})

	t.Run("ExceptionHandler replacement preserves identity, batchVersion, and re-buckets", func(t *testing.T) {
		batchVerKey := anansi.NewMetaKey[int64]("_anansi_batch_version")

		for _, tc := range []struct {
			name       string
			secondErr  error
			wantKind   anansi.TaskEventKind
			maxRetries int
		}{
			{
				name:       "retry then commit",
				secondErr:  nil,
				wantKind:   anansi.TaskCommitted,
				maxRetries: 2,
			},
			{
				name:       "retry then deadletter",
				secondErr:  errors.New("mirror still down"),
				wantKind:   anansi.TaskDeadLettered,
				maxRetries: 1,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					seed := anansi.NewRequest(
						"https://primary.example.com/item",
						anansi.WithRootTaskID("root-task-42"),
					)
					origID := seed.ID
					if err := seed.SetMeta(batchVerKey, int64(7)); err != nil {
						t.Fatalf("SetMeta batchVersion: %v", err)
					}

					// Keep reference to the caller's replacement request to verify Engine clones it
					// and never mutates the caller pointer in place.
					replacement := anansi.NewRequest("https://mirror.example.com/fallback")
					replacementOrigID := replacement.ID

					var seenReqs []*anansi.Request
					dl := &stubDownloader{
						fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
							seenReqs = append(seenReqs, attempt.Request.CloneForAttempt())
							if len(seenReqs) == 1 {
								return nil, errors.New("primary unavailable")
							}
							if tc.secondErr != nil {
								return nil, tc.secondErr
							}
							return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
						},
					}

					events := &stubEventListener{}
					dlq := &orderedDLQ{}

					sp := &hookedSpider{
						funcSpider: &funcSpider{
							name:  "exception-replace-identity",
							seeds: []*anansi.Request{seed},
							register: func(r *anansi.Router) {
								r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
									return nil
								})
							},
						},
						onException: func(_ context.Context, _ *anansi.Request, _ *anansi.Response, _ error) (*anansi.Request, error) {
							return replacement, nil
						},
					}

					eng := anansi.NewEngine(
						anansi.WithConcurrency(1),
						anansi.WithDownloader(dl),
						anansi.WithEventListener(events),
						anansi.WithDeadLetterSink(dlq),
						anansi.WithDefaultMaxRetries(tc.maxRetries),
						anansi.WithRetryBackoff(10*time.Millisecond),
						anansi.WithPollInterval(5*time.Millisecond),
					)
					defer eng.Close()

					if err := eng.Run(context.Background(), sp); err != nil {
						t.Fatalf("Engine.Run failed: %v", err)
					}

					// Caller's replacement pointer must NOT have been mutated in place.
					if replacement.ID != replacementOrigID {
						t.Fatalf("replacement.ID mutated in place: got %q, want %q", replacement.ID, replacementOrigID)
					}
					if replacement.RootTaskID != "" {
						t.Fatalf("replacement.RootTaskID mutated in place: got %q", replacement.RootTaskID)
					}

					if len(seenReqs) != 2 {
						t.Fatalf("expected 2 download attempts, got %d", len(seenReqs))
					}
					retried := seenReqs[1]
					if retried.ID != origID {
						t.Fatalf("retried.ID = %q, want original lease ID %q", retried.ID, origID)
					}
					if retried.RootTaskID != "root-task-42" {
						t.Fatalf("retried.RootTaskID = %q, want %q", retried.RootTaskID, "root-task-42")
					}
					if gotBV, ok := retried.Meta(batchVerKey); !ok || gotBV != 7 {
						t.Fatalf("retried batchVersion = (%d, %v), want (7, true)", gotBV, ok)
					}
					if retried.BucketKey != "mirror.example.com" {
						t.Fatalf("retried.BucketKey = %q, want %q", retried.BucketKey, "mirror.example.com")
					}

					events.mu.Lock()
					evs := slices.Clone(events.events)
					events.mu.Unlock()
					if len(evs) != 1 {
						t.Fatalf("expected 1 TaskEvent, got %d: %+v", len(evs), evs)
					}
					ev := evs[0]
					if ev.Kind != tc.wantKind || ev.RootTaskID != "root-task-42" || ev.RequestID != origID || ev.BatchVersion != 7 {
						t.Fatalf("unexpected TaskEvent: %+v (want kind=%v root=root-task-42 reqID=%s bv=7)", ev, tc.wantKind, origID)
					}

					if tc.wantKind == anansi.TaskDeadLettered {
						recs, _ := dlq.ReadBatch(context.Background(), 10)
						if len(recs) != 1 || recs[0].ID != origID || recs[0].BucketKey != "mirror.example.com" {
							t.Fatalf("unexpected DLQ record: %+v", recs)
						}
					}
				})
			})
		}

		t.Run("cloned request with changed URL recomputes stale BucketKey", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var seenBuckets []string
				dl := &stubDownloader{
					fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
						seenBuckets = append(seenBuckets, attempt.Request.BucketKey)
						if len(seenBuckets) == 1 {
							return nil, errors.New("primary error")
						}
						return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
					},
				}
				sp := &hookedSpider{
					funcSpider: &funcSpider{
						name:  "exception-clone-rebucket",
						seeds: []*anansi.Request{anansi.NewRequest("https://origin.example.com/p")},
						register: func(r *anansi.Router) {
							r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
						},
					},
					onException: func(_ context.Context, req *anansi.Request, _ *anansi.Response, _ error) (*anansi.Request, error) {
						cp := req.CloneForAttempt()
						// cp.BucketKey still holds "origin.example.com"; Engine must clear & recompute it.
						cp.URL = "https://cdn-mirror.example.com/p"
						return cp, nil
					},
				}
				eng := anansi.NewEngine(
					anansi.WithConcurrency(1),
					anansi.WithDownloader(dl),
					anansi.WithDefaultMaxRetries(2),
					anansi.WithRetryBackoff(10*time.Millisecond),
					anansi.WithPollInterval(5*time.Millisecond),
				)
				defer eng.Close()
				if err := eng.Run(context.Background(), sp); err != nil {
					t.Fatalf("Engine.Run failed: %v", err)
				}
				want := []string{"origin.example.com", "cdn-mirror.example.com"}
				if !slices.Equal(seenBuckets, want) {
					t.Fatalf("seenBuckets = %v, want %v", seenBuckets, want)
				}
			})
		})

		t.Run("in-place mutation returning (req, nil) and (nil, nil) re-buckets and restores identity", func(t *testing.T) {
			for _, tc := range []struct {
				name      string
				returnReq bool
				corrupt   bool
			}{
				{
					name:      "mutate in place and return (req, nil)",
					returnReq: true,
					corrupt:   false,
				},
				{
					name:      "mutate in place, clear metadata/rootTaskID, and return (nil, nil)",
					returnReq: false,
					corrupt:   true,
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						seed := anansi.NewRequest(
							"https://primary.example.com/item",
							anansi.WithRootTaskID("root-task-99"),
						)
						origID := seed.ID
						if err := seed.SetMeta(batchVerKey, int64(11)); err != nil {
							t.Fatalf("SetMeta batchVersion: %v", err)
						}

						var seenReqs []*anansi.Request
						dl := &stubDownloader{
							fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
								seenReqs = append(seenReqs, attempt.Request.CloneForAttempt())
								if len(seenReqs) == 1 {
									return nil, errors.New("primary unavailable")
								}
								return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
							},
						}

						frontier := &nackRecordingFrontier{MemoryFrontier: anansi.NewMemoryFrontier()}
						defer frontier.Close()
						events := &stubEventListener{}

						sp := &hookedSpider{
							funcSpider: &funcSpider{
								name:  "exception-inplace-mutation",
								seeds: []*anansi.Request{seed},
								register: func(r *anansi.Router) {
									r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
								},
							},
							onException: func(_ context.Context, req *anansi.Request, _ *anansi.Response, _ error) (*anansi.Request, error) {
								req.URL = "https://mirror.example.com/fallback"
								if tc.corrupt {
									req.ID = "mutated-id"
									req.RootTaskID = ""
									req.RawMeta = nil
								}
								if tc.returnReq {
									return req, nil
								}
								return nil, nil
							},
						}

						eng := anansi.NewEngine(
							anansi.WithConcurrency(1),
							anansi.WithFrontier(frontier),
							anansi.WithDownloader(dl),
							anansi.WithEventListener(events),
							anansi.WithDefaultMaxRetries(2),
							anansi.WithRetryBackoff(10*time.Millisecond),
							anansi.WithPollInterval(5*time.Millisecond),
						)
						defer eng.Close()

						if err := eng.Run(context.Background(), sp); err != nil {
							t.Fatalf("Engine.Run failed: %v", err)
						}

						// Verify NackBatch kept origLeaseBucket on Lease.BucketKey (for sharded frontiers)
						// while carrying the new destination bucket on Lease.Request.BucketKey.
						frontier.mu.Lock()
						decs := slices.Clone(frontier.decisions)
						frontier.mu.Unlock()
						if len(decs) != 1 || decs[0].Action != anansi.NackRetry {
							t.Fatalf("expected 1 NackRetry decision, got %+v", decs)
						}
						if decs[0].Lease.BucketKey != "primary.example.com" {
							t.Fatalf("NackDecision.Lease.BucketKey = %q, want original shard bucket %q",
								decs[0].Lease.BucketKey, "primary.example.com")
						}
						if decs[0].Lease.Request == nil || decs[0].Lease.Request.BucketKey != "mirror.example.com" {
							t.Fatalf("NackDecision.Lease.Request.BucketKey = %v, want %q",
								decs[0].Lease.Request, "mirror.example.com")
						}

						if len(seenReqs) != 2 {
							t.Fatalf("expected 2 download attempts, got %d", len(seenReqs))
						}
						retried := seenReqs[1]
						if retried.URL != "https://mirror.example.com/fallback" {
							t.Fatalf("retried.URL = %q, want %q", retried.URL, "https://mirror.example.com/fallback")
						}
						if retried.BucketKey != "mirror.example.com" {
							t.Fatalf("retried.BucketKey = %q, want %q", retried.BucketKey, "mirror.example.com")
						}
						if retried.ID != origID {
							t.Fatalf("retried.ID = %q, want %q", retried.ID, origID)
						}
						if retried.RootTaskID != "root-task-99" {
							t.Fatalf("retried.RootTaskID = %q, want %q", retried.RootTaskID, "root-task-99")
						}
						if gotBV, ok := retried.Meta(batchVerKey); !ok || gotBV != 11 {
							t.Fatalf("retried batchVersion = (%d, %v), want (11, true)", gotBV, ok)
						}

						events.mu.Lock()
						evs := slices.Clone(events.events)
						events.mu.Unlock()
						if len(evs) != 1 {
							t.Fatalf("expected 1 TaskEvent, got %d: %+v", len(evs), evs)
						}
						ev := evs[0]
						if ev.Kind != anansi.TaskCommitted || ev.RootTaskID != "root-task-99" || ev.RequestID != origID || ev.BatchVersion != 11 {
							t.Fatalf("unexpected TaskEvent: %+v", ev)
						}
					})
				})
			}
		})
	})

	t.Run("FailedHandler runs right before DeadLetterSink", func(t *testing.T) {
		var mu sync.Mutex
		var order []string
		dlq := &orderedDLQ{
			onWrite: func() {
				mu.Lock()
				order = append(order, "dlq")
				mu.Unlock()
			},
		}

		dl := &stubDownloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				return nil, anansi.Fatal(errors.New("permanent 410"))
			},
		}

		sp := &hookedSpider{
			funcSpider: &funcSpider{
				name:  "failed-hook",
				seeds: []*anansi.Request{anansi.NewRequest("https://example.com/gone")},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
				},
			},
			onFailed: func(_ context.Context, req *anansi.Request, _ *anansi.Response, err error) error {
				mu.Lock()
				order = append(order, "on_failed:"+req.URL)
				mu.Unlock()
				return nil
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(dl),
			anansi.WithDeadLetterSink(dlq),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		defer eng.Close()

		if err := eng.Run(context.Background(), sp); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}
		want := []string{"on_failed:https://example.com/gone", "dlq"}
		if !slices.Equal(order, want) {
			t.Fatalf("expected OnFailed before DLQ, got %v", order)
		}
	})
}

type recordingMetrics struct {
	mu       sync.Mutex
	counters map[string]int64
	durs     int
}

func (m *recordingMetrics) IncCounter(name string, delta int64, _ ...anansi.MetricLabel) {
	m.mu.Lock()
	if m.counters == nil {
		m.counters = make(map[string]int64)
	}
	m.counters[name] += delta
	m.mu.Unlock()
}

func (m *recordingMetrics) ObserveDuration(_ string, _ time.Duration, _ ...anansi.MetricLabel) {
	m.mu.Lock()
	m.durs++
	m.mu.Unlock()
}

func (m *recordingMetrics) SetGauge(string, float64, ...anansi.MetricLabel) {}

type metricsTestItem struct {
	ID string `anansi:"column:id,primary_key"`
}

func (metricsTestItem) TableName() string { return "metrics_items" }

func TestEngineMetricsHealthMonitorAndAccountPool(t *testing.T) {
	t.Run("WithMetrics fans out to RuntimeStats and custom Metrics", func(t *testing.T) {
		custom := &recordingMetrics{}
		dl := &stubDownloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
			},
		}

		sp := &funcSpider{
			name:  "metrics-spider",
			seeds: []*anansi.Request{anansi.NewRequest("https://example.com/1"), anansi.NewRequest("https://example.com/2")},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, scope *anansi.Scope, _ *anansi.Response) error {
					return scope.EmitItem(metricsTestItem{ID: "x"})
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(2),
			anansi.WithDownloader(dl),
			anansi.WithMetrics(custom),
			anansi.WithPipeline(&stubPipeline{fn: func(context.Context, *anansi.ItemBatch) error { return nil }}),
			anansi.WithPollInterval(5*time.Millisecond),
		)
		defer eng.Close()

		if err := eng.Run(context.Background(), sp); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}

		snap := eng.Stats()
		if snap.DownloadsTotal != 2 || snap.DownloadsSuccess != 2 || snap.StatusCodes[200] != 2 || snap.ItemsSaved != 2 {
			t.Fatalf("unexpected Engine.Stats(): %+v", snap)
		}
		custom.mu.Lock()
		gotDownloads := custom.counters[anansi.MetricDownloadsTotal]
		gotItems := custom.counters[anansi.MetricItemsSavedTotal]
		gotDurs := custom.durs
		custom.mu.Unlock()
		if gotDownloads != 2 || gotItems != 2 || gotDurs != 2 {
			t.Fatalf("custom metrics mismatch: downloads=%d items=%d durs=%d", gotDownloads, gotItems, gotDurs)
		}
	})

	t.Run("WithAccountPool injects cookies, headers, UA, and ScopeAccountDomain constraints", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pool := anansi.NewMemoryAccountPool([]anansi.Account{
				{
					ID:        "acct-alpha",
					UserAgent: "AccountUA/1.0",
					Cookies:   []*http.Cookie{{Name: "session", Value: "alpha-cookie"}},
					Headers:   http.Header{"X-Account": []string{"alpha"}},
				},
			})
			defer pool.Close()

			var seenCookie, seenHeader, seenUA, seenAcctID string
			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					seenCookie = attempt.Request.Headers.Get("Cookie")
					seenHeader = attempt.Request.Headers.Get("X-Account")
					seenUA = attempt.Request.Headers.Get("User-Agent")
					seenAcctID = anansi.RequestAccountID(attempt.Request)
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				},
			}

			var capturedConstraints []anansi.RateConstraint
			var capMu sync.Mutex
			basePolicy := anansi.NewPolicyRegistry().AccountDomainRule(anansi.RateRule{
				Rate:           100,
				Burst:          5,
				MaxConcurrency: 1,
			})
			spyingPolicy := &spyPolicyProvider{
				inner: basePolicy,
				onResolve: func(cs []anansi.RateConstraint) {
					capMu.Lock()
					capturedConstraints = append(capturedConstraints, cs...)
					capMu.Unlock()
				},
			}

			sp := &funcSpider{
				name: "acct-spider",
				seeds: []*anansi.Request{
					anansi.NewRequest("https://member.example.com/profile", anansi.WithHeader("Cookie", "existing=1")),
				},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
				},
			}

			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithDownloader(dl),
				anansi.WithAccountPool(pool),
				anansi.WithPolicyProvider(spyingPolicy),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			if err := eng.Run(context.Background(), sp); err != nil {
				t.Fatalf("Engine.Run failed: %v", err)
			}

			if seenAcctID != "acct-alpha" || seenHeader != "alpha" || seenUA != "AccountUA/1.0" {
				t.Fatalf("account injection mismatch: id=%q header=%q ua=%q", seenAcctID, seenHeader, seenUA)
			}
			if seenCookie != "existing=1; session=alpha-cookie" {
				t.Fatalf("cookie merge mismatch: got %q", seenCookie)
			}

			foundAcctConstraint := false
			for _, c := range capturedConstraints {
				if c.Scope == anansi.ScopeAccountDomain && c.Key == "acct-alpha@member.example.com" {
					foundAcctConstraint = true
				}
			}
			if !foundAcctConstraint {
				t.Fatalf("expected ScopeAccountDomain constraint for acct-alpha@member.example.com, got %+v", capturedConstraints)
			}
		})
	})

	t.Run("WithHealthMonitor and WithNotifier fire alerts during Engine.Run", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var alerted atomic.Bool
			notifier := anansi.NotifierFunc(func(_ context.Context, a anansi.Alert) error {
				if a.Kind == anansi.AlertDeadLetters && a.Spider == "monitored" {
					alerted.Store(true)
				}
				return nil
			})

			dl := &stubDownloader{
				fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
					return nil, anansi.Fatal(errors.New("hard error"))
				},
			}

			sp := &funcSpider{
				name: "monitored",
				seeds: []*anansi.Request{
					anansi.NewRequest("https://example.com/f1"),
					anansi.NewRequest("https://example.com/f2"),
				},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
				},
			}

			ctx, cancel := context.WithCancel(context.Background())
			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithKeepAlive(true),
				anansi.WithDownloader(dl),
				anansi.WithNotifier(notifier),
				anansi.WithHealthMonitor(anansi.HealthMonitorConfig{
					CheckInterval:  50 * time.Millisecond,
					MaxDeadLetters: 1,
				}),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			defer eng.Close()

			done := make(chan error, 1)
			go func() {
				done <- eng.Run(ctx, sp)
			}()

			time.Sleep(200 * time.Millisecond)
			synctest.Wait()
			cancel()
			_ = <-done

			if !alerted.Load() {
				t.Fatalf("expected HealthMonitor to fire AlertDeadLetters via Notifier")
			}
		})
	})
}

type spyPolicyProvider struct {
	inner     anansi.PolicyProvider
	onResolve func([]anansi.RateConstraint)
}

func (s *spyPolicyProvider) ResolveBucket(req *anansi.Request) string {
	return s.inner.ResolveBucket(req)
}

func (s *spyPolicyProvider) ResolveConstraints(req *anansi.Request, proxy *anansi.ProxyEndpoint, targetIP string) []anansi.RateConstraint {
	cs := s.inner.ResolveConstraints(req, proxy, targetIP)
	if s.onResolve != nil {
		s.onResolve(cs)
	}
	return cs
}
