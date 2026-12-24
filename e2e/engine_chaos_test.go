package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/ext/selector"
	atls "github.com/ShellMonster/anansi-spider/ext/tls"
	"github.com/ShellMonster/anansi-spider/testkit"
)

type chaosArticleItem struct {
	ID    string `anansi:"id,unique"`
	Title string `anansi:"title"`
}

func (chaosArticleItem) TableName() string { return "chaos_articles" }

type e2eFuncSpider struct {
	name     string
	seeds    []*anansi.Request
	register func(r *anansi.Router)
}

func (s *e2eFuncSpider) Name() string { return s.name }

func (s *e2eFuncSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		for _, req := range s.seeds {
			if !yield(req, nil) {
				return
			}
		}
	}
}

func (s *e2eFuncSpider) Register(r *anansi.Router) { s.register(r) }

// upsertMemoryPipeline records idempotent upserts keyed by column 0 ("id").
type upsertMemoryPipeline struct {
	mu   sync.Mutex
	rows map[string]string
}

func newUpsertMemoryPipeline() *upsertMemoryPipeline {
	return &upsertMemoryPipeline{rows: make(map[string]string)}
}

func (p *upsertMemoryPipeline) WriteBatch(_ context.Context, batch *anansi.ItemBatch) error {
	if batch == nil || batch.RowCount == 0 {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range batch.RowCount {
		id := fmt.Sprint(batch.Values[0][i])
		title := fmt.Sprint(batch.Values[1][i])
		p.rows[id] = title
	}
	return nil
}

func (p *upsertMemoryPipeline) Close() error { return nil }

func (p *upsertMemoryPipeline) Snapshot() map[string]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	cp := make(map[string]string, len(p.rows))
	for k, v := range p.rows {
		cp[k] = v
	}
	return cp
}

func TestE2EEngineChaos_PipelineFaultsPostAckDedupAndFencing(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	chaos := testkit.NewChaosServer(t)
	chaos.SetIndexCount(4)

	// 1. FaultyPipeline transient failures -> delayed CommitBarrier Nack -> retry -> idempotent upsert convergence.
	baseFrontier := anansi.NewMemoryFrontier()
	t.Cleanup(func() { _ = baseFrontier.Close() })
	faultyFrontier := testkit.NewFaultyFrontier(baseFrontier)
	baseFilter := anansi.NewMemorySetFilter()
	t.Cleanup(func() { _ = baseFilter.Close() })
	faultyFilter := testkit.NewFaultyFilter(baseFilter)
	memPipe := newUpsertMemoryPipeline()
	faultyPipe := testkit.NewFaultyPipeline(memPipe)
	// Fail first 2 WriteBatch attempts so CommitBarrier Nacks leases and Engine retries them.
	faultyPipe.SetOnWrite(func(call int64, _ *anansi.ItemBatch) error {
		if call <= 2 {
			return errors.New("transient pipeline outage")
		}
		return nil
	})

	// Fail the first AckBatch with ErrLeaseLost on article/1 to verify Invariant 4
	// (failed AckBatch MUST NOT add fingerprint to Filter.AddBatch!).
	var ackInjected atomic.Bool
	var article1FP string
	faultyFrontier.SetOnAck(func(_ int64, leases []anansi.Lease) error {
		for _, l := range leases {
			if l.Request != nil && strings.HasSuffix(l.Request.URL, "/article/1") {
				if ackInjected.CompareAndSwap(false, true) {
					article1FP, _ = l.Request.Fingerprint()
					// Verify Filter does not yet contain article1FP when Ack fails.
					seen, _ := baseFilter.ContainsBatch(context.Background(), []string{article1FP})
					if len(seen) > 0 && seen[0] {
						t.Errorf("Invariant 4 violation: filter already had %s before AckBatch succeeded", article1FP)
					}
					return anansi.ErrLeaseLost
				}
			}
		}
		return nil
	})

	tlsDL := atls.NewDownloader(atls.WithRequestTimeout(5 * time.Second))
	t.Cleanup(func() { _ = tlsDL.Close() })
	spider := &e2eFuncSpider{
		name:  "chaos-pipeline-postack",
		seeds: []*anansi.Request{anansi.NewRequest(chaos.URL()+"/index?n=4", anansi.WithHandler("index"))},
		register: func(r *anansi.Router) {
			r.Handle("index", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				doc := selector.New(resp, selector.WithMakeAbsoluteLinks(true))
				for _, link := range doc.CSS("a").Links() {
					if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("article"), anansi.WithMaxRetries(5))); err != nil {
						return err
					}
				}
				return nil
			})
			r.Handle("article", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				doc := selector.New(resp)
				title := doc.CSS("h1").First()
				id := strings.TrimPrefix(title, "Article ")
				return scope.EmitItem(chaosArticleItem{ID: id, Title: title})
			})
		},
	}

	eng := anansi.NewEngine(
		anansi.WithConcurrency(2),
		anansi.WithFrontier(faultyFrontier),
		anansi.WithFilter(faultyFilter),
		anansi.WithDownloader(tlsDL),
		anansi.WithPipeline(faultyPipe),
		anansi.WithItemBatchSize(2),
		anansi.WithItemFlushInterval(20*time.Millisecond),
		anansi.WithRequestBatchSize(4),
		anansi.WithRequestFlushInterval(20*time.Millisecond),
		anansi.WithLeaseTTL(80*time.Millisecond),
		anansi.WithRetryBackoff(15*time.Millisecond),
		anansi.WithPollInterval(10*time.Millisecond),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := eng.Run(ctx, spider); err != nil {
		t.Fatalf("Engine.Run failed: %v", err)
	}

	if faultyPipe.FailedWrites() < 2 {
		t.Fatalf("expected >=2 transient pipeline write failures, got %d", faultyPipe.FailedWrites())
	}
	if !ackInjected.Load() {
		t.Fatal("expected injected ErrLeaseLost on article/1 AckBatch")
	}

	rows := memPipe.Snapshot()
	if len(rows) != 4 {
		t.Fatalf("expected 4 converged upserted rows, got %d: %+v", len(rows), rows)
	}
	for i := 1; i <= 4; i++ {
		id := strconv.Itoa(i)
		want := "Article " + id
		if rows[id] != want {
			t.Fatalf("row[%s] = %q, want %q", id, rows[id], want)
		}
	}

	// After convergence, article/1's fingerprint MUST be in Filter (added only after final Ack succeeded).
	seen, err := baseFilter.ContainsBatch(context.Background(), []string{article1FP})
	if err != nil || !seen[0] {
		t.Fatalf("expected article/1 fingerprint %s in filter after successful Ack, seen=%v err=%v", article1FP, seen, err)
	}

	_ = tlsDL.Close()
	_ = faultyFrontier.Close()
	_ = faultyFilter.Close()
	chaos.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

func TestE2EEngineChaos_429AndBreakerDeferralPreservesFailureBudget(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	chaos := testkit.NewChaosServer(t)
	// Return 429 three times (> MaxRetries=1!) before 200 OK.
	chaos.SetThrottleLimit(3)

	baseFrontier := anansi.NewMemoryFrontier()
	t.Cleanup(func() { _ = baseFrontier.Close() })
	faultyFrontier := testkit.NewFaultyFrontier(baseFrontier)

	var nackDefers atomic.Int32
	var nackRetries atomic.Int32
	faultyFrontier.SetOnNack(func(_ int64, decisions []anansi.NackDecision) error {
		for _, d := range decisions {
			switch d.Action {
			case anansi.NackDefer:
				nackDefers.Add(1)
			case anansi.NackRetry:
				nackRetries.Add(1)
			}
		}
		return nil
	})

	// BreakerMiddleware trips on 429 with short 40ms cooldown so subsequent pops hit ErrHostCoolingDown -> NackDefer.
	breaker := anansi.NewHostBreaker(anansi.WithBreakerBase(40 * time.Millisecond))
	tlsDL := atls.NewDownloader(atls.WithRequestTimeout(5 * time.Second))
	t.Cleanup(func() { _ = tlsDL.Close() })
	dlq := anansi.NewMemoryDeadLetterSink(100)
	t.Cleanup(func() { _ = dlq.Close() })

	var okHits atomic.Int32
	spider := &e2eFuncSpider{
		name: "chaos-429-breaker",
		seeds: []*anansi.Request{
			anansi.NewRequest(chaos.URL()+"/throttle-429?key=budget", anansi.WithMaxRetries(1)),
		},
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
				if resp.StatusCode == http.StatusOK {
					okHits.Add(1)
				}
				return nil
			})
		},
	}

	eng := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithFrontier(faultyFrontier),
		anansi.WithDownloader(tlsDL),
		anansi.WithMiddleware(anansi.BreakerMiddleware(breaker)),
		anansi.WithDeadLetterSink(dlq),
		anansi.WithThrottleCooldown(25*time.Millisecond),
		anansi.WithPollInterval(10*time.Millisecond),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := eng.Run(ctx, spider); err != nil {
		t.Fatalf("Engine.Run failed: %v", err)
	}

	if okHits.Load() != 1 {
		t.Fatalf("expected /throttle-429 to eventually succeed once, got %d", okHits.Load())
	}
	if nackDefers.Load() < 3 {
		t.Fatalf("expected >=3 NackDefer deferrals, got %d", nackDefers.Load())
	}
	if nackRetries.Load() != 0 {
		t.Fatalf("Invariant 3 violation: 429/breaker triggered %d NackRetry calls, want 0", nackRetries.Load())
	}
	if recs, _ := dlq.ReadBatch(context.Background(), 10); len(recs) != 0 {
		t.Fatalf("expected 0 dead letters for 429/breaker deferrals, got %d", len(recs))
	}

	_ = tlsDL.Close()
	_ = faultyFrontier.Close()
	_ = dlq.Close()
	chaos.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

func TestE2EEngineChaos_GracefulPhase2ShutdownDrain(t *testing.T) {
	baseline := testkit.BaselineGoroutines()
	chaos := testkit.NewChaosServer(t)

	frontier := anansi.NewMemoryFrontier()
	t.Cleanup(func() { _ = frontier.Close() })
	memPipe := newUpsertMemoryPipeline()
	tlsDL := atls.NewDownloader(atls.WithRequestTimeout(5 * time.Second))
	t.Cleanup(func() { _ = tlsDL.Close() })

	parseStarted := make(chan struct{})
	releaseParse := make(chan struct{})
	var parsedCount atomic.Int32

	spider := &e2eFuncSpider{
		name: "chaos-phase2-drain",
		seeds: []*anansi.Request{
			anansi.NewRequest(chaos.URL() + "/article/1"),
			anansi.NewRequest(chaos.URL() + "/article/2"),
			anansi.NewRequest(chaos.URL() + "/article/3"),
		},
		register: func(r *anansi.Router) {
			r.Default(func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				if parsedCount.Add(1) == 1 {
					close(parseStarted)
					<-releaseParse
				}
				doc := selector.New(resp)
				title := doc.CSS("h1").First()
				id := strings.TrimPrefix(title, "Article ")
				return scope.EmitItem(chaosArticleItem{ID: id, Title: title})
			})
		},
	}

	eng := anansi.NewEngine(
		anansi.WithConcurrency(1),
		anansi.WithFrontier(frontier),
		anansi.WithDownloader(tlsDL),
		anansi.WithPipeline(memPipe),
		anansi.WithItemBatchSize(10),
		anansi.WithItemFlushInterval(5*time.Second),
		anansi.WithShutdownTimeout(3*time.Second),
		anansi.WithPollInterval(10*time.Millisecond),
	)

	runDone := make(chan error, 1)
	go func() {
		runDone <- eng.Run(context.Background(), spider)
	}()

	<-parseStarted
	// Initiate Phase 1 graceful shutdown while 1 parse is in-flight and 2 requests remain queued.
	eng.Stop()
	time.Sleep(30 * time.Millisecond)
	close(releaseParse)

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Engine.Run graceful shutdown err = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Engine.Run did not finish Phase 2 drain in time")
	}

	// The in-flight parse MUST have flushed its item and acked cleanly; remaining 2 stay Ready (0 InFlight).
	if got := len(memPipe.Snapshot()); got != 1 {
		t.Fatalf("Phase 2 drain committed %d items, want 1", got)
	}
	st, err := frontier.Stats(context.Background())
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if st.InFlight != 0 || st.Ready != 2 {
		t.Fatalf("post-drain frontier stats = %+v, want InFlight=0 Ready=2", st)
	}

	_ = tlsDL.Close()
	_ = frontier.Close()
	chaos.Close()

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}

// --- In-memory lock & stores for multi-node 2-coordinator takeover E2E test ---

type memDistLock struct {
	mu             sync.Mutex
	locks          map[string]anansi.LockLease
	dropReleaseFor map[string]bool
	seq            atomic.Int64
}

func newMemDistLock() *memDistLock {
	return &memDistLock{
		locks:          make(map[string]anansi.LockLease),
		dropReleaseFor: make(map[string]bool),
	}
}

// SimulateCrash causes Release calls from owner to be dropped silently without
// deleting the held lock, mimicking an ungraceful SIGKILL / OOM crash so the
// standby node must wait for LockTTL expiry to take over leadership.
func (l *memDistLock) SimulateCrash(owner string) {
	l.mu.Lock()
	l.dropReleaseFor[owner] = true
	l.mu.Unlock()
}

func (l *memDistLock) CurrentOwner(key string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	cur, ok := l.locks[key]
	if !ok || !cur.ExpiresAt.After(time.Now()) {
		return ""
	}
	return cur.Owner
}

func (l *memDistLock) Acquire(_ context.Context, key, owner string, ttl time.Duration) (anansi.LockLease, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if cur, ok := l.locks[key]; ok && cur.ExpiresAt.After(now) {
		return anansi.LockLease{}, false, nil
	}
	lease := anansi.LockLease{
		Key:       key,
		Owner:     owner,
		Token:     fmt.Sprintf("%s-%d", owner, l.seq.Add(1)),
		ExpiresAt: now.Add(ttl),
	}
	l.locks[key] = lease
	return lease, true, nil
}

func (l *memDistLock) Renew(_ context.Context, lease anansi.LockLease, ttl time.Duration) (anansi.LockLease, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cur, ok := l.locks[lease.Key]
	if !ok || cur.Token != lease.Token || !cur.ExpiresAt.After(time.Now()) {
		return anansi.LockLease{}, anansi.ErrLeaseLost
	}
	cur.ExpiresAt = time.Now().Add(ttl)
	l.locks[lease.Key] = cur
	return cur, nil
}

func (l *memDistLock) Release(_ context.Context, lease anansi.LockLease) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.dropReleaseFor[lease.Owner] {
		// Ungraceful crash: skip releasing the lock so it remains held until LockTTL expires.
		return nil
	}
	cur, ok := l.locks[lease.Key]
	if !ok || cur.Token != lease.Token {
		return anansi.ErrLeaseLost
	}
	delete(l.locks, lease.Key)
	return nil
}

type chaosMemTaskStore struct {
	mu             sync.Mutex
	tasks          map[string]*anansi.SeedTask
	reclaimedCount atomic.Int64
}

func newChaosMemTaskStore(seeds ...anansi.SeedTask) *chaosMemTaskStore {
	s := &chaosMemTaskStore{tasks: make(map[string]*anansi.SeedTask, len(seeds))}
	for i := range seeds {
		cp := seeds[i]
		s.tasks[cp.ID] = &cp
	}
	return s
}

func (s *chaosMemTaskStore) Snapshot(taskID string) anansi.SeedTask {
	s.mu.Lock()
	defer s.mu.Unlock()
	if tk, ok := s.tasks[taskID]; ok {
		return *tk
	}
	return anansi.SeedTask{}
}

func (s *chaosMemTaskStore) ClaimBatch(_ context.Context, spider, owner string, limit int, leaseTTL time.Duration) ([]anansi.SeedTask, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var out []anansi.SeedTask
	for _, tk := range s.tasks {
		if len(out) >= limit {
			break
		}
		if tk.Spider == spider && tk.State == anansi.TaskPending {
			tk.State = anansi.TaskRunning
			tk.LeaseOwner = owner
			tk.LeaseUntil = now.Add(leaseTTL)
			tk.Attempts++
			out = append(out, *tk)
		}
	}
	return out, nil
}

func (s *chaosMemTaskStore) MarkDone(_ context.Context, taskID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tk, ok := s.tasks[taskID]
	if !ok || tk.State != anansi.TaskRunning {
		return anansi.ErrLeaseLost
	}
	tk.State = anansi.TaskDone
	return nil
}

func (s *chaosMemTaskStore) MarkFailed(_ context.Context, taskID string, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tk, ok := s.tasks[taskID]
	if !ok || tk.State != anansi.TaskRunning {
		return anansi.ErrLeaseLost
	}
	tk.State = anansi.TaskFailed
	tk.LastError = reason
	return nil
}

func (s *chaosMemTaskStore) ReclaimExpired(_ context.Context, spider string, now time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, tk := range s.tasks {
		if tk.Spider == spider && tk.State == anansi.TaskRunning && !tk.LeaseUntil.After(now) {
			tk.State = anansi.TaskPending
			tk.LeaseOwner = ""
			n++
		}
	}
	if n > 0 {
		s.reclaimedCount.Add(n)
	}
	return n, nil
}

func (s *chaosMemTaskStore) Close() error { return nil }

type chaosMemBatchStore struct {
	mu      sync.Mutex
	current *anansi.BatchRecord
}

func (b *chaosMemBatchStore) CurrentBatch(_ context.Context, _ string) (*anansi.BatchRecord, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.current == nil {
		return nil, nil
	}
	cp := *b.current
	return &cp, nil
}

func (b *chaosMemBatchStore) AdvanceBatch(_ context.Context, spider string, prevVersion int64) (*anansi.BatchRecord, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var curVer int64
	if b.current != nil {
		curVer = b.current.Version
	}
	if curVer != prevVersion {
		return nil, errors.New("batch version conflict")
	}
	next := &anansi.BatchRecord{
		Spider:     spider,
		Version:    prevVersion + 1,
		StartedAt:  time.Now(),
		TotalTasks: 1,
	}
	b.current = next
	cp := *next
	return &cp, nil
}

func (b *chaosMemBatchStore) UpdateProgress(_ context.Context, _ string, version int64, doneDelta, failedDelta int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.current == nil || b.current.Version != version {
		return errors.New("batch version mismatch")
	}
	b.current.DoneTasks += doneDelta
	b.current.FailedTasks += failedDelta
	return nil
}

func (b *chaosMemBatchStore) Close() error { return nil }

func TestE2EEngineChaos_TwoCoordinatorLeaderTakeoverAndBatchFencing(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	synctest.Test(t, func(t *testing.T) {
		lock := newMemDistLock()
		taskStore := newChaosMemTaskStore(
			anansi.SeedTask{ID: "coord-t1", Spider: "takeover-spider", BatchVersion: 1, State: anansi.TaskPending, Payload: []byte("https://example.com/t1")},
		)
		batchStore := &chaosMemBatchStore{}
		frontier := anansi.NewMemoryFrontier()
		t.Cleanup(func() { _ = frontier.Close() })

		builder := func(task anansi.SeedTask) ([]*anansi.Request, error) {
			return []*anansi.Request{anansi.NewRequest(string(task.Payload), anansi.WithFilterRepeat(false))}, nil
		}

		cfgFor := func(owner string) anansi.BatchCoordinatorConfig {
			return anansi.BatchCoordinatorConfig{
				TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{
					Spider:          "takeover-spider",
					Owner:           owner,
					LockKey:         "takeover-lock",
					LockTTL:         120 * time.Millisecond,
					PollInterval:    20 * time.Millisecond,
					ReclaimInterval: 30 * time.Millisecond,
					TaskLeaseTTL:    150 * time.Millisecond,
					LowWatermark:    10,
				},
				BatchInterval: 20 * time.Millisecond,
			}
		}

		coordA := anansi.NewBatchCoordinator(cfgFor("node-A"), taskStore, batchStore, frontier, lock, builder)
		coordB := anansi.NewBatchCoordinator(cfgFor("node-B"), taskStore, batchStore, frontier, lock, builder)

		ctxA, cancelA := context.WithCancel(context.Background())
		ctxB, cancelB := context.WithCancel(context.Background())
		defer cancelA()
		defer cancelB()

		doneA := make(chan error, 1)
		doneB := make(chan error, 1)
		go func() { doneA <- coordA.Run(ctxA) }()

		// Deterministic virtual-clock wait for node-A to acquire lock, init Batch 1, and pump coord-t1.
		for range 20 {
			synctest.Wait()
			if st, _ := frontier.Stats(context.Background()); st.Ready == 1 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if st, _ := frontier.Stats(context.Background()); st.Ready != 1 {
			t.Fatalf("node-A did not pump initial task; frontier=%+v", st)
		}
		if got := lock.CurrentOwner("takeover-lock"); got != "node-A" {
			t.Fatalf("expected leader lock owner node-A, got %q", got)
		}
		if tk := taskStore.Snapshot("coord-t1"); tk.State != anansi.TaskRunning || tk.LeaseOwner != "node-A" || tk.Attempts != 1 {
			t.Fatalf("unexpected initial task state: %+v", tk)
		}

		// Start standby node-B and prove it CANNOT steal leadership while node-A is alive.
		go func() { doneB <- coordB.Run(ctxB) }()
		time.Sleep(40 * time.Millisecond)
		synctest.Wait()
		if got := lock.CurrentOwner("takeover-lock"); got != "node-A" {
			t.Fatalf("standby node-B stole lock prematurely: owner=%q", got)
		}

		// Simulate ungraceful crash of node-A (skipping graceful lock.Release!).
		lock.SimulateCrash("node-A")
		cancelA()
		<-doneA

		// Immediately after crash, lock MUST still belong to dead node-A until LockTTL expires.
		if got := lock.CurrentOwner("takeover-lock"); got != "node-A" {
			t.Fatalf("expected ungraceful crash to leave lock held by node-A until LockTTL, got %q", got)
		}

		// Drain the orphaned frontier lease pumped by crashed node-A (simulating a worker
		// whose completion event was lost before reaching crashed node-A).
		orphan, err := frontier.PopBatch(context.Background(), anansi.PopParams{Limit: 1, LeaseTTL: time.Second})
		if err != nil || len(orphan) != 1 {
			t.Fatalf("PopBatch(orphan): len=%d err=%v", len(orphan), err)
		}
		if err := frontier.AckBatch(context.Background(), orphan); err != nil {
			t.Fatalf("AckBatch(orphan): %v", err)
		}

		// Advance virtual time past LockTTL (120ms) + TaskLeaseTTL (150ms) + ReclaimInterval (30ms):
		// node-B MUST acquire the expired lock, run ReclaimExpired to reset coord-t1 -> TaskPending,
		// re-claim coord-t1 (Attempts == 2, LeaseOwner == "node-B"), and re-pump it to Frontier.
		for range 30 {
			synctest.Wait()
			tk := taskStore.Snapshot("coord-t1")
			st, _ := frontier.Stats(context.Background())
			if lock.CurrentOwner("takeover-lock") == "node-B" &&
				taskStore.reclaimedCount.Load() >= 1 &&
				tk.State == anansi.TaskRunning &&
				tk.LeaseOwner == "node-B" &&
				tk.Attempts == 2 &&
				st.Ready == 1 {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}

		if got := lock.CurrentOwner("takeover-lock"); got != "node-B" {
			t.Fatalf("node-B did not acquire lock after LockTTL expiry; owner=%q", got)
		}
		if got := taskStore.reclaimedCount.Load(); got < 1 {
			t.Fatalf("expected node-B ReclaimExpired >= 1, got %d", got)
		}
		tk := taskStore.Snapshot("coord-t1")
		if tk.State != anansi.TaskRunning || tk.LeaseOwner != "node-B" || tk.Attempts != 2 {
			t.Fatalf("expected coord-t1 reclaimed and re-claimed by node-B (Attempts=2), got %+v", tk)
		}

		// Pop and acknowledge the reclaimed request, then deliver TaskCommitted to node-B.
		reclaimedLeases, err := frontier.PopBatch(context.Background(), anansi.PopParams{Limit: 1, LeaseTTL: time.Second})
		if err != nil || len(reclaimedLeases) != 1 {
			t.Fatalf("PopBatch(reclaimed): len=%d err=%v", len(reclaimedLeases), err)
		}
		if err := frontier.AckBatch(context.Background(), reclaimedLeases); err != nil {
			t.Fatalf("AckBatch(reclaimed): %v", err)
		}
		if err := coordB.OnTaskEvent(context.Background(), anansi.TaskEvent{
			Kind:         anansi.TaskCommitted,
			RootTaskID:   "coord-t1",
			RequestID:    reclaimedLeases[0].ID,
			BatchVersion: 1,
		}); err != nil {
			t.Fatalf("node-B OnTaskEvent: %v", err)
		}
		if tkDone := taskStore.Snapshot("coord-t1"); tkDone.State != anansi.TaskDone {
			t.Fatalf("expected coord-t1 state=TaskDone, got %+v", tkDone)
		}

		// Advance virtual time so node-B advances batch_version from 1 -> 2 (CAS fenced).
		for range 20 {
			synctest.Wait()
			if rec, _ := batchStore.CurrentBatch(context.Background(), "takeover-spider"); rec != nil && rec.Version >= 2 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		rec, err := batchStore.CurrentBatch(context.Background(), "takeover-spider")
		if err != nil || rec == nil || rec.Version < 2 {
			t.Fatalf("node-B failed to advance batch_version >= 2; current=%+v err=%v", rec, err)
		}

		// Verify stale CAS AdvanceBatch(prevVersion=1) is rejected by batch_version fencing.
		if _, err := batchStore.AdvanceBatch(context.Background(), "takeover-spider", 1); err == nil {
			t.Fatal("expected stale AdvanceBatch(prevVersion=1) to fail batch_version fencing")
		}

		cancelB()
		<-doneB
		_ = frontier.Close()
	})

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}
