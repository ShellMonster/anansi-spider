package anansi_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// --- In-memory Control Plane SPI test doubles ---

type memTaskStore struct {
	mu           sync.Mutex
	tasks        []anansi.SeedTask
	reclaimCalls atomic.Int32
}

func newMemTaskStore(tasks ...anansi.SeedTask) *memTaskStore {
	return &memTaskStore{tasks: tasks}
}

func (s *memTaskStore) ClaimBatch(_ context.Context, spider, owner string, limit int, leaseTTL time.Duration) ([]anansi.SeedTask, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var out []anansi.SeedTask
	for i := range s.tasks {
		if len(out) >= limit {
			break
		}
		if s.tasks[i].Spider == spider && s.tasks[i].State == anansi.TaskPending {
			s.tasks[i].State = anansi.TaskRunning
			s.tasks[i].LeaseOwner = owner
			s.tasks[i].LeaseUntil = now.Add(leaseTTL)
			s.tasks[i].Attempts++
			s.tasks[i].UpdatedAt = now
			out = append(out, s.tasks[i])
		}
	}
	return out, nil
}

func (s *memTaskStore) MarkDone(_ context.Context, taskID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.tasks {
		if s.tasks[i].ID == taskID {
			s.tasks[i].State = anansi.TaskDone
			s.tasks[i].UpdatedAt = time.Now()
			return nil
		}
	}
	return fmt.Errorf("task %q not found", taskID)
}

func (s *memTaskStore) MarkFailed(_ context.Context, taskID string, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.tasks {
		if s.tasks[i].ID == taskID {
			s.tasks[i].State = anansi.TaskFailed
			s.tasks[i].LastError = reason
			s.tasks[i].UpdatedAt = time.Now()
			return nil
		}
	}
	return fmt.Errorf("task %q not found", taskID)
}

func (s *memTaskStore) ReclaimExpired(_ context.Context, spider string, now time.Time) (int64, error) {
	s.reclaimCalls.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	var reclaimed int64
	for i := range s.tasks {
		if s.tasks[i].Spider == spider &&
			s.tasks[i].State == anansi.TaskRunning &&
			!s.tasks[i].LeaseUntil.IsZero() &&
			!s.tasks[i].LeaseUntil.After(now) {
			s.tasks[i].State = anansi.TaskPending
			s.tasks[i].LeaseOwner = ""
			s.tasks[i].LeaseUntil = time.Time{}
			reclaimed++
		}
	}
	return reclaimed, nil
}

func (s *memTaskStore) Close() error { return nil }

func (s *memTaskStore) taskState(id string) (anansi.TaskState, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range s.tasks {
		if t.ID == id {
			return t.State, t.LastError
		}
	}
	return 255, ""
}

type memLock struct {
	mu         sync.Mutex
	leases     map[string]anansi.LockLease
	nextToken  int64
	renewCalls atomic.Int32
	releases   atomic.Int32
}

func newMemLock() *memLock {
	return &memLock{leases: make(map[string]anansi.LockLease)}
}

func (l *memLock) Acquire(_ context.Context, key, owner string, ttl time.Duration) (anansi.LockLease, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if cur, ok := l.leases[key]; ok && cur.ExpiresAt.After(now) {
		return anansi.LockLease{}, false, nil
	}
	l.nextToken++
	lease := anansi.LockLease{
		Key:       key,
		Owner:     owner,
		Token:     fmt.Sprintf("lock-%d", l.nextToken),
		ExpiresAt: now.Add(ttl),
	}
	l.leases[key] = lease
	return lease, true, nil
}

func (l *memLock) Renew(_ context.Context, lease anansi.LockLease, ttl time.Duration) (anansi.LockLease, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cur, ok := l.leases[lease.Key]
	if !ok || cur.Token != lease.Token {
		return anansi.LockLease{}, anansi.ErrLeaseLost
	}
	cur.ExpiresAt = time.Now().Add(ttl)
	l.leases[lease.Key] = cur
	l.renewCalls.Add(1)
	return cur, nil
}

func (l *memLock) Release(_ context.Context, lease anansi.LockLease) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if cur, ok := l.leases[lease.Key]; ok && cur.Token == lease.Token {
		delete(l.leases, lease.Key)
		l.releases.Add(1)
	}
	return nil
}

type memBatchStore struct {
	mu           sync.Mutex
	current      *anansi.BatchRecord
	tasksPerRun  int64
	advanceCalls atomic.Int32
	updateCalls  atomic.Int32
}

func (b *memBatchStore) CurrentBatch(_ context.Context, _ string) (*anansi.BatchRecord, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.current == nil {
		return nil, nil
	}
	cp := *b.current
	return &cp, nil
}

func (b *memBatchStore) AdvanceBatch(_ context.Context, spider string, prevVersion int64) (*anansi.BatchRecord, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	curVer := int64(0)
	if b.current != nil {
		curVer = b.current.Version
	}
	if curVer != prevVersion {
		return nil, fmt.Errorf("batch version CAS conflict: got %d, current %d", prevVersion, curVer)
	}
	b.advanceCalls.Add(1)
	b.current = &anansi.BatchRecord{
		Spider:     spider,
		Version:    prevVersion + 1,
		StartedAt:  time.Now(),
		TotalTasks: b.tasksPerRun,
	}
	cp := *b.current
	return &cp, nil
}

func (b *memBatchStore) UpdateProgress(_ context.Context, _ string, version int64, doneDelta, failedDelta int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.current == nil || b.current.Version != version {
		return fmt.Errorf("stale batch version %d", version)
	}
	b.updateCalls.Add(1)
	b.current.DoneTasks += doneDelta
	b.current.FailedTasks += failedDelta
	if b.current.TotalTasks > 0 && b.current.DoneTasks+b.current.FailedTasks >= b.current.TotalTasks {
		b.current.FinishedAt = time.Now()
	}
	return nil
}

func (b *memBatchStore) Close() error { return nil }

// --- Deterministic synctest Coordinator tests ---

func TestTaskCoordinatorLeaderElectionReclaimAndEventHandling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		store := newMemTaskStore(
			anansi.SeedTask{ID: "t1", Spider: "jobs", State: anansi.TaskPending, Payload: []byte("https://example.com/1")},
			anansi.SeedTask{ID: "t2", Spider: "jobs", State: anansi.TaskPending, Payload: []byte("https://example.com/2")},
			// Expired running task to be reclaimed after ReclaimInterval.
			anansi.SeedTask{
				ID:         "t3-expired",
				Spider:     "jobs",
				State:      anansi.TaskRunning,
				LeaseOwner: "dead-worker",
				LeaseUntil: now.Add(-1 * time.Second),
				Payload:    []byte("https://example.com/3"),
			},
		)
		frontier := newStubFrontier()
		lock := newMemLock()

		builder := func(task anansi.SeedTask) ([]*anansi.Request, error) {
			return []*anansi.Request{anansi.NewRequest(string(task.Payload))}, nil
		}

		cfg1 := anansi.TaskCoordinatorConfig{
			Spider:          "jobs",
			Owner:           "coord-1",
			LockTTL:         300 * time.Millisecond,
			PollInterval:    50 * time.Millisecond,
			ReclaimInterval: 150 * time.Millisecond,
			TaskLeaseTTL:    5 * time.Second,
			LowWatermark:    10,
			ClaimBatchSize:  2,
		}
		cfg2 := cfg1
		cfg2.Owner = "coord-2"

		coord1 := anansi.NewTaskCoordinator(cfg1, store, frontier, lock, builder)
		coord2 := anansi.NewTaskCoordinator(cfg2, store, frontier, lock, builder)

		ctx1, cancel1 := context.WithCancel(context.Background())
		ctx2, cancel2 := context.WithCancel(context.Background())

		done1 := make(chan error, 1)
		done2 := make(chan error, 1)
		go func() { done1 <- coord1.Run(ctx1) }()
		// Let coord1 acquire leader lock first and pump initial batch (t1, t2).
		synctest.Wait()

		go func() { done2 <- coord2.Run(ctx2) }()

		// Advance virtual time past ReclaimInterval (150ms) + LockTTL/3 renewals (100ms) + PollInterval.
		time.Sleep(260 * time.Millisecond)
		synctest.Wait()

		// Lock should have been renewed >= 2 times and expired t3-expired reclaimed & pushed!
		if lock.renewCalls.Load() < 2 {
			t.Fatalf("expected >= 2 leader lock renewals, got %d", lock.renewCalls.Load())
		}
		if store.reclaimCalls.Load() < 1 {
			t.Fatalf("expected >= 1 ReclaimExpired call, got %d", store.reclaimCalls.Load())
		}

		frontier.mu.Lock()
		pushed := make([]*anansi.Request, len(frontier.ready))
		for i, e := range frontier.ready {
			pushed[i] = e.req
		}
		frontier.mu.Unlock()
		if len(pushed) != 3 {
			t.Fatalf("expected 3 pushed requests (t1, t2, reclaimed t3), got %d", len(pushed))
		}
		for _, r := range pushed {
			if r.RootTaskID == "" {
				t.Fatalf("expected RootTaskID set on pushed request %+v", r)
			}
		}

		// Test EventListener transitions: t1 committed -> Done, t2 dead-lettered -> Failed.
		if err := coord1.OnTaskEvent(context.Background(), anansi.TaskEvent{
			Kind:       anansi.TaskCommitted,
			RootTaskID: "t1",
			OccurredAt: time.Now(),
		}); err != nil {
			t.Fatalf("OnTaskEvent(TaskCommitted) failed: %v", err)
		}
		if err := coord1.OnTaskEvent(context.Background(), anansi.TaskEvent{
			Kind:       anansi.TaskDeadLettered,
			RootTaskID: "t2",
			Err:        errors.New("403 forbidden"),
			OccurredAt: time.Now(),
		}); err != nil {
			t.Fatalf("OnTaskEvent(TaskDeadLettered) failed: %v", err)
		}

		if st, _ := store.taskState("t1"); st != anansi.TaskDone {
			t.Fatalf("t1 state = %v, want TaskDone", st)
		}
		if st, reason := store.taskState("t2"); st != anansi.TaskFailed || reason != "403 forbidden" {
			t.Fatalf("t2 state = (%v, %q), want (TaskFailed, 403 forbidden)", st, reason)
		}

		// Stop leader coord1 -> coord2 must acquire leadership and take over!
		cancel1()
		<-done1

		// Add a 4th pending task for coord2 to claim after failover.
		store.mu.Lock()
		store.tasks = append(store.tasks, anansi.SeedTask{
			ID:      "t4-failover",
			Spider:  "jobs",
			State:   anansi.TaskPending,
			Payload: []byte("https://example.com/4"),
		})
		store.mu.Unlock()

		time.Sleep(100 * time.Millisecond)
		synctest.Wait()

		if st, _ := store.taskState("t4-failover"); st != anansi.TaskRunning {
			t.Fatalf("expected failover leader coord2 to claim t4-failover, got state %v", st)
		}

		cancel2()
		<-done2

		if lock.releases.Load() < 2 {
			t.Fatalf("expected both leaders to release lock on shutdown, got %d releases", lock.releases.Load())
		}
	})
}

func TestBatchCoordinatorPeriodicAdvancementProgressAndETA(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newMemTaskStore()
		batchStore := &memBatchStore{tasksPerRun: 4}
		frontier := newStubFrontier()
		lock := newMemLock()

		var advancedVersions []int64
		var advMu sync.Mutex

		bc := anansi.NewBatchCoordinator(
			anansi.BatchCoordinatorConfig{
				TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{
					Spider:          "catalog",
					Owner:           "batch-leader",
					LockTTL:         1 * time.Second,
					PollInterval:    100 * time.Millisecond,
					ReclaimInterval: 5 * time.Second,
					LowWatermark:    10,
				},
				BatchInterval:    10 * time.Second,
				ThroughputWindow: 1 * time.Minute,
				OnBatchAdvance: func(_ context.Context, batch *anansi.BatchRecord) error {
					advMu.Lock()
					advancedVersions = append(advancedVersions, batch.Version)
					advMu.Unlock()
					// Seed 4 tasks for the newly advanced batch.
					store.mu.Lock()
					for i := range 4 {
						store.tasks = append(store.tasks, anansi.SeedTask{
							ID:           fmt.Sprintf("v%d-t%d", batch.Version, i+1),
							Spider:       "catalog",
							BatchVersion: batch.Version,
							State:        anansi.TaskPending,
							Payload:      []byte(fmt.Sprintf("https://example.com/v%d/%d", batch.Version, i+1)),
						})
					}
					store.mu.Unlock()
					return nil
				},
			},
			store,
			batchStore,
			frontier,
			lock,
			func(task anansi.SeedTask) ([]*anansi.Request, error) {
				return []*anansi.Request{anansi.NewRequest(string(task.Payload))}, nil
			},
		)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- bc.Run(ctx) }()

		// Initial tick initializes Batch version 1 and pumps its 4 tasks.
		synctest.Wait()
		if v := bc.CurrentVersion(); v != 1 {
			t.Fatalf("initial batch version = %d, want 1", v)
		}

		// Complete 2 of 4 tasks after 2 seconds -> throughput = 1 task/sec, remaining = 2, ETA = 2s!
		time.Sleep(2 * time.Second)
		if err := bc.OnTaskEvent(context.Background(), anansi.TaskEvent{
			Kind:       anansi.TaskCommitted,
			RootTaskID: "v1-t1",
			OccurredAt: time.Now(),
		}); err != nil {
			t.Fatalf("OnTaskEvent(v1-t1): %v", err)
		}
		if err := bc.OnTaskEvent(context.Background(), anansi.TaskEvent{
			Kind:       anansi.TaskCommitted,
			RootTaskID: "v1-t2",
			OccurredAt: time.Now(),
		}); err != nil {
			t.Fatalf("OnTaskEvent(v1-t2): %v", err)
		}

		prog := bc.Progress()
		if prog.Version != 1 || prog.DoneTasks != 2 || prog.RemainingTasks != 2 {
			t.Fatalf("unexpected progress: %+v", prog)
		}
		if prog.ThroughputPerSec < 0.9 || prog.ThroughputPerSec > 1.1 {
			t.Fatalf("ThroughputPerSec = %v, want ~1.0", prog.ThroughputPerSec)
		}
		if prog.ETA < 1900*time.Millisecond || prog.ETA > 2100*time.Millisecond {
			t.Fatalf("ETA = %v, want ~2s", prog.ETA)
		}

		// Finish remaining 2 tasks (1 done, 1 failed) at t=4s -> BatchInterval (10s) has NOT elapsed yet.
		time.Sleep(2 * time.Second)
		_ = bc.OnTaskEvent(context.Background(), anansi.TaskEvent{Kind: anansi.TaskCommitted, RootTaskID: "v1-t3"})
		_ = bc.OnTaskEvent(context.Background(), anansi.TaskEvent{Kind: anansi.TaskDeadLettered, RootTaskID: "v1-t4", Err: errors.New("404")})

		time.Sleep(1 * time.Second) // t=5s < 10s
		synctest.Wait()
		if v := bc.CurrentVersion(); v != 1 {
			t.Fatalf("batch advanced prematurely at t=5s: version=%d, want 1", v)
		}

		// Advance clock past BatchInterval (t=10.2s) -> CAS AdvanceBatch(prevVersion=1) moves to version 2!
		time.Sleep(5200 * time.Millisecond)
		synctest.Wait()
		if v := bc.CurrentVersion(); v != 2 {
			t.Fatalf("expected batch version 2 after BatchInterval, got %d", v)
		}

		advMu.Lock()
		gotVersions := append([]int64(nil), advancedVersions...)
		advMu.Unlock()
		if len(gotVersions) != 2 || gotVersions[0] != 1 || gotVersions[1] != 2 {
			t.Fatalf("advancedVersions = %v, want [1 2]", gotVersions)
		}

		cancel()
		<-done
	})
}

func TestBatchCoordinatorDirectSettlementInPumpOnceAdvancesBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newMemTaskStore()
		batchStore := &memBatchStore{tasksPerRun: 3}
		frontier := newStubFrontier()
		filter := newStubFilter()
		lock := newMemLock()

		dupReq := anansi.NewRequest("https://example.com/already-seen")
		dupFP, _ := dupReq.Fingerprint()
		filter.seen[dupFP] = true

		bc := anansi.NewBatchCoordinator(
			anansi.BatchCoordinatorConfig{
				TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{
					Spider:          "direct-settle",
					Owner:           "leader",
					LockTTL:         1 * time.Second,
					PollInterval:    50 * time.Millisecond,
					ReclaimInterval: 5 * time.Second,
					LowWatermark:    10,
					Filter:          filter,
				},
				BatchInterval: 200 * time.Millisecond,
				OnBatchAdvance: func(_ context.Context, batch *anansi.BatchRecord) error {
					if batch.Version == 1 {
						store.mu.Lock()
						store.tasks = append(store.tasks,
							anansi.SeedTask{ID: "t-err", Spider: "direct-settle", BatchVersion: 1, State: anansi.TaskPending, Payload: []byte("err")},
							anansi.SeedTask{ID: "t-empty", Spider: "direct-settle", BatchVersion: 1, State: anansi.TaskPending, Payload: []byte("empty")},
							anansi.SeedTask{ID: "t-dedup", Spider: "direct-settle", BatchVersion: 1, State: anansi.TaskPending, Payload: []byte("dedup")},
						)
						store.mu.Unlock()
					}
					return nil
				},
			},
			store,
			batchStore,
			frontier,
			lock,
			func(task anansi.SeedTask) ([]*anansi.Request, error) {
				switch string(task.Payload) {
				case "err":
					return nil, errors.New("bad seed payload")
				case "empty":
					return nil, nil
				case "dedup":
					return []*anansi.Request{anansi.NewRequest("https://example.com/already-seen")}, nil
				default:
					return nil, nil
				}
			},
		)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- bc.Run(ctx) }()

		// Initial cycle initializes Batch 1 and pumps + directly settles all 3 tasks.
		synctest.Wait()

		if st, _ := store.taskState("t-err"); st != anansi.TaskFailed {
			t.Fatalf("t-err state = %v, want TaskFailed", st)
		}
		if st, _ := store.taskState("t-empty"); st != anansi.TaskDone {
			t.Fatalf("t-empty state = %v, want TaskDone", st)
		}
		if st, _ := store.taskState("t-dedup"); st != anansi.TaskDone {
			t.Fatalf("t-dedup state = %v, want TaskDone", st)
		}

		prog := bc.Progress()
		if prog.Version != 1 || prog.DoneTasks != 2 || prog.FailedTasks != 1 || prog.RemainingTasks != 0 {
			t.Fatalf("expected direct-settled tasks counted in BatchStore progress, got %+v", prog)
		}

		// Once BatchInterval elapses, Batch 1 must advance cleanly to Batch 2 (never wedge).
		time.Sleep(260 * time.Millisecond)
		synctest.Wait()
		if v := bc.CurrentVersion(); v != 2 {
			t.Fatalf("expected batch advancement to version 2 after direct settlements, got %d", v)
		}

		cancel()
		<-done
	})
}

func TestBatchCoordinatorOneToNSeedBuilderSettlesExactlyOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newMemTaskStore(
			anansi.SeedTask{ID: "t-commit-3", Spider: "multi", BatchVersion: 1, State: anansi.TaskPending, Payload: []byte("ok")},
			anansi.SeedTask{ID: "t-fail-3", Spider: "multi", BatchVersion: 1, State: anansi.TaskPending, Payload: []byte("fail")},
		)
		batchStore := &memBatchStore{
			tasksPerRun: 2,
			current: &anansi.BatchRecord{
				Spider:     "multi",
				Version:    1,
				StartedAt:  time.Now(),
				TotalTasks: 2,
			},
		}
		frontier := newStubFrontier()

		bc := anansi.NewBatchCoordinator(
			anansi.BatchCoordinatorConfig{
				TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{
					Spider:       "multi",
					Owner:        "leader",
					LowWatermark: 100,
				},
			},
			store,
			batchStore,
			frontier,
			nil,
			func(task anansi.SeedTask) ([]*anansi.Request, error) {
				return []*anansi.Request{
					anansi.NewRequest(fmt.Sprintf("https://example.com/%s/1", task.ID)),
					anansi.NewRequest(fmt.Sprintf("https://example.com/%s/2", task.ID)),
					anansi.NewRequest(fmt.Sprintf("https://example.com/%s/3", task.ID)),
				}, nil
			},
		)

		pushed, err := bc.PumpOnce(context.Background())
		if err != nil || pushed != 6 {
			t.Fatalf("PumpOnce = (%d, %v), want (6, nil)", pushed, err)
		}

		// Commit 2 of 3 children for t-commit-3 -> must NOT settle yet.
		for range 2 {
			if err := bc.OnTaskEvent(context.Background(), anansi.TaskEvent{
				Kind:         anansi.TaskCommitted,
				RootTaskID:   "t-commit-3",
				BatchVersion: 1,
			}); err != nil {
				t.Fatalf("OnTaskEvent commit: %v", err)
			}
		}
		if st, _ := store.taskState("t-commit-3"); st != anansi.TaskRunning {
			t.Fatalf("t-commit-3 settled prematurely after 2/3 commits: state=%v", st)
		}
		if got := batchStore.updateCalls.Load(); got != 0 {
			t.Fatalf("UpdateProgress called prematurely (%d times) before all 3 children committed", got)
		}

		// 3rd child commits -> MarkDone + UpdateProgress called EXACTLY ONCE.
		if err := bc.OnTaskEvent(context.Background(), anansi.TaskEvent{
			Kind:         anansi.TaskCommitted,
			RootTaskID:   "t-commit-3",
			BatchVersion: 1,
		}); err != nil {
			t.Fatalf("OnTaskEvent 3rd commit: %v", err)
		}
		if st, _ := store.taskState("t-commit-3"); st != anansi.TaskDone {
			t.Fatalf("t-commit-3 state = %v, want TaskDone", st)
		}
		if got := batchStore.updateCalls.Load(); got != 1 {
			t.Fatalf("UpdateProgress calls = %d, want 1", got)
		}

		// For t-fail-3: 1st child fails -> MarkFailed + UpdateProgress ONCE; 2nd & 3rd commits must be ignored.
		if err := bc.OnTaskEvent(context.Background(), anansi.TaskEvent{
			Kind:         anansi.TaskDeadLettered,
			RootTaskID:   "t-fail-3",
			BatchVersion: 1,
			Err:          errors.New("child 1 fatal"),
		}); err != nil {
			t.Fatalf("OnTaskEvent fail: %v", err)
		}
		for range 2 {
			if err := bc.OnTaskEvent(context.Background(), anansi.TaskEvent{
				Kind:         anansi.TaskCommitted,
				RootTaskID:   "t-fail-3",
				BatchVersion: 1,
			}); err != nil {
				t.Fatalf("OnTaskEvent trailing child commit: %v", err)
			}
		}
		if st, reason := store.taskState("t-fail-3"); st != anansi.TaskFailed || reason != "child 1 fatal" {
			t.Fatalf("t-fail-3 state = (%v, %q), want (TaskFailed, child 1 fatal)", st, reason)
		}
		if got := batchStore.updateCalls.Load(); got != 2 {
			t.Fatalf("UpdateProgress calls = %d, want 2 (1 done + 1 failed)", got)
		}
		rec, _ := batchStore.CurrentBatch(context.Background(), "multi")
		if rec.DoneTasks != 1 || rec.FailedTasks != 1 {
			t.Fatalf("BatchRecord = (done=%d, failed=%d), want (1, 1)", rec.DoneTasks, rec.FailedTasks)
		}
	})
}

func TestBatchCoordinatorVersionFencingAndFollowerRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newMemTaskStore()
		batchStore := &memBatchStore{tasksPerRun: 2}
		frontier := newStubFrontier()
		lock := newMemLock()

		builder := func(task anansi.SeedTask) ([]*anansi.Request, error) {
			return []*anansi.Request{anansi.NewRequest(string(task.Payload))}, nil
		}

		leader := anansi.NewBatchCoordinator(
			anansi.BatchCoordinatorConfig{
				TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{
					Spider:       "fenced",
					Owner:        "leader",
					LowWatermark: 100,
				},
				BatchInterval: 100 * time.Millisecond,
				OnBatchAdvance: func(_ context.Context, batch *anansi.BatchRecord) error {
					store.mu.Lock()
					store.tasks = append(store.tasks,
						anansi.SeedTask{
							ID:           fmt.Sprintf("v%d-t1", batch.Version),
							Spider:       "fenced",
							BatchVersion: batch.Version,
							State:        anansi.TaskPending,
							Payload:      []byte(fmt.Sprintf("https://example.com/v%d/1", batch.Version)),
						},
						anansi.SeedTask{
							ID:           fmt.Sprintf("v%d-t2", batch.Version),
							Spider:       "fenced",
							BatchVersion: batch.Version,
							State:        anansi.TaskPending,
							Payload:      []byte(fmt.Sprintf("https://example.com/v%d/2", batch.Version)),
						},
					)
					store.mu.Unlock()
					return nil
				},
			},
			store,
			batchStore,
			frontier,
			lock,
			builder,
		)

		// Non-leader follower never runs SyncAndMaybeAdvance or PumpOnce.
		follower := anansi.NewBatchCoordinator(
			anansi.BatchCoordinatorConfig{
				TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{
					Spider: "fenced",
					Owner:  "follower",
				},
			},
			store,
			batchStore,
			frontier,
			lock,
			builder,
		)

		// Initialize Batch 1 and pump v1-t1, v1-t2.
		if err := leader.SyncAndMaybeAdvance(context.Background()); err != nil {
			t.Fatalf("SyncAndMaybeAdvance v1: %v", err)
		}
		if _, err := leader.PumpOnce(context.Background()); err != nil {
			t.Fatalf("PumpOnce v1: %v", err)
		}

		// Grab the pushed v1-t2 request to replay later as a stale Batch 1 straggler through Engine.
		frontier.mu.Lock()
		if len(frontier.ready) != 2 {
			frontier.mu.Unlock()
			t.Fatalf("expected 2 v1 requests in frontier, got %d", len(frontier.ready))
		}
		v1StragglerReq := frontier.ready[1].req.CloneForAttempt()
		frontier.ready = nil
		frontier.mu.Unlock()

		// Follower processes v1-t1 (so follower caches CurrentVersion() == 1).
		if err := follower.OnTaskEvent(context.Background(), anansi.TaskEvent{
			Kind:       anansi.TaskCommitted,
			RootTaskID: "v1-t1",
		}); err != nil {
			t.Fatalf("follower OnTaskEvent v1-t1: %v", err)
		}
		if follower.CurrentVersion() != 1 {
			t.Fatalf("follower CurrentVersion = %d, want 1", follower.CurrentVersion())
		}

		// Complete Batch 1 in store and advance to Batch 2 after BatchInterval.
		if err := batchStore.UpdateProgress(context.Background(), "fenced", 1, 1, 0); err != nil {
			t.Fatalf("complete v1 progress: %v", err)
		}
		time.Sleep(150 * time.Millisecond)
		if err := leader.SyncAndMaybeAdvance(context.Background()); err != nil {
			t.Fatalf("SyncAndMaybeAdvance v2: %v", err)
		}
		if leader.CurrentVersion() != 2 {
			t.Fatalf("leader CurrentVersion = %d, want 2", leader.CurrentVersion())
		}
		if _, err := leader.PumpOnce(context.Background()); err != nil {
			t.Fatalf("PumpOnce v2: %v", err)
		}

		// 1. Run the late Batch 1 straggler request through Engine -> Engine must stamp
		// TaskEvent.BatchVersion=1 from request metadata so follower fences it against Batch 2!
		stragglerFrontier := newStubFrontier()
		dl := &stubDownloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
			},
		}
		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithFrontier(stragglerFrontier),
			anansi.WithDownloader(dl),
			anansi.WithEventListener(follower),
			anansi.WithPollInterval(10*time.Millisecond),
		)
		stragglerSpider := &funcSpider{
			name:  "fenced",
			seeds: []*anansi.Request{v1StragglerReq},
			register: func(r *anansi.Router) {
				r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
			},
		}
		if err := eng.Run(context.Background(), stragglerSpider); err != nil {
			t.Fatalf("straggler Engine.Run: %v", err)
		}

		// Also verify unstamped late straggler event on leader is fenced via tracked task BatchVersion=1.
		if err := leader.OnTaskEvent(context.Background(), anansi.TaskEvent{
			Kind:       anansi.TaskCommitted,
			RootTaskID: "v1-t2",
		}); err == nil {
			t.Fatal("expected leader to fence unstamped late Batch 1 straggler against Batch 2")
		}

		// Batch 2 progress MUST remain completely untouched (0 done, 0 failed)!
		rec, _ := batchStore.CurrentBatch(context.Background(), "fenced")
		if rec.Version != 2 || rec.DoneTasks != 0 || rec.FailedTasks != 0 {
			t.Fatalf("late Batch 1 straggler corrupted Batch 2: %+v", rec)
		}

		// 2. Now non-leader follower (which cached version 1) receives Batch 2 events
		// (one stamped with BatchVersion=2, one unstamped with BatchVersion=0):
		// BOTH must refresh CurrentBatch and credit Batch 2 cleanly!
		if err := follower.OnTaskEvent(context.Background(), anansi.TaskEvent{
			Kind:         anansi.TaskCommitted,
			RootTaskID:   "v2-t1",
			BatchVersion: 2,
		}); err != nil {
			t.Fatalf("follower OnTaskEvent v2-t1 (stamped): %v", err)
		}
		if err := follower.OnTaskEvent(context.Background(), anansi.TaskEvent{
			Kind:       anansi.TaskCommitted,
			RootTaskID: "v2-t2",
		}); err != nil {
			t.Fatalf("follower OnTaskEvent v2-t2 (unstamped): %v", err)
		}

		if follower.CurrentVersion() != 2 {
			t.Fatalf("follower CurrentVersion = %d, want 2 after refresh", follower.CurrentVersion())
		}
		rec, _ = batchStore.CurrentBatch(context.Background(), "fenced")
		if rec.Version != 2 || rec.DoneTasks != 2 || rec.FailedTasks != 0 {
			t.Fatalf("expected Batch 2 updated cleanly by follower, got %+v", rec)
		}
	})
}

func TestBatchCoordinatorWithDependencyChecker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		taskStore := newMemTaskStore()
		batchStore := &memBatchStore{tasksPerRun: 0}
		frontier := newStubFrontier()
		lock := newMemLock()

		var upstreamDone atomic.Bool
		var depErr atomic.Pointer[error]
		var checks atomic.Int32
		var advanced atomic.Int32

		bc := anansi.NewBatchCoordinator(
			anansi.BatchCoordinatorConfig{
				TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{
					Spider: "downstream",
					Owner:  "leader-1",
				},
				BatchInterval: 10 * time.Second,
				OnBatchAdvance: func(_ context.Context, b *anansi.BatchRecord) error {
					advanced.Add(1)
					return nil
				},
			},
			taskStore,
			batchStore,
			frontier,
			lock,
			func(task anansi.SeedTask) ([]*anansi.Request, error) { return nil, nil },
			anansi.WithDependencyChecker(anansi.DependencyCheckerFunc(func(_ context.Context) (bool, error) {
				checks.Add(1)
				if p := depErr.Load(); p != nil && *p != nil {
					return false, *p
				}
				return upstreamDone.Load(), nil
			})),
		)

		// Initial sync initializes Batch 1 (does not block waiting on upstream so
		// downstream can consume tasks as upstream produces them).
		if err := bc.SyncAndMaybeAdvance(ctx); err != nil {
			t.Fatalf("initial SyncAndMaybeAdvance: %v", err)
		}
		if bc.CurrentVersion() != 1 {
			t.Fatalf("expected initial batch version 1, got %d", bc.CurrentVersion())
		}

		// Advance past BatchInterval while upstream is NOT done -> MUST NOT advance!
		time.Sleep(15 * time.Second)
		synctest.Wait()
		if err := bc.SyncAndMaybeAdvance(ctx); err != nil {
			t.Fatalf("SyncAndMaybeAdvance while waiting: %v", err)
		}
		if bc.CurrentVersion() != 1 {
			t.Fatalf("downstream batch advanced prematurely while upstream unfinished: version=%d", bc.CurrentVersion())
		}

		// DependencyChecker error propagates and does NOT advance.
		boom := errors.New("upstream db unreachable")
		depErr.Store(&boom)
		if err := bc.SyncAndMaybeAdvance(ctx); !errors.Is(err, boom) {
			t.Fatalf("expected dependency error %v, got %v", boom, err)
		}
		if bc.CurrentVersion() != 1 {
			t.Fatalf("batch advanced despite DependencyChecker error: version=%d", bc.CurrentVersion())
		}

		// Clear error and mark upstream done -> advances immediately to Batch 2!
		depErr.Store(nil)
		upstreamDone.Store(true)
		if err := bc.SyncAndMaybeAdvance(ctx); err != nil {
			t.Fatalf("SyncAndMaybeAdvance once upstream done: %v", err)
		}
		if bc.CurrentVersion() != 2 {
			t.Fatalf("expected batch version 2 after upstream completed, got %d", bc.CurrentVersion())
		}
		if checks.Load() < 3 || advanced.Load() != 2 {
			t.Fatalf("unexpected checks=%d advanced=%d", checks.Load(), advanced.Load())
		}
	})
}
