package testkit

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// TaskEnqueuer is an optional interface implemented by TaskStore backends that
// support inserting new SeedTasks (e.g., PostgresTaskStore, MySQLTaskStore).
type TaskEnqueuer interface {
	EnqueueBatch(ctx context.Context, tasks []anansi.SeedTask) error
}

// RunTaskStoreConformance verifies Enqueue/Claim/ReclaimExpired (inclusive <= now)
// and state-fenced MarkDone/MarkFailed against any anansi.TaskStore.
func RunTaskStoreConformance(t *testing.T, newStore func(t *testing.T) anansi.TaskStore) {
	t.Helper()

	t.Run("EnqueueClaimAndReclaimExpiredInclusive", func(t *testing.T) {
		ctx := context.Background()
		store := newStore(t)
		t.Cleanup(func() { _ = store.Close() })

		enq, ok := store.(TaskEnqueuer)
		if !ok {
			t.Skipf("TaskStore %T does not implement testkit.TaskEnqueuer", store)
		}

		spider := "conformance-task-spider"
		now := time.Now().UTC()
		seed := anansi.SeedTask{
			ID:           "task-reclaim-1",
			Spider:       spider,
			BatchVersion: 1,
			State:        anansi.TaskPending,
			Payload:      []byte(`{"url":"https://example.com/1"}`),
			MaxAttempts:  3,
			CreatedAt:    now,
			UpdatedAt:    now,
		}
		if err := enq.EnqueueBatch(ctx, []anansi.SeedTask{seed}); err != nil {
			t.Fatalf("EnqueueBatch: %v", err)
		}

		claimed, err := store.ClaimBatch(ctx, spider, "worker-1", 5, 50*time.Millisecond)
		if err != nil {
			t.Fatalf("ClaimBatch(1): %v", err)
		}
		if len(claimed) != 1 || claimed[0].ID != seed.ID {
			t.Fatalf("ClaimBatch(1) = %+v, want [%s]", claimed, seed.ID)
		}
		if claimed[0].State != anansi.TaskRunning || claimed[0].Attempts != 1 {
			t.Fatalf("claimed task unexpected state=%v attempts=%d", claimed[0].State, claimed[0].Attempts)
		}

		// Inclusive boundary check: ReclaimExpired with exact LeaseUntil (<= now) MUST reclaim!
		reclaimAt := claimed[0].LeaseUntil
		if reclaimAt.IsZero() {
			reclaimAt = time.Now().UTC().Add(100 * time.Millisecond)
		}
		reclaimedCount, err := store.ReclaimExpired(ctx, spider, reclaimAt)
		if err != nil {
			t.Fatalf("ReclaimExpired(exact LeaseUntil): %v", err)
		}
		if reclaimedCount != 1 {
			t.Fatalf("ReclaimExpired(exact LeaseUntil) = %d, want 1 (inclusive <= now)", reclaimedCount)
		}

		// Re-claim after reclamation increments Attempts to 2.
		reclaimed, err := store.ClaimBatch(ctx, spider, "worker-2", 5, time.Second)
		if err != nil {
			t.Fatalf("ClaimBatch(2): %v", err)
		}
		if len(reclaimed) != 1 || reclaimed[0].ID != seed.ID || reclaimed[0].Attempts != 2 {
			t.Fatalf("re-claimed task = %+v, want ID=%s Attempts=2", reclaimed, seed.ID)
		}
		if err := store.MarkDone(ctx, reclaimed[0].ID); err != nil {
			t.Fatalf("MarkDone(reclaimed): %v", err)
		}
	})

	t.Run("StateFencedMarkDoneAndMarkFailed", func(t *testing.T) {
		ctx := context.Background()
		store := newStore(t)
		t.Cleanup(func() { _ = store.Close() })

		enq, ok := store.(TaskEnqueuer)
		if !ok {
			t.Skipf("TaskStore %T does not implement testkit.TaskEnqueuer", store)
		}

		spider := "conformance-fence-spider"
		now := time.Now().UTC()
		if err := enq.EnqueueBatch(ctx, []anansi.SeedTask{
			{ID: "task-done-1", Spider: spider, BatchVersion: 1, State: anansi.TaskPending, MaxAttempts: 3, CreatedAt: now, UpdatedAt: now},
			{ID: "task-zombie-2", Spider: spider, BatchVersion: 1, State: anansi.TaskPending, MaxAttempts: 3, CreatedAt: now, UpdatedAt: now},
		}); err != nil {
			t.Fatalf("EnqueueBatch: %v", err)
		}

		claimed, err := store.ClaimBatch(ctx, spider, "worker-a", 2, 40*time.Millisecond)
		if err != nil || len(claimed) != 2 {
			t.Fatalf("ClaimBatch: len=%d err=%v", len(claimed), err)
		}

		// Transition task-done-1 to TaskDone; duplicate MarkDone/MarkFailed MUST fail.
		if err := store.MarkDone(ctx, "task-done-1"); err != nil {
			t.Fatalf("MarkDone(task-done-1): %v", err)
		}
		if err := store.MarkDone(ctx, "task-done-1"); err == nil {
			t.Fatal("expected zombie duplicate MarkDone on completed task to fail")
		}
		if err := store.MarkFailed(ctx, "task-done-1", "late-fail"); err == nil {
			t.Fatal("expected zombie MarkFailed on completed task to fail")
		}

		// Reclaim task-zombie-2 back to TaskPending; zombie worker calling MarkDone/MarkFailed MUST fail.
		reclaimTime := time.Now().UTC().Add(time.Second)
		if n, err := store.ReclaimExpired(ctx, spider, reclaimTime); err != nil || n != 1 {
			t.Fatalf("ReclaimExpired(task-zombie-2) = (%d, %v), want (1, nil)", n, err)
		}
		if err := store.MarkDone(ctx, "task-zombie-2"); err == nil {
			t.Fatal("expected zombie MarkDone on reclaimed pending task to fail with ErrLeaseLost/error")
		}
		if err := store.MarkFailed(ctx, "task-zombie-2", "zombie"); err == nil {
			t.Fatal("expected zombie MarkFailed on reclaimed pending task to fail with ErrLeaseLost/error")
		}
	})
}

// RunBatchStoreConformance verifies fresh-DB CurrentBatch=(nil, nil),
// AdvanceBatch CAS fencing on batch_version, and concurrent double-advance rejection.
func RunBatchStoreConformance(t *testing.T, newStore func(t *testing.T) anansi.BatchStore) {
	t.Helper()

	t.Run("FreshCurrentBatchReturnsNilNil", func(t *testing.T) {
		ctx := context.Background()
		store := newStore(t)
		t.Cleanup(func() { _ = store.Close() })

		rec, err := store.CurrentBatch(ctx, "fresh-conformance-spider")
		if err != nil {
			t.Fatalf("fresh CurrentBatch returned error %v, want (nil, nil)", err)
		}
		if rec != nil {
			t.Fatalf("fresh CurrentBatch returned %+v, want (nil, nil)", rec)
		}
	})

	t.Run("AdvanceBatchCASFencingAndProgress", func(t *testing.T) {
		ctx := context.Background()
		store := newStore(t)
		t.Cleanup(func() { _ = store.Close() })

		spider := "cas-conformance-spider"
		b1, err := store.AdvanceBatch(ctx, spider, 0)
		if err != nil || b1 == nil || b1.Version != 1 {
			t.Fatalf("AdvanceBatch(0) = (%+v, %v), want Version=1", b1, err)
		}

		// Stale prevVersion=0 MUST be rejected.
		if staleRec, err := store.AdvanceBatch(ctx, spider, 0); err == nil {
			t.Fatalf("stale AdvanceBatch(0) unexpectedly succeeded: %+v", staleRec)
		}

		// Valid CAS 1 -> 2 succeeds.
		b2, err := store.AdvanceBatch(ctx, spider, 1)
		if err != nil || b2 == nil || b2.Version != 2 {
			t.Fatalf("AdvanceBatch(1) = (%+v, %v), want Version=2", b2, err)
		}

		if err := store.UpdateProgress(ctx, spider, 2, 4, 1); err != nil {
			t.Fatalf("UpdateProgress: %v", err)
		}
		cur, err := store.CurrentBatch(ctx, spider)
		if err != nil || cur == nil {
			t.Fatalf("CurrentBatch: (%+v, %v)", cur, err)
		}
		if cur.Version != 2 || cur.DoneTasks != 4 || cur.FailedTasks != 1 {
			t.Fatalf("CurrentBatch = %+v, want Version=2 Done=4 Failed=1", cur)
		}
	})

	t.Run("ConcurrentDoubleAdvanceRejection", func(t *testing.T) {
		ctx := context.Background()
		store := newStore(t)
		t.Cleanup(func() { _ = store.Close() })

		spider := "race-batch-spider"
		if _, err := store.AdvanceBatch(ctx, spider, 0); err != nil {
			t.Fatalf("seed AdvanceBatch(0): %v", err)
		}

		const contenders = 8
		start := make(chan struct{})
		var winners atomic.Int32
		var wg sync.WaitGroup
		for range contenders {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				rec, err := store.AdvanceBatch(ctx, spider, 1)
				if err == nil && rec != nil && rec.Version == 2 {
					winners.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()

		if got := winners.Load(); got != 1 {
			t.Fatalf("concurrent AdvanceBatch(1) winners = %d, want exactly 1", got)
		}
	})
}

// RunPipelineConformance verifies empty batch no-op, idempotent OpSave (Invariant 5),
// duplicate UniqueKeys within the same batch, OpUpdate, and Close idempotency.
func RunPipelineConformance(t *testing.T, newPipeline func(t *testing.T) anansi.Pipeline) {
	t.Helper()

	t.Run("EmptyBatchNoOp", func(t *testing.T) {
		ctx := context.Background()
		p := newPipeline(t)
		t.Cleanup(func() { _ = p.Close() })

		if err := p.WriteBatch(ctx, nil); err != nil {
			t.Fatalf("WriteBatch(nil): %v", err)
		}
		if err := p.WriteBatch(ctx, &anansi.ItemBatch{
			Table:    "conformance_items",
			Op:       anansi.OpSave,
			Columns:  []string{"id", "title"},
			RowCount: 0,
			Values:   [][]any{{}, {}},
		}); err != nil {
			t.Fatalf("WriteBatch(0 rows): %v", err)
		}
	})

	t.Run("IdempotentOpSaveAndDuplicateUniqueKeys", func(t *testing.T) {
		ctx := context.Background()
		p := newPipeline(t)
		t.Cleanup(func() { _ = p.Close() })

		batch := &anansi.ItemBatch{
			Table:      "conformance_items",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "title", "score"},
			UniqueKeys: []string{"id"},
			RowCount:   2,
			Values: [][]any{
				{"item-1", "item-2"},
				{"Title One", "Title Two"},
				{10, 20},
			},
		}

		// Invariant 5: repeating the exact same OpSave batch MUST succeed idempotently.
		if err := p.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch(OpSave 1): %v", err)
		}
		if err := p.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch(OpSave repeat / Invariant 5): %v", err)
		}

		// Duplicate UniqueKeys inside the SAME batch MUST succeed cleanly.
		dupBatch := &anansi.ItemBatch{
			Table:      "conformance_items",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "title", "score"},
			UniqueKeys: []string{"id"},
			RowCount:   2,
			Values: [][]any{
				{"dup-key-1", "dup-key-1"},
				{"First Version", "Second Version"},
				{1, 2},
			},
		}
		if err := p.WriteBatch(ctx, dupBatch); err != nil {
			t.Fatalf("WriteBatch(same-batch duplicate UniqueKeys): %v", err)
		}
	})

	t.Run("OpUpdate", func(t *testing.T) {
		ctx := context.Background()
		p := newPipeline(t)
		t.Cleanup(func() { _ = p.Close() })

		seed := &anansi.ItemBatch{
			Table:      "conformance_items",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "title", "score"},
			UniqueKeys: []string{"id"},
			RowCount:   1,
			Values:     [][]any{{"upd-1"}, {"Original"}, {100}},
		}
		if err := p.WriteBatch(ctx, seed); err != nil {
			t.Fatalf("WriteBatch(seed): %v", err)
		}

		upd := &anansi.ItemBatch{
			Table:      "conformance_items",
			Op:         anansi.OpUpdate,
			Columns:    []string{"id", "title", "score"},
			UniqueKeys: []string{"id"},
			UpdateCols: []string{"title"},
			RowCount:   1,
			Values:     [][]any{{"upd-1"}, {"Updated Title"}, {999}},
		}
		if err := p.WriteBatch(ctx, upd); err != nil {
			t.Fatalf("WriteBatch(OpUpdate): %v", err)
		}
	})

	t.Run("CloseIdempotency", func(t *testing.T) {
		ctx := context.Background()
		p := newPipeline(t)

		batch := &anansi.ItemBatch{
			Table:      "conformance_items",
			Op:         anansi.OpSave,
			Columns:    []string{"id", "title", "score"},
			UniqueKeys: []string{"id"},
			RowCount:   1,
			Values:     [][]any{{"close-1"}, {"Before Close"}, {1}},
		}
		if err := p.WriteBatch(ctx, batch); err != nil {
			t.Fatalf("WriteBatch(before Close): %v", err)
		}
		if err := p.Close(); err != nil {
			t.Fatalf("Close(1): %v", err)
		}
		if err := p.Close(); err != nil {
			t.Fatalf("Close(2 idempotent): %v", err)
		}
		if err := p.WriteBatch(ctx, batch); err == nil {
			t.Fatal("expected WriteBatch after Close() to return an error, got nil")
		}
	})
}
