package anansi

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"uuid"
)

// TaskEventKind identifies lifecycle notifications emitted by the Data Plane
// Engine to Control Plane EventListeners (ADR-09).
type TaskEventKind uint8

const (
	TaskCommitted TaskEventKind = iota
	TaskDeadLettered
)

// String returns a human-readable label for TaskEventKind.
func (k TaskEventKind) String() string {
	switch k {
	case TaskCommitted:
		return "committed"
	case TaskDeadLettered:
		return "dead_lettered"
	default:
		return "unknown"
	}
}

// TaskEvent carries terminal Data Plane completion signals for a RootTaskID.
type TaskEvent struct {
	Kind          TaskEventKind
	RootTaskID    string
	RequestID     string
	BatchVersion  int64
	TotalChildren int
	Err           error
	OccurredAt    time.Time
}

// EventListener decouples the Data Plane Engine from Control Plane
// TaskCoordinator / BatchCoordinator state transitions (ADR-09).
type EventListener interface {
	OnTaskEvent(ctx context.Context, event TaskEvent) error
}

// TaskState represents the Control Plane lifecycle state of a SeedTask.
type TaskState uint8

const (
	TaskPending TaskState = iota
	TaskRunning
	TaskDone
	TaskFailed
)

// String returns a human-readable label for TaskState.
func (s TaskState) String() string {
	switch s {
	case TaskPending:
		return "pending"
	case TaskRunning:
		return "running"
	case TaskDone:
		return "done"
	case TaskFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// SeedTask represents a durable Control Plane seed work unit managed by a
// TaskCoordinator with lease_until crash recovery and batch_version fencing.
type SeedTask struct {
	ID           string    `json:"id"`
	Spider       string    `json:"spider"`
	BatchVersion int64     `json:"batch_version"`
	State        TaskState `json:"state"`
	Payload      []byte    `json:"payload,omitempty"`
	LeaseOwner   string    `json:"lease_owner,omitempty"`
	LeaseUntil   time.Time `json:"lease_until,omitzero"`
	Attempts     int       `json:"attempts"`
	MaxAttempts  int       `json:"max_attempts"`
	LastError    string    `json:"last_error,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// TaskStore persists and transitions Control Plane SeedTasks.
type TaskStore interface {
	ClaimBatch(ctx context.Context, spider, owner string, limit int, leaseTTL time.Duration) ([]SeedTask, error)
	MarkDone(ctx context.Context, taskID string) error
	MarkFailed(ctx context.Context, taskID string, reason string) error
	ReclaimExpired(ctx context.Context, spider string, now time.Time) (int64, error)
	Close() error
}

// BatchRecord tracks the progress and monotonic version of a periodic crawl
// batch managed by BatchCoordinator.
type BatchRecord struct {
	Spider      string    `json:"spider"`
	Version     int64     `json:"version"`
	StartedAt   time.Time `json:"started_at"`
	FinishedAt  time.Time `json:"finished_at,omitzero"`
	TotalTasks  int64     `json:"total_tasks"`
	DoneTasks   int64     `json:"done_tasks"`
	FailedTasks int64     `json:"failed_tasks"`
}

// BatchStore persists and atomically advances BatchRecords using batch_version
// compare-and-swap fencing.
type BatchStore interface {
	CurrentBatch(ctx context.Context, spider string) (*BatchRecord, error)
	AdvanceBatch(ctx context.Context, spider string, prevVersion int64) (*BatchRecord, error)
	UpdateProgress(ctx context.Context, spider string, version int64, doneDelta, failedDelta int64) error
	Close() error
}

// LockLease represents an acquired distributed mutex lease with fencing Token.
type LockLease struct {
	Key       string
	Owner     string
	Token     string
	ExpiresAt time.Time
}

// DistributedLock coordinates single-leader Control Plane operations such as
// batch advancement and expired lease reclamation.
type DistributedLock interface {
	Acquire(ctx context.Context, key, owner string, ttl time.Duration) (LockLease, bool, error)
	Renew(ctx context.Context, lease LockLease, ttl time.Duration) (LockLease, error)
	Release(ctx context.Context, lease LockLease) error
}

// DependencyChecker reports whether upstream crawl/batch dependencies have
// finished so a downstream BatchCoordinator waits before finalizing or
// advancing its current batch.
type DependencyChecker interface {
	DependenciesDone(ctx context.Context) (bool, error)
}

// DependencyCheckerFunc is a function adapter implementing DependencyChecker.
type DependencyCheckerFunc func(ctx context.Context) (bool, error)

// DependenciesDone invokes f(ctx).
func (f DependencyCheckerFunc) DependenciesDone(ctx context.Context) (bool, error) {
	return f(ctx)
}

// PumpOnce checks Frontier.Stats and, if Ready < LowWatermark, claims a batch
// of SeedTasks, builds requests with RootTaskID = task.ID, optionally filters
// duplicates, and pushes them to the Frontier. It returns the number of
// requests pushed.
func (c *TaskCoordinator) PumpOnce(ctx context.Context) (int, error) {
	stats, err := c.frontier.Stats(ctx)
	if err != nil {
		return 0, err
	}
	if stats.Ready >= c.cfg.LowWatermark {
		return 0, nil
	}

	tasks, err := c.store.ClaimBatch(ctx, c.cfg.Spider, c.cfg.Owner, c.cfg.ClaimBatchSize, c.cfg.TaskLeaseTTL)
	if err != nil {
		return 0, err
	}
	if len(tasks) == 0 {
		return 0, nil
	}

	built := make([]builtTaskReqs, 0, len(tasks))

	for _, task := range tasks {
		reqs, buildErr := c.builder(task)
		if buildErr != nil {
			_ = c.store.MarkFailed(ctx, task.ID, buildErr.Error())
			c.notifyTaskSettled(ctx, task.ID, task.BatchVersion, TaskDeadLettered)
			continue
		}
		valid := make([]*Request, 0, len(reqs))
		var taskInvalidErr error
		for _, req := range reqs {
			if req == nil {
				continue
			}
			if strings.TrimSpace(req.URL) == "" {
				taskInvalidErr = errors.New("anansi: task built request with empty URL")
				break
			}
			if _, parseErr := ValidateHTTPURL(req.URL); parseErr != nil {
				taskInvalidErr = fmt.Errorf("anansi: task built invalid request URL: %w", parseErr)
				break
			}
			if req.FilterRepeat {
				if _, fpErr := req.Fingerprint(); fpErr != nil {
					taskInvalidErr = fmt.Errorf("anansi: task built invalid request URL: %w", fpErr)
					break
				}
			}
			req.RootTaskID = task.ID
			if task.BatchVersion > 0 {
				_ = req.SetMeta(batchVersionMetaKey, task.BatchVersion)
			}
			if req.ID == "" {
				req.ID = uuid.NewV7().String()
			}
			if req.BucketKey == "" {
				req.BucketKey = c.resolveBucket(req)
			}
			valid = append(valid, req)
		}
		if taskInvalidErr != nil {
			// Isolate poison task without aborting healthy sibling tasks in the batch (F-05).
			_ = c.store.MarkFailed(ctx, task.ID, taskInvalidErr.Error())
			c.notifyTaskSettled(ctx, task.ID, task.BatchVersion, TaskDeadLettered)
			continue
		}
		if len(valid) == 0 {
			_ = c.store.MarkDone(ctx, task.ID)
			c.notifyTaskSettled(ctx, task.ID, task.BatchVersion, TaskCommitted)
			continue
		}
		built = append(built, builtTaskReqs{
			taskID:       task.ID,
			batchVersion: task.BatchVersion,
			reqs:         valid,
		})
	}

	if len(built) == 0 {
		return 0, nil
	}

	surviving, toPush, err := c.dedupBuiltTasks(ctx, built)
	if err != nil {
		return 0, err
	}
	if len(surviving) == 0 || len(toPush) == 0 {
		return 0, nil
	}

	return c.pushBuiltTasks(ctx, surviving, toPush)
}

func (c *TaskCoordinator) notifyTaskSettled(ctx context.Context, taskID string, batchVersion int64, kind TaskEventKind) {
	if c.onTaskSettled != nil {
		_ = c.onTaskSettled(ctx, taskID, batchVersion, kind)
	}
}

// OnTaskEvent implements EventListener, transitioning Control Plane SeedTasks
// to TaskDone or TaskFailed when terminal Data Plane events arrive. For 1:N
// SeedBuilder tasks, TaskDone is recorded only once all N child requests commit
// and TaskFailed is recorded once on the first dead-lettered child.
func (c *TaskCoordinator) OnTaskEvent(ctx context.Context, event TaskEvent) error {
	_, _, err := c.handleTaskEvent(ctx, event)
	return err
}

func (c *TaskCoordinator) handleTaskEvent(ctx context.Context, event TaskEvent) (settled bool, trackedVersion int64, err error) {
	if event.RootTaskID == "" {
		return false, 0, nil
	}
	if event.Kind != TaskCommitted && event.Kind != TaskDeadLettered {
		return false, 0, nil
	}

	now := time.Now()

	// If TaskStore implements durable distributed TaskChildTracker, delegate
	// 1:N child countdowns so multi-node fanouts settle accurately (F-05).
	if tracker, ok := c.store.(TaskChildTracker); ok && event.TotalChildren > 1 {
		shouldSettle, trackErr := tracker.RecordTaskChildEvent(
			ctx, event.RootTaskID, event.RequestID, event.Kind, event.TotalChildren, event.BatchVersion,
		)
		if trackErr != nil {
			return false, event.BatchVersion, trackErr
		}
		if !shouldSettle {
			return false, event.BatchVersion, nil
		}
		c.taskMu.Lock()
		delete(c.tasks, event.RootTaskID)
		c.recordSettledLocked(event.RootTaskID, now)
		c.taskMu.Unlock()
		return c.settleTaskInStore(ctx, event, event.BatchVersion)
	}

	c.taskMu.Lock()
	c.sweepStaleTasksLocked(now)
	if exp, alreadySettled := c.settledTasks[event.RootTaskID]; alreadySettled && now.Before(exp) {
		c.taskMu.Unlock()
		return false, event.BatchVersion, nil
	}
	st, tracked := c.tasks[event.RootTaskID]
	if !tracked && event.TotalChildren > 1 {
		st = &inflightTaskState{
			remaining:    event.TotalChildren,
			batchVersion: event.BatchVersion,
			expiresAt:    now.Add(c.taskRetentionTTL()),
		}
		c.tasks[event.RootTaskID] = st
		tracked = true
	}
	if tracked {
		trackedVersion = st.batchVersion
		st.expiresAt = now.Add(c.taskRetentionTTL())
		if event.RequestID != "" {
			if st.seenReqIDs == nil {
				st.seenReqIDs = make(map[string]struct{}, max(st.remaining, 2))
			}
			if _, dup := st.seenReqIDs[event.RequestID]; dup {
				c.taskMu.Unlock()
				return false, trackedVersion, nil
			}
			st.seenReqIDs[event.RequestID] = struct{}{}
		}
		st.remaining--
		if st.remaining <= 0 {
			delete(c.tasks, event.RootTaskID)
		}
		if st.settled {
			c.taskMu.Unlock()
			return false, trackedVersion, nil
		}
		switch event.Kind {
		case TaskCommitted:
			if st.remaining > 0 {
				c.taskMu.Unlock()
				return false, trackedVersion, nil
			}
			st.settled = true
			c.recordSettledLocked(event.RootTaskID, now)
		case TaskDeadLettered:
			st.settled = true
			c.recordSettledLocked(event.RootTaskID, now)
		}
	} else {
		c.recordSettledLocked(event.RootTaskID, now)
	}
	c.taskMu.Unlock()

	return c.settleTaskInStore(ctx, event, trackedVersion)
}

func (c *TaskCoordinator) settleTaskInStore(ctx context.Context, event TaskEvent, trackedVersion int64) (bool, int64, error) {
	switch event.Kind {
	case TaskCommitted:
		return true, trackedVersion, c.store.MarkDone(ctx, event.RootTaskID)
	case TaskDeadLettered:
		reason := "dead lettered"
		if event.Err != nil {
			reason = event.Err.Error()
		}
		return true, trackedVersion, c.store.MarkFailed(ctx, event.RootTaskID, reason)
	default:
		return false, trackedVersion, nil
	}
}

func (c *TaskCoordinator) resolveBucket(req *Request) string {
	return ResolveBucketKey(req, c.cfg.PolicyProvider)
}
