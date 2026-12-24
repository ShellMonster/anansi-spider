package anansi

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
	"uuid"
)

const (
	defaultCoordLockTTL          = 15 * time.Second
	defaultCoordPollInterval     = 1 * time.Second
	defaultCoordReclaimInterval  = 10 * time.Second
	defaultCoordTaskLeaseTTL     = 60 * time.Second
	defaultCoordLowWatermark     = int64(100)
	defaultCoordClaimBatchSize   = 50
	defaultBatchInterval         = 1 * time.Hour
	defaultBatchThroughputWindow = 1 * time.Minute
)

// SeedBuilder converts a Control Plane SeedTask into one or more Data Plane
// Requests to enqueue into the Frontier.
type SeedBuilder func(task SeedTask) ([]*Request, error)

// TaskCoordinatorConfig configures a Control Plane TaskCoordinator (ADR-09).
type TaskCoordinatorConfig struct {
	Spider          string
	Owner           string
	LockKey         string
	LockTTL         time.Duration
	PollInterval    time.Duration
	ReclaimInterval time.Duration
	TaskLeaseTTL    time.Duration
	LowWatermark    int64
	ClaimBatchSize  int
	Filter          Filter
	PolicyProvider  PolicyProvider
	Logger          *slog.Logger
}

func normalizeTaskCoordinatorConfig(cfg TaskCoordinatorConfig) TaskCoordinatorConfig {
	if cfg.Owner == "" {
		cfg.Owner = uuid.NewV7().String()
	}
	if cfg.LockKey == "" {
		cfg.LockKey = "anansi:leader:" + cfg.Spider
	}
	if cfg.LockTTL <= 0 {
		cfg.LockTTL = defaultCoordLockTTL
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultCoordPollInterval
	}
	if cfg.ReclaimInterval <= 0 {
		cfg.ReclaimInterval = defaultCoordReclaimInterval
	}
	if cfg.TaskLeaseTTL <= 0 {
		cfg.TaskLeaseTTL = defaultCoordTaskLeaseTTL
	}
	if cfg.LowWatermark <= 0 {
		cfg.LowWatermark = defaultCoordLowWatermark
	}
	if cfg.ClaimBatchSize <= 0 {
		cfg.ClaimBatchSize = defaultCoordClaimBatchSize
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return cfg
}

// batchVersionMetaKey propagates a Control Plane SeedTask's BatchVersion onto
// Data Plane Requests so Engine can stamp TaskEvent.BatchVersion across nodes
// without coupling Engine to Control Plane storage (ADR-09).
var batchVersionMetaKey = NewMetaKey[int64]("_anansi_batch_version")

type inflightTaskState struct {
	remaining    int
	batchVersion int64
	settled      bool
	expiresAt    time.Time
	seenReqIDs   map[string]struct{}
}

// TaskCoordinator manages Control Plane SeedTask distribution into the Data
// Plane Frontier (ADR-09). It acquires and renews a DistributedLock leader
// lease, monitors Frontier.Stats, claims SeedTask batches when Ready falls
// below LowWatermark, periodically reclaims expired task leases, and implements
// EventListener to mark tasks done/failed on terminal Data Plane events.
//
// TaskCoordinator never stores a context.Context (ADR-05).
type TaskCoordinator struct {
	cfg      TaskCoordinatorConfig
	store    TaskStore
	frontier Frontier
	lock     DistributedLock
	builder  SeedBuilder

	taskMu       sync.Mutex
	tasks        map[string]*inflightTaskState
	settledTasks map[string]time.Time

	// onLeaderTick is an optional internal hook used by BatchCoordinator to
	// run batch advancement under the same single leader lease.
	onLeaderTick func(ctx context.Context) error

	// onTaskSettled is an optional internal hook used by BatchCoordinator to
	// record BatchStore progress when PumpOnce directly settles a task (builder
	// error, 0 valid requests, or all requests deduplicated).
	onTaskSettled func(ctx context.Context, taskID string, batchVersion int64, kind TaskEventKind) error
}

// NewTaskCoordinator creates a TaskCoordinator. Passing a nil DistributedLock
// runs in single-instance leader mode.
func NewTaskCoordinator(
	cfg TaskCoordinatorConfig,
	store TaskStore,
	frontier Frontier,
	lock DistributedLock,
	builder SeedBuilder,
) *TaskCoordinator {
	return &TaskCoordinator{
		cfg:          normalizeTaskCoordinatorConfig(cfg),
		store:        store,
		frontier:     frontier,
		lock:         lock,
		builder:      builder,
		tasks:        make(map[string]*inflightTaskState),
		settledTasks: make(map[string]time.Time),
	}
}

// Run executes the leader election, lease renewal, expired-task reclamation,
// and seed-pumping control loop until ctx is canceled.
func (c *TaskCoordinator) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.store == nil {
		return errors.New("anansi: task coordinator requires non-nil TaskStore")
	}
	if c.frontier == nil {
		return errors.New("anansi: task coordinator requires non-nil Frontier")
	}
	if c.builder == nil {
		return errors.New("anansi: task coordinator requires non-nil SeedBuilder")
	}

	if c.lock == nil {
		c.runAsLeader(ctx, LockLease{}, false)
		return ctx.Err()
	}

	for ctx.Err() == nil {
		lease, acquired, err := c.lock.Acquire(ctx, c.cfg.LockKey, c.cfg.Owner, c.cfg.LockTTL)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			c.cfg.Logger.Warn("anansi: coordinator lock acquire failed", "spider", c.cfg.Spider, "err", err)
			if !sleepCtx(ctx, c.cfg.PollInterval) {
				return ctx.Err()
			}
			continue
		}
		if !acquired {
			if !sleepCtx(ctx, c.cfg.PollInterval) {
				return ctx.Err()
			}
			continue
		}

		c.runAsLeader(ctx, lease, true)
	}
	return ctx.Err()
}

func (c *TaskCoordinator) runAsLeader(ctx context.Context, lease LockLease, hasLock bool) {
	if hasLock {
		defer func() {
			relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if err := c.lock.Release(relCtx, lease); err != nil {
				c.cfg.Logger.Warn("anansi: coordinator lock release failed", "spider", c.cfg.Spider, "err", err)
			}
		}()
	}

	pollTicker := time.NewTicker(c.cfg.PollInterval)
	defer pollTicker.Stop()

	reclaimTicker := time.NewTicker(c.cfg.ReclaimInterval)
	defer reclaimTicker.Stop()

	taskRenewInterval := c.cfg.TaskLeaseTTL / 3
	if taskRenewInterval <= 0 {
		taskRenewInterval = time.Second
	}
	taskRenewTicker := time.NewTicker(taskRenewInterval)
	defer taskRenewTicker.Stop()

	var renewCh <-chan time.Time
	if hasLock {
		renewInterval := c.cfg.LockTTL / 3
		if renewInterval <= 0 {
			renewInterval = time.Second
		}
		renewTicker := time.NewTicker(renewInterval)
		defer renewTicker.Stop()
		renewCh = renewTicker.C
	}

	// Perform an immediate leader cycle on acquiring leadership.
	c.leaderPollCycle(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-renewCh:
			newLease, err := c.lock.Renew(ctx, lease, c.cfg.LockTTL)
			if err != nil {
				if ctx.Err() == nil {
					c.cfg.Logger.Warn("anansi: coordinator lost leader lock", "spider", c.cfg.Spider, "err", err)
				}
				return
			}
			lease = newLease
		case <-taskRenewTicker.C:
			c.extendInflightTaskLeases(ctx)
		case <-reclaimTicker.C:
			if _, err := c.ReclaimOnce(ctx); err != nil && ctx.Err() == nil {
				c.cfg.Logger.Warn("anansi: coordinator reclaim expired failed", "spider", c.cfg.Spider, "err", err)
			}
		case <-pollTicker.C:
			c.leaderPollCycle(ctx)
		}
	}
}

func (c *TaskCoordinator) leaderPollCycle(ctx context.Context) {
	if c.onLeaderTick != nil {
		if err := c.onLeaderTick(ctx); err != nil && ctx.Err() == nil {
			c.cfg.Logger.Warn("anansi: coordinator leader hook failed", "spider", c.cfg.Spider, "err", err)
		}
	}
	if _, err := c.PumpOnce(ctx); err != nil && ctx.Err() == nil {
		c.cfg.Logger.Warn("anansi: coordinator pump failed", "spider", c.cfg.Spider, "err", err)
	}
}

// ReclaimOnce invokes TaskStore.ReclaimExpired using the current time.
func (c *TaskCoordinator) ReclaimOnce(ctx context.Context) (int64, error) {
	now := time.Now()
	c.taskMu.Lock()
	c.sweepStaleTasksLocked(now)
	c.taskMu.Unlock()
	return c.store.ReclaimExpired(ctx, c.cfg.Spider, now)
}
