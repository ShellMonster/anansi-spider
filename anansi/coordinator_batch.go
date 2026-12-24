package anansi

import (
	"context"
	"errors"
	"sync"
	"time"
)

// BatchProgress reports point-in-time batch progress, rolling throughput, and
// estimated time remaining for a BatchCoordinator.
type BatchProgress struct {
	Spider           string
	Version          int64
	StartedAt        time.Time
	TotalTasks       int64
	DoneTasks        int64
	FailedTasks      int64
	RemainingTasks   int64
	ThroughputPerSec float64
	ETA              time.Duration
}

// BatchCoordinatorConfig configures a periodic Control Plane BatchCoordinator.
type BatchCoordinatorConfig struct {
	TaskCoordinatorConfig

	// BatchInterval sets the minimum interval between batch advancements.
	BatchInterval time.Duration

	// ThroughputWindow sets the rolling time window used to calculate
	// throughput and ETA (default 1m).
	ThroughputWindow time.Duration

	// DependencyChecker, if non-nil, gates batch finalization/advancement until
	// upstream dependencies report DependenciesDone(ctx) == true.
	DependencyChecker DependencyChecker

	// OnBatchAdvance is an optional callback invoked after AdvanceBatch succeeds.
	OnBatchAdvance func(ctx context.Context, batch *BatchRecord) error
}

// BatchCoordinatorOption customizes a BatchCoordinator created by
// NewBatchCoordinator.
type BatchCoordinatorOption func(*BatchCoordinatorConfig)

// WithDependencyChecker configures an upstream DependencyChecker so a
// downstream BatchCoordinator waits for upstream crawlers before
// finalizing/advancing the current batch.
func WithDependencyChecker(checker DependencyChecker) BatchCoordinatorOption {
	return func(cfg *BatchCoordinatorConfig) {
		cfg.DependencyChecker = checker
	}
}

type throughputSample struct {
	at    time.Time
	count int64
}

// BatchCoordinator wraps TaskCoordinator with periodic batch lifecycle
// management, CAS-fenced BatchStore.AdvanceBatch transitions, progress
// tracking, and rolling throughput/ETA computation (ADR-09).
type BatchCoordinator struct {
	*TaskCoordinator

	batchCfg   BatchCoordinatorConfig
	batchStore BatchStore

	mu             sync.RWMutex
	currentBatch   *BatchRecord
	currentVersion int64
	samples        []throughputSample
}

// NewBatchCoordinator constructs a BatchCoordinator sharing a single
// DistributedLock leader loop with its embedded TaskCoordinator.
func NewBatchCoordinator(
	cfg BatchCoordinatorConfig,
	taskStore TaskStore,
	batchStore BatchStore,
	frontier Frontier,
	lock DistributedLock,
	builder SeedBuilder,
	opts ...BatchCoordinatorOption,
) *BatchCoordinator {
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	cfg.TaskCoordinatorConfig = normalizeTaskCoordinatorConfig(cfg.TaskCoordinatorConfig)
	if cfg.BatchInterval <= 0 {
		cfg.BatchInterval = defaultBatchInterval
	}
	if cfg.ThroughputWindow <= 0 {
		cfg.ThroughputWindow = defaultBatchThroughputWindow
	}

	tc := NewTaskCoordinator(cfg.TaskCoordinatorConfig, taskStore, frontier, lock, builder)
	bc := &BatchCoordinator{
		TaskCoordinator: tc,
		batchCfg:        cfg,
		batchStore:      batchStore,
	}
	tc.onLeaderTick = bc.SyncAndMaybeAdvance
	tc.onTaskSettled = bc.recordBatchProgress
	return bc
}

// Run starts the BatchCoordinator leader loop until ctx is canceled.
func (b *BatchCoordinator) Run(ctx context.Context) error {
	if b.batchStore == nil {
		return errors.New("anansi: batch coordinator requires non-nil BatchStore")
	}
	return b.TaskCoordinator.Run(ctx)
}

// SyncAndMaybeAdvance reads BatchStore.CurrentBatch, initializes batch version
// 1 if none exists, and advances the batch via CAS AdvanceBatch(prevVersion)
// once the current batch has completed and BatchInterval has elapsed.
func (b *BatchCoordinator) SyncAndMaybeAdvance(ctx context.Context) error {
	rec, err := b.batchStore.CurrentBatch(ctx, b.cfg.Spider)
	if err != nil {
		return err
	}

	if rec == nil {
		next, advErr := b.batchStore.AdvanceBatch(ctx, b.cfg.Spider, 0)
		if advErr != nil {
			return advErr
		}
		b.setCurrentBatch(next, true)
		if b.batchCfg.OnBatchAdvance != nil && next != nil {
			return b.batchCfg.OnBatchAdvance(ctx, next)
		}
		return nil
	}

	b.setCurrentBatch(rec, false)

	completed := rec.TotalTasks == 0 || (rec.DoneTasks+rec.FailedTasks) >= rec.TotalTasks
	elapsed := rec.StartedAt.IsZero() || time.Since(rec.StartedAt) >= b.batchCfg.BatchInterval
	if completed && elapsed {
		if b.batchCfg.DependencyChecker != nil {
			done, depErr := b.batchCfg.DependencyChecker.DependenciesDone(ctx)
			if depErr != nil {
				return depErr
			}
			if !done {
				return nil
			}
		}
		next, advErr := b.batchStore.AdvanceBatch(ctx, b.cfg.Spider, rec.Version)
		if advErr != nil {
			return advErr
		}
		b.setCurrentBatch(next, true)
		if b.batchCfg.OnBatchAdvance != nil && next != nil {
			return b.batchCfg.OnBatchAdvance(ctx, next)
		}
	}
	return nil
}

// OnTaskEvent implements EventListener. It updates TaskStore via the embedded
// TaskCoordinator, updates BatchStore progress under the task's batch_version
// (fencing stale stragglers and refreshing CurrentBatch on non-leader
// followers), and records a rolling throughput sample.
func (b *BatchCoordinator) OnTaskEvent(ctx context.Context, event TaskEvent) error {
	if event.RootTaskID == "" {
		return nil
	}
	settled, trackedVersion, err := b.TaskCoordinator.handleTaskEvent(ctx, event)
	if err != nil || !settled {
		return err
	}

	version := event.BatchVersion
	if version == 0 {
		version = trackedVersion
	}
	return b.recordBatchProgress(ctx, event.RootTaskID, version, event.Kind)
}

func (b *BatchCoordinator) recordBatchProgress(ctx context.Context, _ string, version int64, kind TaskEventKind) error {
	var doneDelta, failedDelta int64
	switch kind {
	case TaskCommitted:
		doneDelta = 1
	case TaskDeadLettered:
		failedDelta = 1
	default:
		return nil
	}

	if version == 0 {
		// Unstamped event on a non-leader follower or task without BatchVersion:
		// always refresh CurrentBatch from BatchStore so followers never stick
		// at an older cached batch version.
		if rec, err := b.batchStore.CurrentBatch(ctx, b.cfg.Spider); err == nil && rec != nil {
			b.setCurrentBatch(rec, false)
			version = rec.Version
		}
	} else if b.CurrentVersion() < version {
		// Follower observing a newer batch version: refresh cached BatchRecord.
		if rec, err := b.batchStore.CurrentBatch(ctx, b.cfg.Spider); err == nil && rec != nil {
			b.setCurrentBatch(rec, false)
		}
	}

	if err := b.batchStore.UpdateProgress(ctx, b.cfg.Spider, version, doneDelta, failedDelta); err != nil {
		return err
	}

	now := time.Now()
	b.mu.Lock()
	if b.currentBatch != nil && b.currentBatch.Version == version {
		b.currentBatch.DoneTasks += doneDelta
		b.currentBatch.FailedTasks += failedDelta
	}
	b.samples = append(b.samples, throughputSample{at: now, count: 1})
	b.pruneSamplesLocked(now)
	b.mu.Unlock()
	return nil
}

// CurrentVersion returns the last observed monotonic batch version.
func (b *BatchCoordinator) CurrentVersion() int64 {
	b.mu.RLock()
	v := b.currentVersion
	b.mu.RUnlock()
	return v
}

// Progress returns the current batch progress along with rolling throughput
// (tasks/sec) and ETA computed over ThroughputWindow.
func (b *BatchCoordinator) Progress() BatchProgress {
	now := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()

	b.pruneSamplesLocked(now)

	p := BatchProgress{
		Spider:  b.cfg.Spider,
		Version: b.currentVersion,
	}
	if b.currentBatch != nil {
		p.Version = b.currentBatch.Version
		p.StartedAt = b.currentBatch.StartedAt
		p.TotalTasks = b.currentBatch.TotalTasks
		p.DoneTasks = b.currentBatch.DoneTasks
		p.FailedTasks = b.currentBatch.FailedTasks
		if rem := p.TotalTasks - p.DoneTasks - p.FailedTasks; rem > 0 {
			p.RemainingTasks = rem
		}
	}

	var completedInWindow int64
	for _, s := range b.samples {
		completedInWindow += s.count
	}
	if completedInWindow > 0 {
		windowStart := now.Add(-b.batchCfg.ThroughputWindow)
		if !p.StartedAt.IsZero() && p.StartedAt.After(windowStart) {
			windowStart = p.StartedAt
		}
		if len(b.samples) > 0 && b.samples[0].at.After(windowStart) && p.StartedAt.IsZero() {
			windowStart = b.samples[0].at
		}
		elapsed := now.Sub(windowStart)
		if elapsed > 0 {
			p.ThroughputPerSec = float64(completedInWindow) / elapsed.Seconds()
			if p.RemainingTasks > 0 && p.ThroughputPerSec > 0 {
				p.ETA = time.Duration(float64(p.RemainingTasks) / p.ThroughputPerSec * float64(time.Second))
			}
		}
	}

	return p
}

func (b *BatchCoordinator) setCurrentBatch(rec *BatchRecord, resetSamples bool) {
	if rec == nil {
		return
	}
	cp := *rec
	b.mu.Lock()
	versionChanged := b.currentVersion != cp.Version
	b.currentBatch = &cp
	b.currentVersion = cp.Version
	if resetSamples || versionChanged {
		b.samples = b.samples[:0]
	}
	b.mu.Unlock()
}

func (b *BatchCoordinator) pruneSamplesLocked(now time.Time) {
	cutoff := now.Add(-b.batchCfg.ThroughputWindow)
	idx := 0
	for idx < len(b.samples) && b.samples[idx].at.Before(cutoff) {
		idx++
	}
	if idx > 0 {
		copy(b.samples, b.samples[idx:])
		b.samples = b.samples[:len(b.samples)-idx]
	}
}
