package anansi

import (
	"context"
	"time"
)

// TaskChildTracker is an optional SPI that a TaskStore may implement to
// coordinate 1:N SeedTask child countdowns durably across multiple distributed
// worker nodes without split-brain (F-05).
type TaskChildTracker interface {
	InitTaskChildren(ctx context.Context, taskID string, totalChildren int, batchVersion int64) error
	RecordTaskChildEvent(ctx context.Context, taskID, reqID string, kind TaskEventKind, totalChildren int, batchVersion int64) (settled bool, err error)
}

// TaskLeaseExtender is an optional SPI that a TaskStore may implement to renew
// active claimed SeedTask leases while their requests remain queued or
// in-flight in the Frontier (F-05).
type TaskLeaseExtender interface {
	ExtendClaimed(ctx context.Context, spider, owner string, taskIDs []string, ttl time.Duration) error
}

const maxSettledTaskRecords = 16384

// taskFanoutMetaKey stamps the number of deduplicated child requests emitted
// for a 1:N SeedTask so follower nodes processing those requests can track
// completion accurately via TaskEvent.TotalChildren without requiring the
// pumping leader's in-memory map.
var taskFanoutMetaKey = NewMetaKey[int]("_anansi_task_fanout")

type builtTaskReqs struct {
	taskID       string
	batchVersion int64
	reqs         []*Request
}

// dedupBuiltTasks removes intra-batch duplicate requests (by ID and, when
// FilterRepeat is enabled, by canonical Fingerprint) and optional Filter
// duplicates, returning per-task surviving requests and settling tasks whose
// requests were all deduplicated.
func (c *TaskCoordinator) dedupBuiltTasks(ctx context.Context, built []builtTaskReqs) ([]builtTaskReqs, []*Request, error) {
	seenIDs := make(map[string]struct{})
	seenFPs := make(map[string]struct{})

	type flatEntry struct {
		taskIdx int
		req     *Request
	}
	var candidates []flatEntry
	var checkIdx []int
	var checkKeys []string

	for ti := range built {
		for _, req := range built[ti].reqs {
			if req == nil {
				continue
			}
			if req.ID != "" {
				if _, dup := seenIDs[req.ID]; dup {
					continue
				}
			}
			var fp string
			if req.FilterRepeat {
				var err error
				fp, err = req.Fingerprint()
				if err != nil {
					return nil, nil, err
				}
				if _, dup := seenFPs[fp]; dup {
					continue
				}
				seenFPs[fp] = struct{}{}
			}
			if req.ID != "" {
				seenIDs[req.ID] = struct{}{}
			}
			idx := len(candidates)
			candidates = append(candidates, flatEntry{taskIdx: ti, req: req})
			if c.cfg.Filter != nil && fp != "" {
				checkIdx = append(checkIdx, idx)
				checkKeys = append(checkKeys, fp)
			}
		}
	}

	isDup := make([]bool, len(candidates))
	if c.cfg.Filter != nil && len(checkKeys) > 0 {
		exists, err := c.cfg.Filter.ContainsBatch(ctx, checkKeys)
		if err != nil {
			return nil, nil, err
		}
		for j, idx := range checkIdx {
			if j < len(exists) && exists[j] {
				isDup[idx] = true
			}
		}
	}

	perTask := make([][]*Request, len(built))
	allPush := make([]*Request, 0, len(candidates))
	for i, cand := range candidates {
		if isDup[i] {
			continue
		}
		perTask[cand.taskIdx] = append(perTask[cand.taskIdx], cand.req)
		allPush = append(allPush, cand.req)
	}

	surviving := make([]builtTaskReqs, 0, len(built))
	for ti, tr := range built {
		reqs := perTask[ti]
		if len(reqs) == 0 {
			_ = c.store.MarkDone(ctx, tr.taskID)
			c.notifyTaskSettled(ctx, tr.taskID, tr.batchVersion, TaskCommitted)
			continue
		}
		if len(reqs) > 1 {
			for _, req := range reqs {
				_ = req.SetMeta(taskFanoutMetaKey, len(reqs))
			}
		}
		surviving = append(surviving, builtTaskReqs{
			taskID:       tr.taskID,
			batchVersion: tr.batchVersion,
			reqs:         reqs,
		})
	}
	return surviving, allPush, nil
}

func (c *TaskCoordinator) taskRetentionTTL() time.Duration {
	ttl := 2 * c.cfg.TaskLeaseTTL
	if ttl <= 0 {
		ttl = 2 * defaultCoordTaskLeaseTTL
	}
	return ttl
}

func (c *TaskCoordinator) sweepStaleTasksLocked(now time.Time) {
	// Never sweep unfinished active 1:N tasks while remaining > 0 (F-05);
	// only remove already-settled entries whose retention window has expired.
	for id, st := range c.tasks {
		if st.settled && !st.expiresAt.IsZero() && !now.Before(st.expiresAt) {
			delete(c.tasks, id)
		}
	}
	for id, exp := range c.settledTasks {
		if !now.Before(exp) {
			delete(c.settledTasks, id)
		}
	}
}

func (c *TaskCoordinator) recordSettledLocked(taskID string, now time.Time) {
	if taskID == "" {
		return
	}
	if c.settledTasks == nil {
		c.settledTasks = make(map[string]time.Time)
	}
	if len(c.settledTasks) >= maxSettledTaskRecords {
		c.sweepStaleTasksLocked(now)
		for len(c.settledTasks) >= maxSettledTaskRecords {
			var oldestID string
			var oldestExp time.Time
			first := true
			for id, exp := range c.settledTasks {
				if first || exp.Before(oldestExp) {
					first = false
					oldestID = id
					oldestExp = exp
				}
			}
			if oldestID == "" {
				break
			}
			delete(c.settledTasks, oldestID)
		}
	}
	c.settledTasks[taskID] = now.Add(c.taskRetentionTTL())
}

func (c *TaskCoordinator) extendInflightTaskLeases(ctx context.Context) {
	now := time.Now()
	newExpiry := now.Add(c.taskRetentionTTL())

	c.taskMu.Lock()
	var activeIDs []string
	for id, st := range c.tasks {
		if !st.settled && st.remaining > 0 {
			st.expiresAt = newExpiry
			activeIDs = append(activeIDs, id)
		}
	}
	c.taskMu.Unlock()

	if len(activeIDs) == 0 {
		return
	}
	if ext, ok := c.store.(TaskLeaseExtender); ok {
		if err := ext.ExtendClaimed(ctx, c.cfg.Spider, c.cfg.Owner, activeIDs, c.cfg.TaskLeaseTTL); err != nil && ctx.Err() == nil {
			c.cfg.Logger.Warn("anansi: coordinator extend claimed task leases failed", "spider", c.cfg.Spider, "count", len(activeIDs), "err", err)
		}
	}
}

func (c *TaskCoordinator) pushBuiltTasks(ctx context.Context, surviving []builtTaskReqs, allPush []*Request) (int, error) {
	now := time.Now()
	expiresAt := now.Add(c.taskRetentionTTL())

	// Register 1:N expected child counts BEFORE pushing so concurrent workers
	// cannot emit TaskEvents before tracking state exists.
	tracker, hasTracker := c.store.(TaskChildTracker)
	c.taskMu.Lock()
	c.sweepStaleTasksLocked(now)
	for _, tr := range surviving {
		c.tasks[tr.taskID] = &inflightTaskState{
			remaining:    len(tr.reqs),
			batchVersion: tr.batchVersion,
			expiresAt:    expiresAt,
		}
	}
	c.taskMu.Unlock()

	if hasTracker {
		for _, tr := range surviving {
			if len(tr.reqs) > 1 {
				if err := tracker.InitTaskChildren(ctx, tr.taskID, len(tr.reqs), tr.batchVersion); err != nil {
					return 0, err
				}
			}
		}
	}

	if cf, ok := c.frontier.(CountingFrontier); ok {
		totalPushed := 0
		for i, tr := range surviving {
			pushed, err := cf.PushBatchWithCount(ctx, tr.reqs)
			if err != nil {
				c.taskMu.Lock()
				for _, rem := range surviving[i:] {
					delete(c.tasks, rem.taskID)
				}
				c.taskMu.Unlock()
				return totalPushed, err
			}
			totalPushed += pushed
			if skipped := len(tr.reqs) - pushed; skipped > 0 {
				var shouldSettle bool
				c.taskMu.Lock()
				if st, exists := c.tasks[tr.taskID]; exists {
					st.remaining -= skipped
					if st.remaining <= 0 {
						delete(c.tasks, tr.taskID)
						if !st.settled {
							st.settled = true
							shouldSettle = true
						}
					}
				}
				c.taskMu.Unlock()
				if shouldSettle {
					_ = c.store.MarkDone(ctx, tr.taskID)
					c.notifyTaskSettled(ctx, tr.taskID, tr.batchVersion, TaskCommitted)
				}
			}
		}
		return totalPushed, nil
	}

	if err := c.frontier.PushBatch(ctx, allPush); err != nil {
		c.taskMu.Lock()
		for _, tr := range surviving {
			delete(c.tasks, tr.taskID)
		}
		c.taskMu.Unlock()
		return 0, err
	}
	return len(allPush), nil
}
