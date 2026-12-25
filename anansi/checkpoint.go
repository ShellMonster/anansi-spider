package anansi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	// CheckpointFormatVersion is the schema version stored inside CheckpointSnapshot.
	CheckpointFormatVersion = 1

	// CheckpointFileName is the canonical atomic checkpoint file name written
	// inside the directory configured via WithCheckpointDir.
	CheckpointFileName = "checkpoint.json"

	defaultCheckpointInterval = 30 * time.Second
)

// CheckpointFrontier is an optional extension interface implemented by
// Frontiers (such as MemoryFrontier) that can export all queued/pending
// requests for durable disk checkpointing.
type CheckpointFrontier interface {
	ExportPending() ([]*Request, error)
}

// CheckpointCooldownFrontier is an optional extension interface implemented by
// Frontiers (such as MemoryFrontier) that can export active bucket cooldown
// deadlines for durable disk checkpointing.
type CheckpointCooldownFrontier interface {
	ExportBucketCooldowns(now time.Time) (map[string]time.Time, error)
}

// CheckpointFilter is an optional extension interface implemented by Filters
// (such as MemorySetFilter and MemoryBloomFilter) that can export and restore
// deduplication state across single-node restarts.
type CheckpointFilter interface {
	ExportCheckpoints() ([]byte, error)
	ImportCheckpoints(data []byte) error
}

// CheckpointSnapshot captures single-node crawl state serialized inside a
// versioned WireEnvelope (ADR-08).
type CheckpointSnapshot struct {
	Version         int                  `json:"version"`
	SpiderName      string               `json:"spider_name,omitempty"`
	SavedAt         time.Time            `json:"saved_at"`
	SeedDone        bool                 `json:"seed_done,omitempty"`
	Pending         []*Request           `json:"pending,omitempty"`
	FilterState     []byte               `json:"filter_state,omitempty"`
	BucketCooldowns map[string]time.Time `json:"bucket_cooldowns,omitempty"`
}

func (r *engineRun) restoreCheckpoint(ctx context.Context) (seedDone bool, err error) {
	if r.cfg.checkpointDir == "" {
		return false, nil
	}
	snap, err := LoadCheckpoint(r.cfg.checkpointDir)
	if err != nil {
		return false, err
	}
	if snap == nil {
		return false, nil
	}

	if len(snap.FilterState) > 0 && r.filter != nil {
		cf, ok := r.filter.(CheckpointFilter)
		if !ok {
			return false, fmt.Errorf("anansi: configured Filter %T does not implement CheckpointFilter", r.filter)
		}
		if err := cf.ImportCheckpoints(snap.FilterState); err != nil {
			return false, fmt.Errorf("anansi: restore filter checkpoint: %w", err)
		}
	}

	if len(snap.Pending) > 0 {
		filtered, err := r.filterRequests(ctx, snap.Pending)
		if err != nil {
			return false, fmt.Errorf("anansi: filter restored pending requests: %w", err)
		}
		if len(filtered) > 0 {
			if err := r.cfg.frontier.PushBatch(ctx, filtered); err != nil {
				return false, fmt.Errorf("anansi: restore pending frontier requests: %w", err)
			}
		}
	}

	if len(snap.BucketCooldowns) > 0 {
		now := time.Now()
		for bucket, until := range snap.BucketCooldowns {
			if bucket == "" || !until.After(now) {
				continue
			}
			if err := r.cfg.frontier.CooldownBucket(ctx, bucket, until); err != nil {
				return false, fmt.Errorf("anansi: restore bucket cooldown %q: %w", bucket, err)
			}
		}
	}

	if snap.SeedDone {
		r.seedCompleted.Store(true)
	}
	return snap.SeedDone, nil
}

func (r *engineRun) saveCheckpoint() error {
	if r.cfg.checkpointDir == "" {
		return nil
	}

	now := time.Now().UTC()

	// Capture Frontier pending requests BEFORE Filter state so a lease that
	// transitions InFlight -> Ack -> Filter.AddBatch concurrently during a
	// periodic save can appear in both (deduplicated on restore) and never
	// be lost from both.
	var pending []*Request
	if cf, ok := r.cfg.frontier.(CheckpointFrontier); ok {
		var err error
		pending, err = cf.ExportPending()
		if err != nil {
			return fmt.Errorf("anansi: export frontier checkpoint: %w", err)
		}
	}

	var cooldowns map[string]time.Time
	if ccf, ok := r.cfg.frontier.(CheckpointCooldownFrontier); ok {
		var err error
		cooldowns, err = ccf.ExportBucketCooldowns(now)
		if err != nil {
			return fmt.Errorf("anansi: export frontier bucket cooldowns: %w", err)
		}
		if len(cooldowns) == 0 {
			cooldowns = nil
		}
	}

	var filterState []byte
	if r.filter != nil {
		if cf, ok := r.filter.(CheckpointFilter); ok {
			var err error
			filterState, err = cf.ExportCheckpoints()
			if err != nil {
				return fmt.Errorf("anansi: export filter checkpoint: %w", err)
			}
		}
	}

	snap := CheckpointSnapshot{
		Version:         CheckpointFormatVersion,
		SpiderName:      r.spider.Name(),
		SavedAt:         now,
		SeedDone:        r.seedCompleted.Load(),
		Pending:         pending,
		FilterState:     filterState,
		BucketCooldowns: cooldowns,
	}
	return SaveCheckpoint(r.cfg.checkpointDir, snap)
}

func (r *engineRun) saveCheckpointOnShutdown() error {
	if r.cfg.checkpointDir == "" {
		return nil
	}
	err := r.saveCheckpoint()
	if err != nil {
		r.cfg.logger.Warn("anansi: shutdown checkpoint save failed", "dir", r.cfg.checkpointDir, "err", err)
	}
	return err
}

func (r *engineRun) startCheckpointLoop(fetchCtx context.Context, wg *sync.WaitGroup) {
	if r.cfg.checkpointDir == "" {
		return
	}
	interval := r.cfg.checkpointInterval
	if interval <= 0 {
		interval = defaultCheckpointInterval
	}
	wg.Go(func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-fetchCtx.Done():
				return
			case <-ticker.C:
				if err := r.saveCheckpoint(); err != nil {
					r.cfg.logger.Warn("anansi: periodic checkpoint save failed", "dir", r.cfg.checkpointDir, "err", err)
				}
			}
		}
	})
}

const (
	// maxCheckpointReadBytes bounds checkpoint file reads to prevent OOM on
	// corrupt or malicious disk artifacts (Go Ban #4 / AGENTS.md).
	maxCheckpointReadBytes = 64 << 20 // 64 MiB

	checkpointDirPerm  = 0o700
	checkpointFilePerm = 0o600
)

// SaveCheckpoint atomically encodes snap into a versioned WireEnvelope and
// persists it to <dir>/checkpoint.json using temp-file + fsync + rename with
// owner-only permissions (0700 dir / 0600 file).
func SaveCheckpoint(dir string, snap CheckpointSnapshot) error {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return errors.New("anansi: checkpoint directory must not be empty")
	}
	if err := os.MkdirAll(dir, checkpointDirPerm); err != nil {
		return fmt.Errorf("anansi: create checkpoint dir %q: %w", dir, err)
	}

	if snap.Version == 0 {
		snap.Version = CheckpointFormatVersion
	}
	if snap.SavedAt.IsZero() {
		snap.SavedAt = time.Now().UTC()
	}

	payload, err := MarshalWire(snap)
	if err != nil {
		return fmt.Errorf("anansi: encode checkpoint: %w", err)
	}

	tmp, err := os.CreateTemp(dir, ".checkpoint-*.tmp")
	if err != nil {
		return fmt.Errorf("anansi: create temp checkpoint: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(checkpointFilePerm); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("anansi: chmod temp checkpoint: %w", err)
	}
	if err := writeFull(tmp, payload); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("anansi: write temp checkpoint: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("anansi: sync temp checkpoint: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("anansi: close temp checkpoint: %w", err)
	}

	finalPath := filepath.Join(dir, CheckpointFileName)
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("anansi: rename checkpoint to %q: %w", finalPath, err)
	}
	cleanup = false

	syncCheckpointDir(dir)
	return nil
}

// LoadCheckpoint reads and decodes <dir>/checkpoint.json with a bounded read
// cap. Returns (nil, nil) if no checkpoint file exists yet.
func LoadCheckpoint(dir string) (*CheckpointSnapshot, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return nil, nil
	}

	path := filepath.Join(dir, CheckpointFileName)
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("anansi: open checkpoint %q: %w", path, err)
	}
	defer f.Close()

	raw, err := io.ReadAll(io.LimitReader(f, maxCheckpointReadBytes+1))
	if err != nil {
		return nil, fmt.Errorf("anansi: read checkpoint %q: %w", path, err)
	}
	if int64(len(raw)) > maxCheckpointReadBytes {
		return nil, fmt.Errorf("anansi: checkpoint %q exceeds %d-byte limit", path, maxCheckpointReadBytes)
	}

	snap, err := UnmarshalWire[CheckpointSnapshot](raw)
	if err != nil {
		return nil, fmt.Errorf("anansi: decode checkpoint %q: %w", path, err)
	}
	if snap.Version != 0 && snap.Version != CheckpointFormatVersion {
		return nil, fmt.Errorf("anansi: unsupported checkpoint version %d (want %d)", snap.Version, CheckpointFormatVersion)
	}
	return &snap, nil
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func syncCheckpointDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}
