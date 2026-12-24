package anansi

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"
)

const (
	defaultHealthCheckInterval = 30 * time.Second
	defaultHealthMinSamples    = int64(20)
)

// HealthMonitorConfig configures periodic health checks over RuntimeStats and
// Frontier.Stats.
type HealthMonitorConfig struct {
	Spider           string
	CheckInterval    time.Duration
	MinSamples       int64
	MaxFailureRate   float64
	MaxDeadLetters   int64
	StagnationWindow time.Duration
}

func normalizeHealthMonitorConfig(cfg HealthMonitorConfig) HealthMonitorConfig {
	if cfg.CheckInterval <= 0 {
		cfg.CheckInterval = defaultHealthCheckInterval
	}
	if cfg.MinSamples <= 0 {
		cfg.MinSamples = defaultHealthMinSamples
	}
	return cfg
}

// HealthMonitor periodically inspects RuntimeStats and Frontier.Stats for
// elevated failure rates, dead-letter thresholds, and crawl stagnation,
// emitting structured Alerts to a Notifier.
//
// HealthMonitor never stores a context.Context (ADR-05).
type HealthMonitor struct {
	cfg      HealthMonitorConfig
	stats    *RuntimeStats
	frontier Frontier
	notifier Notifier
	metrics  Metrics

	mu                  sync.Mutex
	isPaused            func() bool
	lastProgressSuccess int64
	lastProgressAt      time.Time
}

func (m *HealthMonitor) setPausedFunc(fn func() bool) {
	if m == nil || fn == nil {
		return
	}
	m.mu.Lock()
	if m.isPaused == nil {
		m.isPaused = fn
	}
	m.mu.Unlock()
}

func (m *HealthMonitor) resetStagnation() {
	if m == nil {
		return
	}
	now := time.Now()
	var success int64
	if m.stats != nil {
		success = m.stats.downloadsSuccess.Load()
	}
	m.mu.Lock()
	m.lastProgressAt = now
	m.lastProgressSuccess = success
	m.mu.Unlock()
}

// NewHealthMonitor creates a HealthMonitor inspecting stats and frontier and
// dispatching alerts to notifier.
func NewHealthMonitor(cfg HealthMonitorConfig, stats *RuntimeStats, frontier Frontier, notifier Notifier) *HealthMonitor {
	return &HealthMonitor{
		cfg:      normalizeHealthMonitorConfig(cfg),
		stats:    stats,
		frontier: frontier,
		notifier: notifier,
	}
}

// CheckOnce evaluates all configured health rules once, dispatches any
// triggered Alerts to Notifier, and returns the emitted alerts.
func (m *HealthMonitor) CheckOnce(ctx context.Context) []Alert {
	if m == nil || m.stats == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	now := time.Now()
	snap := m.stats.Snapshot()
	var alerts []Alert

	// 1. Failure rate threshold check.
	if m.cfg.MaxFailureRate > 0 && snap.DownloadsTotal >= m.cfg.MinSamples {
		rate := float64(snap.DownloadsError) / float64(snap.DownloadsTotal)
		if rate > m.cfg.MaxFailureRate {
			alerts = append(alerts, Alert{
				Kind:     AlertHighFailureRate,
				Severity: SeverityWarning,
				Spider:   m.cfg.Spider,
				Title:    "High download failure rate",
				Message: fmt.Sprintf("failure rate %.2f%% exceeded threshold %.2f%% (%d/%d errors)",
					rate*100, m.cfg.MaxFailureRate*100, snap.DownloadsError, snap.DownloadsTotal),
				Fields: map[string]string{
					"failure_rate":     fmt.Sprintf("%.4f", rate),
					"max_failure_rate": fmt.Sprintf("%.4f", m.cfg.MaxFailureRate),
					"downloads_error":  strconv.FormatInt(snap.DownloadsError, 10),
					"downloads_total":  strconv.FormatInt(snap.DownloadsTotal, 10),
				},
				OccurredAt: now,
			})
		}
	}

	// 2. Dead-letter count threshold check.
	if m.cfg.MaxDeadLetters > 0 && snap.DeadLetters > m.cfg.MaxDeadLetters {
		alerts = append(alerts, Alert{
			Kind:     AlertDeadLetters,
			Severity: SeverityCritical,
			Spider:   m.cfg.Spider,
			Title:    "Dead-letter threshold exceeded",
			Message: fmt.Sprintf("dead-letter count %d exceeded threshold %d",
				snap.DeadLetters, m.cfg.MaxDeadLetters),
			Fields: map[string]string{
				"dead_letters":     strconv.FormatInt(snap.DeadLetters, 10),
				"max_dead_letters": strconv.FormatInt(m.cfg.MaxDeadLetters, 10),
			},
			OccurredAt: now,
		})
	}

	// 3. Frontier stagnation check.
	if m.frontier != nil {
		if fstats, err := m.frontier.Stats(ctx); err == nil {
			if m.metrics != nil {
				m.metrics.SetGauge(MetricFrontierReady, float64(fstats.Ready))
				m.metrics.SetGauge(MetricFrontierInFlight, float64(fstats.InFlight))
			}

			if m.cfg.StagnationWindow > 0 {
				m.mu.Lock()
				isPausedFn := m.isPaused
				m.mu.Unlock()
				paused := isPausedFn != nil && isPausedFn()

				backlog := fstats.Ready + fstats.InFlight
				m.mu.Lock()
				if backlog <= 0 {
					m.lastProgressSuccess = snap.DownloadsSuccess
					m.lastProgressAt = time.Time{}
				} else if paused {
					m.lastProgressSuccess = snap.DownloadsSuccess
					m.lastProgressAt = now
				} else if m.lastProgressAt.IsZero() || snap.DownloadsSuccess > m.lastProgressSuccess {
					m.lastProgressSuccess = snap.DownloadsSuccess
					m.lastProgressAt = now
				} else if elapsed := now.Sub(m.lastProgressAt); elapsed >= m.cfg.StagnationWindow {
					alerts = append(alerts, Alert{
						Kind:     AlertStagnation,
						Severity: SeverityCritical,
						Spider:   m.cfg.Spider,
						Title:    "Crawl stagnation detected",
						Message: fmt.Sprintf("no successful downloads for %s while frontier has %d queued (%d ready, %d in-flight)",
							elapsed.Round(time.Second), backlog, fstats.Ready, fstats.InFlight),
						Fields: map[string]string{
							"stagnant_for":      elapsed.String(),
							"frontier_ready":    strconv.FormatInt(fstats.Ready, 10),
							"frontier_inflight": strconv.FormatInt(fstats.InFlight, 10),
							"downloads_success": strconv.FormatInt(snap.DownloadsSuccess, 10),
						},
						OccurredAt: now,
					})
				}
				m.mu.Unlock()
			}
		}
	}

	if m.notifier != nil {
		for _, alert := range alerts {
			if ctx.Err() != nil {
				break
			}
			_ = m.notifier.Notify(ctx, alert)
		}
	}

	return alerts
}

// Run executes CheckOnce periodically at CheckInterval until ctx is canceled.
func (m *HealthMonitor) Run(ctx context.Context) {
	if m == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ticker := time.NewTicker(m.cfg.CheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.CheckOnce(ctx)
		}
	}
}
