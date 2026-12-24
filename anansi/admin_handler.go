package anansi

import (
	"context"
	"crypto/subtle"
	json "encoding/json/v2"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

// AdminOption configures the read-only HTTP observability handler constructed
// by NewAdminHandler.
type AdminOption func(*adminHandler)

// WithAdminEngine attaches an Engine to the admin handler, exposing its
// RuntimeStats, Paused state, and health status.
func WithAdminEngine(e *Engine) AdminOption { return func(h *adminHandler) { h.engine = e } }

// WithAdminStats attaches a RuntimeStats collector directly (taking precedence
// over Engine.RuntimeStats if both are provided).
func WithAdminStats(s *RuntimeStats) AdminOption { return func(h *adminHandler) { h.stats = s } }

// WithAdminHealth attaches a HealthMonitor whose thresholds are evaluated
// read-only by GET /healthz (without emitting alert notifications).
func WithAdminHealth(hm *HealthMonitor) AdminOption { return func(h *adminHandler) { h.health = hm } }

// WithAdminBatchCoordinator attaches a BatchCoordinator exposed by GET /batch
// and Prometheus batch gauges on GET /metrics.
func WithAdminBatchCoordinator(bc *BatchCoordinator) AdminOption {
	return func(h *adminHandler) { h.batch = bc }
}

// WithAdminBearerToken requires requests to supply "Authorization: Bearer <token>"
// verified with crypto/subtle.ConstantTimeCompare. Empty token disables auth.
func WithAdminBearerToken(token string) AdminOption {
	return func(h *adminHandler) { h.bearerToken = token }
}

type adminHandler struct {
	engine      *Engine
	stats       *RuntimeStats
	health      *HealthMonitor
	batch       *BatchCoordinator
	bearerToken string
}

// NewAdminHandler constructs a zero-dependency, strictly read-only (GET/HEAD)
// stdlib http.Handler exposing /healthz, /stats, /batch, and /metrics.
func NewAdminHandler(opts ...AdminOption) http.Handler {
	h := &adminHandler{}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	if h.engine != nil && h.health != nil {
		h.health.setPausedFunc(h.engine.Paused)
		h.engine.attachHealthMonitorWeak(h.health)
	}
	return h
}

func (h *adminHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	if h.bearerToken != "" && !h.authorize(r) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="anansi-admin"`)
		writeAdminJSON(w, r, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeAdminJSON(w, r, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}

	switch r.URL.Path {
	case "/healthz":
		h.serveHealthz(w, r)
	case "/stats":
		h.serveStats(w, r)
	case "/batch":
		h.serveBatch(w, r)
	case "/metrics":
		h.serveMetrics(w, r)
	default:
		writeAdminJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
	}
}

func (h *adminHandler) authorize(r *http.Request) bool {
	auth := r.Header.Get("Authorization")
	scheme, token, ok := strings.Cut(auth, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(token), []byte(h.bearerToken)) == 1
}

func (h *adminHandler) effectiveStats() *RuntimeStats {
	if h.stats != nil {
		return h.stats
	}
	if h.engine != nil {
		return h.engine.RuntimeStats()
	}
	return nil
}

func (h *adminHandler) isPaused() bool {
	return h.engine != nil && h.engine.Paused()
}

type adminHealthResponse struct {
	Status  string   `json:"status"`
	Healthy bool     `json:"healthy"`
	Paused  bool     `json:"paused"`
	Reasons []string `json:"reasons,omitempty"`
}

func (h *adminHandler) serveHealthz(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	paused := h.isPaused()
	var reasons []string

	if h.engine != nil {
		if h.engine.isClosed() {
			reasons = append(reasons, "engine is closed")
		}
		if err := h.engine.Err(); err != nil {
			reasons = append(reasons, fmt.Sprintf("engine init error: %v", err))
		}
		if f := h.engine.Frontier(); f != nil {
			if _, err := f.Stats(ctx); err != nil {
				reasons = append(reasons, fmt.Sprintf("frontier unhealthy: %v", err))
			}
		}
	}

	hm := h.health
	if hm == nil && h.engine != nil {
		hm = h.engine.activeHealthMonitor()
	}
	if hm != nil {
		reasons = append(reasons, evaluateHealthReadOnly(ctx, hm, paused)...)
	}

	healthy := len(reasons) == 0
	resp := adminHealthResponse{
		Status:  "ok",
		Healthy: healthy,
		Paused:  paused,
		Reasons: reasons,
	}
	status := http.StatusOK
	if !healthy {
		resp.Status = "unhealthy"
		status = http.StatusServiceUnavailable
	}
	writeAdminJSON(w, r, status, resp)
}

func evaluateHealthReadOnly(ctx context.Context, hm *HealthMonitor, paused bool) []string {
	if hm == nil || hm.stats == nil {
		return nil
	}
	snap := hm.stats.Snapshot()
	var reasons []string

	if hm.cfg.MaxFailureRate > 0 && snap.DownloadsTotal >= hm.cfg.MinSamples {
		rate := float64(snap.DownloadsError) / float64(snap.DownloadsTotal)
		if rate > hm.cfg.MaxFailureRate {
			reasons = append(reasons, fmt.Sprintf("failure rate %.2f%% exceeded %.2f%%", rate*100, hm.cfg.MaxFailureRate*100))
		}
	}
	if hm.cfg.MaxDeadLetters > 0 && snap.DeadLetters > hm.cfg.MaxDeadLetters {
		reasons = append(reasons, fmt.Sprintf("dead letters %d exceeded %d", snap.DeadLetters, hm.cfg.MaxDeadLetters))
	}
	if !paused && hm.frontier != nil && hm.cfg.StagnationWindow > 0 {
		if fstats, err := hm.frontier.Stats(ctx); err != nil {
			reasons = append(reasons, fmt.Sprintf("frontier stats error: %v", err))
		} else if fstats.Ready+fstats.InFlight > 0 {
			hm.mu.Lock()
			lastSuccess := hm.lastProgressSuccess
			lastAt := hm.lastProgressAt
			hm.mu.Unlock()
			if !lastAt.IsZero() && snap.DownloadsSuccess <= lastSuccess {
				if elapsed := time.Since(lastAt); elapsed >= hm.cfg.StagnationWindow {
					reasons = append(reasons, fmt.Sprintf("stagnant for %s", elapsed.Round(time.Second)))
				}
			}
		}
	}
	return reasons
}

type adminStatsResponse struct {
	StatsSnapshot
	Paused bool `json:"paused"`
}

func (h *adminHandler) serveStats(w http.ResponseWriter, r *http.Request) {
	var snap StatsSnapshot
	if rs := h.effectiveStats(); rs != nil {
		snap = rs.Snapshot()
	} else {
		snap = StatsSnapshot{StatusCodes: make(map[int]int64)}
	}
	writeAdminJSON(w, r, http.StatusOK, adminStatsResponse{StatsSnapshot: snap, Paused: h.isPaused()})
}

func (h *adminHandler) serveBatch(w http.ResponseWriter, r *http.Request) {
	if h.batch == nil {
		writeAdminJSON(w, r, http.StatusNotFound, map[string]string{"error": "batch coordinator not configured"})
		return
	}
	writeAdminJSON(w, r, http.StatusOK, h.batch.Progress())
}

func (h *adminHandler) serveMetrics(w http.ResponseWriter, r *http.Request) {
	rs := h.effectiveStats()
	var snap StatsSnapshot
	if rs != nil {
		snap = rs.Snapshot()
	} else {
		snap = StatsSnapshot{StatusCodes: make(map[int]int64)}
	}
	if len(snap.LatencyBuckets) == 0 {
		snap.LatencyBuckets = zeroLatencyBuckets()
	}

	var b strings.Builder
	b.Grow(4096)

	writePromCounter(&b, MetricDownloadsTotal, "Total download attempts.", snap.DownloadsTotal)
	writePromCounter(&b, "anansi_downloads_success_total", "Total successful downloads.", snap.DownloadsSuccess)
	writePromCounter(&b, "anansi_errors_total", "Total failed downloads.", snap.DownloadsError)
	writePromCounter(&b, MetricRetriesTotal, "Total retried requests.", snap.Retries)
	writePromCounter(&b, MetricDefersTotal, "Total deferred requests.", snap.Defers)
	writePromCounter(&b, MetricDeadLettersTotal, "Total dead-lettered requests.", snap.DeadLetters)
	writePromCounter(&b, MetricItemsSavedTotal, "Total items persisted by pipelines.", snap.ItemsSaved)

	if len(snap.StatusCodes) > 0 {
		codes := make([]int, 0, len(snap.StatusCodes))
		for code := range snap.StatusCodes {
			codes = append(codes, code)
		}
		slices.Sort(codes)
		b.WriteString("# HELP anansi_http_responses_total Total HTTP responses by status code.\n")
		b.WriteString("# TYPE anansi_http_responses_total counter\n")
		for _, code := range codes {
			b.WriteString(`anansi_http_responses_total{code="`)
			b.WriteString(strconv.Itoa(code))
			b.WriteString(`"} `)
			b.WriteString(strconv.FormatInt(snap.StatusCodes[code], 10))
			b.WriteByte('\n')
		}
	}

	b.WriteString("# HELP anansi_download_duration_seconds Download duration histogram in seconds.\n")
	b.WriteString("# TYPE anansi_download_duration_seconds histogram\n")
	for i, bucket := range snap.LatencyBuckets {
		b.WriteString(`anansi_download_duration_seconds_bucket{le="`)
		b.WriteString(latencyBucketLabel(i, bucket))
		b.WriteString(`"} `)
		b.WriteString(strconv.FormatUint(bucket.Count, 10))
		b.WriteByte('\n')
	}
	b.WriteString("anansi_download_duration_seconds_sum ")
	b.WriteString(strconv.FormatFloat(snap.LatencySum.Seconds(), 'g', -1, 64))
	b.WriteString("\nanansi_download_duration_seconds_count ")
	b.WriteString(strconv.FormatInt(snap.LatencyCount, 10))
	b.WriteByte('\n')

	pausedVal := 0.0
	if h.isPaused() {
		pausedVal = 1.0
	}
	writePromGauge(&b, "anansi_engine_paused", "Whether the Engine is currently paused (1=paused, 0=running).", pausedVal)

	emitted := map[string]bool{}
	if h.engine != nil && h.engine.Frontier() != nil {
		if fstats, err := h.engine.Frontier().Stats(r.Context()); err == nil {
			writePromGauge(&b, MetricFrontierReady, "Current ready requests in Frontier.", float64(fstats.Ready))
			writePromGauge(&b, MetricFrontierInFlight, "Current in-flight leases in Frontier.", float64(fstats.InFlight))
			emitted[MetricFrontierReady] = true
			emitted[MetricFrontierInFlight] = true
		}
	}

	if rs != nil {
		if gauges := rs.snapshotGauges(); len(gauges) > 0 {
			names := make([]string, 0, len(gauges))
			for name := range gauges {
				names = append(names, name)
			}
			slices.Sort(names)
			for _, name := range names {
				sanitized := sanitizePromName(name)
				if sanitized == "" || emitted[sanitized] {
					continue
				}
				emitted[sanitized] = true
				writePromGauge(&b, sanitized, "Recorded runtime gauge.", gauges[name])
			}
		}
	}

	if h.batch != nil {
		prog := h.batch.Progress()
		writePromGauge(&b, "anansi_batch_version", "Current batch coordinator version.", float64(prog.Version))
		writePromGauge(&b, "anansi_batch_total_tasks", "Total tasks in current batch.", float64(prog.TotalTasks))
		writePromGauge(&b, "anansi_batch_done_tasks", "Completed tasks in current batch.", float64(prog.DoneTasks))
		writePromGauge(&b, "anansi_batch_failed_tasks", "Failed tasks in current batch.", float64(prog.FailedTasks))
		writePromGauge(&b, "anansi_batch_remaining_tasks", "Remaining tasks in current batch.", float64(prog.RemainingTasks))
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte(b.String()))
	}
}

func writeAdminJSON(w http.ResponseWriter, r *http.Request, status int, payload any) {
	body, err := json.Marshal(payload, jsonMarshalOpts)
	if err != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte(`{"error":"marshal failed"}`))
		}
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
		_, _ = w.Write([]byte("\n"))
	}
}

func writePromCounter(b *strings.Builder, name, help string, val int64) {
	writePromHeader(b, name, help, "counter")
	b.WriteString(strconv.FormatInt(val, 10))
	b.WriteByte('\n')
}

func writePromGauge(b *strings.Builder, name, help string, val float64) {
	writePromHeader(b, name, help, "gauge")
	b.WriteString(strconv.FormatFloat(val, 'g', -1, 64))
	b.WriteByte('\n')
}

func writePromHeader(b *strings.Builder, name, help, typ string) {
	b.WriteString("# HELP ")
	b.WriteString(name)
	b.WriteByte(' ')
	b.WriteString(help)
	b.WriteString("\n# TYPE ")
	b.WriteString(name)
	b.WriteByte(' ')
	b.WriteString(typ)
	b.WriteByte('\n')
	b.WriteString(name)
	b.WriteByte(' ')
}

func sanitizePromName(name string) string {
	if name == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(name))
	for i := range len(name) {
		c := name[i]
		valid := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || (i > 0 && c >= '0' && c <= '9')
		if valid {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}
