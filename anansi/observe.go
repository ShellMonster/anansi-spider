package anansi

import (
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/internal/histogram"
)

// Standard metric names emitted by the Anansi Engine.
const (
	MetricDownloadsTotal     = "anansi_downloads_total"
	MetricDownloadDuration   = "anansi_download_duration_seconds"
	MetricRetriesTotal       = "anansi_retries_total"
	MetricDefersTotal        = "anansi_defers_total"
	MetricDeadLettersTotal   = "anansi_dead_letters_total"
	MetricItemsSavedTotal    = "anansi_items_saved_total"
	MetricRequestsAckedTotal = "anansi_requests_acked_total"
	MetricFrontierReady      = "anansi_frontier_ready"
	MetricFrontierInFlight   = "anansi_frontier_inflight"
)

// MetricLabel is a key/value dimension attached to a Metrics observation.
type MetricLabel struct {
	Key   string
	Value string
}

// Metrics is the zero-dependency observability SPI implemented by RuntimeStats
// and adaptable to Prometheus, OpenTelemetry, or StatsD backends.
type Metrics interface {
	IncCounter(name string, delta int64, labels ...MetricLabel)
	ObserveDuration(name string, d time.Duration, labels ...MetricLabel)
	SetGauge(name string, val float64, labels ...MetricLabel)
}

// LatencyBucket represents one cumulative bucket in a download latency histogram.
// UpperBound is the inclusive upper bound for finite buckets; Inf is true for
// the final +Inf bucket.
type LatencyBucket struct {
	UpperBound time.Duration `json:"upper_bound"`
	Inf        bool          `json:"inf,omitempty"`
	Count      uint64        `json:"count"`
}

// StatsSnapshot is an immutable point-in-time view of RuntimeStats counters
// and lock-free download latency histogram quantiles.
type StatsSnapshot struct {
	DownloadsTotal     int64           `json:"downloads_total"`
	DownloadsSuccess   int64           `json:"downloads_success"`
	DownloadsError     int64           `json:"downloads_error"`
	Retries            int64           `json:"retries"`
	Defers             int64           `json:"defers"`
	DeadLetters        int64           `json:"dead_letters"`
	ItemsSaved         int64           `json:"items_saved"`
	StatusCodes        map[int]int64   `json:"status_codes"`
	AvgLatency         time.Duration   `json:"avg_latency"`
	DownloadLatencyP50 time.Duration   `json:"download_latency_p50"`
	DownloadLatencyP95 time.Duration   `json:"download_latency_p95"`
	DownloadLatencyP99 time.Duration   `json:"download_latency_p99"`
	LatencyBuckets     []LatencyBucket `json:"latency_buckets,omitempty"`
	LatencyCount       int64           `json:"latency_count"`
	LatencySum         time.Duration   `json:"latency_sum"`
}

// RuntimeStats is a lock-free atomic Metrics implementation tracking core crawl
// throughput, HTTP status code distribution, retries, deferrals, dead letters,
// saved items, average latency, and fixed-bucket latency histograms.
type RuntimeStats struct {
	downloadsTotal   atomic.Int64
	downloadsSuccess atomic.Int64
	downloadsError   atomic.Int64
	retries          atomic.Int64
	defers           atomic.Int64
	deadLetters      atomic.Int64
	itemsSaved       atomic.Int64
	latencySumNs     atomic.Int64
	latencyHist      histogram.Histogram

	// Fixed-size lock-free table for standard HTTP status codes [0..599].
	statusCodes [600]atomic.Int64
	extraCodes  sync.Map // map[int]*atomic.Int64 for codes >= 600
	gauges      sync.Map // map[string]float64
}

var _ Metrics = (*RuntimeStats)(nil)

// NewRuntimeStats creates a zeroed RuntimeStats collector.
func NewRuntimeStats() *RuntimeStats {
	return &RuntimeStats{}
}

// IncCounter implements Metrics, updating the corresponding atomic RuntimeStats
// counters without locking.
func (s *RuntimeStats) IncCounter(name string, delta int64, labels ...MetricLabel) {
	if s == nil || delta == 0 {
		return
	}
	switch name {
	case MetricDownloadsTotal:
		s.downloadsTotal.Add(delta)
		for _, lbl := range labels {
			switch lbl.Key {
			case "status":
				switch lbl.Value {
				case "success":
					s.downloadsSuccess.Add(delta)
				case "error":
					s.downloadsError.Add(delta)
				}
			case "status_code":
				if code, err := strconv.Atoi(lbl.Value); err == nil && code > 0 {
					s.incStatusCode(code, delta)
				}
			}
		}
	case MetricRetriesTotal:
		s.retries.Add(delta)
	case MetricDefersTotal:
		s.defers.Add(delta)
	case MetricDeadLettersTotal:
		s.deadLetters.Add(delta)
	case MetricItemsSavedTotal:
		s.itemsSaved.Add(delta)
	}
}

// ObserveDuration implements Metrics, accumulating latency statistics lock-free.
func (s *RuntimeStats) ObserveDuration(name string, d time.Duration, _ ...MetricLabel) {
	if s == nil {
		return
	}
	if name == "" || name == MetricDownloadDuration {
		if d < 0 {
			d = 0
		}
		s.latencySumNs.Add(d.Nanoseconds())
		s.latencyHist.Observe(d)
	}
}

// SetGauge implements Metrics, storing the latest gauge value by name.
func (s *RuntimeStats) SetGauge(name string, val float64, _ ...MetricLabel) {
	if s == nil || name == "" {
		return
	}
	s.gauges.Store(name, val)
}

// RecordDownload records a completed download attempt directly without label
// formatting overhead.
func (s *RuntimeStats) RecordDownload(statusCode int, latency time.Duration, err error) {
	if s == nil {
		return
	}
	s.downloadsTotal.Add(1)
	if err == nil && statusCode > 0 && statusCode < 400 {
		s.downloadsSuccess.Add(1)
	} else {
		s.downloadsError.Add(1)
	}
	if statusCode > 0 {
		s.incStatusCode(statusCode, 1)
	}
	if latency < 0 {
		latency = 0
	}
	s.latencySumNs.Add(latency.Nanoseconds())
	s.latencyHist.Observe(latency)
}

// RecordRetry increments the retry counter.
func (s *RuntimeStats) RecordRetry() {
	if s != nil {
		s.retries.Add(1)
	}
}

// RecordDefer increments the deferral counter.
func (s *RuntimeStats) RecordDefer() {
	if s != nil {
		s.defers.Add(1)
	}
}

// RecordDeadLetter increments the dead-letter counter.
func (s *RuntimeStats) RecordDeadLetter() {
	if s != nil {
		s.deadLetters.Add(1)
	}
}

// RecordItemsSaved adds n to the saved-items counter.
func (s *RuntimeStats) RecordItemsSaved(n int64) {
	if s != nil && n != 0 {
		s.itemsSaved.Add(n)
	}
}

func (s *RuntimeStats) incStatusCode(code int, delta int64) {
	if code <= 0 {
		return
	}
	if code < len(s.statusCodes) {
		s.statusCodes[code].Add(delta)
		return
	}
	if v, ok := s.extraCodes.Load(code); ok {
		v.(*atomic.Int64).Add(delta)
		return
	}
	actual, _ := s.extraCodes.LoadOrStore(code, new(atomic.Int64))
	actual.(*atomic.Int64).Add(delta)
}

// Snapshot returns a consistent point-in-time copy of all runtime statistics.
func (s *RuntimeStats) Snapshot() StatsSnapshot {
	if s == nil {
		return StatsSnapshot{StatusCodes: make(map[int]int64)}
	}
	codes := make(map[int]int64)
	for code := 1; code < len(s.statusCodes); code++ {
		if n := s.statusCodes[code].Load(); n != 0 {
			codes[code] = n
		}
	}
	s.extraCodes.Range(func(k, v any) bool {
		if n := v.(*atomic.Int64).Load(); n != 0 {
			codes[k.(int)] = n
		}
		return true
	})

	buckets, p50, p95, p99 := snapshotLatencyHistogram(&s.latencyHist)
	var histCount int64
	if len(buckets) > 0 {
		histCount = int64(buckets[len(buckets)-1].Count)
	}
	sumNs := s.latencySumNs.Load()
	var avg time.Duration
	if histCount > 0 {
		avg = time.Duration(sumNs / histCount)
	}

	return StatsSnapshot{
		DownloadsTotal:     s.downloadsTotal.Load(),
		DownloadsSuccess:   s.downloadsSuccess.Load(),
		DownloadsError:     s.downloadsError.Load(),
		Retries:            s.retries.Load(),
		Defers:             s.defers.Load(),
		DeadLetters:        s.deadLetters.Load(),
		ItemsSaved:         s.itemsSaved.Load(),
		StatusCodes:        codes,
		AvgLatency:         avg,
		DownloadLatencyP50: p50,
		DownloadLatencyP95: p95,
		DownloadLatencyP99: p99,
		LatencyBuckets:     buckets,
		LatencyCount:       histCount,
		LatencySum:         time.Duration(sumNs),
	}
}

func (s *RuntimeStats) snapshotGauges() map[string]float64 {
	if s == nil {
		return nil
	}
	var out map[string]float64
	s.gauges.Range(func(k, v any) bool {
		name, ok1 := k.(string)
		val, ok2 := v.(float64)
		if ok1 && ok2 {
			if out == nil {
				out = make(map[string]float64)
			}
			out[name] = val
		}
		return true
	})
	return out
}

type multiMetrics struct {
	targets []Metrics
}

func newMultiMetrics(targets ...Metrics) Metrics {
	var clean []Metrics
	for _, t := range targets {
		if t != nil {
			clean = append(clean, t)
		}
	}
	if len(clean) == 1 {
		return clean[0]
	}
	return &multiMetrics{targets: clean}
}

func (m *multiMetrics) IncCounter(name string, delta int64, labels ...MetricLabel) {
	for _, t := range m.targets {
		t.IncCounter(name, delta, labels...)
	}
}

func (m *multiMetrics) ObserveDuration(name string, d time.Duration, labels ...MetricLabel) {
	for _, t := range m.targets {
		t.ObserveDuration(name, d, labels...)
	}
}

func (m *multiMetrics) SetGauge(name string, val float64, labels ...MetricLabel) {
	for _, t := range m.targets {
		t.SetGauge(name, val, labels...)
	}
}

func snapshotLatencyHistogram(h *histogram.Histogram) ([]LatencyBucket, time.Duration, time.Duration, time.Duration) {
	raw, p50, p95, p99 := h.Snapshot()
	buckets := make([]LatencyBucket, len(raw))
	for i, b := range raw {
		buckets[i] = LatencyBucket{
			UpperBound: b.UpperBound,
			Inf:        b.Inf,
			Count:      b.Count,
		}
	}
	return buckets, p50, p95, p99
}

func zeroLatencyBuckets() []LatencyBucket {
	var zero histogram.Histogram
	buckets, _, _, _ := snapshotLatencyHistogram(&zero)
	return buckets
}

func latencyBucketLabel(i int, b LatencyBucket) string {
	return histogram.Label(i, b.UpperBound, b.Inf)
}
