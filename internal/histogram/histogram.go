package histogram

import (
	"strconv"
	"sync/atomic"
	"time"
)

const (
	finiteBuckets = 31
	totalBuckets  = finiteBuckets + 1 // 31 finite bounds + 1 +Inf bucket
)

// bounds defines 31 strictly increasing logarithmic upper bounds spanning 1ms
// to 60s (bucket 31 is the +Inf overflow bucket).
var bounds = [finiteBuckets]time.Duration{
	1 * time.Millisecond,
	1500 * time.Microsecond,
	2 * time.Millisecond,
	3 * time.Millisecond,
	5 * time.Millisecond,
	7500 * time.Microsecond,
	10 * time.Millisecond,
	15 * time.Millisecond,
	20 * time.Millisecond,
	30 * time.Millisecond,
	50 * time.Millisecond,
	75 * time.Millisecond,
	100 * time.Millisecond,
	150 * time.Millisecond,
	200 * time.Millisecond,
	300 * time.Millisecond,
	500 * time.Millisecond,
	750 * time.Millisecond,
	1 * time.Second,
	1500 * time.Millisecond,
	2 * time.Second,
	3 * time.Second,
	5 * time.Second,
	7500 * time.Millisecond,
	10 * time.Second,
	15 * time.Second,
	20 * time.Second,
	30 * time.Second,
	40 * time.Second,
	50 * time.Second,
	60 * time.Second,
}

// boundLabels caches pre-formatted Prometheus "le" strings for zero runtime
// formatting overhead when serving /metrics.
var boundLabels = [totalBuckets]string{
	"0.001",
	"0.0015",
	"0.002",
	"0.003",
	"0.005",
	"0.0075",
	"0.01",
	"0.015",
	"0.02",
	"0.03",
	"0.05",
	"0.075",
	"0.1",
	"0.15",
	"0.2",
	"0.3",
	"0.5",
	"0.75",
	"1",
	"1.5",
	"2",
	"3",
	"5",
	"7.5",
	"10",
	"15",
	"20",
	"30",
	"40",
	"50",
	"60",
	"+Inf",
}

// Bucket represents one cumulative bucket in a latency histogram snapshot.
type Bucket struct {
	UpperBound time.Duration
	Inf        bool
	Count      uint64
}

// Histogram is a fixed-bucket, lock-free, zero-allocation atomic latency
// histogram using 32 logarithmic buckets (1ms..60s plus +Inf).
type Histogram struct {
	buckets [totalBuckets]atomic.Uint64
}

// Observe records duration d into its bucket with zero locks and zero allocations.
func (h *Histogram) Observe(d time.Duration) {
	if d < 0 {
		d = 0
	}
	lo, hi := 0, finiteBuckets
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bounds[mid] < d {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	h.buckets[lo].Add(1)
}

// Snapshot returns cumulative buckets along with interpolated p50, p95, and p99
// latency estimates.
func (h *Histogram) Snapshot() (buckets []Bucket, p50, p95, p99 time.Duration) {
	var raw [totalBuckets]uint64
	var total uint64
	for i := range raw {
		c := h.buckets[i].Load()
		raw[i] = c
		total += c
	}

	buckets = make([]Bucket, totalBuckets)
	var cum uint64
	for i := range finiteBuckets {
		cum += raw[i]
		buckets[i] = Bucket{
			UpperBound: bounds[i],
			Count:      cum,
		}
	}
	cum += raw[finiteBuckets]
	buckets[finiteBuckets] = Bucket{
		Inf:   true,
		Count: cum,
	}

	if total == 0 {
		return buckets, 0, 0, 0
	}
	p50 = estimateQuantile(&raw, total, 0.50)
	p95 = estimateQuantile(&raw, total, 0.95)
	p99 = estimateQuantile(&raw, total, 0.99)
	return buckets, p50, p95, p99
}

func estimateQuantile(raw *[totalBuckets]uint64, total uint64, q float64) time.Duration {
	if total == 0 || q <= 0 {
		return 0
	}
	if q > 1 {
		q = 1
	}
	rank := q * float64(total)
	var cum uint64
	for i := range totalBuckets {
		c := raw[i]
		if c == 0 {
			continue
		}
		prev := cum
		cum += c
		if float64(cum) < rank {
			continue
		}
		if i >= finiteBuckets {
			return bounds[finiteBuckets-1]
		}
		var lo time.Duration
		if i > 0 {
			lo = bounds[i-1]
		}
		hi := bounds[i]
		frac := (rank - float64(prev)) / float64(c)
		if frac < 0 {
			frac = 0
		} else if frac > 1 {
			frac = 1
		}
		return lo + time.Duration(frac*float64(hi-lo))
	}
	return bounds[finiteBuckets-1]
}

// Label returns the Prometheus "le" label string for bucket index i.
func Label(i int, upperBound time.Duration, inf bool) string {
	if inf {
		return "+Inf"
	}
	if i >= 0 && i < len(boundLabels) {
		return boundLabels[i]
	}
	return strconv.FormatFloat(upperBound.Seconds(), 'f', -1, 64)
}
