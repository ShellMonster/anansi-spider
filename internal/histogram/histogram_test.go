package histogram

import (
	"sync"
	"testing"
	"time"
)

func TestHistogramObserveSnapshotAndLabels(t *testing.T) {
	var h Histogram
	buckets, p50, p95, p99 := h.Snapshot()
	if len(buckets) != 32 || !buckets[31].Inf || p50 != 0 || p95 != 0 || p99 != 0 {
		t.Fatalf("unexpected empty snapshot: len=%d inf=%v p50=%v p95=%v p99=%v", len(buckets), buckets[31].Inf, p50, p95, p99)
	}

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			h.Observe(-5 * time.Millisecond)
			h.Observe(5 * time.Millisecond)
			h.Observe(100 * time.Millisecond)
			h.Observe(90 * time.Second)
		})
	}
	wg.Wait()

	buckets, p50, p95, p99 = h.Snapshot()
	if got := buckets[len(buckets)-1].Count; got != 16 {
		t.Fatalf("expected 16 total observations, got %d", got)
	}
	if p50 <= 0 || p95 < p50 || p99 < p95 {
		t.Fatalf("unexpected non-monotonic quantiles: p50=%v p95=%v p99=%v", p50, p95, p99)
	}
	if got := Label(0, buckets[0].UpperBound, false); got != "0.001" {
		t.Fatalf("unexpected first label: %q", got)
	}
	if got := Label(31, 0, true); got != "+Inf" {
		t.Fatalf("unexpected +Inf label: %q", got)
	}
}
