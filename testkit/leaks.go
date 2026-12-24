package testkit

import (
	"runtime"
	"testing"
	"time"
)

// BaselineGoroutines triggers garbage collection and yields briefly so
// short-lived runtime/test finalizers settle before capturing a goroutine
// baseline count for AssertNoGoroutineLeak.
func BaselineGoroutines() int {
	for range 3 {
		runtime.GC()
		runtime.Gosched()
		time.Sleep(5 * time.Millisecond)
	}
	return runtime.NumGoroutine()
}

// AssertNoGoroutineLeak polls runtime.NumGoroutine() until the active count
// drops to at most baseline+maxDelta or timeout elapses. If goroutines remain
// leaked past timeout, it fails t with a full goroutine stack dump.
func AssertNoGoroutineLeak(t *testing.T, baseline int, maxDelta int, timeout time.Duration) {
	t.Helper()
	if maxDelta < 0 {
		maxDelta = 0
	}
	if timeout <= 0 {
		timeout = 2 * time.Second
	}

	limit := baseline + maxDelta
	deadline := time.Now().Add(timeout)

	var current int
	for {
		runtime.GC()
		runtime.Gosched()
		current = runtime.NumGoroutine()
		if current <= limit {
			return
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	buf := make([]byte, 64<<10)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) || len(buf) >= 4<<20 {
			buf = buf[:n]
			break
		}
		buf = make([]byte, len(buf)*2)
	}

	t.Fatalf(
		"goroutine leak detected: current=%d exceeds baseline(%d)+maxDelta(%d)=%d after %s\n\nGoroutine dump:\n%s",
		current, baseline, maxDelta, limit, timeout, string(buf),
	)
}
