package dns_test

import (
	"context"
	"fmt"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/internal/dns"
)

func TestResolverBoundedLRUCacheEviction(t *testing.T) {
	var lookups atomic.Int32
	r := dns.NewResolver(
		dns.WithTTL(10*time.Minute),
		dns.WithMaxCacheEntries(3),
		dns.WithLookupFunc(func(_ context.Context, host string) ([]netip.Addr, error) {
			lookups.Add(1)
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		}),
	)

	ctx := context.Background()
	for i := 1; i <= 10; i++ {
		if _, err := r.Resolve(ctx, fmt.Sprintf("host-%d.example.com", i)); err != nil {
			t.Fatalf("Resolve host-%d: %v", i, err)
		}
		if got := r.CacheLen(); got > 3 {
			t.Fatalf("CacheLen = %d, exceeds maxEntries=3", got)
		}
	}

	// Clear resets both map and LRU list cleanly.
	r.Clear()
	if got := r.CacheLen(); got != 0 {
		t.Fatalf("CacheLen after Clear = %d, want 0", got)
	}
}
