package testkit

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func addProxiesToPool(t *testing.T, ctx context.Context, pool anansi.ProxyPool, eps ...anansi.ProxyEndpoint) {
	t.Helper()
	switch p := pool.(type) {
	case interface{ Add(...anansi.ProxyEndpoint) }:
		p.Add(eps...)
	case interface {
		Add(context.Context, ...anansi.ProxyEndpoint) error
	}:
		if err := p.Add(ctx, eps...); err != nil {
			t.Fatalf("ProxyPool.Add: %v", err)
		}
	default:
		t.Fatalf("ProxyPool %T does not expose Add", pool)
	}
}

func removeProxyFromPool(t *testing.T, ctx context.Context, pool anansi.ProxyPool, id string) {
	t.Helper()
	switch p := pool.(type) {
	case interface{ Remove(string) }:
		p.Remove(id)
	case interface {
		Remove(context.Context, string) error
	}:
		if err := p.Remove(ctx, id); err != nil {
			t.Fatalf("ProxyPool.Remove(%q): %v", id, err)
		}
	case interface {
		Remove(context.Context, ...string) error
	}:
		if err := p.Remove(ctx, id); err != nil {
			t.Fatalf("ProxyPool.Remove(%q): %v", id, err)
		}
	default:
		t.Fatalf("ProxyPool %T does not expose Remove", pool)
	}
}

// RunProxyPoolConformance runs the reusable ProxyPool SPI conformance suite.
func RunProxyPoolConformance(t *testing.T, newPool func(t *testing.T) anansi.ProxyPool) {
	t.Helper()

	t.Run("AddRemoveSampleAndReport", func(t *testing.T) {
		ctx := context.Background()
		pool := newPool(t)
		t.Cleanup(func() { _ = pool.Close() })

		addProxiesToPool(t, ctx, pool,
			anansi.ProxyEndpoint{ID: "p1", URL: "http://10.1.0.1:8080"},
			anansi.ProxyEndpoint{ID: "p2", URL: "http://10.1.0.2:8080"},
		)
		cands, err := pool.SampleCandidates(ctx, "example.com", 2)
		if err != nil {
			t.Fatalf("SampleCandidates: %v", err)
		}
		if len(cands) != 2 {
			t.Fatalf("got %d candidates, want 2", len(cands))
		}

		pool.Report(ctx, anansi.ProxyOutcome{
			ProxyID: "p1", Host: "example.com", Success: true, StatusCode: 200, Latency: 20 * time.Millisecond,
		})

		removeProxyFromPool(t, ctx, pool, "p1")
		after, err := pool.SampleCandidates(ctx, "example.com", 5)
		if err != nil {
			t.Fatalf("SampleCandidates(after remove): %v", err)
		}
		if len(after) != 1 || after[0].ID != "p2" {
			t.Fatalf("after remove got %+v, want only p2", after)
		}
	})

	t.Run("CooldownAndEviction", func(t *testing.T) {
		ctx := context.Background()
		pool := newPool(t)
		t.Cleanup(func() { _ = pool.Close() })

		addProxiesToPool(t, ctx, pool,
			anansi.ProxyEndpoint{ID: "bad-p", URL: "http://10.2.0.1:8080"},
			anansi.ProxyEndpoint{ID: "good-p", URL: "http://10.2.0.2:8080"},
		)

		// Per-host cooldown hides bad-p on a.example.com but not b.example.com.
		pool.Report(ctx, anansi.ProxyOutcome{
			ProxyID: "bad-p", Host: "a.example.com", Success: false, Cooldown: 200 * time.Millisecond,
		})
		candsA, err := pool.SampleCandidates(ctx, "a.example.com", 5)
		if err != nil {
			t.Fatalf("SampleCandidates(a): %v", err)
		}
		if len(candsA) != 1 || candsA[0].ID != "good-p" {
			t.Fatalf("expected bad-p cooled on a.example.com, got %+v", candsA)
		}
		candsB, err := pool.SampleCandidates(ctx, "b.example.com", 5)
		if err != nil || len(candsB) != 2 {
			t.Fatalf("expected both proxies on b.example.com, got %+v err=%v", candsB, err)
		}

		// Consecutive failures evict bad-p permanently.
		for range 10 {
			pool.Report(ctx, anansi.ProxyOutcome{
				ProxyID: "bad-p", Host: "b.example.com", Success: false, Err: errors.New("conn refused"),
			})
		}
		afterEvict, err := pool.SampleCandidates(ctx, "b.example.com", 5)
		if err != nil {
			t.Fatalf("SampleCandidates(after evict): %v", err)
		}
		if len(afterEvict) != 1 || afterEvict[0].ID != "good-p" {
			t.Fatalf("expected bad-p evicted after repeated failures, got %+v", afterEvict)
		}
	})

	t.Run("SpecialCharIDsAndHosts", func(t *testing.T) {
		ctx := context.Background()
		pool := newPool(t)
		t.Cleanup(func() { _ = pool.Close() })

		id := "proxy|us-east:1|node:99"
		host := "api|prod.example.com:8443"
		addProxiesToPool(t, ctx, pool, anansi.ProxyEndpoint{ID: id, URL: "http://10.3.0.1:3128"})

		cands, err := pool.SampleCandidates(ctx, host, 2)
		if err != nil || len(cands) != 1 || cands[0].ID != id {
			t.Fatalf("SampleCandidates(special) = %+v err=%v", cands, err)
		}
		pool.Report(ctx, anansi.ProxyOutcome{ProxyID: id, Host: host, Success: false, Cooldown: 120 * time.Millisecond})
		cooled, err := pool.SampleCandidates(ctx, host, 2)
		if err != nil || len(cooled) != 0 {
			t.Fatalf("expected special-char proxy cooled on %q, got %+v err=%v", host, cooled, err)
		}
		removeProxyFromPool(t, ctx, pool, id)
	})
}
