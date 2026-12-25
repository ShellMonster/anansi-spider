package redis_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

var _ anansi.CooldownStore = (*aredis.CooldownStore)(nil)

func TestCooldownStoreRoundTripNormalizationAndKeyFormat(t *testing.T) {
	mr, client := newTestMiniRedis(t)
	hook := newCmdCountHook()
	client.AddHook(hook)
	clk := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	ctx := context.Background()

	if _, err := aredis.NewCooldownStore(nil, "sp"); !errors.Is(err, aredis.ErrNilClient) {
		t.Fatalf("nil client err = %v, want ErrNilClient", err)
	}

	defStore, err := aredis.NewCooldownStore(client, "   ")
	if err != nil {
		t.Fatalf("NewCooldownStore default spider: %v", err)
	}
	if got := defStore.Prefix(); got != "{anansi:default:cooldown}" {
		t.Fatalf("default Prefix() = %q, want {anansi:default:cooldown}", got)
	}

	store, err := aredis.NewCooldownStore(client, "waf{bad}%spider}", aredis.WithCooldownClock(clk.Now))
	if err != nil {
		t.Fatalf("NewCooldownStore: %v", err)
	}
	defer store.Close()

	wantPrefix := "{anansi:waf%7Bbad%7D%25spider%7D:cooldown}"
	if got := store.Prefix(); got != wantPrefix {
		t.Fatalf("Prefix() = %q, want %q", got, wantPrefix)
	}

	// Empty/whitespace/dot-only hosts are safe no-ops (CanonicalHost -> "").
	for _, blank := range []string{"", "   ", "\t", "...", "  ...  "} {
		if err := store.SetCooldown(ctx, blank, clk.Now().Add(time.Minute)); err != nil {
			t.Fatalf("SetCooldown blank host %q: %v", blank, err)
		}
		if until, ok, err := store.GetCooldown(ctx, blank); err != nil || ok || !until.IsZero() {
			t.Fatalf("GetCooldown blank host %q = (%v, %v, %v), want (zero, false, nil)", blank, until, ok, err)
		}
		if err := store.ClearCooldown(ctx, blank); err != nil {
			t.Fatalf("ClearCooldown blank host %q: %v", blank, err)
		}
	}
	if keys := mr.Keys(); len(keys) != 0 {
		t.Fatalf("blank/dot-only hosts created Redis keys: %v", keys)
	}

	// Miss on absent host.
	if until, ok, err := store.GetCooldown(ctx, "api.example.com"); err != nil || ok || !until.IsZero() {
		t.Fatalf("GetCooldown absent = (%v, %v, %v), want (zero, false, nil)", until, ok, err)
	}

	// Set with non-UTC location + uppercase/whitespace/trailing FQDN dots; verify exact hashed key.
	loc := time.FixedZone("UTC+8", 8*3600)
	deadline := clk.Now().Add(30 * time.Second).In(loc)
	if err := store.SetCooldown(ctx, "  API.Example.COM.  ", deadline); err != nil {
		t.Fatalf("SetCooldown: %v", err)
	}

	sum := sha256.Sum256([]byte("api.example.com"))
	wantKey := wantPrefix + ":" + hex.EncodeToString(sum[:])
	if !mr.Exists(wantKey) {
		t.Fatalf("expected Redis key %q to exist", wantKey)
	}
	if hook.Count("evalsha") == 0 {
		t.Fatalf("expected EVALSHA execution for SetCooldown, counts=%v", hook.Count("evalsha"))
	}

	for _, alias := range []string{"api.example.com", "api.example.com.", "  API.EXAMPLE.COM... "} {
		got, ok, err := store.GetCooldown(ctx, alias)
		if err != nil || !ok {
			t.Fatalf("GetCooldown(%q) = (%v, %v, %v), want hit", alias, got, ok, err)
		}
		if got.Location() != time.UTC || !got.Equal(deadline.UTC()) {
			t.Fatalf("GetCooldown(%q) = %v (%v), want %v (UTC)", alias, got, got.Location(), deadline.UTC())
		}
	}

	// Clear with trailing dot removes canonical key.
	if err := store.ClearCooldown(ctx, " API.EXAMPLE.COM. "); err != nil {
		t.Fatalf("ClearCooldown: %v", err)
	}
	if mr.Exists(wantKey) {
		t.Fatalf("expected Redis key %q to be deleted", wantKey)
	}
	if until, ok, err := store.GetCooldown(ctx, "api.example.com"); err != nil || ok || !until.IsZero() {
		t.Fatalf("GetCooldown after clear = (%v, %v, %v), want miss", until, ok, err)
	}
}

func TestCooldownStoreMonotonicityAndExpiry(t *testing.T) {
	mr, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	ctx := context.Background()

	store, err := aredis.NewCooldownStore(client, "mono", aredis.WithCooldownClock(clk.Now))
	if err != nil {
		t.Fatalf("NewCooldownStore: %v", err)
	}
	defer store.Close()

	host := "target.example.com"
	sum := sha256.Sum256([]byte(host))
	key := store.Prefix() + ":" + hex.EncodeToString(sum[:])

	// Set initial 60s cooldown.
	d60 := clk.Now().Add(60 * time.Second)
	if err := store.SetCooldown(ctx, host, d60); err != nil {
		t.Fatalf("SetCooldown 60s: %v", err)
	}

	// Shorter cooldown (10s) MUST NOT shorten deadline or TTL.
	if err := store.SetCooldown(ctx, host, clk.Now().Add(10*time.Second)); err != nil {
		t.Fatalf("SetCooldown 10s: %v", err)
	}
	got, ok, err := store.GetCooldown(ctx, host)
	if err != nil || !ok || !got.Equal(d60) {
		t.Fatalf("after shorter SetCooldown: got=(%v, %v, %v), want %v", got, ok, err, d60)
	}
	if pttl, err := client.PTTL(ctx, key).Result(); err != nil || pttl < 50*time.Second {
		t.Fatalf("TTL shortened after shorter SetCooldown: pttl=%v err=%v", pttl, err)
	}

	// Past or equal deadline (!until.After(now)) MUST NOT shorten existing deadline.
	if err := store.SetCooldown(ctx, host, clk.Now()); err != nil {
		t.Fatalf("SetCooldown now: %v", err)
	}
	if err := store.SetCooldown(ctx, host, clk.Now().Add(-5*time.Second)); err != nil {
		t.Fatalf("SetCooldown past: %v", err)
	}
	got, ok, err = store.GetCooldown(ctx, host)
	if err != nil || !ok || !got.Equal(d60) {
		t.Fatalf("after non-future SetCooldown: got=(%v, %v, %v), want %v", got, ok, err, d60)
	}

	// Longer cooldown (120s) MUST extend deadline and TTL.
	d120 := clk.Now().Add(120 * time.Second)
	if err := store.SetCooldown(ctx, host, d120); err != nil {
		t.Fatalf("SetCooldown 120s: %v", err)
	}
	got, ok, err = store.GetCooldown(ctx, host)
	if err != nil || !ok || !got.Equal(d120) {
		t.Fatalf("after longer SetCooldown: got=(%v, %v, %v), want %v", got, ok, err, d120)
	}
	if pttl, err := client.PTTL(ctx, key).Result(); err != nil || pttl < 110*time.Second {
		t.Fatalf("TTL not extended after longer SetCooldown: pttl=%v err=%v", pttl, err)
	}

	// Same/shorter deadline with a longer TTL extends TTL monotonically without altering value.
	storeSlowerClock, err := aredis.NewCooldownStore(client, "mono", aredis.WithCooldownClock(func() time.Time {
		return clk.Now().Add(-60 * time.Second)
	}))
	if err != nil {
		t.Fatalf("NewCooldownStore slower clock: %v", err)
	}
	defer storeSlowerClock.Close()
	if err := storeSlowerClock.SetCooldown(ctx, host, d120); err != nil {
		t.Fatalf("SetCooldown slower clock: %v", err)
	}
	if pttl, err := client.PTTL(ctx, key).Result(); err != nil || pttl < 170*time.Second {
		t.Fatalf("expected monotonic TTL extension to ~180s, got pttl=%v err=%v", pttl, err)
	}
	got, ok, err = store.GetCooldown(ctx, host)
	if err != nil || !ok || !got.Equal(d120) {
		t.Fatalf("deadline changed unexpectedly: got=(%v, %v, %v), want %v", got, ok, err, d120)
	}

	// Clock expiry returns (zero, false, nil) even while key still exists in Redis.
	clk.Advance(120 * time.Second)
	if got, ok, err := store.GetCooldown(ctx, host); err != nil || ok || !got.IsZero() {
		t.Fatalf("GetCooldown at exact expiry = (%v, %v, %v), want (zero, false, nil)", got, ok, err)
	}

	// Redis TTL expiry also yields miss.
	mr.FastForward(5 * time.Minute)
	if mr.Exists(key) {
		t.Fatalf("expected Redis key %q to expire after FastForward", key)
	}

	// Corrupt non-numeric value returns miss on Get and is healed by Set.
	if err := mr.Set(key, "corrupt-value"); err != nil {
		t.Fatalf("mr.Set corrupt: %v", err)
	}
	if got, ok, err := store.GetCooldown(ctx, host); err != nil || ok || !got.IsZero() {
		t.Fatalf("GetCooldown corrupt = (%v, %v, %v), want (zero, false, nil)", got, ok, err)
	}
	dHealed := clk.Now().Add(30 * time.Second)
	if err := store.SetCooldown(ctx, host, dHealed); err != nil {
		t.Fatalf("SetCooldown heal corrupt: %v", err)
	}
	if got, ok, err := store.GetCooldown(ctx, host); err != nil || !ok || !got.Equal(dHealed) {
		t.Fatalf("GetCooldown after heal = (%v, %v, %v), want %v", got, ok, err, dHealed)
	}
}

func TestCooldownStoreHostBreakerEndToEnd(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	ctx := context.Background()

	store, err := aredis.NewCooldownStore(client, "breaker-e2e", aredis.WithCooldownClock(clk.Now))
	if err != nil {
		t.Fatalf("NewCooldownStore: %v", err)
	}
	defer store.Close()

	// Two independent HostBreaker instances simulating distributed workers sharing Redis.
	b1 := anansi.NewHostBreaker(
		anansi.WithBreakerBase(10*time.Second),
		anansi.WithBreakerMax(time.Minute),
		anansi.WithBreakerClock(clk.Now),
		anansi.WithBreakerCooldownStore(store),
	)
	b2 := anansi.NewHostBreaker(
		anansi.WithBreakerBase(10*time.Second),
		anansi.WithBreakerMax(time.Minute),
		anansi.WithBreakerClock(clk.Now),
		anansi.WithBreakerCooldownStore(store),
	)

	var networkHits atomic.Int32
	mw1 := anansi.BreakerMiddleware(b1)
	mw2 := anansi.BreakerMiddleware(b2)

	// Worker 1 hits HTTP 429 -> trips breaker and persists cooldown to Redis.
	dl1 := mw1(func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
		networkHits.Add(1)
		return &anansi.Response{Request: a.Request, StatusCode: http.StatusTooManyRequests, URL: a.Request.URL}, nil
	})
	resp, err := dl1(ctx, &anansi.Attempt{Request: anansi.NewRequest("https://shop.example.com/item/1")})
	if err != nil || resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("dl1 = (%+v, %v), want 429", resp, err)
	}

	// Worker 2 immediately sees the cooldown via Redis and short-circuits with ErrHostCoolingDown.
	dl2 := mw2(func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
		networkHits.Add(1)
		return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK, URL: a.Request.URL}, nil
	})
	resp, err = dl2(ctx, &anansi.Attempt{Request: anansi.NewRequest("https://SHOP.EXAMPLE.COM/item/2")})
	if !errors.Is(err, anansi.ErrHostCoolingDown) || resp != nil {
		t.Fatalf("dl2 during cooldown = (%+v, %v), want (nil, ErrHostCoolingDown)", resp, err)
	}
	if networkHits.Load() != 1 {
		t.Fatalf("networkHits = %d, want 1 (worker 2 must short-circuit)", networkHits.Load())
	}

	// After cooldown elapses, worker 2 succeeds and clears the Redis cooldown.
	clk.Advance(11 * time.Second)
	resp, err = dl2(ctx, &anansi.Attempt{Request: anansi.NewRequest("https://shop.example.com/item/2")})
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("dl2 after cooldown = (%+v, %v), want 200", resp, err)
	}
	if _, ok, err := store.GetCooldown(ctx, "shop.example.com"); err != nil || ok {
		t.Fatalf("expected Redis cooldown cleared after RecordSuccess, ok=%v err=%v", ok, err)
	}
}

func TestCooldownStoreCloseAndConcurrentRace(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	store, err := aredis.NewCooldownStore(client, "race-test")
	if err != nil {
		t.Fatalf("NewCooldownStore: %v", err)
	}

	// Canceled context fails fast before Redis I/O.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := store.GetCooldown(canceledCtx, "a.example"); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetCooldown canceled err = %v, want context.Canceled", err)
	}
	if err := store.SetCooldown(canceledCtx, "a.example", time.Now().Add(time.Minute)); !errors.Is(err, context.Canceled) {
		t.Fatalf("SetCooldown canceled err = %v, want context.Canceled", err)
	}
	if err := store.ClearCooldown(canceledCtx, "a.example"); !errors.Is(err, context.Canceled) {
		t.Fatalf("ClearCooldown canceled err = %v, want context.Canceled", err)
	}

	// Concurrent -race stress across SetCooldown, GetCooldown, ClearCooldown, and Close.
	var wg sync.WaitGroup
	hosts := []string{"h1.example", "H1.EXAMPLE", "h2.example", "h3.example"}
	for g := range 12 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 30 {
				h := hosts[(id+i)%len(hosts)]
				switch i % 3 {
				case 0:
					err := store.SetCooldown(ctx, h, time.Now().Add(time.Duration(1+i)*time.Second))
					if err != nil && !errors.Is(err, aredis.ErrCooldownStoreClosed) {
						t.Errorf("SetCooldown unexpected err: %v", err)
					}
				case 1:
					_, _, err := store.GetCooldown(ctx, h)
					if err != nil && !errors.Is(err, aredis.ErrCooldownStoreClosed) {
						t.Errorf("GetCooldown unexpected err: %v", err)
					}
				case 2:
					err := store.ClearCooldown(ctx, h)
					if err != nil && !errors.Is(err, aredis.ErrCooldownStoreClosed) {
						t.Errorf("ClearCooldown unexpected err: %v", err)
					}
				}
			}
		}(g)
	}

	// Close idempotently while goroutines are active.
	time.Sleep(2 * time.Millisecond)
	if err := store.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
	wg.Wait()

	// All operations fail closed with ErrCooldownStoreClosed after Close.
	if _, _, err := store.GetCooldown(ctx, "h1.example"); !errors.Is(err, aredis.ErrCooldownStoreClosed) {
		t.Fatalf("GetCooldown after Close = %v, want ErrCooldownStoreClosed", err)
	}
	if err := store.SetCooldown(ctx, "h1.example", time.Now().Add(time.Minute)); !errors.Is(err, aredis.ErrCooldownStoreClosed) {
		t.Fatalf("SetCooldown after Close = %v, want ErrCooldownStoreClosed", err)
	}
	if err := store.ClearCooldown(ctx, "h1.example"); !errors.Is(err, aredis.ErrCooldownStoreClosed) {
		t.Fatalf("ClearCooldown after Close = %v, want ErrCooldownStoreClosed", err)
	}

	// Non-owning Close must leave caller's Redis client usable.
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("caller Redis client closed by CooldownStore.Close: %v", err)
	}
}

func TestCooldownStoreCanonicalHostFQDNAndHostBreaker(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	ctx := context.Background()

	store, err := aredis.NewCooldownStore(client, "fqdn", aredis.WithCooldownClock(clk.Now))
	if err != nil {
		t.Fatalf("NewCooldownStore: %v", err)
	}
	defer store.Close()

	b1 := anansi.NewHostBreaker(
		anansi.WithBreakerBase(15*time.Second),
		anansi.WithBreakerClock(clk.Now),
		anansi.WithBreakerCooldownStore(store),
	)
	b2 := anansi.NewHostBreaker(
		anansi.WithBreakerBase(15*time.Second),
		anansi.WithBreakerClock(clk.Now),
		anansi.WithBreakerCooldownStore(store),
	)

	// Trip via trailing FQDN dot, observe via bare host (and direct store call with trailing dot).
	b1.TripContext(ctx, "api.example.com.")
	if rem, cooling := b2.CooldownContext(ctx, "api.example.com"); !cooling || rem != 15*time.Second {
		t.Fatalf("b2.CooldownContext(bare) = (%v, %v), want (15s, true)", rem, cooling)
	}
	if got, ok, err := store.GetCooldown(ctx, "api.example.com."); err != nil || !ok || !got.Equal(clk.Now().Add(15*time.Second)) {
		t.Fatalf("store.GetCooldown(fqdn) = (%v, %v, %v), want active 15s deadline", got, ok, err)
	}

	// Clear via bare host clears trailing-dot view too.
	b2.RecordSuccessContext(ctx, "api.example.com")
	if _, ok, err := store.GetCooldown(ctx, "api.example.com."); err != nil || ok {
		t.Fatalf("expected trailing-dot host cleared, ok=%v err=%v", ok, err)
	}
}

func TestCooldownStoreSubMillisecondCeilingAndTTL(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	t.Run("sub-ms deadline with non-zero ns now is not dead on arrival", func(t *testing.T) {
		// now = 12:00:00.000400Z; until = +100us = 12:00:00.000500Z -> ceiled to 12:00:00.001Z.
		base := time.Date(2026, 6, 1, 12, 0, 0, 400_000, time.UTC)
		clk := newFakeClock(base)
		store, err := aredis.NewCooldownStore(client, "subms-100us", aredis.WithCooldownClock(clk.Now))
		if err != nil {
			t.Fatalf("NewCooldownStore: %v", err)
		}
		defer store.Close()

		host := "subms.example.com"
		if err := store.SetCooldown(ctx, host, base.Add(100*time.Microsecond)); err != nil {
			t.Fatalf("SetCooldown: %v", err)
		}
		wantUntil := time.Date(2026, 6, 1, 12, 0, 0, 1_000_000, time.UTC)
		got, ok, err := store.GetCooldown(ctx, host)
		if err != nil || !ok || !got.Equal(wantUntil) {
			t.Fatalf("immediate GetCooldown = (%v, %v, %v), want (%v, true, nil)", got, ok, err, wantUntil)
		}

		sum := sha256.Sum256([]byte(host))
		key := store.Prefix() + ":" + hex.EncodeToString(sum[:])
		pttl, err := client.PTTL(ctx, key).Result()
		if err != nil || pttl < time.Millisecond {
			t.Fatalf("PTTL = %v (err=%v), want >= 1ms", pttl, err)
		}

		// HostBreaker integration with sub-ms cooldown and non-zero ns clock.
		b1 := anansi.NewHostBreaker(
			anansi.WithBreakerBase(100*time.Microsecond),
			anansi.WithBreakerMax(time.Second),
			anansi.WithBreakerClock(clk.Now),
			anansi.WithBreakerCooldownStore(store),
		)
		b2 := anansi.NewHostBreaker(
			anansi.WithBreakerBase(100*time.Microsecond),
			anansi.WithBreakerMax(time.Second),
			anansi.WithBreakerClock(clk.Now),
			anansi.WithBreakerCooldownStore(store),
		)
		b1.TripContext(ctx, "breaker-subms.example.com.")
		rem, cooling := b2.CooldownContext(ctx, "breaker-subms.example.com")
		if !cooling || rem <= 0 {
			t.Fatalf("b2.CooldownContext sub-ms = (%v, %v), want active (>0, true)", rem, cooling)
		}
	})

	t.Run("sub-ms crossing millisecond boundary rounds TTL up to 2ms", func(t *testing.T) {
		// now = .000950Z, until = +100us = .001050Z -> ceiledUntil = .002000Z, diff = 1.05ms -> ttlMs = 2ms.
		base := time.Date(2026, 6, 1, 12, 0, 0, 950_000, time.UTC)
		clk := newFakeClock(base)
		store, err := aredis.NewCooldownStore(client, "subms-cross", aredis.WithCooldownClock(clk.Now))
		if err != nil {
			t.Fatalf("NewCooldownStore: %v", err)
		}
		defer store.Close()

		host := "cross.example.com"
		if err := store.SetCooldown(ctx, host, base.Add(100*time.Microsecond)); err != nil {
			t.Fatalf("SetCooldown: %v", err)
		}
		wantUntil := time.Date(2026, 6, 1, 12, 0, 0, 2_000_000, time.UTC)
		got, ok, err := store.GetCooldown(ctx, host)
		if err != nil || !ok || !got.Equal(wantUntil) {
			t.Fatalf("GetCooldown = (%v, %v, %v), want (%v, true, nil)", got, ok, err, wantUntil)
		}
		sum := sha256.Sum256([]byte(host))
		key := store.Prefix() + ":" + hex.EncodeToString(sum[:])
		pttl, err := client.PTTL(ctx, key).Result()
		if err != nil || pttl != 2*time.Millisecond {
			t.Fatalf("PTTL = %v (err=%v), want 2ms", pttl, err)
		}
	})

	t.Run("1.9ms TTL ceils to 2ms and ms-aligned deadline stays unchanged", func(t *testing.T) {
		// Case A: aligned deadline (2.000ms), non-zero ns now (0.100ms) -> diff = 1.9ms -> until stays 2.000ms, PTTL = 2ms.
		nowA := time.Date(2026, 6, 1, 12, 0, 0, 100_000, time.UTC)
		clkA := newFakeClock(nowA)
		storeA, err := aredis.NewCooldownStore(client, "ttl-19ms-a", aredis.WithCooldownClock(clkA.Now))
		if err != nil {
			t.Fatalf("NewCooldownStore: %v", err)
		}
		defer storeA.Close()

		alignedUntil := time.Date(2026, 6, 1, 12, 0, 0, 2_000_000, time.UTC)
		if err := storeA.SetCooldown(ctx, "aligned.example.com", alignedUntil); err != nil {
			t.Fatalf("SetCooldown aligned: %v", err)
		}
		got, ok, err := storeA.GetCooldown(ctx, "aligned.example.com")
		if err != nil || !ok || !got.Equal(alignedUntil) {
			t.Fatalf("aligned GetCooldown = (%v, %v, %v), want (%v, true, nil)", got, ok, err, alignedUntil)
		}
		sumA := sha256.Sum256([]byte("aligned.example.com"))
		keyA := storeA.Prefix() + ":" + hex.EncodeToString(sumA[:])
		if pttl, err := client.PTTL(ctx, keyA).Result(); err != nil || pttl != 2*time.Millisecond {
			t.Fatalf("aligned 1.9ms PTTL = %v (err=%v), want 2ms", pttl, err)
		}

		// Case B: aligned now, unaligned +1.9ms deadline -> ceiled to +2.0ms, PTTL = 2ms.
		nowB := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		clkB := newFakeClock(nowB)
		storeB, err := aredis.NewCooldownStore(client, "ttl-19ms-b", aredis.WithCooldownClock(clkB.Now))
		if err != nil {
			t.Fatalf("NewCooldownStore: %v", err)
		}
		defer storeB.Close()

		if err := storeB.SetCooldown(ctx, "unaligned.example.com", nowB.Add(1900*time.Microsecond)); err != nil {
			t.Fatalf("SetCooldown 1.9ms: %v", err)
		}
		wantB := nowB.Add(2 * time.Millisecond)
		gotB, okB, err := storeB.GetCooldown(ctx, "unaligned.example.com")
		if err != nil || !okB || !gotB.Equal(wantB) {
			t.Fatalf("unaligned 1.9ms GetCooldown = (%v, %v, %v), want (%v, true, nil)", gotB, okB, err, wantB)
		}
		sumB := sha256.Sum256([]byte("unaligned.example.com"))
		keyB := storeB.Prefix() + ":" + hex.EncodeToString(sumB[:])
		if pttl, err := client.PTTL(ctx, keyB).Result(); err != nil || pttl != 2*time.Millisecond {
			t.Fatalf("unaligned 1.9ms PTTL = %v (err=%v), want 2ms", pttl, err)
		}
	})
}

func TestCooldownStoreHealsCorruptValuesAndGuardsLuaArgs(t *testing.T) {
	mr, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	ctx := context.Background()

	store, err := aredis.NewCooldownStore(client, "corrupt", aredis.WithCooldownClock(clk.Now))
	if err != nil {
		t.Fatalf("NewCooldownStore: %v", err)
	}
	defer store.Close()

	corruptValues := []string{
		"nan",
		"NaN",
		"inf",
		"-inf",
		"1e20",
		"12.34",
		"0xff",
		"0x1fffffffffffff",
		"not-a-number",
		"99999999999999999999",
	}

	healedUntil := clk.Now().Add(30 * time.Second)
	for i, bad := range corruptValues {
		host := "corrupt-" + strconv.Itoa(i) + ".example.com"
		sum := sha256.Sum256([]byte(host))
		key := store.Prefix() + ":" + hex.EncodeToString(sum[:])

		if err := mr.Set(key, bad); err != nil {
			t.Fatalf("mr.Set(%q): %v", bad, err)
		}
		// Alternate between persistent key and long TTL key to confirm corrupt TTL is not retained.
		if i%2 == 1 {
			mr.SetTTL(key, time.Hour)
		}

		if got, ok, err := store.GetCooldown(ctx, host); err != nil || ok || !got.IsZero() {
			t.Fatalf("GetCooldown corrupt %q = (%v, %v, %v), want miss", bad, got, ok, err)
		}
		if err := store.SetCooldown(ctx, host, healedUntil); err != nil {
			t.Fatalf("SetCooldown heal %q: %v", bad, err)
		}
		got, ok, err := store.GetCooldown(ctx, host)
		if err != nil || !ok || !got.Equal(healedUntil) {
			t.Fatalf("after heal %q: GetCooldown = (%v, %v, %v), want (%v, true, nil)", bad, got, ok, err, healedUntil)
		}
		pttl, err := client.PTTL(ctx, key).Result()
		if err != nil || pttl <= 0 || pttl > 31*time.Second {
			t.Fatalf("after heal %q: PTTL = %v (err=%v), want (0, 31s]", bad, pttl, err)
		}
	}

	// Verify cooldown_set.lua rejects malformed/non-finite/non-positive ARGV directly.
	commonSrc, err := os.ReadFile("lua/_common.lua")
	if err != nil {
		t.Fatalf("read _common.lua: %v", err)
	}
	setSrc, err := os.ReadFile("lua/cooldown_set.lua")
	if err != nil {
		t.Fatalf("read cooldown_set.lua: %v", err)
	}
	script := goredis.NewScript(string(commonSrc) + "\n" + string(setSrc))

	badArgs := [][3]string{
		{"nan", "1000", "1000"},
		{"inf", "1000", "1000"},
		{"-inf", "1000", "1000"},
		{"0", "1000", "1000"},
		{"-5", "1000", "1000"},
		{"1e20", "1000", "1000"},
		{"12.34", "1000", "1000"},
		{"0xff", "1000", "1000"},
		{"1780315230000", "nan", "1780315200000"},
		{"1780315230000", "inf", "1780315200000"},
		{"1780315230000", "0", "1780315200000"},
		{"1780315230000", "-10", "1780315200000"},
	}
	guardKey := store.Prefix() + ":guard-arg-test"
	for _, tc := range badArgs {
		res, err := script.Run(ctx, client, []string{guardKey}, tc[0], tc[1], tc[2]).Int()
		if err != nil || res != 0 {
			t.Fatalf("lua bad args %v = (%d, %v), want (0, nil)", tc, res, err)
		}
		if mr.Exists(guardKey) {
			t.Fatalf("lua bad args %v unexpectedly created key", tc)
		}
	}
}

func TestCooldownStorePreservesLongerDeadlineOnPersistentAndFiniteTTL(t *testing.T) {
	mr, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	ctx := context.Background()

	store, err := aredis.NewCooldownStore(client, "pttl-preserve", aredis.WithCooldownClock(clk.Now))
	if err != nil {
		t.Fatalf("NewCooldownStore: %v", err)
	}
	defer store.Close()

	// Case 1: Persistent key (PTTL == -1) holding a longer deadline (+120s).
	// A shorter SetCooldown (+10s) MUST NOT expire it after 10s; it should keep
	// the +120s deadline and acquire a finite TTL >= cur - now (~120s).
	hostPersist := "persist.example.com"
	sumPersist := sha256.Sum256([]byte(hostPersist))
	keyPersist := store.Prefix() + ":" + hex.EncodeToString(sumPersist[:])

	d120 := clk.Now().Add(120 * time.Second)
	if err := mr.Set(keyPersist, strconv.FormatInt(d120.UnixMilli(), 10)); err != nil {
		t.Fatalf("mr.Set persistent: %v", err)
	}
	if pttl, err := client.PTTL(ctx, keyPersist).Result(); err != nil || pttl != -1 {
		t.Fatalf("expected persistent key PTTL == -1, got %v (err=%v)", pttl, err)
	}

	if err := store.SetCooldown(ctx, hostPersist, clk.Now().Add(10*time.Second)); err != nil {
		t.Fatalf("SetCooldown shorter on persistent key: %v", err)
	}
	got, ok, err := store.GetCooldown(ctx, hostPersist)
	if err != nil || !ok || !got.Equal(d120) {
		t.Fatalf("persistent key deadline = (%v, %v, %v), want %v", got, ok, err, d120)
	}
	pttl, err := client.PTTL(ctx, keyPersist).Result()
	if err != nil || pttl < 119*time.Second {
		t.Fatalf("persistent key prematurely shortened: PTTL = %v (err=%v), want >= 119s", pttl, err)
	}

	// Advancing 30s (well past the 10s shorter call) must still keep the key alive.
	mr.FastForward(30 * time.Second)
	clk.Advance(30 * time.Second)
	got, ok, err = store.GetCooldown(ctx, hostPersist)
	if err != nil || !ok || !got.Equal(d120) {
		t.Fatalf("after 30s advance, persistent key = (%v, %v, %v), want %v", got, ok, err, d120)
	}

	// Case 2: Finite TTL (PTTL > 0) much longer than shorter SetCooldown TTL.
	hostFinite := "finite.example.com"
	sumFinite := sha256.Sum256([]byte(hostFinite))
	keyFinite := store.Prefix() + ":" + hex.EncodeToString(sumFinite[:])

	d60 := clk.Now().Add(60 * time.Second)
	if err := mr.Set(keyFinite, strconv.FormatInt(d60.UnixMilli(), 10)); err != nil {
		t.Fatalf("mr.Set finite: %v", err)
	}
	mr.SetTTL(keyFinite, 300*time.Second)

	if err := store.SetCooldown(ctx, hostFinite, clk.Now().Add(10*time.Second)); err != nil {
		t.Fatalf("SetCooldown shorter on finite TTL key: %v", err)
	}
	got, ok, err = store.GetCooldown(ctx, hostFinite)
	if err != nil || !ok || !got.Equal(d60) {
		t.Fatalf("finite key deadline = (%v, %v, %v), want %v", got, ok, err, d60)
	}
	if pttl, err := client.PTTL(ctx, keyFinite).Result(); err != nil || pttl < 290*time.Second {
		t.Fatalf("finite key TTL shortened: PTTL = %v (err=%v), want >= 290s", pttl, err)
	}
}
