package redis_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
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

	// Empty/whitespace host is a safe no-op.
	if err := store.SetCooldown(ctx, "   ", clk.Now().Add(time.Minute)); err != nil {
		t.Fatalf("SetCooldown empty host: %v", err)
	}
	if until, ok, err := store.GetCooldown(ctx, ""); err != nil || ok || !until.IsZero() {
		t.Fatalf("GetCooldown empty = (%v, %v, %v), want (zero, false, nil)", until, ok, err)
	}
	if err := store.ClearCooldown(ctx, "\t"); err != nil {
		t.Fatalf("ClearCooldown empty host: %v", err)
	}

	// Miss on absent host.
	if until, ok, err := store.GetCooldown(ctx, "api.example.com"); err != nil || ok || !until.IsZero() {
		t.Fatalf("GetCooldown absent = (%v, %v, %v), want (zero, false, nil)", until, ok, err)
	}

	// Set with non-UTC location + uppercase/whitespace host; verify exact hashed key.
	loc := time.FixedZone("UTC+8", 8*3600)
	deadline := clk.Now().Add(30 * time.Second).In(loc)
	if err := store.SetCooldown(ctx, "  API.Example.COM  ", deadline); err != nil {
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

	got, ok, err := store.GetCooldown(ctx, "api.example.com")
	if err != nil || !ok {
		t.Fatalf("GetCooldown = (%v, %v, %v), want hit", got, ok, err)
	}
	if got.Location() != time.UTC || !got.Equal(deadline.UTC().Truncate(time.Millisecond)) {
		t.Fatalf("GetCooldown = %v (%v), want %v (UTC)", got, got.Location(), deadline.UTC())
	}

	// Clear removes key.
	if err := store.ClearCooldown(ctx, " API.EXAMPLE.COM "); err != nil {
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
