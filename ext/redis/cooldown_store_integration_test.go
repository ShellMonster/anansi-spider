//go:build integration

package redis_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
)

func TestCooldownStoreIntegrationRealRedis(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client := newRealRedisClient(t)
	store, err := aredis.NewCooldownStore(client, "int-cooldown")
	if err != nil {
		t.Fatalf("NewCooldownStore: %v", err)
	}
	defer store.Close()

	// Round-trip + monotonic update on real Redis Lua engine.
	host := "live.example.com"
	longUntil := time.Now().UTC().Add(30 * time.Second).Truncate(time.Millisecond)
	shortUntil := time.Now().UTC().Add(5 * time.Second).Truncate(time.Millisecond)
	if err := store.SetCooldown(ctx, host, longUntil); err != nil {
		t.Fatalf("SetCooldown long: %v", err)
	}
	if err := store.SetCooldown(ctx, host, shortUntil); err != nil {
		t.Fatalf("SetCooldown short: %v", err)
	}
	got, ok, err := store.GetCooldown(ctx, "  LIVE.EXAMPLE.COM  ")
	if err != nil || !ok || !got.Equal(longUntil) {
		t.Fatalf("monotonic check failed: got=(%v, %v, %v), want %v", got, ok, err, longUntil)
	}

	// ClearCooldown removes key.
	if err := store.ClearCooldown(ctx, host); err != nil {
		t.Fatalf("ClearCooldown: %v", err)
	}
	if got, ok, err := store.GetCooldown(ctx, host); err != nil || ok || !got.IsZero() {
		t.Fatalf("after ClearCooldown: got=(%v, %v, %v), want miss", got, ok, err)
	}

	// Real Redis PX expiry.
	ephemeral := "ephemeral.example.com"
	if err := store.SetCooldown(ctx, ephemeral, time.Now().UTC().Add(150*time.Millisecond)); err != nil {
		t.Fatalf("SetCooldown ephemeral: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, hit, err := store.GetCooldown(ctx, ephemeral)
		if err != nil {
			t.Fatalf("GetCooldown waiting expiry: %v", err)
		}
		if !hit {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if _, hit, err := store.GetCooldown(ctx, ephemeral); err != nil || hit {
		t.Fatalf("expected ephemeral cooldown to expire in live Redis, hit=%v err=%v", hit, err)
	}

	// HostBreaker cross-instance coordination on live Redis.
	b1 := anansi.NewHostBreaker(anansi.WithBreakerBase(10*time.Second), anansi.WithBreakerCooldownStore(store))
	b2 := anansi.NewHostBreaker(anansi.WithBreakerBase(10*time.Second), anansi.WithBreakerCooldownStore(store))
	b1.TripContext(ctx, "shared.example.com")
	if rem, cooling := b2.CooldownContext(ctx, "shared.example.com"); !cooling || rem <= 0 {
		t.Fatalf("expected b2 to observe b1 trip via live Redis, rem=%v cooling=%v", rem, cooling)
	}
	b2.RecordSuccessContext(ctx, "shared.example.com")
	if _, cooling := b1.CooldownContext(ctx, "shared.example.com"); cooling {
		t.Fatal("expected b1 to observe b2 RecordSuccess clear via live Redis")
	}

	// Close fails closed without closing caller's Redis client.
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, _, err := store.GetCooldown(ctx, host); !errors.Is(err, aredis.ErrCooldownStoreClosed) {
		t.Fatalf("GetCooldown after Close = %v, want ErrCooldownStoreClosed", err)
	}
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("caller Redis client closed unexpectedly: %v", err)
	}
}
