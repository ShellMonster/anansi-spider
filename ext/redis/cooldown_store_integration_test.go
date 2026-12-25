//go:build integration

package redis_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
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
	got, ok, err := store.GetCooldown(ctx, "  LIVE.EXAMPLE.COM.  ")
	if err != nil || !ok || !got.Equal(longUntil) {
		t.Fatalf("monotonic check failed: got=(%v, %v, %v), want %v", got, ok, err, longUntil)
	}

	// Persistent key (PTTL == -1) with longer deadline is preserved and acquires finite TTL >= cur-now on real Redis.
	persistHost := "persist-live.example.com"
	persistSum := sha256.Sum256([]byte(persistHost))
	persistKey := store.Prefix() + ":" + hex.EncodeToString(persistSum[:])
	persistUntil := time.Now().UTC().Add(90 * time.Second).Truncate(time.Millisecond)
	if err := client.Set(ctx, persistKey, strconv.FormatInt(persistUntil.UnixMilli(), 10), 0).Err(); err != nil {
		t.Fatalf("seed persistent key: %v", err)
	}
	if err := store.SetCooldown(ctx, persistHost, time.Now().UTC().Add(5*time.Second)); err != nil {
		t.Fatalf("SetCooldown shorter on persistent key: %v", err)
	}
	if got, ok, err := store.GetCooldown(ctx, persistHost+"."); err != nil || !ok || !got.Equal(persistUntil) {
		t.Fatalf("persistent deadline = (%v, %v, %v), want %v", got, ok, err, persistUntil)
	}
	if pttl, err := client.PTTL(ctx, persistKey).Result(); err != nil || pttl < 80*time.Second {
		t.Fatalf("persistent key PTTL = %v (err=%v), want >= 80s", pttl, err)
	}

	// Corrupt values (nan/inf/1e20/hex/text) are healed immediately on real Redis Lua 5.1.
	corruptHost := "corrupt-live.example.com"
	corruptSum := sha256.Sum256([]byte(corruptHost))
	corruptKey := store.Prefix() + ":" + hex.EncodeToString(corruptSum[:])
	for _, bad := range []string{"nan", "inf", "1e20", "0x1fffffffffffff", "not-a-number"} {
		if err := client.Set(ctx, corruptKey, bad, 0).Err(); err != nil {
			t.Fatalf("seed corrupt %q: %v", bad, err)
		}
		healed := time.Now().UTC().Add(20 * time.Second).Truncate(time.Millisecond)
		if err := store.SetCooldown(ctx, corruptHost, healed); err != nil {
			t.Fatalf("SetCooldown heal %q: %v", bad, err)
		}
		if got, ok, err := store.GetCooldown(ctx, corruptHost); err != nil || !ok || !got.Equal(healed) {
			t.Fatalf("heal %q got=(%v, %v, %v), want %v", bad, got, ok, err, healed)
		}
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
