package redis_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
)

// R-01: Cross-shard Frontier.NackBatch (NackRetry) Phase 1 (action==3) MUST reject
// already-expired leases and atomically extend oldShard's inflight lease so PopBatch
// cannot reclaim oldShard during Phase 2 + Phase 3 (zero split-brain duplicates).
func TestR01_CrossShardNackRetryFencingAndLeaseExtension(t *testing.T) {
	client, hook := newHookedMiniRedis(t)
	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	bA, bB := findCrossShardBuckets(t, client, "r01", 8)
	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "r01",
		Shards: 8,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	// 1. Already-expired lease (score <= nowMs, un-reclaimed) MUST return ErrLeaseLost
	// and MUST NOT mutate dstShard!
	reqExp := anansi.NewRequest("https://"+bA+"/exp", anansi.WithBucketKey(bA), anansi.WithFilterRepeat(true))
	if err := f.PushBatch(ctx, []*anansi.Request{reqExp}); err != nil {
		t.Fatalf("PushBatch exp: %v", err)
	}
	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if err != nil || len(leases) != 1 {
		t.Fatalf("PopBatch exp: len=%d err=%v", len(leases), err)
	}

	clk.Advance(5 * time.Second) // exact expiry boundary: score == nowMs
	movedExp := leases[0]
	movedExp.Request = leases[0].Request.CloneForAttempt()
	movedExp.Request.URL = "https://" + bB + "/exp-moved"
	movedExp.Request.BucketKey = bB

	var moveInCalled atomic.Bool
	hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
		name := strings.ToUpper(cmd.Name())
		if (name == "EVALSHA" || name == "EVAL") && len(cmd.Args()) >= 3 {
			if numKeys, ok := cmd.Args()[2].(int); ok && numKeys == 7 {
				moveInCalled.Store(true)
			}
		}
		return next(ctx, cmd)
	})
	err = f.NackBatch(ctx, []anansi.NackDecision{{Lease: movedExp, Action: anansi.NackRetry}})
	hook.SetProcess(nil)
	if !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("expired cross-shard NackRetry = %v, want ErrLeaseLost", err)
	}
	if moveInCalled.Load() {
		t.Fatalf("dstShard move-in MUST NOT execute when oldShard lease already expired")
	}

	// Clean up reqExp via reclaim + ack.
	reclaimed, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if err != nil || len(reclaimed) != 1 || reclaimed[0].ID != reqExp.ID || reclaimed[0].BucketKey != bA {
		t.Fatalf("reclaim reqExp = (%+v, %v), want original on %s", reclaimed, err, bA)
	}
	if err := f.AckBatch(ctx, reclaimed); err != nil {
		t.Fatalf("AckBatch reqExp: %v", err)
	}

	// 2. Expiring lease (1s remaining) moving across shards: advance clock by 10s
	// between Phase 1 and Phase 2 AND concurrently call PopBatch on oldShard!
	// Because Phase 1 atomically extended oldShard's lease by 30s, PopBatch MUST NOT
	// reclaim it and zero split-brain duplicates can be created.
	reqMove := anansi.NewRequest("https://"+bA+"/move", anansi.WithBucketKey(bA), anansi.WithFilterRepeat(true))
	if err := f.PushBatch(ctx, []*anansi.Request{reqMove}); err != nil {
		t.Fatalf("PushBatch move: %v", err)
	}
	leases, err = f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if err != nil || len(leases) != 1 {
		t.Fatalf("PopBatch move: len=%d err=%v", len(leases), err)
	}

	clk.Advance(4 * time.Second) // only 1s remaining on original 5s lease!
	var concurrentPopCount atomic.Int32
	var hookFired atomic.Bool
	hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
		name := strings.ToUpper(cmd.Name())
		// Intercept right BEFORE Phase 2 (frontier_move_in.lua has 7 KEYS).
		if (name == "EVALSHA" || name == "EVAL") && len(cmd.Args()) >= 3 {
			if numKeys, ok := cmd.Args()[2].(int); ok && numKeys == 7 && hookFired.CompareAndSwap(false, true) {
				clk.Advance(10 * time.Second) // well past original 5s TTL, still within 30s move-grace!
				// Concurrent worker tries to PopBatch on oldShard mid-move.
				other, popErr := f.PopBatch(context.Background(), anansi.PopParams{
					Limit:    4,
					LeaseTTL: 5 * time.Second,
					Now:      clk.Now(),
				})
				if popErr == nil {
					concurrentPopCount.Add(int32(len(other)))
				}
			}
		}
		return next(ctx, cmd)
	})

	moved := leases[0]
	moved.Request = leases[0].Request.CloneForAttempt()
	moved.Request.URL = "https://" + bB + "/moved-clean"
	moved.Request.BucketKey = bB
	err = f.NackBatch(ctx, []anansi.NackDecision{{Lease: moved, Action: anansi.NackRetry}})
	hook.SetProcess(nil)
	if err != nil {
		t.Fatalf("cross-shard NackRetry with mid-move clock advance failed: %v", err)
	}
	if concurrentPopCount.Load() != 0 {
		t.Fatalf("split-brain! concurrent PopBatch reclaimed %d leases during cross-shard move", concurrentPopCount.Load())
	}

	stats, err := f.Stats(ctx)
	if err != nil || stats.Ready != 1 || stats.InFlight != 0 {
		t.Fatalf("Stats after clean cross-shard move = (%+v, %v), want Ready=1 InFlight=0", stats, err)
	}
	popped, err := f.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if err != nil || len(popped) != 1 || popped[0].BucketKey != bB || popped[0].Failures != 1 {
		t.Fatalf("popped after move = (%+v, %v), want 1 lease on %s with Failures=1", popped, err, bB)
	}
	if err := f.AckBatch(ctx, popped); err != nil {
		t.Fatalf("AckBatch moved: %v", err)
	}

	// 3. Monotonic extension check: a 60s lease (> 30s moveGraceMs) is NOT shortened by Phase 1.
	reqLong := anansi.NewRequest("https://"+bA+"/long", anansi.WithBucketKey(bA))
	if err := f.PushBatch(ctx, []*anansi.Request{reqLong}); err != nil {
		t.Fatalf("PushBatch long: %v", err)
	}
	leases, err = f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 60 * time.Second, Now: clk.Now()})
	if err != nil || len(leases) != 1 {
		t.Fatalf("PopBatch long: len=%d err=%v", len(leases), err)
	}
	expectedExpMs := float64(clk.Now().Add(60 * time.Second).UnixMilli())

	var failMove atomic.Bool
	hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
		name := strings.ToUpper(cmd.Name())
		if (name == "EVALSHA" || name == "EVAL") && len(cmd.Args()) >= 3 {
			if numKeys, ok := cmd.Args()[2].(int); ok && numKeys == 7 && failMove.CompareAndSwap(false, true) {
				return errors.New("stop after phase 1")
			}
		}
		return next(ctx, cmd)
	})
	longMove := leases[0]
	longMove.Request = leases[0].Request.CloneForAttempt()
	longMove.Request.URL = "https://" + bB + "/long-moved"
	longMove.Request.BucketKey = bB
	_ = f.NackBatch(ctx, []anansi.NackDecision{{Lease: longMove, Action: anansi.NackRetry}})
	hook.SetProcess(nil)

	inflightKeys, _ := client.Keys(ctx, "{anansi:r01:s*}:inflight").Result()
	var gotScore float64
	for _, ik := range inflightKeys {
		if sc, zerr := client.ZScore(ctx, ik, reqLong.ID).Result(); zerr == nil {
			gotScore = sc
		}
	}
	if gotScore < expectedExpMs {
		t.Fatalf("Phase 1 shortened existing 60s lease: score=%.0f < want>=%.0f", gotScore, expectedExpMs)
	}
}

// R-02: AccountPool.Report(NeedRelogin: true) MUST apply exponential failure backoff
// (5s..5m) on ReloginFunc failure AND on expired relogin-lock reclaim after worker crash.
func TestR02_AccountPoolReloginFailureAndCrashBackoff(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	var shouldFail atomic.Bool
	shouldFail.Store(true)
	started := make(chan struct{})
	release := make(chan struct{})
	var blockOnce atomic.Bool

	pool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client:     client,
		Spider:     "r02-acct",
		Clock:      clk.Now,
		ReloginTTL: 10 * time.Second,
		ReloginFunc: func(_ context.Context, acct anansi.Account) (anansi.Account, error) {
			if blockOnce.CompareAndSwap(true, false) {
				close(started)
				<-release
			}
			if shouldFail.Load() {
				return anansi.Account{}, errors.New("idp 500")
			}
			acct.Cookies = []*http.Cookie{{Name: "sid", Value: "fresh"}}
			return acct, nil
		},
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer pool.Close()

	if err := pool.Add(ctx, anansi.Account{ID: "a401", Cookies: []*http.Cookie{{Name: "sid", Value: "dead"}}}); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// 1. Relogin failure #1 -> 5s exponential backoff (NOT immediately re-dispensed!).
	if err := pool.Report(ctx, anansi.AccountOutcome{AccountID: "a401", StatusCode: 401, NeedRelogin: true}); err == nil {
		t.Fatalf("expected relogin error")
	}
	_, err = pool.Acquire(ctx, "example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("broken 401 account re-dispensed immediately after failed relogin! err=%v", err)
	}
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 5*time.Second {
		t.Fatalf("1st relogin failure RetryAfter = (%v, %v), want (5s, true)", wait, ok)
	}

	// 2. Relogin failure #2 -> escalates to 10s backoff; #3 -> 20s backoff.
	if err := pool.Report(ctx, anansi.AccountOutcome{AccountID: "a401", StatusCode: 401, NeedRelogin: true}); err == nil {
		t.Fatalf("expected relogin error #2")
	}
	_, err = pool.Acquire(ctx, "example.com")
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 10*time.Second {
		t.Fatalf("2nd relogin failure RetryAfter = (%v, %v), want (10s, true)", wait, ok)
	}
	if err := pool.Report(ctx, anansi.AccountOutcome{AccountID: "a401", StatusCode: 401, NeedRelogin: true}); err == nil {
		t.Fatalf("expected relogin error #3")
	}
	_, err = pool.Acquire(ctx, "example.com")
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 20*time.Second {
		t.Fatalf("3rd relogin failure RetryAfter = (%v, %v), want (20s, true)", wait, ok)
	}

	// 3. Simulate worker crash mid-relogin: ReloginTTL (10s) expires without finish script.
	// Next Acquire reclaims expired reloginTok and applies backoff (4th fail = 40s) instead of dispensing.
	clk.Advance(25 * time.Second) // clear previous 20s cooldown
	blockOnce.Store(true)
	done := make(chan error, 1)
	go func() {
		done <- pool.Report(ctx, anansi.AccountOutcome{AccountID: "a401", StatusCode: 401, NeedRelogin: true})
	}()
	<-started

	// Advance past ReloginTTL (10s) before worker responds (simulating worker crash).
	clk.Advance(11 * time.Second)
	_, err = pool.Acquire(ctx, "example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("crashed relogin account immediately re-dispensed! err=%v", err)
	}
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 40*time.Second {
		t.Fatalf("crash-reclaimed relogin RetryAfter = (%v, %v), want (40s, true)", wait, ok)
	}
	// Subsequent Acquire 1s later MUST observe persisted cooldown (39s, not re-resetting).
	clk.Advance(1 * time.Second)
	_, err = pool.Acquire(ctx, "example.com")
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 39*time.Second {
		t.Fatalf("persisted crash backoff RetryAfter = (%v, %v), want (39s, true)", wait, ok)
	}

	close(release)
	<-done

	// 4. Successful relogin clears backoff and makes refreshed credentials immediately usable.
	shouldFail.Store(false)
	if err := pool.Report(ctx, anansi.AccountOutcome{AccountID: "a401", NeedRelogin: true}); err != nil {
		t.Fatalf("recovered relogin failed: %v", err)
	}
	lease, err := pool.Acquire(ctx, "example.com")
	if err != nil || len(lease.Account.Cookies) != 1 || lease.Account.Cookies[0].Value != "fresh" {
		t.Fatalf("Acquire after recovered relogin = (%+v, %v)", lease, err)
	}
}

// R-03: AccountPool.Add MUST clear needsRelogin=0 (and stale relogin cooldown/lock)
// when updating an existing account, while preserving banned, daily quota, and host cooldowns.
func TestR03_AccountPoolAddClearsNeedsReloginAndPreservesState(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC))
	ctx := context.Background()

	// 1. Account parked with needsRelogin=1 (ReloginFunc == nil).
	pool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client: client,
		Spider: "r03-norelogin",
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer pool.Close()

	if err := pool.Add(ctx, anansi.Account{
		ID:           "a1",
		MaxDailyUses: 2,
		Cookies:      []*http.Cookie{{Name: "sid", Value: "v1"}},
	}); err != nil {
		t.Fatalf("Add v1: %v", err)
	}

	// Consume 1 of 2 daily uses, release, then set host cooldown on blocked.com and park with NeedRelogin.
	l1, err := pool.Acquire(ctx, "ok.com")
	if err != nil {
		t.Fatalf("Acquire 1: %v", err)
	}
	_ = pool.Release(ctx, l1)
	if err := pool.Report(ctx, anansi.AccountOutcome{
		AccountID:   "a1",
		Host:        "blocked.com",
		Cooldown:    5 * time.Minute,
		NeedRelogin: true,
	}); err != nil {
		t.Fatalf("Report NeedRelogin: %v", err)
	}
	if _, err := pool.Acquire(ctx, "ok.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected parked account to reject Acquire, got %v", err)
	}

	// Rotate credentials via Add -> clears needsRelogin=0 immediately!
	if err := pool.Add(ctx, anansi.Account{
		ID:           "a1",
		MaxDailyUses: 2,
		Cookies:      []*http.Cookie{{Name: "sid", Value: "v2"}},
	}); err != nil {
		t.Fatalf("Add v2: %v", err)
	}

	// Host cooldown on blocked.com MUST remain preserved.
	if _, err := pool.Acquire(ctx, "blocked.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("host cooldown on blocked.com should be preserved, got %v", err)
	}
	// On ok.com, account is immediately usable with v2 (2nd and final daily use).
	l2, err := pool.Acquire(ctx, "ok.com")
	if err != nil || len(l2.Account.Cookies) != 1 || l2.Account.Cookies[0].Value != "v2" {
		t.Fatalf("Acquire after Add v2 = (%+v, %v), want v2", l2, err)
	}
	_ = pool.Release(ctx, l2)
	// Daily quota (2/2) MUST have been preserved across Add!
	if _, err := pool.Acquire(ctx, "ok.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("dailyUsed quota was wiped by Add! Acquire err=%v", err)
	}

	// 2. Banned account MUST remain banned across Add.
	if err := pool.Add(ctx, anansi.Account{ID: "banned-1"}); err != nil {
		t.Fatalf("Add banned-1: %v", err)
	}
	if err := pool.Report(ctx, anansi.AccountOutcome{AccountID: "banned-1", Ban: true}); err != nil {
		t.Fatalf("Ban: %v", err)
	}
	if err := pool.Add(ctx, anansi.Account{ID: "banned-1", Cookies: []*http.Cookie{{Name: "sid", Value: "v2"}}}); err != nil {
		t.Fatalf("Add banned-1 v2: %v", err)
	}
	if _, err := pool.Acquire(ctx, "ok.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("banned account was unbanned by Add! err=%v", err)
	}

	// 3. Add clears stale relogin backoff cooldown after a failed ReloginFunc.
	failPool, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client: client,
		Spider: "r03-failcd",
		Clock:  clk.Now,
		ReloginFunc: func(_ context.Context, _ anansi.Account) (anansi.Account, error) {
			return anansi.Account{}, errors.New("idp down")
		},
	})
	if err != nil {
		t.Fatalf("NewAccountPool failPool: %v", err)
	}
	defer failPool.Close()
	if err := failPool.Add(ctx, anansi.Account{ID: "a2", Cookies: []*http.Cookie{{Name: "sid", Value: "old"}}}); err != nil {
		t.Fatalf("Add a2: %v", err)
	}
	_ = failPool.Report(ctx, anansi.AccountOutcome{AccountID: "a2", NeedRelogin: true})
	if _, err := failPool.Acquire(ctx, "ok.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected backoff after failed relogin, got %v", err)
	}
	if err := failPool.Add(ctx, anansi.Account{ID: "a2", Cookies: []*http.Cookie{{Name: "sid", Value: "manual-v2"}}}); err != nil {
		t.Fatalf("Add manual-v2: %v", err)
	}
	l3, err := failPool.Acquire(ctx, "ok.com")
	if err != nil || len(l3.Account.Cookies) != 1 || l3.Account.Cookies[0].Value != "manual-v2" {
		t.Fatalf("Acquire after manual rotation = (%+v, %v), want manual-v2", l3, err)
	}
}

// R-04: Frontier.PopBatch defers higher WireVersion payloads (never destroying them)
// and surfaces/dead-letters corrupt payloads with ErrCorruptPayload + ErrLeaseLost.
func TestR04_FrontierPopBatchVersionSkewAndCorruptPayloadSurfacing(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	dlq, err := aredis.NewDeadLetterSink(aredis.DeadLetterConfig{Client: client, Spider: "r04-dlq"})
	if err != nil {
		t.Fatalf("NewDeadLetterSink: %v", err)
	}
	defer dlq.Close()

	var corruptEvents []string
	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client:                client,
		Spider:                "r04",
		Shards:                1,
		Clock:                 clk.Now,
		DeadLetterSink:        dlq,
		VersionSkewDeferDelay: 3 * time.Second,
		OnCorruptPayload: func(_ context.Context, reqID, bucketKey string, _ []byte, cause error) {
			corruptEvents = append(corruptEvents, fmt.Sprintf("%s|%s|%v", reqID, bucketKey, cause != nil))
		},
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	// 1. Version-skewed payload (WireVersion = 2 > 1) MUST be deferred, NOT destroyed!
	reqV2 := anansi.NewRequest("https://skew.example/1", anansi.WithBucketKey("skew.example"))
	if err := f.PushBatch(ctx, []*anansi.Request{reqV2}); err != nil {
		t.Fatalf("PushBatch reqV2: %v", err)
	}
	payloadKey := "{anansi:r04:s0}:payload"
	if err := client.HSet(ctx, payloadKey, reqV2.ID, `{"v":2,"p":{"id":"future","url":"https://skew.example/1"}}`).Err(); err != nil {
		t.Fatalf("inject v2 payload: %v", err)
	}

	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if len(leases) != 0 || !errors.Is(err, aredis.ErrUnsupportedWireVersion) {
		t.Fatalf("PopBatch v2 = (%+v, %v), want ErrUnsupportedWireVersion", leases, err)
	}
	if errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("deferred v2 payload must NOT wrap ErrLeaseLost: %v", err)
	}
	// Request MUST still exist in Redis (deferred, Ready==1, InFlight==0), NOT dead-lettered!
	st, err := f.Stats(ctx)
	if err != nil || st.Ready != 1 || st.InFlight != 0 {
		t.Fatalf("v2 request was destroyed! Stats = (%+v, %v)", st, err)
	}
	if len(corruptEvents) != 0 {
		t.Fatalf("OnCorruptPayload must NOT fire for version-skewed payload: %v", corruptEvents)
	}
	// Verify Failures was NOT incremented (Invariant 3): replace with valid v1 after delay and pop.
	validV1, _ := anansi.MarshalWire(reqV2)
	_ = client.HSet(ctx, payloadKey, reqV2.ID, string(validV1)).Err()
	clk.Advance(4 * time.Second)
	poppedV2, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if err != nil || len(poppedV2) != 1 || poppedV2[0].Failures != 0 {
		t.Fatalf("deferred v2 payload after upgrade = (%+v, %v), want Failures=0", poppedV2, err)
	}
	_ = f.AckBatch(ctx, poppedV2)

	// 2. Truly corrupt payload alone -> quarantined, OnCorruptPayload + DeadLetterSink notified,
	// and PopBatch wraps BOTH ErrCorruptPayload and anansi.ErrLeaseLost!
	reqBad := anansi.NewRequest("https://bad.example/1", anansi.WithBucketKey("bad.example"))
	if err := f.PushBatch(ctx, []*anansi.Request{reqBad}); err != nil {
		t.Fatalf("PushBatch reqBad: %v", err)
	}
	if err := client.HSet(ctx, payloadKey, reqBad.ID, `{not-valid-json`).Err(); err != nil {
		t.Fatalf("inject corrupt payload: %v", err)
	}

	leases, err = f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if len(leases) != 0 || !errors.Is(err, aredis.ErrCorruptPayload) || !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("PopBatch corrupt = (%+v, %v), want ErrCorruptPayload + ErrLeaseLost", leases, err)
	}
	if st, _ := f.Stats(ctx); st.Ready != 0 || st.InFlight != 0 {
		t.Fatalf("corrupt payload not cleaned up: %+v", st)
	}
	if len(corruptEvents) != 1 || !strings.HasPrefix(corruptEvents[0], reqBad.ID+"|bad.example|true") {
		t.Fatalf("unexpected OnCorruptPayload events: %v", corruptEvents)
	}
	dlqRecs, err := dlq.ReadBatch(ctx, 10)
	if err != nil || len(dlqRecs) != 1 || dlqRecs[0].ID != reqBad.ID {
		t.Fatalf("DeadLetterSink records = (%+v, %v), want [%s]", dlqRecs, err, reqBad.ID)
	}

	// 3. Corrupt payload alongside healthy sibling -> healthy sibling returned,
	// AND OnCorruptPayload + DeadLetterSink STILL fire for the corrupt entry!
	reqBad2 := anansi.NewRequest("https://mix.example/bad", anansi.WithBucketKey("mix.example"), anansi.WithPriority(1))
	reqGood := anansi.NewRequest("https://mix.example/good", anansi.WithBucketKey("mix.example"), anansi.WithPriority(2))
	if err := f.PushBatch(ctx, []*anansi.Request{reqBad2, reqGood}); err != nil {
		t.Fatalf("PushBatch mix: %v", err)
	}
	_ = client.HSet(ctx, payloadKey, reqBad2.ID, `{"v":0,"p":{}}`).Err()

	leases, err = f.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if !errors.Is(err, aredis.ErrCorruptPayload) || !errors.Is(err, anansi.ErrLeaseLost) || len(leases) != 1 || leases[0].ID != reqGood.ID {
		t.Fatalf("PopBatch mix = (%+v, %v), want [reqGood] + ErrCorruptPayload/ErrLeaseLost", leases, err)
	}
	if len(corruptEvents) != 2 {
		t.Fatalf("expected OnCorruptPayload for sibling corrupt entry, got %v", corruptEvents)
	}
	if dlqLen, _ := dlq.Len(ctx); dlqLen != 2 {
		t.Fatalf("expected 2 DLQ entries, got %d", dlqLen)
	}
}

// R-05: BloomFilter separates :bf:stack vs :bf:<shard> namespaces and pins via HSETNX
// BEFORE BF.RESERVE so concurrent native vs redis_stack or differing configs never collide.
func TestR05_BloomFilterSeparateNamespacesAndPinBeforeReserve(t *testing.T) {
	client, hook := newHookedMiniRedis(t)
	ctx := context.Background()

	// 1. Simulate concurrent Worker A (BloomAuto -> redis_stack) losing HSETNX race
	// to Worker B (BloomNative). Worker A MUST NOT call BF.RESERVE and MUST adopt native
	// cleanly with zero WRONGTYPE collision on {tag}:bf:0.
	var bfReserveCalls atomic.Int32
	var injectOnce atomic.Bool
	hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
		name := strings.ToUpper(cmd.Name())
		if name == "BF.RESERVE" {
			bfReserveCalls.Add(1)
			return nil
		}
		if (name == "EVALSHA" || name == "EVAL") && injectOnce.CompareAndSwap(false, true) {
			// Worker B wins HSETNX for native BEFORE Worker A's HSETNX executes!
			if _, err := aredis.NewBloomFilter(context.Background(), aredis.BloomConfig{
				Client:        client,
				Spider:        "r05-race",
				Mode:          anansi.BloomNative,
				ExpectedItems: 1000,
				FPRate:        0.01,
			}); err != nil {
				return err
			}
		}
		return next(ctx, cmd)
	})

	bfA, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:          client,
		Spider:          "r05-race",
		Mode:            anansi.BloomAuto,
		ExpectedItems:   50000,
		FPRate:          0.001,
		ProbeRedisBloom: func(context.Context) (bool, error) { return true, nil },
	})
	hook.SetProcess(nil)
	if err != nil {
		t.Fatalf("Worker A NewBloomFilter failed after losing race to native: %v", err)
	}
	defer bfA.Close()

	if bfA.Backend() != anansi.BloomNative {
		t.Fatalf("Worker A Backend() = %v, want BloomNative", bfA.Backend())
	}
	if bfReserveCalls.Load() != 0 {
		t.Fatalf("Worker A called BF.RESERVE %d times despite losing HSETNX to native!", bfReserveCalls.Load())
	}
	if err := bfA.AddBatch(ctx, []string{"fp1:ok"}); err != nil {
		t.Fatalf("AddBatch on adopted native failed: %v", err)
	}
	hits, err := bfA.ContainsBatch(ctx, []string{"fp1:ok"})
	if err != nil || len(hits) != 1 || !hits[0] {
		t.Fatalf("ContainsBatch on adopted native = (%v, %v), want [true]", hits, err)
	}

	// 2. Verify RedisStack commands target :bf:stack (never :bf:0).
	var stackKeys []string
	var mu sync.Mutex
	hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
		name := strings.ToUpper(cmd.Name())
		switch name {
		case "BF.RESERVE", "BF.MADD":
			mu.Lock()
			stackKeys = append(stackKeys, fmt.Sprintf("%s:%v", name, cmd.Args()[1]))
			mu.Unlock()
			return nil
		case "BF.MEXISTS":
			mu.Lock()
			stackKeys = append(stackKeys, fmt.Sprintf("%s:%v", name, cmd.Args()[1]))
			mu.Unlock()
			cmd.(*goredis.Cmd).SetVal([]any{int64(1)})
			return nil
		}
		return next(ctx, cmd)
	})

	bfStack, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:          client,
		Spider:          "r05-stack",
		Mode:            anansi.BloomRedisStack,
		ExpectedItems:   10000,
		FPRate:          0.005,
		ProbeRedisBloom: func(context.Context) (bool, error) { return true, nil },
	})
	if err != nil {
		t.Fatalf("NewBloomFilter stack: %v", err)
	}
	defer bfStack.Close()
	if err := bfStack.AddBatch(ctx, []string{"fp1:k"}); err != nil {
		t.Fatalf("AddBatch stack: %v", err)
	}
	if _, err := bfStack.ContainsBatch(ctx, []string{"fp1:k"}); err != nil {
		t.Fatalf("ContainsBatch stack: %v", err)
	}
	hook.SetProcess(nil)

	wantKey := "{anansi:r05-stack:dedup}:bf:stack"
	want := []string{"BF.RESERVE:" + wantKey, "BF.MADD:" + wantKey, "BF.MEXISTS:" + wantKey}
	if len(stackKeys) != len(want) {
		t.Fatalf("stack commands = %v, want %v", stackKeys, want)
	}
	for i := range want {
		if stackKeys[i] != want[i] {
			t.Fatalf("stack command[%d] = %q, want %q", i, stackKeys[i], want[i])
		}
	}
}

// R-06: RateLimiter AIMD precision ("%.17g"), minRate <= maxRate validation,
// and stricterRateRule clamping Adaptive bounds to stricter Rate.
func TestR06_RateLimiterAIMDPrecisionBoundsAndMergeClamp(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	rl, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client:       client,
		Spider:       "r06-rl",
		NoInlineWait: true,
		Clock:        clk.Now,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	defer rl.Close()

	// 1. Sub-5e-7 AIMD rate must NOT truncate to "0.000000" and snap back to ruleRate.
	subMicro := []anansi.RateConstraint{{
		Scope: anansi.ScopeDomain,
		Key:   "slow.example",
		Rule: anansi.RateRule{
			Rate:  1e-6,
			Burst: 1,
			Adaptive: anansi.AdaptiveConfig{
				Enabled:      true,
				MinRate:      1e-9,
				MaxRate:      1e-6,
				Beta:         0.1,
				AdditiveStep: 1e-8,
			},
		},
	}}
	if err := rl.Observe(ctx, anansi.RateFeedback{Constraints: subMicro, StatusCode: 429}); err != nil {
		t.Fatalf("Observe 429 sub-micro: %v", err)
	}
	eff, ok, err := rl.EffectiveRate(ctx, anansi.ScopeDomain, "slow.example")
	if err != nil || !ok || math.Abs(eff-1e-7) > 1e-12 {
		t.Fatalf("EffectiveRate after 429 = (%g, %v, %v), want 1e-7", eff, ok, err)
	}
	// ReservePacing must use 1e-7 (~10,000,000s interval), NOT snap back to 1e-6 (1,000,000s)!
	if dec, err := rl.ReservePacing(ctx, subMicro); err != nil || !dec.Allowed {
		t.Fatalf("initial ReservePacing = (%+v, %v)", dec, err)
	}
	dec2, err := rl.PeekPacing(ctx, subMicro)
	if err != nil || dec2.Allowed {
		t.Fatalf("second PeekPacing should wait, got (%+v, %v)", dec2, err)
	}
	if dec2.Wait < 5_000_000*time.Second {
		t.Fatalf("AIMD snapped back to ruleRate! Wait = %v, want >= 5e6s (at 1e-7 rps)", dec2.Wait)
	}

	// 2. Reject inverted adaptive bounds (MinRate > MaxRate and MinRate > Rate when MaxRate==0).
	invertedRules := []anansi.RateRule{
		{Rate: 10, Burst: 1, Adaptive: anansi.AdaptiveConfig{Enabled: true, MinRate: 20, MaxRate: 10}},
		{Rate: 10, Burst: 1, Adaptive: anansi.AdaptiveConfig{Enabled: true, MinRate: 20, MaxRate: 0}},
	}
	for i, rule := range invertedRules {
		c := []anansi.RateConstraint{{Scope: anansi.ScopeDomain, Key: "inv.example", Rule: rule}}
		if _, err := rl.ReservePacing(ctx, c); err == nil {
			t.Fatalf("case %d: ReservePacing accepted inverted bounds %+v", i, rule)
		}
		if err := rl.Observe(ctx, anansi.RateFeedback{Constraints: c, StatusCode: 429}); err == nil {
			t.Fatalf("case %d: Observe accepted inverted bounds %+v", i, rule)
		}
	}

	// 3. stricterRateRule MUST clamp merged Adaptive bounds to stricter merged Rate (5).
	merged := []anansi.RateConstraint{
		{
			Scope: anansi.ScopeDomain,
			Key:   "merge.example",
			Rule: anansi.RateRule{
				Rate:  100,
				Burst: 10,
				Adaptive: anansi.AdaptiveConfig{
					Enabled:      true,
					MinRate:      20,
					MaxRate:      100,
					AdditiveStep: 10,
					Beta:         0.5,
				},
			},
		},
		{
			Scope: anansi.ScopeDomain,
			Key:   "merge.example",
			Rule: anansi.RateRule{
				Rate:  5,
				Burst: 1,
			},
		},
	}
	if err := rl.Observe(ctx, anansi.RateFeedback{Constraints: merged, StatusCode: 200}); err != nil {
		t.Fatalf("Observe 200 merged: %v", err)
	}
	effMerged, ok, err := rl.EffectiveRate(ctx, anansi.ScopeDomain, "merge.example")
	if err != nil || !ok || effMerged > 5.0+1e-9 {
		t.Fatalf("merged 200 bypassed Rate=5 cap! EffectiveRate = (%v, %v, %v), want <= 5", effMerged, ok, err)
	}
	if err := rl.Observe(ctx, anansi.RateFeedback{Constraints: merged, StatusCode: 429}); err != nil {
		t.Fatalf("Observe 429 merged: %v", err)
	}
	effMerged429, ok, err := rl.EffectiveRate(ctx, anansi.ScopeDomain, "merge.example")
	if err != nil || !ok || effMerged429 > 5.0+1e-9 {
		t.Fatalf("merged 429 bypassed Rate=5 cap! EffectiveRate = (%v, %v, %v), want <= 5", effMerged429, ok, err)
	}
}

// R-07: RedisPolicyProvider supports "account_domain" (ScopeAccountDomain) and validates field names;
// AccountPool.Acquire computes exact WorkHours wait across spring-forward and fall-back DST.
func TestR07_PolicyAccountDomainAndAccountPoolSpringForwardDST(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	// 1. RedisPolicyProvider "account_domain" rule + field validation.
	pp, err := aredis.NewRedisPolicyProvider(ctx, aredis.PolicyProviderConfig{
		Client:        client,
		Spider:        "r07-pol",
		DisablePubSub: true,
	})
	if err != nil {
		t.Fatalf("NewRedisPolicyProvider: %v", err)
	}
	defer pp.Close()

	if err := pp.SetRule(ctx, "unknown_scope", anansi.RateRule{Rate: 1}); err == nil {
		t.Fatalf("SetRule accepted unsupported field name")
	}
	if err := pp.SetRule(ctx, "domain:", anansi.RateRule{Rate: 1}); err == nil {
		t.Fatalf("SetRule accepted empty domain pattern")
	}
	if err := pp.SetRule(ctx, "account_domain", anansi.RateRule{Rate: 2.5, Burst: 3, MaxConcurrency: 1}); err != nil {
		t.Fatalf("SetRule account_domain: %v", err)
	}
	if err := pp.Reload(ctx); err != nil {
		t.Fatalf("Reload: %v", err)
	}

	req := anansi.NewRequest("https://api.shop.example/orders")
	req.SetMeta(anansi.AccountIDMetaKey, "acct-42")
	cs := pp.ResolveConstraints(req, nil, "")
	var found bool
	for _, c := range cs {
		if c.Scope == anansi.ScopeAccountDomain && c.Key == "acct-42@api.shop.example" && c.Rule.Rate == 2.5 && c.Rule.MaxConcurrency == 1 {
			found = true
		}
	}
	if !found {
		t.Fatalf("ScopeAccountDomain constraint missing after Reload: got %+v", cs)
	}

	// 2. AccountPool DST spring-forward: America/New_York 2026-03-08 01:30 EST (06:30 UTC)
	// with WorkHours [9, 17] -> 09:00 EDT is 13:00 UTC => exact elapsed wait is 6h30m (NOT 7h30m!).
	nyLoc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skipf("America/New_York tzdata unavailable: %v", err)
	}
	springStart := time.Date(2026, 3, 8, 6, 30, 0, 0, time.UTC) // 01:30 EST
	if springStart.In(nyLoc).Hour() != 1 || springStart.In(nyLoc).Minute() != 30 {
		t.Fatalf("unexpected local time: %v", springStart.In(nyLoc))
	}
	clk := newFakeClock(springStart)
	ap, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client:   client,
		Spider:   "r07-dst-spring",
		Clock:    clk.Now,
		Location: nyLoc,
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer ap.Close()

	if err := ap.Add(ctx, anansi.Account{ID: "dst-spring", WorkHours: [2]int{9, 17}}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	_, err = ap.Acquire(ctx, "example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected ErrNoAvailableAccount at 01:30 EST, got %v", err)
	}
	wait, ok := anansi.RetryAfter(err)
	if !ok || wait != 6*time.Hour+30*time.Minute {
		t.Fatalf("DST spring-forward RetryAfter = (%v, %v), want (6h30m, true)", wait, ok)
	}

	// Also verify DST fall-back FIRST 01:30 EDT (05:30 UTC) -> 02:00 EST (07:00 UTC) = 1h30m.
	apFall, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client:   client,
		Spider:   "r07-dst-fall1",
		Clock:    func() time.Time { return time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC) },
		Location: nyLoc,
	})
	if err != nil {
		t.Fatalf("NewAccountPool fall1: %v", err)
	}
	defer apFall.Close()
	if err := apFall.Add(ctx, anansi.Account{ID: "dst-fall", WorkHours: [2]int{2, 18}}); err != nil {
		t.Fatalf("Add fall: %v", err)
	}
	_, err = apFall.Acquire(ctx, "example.com")
	if wait, ok := anansi.RetryAfter(err); !ok || wait != 90*time.Minute {
		t.Fatalf("DST fall-back first 01:30 EDT RetryAfter = (%v, %v), want (1h30m, true)", wait, ok)
	}
}

// R-08: Frontier.PushBatchWithCount (Shards > 1) MUST deduplicate duplicate IDs and
// duplicate Fingerprints across shards within the same batch.
func TestR08_FrontierPushBatchCrossShardIntraBatchDedup(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	bA, bB := findCrossShardBuckets(t, client, "r08", 8)
	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "r08",
		Shards: 8,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	// 1. Same explicit ID routed to different shards bA and bB, plus a 3rd distinct request
	// sharing the dropped 2nd request's URL (dropped duplicate must NOT poison seenFPs).
	r1 := anansi.NewRequest("https://site.example/one", anansi.WithBucketKey(bA), anansi.WithFilterRepeat(true))
	r1.ID = "same-id"
	r2 := anansi.NewRequest("https://site.example/two", anansi.WithBucketKey(bB), anansi.WithFilterRepeat(true))
	r2.ID = "same-id"
	r3 := anansi.NewRequest("https://site.example/two", anansi.WithBucketKey(bB), anansi.WithFilterRepeat(true))

	n, err := f.PushBatchWithCount(ctx, []*anansi.Request{r1, r2, r3})
	if err != nil || n != 2 {
		t.Fatalf("PushBatchWithCount cross-shard dup ID = (%d, %v), want (2, nil)", n, err)
	}
	if st, _ := f.Stats(ctx); st.Ready != 2 {
		t.Fatalf("Stats.Ready = %d, want 2", st.Ready)
	}

	// 2. Different IDs sharing identical URL/Fingerprint routed to different shards bA and bB.
	f1 := anansi.NewRequest("https://dup-fp.example/item", anansi.WithBucketKey(bA), anansi.WithFilterRepeat(true))
	f2 := anansi.NewRequest("https://dup-fp.example/item", anansi.WithBucketKey(bB), anansi.WithFilterRepeat(true))
	n, err = f.PushBatchWithCount(ctx, []*anansi.Request{f1, f2})
	if err != nil || n != 1 {
		t.Fatalf("PushBatchWithCount cross-shard dup FP = (%d, %v), want (1, nil)", n, err)
	}
	if st, _ := f.Stats(ctx); st.Ready != 3 {
		t.Fatalf("Stats.Ready = %d, want 3", st.Ready)
	}
}

// R-09: Frontier.Stats MUST exclude expired un-reclaimed leases (score <= nowMs) from
// InFlight and count them as Ready without requiring a PopBatch sweep.
func TestR09_FrontierStatsExcludesExpiredLeasesFromInFlight(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "r09",
		Shards: 4,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	if err := f.PushBatch(ctx, []*anansi.Request{
		anansi.NewRequest("https://a.example/1"),
		anansi.NewRequest("https://b.example/2"),
	}); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}
	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if err != nil || len(leases) != 2 {
		t.Fatalf("PopBatch: len=%d err=%v", len(leases), err)
	}

	// Active leases -> InFlight=2, Ready=0.
	clk.Advance(2 * time.Second)
	st, err := f.Stats(ctx)
	if err != nil || st.InFlight != 2 || st.Ready != 0 {
		t.Fatalf("Stats active = (%+v, %v), want InFlight=2 Ready=0", st, err)
	}

	// Extend only leases[0] by 10s, then advance 3s so leases[1] hits exact expiry boundary (score == nowMs).
	if err := f.ExtendBatch(ctx, []anansi.Lease{leases[0]}, 10*time.Second); err != nil {
		t.Fatalf("ExtendBatch: %v", err)
	}
	clk.Advance(3 * time.Second)
	st, err = f.Stats(ctx)
	if err != nil || st.InFlight != 1 || st.Ready != 1 {
		t.Fatalf("Stats 1 active + 1 expired = (%+v, %v), want InFlight=1 Ready=1", st, err)
	}

	// Advance past leases[0]'s extended TTL (no PopBatch called!) -> InFlight=0, Ready=2.
	clk.Advance(8 * time.Second)
	st, err = f.Stats(ctx)
	if err != nil || st.InFlight != 0 || st.Ready != 2 {
		t.Fatalf("Stats all expired = (%+v, %v), want InFlight=0 Ready=2", st, err)
	}
}

// L2: Multi-shard batch Push/Pop/Ack/Stats benchmark exercising precomputed frontierShardKeys
// and direct []byte payload Redis arguments.
func BenchmarkFrontierMultiShardBatchPushPopAck(b *testing.B) {
	mr := miniredis.RunT(b)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer client.Close()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "bench-l2",
		Shards: 4,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()

	ctx := context.Background()
	const batchSize = 8
	reqs := make([]*anansi.Request, batchSize)

	b.ReportAllocs()
	for iter := 0; b.Loop(); iter++ {
		for j := range batchSize {
			reqs[j] = anansi.NewRequest(
				fmt.Sprintf("https://shard%d.bench.example/item/%d", j, iter*batchSize+j),
				anansi.WithBucketKey(fmt.Sprintf("shard%d.bench.example", j)),
				anansi.WithFilterRepeat(false),
			)
		}
		if _, err := f.PushBatchWithCount(ctx, reqs); err != nil {
			b.Fatal(err)
		}
		leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: batchSize, LeaseTTL: 10 * time.Second})
		if err != nil || len(leases) != batchSize {
			b.Fatalf("PopBatch: len=%d err=%v", len(leases), err)
		}
		if err := f.AckBatch(ctx, leases); err != nil {
			b.Fatal(err)
		}
	}
}
