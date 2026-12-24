package redis_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

// auditHook intercepts Redis commands and pipelines for deterministic fault injection
// and race interleaving tests across both miniredis and real redis-server.
type auditHook struct {
	mu           sync.Mutex
	onProcess    func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error
	onPipeline   func(ctx context.Context, cmds []goredis.Cmder, next goredis.ProcessPipelineHook) error
	recordedCmds []string
}

func (h *auditHook) DialHook(next goredis.DialHook) goredis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return next(ctx, network, addr)
	}
}

func (h *auditHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		h.mu.Lock()
		h.recordedCmds = append(h.recordedCmds, strings.ToUpper(cmd.Name()))
		fn := h.onProcess
		h.mu.Unlock()
		if fn != nil {
			return fn(ctx, cmd, next)
		}
		return next(ctx, cmd)
	}
}

func (h *auditHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []goredis.Cmder) error {
		h.mu.Lock()
		fn := h.onPipeline
		h.mu.Unlock()
		if fn != nil {
			return fn(ctx, cmds, next)
		}
		return next(ctx, cmds)
	}
}

func (h *auditHook) SetProcess(fn func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error) {
	h.mu.Lock()
	h.onProcess = fn
	h.mu.Unlock()
}

func (h *auditHook) SetPipeline(fn func(ctx context.Context, cmds []goredis.Cmder, next goredis.ProcessPipelineHook) error) {
	h.mu.Lock()
	h.onPipeline = fn
	h.mu.Unlock()
}

func newHookedMiniRedis(t *testing.T) (*goredis.Client, *auditHook) {
	t.Helper()
	mr, _ := newTestMiniRedis(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	hook := &auditHook{}
	client.AddHook(hook)
	t.Cleanup(func() { _ = client.Close() })
	return client, hook
}

// findCrossShardBuckets finds two distinct bucket keys that hash to different Frontier shards.
func findCrossShardBuckets(t *testing.T, client goredis.UniversalClient, spider string, shards int) (string, string) {
	t.Helper()
	ctx := context.Background()
	f, err := aredis.NewFrontier(aredis.FrontierConfig{Client: client, Spider: spider + "-probe", Shards: shards})
	if err != nil {
		t.Fatalf("NewFrontier probe: %v", err)
	}
	defer f.Close()

	firstBucket := "bucket-0.example"
	if err := f.PushBatch(ctx, []*anansi.Request{anansi.NewRequest("https://bucket-0.example/0", anansi.WithBucketKey(firstBucket))}); err != nil {
		t.Fatalf("probe push 0: %v", err)
	}
	keys0, _ := client.Keys(ctx, "{anansi:"+spider+"-probe:s*}:meta").Result()
	if len(keys0) != 1 {
		t.Fatalf("expected 1 shard meta key, got %v", keys0)
	}
	shard0Key := keys0[0]

	for i := 1; i < 64; i++ {
		cand := fmt.Sprintf("bucket-%d.example", i)
		req := anansi.NewRequest("https://"+cand+"/1", anansi.WithBucketKey(cand))
		if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
			t.Fatalf("probe push %d: %v", i, err)
		}
		keysAll, _ := client.Keys(ctx, "{anansi:"+spider+"-probe:s*}:meta").Result()
		if len(keysAll) > 1 {
			for _, k := range keysAll {
				if k != shard0Key {
					return firstBucket, cand
				}
			}
		}
	}
	t.Fatalf("could not find two cross-shard buckets for shards=%d", shards)
	return "", ""
}

// P0-1: Cross-shard NackRetry must NEVER delete from oldShard before dstShard move-in
// succeeds, and repeated frontier_move_in.lua execution must be idempotent on active_fp.
func TestP0_1_CrossShardNackRetryCrashSafeAndIdempotent(t *testing.T) {
	client, hook := newHookedMiniRedis(t)
	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	bA, bB := findCrossShardBuckets(t, client, "p01", 8)
	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "p01",
		Shards: 8,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	req := anansi.NewRequest("https://"+bA+"/page", anansi.WithBucketKey(bA), anansi.WithFilterRepeat(true))
	if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}
	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if err != nil || len(leases) != 1 {
		t.Fatalf("PopBatch: len=%d err=%v", len(leases), err)
	}

	// 1. Fail Phase 2 (frontier_move_in.lua has 7 KEYS) -> request MUST stay in oldShard inflight!
	var moveInFailed atomic.Bool
	hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
		name := strings.ToUpper(cmd.Name())
		if (name == "EVALSHA" || name == "EVAL") && len(cmd.Args()) >= 3 {
			if numKeys, ok := cmd.Args()[2].(int); ok && numKeys == 7 && moveInFailed.CompareAndSwap(false, true) {
				return errors.New("injected dstShard failure")
			}
		}
		return next(ctx, cmd)
	})

	retryReq := leases[0].Request.CloneForAttempt()
	retryReq.URL = "https://" + bB + "/redirected"
	retryReq.BucketKey = bB
	nackLease := leases[0]
	nackLease.Request = retryReq

	if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: nackLease, Action: anansi.NackRetry}}); err == nil {
		t.Fatalf("expected error from injected dstShard failure, got nil")
	}
	hook.SetProcess(nil)

	// Old shard must still hold the request (zero data loss!), protected by the
	// R-01 Phase 1 move-grace extension (30s) before becoming reclaimable.
	stats, err := f.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats after Phase 2 failure: %v", err)
	}
	if stats.InFlight != 1 || stats.Ready != 0 {
		t.Fatalf("expected request preserved in oldShard inflight, got %+v", stats)
	}

	clk.Advance(6 * time.Second)
	if early, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()}); err != nil || len(early) != 0 {
		t.Fatalf("expected oldShard lease protected by move-grace at +6s, got (%+v, %v)", early, err)
	}

	clk.Advance(25 * time.Second)
	reclaimed, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("reclaim PopBatch: len=%d err=%v", len(reclaimed), err)
	}
	if reclaimed[0].ID != req.ID || reclaimed[0].BucketKey != bA {
		t.Fatalf("unexpected reclaimed lease: %+v", reclaimed[0])
	}

	// 2. Simulate Phase 2 succeeding on dstShard while Phase 3 cleanup fails (crash after move-in),
	// then retry cross-shard NackRetry so frontier_move_in.lua runs TWICE for the same reqID.
	// active_fp MUST remain 1 (idempotent) and drop to 0 on AckBatch!
	var phase3Failed atomic.Bool
	var nackEvalCalls atomic.Int32
	hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
		name := strings.ToUpper(cmd.Name())
		if (name == "EVALSHA" || name == "EVAL") && len(cmd.Args()) >= 3 {
			if numKeys, ok := cmd.Args()[2].(int); ok && numKeys == 8 {
				if nackEvalCalls.Add(1) == 2 && phase3Failed.CompareAndSwap(false, true) {
					return errors.New("injected phase3 oldShard cleanup error")
				}
			}
		}
		return next(ctx, cmd)
	})

	reclaimedRetry := reclaimed[0]
	reclaimedRetry.Request = reclaimed[0].Request.CloneForAttempt()
	reclaimedRetry.Request.URL = "https://" + bB + "/redirected"
	reclaimedRetry.Request.BucketKey = bB
	if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: reclaimedRetry, Action: anansi.NackRetry}}); err == nil {
		t.Fatalf("expected error from injected phase3 cleanup failure, got nil")
	}
	hook.SetProcess(nil)

	// Re-run NackBatch with the same reclaimed lease: Phase 2 runs frontier_move_in.lua a SECOND time
	// while reqID already exists on dstShard; Phase 3 then cleans up oldShard!
	if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: reclaimedRetry, Action: anansi.NackRetry}}); err != nil {
		t.Fatalf("idempotent retry NackBatch failed: %v", err)
	}

	movedLeases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 4, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if err != nil || len(movedLeases) != 1 {
		t.Fatalf("PopBatch after idempotent move-in: len=%d err=%v", len(movedLeases), err)
	}
	if movedLeases[0].BucketKey != bB || movedLeases[0].Request.URL != "https://"+bB+"/redirected" {
		t.Fatalf("unexpected moved lease: %+v", movedLeases[0])
	}
	if err := f.AckBatch(ctx, movedLeases); err != nil {
		t.Fatalf("AckBatch: %v", err)
	}

	// Verify active_fp on ALL shards is completely empty (no double-increment leak!).
	fpKeys, _ := client.Keys(ctx, "{anansi:p01:s*}:active_fp").Result()
	for _, k := range fpKeys {
		n, _ := client.HLen(ctx, k).Result()
		if n != 0 {
			t.Fatalf("leaked active_fp entries in %s: HLEN=%d", k, n)
		}
	}

	// Re-pushing the same redirected URL must succeed (not suppressed by leaked active_fp!).
	pushed, err := f.PushBatchWithCount(ctx, []*anansi.Request{
		anansi.NewRequest("https://"+bB+"/redirected", anansi.WithBucketKey(bB), anansi.WithFilterRepeat(true)),
	})
	if err != nil || pushed != 1 {
		t.Fatalf("re-push after ack: pushed=%d err=%v, want 1", pushed, err)
	}
}

// P0-2: Reject >64 MiB payloads before writing, and handle corrupt/oversized poison pills
// in Frontier.PopBatch and DeadLetterSink.ReadBatch without wedging or burning sibling retries.
func TestP0_2_PayloadCapAndPoisonPillRecovery(t *testing.T) {
	client, hook := newHookedMiniRedis(t)
	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "p02",
		Shards: 2,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	// 1. Oversized (>64 MiB) compressible request body must fail fast BEFORE Redis write.
	oversized := bytes.Repeat([]byte("A"), (64<<20)+1024)
	hugeReq := anansi.NewRequest("https://huge.example/1", anansi.WithBody(oversized))
	if err := f.PushBatch(ctx, []*anansi.Request{hugeReq}); !errors.Is(err, aredis.ErrPayloadTooLarge) {
		t.Fatalf("PushBatch(>64MiB) = %v, want ErrPayloadTooLarge", err)
	}
	if st, _ := f.Stats(ctx); st.Ready != 0 || st.InFlight != 0 {
		t.Fatalf("oversized PushBatch must not write to Redis, got %+v", st)
	}

	// Oversized DeadLetterRecord must also be rejected before writing to Redis Stream.
	dlq, err := aredis.NewDeadLetterSink(aredis.DeadLetterConfig{Client: client, Spider: "p02-dlq"})
	if err != nil {
		t.Fatalf("NewDeadLetterSink: %v", err)
	}
	defer dlq.Close()
	if err := dlq.WriteBatch(ctx, []anansi.DeadLetterRecord{{
		ID:      "huge-dlq",
		Request: hugeReq,
		Reason:  "oversized",
	}}); !errors.Is(err, aredis.ErrPayloadTooLarge) {
		t.Fatalf("DeadLetterSink.WriteBatch(>64MiB) = %v, want ErrPayloadTooLarge", err)
	}

	// 2. Poison-pill payload in Frontier alongside healthy siblings:
	// Push 3 requests into same bucket, then corrupt request #1's payload in Redis with a >64MiB gzip bomb.
	r1 := anansi.NewRequest("https://mix.example/1", anansi.WithBucketKey("mix.example"), anansi.WithPriority(1))
	r2 := anansi.NewRequest("https://mix.example/2", anansi.WithBucketKey("mix.example"), anansi.WithPriority(2))
	r3 := anansi.NewRequest("https://mix.example/3", anansi.WithBucketKey("mix.example"), anansi.WithPriority(3))
	if err := f.PushBatch(ctx, []*anansi.Request{r1, r2, r3}); err != nil {
		t.Fatalf("PushBatch mix: %v", err)
	}

	// Build a compact gzip stream that decompresses to > 64 MiB.
	var gzBuf bytes.Buffer
	gw, _ := gzip.NewWriterLevel(&gzBuf, gzip.BestSpeed)
	chunk := bytes.Repeat([]byte("Z"), 1<<20)
	for range 65 {
		_, _ = gw.Write(chunk)
	}
	_ = gw.Close()

	payloadKeys, _ := client.Keys(ctx, "{anansi:p02:s*}:payload").Result()
	if len(payloadKeys) != 1 {
		t.Fatalf("expected 1 payload key, got %v", payloadKeys)
	}
	if err := client.HSet(ctx, payloadKeys[0], r1.ID, gzBuf.String()).Err(); err != nil {
		t.Fatalf("inject poison payload: %v", err)
	}

	// PopBatch(Limit: 3) must quarantine/dead-letter r1, surface ErrCorruptPayload + ErrLeaseLost,
	// and return healthy r2 & r3 with Failures==0!
	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 3, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if !errors.Is(err, aredis.ErrCorruptPayload) || !errors.Is(err, anansi.ErrLeaseLost) {
		t.Fatalf("PopBatch with sibling poison pill err = %v, want ErrCorruptPayload + ErrLeaseLost", err)
	}
	if len(leases) != 2 {
		t.Fatalf("expected 2 healthy leases, got %d", len(leases))
	}
	for _, l := range leases {
		if l.Failures != 0 || l.Deliveries != 1 {
			t.Fatalf("healthy sibling burned retry budget: %+v", l)
		}
	}
	if err := f.AckBatch(ctx, leases); err != nil {
		t.Fatalf("AckBatch healthy siblings: %v", err)
	}
	// Poison pill must be completely removed from Redis (no infinite reclaim loop!).
	if st, _ := f.Stats(ctx); st.Ready != 0 || st.InFlight != 0 {
		t.Fatalf("poison pill leaked in frontier: %+v", st)
	}

	// 3. Multi-shard partial error in PopBatch must not abandon already-popped healthy leases.
	bA, bB := findCrossShardBuckets(t, client, "p02-part", 4)
	f2, err := aredis.NewFrontier(aredis.FrontierConfig{Client: client, Spider: "p02-part", Shards: 4, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewFrontier f2: %v", err)
	}
	defer f2.Close()
	if err := f2.PushBatch(ctx, []*anansi.Request{
		anansi.NewRequest("https://"+bA+"/1", anansi.WithBucketKey(bA)),
		anansi.NewRequest("https://"+bB+"/1", anansi.WithBucketKey(bB)),
	}); err != nil {
		t.Fatalf("PushBatch f2: %v", err)
	}

	var popCalls atomic.Int32
	// Deterministic check: fail on the next shard pop once we've already popped from a shard.
	hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
		name := strings.ToUpper(cmd.Name())
		if (name == "EVALSHA" || name == "EVAL") && len(cmd.Args()) >= 3 {
			if numKeys, ok := cmd.Args()[2].(int); ok && numKeys == 8 {
				if popCalls.Load() == 1 {
					return errors.New("injected second shard pop error")
				}
				err := next(ctx, cmd)
				if err == nil {
					if c, ok := cmd.(*goredis.Cmd); ok {
						if slice, ok := c.Val().([]any); ok && len(slice) > 0 {
							popCalls.Store(1)
						}
					}
				}
				return err
			}
		}
		return next(ctx, cmd)
	})

	partialLeases, err := f2.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	hook.SetProcess(nil)
	if err != nil || len(partialLeases) != 1 {
		t.Fatalf("expected 1 already-popped lease returned cleanly on later shard error, got len=%d err=%v", len(partialLeases), err)
	}
	if err := f2.AckBatch(ctx, partialLeases); err != nil {
		t.Fatalf("AckBatch partial lease: %v", err)
	}

	// 4. DeadLetterSink.ReadBatch must skip corrupt/oversized stream entries instead of wedging.
	if err := client.XAdd(ctx, &goredis.XAddArgs{
		Stream: dlq.Key(),
		Values: map[string]any{"w": "not-valid-wire-json"},
	}).Err(); err != nil {
		t.Fatalf("inject corrupt DLQ entry: %v", err)
	}
	if err := client.XAdd(ctx, &goredis.XAddArgs{
		Stream: dlq.Key(),
		Values: map[string]any{"w": gzBuf.String()},
	}).Err(); err != nil {
		t.Fatalf("inject oversized gzip DLQ entry: %v", err)
	}
	if err := dlq.WriteBatch(ctx, []anansi.DeadLetterRecord{
		{ID: "good-1", Reason: "404", Request: anansi.NewRequest("https://ok.example/1")},
		{ID: "good-2", Reason: "500", Request: anansi.NewRequest("https://ok.example/2")},
	}); err != nil {
		t.Fatalf("WriteBatch healthy DLQ records: %v", err)
	}

	one, err := dlq.ReadBatch(ctx, 1)
	if err != nil || len(one) != 1 || one[0].ID != "good-1" {
		t.Fatalf("ReadBatch(limit=1) across poison entries = (%+v, %v), want [good-1]", one, err)
	}
	all, err := dlq.ReadBatch(ctx, 0)
	if err != nil || len(all) != 2 || all[0].ID != "good-1" || all[1].ID != "good-2" {
		t.Fatalf("ReadBatch(all) across poison entries = (%+v, %v), want [good-1, good-2]", all, err)
	}
}

// P1-5: 64-bit exact Frontier priority ordering & non-wrapping FIFO past 2^53 and 1e9 seq.
func TestP1_5_FrontierExact64BitPriorityAndNonWrappingFIFO(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "p15",
		Shards: 1,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	// Seed enq_seq right before 1,000,000,000 to verify zero wrap-around at 1e9.
	if err := client.Set(ctx, "{anansi:p15:s0}:enq_seq", "999999999", 0).Err(); err != nil {
		t.Fatalf("seed enq_seq: %v", err)
	}

	reqs := []*anansi.Request{
		anansi.NewRequest("https://p.example/max", anansi.WithID("id-max"), anansi.WithBucketKey("p.example"), anansi.WithPriority(math.MaxInt64)),
		anansi.NewRequest("https://p.example/ns-hi", anansi.WithID("a-ns-hi"), anansi.WithBucketKey("p.example"), anansi.WithPriority(1750000000000000100)),
		anansi.NewRequest("https://p.example/ns-lo", anansi.WithID("z-ns-lo"), anansi.WithBucketKey("p.example"), anansi.WithPriority(1750000000000000001)),
		anansi.NewRequest("https://p.example/20m-1", anansi.WithID("z-first"), anansi.WithBucketKey("p.example"), anansi.WithPriority(20_000_000)),
		anansi.NewRequest("https://p.example/20m-2", anansi.WithID("a-second"), anansi.WithBucketKey("p.example"), anansi.WithPriority(20_000_000)),
		anansi.NewRequest("https://p.example/neg", anansi.WithID("id-neg"), anansi.WithBucketKey("p.example"), anansi.WithPriority(-1)),
		anansi.NewRequest("https://p.example/min", anansi.WithID("id-min"), anansi.WithBucketKey("p.example"), anansi.WithPriority(math.MinInt64)),
	}
	if err := f.PushBatch(ctx, reqs); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}

	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: len(reqs), LeaseTTL: 10 * time.Second, Now: clk.Now()})
	if err != nil || len(leases) != len(reqs) {
		t.Fatalf("PopBatch: len=%d err=%v", len(leases), err)
	}

	gotIDs := make([]string, len(leases))
	for i, l := range leases {
		gotIDs[i] = l.ID
	}
	wantIDs := []string{"id-min", "id-neg", "z-first", "a-second", "z-ns-lo", "a-ns-hi", "id-max"}
	if fmt.Sprint(gotIDs) != fmt.Sprint(wantIDs) {
		t.Fatalf("pop order = %v, want %v", gotIDs, wantIDs)
	}

	// Verify NackDefer preserves exact 64-bit priority ordering.
	if err := f.NackBatch(ctx, []anansi.NackDecision{
		{Lease: leases[5], Action: anansi.NackDefer}, // a-ns-hi (1750000000000000100)
		{Lease: leases[4], Action: anansi.NackDefer}, // z-ns-lo (1750000000000000001)
	}); err != nil {
		t.Fatalf("NackDefer: %v", err)
	}
	repop, err := f.PopBatch(ctx, anansi.PopParams{Limit: 2, LeaseTTL: 10 * time.Second, Now: clk.Now()})
	if err != nil || len(repop) != 2 || repop[0].ID != "z-ns-lo" || repop[1].ID != "a-ns-hi" {
		t.Fatalf("order after NackDefer = %v err=%v, want [z-ns-lo a-ns-hi]", repop, err)
	}
}

// P1-6: Composite Hash fields in AccountPool & ProxyPool must be immune to '|' / ':' injection.
func TestP1_6_CompositeFieldDelimiterIsolation(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC))
	ctx := context.Background()

	// 1. AccountPool isolation with '|' in IDs and Hosts.
	ap, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client: client,
		Spider: "p16-acct",
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer ap.Close()

	if err := ap.Add(ctx,
		anansi.Account{ID: "brand"},
		anansi.Account{ID: "brand|vip"},
		anansi.Account{ID: "user"},
		anansi.Account{ID: "user|a"},
	); err != nil {
		t.Fatalf("Add accounts: %v", err)
	}
	// Cool down ("brand|vip", "shop.com") and ("user", "a|b.com").
	if err := ap.Report(ctx, anansi.AccountOutcome{AccountID: "brand|vip", Host: "shop.com", Cooldown: 10 * time.Minute}); err != nil {
		t.Fatalf("Report brand|vip: %v", err)
	}
	if err := ap.Report(ctx, anansi.AccountOutcome{AccountID: "user", Host: "a|b.com", Cooldown: 10 * time.Minute}); err != nil {
		t.Fatalf("Report user: %v", err)
	}
	// Removing "brand" MUST NOT wipe "brand|vip"'s cooldown!
	if err := ap.Remove(ctx, "brand"); err != nil {
		t.Fatalf("Remove brand: %v", err)
	}
	if err := ap.Remove(ctx, "user"); err != nil {
		t.Fatalf("Remove user: %v", err)
	}
	if err := ap.Remove(ctx, "user|a"); err != nil {
		t.Fatalf("Remove user|a: %v", err)
	}
	// Only "brand|vip" remains, and it MUST still be cooled down on "shop.com"!
	if _, err := ap.Acquire(ctx, "shop.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("brand|vip cooldown was wiped by Remove(brand)! Acquire err=%v", err)
	}

	// Verify ("user", "a|b.com") and ("user|a", "b.com") never collide.
	if err := ap.Remove(ctx, "brand|vip"); err != nil {
		t.Fatalf("Remove brand|vip: %v", err)
	}
	if err := ap.Add(ctx, anansi.Account{ID: "user|a"}); err != nil {
		t.Fatalf("Re-add user|a: %v", err)
	}
	if err := ap.Report(ctx, anansi.AccountOutcome{AccountID: "user", Host: "a|b.com", Cooldown: 10 * time.Minute}); err != nil {
		t.Fatalf("Report missing user: %v", err)
	}
	lease, err := ap.Acquire(ctx, "b.com")
	if err != nil || lease.Account.ID != "user|a" {
		t.Fatalf("expected user|a acquirable on b.com, got (%+v, %v)", lease, err)
	}
	_ = ap.Release(ctx, lease)

	// 2. ProxyPool isolation with '|' in ProxyID and Host.
	pp, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         client,
		Spider:         "p16-proxy",
		DisableRefresh: true,
		MaxFailedTimes: 5,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewProxyPool: %v", err)
	}
	defer pp.Close()

	if err := pp.Add(ctx,
		anansi.ProxyEndpoint{ID: "px", URL: "http://10.0.0.1:8080"},
		anansi.ProxyEndpoint{ID: "px|vip", URL: "http://10.0.0.2:8080"},
	); err != nil {
		t.Fatalf("Add proxies: %v", err)
	}
	pp.Report(ctx, anansi.ProxyOutcome{ProxyID: "px|vip", Host: "foo|bar.com", Success: false, Cooldown: 10 * time.Minute})
	pp.Report(ctx, anansi.ProxyOutcome{ProxyID: "px", Host: "foo|bar.com", Success: false, Cooldown: 10 * time.Minute})

	// RefreshSnapshot + prune MUST preserve both cooldowns for host containing '|'.
	if err := pp.RefreshSnapshot(ctx); err != nil {
		t.Fatalf("RefreshSnapshot: %v", err)
	}
	cands, err := pp.SampleCandidates(ctx, "foo|bar.com", 5)
	if err != nil || len(cands) != 0 {
		t.Fatalf("expected both proxies cooled down on foo|bar.com after refresh, got %+v err=%v", cands, err)
	}

	// Removing "px" must NOT remove "px|vip"'s host cooldown!
	if err := pp.Remove(ctx, "px"); err != nil {
		t.Fatalf("Remove px: %v", err)
	}
	cands, err = pp.SampleCandidates(ctx, "foo|bar.com", 5)
	if err != nil || len(cands) != 0 {
		t.Fatalf("px|vip cooldown on foo|bar.com was wiped by Remove(px): got %+v err=%v", cands, err)
	}
	candsOther, err := pp.SampleCandidates(ctx, "other.com", 5)
	if err != nil || len(candsOther) != 1 || candsOther[0].ID != "px|vip" {
		t.Fatalf("expected px|vip eligible on other.com, got %+v err=%v", candsOther, err)
	}
}

// P1-7: Stalled ReloginFunc whose reloginUntilMs expired must NOT clobber fresh credentials or cooldowns.
func TestP1_7_AccountReloginExpiryPreventsStaleOverwrite(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC))
	ctx := context.Background()

	started := make(chan struct{})
	proceed := make(chan struct{})

	ap, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client:     client,
		Spider:     "p17-relogin",
		Clock:      clk.Now,
		ReloginTTL: 10 * time.Second,
		ReloginFunc: func(_ context.Context, acct anansi.Account) (anansi.Account, error) {
			close(started)
			<-proceed
			acct.Cookies = []*http.Cookie{{Name: "sid", Value: "stale-v1"}}
			return acct, nil
		},
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer ap.Close()

	if err := ap.Add(ctx, anansi.Account{
		ID:      "a1",
		Cookies: []*http.Cookie{{Name: "sid", Value: "v1"}},
	}); err != nil {
		t.Fatalf("Add v1: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- ap.Report(ctx, anansi.AccountOutcome{AccountID: "a1", NeedRelogin: true})
	}()
	<-started

	// Advance past ReloginTTL (10s), operator rotates credentials to v2 and sets host cooldown.
	clk.Advance(15 * time.Second)
	if err := ap.Add(ctx, anansi.Account{
		ID:      "a1",
		Cookies: []*http.Cookie{{Name: "sid", Value: "fresh-v2"}},
	}); err != nil {
		t.Fatalf("Add v2: %v", err)
	}
	if err := ap.Report(ctx, anansi.AccountOutcome{AccountID: "a1", Host: "shop.com", Cooldown: 5 * time.Minute}); err != nil {
		t.Fatalf("Report cooldown: %v", err)
	}

	// Unblock stalled Worker 1 -> account_relogin_finish.lua MUST reject expired relogin lease!
	close(proceed)
	if err := <-done; err != nil {
		t.Fatalf("stalled Report returned unexpected error: %v", err)
	}

	// Host cooldown on shop.com MUST still be intact!
	if _, err := ap.Acquire(ctx, "shop.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expired relogin wiped shop.com cooldown! Acquire err=%v", err)
	}
	// On another host, fresh-v2 credentials MUST be preserved (not clobbered by stale-v1)!
	lease, err := ap.Acquire(ctx, "other.com")
	if err != nil {
		t.Fatalf("Acquire other.com: %v", err)
	}
	if len(lease.Account.Cookies) != 1 || lease.Account.Cookies[0].Value != "fresh-v2" {
		t.Fatalf("fresh-v2 credentials clobbered: got %+v", lease.Account.Cookies)
	}
}

// P1-8: Concurrent RefreshSnapshot vs Report must NEVER resurrect evicted or cooled-down proxies.
func TestP1_8_ProxyPoolRefreshVsReportNoResurrection(t *testing.T) {
	client, hook := newHookedMiniRedis(t)
	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	pp, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         client,
		Spider:         "p18-race",
		DisableRefresh: true,
		MaxFailedTimes: 1,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewProxyPool: %v", err)
	}
	defer pp.Close()

	if err := pp.Add(ctx,
		anansi.ProxyEndpoint{ID: "p1", URL: "http://10.0.0.1:8080"},
		anansi.ProxyEndpoint{ID: "p2", URL: "http://10.0.0.2:8080"},
	); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// Pause RefreshSnapshot right AFTER its 4x HGETALL pipeline completes in Redis,
	// while Report evicts p1 and cools down p2 concurrently!
	fetched := make(chan struct{})
	resume := make(chan struct{})
	var paused atomic.Bool
	hook.SetPipeline(func(ctx context.Context, cmds []goredis.Cmder, next goredis.ProcessPipelineHook) error {
		err := next(ctx, cmds)
		if len(cmds) == 4 && strings.EqualFold(cmds[0].Name(), "hgetall") && paused.CompareAndSwap(false, true) {
			close(fetched)
			<-resume
		}
		return err
	})

	refreshDone := make(chan error, 1)
	go func() {
		refreshDone <- pp.RefreshSnapshot(ctx)
	}()
	<-fetched

	// While stale RefreshSnapshot is paused, evict p1 (MaxFailedTimes=1) and cool down p2.
	pp.Report(ctx, anansi.ProxyOutcome{ProxyID: "p1", Host: "target.com", Success: false})
	pp.Report(ctx, anansi.ProxyOutcome{ProxyID: "p2", Host: "target.com", Success: true, Cooldown: 10 * time.Minute})

	// Resume stale RefreshSnapshot -> it must replay the concurrent eviction & cooldown!
	close(resume)
	if err := <-refreshDone; err != nil {
		t.Fatalf("RefreshSnapshot: %v", err)
	}
	hook.SetPipeline(nil)

	if pp.Len() != 1 {
		t.Fatalf("evicted proxy p1 was resurrected! Len()=%d want 1", pp.Len())
	}
	cands, err := pp.SampleCandidates(ctx, "target.com", 5)
	if err != nil || len(cands) != 0 {
		t.Fatalf("evicted/cooled proxies resurrected on target.com: got %+v err=%v", cands, err)
	}
	otherCands, err := pp.SampleCandidates(ctx, "other.com", 5)
	if err != nil || len(otherCands) != 1 || otherCands[0].ID != "p2" {
		t.Fatalf("expected only p2 on other.com, got %+v err=%v", otherCands, err)
	}

	// Concurrent -race stress test mixing RefreshSnapshot, Report, Add, Remove, SampleCandidates.
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 25 {
				pid := fmt.Sprintf("stress-%d-%d", id, j%3)
				_ = pp.Add(ctx, anansi.ProxyEndpoint{ID: pid, URL: "http://10.0.1.1:8080"})
				pp.Report(ctx, anansi.ProxyOutcome{ProxyID: pid, Host: "stress.com", Success: j%2 == 0, Cooldown: time.Minute})
				_, _ = pp.SampleCandidates(ctx, "stress.com", 3)
				_ = pp.RefreshSnapshot(ctx)
				if j%5 == 0 {
					_ = pp.Remove(ctx, pid)
				}
			}
		}(i)
	}
	wg.Wait()
}

// P1-9: BloomFilter rejects NaN/Inf/out-of-range FPRate & ExpectedItems, and executes
// BF.RESERVE before pinning :dedup:meta (and inside adoptPinnedMeta) to prevent capacity=100 races.
func TestP1_9_BloomFilterValidationAndRedisStackReserveOrder(t *testing.T) {
	client, hook := newHookedMiniRedis(t)
	ctx := context.Background()

	// 1. Invalid FPRate and ExpectedItems must fail fast without pinning :dedup:meta.
	invalidCases := []struct {
		name     string
		expected uint64
		fpRate   float64
	}{
		{"nan", 1000, math.NaN()},
		{"pos_inf", 1000, math.Inf(1)},
		{"neg_inf", 1000, math.Inf(-1)},
		{"negative_fp", 1000, -0.01},
		{"ge_one_fp", 1000, 1.0},
		{"gt_one_fp", 1000, 1.5},
		{"huge_expected", math.MaxUint64, 0.001},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			spider := "p19-" + tc.name
			if _, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
				Client:        client,
				Spider:        spider,
				Mode:          anansi.BloomNative,
				ExpectedItems: tc.expected,
				FPRate:        tc.fpRate,
			}); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			n, _ := client.HLen(ctx, "{anansi:"+spider+":dedup}:meta").Result()
			if n != 0 {
				t.Fatalf("invalid config pinned :dedup:meta (HLEN=%d)", n)
			}
		})
	}

	// 2. Mock RedisBloom commands via hook to verify :dedup:meta pin (HSETNX) runs BEFORE
	// BF.RESERVE (R-05) on dedicated :bf:stack key, and adoptPinnedMeta ALSO calls BF.RESERVE
	// with the pinned (fp_rate, expected_items) before returning.
	var mu sync.Mutex
	var events []string
	var reserved bool
	hook.SetProcess(func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
		name := strings.ToUpper(cmd.Name())
		switch name {
		case "BF.RESERVE":
			mu.Lock()
			events = append(events, fmt.Sprintf("BF.RESERVE:%v:%v:%v", cmd.Args()[1], cmd.Args()[2], cmd.Args()[3]))
			already := reserved
			reserved = true
			mu.Unlock()
			if already {
				return errors.New("ERR item exists")
			}
			return nil
		case "EVALSHA", "EVAL":
			mu.Lock()
			events = append(events, "PIN_META")
			mu.Unlock()
		}
		return next(ctx, cmd)
	})

	bf1, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:          client,
		Spider:          "p19-stack",
		Mode:            anansi.BloomRedisStack,
		ExpectedItems:   50000,
		FPRate:          0.002,
		ProbeRedisBloom: func(context.Context) (bool, error) { return true, nil },
	})
	if err != nil {
		t.Fatalf("NewBloomFilter redis_stack: %v", err)
	}
	defer bf1.Close()

	mu.Lock()
	gotEvents := append([]string(nil), events...)
	events = nil
	reserved = false // simulate crash after meta pin / cold key before Worker 2 adopts
	mu.Unlock()

	wantReserve := "BF.RESERVE:{anansi:p19-stack:dedup}:bf:stack:0.002:50000"
	if len(gotEvents) < 2 || gotEvents[0] != "PIN_META" || gotEvents[len(gotEvents)-1] != wantReserve {
		t.Fatalf("expected PIN_META before %s, got %v", wantReserve, gotEvents)
	}

	// Worker 2 adopts pinned meta -> MUST call BF.RESERVE with pinned (0.002, 50000), ignoring local config.
	bf2, err := aredis.NewBloomFilter(ctx, aredis.BloomConfig{
		Client:          client,
		Spider:          "p19-stack",
		Mode:            anansi.BloomAuto,
		ExpectedItems:   100,
		FPRate:          0.05,
		ProbeRedisBloom: func(context.Context) (bool, error) { return true, nil },
	})
	if err != nil {
		t.Fatalf("NewBloomFilter adoptPinnedMeta: %v", err)
	}
	defer bf2.Close()

	mu.Lock()
	adoptEvents := append([]string(nil), events...)
	mu.Unlock()
	if len(adoptEvents) != 1 || adoptEvents[0] != wantReserve {
		t.Fatalf("adoptPinnedMeta must call BF.RESERVE with pinned params, got %v", adoptEvents)
	}
}

// P2-3: RateLimiter & RedisPolicyProvider reject NaN/Inf/negative rates and cap PEXPIRE on ultra-small rates.
func TestP2_3_RateLimiterNaNRejectionAndPexpireCap(t *testing.T) {
	_, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	rl, err := aredis.NewRateLimiter(aredis.RateLimiterConfig{
		Client: client,
		Spider: "p23-rl",
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}
	defer rl.Close()

	badRules := []anansi.RateRule{
		{Rate: math.NaN(), Burst: 1},
		{Rate: math.Inf(1), Burst: 1},
		{Rate: math.Inf(-1), Burst: 1},
		{Rate: -5, Burst: 1},
		{Rate: 10, Adaptive: anansi.AdaptiveConfig{Enabled: true, MinRate: math.NaN()}},
		{Rate: 10, Adaptive: anansi.AdaptiveConfig{Enabled: true, Beta: math.Inf(1)}},
	}
	for i, rule := range badRules {
		c := []anansi.RateConstraint{{Scope: anansi.ScopeDomain, Key: "bad.com", Rule: rule}}
		if _, err := rl.ReservePacing(ctx, c); err == nil {
			t.Fatalf("case %d: ReservePacing accepted invalid rule %+v", i, rule)
		}
		if _, err := rl.PeekPacing(ctx, c); err == nil {
			t.Fatalf("case %d: PeekPacing accepted invalid rule %+v", i, rule)
		}
		if err := rl.Observe(ctx, anansi.RateFeedback{Constraints: c, StatusCode: 429}); err == nil {
			t.Fatalf("case %d: Observe accepted invalid rule %+v", i, rule)
		}
	}

	// PolicyProvider SetRule and Reload must reject invalid rates.
	pp, err := aredis.NewRedisPolicyProvider(ctx, aredis.PolicyProviderConfig{
		Client:        client,
		Spider:        "p23-pol",
		DisablePubSub: true,
	})
	if err != nil {
		t.Fatalf("NewRedisPolicyProvider: %v", err)
	}
	defer pp.Close()
	if err := pp.SetRule(ctx, "default", anansi.RateRule{Rate: math.NaN()}); err == nil {
		t.Fatalf("SetRule accepted NaN rate")
	}
	if err := pp.SetRule(ctx, "default", anansi.RateRule{Rate: -1}); err == nil {
		t.Fatalf("SetRule accepted negative rate")
	}
	if err := client.HSet(ctx, pp.RulesKey(), "default", `{"rate":-2,"burst":1}`).Err(); err != nil {
		t.Fatalf("HSet negative plain rule: %v", err)
	}
	if err := pp.Reload(ctx); err == nil {
		t.Fatalf("Reload accepted negative plain JSON rate")
	}

	// Ultra-small positive Rate (1e-16) must NOT overflow Redis PEXPIRE.
	tiny := []anansi.RateConstraint{{
		Scope: anansi.ScopeDomain,
		Key:   "tiny.example",
		Rule:  anansi.RateRule{Rate: 1e-16, Burst: 1},
	}}
	dec, err := rl.ReservePacing(ctx, tiny)
	if err != nil || !dec.Allowed {
		t.Fatalf("ReservePacing(1e-16) = (%+v, %v), want allowed", dec, err)
	}
	if err := rl.Observe(ctx, anansi.RateFeedback{
		Constraints: tiny,
		StatusCode:  429,
		RetryAfter:  5 * time.Second,
	}); err != nil {
		t.Fatalf("Observe(1e-16) failed: %v", err)
	}
	ttl, err := client.PTTL(ctx, "{anansi:p23-rl:rl}:gcra:domain:tiny.example").Result()
	if err != nil {
		t.Fatalf("PTTL: %v", err)
	}
	if ttl <= 0 || ttl > 365*24*time.Hour {
		t.Fatalf("unexpected PTTL for tiny rate: %v (want in (0, 365d])", ttl)
	}
}

// P3-1: Spider names containing '{' or '}' must be escaped so Redis Cluster hash tags never collapse shards.
func TestP3_1_NormalizeSpiderEscapesHashTagBraces(t *testing.T) {
	_, client := newTestMiniRedis(t)
	ctx := context.Background()

	f1, err := aredis.NewFrontier(aredis.FrontierConfig{Client: client, Spider: "tenant}prod{1", Shards: 4})
	if err != nil {
		t.Fatalf("NewFrontier f1: %v", err)
	}
	defer f1.Close()

	f2, err := aredis.NewFrontier(aredis.FrontierConfig{Client: client, Spider: "tenant_prod_1", Shards: 4})
	if err != nil {
		t.Fatalf("NewFrontier f2: %v", err)
	}
	defer f2.Close()

	for i := range 16 {
		bk := fmt.Sprintf("b%d.example", i)
		_ = f1.PushBatch(ctx, []*anansi.Request{anansi.NewRequest("https://"+bk+"/1", anansi.WithBucketKey(bk))})
	}
	_ = f2.PushBatch(ctx, []*anansi.Request{anansi.NewRequest("https://b0.example/1", anansi.WithBucketKey("b0.example"))})

	keys, err := client.Keys(ctx, "*:meta").Result()
	if err != nil || len(keys) < 2 {
		t.Fatalf("expected multiple shard meta keys, got %v err=%v", keys, err)
	}
	for _, k := range keys {
		openIdx := strings.IndexByte(k, '{')
		closeIdx := strings.IndexByte(k, '}')
		if openIdx != 0 || closeIdx < 0 {
			t.Fatalf("key %q missing leading hash tag", k)
		}
		tag := k[1:closeIdx]
		if strings.ContainsAny(tag, "{}") {
			t.Fatalf("hash tag %q in key %q contains unescaped braces", tag, k)
		}
		// Must include the shard suffix inside the hash tag (never truncated at spider's '}').
		if !strings.Contains(tag, ":s") {
			t.Fatalf("hash tag %q in key %q collapsed shard suffix!", tag, k)
		}
	}
}

// P3-2: DST fall-back repeated hour must compute exact remaining wait instead of 1ms busy-poll.
func TestP3_2_AccountPoolDSTFallbackWorkHoursWait(t *testing.T) {
	_, client := newTestMiniRedis(t)
	nyLoc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skipf("America/New_York tzdata unavailable: %v", err)
	}
	// 2026-11-01 is US DST fall-back day: 01:00-02:00 occurs twice (EDT UTC-4, then EST UTC-5).
	// 06:30 UTC is the SECOND 01:30 (01:30 EST), 30 minutes before 02:00 EST.
	second0130 := time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC)
	if second0130.In(nyLoc).Hour() != 1 || second0130.In(nyLoc).Minute() != 30 {
		t.Fatalf("unexpected local time for DST test: %v", second0130.In(nyLoc))
	}

	clk := newFakeClock(second0130)
	ctx := context.Background()

	ap, err := aredis.NewAccountPool(aredis.AccountPoolConfig{
		Client:   client,
		Spider:   "p32-dst",
		Clock:    clk.Now,
		Location: nyLoc,
	})
	if err != nil {
		t.Fatalf("NewAccountPool: %v", err)
	}
	defer ap.Close()

	if err := ap.Add(ctx, anansi.Account{
		ID:        "dst-acct",
		WorkHours: [2]int{2, 18},
	}); err != nil {
		t.Fatalf("Add: %v", err)
	}

	_, err = ap.Acquire(ctx, "example.com")
	if !errors.Is(err, anansi.ErrNoAvailableAccount) {
		t.Fatalf("expected ErrNoAvailableAccount outside WorkHours, got %v", err)
	}
	wait, ok := anansi.RetryAfter(err)
	if !ok || wait != 30*time.Minute {
		t.Fatalf("DST fall-back RetryAfter = (%v, %v), want (30m, true)", wait, ok)
	}
}
