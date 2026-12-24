package redis_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	aredis "github.com/ShellMonster/anansi-spider/ext/redis"
	"github.com/ShellMonster/anansi-spider/testkit"
	goredis "github.com/redis/go-redis/v9"
)

func TestWave9D_ProxyPoolCredentialFreeIDsAndRedactedErrors(t *testing.T) {
	mr, client := newTestMiniRedis(t)
	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	var errMu sync.Mutex
	var capturedErrors []string
	pool, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         client,
		Spider:         "w9d-proxy",
		MaxFailedTimes: 5,
		DisableRefresh: true,
		Clock:          clk.Now,
		OnError: func(err error) {
			errMu.Lock()
			capturedErrors = append(capturedErrors, err.Error())
			errMu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("NewProxyPool: %v", err)
	}
	defer pool.Close()

	// 1. Add credential-bearing proxy URLs with empty ID; two distinct credentials
	// on the same host:port must produce distinct deterministic credential-free IDs.
	u1 := "http://alice:s3cr3tPass1@10.9.0.1:8080"
	u2 := "http://bob:otherSecret2@10.9.0.1:8080"
	u3 := "socks5://apitoken99@10.9.0.2:1080"
	uPlain := "http://10.9.0.3:8080"
	uMalformed := "http://charlie:p@ssword3@10.9.0.4:8080"
	uSchemeless := "dave:schemeless4@10.9.0.5:8080"

	if err := pool.Add(ctx,
		anansi.ProxyEndpoint{URL: u1},
		anansi.ProxyEndpoint{URL: u2},
		anansi.ProxyEndpoint{URL: u3},
		anansi.ProxyEndpoint{URL: uPlain},
		anansi.ProxyEndpoint{URL: uMalformed},
		anansi.ProxyEndpoint{URL: uSchemeless},
	); err != nil {
		t.Fatalf("Add: %v", err)
	}

	if pool.Len() != 6 {
		t.Fatalf("pool.Len() = %d, want 6", pool.Len())
	}

	// Re-adding u1 must be idempotent (same deterministic ID, Len stays 6).
	if err := pool.Add(ctx, anansi.ProxyEndpoint{URL: u1}); err != nil {
		t.Fatalf("re-Add u1: %v", err)
	}
	if pool.Len() != 6 {
		t.Fatalf("pool.Len() after idempotent re-Add = %d, want 6", pool.Len())
	}

	cands, err := pool.SampleCandidates(ctx, "target.example", 10)
	if err != nil || len(cands) != 6 {
		t.Fatalf("SampleCandidates = (len=%d, err=%v), want 6", len(cands), err)
	}

	secrets := []string{
		"alice", "s3cr3tPass1",
		"bob", "otherSecret2",
		"apitoken99",
		"charlie", "p@ssword3",
		"dave", "schemeless4",
	}

	byURL := make(map[string]anansi.ProxyEndpoint, len(cands))
	for _, ep := range cands {
		byURL[ep.URL] = ep
		for _, sec := range secrets {
			if strings.Contains(ep.ID, sec) {
				t.Fatalf("proxy ID %q leaked secret %q", ep.ID, sec)
			}
		}
	}

	// Plain URL without userinfo preserves exact backwards-compatible ID.
	if byURL[uPlain].ID != uPlain {
		t.Fatalf("plain proxy ID = %q, want %q", byURL[uPlain].ID, uPlain)
	}
	// Distinct credentials on same host:port get distinct IDs prefixed with scheme://host:port#.
	id1 := byURL[u1].ID
	id2 := byURL[u2].ID
	if id1 == id2 {
		t.Fatalf("distinct credentials on same host:port collided on ID %q", id1)
	}
	if !strings.HasPrefix(id1, "http://10.9.0.1:8080#") || !strings.HasPrefix(id2, "http://10.9.0.1:8080#") {
		t.Fatalf("unexpected derived IDs: id1=%q id2=%q", id1, id2)
	}
	// Full credential-bearing URL remains intact for the dialer.
	if byURL[u1].URL != u1 || byURL[u2].URL != u2 {
		t.Fatalf("endpoint URLs altered: got %q and %q", byURL[u1].URL, byURL[u2].URL)
	}

	// Report outcomes to populate :meta, :host_cd, and :host_score.
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: id1, Host: "target.example", Success: false, Cooldown: time.Minute})
	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: id2, Host: "target.example", Success: true, Latency: 20 * time.Millisecond})

	// Inspect ALL Redis Hash keys (:pool fields, :meta fields, :host_cd fields, :host_score fields)
	// to prove ZERO credential substrings exist in any Redis Hash key or metadata!
	tag := "{anansi:w9d-proxy:proxy}"
	for _, key := range []string{tag + ":pool", tag + ":meta", tag + ":host_cd", tag + ":host_score"} {
		fields, err := client.HKeys(ctx, key).Result()
		if err != nil {
			t.Fatalf("HKeys(%s): %v", key, err)
		}
		for _, f := range fields {
			for _, sec := range secrets {
				if strings.Contains(f, sec) {
					t.Fatalf("Redis hash %s key %q leaked secret %q", key, f, sec)
				}
			}
		}
	}

	// 2. ParseLineProxies must also derive credential-free IDs while preserving plain IDs.
	parsed := aredis.ParseLineProxies(
		[]byte("10.8.0.1:8080\r\nhttp://lineuser:lineSecret9@10.8.0.2:3128\r\n"),
		clk.Now(),
		5*time.Minute,
	)
	if len(parsed) != 2 {
		t.Fatalf("ParseLineProxies len = %d, want 2", len(parsed))
	}
	if parsed[0].ID != "http://10.8.0.1:8080" {
		t.Fatalf("plain line ID = %q, want http://10.8.0.1:8080", parsed[0].ID)
	}
	if strings.Contains(parsed[1].ID, "lineuser") || strings.Contains(parsed[1].ID, "lineSecret9") {
		t.Fatalf("ParseLineProxies leaked credentials in ID %q", parsed[1].ID)
	}
	if !strings.HasPrefix(parsed[1].ID, "http://10.8.0.2:3128#") || parsed[1].URL != "http://lineuser:lineSecret9@10.8.0.2:3128" {
		t.Fatalf("ParseLineProxies credential entry = %+v", parsed[1])
	}

	// 3. Error paths (Remove, Report onError, RefreshFromAPI) must redact any
	// credential-bearing proxy ID or API URL!
	mr.Close()

	rawCredID := "http://errUser:errSecretXYZ@10.9.0.9:8080"
	if err := pool.Remove(ctx, rawCredID); err == nil {
		t.Fatal("expected Remove error after miniredis close")
	} else if strings.Contains(err.Error(), "errUser") || strings.Contains(err.Error(), "errSecretXYZ") {
		t.Fatalf("Remove error leaked credentials: %v", err)
	}

	pool.Report(ctx, anansi.ProxyOutcome{ProxyID: rawCredID, Host: "target.example", Success: false})
	errMu.Lock()
	if len(capturedErrors) == 0 {
		errMu.Unlock()
		t.Fatal("expected onError callback on Report failure")
	}
	reportErrStr := capturedErrors[len(capturedErrors)-1]
	errMu.Unlock()
	if strings.Contains(reportErrStr, "errUser") || strings.Contains(reportErrStr, "errSecretXYZ") {
		t.Fatalf("Report onError leaked credentials: %s", reportErrStr)
	}

	// RefreshFromAPI error with credential-bearing APIURL must redact credentials.
	_, client2 := newTestMiniRedis(t)
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	badURL := strings.Replace(badSrv.URL, "http://", "http://apiUser:apiSecret777@", 1)
	badSrv.Close() // force connection refused error from httpClient.Do

	apiPool, err := aredis.NewProxyPool(ctx, aredis.ProxyPoolConfig{
		Client:         client2,
		Spider:         "w9d-api",
		DisableRefresh: true,
		APIURL:         badURL,
	})
	if err != nil {
		t.Fatalf("NewProxyPool apiPool: %v", err)
	}
	defer apiPool.Close()

	_, apiErr := apiPool.RefreshFromAPI(ctx)
	if apiErr == nil {
		t.Fatal("expected RefreshFromAPI error on closed server")
	}
	if strings.Contains(apiErr.Error(), "apiUser") || strings.Contains(apiErr.Error(), "apiSecret777") {
		t.Fatalf("RefreshFromAPI error leaked credentials: %v", apiErr)
	}
}

func TestWave9D_ProxyPoolTestkitConformance(t *testing.T) {
	testkit.RunProxyPoolConformance(t, func(t *testing.T) anansi.ProxyPool {
		_, client := newTestMiniRedis(t)
		pool, err := aredis.NewProxyPool(context.Background(), aredis.ProxyPoolConfig{
			Client:         client,
			Spider:         "conformance-" + strings.ReplaceAll(t.Name(), "/", "_"),
			MaxFailedTimes: 5,
			DisableRefresh: true,
		})
		if err != nil {
			t.Fatalf("NewProxyPool: %v", err)
		}
		return pool
	})
}

func TestWave9D_FrontierExtendBatchMonotonicLeaseAndTTL(t *testing.T) {
	mr, _ := newTestMiniRedis(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "w9d-extend",
		Shards: 1,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	req := anansi.NewRequest("https://example.com/monotonic", anansi.WithBucketKey("example.com"))
	if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}

	// Pop with a 30s lease.
	leases, err := f.PopBatch(ctx, anansi.PopParams{
		Limit:    1,
		LeaseTTL: 30 * time.Second,
		Now:      clk.Now(),
	})
	if err != nil || len(leases) != 1 {
		t.Fatalf("PopBatch = (len=%d, err=%v)", len(leases), err)
	}
	lease := leases[0]

	inflightKey := "{anansi:w9d-extend:s0}:inflight"
	metaKey := "{anansi:w9d-extend:s0}:meta"

	origScore, err := client.ZScore(ctx, inflightKey, lease.ID).Result()
	if err != nil {
		t.Fatalf("ZScore initial: %v", err)
	}
	want30s := float64(clk.Now().Add(30 * time.Second).UnixMilli())
	if origScore != want30s {
		t.Fatalf("initial inflight score = %.0f, want %.0f", origScore, want30s)
	}

	// 1. ExtendBatch with a SHORTER 5s TTL must NEVER shrink the existing 30s score!
	if err := f.ExtendBatch(ctx, []anansi.Lease{lease}, 5*time.Second); err != nil {
		t.Fatalf("ExtendBatch(5s): %v", err)
	}
	afterShort, err := client.ZScore(ctx, inflightKey, lease.ID).Result()
	if err != nil {
		t.Fatalf("ZScore after 5s extend: %v", err)
	}
	if afterShort != origScore {
		t.Fatalf("shorter ExtendBatch(5s) shrank lease score: got %.0f, want %.0f", afterShort, origScore)
	}

	// Advance 10s (past 5s, still before 30s): PopBatch must NOT reclaim the lease.
	clk.Advance(10 * time.Second)
	stolen, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if err != nil || len(stolen) != 0 {
		t.Fatalf("PopBatch at +10s stole lease prematurely: len=%d err=%v", len(stolen), err)
	}

	// Persistent frontier keys (PTTL == -1) must remain persistent after ExtendBatch.
	if pttl, err := client.PTTL(ctx, inflightKey).Result(); err != nil || pttl != -1 {
		t.Fatalf("inflightKey PTTL = %v (err=%v), want -1 (persistent)", pttl, err)
	}
	if pttl, err := client.PTTL(ctx, metaKey).Result(); err != nil || pttl != -1 {
		t.Fatalf("metaKey PTTL = %v (err=%v), want -1 (persistent)", pttl, err)
	}

	// 2. ExtendBatch with a LONGER 60s TTL MUST advance the score monotonically.
	want60s := float64(clk.Now().Add(60 * time.Second).UnixMilli())
	if err := f.ExtendBatch(ctx, []anansi.Lease{lease}, 60*time.Second); err != nil {
		t.Fatalf("ExtendBatch(60s): %v", err)
	}
	afterLong, err := client.ZScore(ctx, inflightKey, lease.ID).Result()
	if err != nil {
		t.Fatalf("ZScore after 60s extend: %v", err)
	}
	if afterLong != want60s {
		t.Fatalf("longer ExtendBatch(60s) score = %.0f, want %.0f", afterLong, want60s)
	}

	// 3. Monotonic PEXPIRE: if keys have an explicit finite TTL, ExtendBatch extends
	// shorter key TTLs to cover the lease without ever shortening longer key TTLs.
	client.PExpire(ctx, inflightKey, 10*time.Second)
	client.PExpire(ctx, metaKey, 120*time.Second)
	if err := f.ExtendBatch(ctx, []anansi.Lease{lease}, 60*time.Second); err != nil {
		t.Fatalf("ExtendBatch with finite key TTLs: %v", err)
	}
	if gotTTL, err := client.PTTL(ctx, inflightKey).Result(); err != nil || gotTTL < 50*time.Second {
		t.Fatalf("inflightKey PTTL = %v (err=%v), want >= 50s after monotonic PEXPIRE", gotTTL, err)
	}
	if gotTTL, err := client.PTTL(ctx, metaKey).Result(); err != nil || gotTTL < 100*time.Second {
		t.Fatalf("metaKey PTTL = %v (err=%v), want >= 100s (must not shorten 120s TTL)", gotTTL, err)
	}
}

func TestWave9D_FrontierExtendBatchNeverShrinksCrossShardMoveGrace(t *testing.T) {
	mr, _ := newTestMiniRedis(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	clk := newFakeClock(time.Unix(1_760_000_000, 0))
	ctx := context.Background()

	bA, bB := findCrossShardBuckets(t, client, "w9d-move", 8)
	f, err := aredis.NewFrontier(aredis.FrontierConfig{
		Client: client,
		Spider: "w9d-move",
		Shards: 8,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewFrontier: %v", err)
	}
	defer f.Close()

	req := anansi.NewRequest("https://"+bA+"/job", anansi.WithBucketKey(bA))
	if err := f.PushBatch(ctx, []*anansi.Request{req}); err != nil {
		t.Fatalf("PushBatch: %v", err)
	}
	leases, err := f.PopBatch(ctx, anansi.PopParams{Limit: 1, LeaseTTL: 5 * time.Second, Now: clk.Now()})
	if err != nil || len(leases) != 1 {
		t.Fatalf("PopBatch: len=%d err=%v", len(leases), err)
	}

	// Advance 4s (only 1s left on original 5s lease). During cross-shard NackRetry
	// Phase 1, frontier_nack.lua extends oldShard's inflight lease to now+30s.
	// Intercept right before Phase 2 (move_in, 7 keys) and fire a concurrent
	// ExtendBatch heartbeat with LeaseTTL=5s, then advance 10s and try PopBatch.
	clk.Advance(4 * time.Second)
	var fired atomic.Bool
	var extendErr error
	var stolenCount atomic.Int32
	client.AddHook(&funcHook{
		process: func(hctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
			name := strings.ToUpper(cmd.Name())
			if (name == "EVALSHA" || name == "EVAL") && len(cmd.Args()) >= 3 {
				if numKeys, ok := cmd.Args()[2].(int); ok && numKeys == 7 && fired.CompareAndSwap(false, true) {
					extendErr = f.ExtendBatch(context.Background(), []anansi.Lease{leases[0]}, 5*time.Second)
					clk.Advance(10 * time.Second)
					if got, perr := f.PopBatch(context.Background(), anansi.PopParams{Limit: 2, LeaseTTL: 5 * time.Second, Now: clk.Now()}); perr == nil {
						stolenCount.Add(int32(len(got)))
					}
				}
			}
			return next(hctx, cmd)
		},
	})

	moved := leases[0]
	moved.Request = leases[0].Request.CloneForAttempt()
	moved.Request.URL = "https://" + bB + "/job"
	moved.Request.BucketKey = bB
	if err := f.NackBatch(ctx, []anansi.NackDecision{{Lease: moved, Action: anansi.NackRetry}}); err != nil {
		t.Fatalf("cross-shard NackRetry failed: %v", err)
	}
	if extendErr != nil {
		t.Fatalf("concurrent ExtendBatch(5s): %v", extendErr)
	}
	if stolenCount.Load() != 0 {
		t.Fatalf("concurrent ExtendBatch(5s) shrank 30s move-grace window: PopBatch stole %d lease(s)", stolenCount.Load())
	}
}

type funcHook struct {
	process func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error
}

func (h *funcHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }
func (h *funcHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}
func (h *funcHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		if h.process != nil {
			return h.process(ctx, cmd, next)
		}
		return next(ctx, cmd)
	}
}
