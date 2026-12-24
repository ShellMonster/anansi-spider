package main

import (
	"context"
	"flag"
	"fmt"
	"iter"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extredis "github.com/ShellMonster/anansi-spider/ext/redis"
	goredis "github.com/redis/go-redis/v9"
)

// DistributedItem is written to Redis Streams by ext/redis.StreamPipeline.
type DistributedItem struct {
	ID      string `anansi:"id,unique" json:"id"`
	Title   string `anansi:"title,update" json:"title"`
	Account string `anansi:"account" json:"account"`
	URL     string `anansi:"url" json:"url"`
}

func (DistributedItem) TableName() string { return "distributed_items" }

type apiPayload struct {
	ID    string `json:"id"`
	Title string `json:"title"`
}

type distributedSpider struct {
	name    string
	baseURL string
}

func (s *distributedSpider) Name() string { return s.name }

func (s *distributedSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	urls := make([]string, 0, 6)
	for i := 1; i <= 6; i++ {
		urls = append(urls, fmt.Sprintf("%s/items/%d", s.baseURL, i))
	}
	return anansi.SeedURLs(urls, anansi.WithHandler("item"))
}

func (s *distributedSpider) Register(r *anansi.Router) {
	r.Handle("item", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		payload, err := resp.JSON[apiPayload]()
		if err != nil {
			return err
		}
		return scope.EmitItem[DistributedItem](DistributedItem{
			ID:      payload.ID,
			Title:   payload.Title,
			Account: anansi.RequestAccountID(resp.Request),
			URL:     resp.URL,
		})
	})
}

func newLocalOrigin() *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/items/", func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimPrefix(r.URL.Path, "/items/")
		w.Header().Set("ETag", fmt.Sprintf(`"item-%s-v1"`, id))
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = fmt.Fprintf(w, `{"id":%q,"title":"Distributed Record #%s"}`, id, id)
	})
	return httptest.NewServer(mux)
}

func main() {
	redisAddr := flag.String("redis", "127.0.0.1:6379", "Redis server address (host:port)")
	spiderName := flag.String("spider", "distributed-demo", "unique spider namespace in Redis")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rdb := goredis.NewClient(&goredis.Options{Addr: *redisAddr})
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		fmt.Fprintf(os.Stderr, "Redis unavailable at %s (%v). Start Redis or pass -redis=host:port.\n", *redisAddr, err)
		os.Exit(1)
	}

	origin := newLocalOrigin()
	defer origin.Close()

	// 1. Sharded Mercator Frontier (ADR-02).
	frontier, err := extredis.NewFrontier(extredis.FrontierConfig{
		Client:          rdb,
		Spider:          *spiderName,
		Shards:          4,
		DefaultLeaseTTL: 15 * time.Second,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "NewFrontier: %v\n", err)
		os.Exit(1)
	}
	defer frontier.Close()

	// 2. Dual-mode BloomAuto Filter (ADR-11: auto-detects RedisBloom vs Native Lua SETBIT).
	bloom, err := extredis.NewBloomFilter(ctx, extredis.BloomConfig{
		Client:        rdb,
		Spider:        *spiderName,
		Mode:          anansi.BloomAuto,
		ExpectedItems: 100_000,
		FPRate:        0.001,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "NewBloomFilter: %v\n", err)
		os.Exit(1)
	}
	defer bloom.Close()

	// 3. Distributed GCRA + TTL-leased Slot RateLimiter (ADR-03).
	limiter, err := extredis.NewRateLimiter(extredis.RateLimiterConfig{
		Client:         rdb,
		Spider:         *spiderName,
		DefaultSlotTTL: 15 * time.Second,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "NewRateLimiter: %v\n", err)
		os.Exit(1)
	}
	defer limiter.Close()

	// 4. Shared Redis ProxyPool with local atomic snapshot cache (ADR-04).
	proxyPool, err := extredis.NewProxyPool(ctx, extredis.ProxyPoolConfig{
		Client:          rdb,
		Spider:          *spiderName,
		RefreshInterval: time.Second,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "NewProxyPool: %v\n", err)
		os.Exit(1)
	}
	defer proxyPool.Close()

	// 5. Distributed Lua-fenced AccountPool with daily quotas & exclusive TTL leases.
	accountPool, err := extredis.NewAccountPool(extredis.AccountPoolConfig{
		Client:              rdb,
		Spider:              *spiderName,
		DefaultExclusiveTTL: 15 * time.Second,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "NewAccountPool: %v\n", err)
		os.Exit(1)
	}
	defer accountPool.Close()
	if err := accountPool.Add(ctx,
		anansi.Account{ID: "acct-1", Headers: http.Header{"X-Demo-Account": {"acct-1"}}, MaxDailyUses: 500},
		anansi.Account{ID: "acct-2", Headers: http.Header{"X-Demo-Account": {"acct-2"}}, MaxDailyUses: 500},
	); err != nil {
		fmt.Fprintf(os.Stderr, "accountPool.Add: %v\n", err)
		os.Exit(1)
	}

	// 6. Redis FreshnessStore powering ConditionalFetchMiddleware + DeltaPipeline.
	freshness, err := extredis.NewFreshnessStore(extredis.FreshnessStoreConfig{
		Client: rdb,
		Spider: *spiderName,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "NewFreshnessStore: %v\n", err)
		os.Exit(1)
	}
	defer freshness.Close()

	// 7. Redis Streams columnar Pipeline wrapped by DeltaPipeline.
	streamPipe, err := extredis.NewStreamPipeline(extredis.StreamPipelineConfig{
		Client: rdb,
		Spider: *spiderName,
		MaxLen: 10_000,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "NewStreamPipeline: %v\n", err)
		os.Exit(1)
	}
	defer streamPipe.Close()

	deltaPipe := anansi.NewDeltaPipeline(streamPipe, freshness, anansi.WithDeltaTTL(24*time.Hour))
	defer deltaPipe.Close()

	eng := anansi.NewEngine(
		anansi.WithFrontier(frontier),
		anansi.WithFilter(bloom),
		anansi.WithRateLimiter(limiter),
		anansi.WithProxyPool(proxyPool),
		anansi.WithAccountPool(accountPool),
		anansi.WithMiddleware(anansi.ConditionalFetchMiddleware(freshness)),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           50,
			Burst:          8,
			MaxConcurrency: 4,
		})),
		anansi.WithPipeline(deltaPipe),
		anansi.WithConcurrency(4),
		anansi.WithItemBatchSize(16),
		anansi.WithItemFlushInterval(50*time.Millisecond),
		anansi.WithPollInterval(25*time.Millisecond),
		anansi.WithLogger(logger),
	)
	defer eng.Close()

	if err := eng.Run(ctx, &distributedSpider{name: *spiderName, baseURL: origin.URL}); err != nil {
		fmt.Fprintf(os.Stderr, "distributed crawl failed: %v\n", err)
		os.Exit(1)
	}

	streamKey := streamPipe.StreamKeyFor(DistributedItem{}.TableName())
	streamLen, _ := rdb.XLen(ctx, streamKey).Result()
	stats := eng.Stats()
	fmt.Printf("Distributed Redis crawl finished: downloads=%d items_saved=%d stream=%s len=%d\n",
		stats.DownloadsSuccess, stats.ItemsSaved, streamKey, streamLen)
}
