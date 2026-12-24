package redis

import (
	"context"
	json "encoding/json/v2"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

const (
	defaultProxyMaxFailedTimes  = 5
	defaultProxyRefreshInterval = 1 * time.Second
	defaultProxyAPIMaxBodyBytes = 4 << 20 // 4 MiB safety cap (Go ban #4)
	defaultProxyAPITimeout      = 10 * time.Second
	defaultProxyLeaderLockTTL   = 15 * time.Second
	initialProxyHealthScore     = 1.0
)

// ProxyPoolConfig configures the Redis-backed shared ProxyPool (ADR-04).
type ProxyPoolConfig struct {
	Client          goredis.UniversalClient
	Spider          string
	MaxFailedTimes  int           // consecutive failures before auto-eviction (default 5; <0 disables)
	DefaultCooldown time.Duration // fallback cooldown on failure when ProxyOutcome.Cooldown == 0
	RefreshInterval time.Duration // local snapshot cache refresh interval (default 1s)
	DisableRefresh  bool          // when true, disables background snapshot refresh goroutine
	Clock           func() time.Time
	OnError         func(error)

	// Optional leader-locked HTTP API refresher configuration.
	APIURL             string
	APIRefreshInterval time.Duration // polling interval when APIURL != "" (default 10s)
	APIParser          func(body []byte) ([]anansi.ProxyEndpoint, error)
	HTTPClient         *http.Client
	Lock               anansi.DistributedLock // optional; defaults to Redis DistributedLock
	LockOwner          string
	DefaultProxyTTL    time.Duration // optional expiry assigned to API-fetched proxies without ExpiresAt
	MaxAPIBodyBytes    int64         // defaults to 4 MiB
}

// ProxyPool implements anansi.ProxyPool backed by Redis Hashes with a local
// read-only atomic snapshot cache so SampleCandidates performs zero Redis RTTs
// on the hot path (ADR-04, ADR-12).
type ProxyPool struct {
	client          goredis.UniversalClient
	tag             string
	poolKey         string
	metaKey         string
	hostCooldownKey string
	hostScoreKey    string
	apiLockKey      string

	maxFailedTimes  int
	defaultCooldown time.Duration
	refreshInterval time.Duration
	clock           func() time.Time
	onError         func(error)

	apiURL             string
	apiRefreshInterval time.Duration
	apiParser          func([]byte) ([]anansi.ProxyEndpoint, error)
	httpClient         *http.Client
	lock               anansi.DistributedLock
	lockOwner          string
	defaultProxyTTL    time.Duration
	maxAPIBodyBytes    int64

	snapMu              sync.Mutex
	snapshot            atomic.Pointer[proxySnapshot]
	mutGen              uint64
	nextRefreshSeq      uint64
	committedRefreshSeq uint64
	refreshReaders      map[uint64]int
	mutLog              []proxySnapMutation
	closed              atomic.Bool

	stopOnce sync.Once
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

var _ anansi.ProxyPool = (*ProxyPool)(nil)

// NewProxyPool constructs a Redis shared ProxyPool, performs an initial
// snapshot load from Redis, and starts background refresh goroutines.
func NewProxyPool(ctx context.Context, cfg ProxyPoolConfig) (*ProxyPool, error) {
	if cfg.Client == nil {
		return nil, ErrNilClient
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	maxFailed := cfg.MaxFailedTimes
	if maxFailed == 0 {
		maxFailed = defaultProxyMaxFailedTimes
	} else if maxFailed < 0 {
		maxFailed = 0 // disabled
	}

	refreshInterval := cfg.RefreshInterval
	if refreshInterval <= 0 {
		refreshInterval = defaultProxyRefreshInterval
	}

	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultProxyAPITimeout}
	}

	maxBody := cfg.MaxAPIBodyBytes
	if maxBody <= 0 {
		maxBody = defaultProxyAPIMaxBodyBytes
	}

	apiInterval := cfg.APIRefreshInterval
	if apiInterval <= 0 {
		apiInterval = 10 * time.Second
	}

	spider := normalizeSpider(cfg.Spider)
	tag := featureTag(spider, "proxy")

	lock := cfg.Lock
	if lock == nil && cfg.APIURL != "" {
		var err error
		lock, err = NewDistributedLock(LockConfig{
			Client: cfg.Client,
			Spider: spider,
			Clock:  clock,
		})
		if err != nil {
			return nil, err
		}
	}

	lockOwner := cfg.LockOwner
	if lockOwner == "" {
		lockOwner = "proxy-refresher"
	}

	p := &ProxyPool{
		client:             cfg.Client,
		tag:                tag,
		poolKey:            tag + ":pool",
		metaKey:            tag + ":meta",
		hostCooldownKey:    tag + ":host_cd",
		hostScoreKey:       tag + ":host_score",
		apiLockKey:         "proxy_api_refresh:" + spider,
		maxFailedTimes:     maxFailed,
		defaultCooldown:    max(cfg.DefaultCooldown, 0),
		refreshInterval:    refreshInterval,
		clock:              clock,
		onError:            cfg.OnError,
		apiURL:             strings.TrimSpace(cfg.APIURL),
		apiRefreshInterval: apiInterval,
		apiParser:          cfg.APIParser,
		httpClient:         httpClient,
		lock:               lock,
		lockOwner:          lockOwner,
		defaultProxyTTL:    cfg.DefaultProxyTTL,
		maxAPIBodyBytes:    maxBody,
	}
	p.snapshot.Store(&proxySnapshot{byID: make(map[string]int)})

	if err := p.RefreshSnapshot(ctx); err != nil {
		return nil, err
	}

	needBg := !cfg.DisableRefresh || p.apiURL != ""
	if needBg {
		bgCtx, cancel := context.WithCancel(context.Background())
		p.cancel = cancel

		if !cfg.DisableRefresh {
			p.wg.Add(1)
			go p.snapshotRefreshLoop(bgCtx)
		}
		if p.apiURL != "" {
			p.wg.Add(1)
			go p.apiRefreshLoop(bgCtx)
		}
	}

	return p, nil
}

// Add inserts or updates ProxyEndpoints in Redis and refreshes the local snapshot.
func (p *ProxyPool) Add(ctx context.Context, proxies ...anansi.ProxyEndpoint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.closed.Load() {
		return anansi.ErrProxyPoolClosed
	}
	if len(proxies) == 0 {
		return nil
	}

	pipe := p.client.Pipeline()
	added := make([]anansi.ProxyEndpoint, 0, len(proxies))
	for _, ep := range proxies {
		if ep.ID == "" {
			ep.ID = anansi.DeriveProxyID(ep.URL)
		}
		if ep.ID == "" {
			continue
		}
		raw, err := json.Marshal(ep, anansi.JSONMarshalOptions())
		if err != nil {
			return fmt.Errorf("anansi/redis: marshal proxy %q: %w", anansi.RedactProxyID(ep.ID), err)
		}
		pipe.HSet(ctx, p.poolKey, ep.ID, string(raw))
		pipe.HSetNX(ctx, p.metaKey, ep.ID, fmt.Sprintf("0|%.4f|0", initialProxyHealthScore))
		added = append(added, ep)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("anansi/redis: add proxies: %w", err)
	}
	p.applyLocalAdd(added)
	return p.RefreshSnapshot(ctx)
}

// Remove atomically deletes a proxy by ID along with its metadata and all
// per-host cooldown/score entries from Redis, then refreshes the local snapshot.
func (p *ProxyPool) Remove(ctx context.Context, proxyID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.closed.Load() {
		return anansi.ErrProxyPoolClosed
	}
	if proxyID == "" {
		return nil
	}
	keys := []string{p.poolKey, p.metaKey, p.hostCooldownKey, p.hostScoreKey}
	if err := proxyRemoveScript.Run(ctx, p.client, keys, proxyID).Err(); err != nil {
		return fmt.Errorf("anansi/redis: remove proxy %q: %w", anansi.RedactProxyID(proxyID), err)
	}
	p.applyLocalRemove(proxyID)
	return p.RefreshSnapshot(ctx)
}

// Len returns the number of proxies currently present in the local snapshot.
func (p *ProxyPool) Len() int {
	snap := p.snapshot.Load()
	if snap == nil {
		return 0
	}
	return len(snap.entries)
}

// Report updates proxy health score, per-host tag_proxy cooldown, and failure
// count atomically in Redis (evicting proxies reaching MaxFailedTimes along
// with all their per-host fields) and applies a lightweight copy-on-write local
// snapshot update without issuing HGETALL amplification.
func (p *ProxyPool) Report(ctx context.Context, outcome anansi.ProxyOutcome) {
	if ctx != nil && ctx.Err() != nil {
		return
	}
	if p.closed.Load() || outcome.ProxyID == "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	normHost := anansi.CanonicalHost(outcome.Host)
	nowMs := p.clock().UnixMilli()

	successFlag := 0
	if outcome.Success {
		successFlag = 1
	}

	latencyFactor := 1.0
	if outcome.Latency > 0 {
		latencyFactor = 1.0 / (1.0 + outcome.Latency.Seconds())
	}

	cooldown := outcome.Cooldown
	if !outcome.Success && cooldown <= 0 {
		cooldown = p.defaultCooldown
	}
	var cooldownUntilMs int64
	if cooldown > 0 {
		cooldownUntilMs = nowMs + cooldown.Milliseconds()
	}

	keys := []string{p.poolKey, p.metaKey, p.hostCooldownKey, p.hostScoreKey}
	res, err := proxyReportScript.Run(ctx, p.client, keys,
		outcome.ProxyID,
		normHost,
		successFlag,
		p.maxFailedTimes,
		strconv.FormatFloat(latencyFactor, 'f', 6, 64),
		cooldownUntilMs,
		strconv.FormatFloat(anansi.ProxyEWMAAlpha, 'f', 4, 64),
		strconv.FormatFloat(anansi.ProxyMinScore, 'f', 4, 64),
	).StringSlice()
	if err != nil {
		if p.onError != nil {
			p.onError(fmt.Errorf("anansi/redis: report proxy %q: %w", anansi.RedactProxyID(outcome.ProxyID), err))
		}
		return
	}

	p.applyLocalReportUpdate(outcome.ProxyID, normHost, res)
}

// Close stops background refresh goroutines and marks the ProxyPool closed.
// It does not close the caller-owned Redis client.
func (p *ProxyPool) Close() error {
	p.closed.Store(true)
	p.stopOnce.Do(func() {
		if p.cancel != nil {
			p.cancel()
		}
		p.wg.Wait()
	})
	return nil
}
