package anansi

import (
	"log/slog"
	"time"
)

// ItemBatchBuilder converts a slice of emitted Go items sharing a WriteOp and
// updateCols specification into one or more columnar ItemBatches (ADR-07).
type ItemBatchBuilder func(op WriteOp, items []any, updateCols []string) ([]*ItemBatch, error)

// DebugOptions configures single-concurrency local debugging without altering
// spider definitions. Passing WithDebug forces Concurrency=1, disables Filter
// and ProxyPool, and routes items to ConsolePipeline unless SaveToDB is true.
type DebugOptions struct {
	// MaxRequests caps the total number of terminally processed requests
	// before the engine stops cleanly (0 = unlimited).
	MaxRequests int

	// Request, if non-nil, bypasses Spider.Seed and injects only this single
	// Request for targeted handler debugging.
	Request *Request

	// SaveToDB controls whether configured Pipelines execute during debug runs.
	// When false (the default), Engine replaces configured Pipelines with
	// ConsolePipeline(logger) so debug runs never write to production stores.
	SaveToDB bool
}

type memoryBloomDedupConfig struct {
	expectedItems uint64
	fpRate        float64
	opts          []MemoryBloomOption
}

type engineConfig struct {
	spider               Spider
	concurrency          int
	maxInlineWait        time.Duration
	leaseTTL             time.Duration
	shutdownTimeout      time.Duration
	flushWorkers         int
	itemBatchSize        int
	itemFlushInterval    time.Duration
	requestBatchSize     int
	requestFlushInterval time.Duration
	pollInterval         time.Duration
	defaultMaxRetries    int
	retryBackoff         time.Duration
	throttleCooldown     time.Duration
	throttleCooldownSet  bool
	maxThrottleDefers    int
	proxyCandidates      int
	keepAlive            bool

	frontier         Frontier
	rateLimiter      RateLimiter
	policyProvider   PolicyProvider
	proxyPool        ProxyPool
	egressPlanner    *EgressPlanner
	dnsResolver      TargetIPResolver
	rateLimitRules   []PolicyRule
	memoryDedup      bool
	memoryBloomCfg   *memoryBloomDedupConfig
	downloader       Downloader
	renderDownloader Downloader
	middlewares      []Middleware
	pipelines        []Pipeline
	filter           Filter
	deadLetterSink   DeadLetterSink
	eventListener    EventListener
	metrics          Metrics
	notifier         Notifier
	healthMonitor    bool
	healthMonitorCfg HealthMonitorConfig
	accountPool      AccountPool
	sessionPool      *SessionPool
	robotsGuard      *RobotsGuard
	maxDepth           int
	depthPriority      int
	crawlBudget        CrawlBudget
	checkpointDir      string
	checkpointInterval time.Duration
	logger             *slog.Logger
	itemBatchBuilder ItemBatchBuilder

	debugEnabled bool
	debug        DebugOptions
}

func defaultEngineConfig() engineConfig {
	return engineConfig{
		concurrency:          16,
		maxInlineWait:        250 * time.Millisecond,
		leaseTTL:             30 * time.Second,
		shutdownTimeout:      30 * time.Second,
		flushWorkers:         4,
		itemBatchSize:        100,
		itemFlushInterval:    500 * time.Millisecond,
		requestBatchSize:     100,
		requestFlushInterval: 200 * time.Millisecond,
		pollInterval:         50 * time.Millisecond,
		defaultMaxRetries:    3,
		retryBackoff:         1 * time.Second,
		throttleCooldown:     1 * time.Second,
		maxThrottleDefers:    50,
		proxyCandidates:      2,
		checkpointInterval:   defaultCheckpointInterval,
		logger:               slog.Default(),
		itemBatchBuilder:     defaultSchemaItemBatchBuilder,
	}
}

// Option configures an Engine constructed by NewEngine.
type Option func(*engineConfig)

// WithConcurrency sets the number of concurrent Frontier worker goroutines.
func WithConcurrency(n int) Option {
	return func(c *engineConfig) {
		if n > 0 {
			c.concurrency = n
		}
	}
}

// WithMaxInlineWait sets the maximum pacing wait duration a worker will sleep
// inline before deferring the lease back to the Frontier via NackDefer.
func WithMaxInlineWait(d time.Duration) Option {
	return func(c *engineConfig) {
		if d >= 0 {
			c.maxInlineWait = d
		}
	}
}

// WithLeaseTTL sets the Frontier lease duration and drives background
// ExtendBatch heartbeats at LeaseTTL/3 intervals.
func WithLeaseTTL(d time.Duration) Option {
	return func(c *engineConfig) {
		if d > 0 {
			c.leaseTTL = d
		}
	}
}

// WithShutdownTimeout sets the maximum duration for Phase 2 graceful draining
// (in-flight parses, item/request buffer flushes, AckBatch, and NackDefer).
func WithShutdownTimeout(d time.Duration) Option {
	return func(c *engineConfig) {
		if d > 0 {
			c.shutdownTimeout = d
		}
	}
}

// WithFlushWorkers sets the concurrency of the ItemBuffer and RequestBuffer
// FlushPool workers (default 4).
func WithFlushWorkers(n int) Option {
	return func(c *engineConfig) {
		if n > 0 {
			c.flushWorkers = n
		}
	}
}

// WithItemBatchSize sets the maximum number of items accumulated before
// flushing to Pipelines.
func WithItemBatchSize(n int) Option {
	return func(c *engineConfig) {
		if n > 0 {
			c.itemBatchSize = n
		}
	}
}

// WithItemFlushInterval sets the maximum delay before flushing partial item
// batches.
func WithItemFlushInterval(d time.Duration) Option {
	return func(c *engineConfig) {
		if d > 0 {
			c.itemFlushInterval = d
		}
	}
}

// WithRequestBatchSize sets the maximum number of child requests accumulated
// before filtering and pushing to the Frontier.
func WithRequestBatchSize(n int) Option {
	return func(c *engineConfig) {
		if n > 0 {
			c.requestBatchSize = n
		}
	}
}

// WithRequestFlushInterval sets the maximum delay before flushing partial child
// request batches.
func WithRequestFlushInterval(d time.Duration) Option {
	return func(c *engineConfig) {
		if d > 0 {
			c.requestFlushInterval = d
		}
	}
}

// WithPollInterval sets the backoff sleep between empty Frontier.PopBatch calls.
func WithPollInterval(d time.Duration) Option {
	return func(c *engineConfig) {
		if d > 0 {
			c.pollInterval = d
		}
	}
}

// WithDefaultMaxRetries sets the retry budget used when Request.MaxRetries is 0.
func WithDefaultMaxRetries(n int) Option {
	return func(c *engineConfig) {
		if n >= 0 {
			c.defaultMaxRetries = n
		}
	}
}

// WithRetryBackoff sets the base exponential backoff delay for NackRetry.
func WithRetryBackoff(d time.Duration) Option {
	return func(c *engineConfig) {
		if d >= 0 {
			c.retryBackoff = d
		}
	}
}

// WithThrottleCooldown sets the fallback cooldown duration applied when an
// HTTP 429 (or 503 with Retry-After) response omits or has a non-positive
// Retry-After header, and configures proxy-pool saturation backoff when
// EgressPlanner is wired automatically. Defaults to 1s.
func WithThrottleCooldown(d time.Duration) Option {
	return func(c *engineConfig) {
		if d > 0 {
			c.throttleCooldown = d
			c.throttleCooldownSet = true
		}
	}
}

// WithMaxThrottleDefers bounds how many consecutive times a single request
// lease may be deferred via NackDefer for remote HTTP 429/503 throttling,
// proxy-pool exhaustion, or downloader/middleware egress saturation before
// transitioning to dead-letter handling. Normal local GCRA pacing and
// concurrency-slot contention deferrals never count toward this cap, and
// deferrals under this cap never increment Lease.Failures (Invariant 3).
// Defaults to 50; set <= 0 to disable the cap.
func WithMaxThrottleDefers(n int) Option {
	return func(c *engineConfig) {
		c.maxThrottleDefers = n
	}
}

// WithProxyCandidates sets K for Power-of-K-Choices proxy selection.
func WithProxyCandidates(k int) Option {
	return func(c *engineConfig) {
		if k > 0 {
			c.proxyCandidates = k
		}
	}
}

// WithKeepAlive keeps the Engine running after Spider.Seed completes until the
// run context is canceled or Stop is called (used with Control Plane
// TaskCoordinator / BatchCoordinator producers).
func WithKeepAlive(enabled bool) Option {
	return func(c *engineConfig) {
		c.keepAlive = enabled
	}
}
