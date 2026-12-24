package anansi

import (
	"log/slog"
	"strings"
	"time"
)

// WithFrontier sets the Frontier request scheduler.
func WithFrontier(f Frontier) Option {
	return func(c *engineConfig) {
		c.frontier = f
	}
}

// WithRateLimiter sets the two-phase RateLimiter.
func WithRateLimiter(rl RateLimiter) Option {
	return func(c *engineConfig) {
		c.rateLimiter = rl
	}
}

// WithPolicyProvider sets the bucket and rate-constraint PolicyProvider.
func WithPolicyProvider(pp PolicyProvider) Option {
	return func(c *engineConfig) {
		c.policyProvider = pp
	}
}

// WithProxyPool sets the decoupled ProxyPool for Power-of-K egress selection.
func WithProxyPool(pp ProxyPool) Option {
	return func(c *engineConfig) {
		c.proxyPool = pp
	}
}

// WithDownloader sets the primary HTTP Downloader.
func WithDownloader(d Downloader) Option {
	return func(c *engineConfig) {
		c.downloader = d
	}
}

// WithRenderDownloader sets the headless browser Downloader used when
// Request.Render is true.
func WithRenderDownloader(d Downloader) Option {
	return func(c *engineConfig) {
		c.renderDownloader = d
	}
}

// WithMiddleware appends one or more download middlewares to the chain.
func WithMiddleware(mws ...Middleware) Option {
	return func(c *engineConfig) {
		for _, mw := range mws {
			if mw != nil {
				c.middlewares = append(c.middlewares, mw)
			}
		}
	}
}

// WithPipeline appends one or more columnar item Pipelines.
func WithPipeline(ps ...Pipeline) Option {
	return func(c *engineConfig) {
		for _, p := range ps {
			if p != nil {
				c.pipelines = append(c.pipelines, p)
			}
		}
	}
}

// WithFilter sets the deduplication Filter (written strictly post-Ack per
// Invariant 4) and clears any previously configured WithMemoryDedup or
// WithMemoryBloomDedup option (last-option-wins). Passing nil disables
// cross-Ack historical deduplication.
//
// Cross-Ack historical deduplication is off by default; opt in explicitly via
// WithMemoryDedup(), WithMemoryBloomDedup(...), or WithFilter(...).
func WithFilter(f Filter) Option {
	return func(c *engineConfig) {
		c.filter = f
		c.memoryDedup = false
		c.memoryBloomCfg = nil
	}
}

// WithDeadLetterSink sets the sink for terminally failed requests.
func WithDeadLetterSink(dlq DeadLetterSink) Option {
	return func(c *engineConfig) {
		c.deadLetterSink = dlq
	}
}

// WithEventListener sets the Control Plane EventListener notified on
// TaskCommitted and TaskDeadLettered events.
func WithEventListener(l EventListener) Option {
	return func(c *engineConfig) {
		c.eventListener = l
	}
}

// WithLogger sets the structured logger used by the Engine.
func WithLogger(l *slog.Logger) Option {
	return func(c *engineConfig) {
		if l != nil {
			c.logger = l
		}
	}
}

// WithItemBatchBuilder injects a custom columnar ItemBatchBuilder. When
// omitted, BuildItemBatchAny backed by internal/schema's compiled sync.Map
// extractor is used by default.
func WithItemBatchBuilder(fn ItemBatchBuilder) Option {
	return func(c *engineConfig) {
		if fn != nil {
			c.itemBatchBuilder = fn
		}
	}
}

// WithEgressPlanner injects a pre-configured EgressPlanner. When omitted and
// PolicyProvider, RateLimiter, or ProxyPool is configured, Engine constructs
// an EgressPlanner automatically.
func WithEgressPlanner(p *EgressPlanner) Option {
	return func(c *engineConfig) {
		c.egressPlanner = p
	}
}

// WithTargetIPResolver sets the TargetIPResolver passed to the Engine's
// automatically constructed EgressPlanner when ScopeTargetIP rules are active.
func WithTargetIPResolver(resolver TargetIPResolver) Option {
	return func(c *engineConfig) {
		c.dnsResolver = resolver
	}
}

// WithRateLimit configures declarative rate-limiting rules backed by a
// PolicyRegistry and default MemoryRateLimiter (unless a custom PolicyProvider
// or RateLimiter is provided).
func WithRateLimit(rules ...PolicyRule) Option {
	return func(c *engineConfig) {
		c.rateLimitRules = append(c.rateLimitRules, rules...)
	}
}

// WithMemoryDedup enables an owned exact 64-shard in-memory deduplication
// Filter (MemorySetFilter), overriding any previously configured WithFilter or
// WithMemoryBloomDedup option (last-option-wins). Cross-Ack historical
// deduplication is explicit and disabled unless configured via
// WithMemoryDedup(), WithMemoryBloomDedup(...), or WithFilter(...).
func WithMemoryDedup() Option {
	return func(c *engineConfig) {
		c.filter = nil
		c.memoryDedup = true
		c.memoryBloomCfg = nil
	}
}

// WithMemoryBloomDedup enables an owned scalable in-memory Bloom Filter
// (MemoryBloomFilter), overriding any previously configured WithFilter or
// WithMemoryDedup option (last-option-wins).
func WithMemoryBloomDedup(expectedItems uint64, fpRate float64, opts ...MemoryBloomOption) Option {
	return func(c *engineConfig) {
		c.filter = nil
		c.memoryDedup = false
		c.memoryBloomCfg = &memoryBloomDedupConfig{
			expectedItems: expectedItems,
			fpRate:        fpRate,
			opts:          append([]MemoryBloomOption(nil), opts...),
		}
	}
}

// WithDebug enables debug mode: overrides Concurrency=1, disables Filter and
// ProxyPool, routes emitted items to ConsolePipeline unless SaveToDB is true,
// optionally caps MaxRequests, and optionally injects a single
// DebugOptions.Request.
func WithDebug(opts DebugOptions) Option {
	return func(c *engineConfig) {
		c.debugEnabled = true
		c.debug = opts
	}
}

// WithMetrics attaches a Metrics collector to the Engine. Passing a
// *RuntimeStats reuses it directly; passing any other Metrics implementation
// fans out observations to both the Engine's internal RuntimeStats and m.
func WithMetrics(m Metrics) Option {
	return func(c *engineConfig) {
		c.metrics = m
	}
}

// WithNotifier attaches an operational Notifier used by HealthMonitor and
// spider alerts.
func WithNotifier(n Notifier) Option {
	return func(c *engineConfig) {
		c.notifier = n
	}
}

// WithHealthMonitor enables the Engine's background HealthMonitor checking
// failure rate, dead-letter thresholds, and frontier stagnation at
// cfg.CheckInterval and sending Alerts to the configured Notifier.
func WithHealthMonitor(cfg HealthMonitorConfig) Option {
	return func(c *engineConfig) {
		c.healthMonitor = true
		c.healthMonitorCfg = cfg
	}
}

// WithAccountPool attaches an AccountPool for acquiring exclusive credentialed
// account leases per attempt, injecting account cookies/headers/UA, enforcing
// ScopeAccountDomain rate limits, and reporting execution outcomes.
func WithAccountPool(pool AccountPool) Option {
	return func(c *engineConfig) {
		c.accountPool = pool
	}
}

// WithSessionPool attaches a SessionPool that coordinates sticky logical
// sessions across pre-plan proxy affinity, cookie jars, and browser identity
// profiles, atomically retiring and evicting burned sessions on soft-blocks.
func WithSessionPool(sp *SessionPool) Option {
	return func(c *engineConfig) {
		c.sessionPool = sp
	}
}

// WithRobotsGuard enables opt-in pre-slot RFC 9309 robots.txt enforcement.
// When omitted (the default), Engine makes zero /robots.txt requests and
// performs zero robots.txt blocking.
func WithRobotsGuard(guard *RobotsGuard) Option {
	return func(c *engineConfig) {
		c.robotsGuard = guard
	}
}

// WithCheckpointDir enables periodic and graceful-shutdown atomic WireEnvelope
// disk checkpointing (<dir>/checkpoint.json) and automatic resume on Engine.Run.
func WithCheckpointDir(dir string) Option {
	return func(c *engineConfig) {
		c.checkpointDir = strings.TrimSpace(dir)
	}
}

// WithCheckpointInterval sets the periodic checkpoint save interval when
// WithCheckpointDir is configured (defaults to 30s).
func WithCheckpointInterval(d time.Duration) Option {
	return func(c *engineConfig) {
		if d > 0 {
			c.checkpointInterval = d
		}
	}
}
