// Package anansi provides the zero-dependency core runtime, standalone HTTP
// client, security and protocol primitives, in-memory backends, and Service
// Provider Interfaces (SPIs) for the Anansi Spider distributed web crawling
// framework.
//
// Root package anansi depends strictly on the Go 1.27 standard library.
// Distributed and specialized backends live in independent extension modules:
//   - ext/redis: Cluster-sharded Mercator Frontier, Dual BloomFilter, GCRA/Slot RateLimiter (with SoftBlock AIMD parity), ProxyPool, AccountPool, DistributedLock, FreshnessStore, RobotsStore, StreamPipeline, DeadLetterSink, ResponseCache
//   - ext/sql: PostgreSQL (pgx/v5 UNNEST) and MySQL columnar Pipelines, TaskStore, BatchStore, and MySQLDistributedLock
//   - ext/mongo: MongoDB v2 chunked BulkWrite columnar Pipeline
//   - ext/tls: Browser TLS/HTTP2/HTTP3 fingerprint impersonation Downloader (bogdanfinn/tls-client) with SessionEvictor support
//   - ext/rod: Pooled headless Chromium RenderDownloader with localhost SSRF guard proxy, WireEnvelope RenderSpec (actions/XHR/screenshots), and ephemeral incognito StorageState
//   - ext/selector: Multi-charset CSS, XPath, JSON, Regex, JSONLD, MetaMap, bounded Markdown, and link extraction
//
// # Quickstart & Crawl Runtime (Data Plane)
//
// Define a crawl by implementing [Spider] (using [SeedURLs] or [SeedRequests]
// and registering [HandlerFunc] routes on [Router]), plus optional hooks
// ([RequestModifier], [Validator], [LifecycleHooks], [ExceptionHandler],
// [FailedHandler]). Execute single-node crawls via [NewAirSpider] or compose
// distributed backends via [NewEngine] and [Option] functions. Runtime control
// and resumable single-node execution are supported via [Engine.Pause],
// [Engine.Resume], [Engine.Paused], and atomic disk checkpoints
// ([WithCheckpointDir], [WithCheckpointInterval], [CheckpointSnapshot],
// [SaveCheckpoint], [LoadCheckpoint], [CheckpointFrontier],
// [CheckpointCooldownFrontier], [CheckpointFilter]).
// Inside handlers, [Scope] emits child requests ([Scope.EmitRequest]), columnar
// items ([Scope.EmitItem], [Scope.EmitUpdateItem]), sub-fetches ([Scope.Fetch]),
// and post-commit callbacks.
//
// # Standalone HTTP Client
//
// [Client] ([NewClient], [ClientOption], [CallOption]) exposes a requests-style
// outbound client ([Client.Get], [Client.Post], [Client.PostJSON], [Client.Do])
// and stdlib [Client.RoundTripper] / [Client.HTTPClient] adapters backed by any
// [Downloader], [Middleware] chain, [FallbackDownloader], [SafeDialer],
// [SessionPool] ([WithClientSessionPool]), and [EgressPlanner] without requiring
// a [Spider] or [Frontier]. Logical sessions passed via [CallSessionID]
// ([SessionIDMetaKey], [RequestSessionID]) isolate cookie jars, sticky browser
// identities, and cached responses.
//
// # Requests, Responses & Error Disposition
//
//   - Request, Depth & Crawl Budget: [Request], [NewRequest], [RequestOption], [MetaKey], [NewMetaKey], [BodyMode], [DepthMetaKey], [RequestDepth], [WithMaxDepth], [WithDepthPriority], [CrawlBudget], [WithCrawlBudget]
//   - Crawler Utility Helpers: [ParseCookieHeader], [ParseCURL], [StripTrackingParams], [CleanText], [ParseWebTime], [WebTimeOption], [WithWebTimeNow], [WithWebTimeLocation], [RetryDo]
//   - Response, Sitemap & Feed Helpers: [Response], [ParseSitemap], [SitemapEntry], [SitemapOption], [SitemapRequests], [ParseFeed], [FeedEntry], [FeedOption], [ExtractLinks], [ExtractAttrValues], [ResolveURL], [RegexFindFirst], [RegexFindAll], [RegexFindSubmatch], [ParseRetryAfter], [ResolveRetryAfter], [HasNoResponseBody]
//   - Error Classification, Soft-Blocks & Backoff: [Retry], [RetryError], [WithRetryAfter], [SoftBlock], [SoftBlockError], [IsSoftBlock], [SoftBlockOption], [WithSoftBlockDefer], [Fatal], [FatalError], [ErrDrop], [IsRetryable], [IsFatal], [IsDrop], [IsNonFallbackError], [RetryAfter], [ExponentialBackoff], [SleepContext]
//   - Closed-Component Sentinels: [ErrEngineClosed], [ErrDownloaderClosed], [ErrClientClosed], [ErrDeadLetterSinkClosed], [ErrFrontierClosed], [ErrFilterClosed], [ErrRateLimiterClosed], [ErrProxyPoolClosed], [ErrAccountPoolClosed], [ErrPipelineClosed], [ErrFreshnessStoreClosed], [ErrBlobStoreClosed]
//
// # Downloaders, Middlewares, Browser Identity & SSRF Defense
//
//   - Downloaders: [Downloader], [Attempt], [HTTPDownloader] ([NewHTTPDownloader]), [FallbackDownloader] ([NewFallbackDownloader], [DefaultShouldFallback])
//   - Middlewares: [Middleware], [Chain], [IdentityMiddleware], [RandomUAMiddleware], [ResponseClassifierMiddleware], [AntiBotClassifierMiddleware], [NewAntiBotClassifier], [AntiBotOption], [ConditionalFetchMiddleware], [AllowedHostsMiddleware], [BreakerMiddleware], [MemoryResponseCacheMiddleware], [BeforeRequest], [DefaultHeadersMiddleware], [SetHeadersMiddleware], [HeaderFuncMiddleware]
//   - Browser Identity: [BrowserProfile], [BuiltinProfiles], [ChromiumSecCHUA], [ChromeHeaderOrder], [FirefoxHeaderOrder], [SafariHeaderOrder], [DeriveSecFetchSite], [ParseAcceptLanguageTags], [ProfilePicker] ([NewProfilePicker]), [AcceptCHCache], [BrowserCategory], [RequestMode] ([ModeDocument], [ModeFetch], [ModeTransportOnly]), [CanonicalOrigin], [IsNavOnlyHeader], [IsFetchOverrideHeader]
//   - Security & Protocol Primitives: [SafeDialer] ([NewSafeDialer], [ResolveSafeDialer], [WithHappyEyeballsDelay], [ErrBlockedAddress], [IsBlockedIP]), [ValidateHTTPURL], [CanonicalHost], [DefaultBucketKeyFromURL], [ExtractTargetIPHost], [OverrideDialAddr], [CheckAllowedHost], [ErrHostNotAllowed], [CheckResponseContentType], [CheckContentType], [NormalizeContentTypePrefixes], [ErrDisallowedContentType], [DisallowedContentTypeError], [SameOrigin], [IsSensitiveAuthHeader], [AccountHeaderKeys], [StripSensitiveRedirectHeaders], [RedactURL], [DeriveProxyID], [RedactProxyID], [SanitizeURLError], [IsCacheableRequest], [IsCacheableResponse], [ResponseCacheKey]
//   - Discovery & Governance (Opt-In RFC 9309 Robots Guard — OFF by default): [RobotsGuard] ([NewRobotsGuard], [WithRobotsGuard]), [RobotsPolicy], [ParseRobotsTxt], [RobotsStore], [MemoryRobotsStore] ([NewMemoryRobotsStore]), [RobotsCacheEntry], [ErrRobotsDisallowed]
//   - Circuit Breaking: [HostBreaker] ([NewHostBreaker], [ErrHostCoolingDown])
//
// # Scheduling, Rate Limiting, Egress, Sessions & Account Pools
//
//   - Frontier & Deduplication: [Frontier], [CountingFrontier], [ResolveBucketKey], [Lease], [NackDecision], [NackAction], [Filter], [BloomMode], [DeadLetterSink], [DeadLetterRecord]
//   - Two-Phase Rate Limiting, Egress & Sessions: [EgressPlanner] ([NewEgressPlanner], [EgressPlanner.ObserveOutcome]), [EgressOutcome], [RateLimiter], [PacingPeeker], [PolicyProvider], [PolicyRegistry], [PolicyRule] ([WithRateLimit]), [RateRule], [RateScope], [ValidateRateRule], [StricterRateRule], [CompareRateConstraint], [ProxyPool], [ProxyEndpoint], [ScoredProxyCandidate], [SampleScoredProxies], [ComputeProxyScore], [SessionPool] ([NewSessionPool], [WithSessionPool]), [Session], [SessionEvictor]
//   - Credentialed Accounts: [AccountPool], [Account], [AccountLease], [AccountOutcome], [ReloginFunc], [WorkHoursWait]
//   - Built-in In-Memory Backends: [MemoryFrontier], [MemorySetFilter], [MemoryBloomFilter], [MemoryRateLimiter], [MemoryProxyPool], [MemoryAccountPool], [MemoryDeadLetterSink], [MemoryFreshnessStore], [MemoryRobotsStore]
//
// # Incremental Delta Crawling, Columnar Pipelines, Blobs & Wire Codec
//
//   - Incremental Delta Crawling: [FreshnessStore], [FreshnessEntry], [MemoryFreshnessStore] ([NewMemoryFreshnessStore]), [ConditionalFetchMiddleware] ([ConditionalOption]), [DeltaPipeline] ([NewDeltaPipeline], [DeltaPipelineOption])
//   - Pipelines: [Pipeline], [ItemBatch], [TableNamer], [WriteOp], [ColLookup], [NewColLookup], [ValidateItemBatch], [BuildItemBatch], [BuildItemBatchAny], [ItemFingerprint], [CSVPipeline] ([WithCSVMaxFileBytes], [WithCSVGzip]), [JSONLPipeline] ([WithJSONLMaxFileBytes], [WithJSONLGzip]), [ConsolePipeline]
//   - Streaming Blob Storage: [BlobStore], [FSBlobStore] ([NewFSBlobStore], [WithBlobMaxBytes], [WithBlobPermissions]), [BlobMeta], [ErrBlobStoreClosed], [ErrBlobTooLarge]
//   - Wire Envelope & JSON v2 Options: [WireEnvelope], [WireVersion], [MarshalWire], [UnmarshalWire], [JSONMarshalOptions], [JSONUnmarshalOptions]
//
// # Control Plane, Day-2 Ops & Observability
//
//   - Coordinators & Locks: [TaskCoordinator], [BatchCoordinator], [TaskStore], [TaskChildTracker], [TaskLeaseExtender], [BatchStore], [SeedTask], [BatchRecord], [DistributedLock], [EventListener]
//   - Metrics, Latency Histograms, Admin HTTP & Alerting: [Metrics], [RuntimeStats], [StatsSnapshot], [LatencyBucket], [NewAdminHandler] ([AdminOption], [WithAdminEngine], [WithAdminBearerToken]), [HealthMonitor], [Notifier], [WebhookNotifier], [FeishuNotifier], [DingTalkNotifier], [WeComNotifier], [RateLimitedNotifier]
package anansi
