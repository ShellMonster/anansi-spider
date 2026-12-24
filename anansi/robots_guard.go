package anansi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	defaultRobotsUserAgent    = "AnansiSpider"
	defaultRobotsTTL          = 1 * time.Hour
	defaultRobotsErrorTTL     = 60 * time.Second
	defaultRobotsMaxBodyBytes = 500 * 1024 // RFC 9309 §2.5: 500 KiB limit
	defaultRobotsFetchTimeout = 10 * time.Second
)

// RobotsGuardOption configures a RobotsGuard created by NewRobotsGuard.
type RobotsGuardOption func(*RobotsGuard)

// WithRobotsUserAgent sets the crawler User-Agent token matched against
// robots.txt groups and sent when fetching /robots.txt.
func WithRobotsUserAgent(ua string) RobotsGuardOption {
	return func(g *RobotsGuard) {
		if ua != "" {
			g.userAgent = ua
		}
	}
}

// WithRobotsStore sets the RobotsStore cache backing RobotsGuard. Defaults to
// a bounded 4,096-origin MemoryRobotsStore.
func WithRobotsStore(store RobotsStore) RobotsGuardOption {
	return func(g *RobotsGuard) {
		if store != nil {
			g.store = store
		}
	}
}

// WithRobotsTTL sets the cache TTL for fetched robots.txt entries (default 1h).
func WithRobotsTTL(ttl time.Duration) RobotsGuardOption {
	return func(g *RobotsGuard) {
		if ttl > 0 {
			g.ttl = ttl
		}
	}
}

// WithRobotsFailOpen controls behavior on 5xx, 429, or transport errors when
// fetching /robots.txt. Defaults to true per RFC 9309 (fail-open). Set false
// to fail closed with ErrRobotsDisallowed. SSRF blocks (ErrBlockedAddress)
// always fail closed regardless of this setting.
func WithRobotsFailOpen(failOpen bool) RobotsGuardOption {
	return func(g *RobotsGuard) {
		g.failOpen = failOpen
	}
}

// WithRobotsRespectCrawlDelay enables enforcing robots.txt Crawl-delay values
// as a pre-slot per-origin pacing floor (outside AcquireSlot per Invariant 1).
func WithRobotsRespectCrawlDelay(respect bool) RobotsGuardOption {
	return func(g *RobotsGuard) {
		g.respectCrawlDelay = respect
	}
}

// WithRobotsMaxBodyBytes overrides the maximum bytes read from /robots.txt
// responses (default 500 KiB per RFC 9309 §2.5).
func WithRobotsMaxBodyBytes(limit int64) RobotsGuardOption {
	return func(g *RobotsGuard) {
		if limit > 0 {
			g.maxBodyBytes = limit
		}
	}
}

// WithRobotsFetchTimeout sets the detached timeout bounding each coalesced
// /robots.txt fetch (default 10s).
func WithRobotsFetchTimeout(timeout time.Duration) RobotsGuardOption {
	return func(g *RobotsGuard) {
		if timeout > 0 {
			g.fetchTimeout = timeout
		}
	}
}

type robotsFlight struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	entry   *RobotsCacheEntry
	err     error
}

// RobotsGuard enforces opt-in, pre-slot RFC 9309 robots.txt compliance in
// Engine when configured via WithRobotsGuard. Engine makes zero /robots.txt
// requests when WithRobotsGuard is omitted.
type RobotsGuard struct {
	userAgent         string
	store             RobotsStore
	ttl               time.Duration
	failOpen          bool
	respectCrawlDelay bool
	maxBodyBytes      int64
	fetchTimeout      time.Duration

	flightMu sync.Mutex
	flights  map[string]*robotsFlight

	delays *robotsDelayTracker
}

// NewRobotsGuard constructs an opt-in pre-slot RFC 9309 RobotsGuard.
func NewRobotsGuard(opts ...RobotsGuardOption) *RobotsGuard {
	g := &RobotsGuard{
		userAgent:    defaultRobotsUserAgent,
		ttl:          defaultRobotsTTL,
		failOpen:     true,
		maxBodyBytes: defaultRobotsMaxBodyBytes,
		fetchTimeout: defaultRobotsFetchTimeout,
		flights:      make(map[string]*robotsFlight),
		delays:       newRobotsDelayTracker(defaultRobotsMaxEntries),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(g)
		}
	}
	if g.store == nil {
		g.store = NewMemoryRobotsStore(defaultRobotsMaxEntries)
	}
	return g
}

type robotsFetchFunc func(ctx context.Context, robotsURL, userAgent string, maxBodyBytes int64) (statusCode int, body []byte, err error)

func (g *RobotsGuard) evaluate(ctx context.Context, rawURL string, fetchFn robotsFetchFunc) (*RobotsPolicy, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	rawURL = strings.TrimSpace(rawURL)
	origin, ok := CanonicalOrigin(rawURL)
	if !ok {
		return nil, "", nil
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, "", nil
	}

	entry, err := g.getOrFetch(ctx, origin, fetchFn)
	if err != nil {
		return nil, origin, err
	}
	policy := g.policyFromEntry(entry)
	if !policy.Allowed(u.RequestURI()) {
		return policy, origin, fmt.Errorf("%w: %s", ErrRobotsDisallowed, RedactURL(rawURL))
	}
	return policy, origin, nil
}

func (g *RobotsGuard) getOrFetch(ctx context.Context, origin string, fetchFn robotsFetchFunc) (*RobotsCacheEntry, error) {
	if entry, hit, err := g.store.Get(ctx, origin); err == nil && hit && entry != nil {
		if entry.ExpiresAt.IsZero() || time.Now().Before(entry.ExpiresAt) {
			return entry, nil
		}
	} else if err != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	g.flightMu.Lock()
	flight, ok := g.flights[origin]
	if ok {
		flight.waiters++
		g.flightMu.Unlock()
	} else {
		detached := context.WithoutCancel(ctx)
		flightCtx, flightCancel := context.WithTimeout(detached, g.fetchTimeout)
		flight = &robotsFlight{
			done:    make(chan struct{}),
			cancel:  flightCancel,
			waiters: 1,
		}
		g.flights[origin] = flight
		g.flightMu.Unlock()

		go g.runFlight(flightCtx, flightCancel, origin, fetchFn, flight)
	}

	select {
	case <-flight.done:
		return flight.entry, flight.err
	case <-ctx.Done():
		var cancel context.CancelFunc
		g.flightMu.Lock()
		flight.waiters--
		if flight.waiters == 0 {
			if g.flights[origin] == flight {
				delete(g.flights, origin)
			}
			cancel = flight.cancel
		}
		g.flightMu.Unlock()
		if cancel != nil {
			cancel()
		}
		return nil, ctx.Err()
	}
}

func (g *RobotsGuard) runFlight(
	flightCtx context.Context,
	flightCancel context.CancelFunc,
	origin string,
	fetchFn robotsFetchFunc,
	flight *robotsFlight,
) {
	defer flightCancel()

	entry, hardErr := g.fetchAndClassify(flightCtx, origin, fetchFn)
	if hardErr == nil && entry != nil {
		ttl := time.Until(entry.ExpiresAt)
		if ttl <= 0 {
			ttl = g.ttl
		}
		storeCtx, storeCancel := context.WithTimeout(context.Background(), shutdownCleanupTimeout)
		_ = g.store.Set(storeCtx, origin, entry, ttl)
		storeCancel()
	}

	g.flightMu.Lock()
	if g.flights[origin] == flight {
		delete(g.flights, origin)
	}
	flight.entry = entry
	flight.err = hardErr
	close(flight.done)
	g.flightMu.Unlock()
}

func (g *RobotsGuard) fetchAndClassify(ctx context.Context, origin string, fetchFn robotsFetchFunc) (*RobotsCacheEntry, error) {
	statusCode, body, err := fetchFn(ctx, origin+"/robots.txt", g.userAgent, g.maxBodyBytes)
	now := time.Now()
	errTTL := min(g.ttl, defaultRobotsErrorTTL)
	if errTTL <= 0 {
		errTTL = defaultRobotsErrorTTL
	}

	if err != nil {
		// Never fail-open past SSRF or host allowlist violations.
		if errors.Is(err, ErrBlockedAddress) || errors.Is(err, ErrHostNotAllowed) {
			return nil, err
		}
		if errors.Is(ctx.Err(), context.Canceled) && errors.Is(err, context.Canceled) {
			return nil, ctx.Err()
		}
		return &RobotsCacheEntry{
			DisallowAll: !g.failOpen,
			FetchedAt:   now,
			ExpiresAt:   now.Add(errTTL),
		}, nil
	}

	switch {
	case statusCode >= 200 && statusCode < 300:
		return &RobotsCacheEntry{
			Body:       body,
			StatusCode: statusCode,
			FetchedAt:  now,
			ExpiresAt:  now.Add(g.ttl),
		}, nil
	case statusCode >= 400 && statusCode < 500 && statusCode != http.StatusTooManyRequests:
		// RFC 9309 §2.3.1.3: 4xx (except 429) means unavailable -> allow all.
		return &RobotsCacheEntry{
			StatusCode: statusCode,
			FetchedAt:  now,
			ExpiresAt:  now.Add(g.ttl),
		}, nil
	default:
		// RFC 9309 §2.3.1.4: 5xx / 429 / unexpected -> failOpen or failClosed.
		return &RobotsCacheEntry{
			StatusCode:  statusCode,
			DisallowAll: !g.failOpen,
			FetchedAt:   now,
			ExpiresAt:   now.Add(errTTL),
		}, nil
	}
}

func (g *RobotsGuard) policyFromEntry(entry *RobotsCacheEntry) *RobotsPolicy {
	if entry == nil {
		return &RobotsPolicy{}
	}
	if entry.DisallowAll {
		return disallowAllRobotsPolicy()
	}
	if len(entry.Body) == 0 {
		return &RobotsPolicy{}
	}
	return ParseRobotsTxt(entry.Body, g.userAgent)
}

func (g *RobotsGuard) reserveCrawlDelay(origin string, delay, maxInlineWait time.Duration) (time.Duration, bool) {
	return g.delays.reserve(origin, delay, maxInlineWait)
}
