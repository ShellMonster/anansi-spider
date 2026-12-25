package sql

import (
	"fmt"
	"time"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
)

const (
	frontierStateReady    int16 = 0
	frontierStateInFlight int16 = 1

	defaultFrontierLeaseTTL = 30 * time.Second
)

// immediateReadyAt is the sentinel ready_at timestamp written for immediately
// eligible Frontier rows (PushBatch and non-delayed NackBatch). Using Unix
// epoch avoids wall-clock/NTP skew and PopParams{Now} mismatches.
var immediateReadyAt = time.Unix(0, 0).UTC()

// ceilToMicrosecond rounds t upward to the next microsecond boundary in UTC
// when t has sub-microsecond nanoseconds, leaving exact microsecond timestamps
// unchanged. Both PostgreSQL TIMESTAMPTZ and MySQL DATETIME(6) truncate
// sub-microsecond nanoseconds; ceiling future deadlines prevents premature
// expiry on read-back.
func ceilToMicrosecond(t time.Time) time.Time {
	u := t.UTC()
	if rem := u.Nanosecond() % int(time.Microsecond); rem != 0 {
		u = u.Add(time.Microsecond - time.Duration(rem))
	}
	return u
}

// FrontierOption configures PostgresFrontier and MySQLFrontier.
type FrontierOption func(*frontierConfig)

type frontierConfig struct {
	requestsTable   string
	bucketsTable    string
	policy          anansi.PolicyProvider
	nowFn           func() time.Time
	defaultLeaseTTL time.Duration
}

// WithFrontierTable overrides DefaultFrontierRequestsTable
// ("anansi_frontier_requests"). Validated against SQL injection via QuoteTable.
func WithFrontierTable(table string) FrontierOption {
	return func(c *frontierConfig) {
		c.requestsTable = table
	}
}

// WithFrontierBucketsTable overrides DefaultFrontierBucketsTable
// ("anansi_frontier_buckets"). Validated against SQL injection via QuoteTable.
func WithFrontierBucketsTable(table string) FrontierOption {
	return func(c *frontierConfig) {
		c.bucketsTable = table
	}
}

// WithFrontierPolicy sets an optional PolicyProvider used to resolve bucket
// keys for requests whose Request.BucketKey is empty.
func WithFrontierPolicy(policy anansi.PolicyProvider) FrontierOption {
	return func(c *frontierConfig) {
		c.policy = policy
	}
}

// WithFrontierClock overrides the clock used for lease calculation, expiry
// checks, and timestamps. Defaults to time.Now.
func WithFrontierClock(fn func() time.Time) FrontierOption {
	return func(c *frontierConfig) {
		if fn != nil {
			c.nowFn = fn
		}
	}
}

// WithFrontierDefaultLeaseTTL sets the fallback lease duration used when
// PopParams.LeaseTTL or ExtendBatch ttl <= 0. Defaults to 30s.
func WithFrontierDefaultLeaseTTL(ttl time.Duration) FrontierOption {
	return func(c *frontierConfig) {
		if ttl > 0 {
			c.defaultLeaseTTL = ttl
		}
	}
}

type resolvedFrontierConfig struct {
	spider          string
	quotedRequests  string
	quotedBuckets   string
	policy          anansi.PolicyProvider
	nowFn           func() time.Time
	defaultLeaseTTL time.Duration
}

func resolveFrontierConfig(dialect Dialect, spider string, opts ...FrontierOption) (resolvedFrontierConfig, error) {
	cfg := frontierConfig{
		defaultLeaseTTL: defaultFrontierLeaseTTL,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	quotedReq, nowFn, err := resolveStoreTableAndClock(dialect, cfg.requestsTable, DefaultFrontierRequestsTable, cfg.nowFn)
	if err != nil {
		return resolvedFrontierConfig{}, err
	}
	bucketsTable := cfg.bucketsTable
	if bucketsTable == "" {
		bucketsTable = DefaultFrontierBucketsTable
	}
	quotedBuckets, err := QuoteTable(dialect, bucketsTable)
	if err != nil {
		return resolvedFrontierConfig{}, err
	}
	return resolvedFrontierConfig{
		spider:          normalizeSpiderName(spider),
		quotedRequests:  quotedReq,
		quotedBuckets:   quotedBuckets,
		policy:          cfg.policy,
		nowFn:           nowFn,
		defaultLeaseTTL: cfg.defaultLeaseTTL,
	}, nil
}

type preparedFrontierReq struct {
	id          string
	bucketKey   string
	fingerprint string
	priority    int64
	payload     []byte
}

func prepareFrontierPushBatch(reqs []*anansi.Request, policy anansi.PolicyProvider) ([]preparedFrontierReq, error) {
	out := make([]preparedFrontierReq, 0, len(reqs))
	seenIDs := make(map[string]struct{}, len(reqs))
	seenFPs := make(map[string]struct{}, len(reqs))
	for _, r := range reqs {
		if r == nil {
			continue
		}
		cp := r.CloneForAttempt()
		if cp.ID == "" {
			cp.ID = uuid.NewV7().String()
		}
		var fp string
		if cp.FilterRepeat {
			var err error
			fp, err = cp.Fingerprint()
			if err != nil {
				return nil, fmt.Errorf("anansi/sql: fingerprint frontier request %q: %w", cp.ID, err)
			}
		}
		if _, dupID := seenIDs[cp.ID]; dupID {
			continue
		}
		if fp != "" {
			if _, dupFP := seenFPs[fp]; dupFP {
				continue
			}
		}
		bk := anansi.ResolveBucketKey(cp, policy)
		cp.BucketKey = bk
		wire, err := anansi.MarshalWire(cp)
		if err != nil {
			return nil, fmt.Errorf("anansi/sql: marshal frontier request %q: %w", cp.ID, err)
		}
		seenIDs[cp.ID] = struct{}{}
		if fp != "" {
			seenFPs[fp] = struct{}{}
		}
		out = append(out, preparedFrontierReq{
			id:          cp.ID,
			bucketKey:   bk,
			fingerprint: fp,
			priority:    int64(cp.Priority),
			payload:     wire,
		})
	}
	return out, nil
}

type pickedFrontierRow struct {
	reqID      string
	bucketKey  string
	state      int16
	deliveries int
	failures   int
	payload    []byte
}

func scanPickedFrontierRow(scan func(dest ...any) error) (pickedFrontierRow, error) {
	var row pickedFrontierRow
	if err := scan(
		&row.reqID,
		&row.bucketKey,
		&row.state,
		&row.deliveries,
		&row.failures,
		&row.payload,
	); err != nil {
		return pickedFrontierRow{}, err
	}
	return row, nil
}

func decodePickedFrontierLease(row pickedFrontierRow, token string) (anansi.Lease, error) {
	req, err := anansi.UnmarshalWire[*anansi.Request](row.payload)
	if err != nil {
		return anansi.Lease{}, fmt.Errorf("anansi/sql: unmarshal frontier request %q: %w", row.reqID, err)
	}
	if req == nil {
		return anansi.Lease{}, fmt.Errorf("anansi/sql: frontier request %q decoded to nil", row.reqID)
	}
	req.ID = row.reqID
	req.BucketKey = row.bucketKey

	failures := row.failures
	if row.state == frontierStateInFlight {
		failures++
	}
	return anansi.Lease{
		ID:         row.reqID,
		BucketKey:  row.bucketKey,
		Token:      token,
		Deliveries: row.deliveries + 1,
		Failures:   failures,
		Request:    req,
	}, nil
}

func resolvePopTiming(params anansi.PopParams, nowFn func() time.Time, defaultTTL time.Duration) (time.Time, time.Time) {
	now := params.Now
	if now.IsZero() {
		now = nowFn()
	}
	now = now.UTC()
	ttl := params.LeaseTTL
	if ttl <= 0 {
		ttl = defaultTTL
	}
	return now, ceilToMicrosecond(now.Add(ttl))
}

func resolveNackReadyAt(now time.Time, delay time.Duration) time.Time {
	if delay <= 0 {
		return immediateReadyAt
	}
	return ceilToMicrosecond(now.Add(delay))
}

func extractRequestURLFromWire(payload []byte) (string, bool) {
	if len(payload) == 0 {
		return "", false
	}
	req, err := anansi.UnmarshalWire[*anansi.Request](payload)
	if err != nil || req == nil {
		return "", false
	}
	return req.URL, true
}

func prepareNackRetryUpdate(
	d anansi.NackDecision,
	policy anansi.PolicyProvider,
	loadOrigURL func() (string, bool),
) (bucketKey, fingerprint string, priority int64, payload []byte, hasReq bool, err error) {
	if d.Lease.Request == nil {
		return "", "", 0, nil, false, nil
	}
	cp := d.Lease.Request.CloneForAttempt()
	cp.ID = d.Lease.ID

	switch {
	case cp.BucketKey == "":
		cp.BucketKey = anansi.ResolveBucketKey(cp, policy)
	case cp.BucketKey == d.Lease.BucketKey:
		// Detect callers who cloned Lease.Request and mutated URL while leaving
		// the inherited BucketKey intact, without clobbering an explicit custom
		// BucketKey when the URL is unchanged (matching MemoryFrontier/Redis).
		probe := *cp
		probe.BucketKey = ""
		if candidateBK := anansi.ResolveBucketKey(&probe, policy); candidateBK != d.Lease.BucketKey {
			if loadOrigURL != nil {
				if origURL, ok := loadOrigURL(); ok && origURL != cp.URL {
					cp.BucketKey = candidateBK
				}
			}
		}
	}

	var fp string
	if cp.FilterRepeat {
		fp, err = cp.Fingerprint()
		if err != nil {
			return "", "", 0, nil, false, fmt.Errorf("anansi/sql: fingerprint retry request %q: %w", d.Lease.ID, err)
		}
	}

	wire, err := anansi.MarshalWire(cp)
	if err != nil {
		return "", "", 0, nil, false, fmt.Errorf("anansi/sql: marshal retry request %q: %w", d.Lease.ID, err)
	}
	return cp.BucketKey, fp, int64(cp.Priority), wire, true, nil
}
