package anansi_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/internal/schema"
)

func TestSSOT01_AccountHeaderKeysAndIsSensitiveAuthHeader(t *testing.T) {
	if got := anansi.AccountHeaderKeys(nil); got != nil {
		t.Fatalf("AccountHeaderKeys(nil) = %v, want nil", got)
	}
	req := anansi.NewRequest("https://api.example.com/v1")
	if got := anansi.AccountHeaderKeys(req); got != nil {
		t.Fatalf("AccountHeaderKeys(no meta) = %v, want nil", got)
	}
	if err := req.SetMeta(anansi.NewMetaKey[[]string]("_anansi_account_header_keys"), []string{"X-Tenant-Key", "X-Custom-Authz"}); err != nil {
		t.Fatalf("SetMeta: %v", err)
	}
	keys := anansi.AccountHeaderKeys(req)
	if len(keys) != 2 || keys[0] != "X-Tenant-Key" || keys[1] != "X-Custom-Authz" {
		t.Fatalf("AccountHeaderKeys = %v, want [X-Tenant-Key X-Custom-Authz]", keys)
	}
	// Returned slice must be defensive copy.
	keys[0] = "Mutated"
	if got := anansi.AccountHeaderKeys(req); got[0] != "X-Tenant-Key" {
		t.Fatalf("AccountHeaderKeys was mutated: %v", got)
	}

	if anansi.IsSensitiveAuthHeader("X-Tenant-Key") {
		t.Fatal("X-Tenant-Key should not be sensitive without extraKeys")
	}
	if !anansi.IsSensitiveAuthHeader("x-tenant-key", anansi.AccountHeaderKeys(req)...) {
		t.Fatal("IsSensitiveAuthHeader should match case-insensitively via extraKeys")
	}
	if !anansi.IsSensitiveAuthHeader("Authorization") || !anansi.IsSensitiveAuthHeader("X-Csrf-Token") {
		t.Fatal("expected standard sensitive headers to match")
	}
}

func TestSSOT02_ProxyIDDerivationRedactionAndSanitizeURLError(t *testing.T) {
	if got := anansi.DeriveProxyID("http://proxy.example.com:8080"); got != "http://proxy.example.com:8080" {
		t.Fatalf("plain proxy ID = %q", got)
	}
	cred1 := "http://alice:secret1@proxy.example.com:8080"
	cred2 := "http://bob:secret2@proxy.example.com:8080"
	id1 := anansi.DeriveProxyID(cred1)
	id2 := anansi.DeriveProxyID(cred2)
	if strings.Contains(id1, "alice") || strings.Contains(id1, "secret1") {
		t.Fatalf("DeriveProxyID leaked credentials: %q", id1)
	}
	if !strings.HasPrefix(id1, "http://proxy.example.com:8080#") || len(strings.TrimPrefix(id1, "http://proxy.example.com:8080#")) != 16 {
		t.Fatalf("unexpected derived proxy ID format: %q", id1)
	}
	if id1 == id2 {
		t.Fatalf("distinct credentials on same host produced identical proxy IDs: %q", id1)
	}
	// Malformed password containing '@' must not leak trailing password characters.
	malformed := "http://user:p@ssword@proxy.example.com:8080"
	idMal := anansi.DeriveProxyID(malformed)
	if strings.Contains(idMal, "ssword") || strings.Contains(idMal, "user") {
		t.Fatalf("DeriveProxyID(malformed) leaked credentials: %q", idMal)
	}

	if got := anansi.RedactProxyID("plain-id"); got != "plain-id" {
		t.Fatalf("RedactProxyID(plain) = %q", got)
	}
	if got := anansi.RedactProxyID(cred1); strings.Contains(got, "secret1") {
		t.Fatalf("RedactProxyID leaked secret: %q", got)
	}

	baseSentinel := errors.New("dial tcp refused")
	ue := &url.Error{Op: "Get", URL: cred1, Err: baseSentinel}
	sanitized := anansi.SanitizeURLError(ue, cred1)
	if strings.Contains(sanitized.Error(), "secret1") || strings.Contains(sanitized.Error(), "alice") {
		t.Fatalf("SanitizeURLError(*url.Error) leaked creds: %q", sanitized.Error())
	}
	if !errors.Is(sanitized, baseSentinel) {
		t.Fatal("SanitizeURLError broke errors.Is chain")
	}

	rawErr := fmt.Errorf("connect proxy %s: %w", cred1, baseSentinel)
	sanitizedRaw := anansi.SanitizeURLError(rawErr, cred1)
	if strings.Contains(sanitizedRaw.Error(), "secret1") {
		t.Fatalf("SanitizeURLError(wrapped) leaked creds: %q", sanitizedRaw.Error())
	}
	if !errors.Is(sanitizedRaw, baseSentinel) {
		t.Fatal("SanitizeURLError(wrapped) broke errors.Is chain")
	}

	// Wiring check: MemoryProxyPool.Add + PolicyRegistry.ResolveConstraints must never expose credentials.
	pool := anansi.NewMemoryProxyPool([]anansi.ProxyEndpoint{{URL: cred1}})
	t.Cleanup(func() { _ = pool.Close() })
	cands, err := pool.SampleCandidates(context.Background(), "example.com", 1)
	if err != nil || len(cands) != 1 {
		t.Fatalf("SampleCandidates = (%v, %v)", cands, err)
	}
	if cands[0].ID != id1 || strings.Contains(cands[0].ID, "secret1") {
		t.Fatalf("MemoryProxyPool.Add ID = %q, want %q", cands[0].ID, id1)
	}

	reg := anansi.NewPolicyRegistry().
		EgressIPRule(anansi.RateRule{Rate: 5, Burst: 5}).
		EgressDomainRule(anansi.RateRule{Rate: 2, Burst: 2})
	cs := reg.ResolveConstraints(anansi.NewRequest("https://example.com"), &anansi.ProxyEndpoint{URL: cred1}, "")
	for _, c := range cs {
		if strings.Contains(c.Key, "secret1") || strings.Contains(c.Key, "alice") {
			t.Fatalf("PolicyRegistry leaked proxy credentials in constraint key: %q", c.Key)
		}
	}
}

func TestSSOT03_ResponseCacheEligibilityAndSessionIsolation(t *testing.T) {
	pubReq := anansi.NewRequest("https://example.com/public")
	if !anansi.IsCacheableRequest(pubReq, false) {
		t.Fatal("public GET request must be cacheable")
	}
	if anansi.IsCacheableRequest(anansi.NewRequest("https://example.com/post", anansi.WithMethod(http.MethodPost)), false) {
		t.Fatal("POST request must not be cacheable")
	}

	sessReqA := anansi.NewRequest("https://example.com/data")
	_ = sessReqA.SetMeta(anansi.SessionIDMetaKey, "sess-a")
	sessReqB := anansi.NewRequest("https://example.com/data")
	_ = sessReqB.SetMeta(anansi.SessionIDMetaKey, "sess-b")
	if anansi.IsCacheableRequest(sessReqA, false) {
		t.Fatal("session-scoped request must bypass cache when allowAuth=false")
	}
	if !anansi.IsCacheableRequest(sessReqA, true) {
		t.Fatal("session-scoped request must be cacheable when allowAuth=true")
	}
	keyA, err := anansi.ResponseCacheKey(sessReqA, true)
	if err != nil {
		t.Fatalf("ResponseCacheKey(A): %v", err)
	}
	keyB, err := anansi.ResponseCacheKey(sessReqB, true)
	if err != nil {
		t.Fatalf("ResponseCacheKey(B): %v", err)
	}
	if keyA == keyB {
		t.Fatalf("distinct sessions shared ResponseCacheKey: %q", keyA)
	}

	// Custom AccountHeaderKeys must also trigger auth isolation.
	acctHdrReq := anansi.NewRequest("https://example.com/data", anansi.WithHeader("X-Tenant-Secret", "t1"))
	_ = acctHdrReq.SetMeta(anansi.NewMetaKey[[]string]("_anansi_account_header_keys"), []string{"X-Tenant-Secret"})
	if anansi.IsCacheableRequest(acctHdrReq, false) {
		t.Fatal("request with AccountHeaderKeys must bypass cache when allowAuth=false")
	}

	// Set-Cookie response blocked unless allowAuth=true.
	scResp := &anansi.Response{StatusCode: 200, Headers: http.Header{"Set-Cookie": {"sid=1"}}}
	if anansi.IsCacheableResponse(scResp, false) {
		t.Fatal("Set-Cookie response must not be cacheable when allowAuth=false")
	}
	if !anansi.IsCacheableResponse(scResp, true) {
		t.Fatal("Set-Cookie response should be cacheable when allowAuth=true")
	}

	// Middleware end-to-end check for session isolation.
	var calls atomic.Int32
	mw := anansi.MemoryResponseCacheMiddleware(time.Minute, anansi.WithResponseCacheAuthenticated(true))
	dl := mw(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		n := calls.Add(1)
		return &anansi.Response{
			Request:    attempt.Request,
			StatusCode: 200,
			URL:        attempt.Request.URL,
			Body:       []byte(fmt.Sprintf("%s-%d", anansi.RequestSessionID(attempt.Request), n)),
		}, nil
	})
	rA1, _ := dl(context.Background(), &anansi.Attempt{Request: sessReqA})
	rB1, _ := dl(context.Background(), &anansi.Attempt{Request: sessReqB})
	rA2, _ := dl(context.Background(), &anansi.Attempt{Request: sessReqA})
	if string(rA1.Body) != "sess-a-1" || string(rB1.Body) != "sess-b-2" || string(rA2.Body) != "sess-a-1" || !rA2.FromCache {
		t.Fatalf("unexpected cache bodies: A1=%q B1=%q A2=%q fromCache=%v", rA1.Body, rB1.Body, rA2.Body, rA2.FromCache)
	}
}

func TestSSOT04_ChromiumSecCHUAGreaseVectors(t *testing.T) {
	cases := []struct {
		brand    string
		major    string
		full     string
		wantUA   string
		wantFull string
	}{
		{
			brand:    "Google Chrome",
			major:    "131",
			full:     "131.0.6778.205",
			wantUA:   `"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"`,
			wantFull: `"Google Chrome";v="131.0.6778.205", "Chromium";v="131.0.6778.205", "Not_A Brand";v="24.0.0.0"`,
		},
		{
			brand:    "Google Chrome",
			major:    "132",
			full:     "132.0.6834.160",
			wantUA:   `"Not A(Brand";v="8", "Chromium";v="132", "Google Chrome";v="132"`,
			wantFull: `"Not A(Brand";v="8.0.0.0", "Chromium";v="132.0.6834.160", "Google Chrome";v="132.0.6834.160"`,
		},
		{
			brand:    "Google Chrome",
			major:    "133",
			full:     "133.0.6943.127",
			wantUA:   `"Not(A:Brand";v="99", "Google Chrome";v="133", "Chromium";v="133"`,
			wantFull: `"Not(A:Brand";v="99.0.0.0", "Google Chrome";v="133.0.6943.127", "Chromium";v="133.0.6943.127"`,
		},
		{
			brand:    "Google Chrome",
			major:    "134",
			full:     "134.0.6998.89",
			wantUA:   `"Chromium";v="134", "Not:A-Brand";v="24", "Google Chrome";v="134"`,
			wantFull: `"Chromium";v="134.0.6998.89", "Not:A-Brand";v="24.0.0.0", "Google Chrome";v="134.0.6998.89"`,
		},
		{
			brand:    "Microsoft Edge",
			major:    "132",
			full:     "132.0.2957.140",
			wantUA:   `"Not A(Brand";v="8", "Chromium";v="132", "Microsoft Edge";v="132"`,
			wantFull: `"Not A(Brand";v="8.0.0.0", "Chromium";v="132.0.2957.140", "Microsoft Edge";v="132.0.2957.140"`,
		},
	}
	for _, tc := range cases {
		gotUA, gotFull := anansi.ChromiumSecCHUA(tc.brand, tc.major, tc.full)
		if gotUA != tc.wantUA {
			t.Errorf("%s %s Sec-CH-UA =\n  %s\nwant:\n  %s", tc.brand, tc.major, gotUA, tc.wantUA)
		}
		if gotFull != tc.wantFull {
			t.Errorf("%s %s Full-Version-List =\n  %s\nwant:\n  %s", tc.brand, tc.major, gotFull, tc.wantFull)
		}
	}

	// Verify BuiltinProfiles Chrome 131/132/134 match ChromiumSecCHUA (no Chrome 130 drift).
	for _, p := range anansi.BuiltinProfiles(anansi.CategoryChrome) {
		major, _, _ := strings.Cut(p.Version, ".")
		wantUA, wantFull := anansi.ChromiumSecCHUA("Google Chrome", major, p.Version)
		if got := p.Headers["Sec-Ch-Ua"]; got != wantUA {
			t.Fatalf("profile %s Sec-Ch-Ua = %q, want %q", p.Name, got, wantUA)
		}
		if got := p.HighEntropyHints["Sec-Ch-Ua-Full-Version-List"]; got != wantFull {
			t.Fatalf("profile %s Full-Version-List = %q, want %q", p.Name, got, wantFull)
		}
	}
}

func TestSSOT05_RateLimitRulesAndMemoryRateLimiterR06AndAIMDClamp(t *testing.T) {
	if got := anansi.ScopeAccountDomain.String(); got != "account_domain" {
		t.Fatalf("ScopeAccountDomain.String() = %q", got)
	}
	if err := anansi.ValidateRateRule(anansi.RateRule{Rate: -1}); err == nil {
		t.Fatal("expected ValidateRateRule to reject negative Rate")
	}
	if err := anansi.ValidateRateRule(anansi.RateRule{
		Rate:     10,
		Adaptive: anansi.AdaptiveConfig{Enabled: true, MinRate: 8, MaxRate: 4},
	}); err == nil {
		t.Fatal("expected ValidateRateRule to reject MinRate > MaxRate")
	}

	// R-06: StricterRateRule merges all 5 Adaptive fields + clamps to merged Rate + merges intervals.
	a := anansi.RateRule{
		Rate:        20,
		MinInterval: 100 * time.Millisecond,
		MaxInterval: 200 * time.Millisecond,
		Adaptive: anansi.AdaptiveConfig{
			Enabled:        true,
			MinRate:        5,
			MaxRate:        20,
			Beta:           0.7,
			AdditiveStep:   2.0,
			CooldownWindow: 1 * time.Second,
		},
	}
	b := anansi.RateRule{
		Rate:        4,
		MinInterval: 300 * time.Millisecond,
		MaxInterval: 250 * time.Millisecond,
		Adaptive: anansi.AdaptiveConfig{
			Enabled:        true,
			MinRate:        3,
			MaxRate:        15,
			Beta:           0.5,
			AdditiveStep:   0.5,
			CooldownWindow: 5 * time.Second,
		},
	}
	merged := anansi.StricterRateRule(a, b)
	if merged.Rate != 4 || merged.Adaptive.MaxRate != 4 || merged.Adaptive.MinRate != 3 ||
		merged.Adaptive.Beta != 0.5 || merged.Adaptive.AdditiveStep != 0.5 || merged.Adaptive.CooldownWindow != 5*time.Second ||
		merged.MinInterval != 300*time.Millisecond || merged.MaxInterval != 300*time.Millisecond {
		t.Fatalf("unexpected StricterRateRule result: %+v", merged)
	}

	// EffectiveAdaptiveBounds clamps inverted MinRate > MaxRate.
	minR, maxR, _, _, ok := (anansi.RateRule{
		Rate:     10,
		Adaptive: anansi.AdaptiveConfig{Enabled: true, MinRate: 12, MaxRate: 6},
	}).EffectiveAdaptiveBounds()
	if !ok || minR != 6 || maxR != 6 {
		t.Fatalf("EffectiveAdaptiveBounds = (%v, %v, %v), want (6, 6, true)", minR, maxR, ok)
	}

	// MemoryRateLimiter.Observe with duplicate constraints enforces R-06 clamp + inverted MinRate clamp.
	rl := anansi.NewMemoryRateLimiter()
	t.Cleanup(func() { _ = rl.Close() })
	c1 := anansi.RateConstraint{Scope: anansi.ScopeDomain, Key: "r06.example.com", Rule: a}
	c2 := anansi.RateConstraint{Scope: anansi.ScopeDomain, Key: "r06.example.com", Rule: b}
	if err := rl.Observe(context.Background(), anansi.RateFeedback{
		Constraints: []anansi.RateConstraint{c1, c2},
		StatusCode:  200,
	}); err != nil {
		t.Fatalf("Observe(R-06): %v", err)
	}
	if eff, ok := rl.EffectiveRate(anansi.ScopeDomain, "r06.example.com"); !ok || eff > 4.0 {
		t.Fatalf("EffectiveRate after R-06 merge = (%v, %v), must be <= 4.0", eff, ok)
	}

	// Inverted MinRate > MaxRate on throttle must never jump upward above MaxRate.
	inv := anansi.RateConstraint{
		Scope: anansi.ScopeDomain,
		Key:   "inv.example.com",
		Rule: anansi.RateRule{
			Rate:     5,
			Adaptive: anansi.AdaptiveConfig{Enabled: true, MinRate: 20, MaxRate: 5, Beta: 0.5},
		},
	}
	if err := rl.Observe(context.Background(), anansi.RateFeedback{
		Constraints: []anansi.RateConstraint{inv},
		StatusCode:  429,
	}); err != nil {
		t.Fatalf("Observe(inv): %v", err)
	}
	if eff, ok := rl.EffectiveRate(anansi.ScopeDomain, "inv.example.com"); !ok || eff > 5.0 {
		t.Fatalf("EffectiveRate after inverted AIMD throttle = (%v, %v), must be <= 5.0", eff, ok)
	}
}

func TestSSOT07_WorkHoursWait(t *testing.T) {
	now := time.Date(2026, 5, 1, 10, 30, 0, 0, time.UTC)
	if w, out := anansi.WorkHoursWait([2]int{9, 17}, now); out || w != 0 {
		t.Fatalf("inside daytime window = (%v, %v), want (0, false)", w, out)
	}
	if w, out := anansi.WorkHoursWait([2]int{12, 17}, now); !out || w != 90*time.Minute {
		t.Fatalf("before daytime window = (%v, %v), want (90m, true)", w, out)
	}
	if w, out := anansi.WorkHoursWait([2]int{22, 6}, time.Date(2026, 5, 1, 23, 0, 0, 0, time.UTC)); out || w != 0 {
		t.Fatalf("inside overnight window = (%v, %v), want (0, false)", w, out)
	}
	if w, out := anansi.WorkHoursWait([2]int{22, 6}, now); !out || w != 11*time.Hour+30*time.Minute {
		t.Fatalf("outside overnight window = (%v, %v), want (11h30m, true)", w, out)
	}
}

func TestSSOT08_10_12_13_16_17_20_Primitives(t *testing.T) {
	// SSOT-08
	if got := anansi.CanonicalHost("  API.Example.COM... "); got != "api.example.com" {
		t.Fatalf("CanonicalHost = %q", got)
	}
	if got := anansi.DefaultBucketKeyFromURL("https://WWW.Example.com./a"); got != "www.example.com" {
		t.Fatalf("DefaultBucketKeyFromURL = %q", got)
	}
	if got := anansi.DefaultBucketKeyFromURL(""); got != "default" {
		t.Fatalf("DefaultBucketKeyFromURL(empty) = %q", got)
	}
	if h, ok := anansi.ExtractTargetIPHost("[::1]"); !ok || h != "::1" {
		t.Fatalf("ExtractTargetIPHost([::1]) = (%q, %v)", h, ok)
	}
	if h, ok := anansi.ExtractTargetIPHost("10.0.0.1:8080"); !ok || h != "10.0.0.1" {
		t.Fatalf("ExtractTargetIPHost(host:port) = (%q, %v)", h, ok)
	}
	if addr, ok := anansi.OverrideDialAddr("example.com:443", "203.0.113.5"); !ok || addr != "203.0.113.5:443" {
		t.Fatalf("OverrideDialAddr = (%q, %v)", addr, ok)
	}

	// SSOT-10
	if orig, ok := anansi.CanonicalOrigin("HTTPS://Example.COM.:443/path"); !ok || orig != "https://example.com" {
		t.Fatalf("CanonicalOrigin = (%q, %v)", orig, ok)
	}
	if !anansi.IsNavOnlyHeader("upgrade-insecure-requests") || anansi.IsNavOnlyHeader("Accept") {
		t.Fatal("IsNavOnlyHeader mismatch")
	}
	if !anansi.IsFetchOverrideHeader("sec-fetch-mode") || anansi.IsFetchOverrideHeader("Accept") {
		t.Fatal("IsFetchOverrideHeader mismatch")
	}
	prof := anansi.BrowserProfile{Headers: map[string]string{"Accept-Language": "en-US"}}
	if v, ok := prof.LookupHeader("accept-language"); !ok || v != "en-US" {
		t.Fatalf("LookupHeader = (%q, %v)", v, ok)
	}

	// SSOT-06 & SSOT-11
	if got := anansi.NormalizeContentTypePrefixes([]string{" Text/HTML ", "", "APPLICATION/JSON"}); len(got) != 2 || got[0] != "text/html" || got[1] != "application/json" {
		t.Fatalf("NormalizeContentTypePrefixes = %v", got)
	}
	if !anansi.HasNoResponseBody(100) || !anansi.HasNoResponseBody(204) || !anansi.HasNoResponseBody(304) || anansi.HasNoResponseBody(200) {
		t.Fatal("HasNoResponseBody mismatch")
	}

	// SSOT-12
	if u, err := anansi.ValidateHTTPURL("https://example.com/a"); err != nil || u.Hostname() != "example.com" {
		t.Fatalf("ValidateHTTPURL(valid) = (%v, %v)", u, err)
	}
	if _, err := anansi.ValidateHTTPURL("file:///etc/passwd"); !errors.Is(err, anansi.ErrBlockedAddress) {
		t.Fatalf("ValidateHTTPURL(file) = %v, want ErrBlockedAddress", err)
	}
	if _, err := anansi.ValidateHTTPURL("http:opaque"); err == nil {
		t.Fatal("ValidateHTTPURL(opaque) expected error")
	}
	if _, err := anansi.ValidateHTTPURL("http://:80/x"); err == nil {
		t.Fatal("ValidateHTTPURL(hostless) expected error")
	}
	if sd := anansi.ResolveSafeDialer(nil, false, nil); sd != nil {
		t.Fatal("ResolveSafeDialer(nil, false) should return nil")
	}
	if sd := anansi.ResolveSafeDialer(nil, true, nil); sd == nil {
		t.Fatal("ResolveSafeDialer(nil, true) should return non-nil SafeDialer")
	}
	explicitSD := anansi.NewSafeDialer(anansi.WithHappyEyeballsDelay(100 * time.Millisecond))
	if sd := anansi.ResolveSafeDialer(explicitSD, false, nil); sd != explicitSD {
		t.Fatal("ResolveSafeDialer should prefer explicit SafeDialer")
	}

	// SSOT-13
	batch := &anansi.ItemBatch{
		Table:      "items",
		Columns:    []string{"id", "title"},
		Values:     [][]any{{1, 2}, {"a", "b"}},
		UniqueKeys: []string{"id"},
		UpdateCols: []string{"title"},
		RowCount:   2,
	}
	lk, err := anansi.ValidateItemBatch(batch, nil)
	if err != nil {
		t.Fatalf("ValidateItemBatch(valid): %v", err)
	}
	if idx, ok := lk.Index("title"); !ok || idx != 1 {
		t.Fatalf("ColLookup.Index(title) = (%d, %v)", idx, ok)
	}
	wideCols := make([]string, 20)
	for i := range wideCols {
		wideCols[i] = fmt.Sprintf("c%d", i)
	}
	wideLk := anansi.NewColLookup(wideCols)
	if idx, ok := wideLk.Index("c19"); !ok || idx != 19 {
		t.Fatalf("wide ColLookup.Index(c19) = (%d, %v)", idx, ok)
	}
	badBatch := &anansi.ItemBatch{
		Table:      "items",
		Columns:    []string{"id", "id"},
		Values:     [][]any{{1}, {2}},
		RowCount:   1,
	}
	if _, err := anansi.ValidateItemBatch(badBatch, nil); err == nil {
		t.Fatal("expected ValidateItemBatch to reject duplicate column")
	}

	// SSOT-14
	if got := schema.ToSnakeCase("UserHTTPStatusID"); got != "user_http_status_id" {
		t.Fatalf("schema.ToSnakeCase = %q", got)
	}
	if name, uq, up, ign := schema.ParseTag("user_id,unique,update"); name != "user_id" || !uq || !up || ign {
		t.Fatalf("schema.ParseTag = (%q, %v, %v, %v)", name, uq, up, ign)
	}

	// SSOT-16
	if anansi.ProxyEWMAAlpha != 0.25 || anansi.ProxyMinScore != 0.05 {
		t.Fatalf("unexpected proxy constants: %v %v", anansi.ProxyEWMAAlpha, anansi.ProxyMinScore)
	}
	if s := anansi.ComputeProxyScore(0.08, false, 0); s != anansi.ProxyMinScore {
		t.Fatalf("ComputeProxyScore failure floor = %v, want %v", s, anansi.ProxyMinScore)
	}
	sampled := anansi.SampleScoredProxies([]anansi.ScoredProxyCandidate{
		{Endpoint: anansi.ProxyEndpoint{ID: "low"}, Score: 0.2},
		{Endpoint: anansi.ProxyEndpoint{ID: "high"}, Score: 0.9},
	}, 2)
	if len(sampled) != 2 || sampled[0].ID != "high" {
		t.Fatalf("SampleScoredProxies = %v, want high first", sampled)
	}

	// SSOT-17
	if d := anansi.ExponentialBackoff(100*time.Millisecond, 500*time.Millisecond, 0); d != 100*time.Millisecond {
		t.Fatalf("ExponentialBackoff(0) = %v", d)
	}
	if d := anansi.ExponentialBackoff(100*time.Millisecond, 500*time.Millisecond, 100); d != 500*time.Millisecond {
		t.Fatalf("ExponentialBackoff(overflow) = %v, want 500ms", d)
	}
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		if err := anansi.SleepContext(context.Background(), 2*time.Second); err != nil {
			t.Fatalf("SleepContext: %v", err)
		}
		if time.Since(start) != 2*time.Second {
			t.Fatalf("SleepContext elapsed = %v, want 2s", time.Since(start))
		}
	})
	resp := &anansi.Response{Headers: http.Header{"Retry-After": {"7"}}}
	if ra, ok := anansi.ResolveRetryAfter(resp, anansi.Retry(errors.New("x"), anansi.WithRetryAfter(3*time.Second)), time.Now()); !ok || ra != 7*time.Second {
		t.Fatalf("ResolveRetryAfter(header precedence) = (%v, %v)", ra, ok)
	}
	if ra, ok := anansi.ResolveRetryAfter(nil, anansi.Retry(errors.New("x"), anansi.WithRetryAfter(3*time.Second)), time.Now()); !ok || ra != 3*time.Second {
		t.Fatalf("ResolveRetryAfter(err fallback) = (%v, %v)", ra, ok)
	}

	// SSOT-20
	if got := anansi.ResolveBucketKey(anansi.NewRequest("https://Sub.Example.COM./x"), nil); got != "sub.example.com" {
		t.Fatalf("ResolveBucketKey = %q", got)
	}
	if got := anansi.ResolveBucketKey(anansi.NewRequest(""), nil); got != "default" {
		t.Fatalf("ResolveBucketKey(empty) = %q, want default", got)
	}
}

func TestSSOT11_HTTPDownloaderBodyStreamMaxBodyBytes(t *testing.T) {
	payload := bytes.Repeat([]byte("A"), 2048)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/gz" {
			w.Header().Set("Content-Encoding", "gzip")
			gz := gzip.NewWriter(w)
			_, _ = gz.Write(payload)
			_ = gz.Close()
			return
		}
		_, _ = w.Write(payload)
	}))
	t.Cleanup(srv.Close)

	// 1. TruncateOnMaxBody=false MUST return *BodyTooLargeError.
	dlStrict := anansi.NewHTTPDownloader(anansi.WithMaxBodyBytes(512), anansi.WithTruncateOnMaxBody(false))
	t.Cleanup(func() { _ = dlStrict.Close() })
	for _, path := range []string{"/plain", "/gz"} {
		resp, err := dlStrict.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL+path, anansi.WithBodyMode(anansi.BodyStream)),
		})
		if err != nil {
			t.Fatalf("Download(%s): %v", path, err)
		}
		_, readErr := io.ReadAll(resp.BodyStream)
		_ = resp.Close()
		var tooLarge *anansi.BodyTooLargeError
		if !errors.Is(readErr, anansi.ErrBodyTooLarge) || !errors.As(readErr, &tooLarge) || tooLarge.Limit != 512 {
			t.Fatalf("BodyStream(%s) strict err = %v, want *BodyTooLargeError(512)", path, readErr)
		}
	}

	// 2. TruncateOnMaxBody=true MUST cap read cleanly at 512 bytes with io.EOF.
	dlTrunc := anansi.NewHTTPDownloader(anansi.WithMaxBodyBytes(512), anansi.WithTruncateOnMaxBody(true))
	t.Cleanup(func() { _ = dlTrunc.Close() })
	resp, err := dlTrunc.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL+"/plain", anansi.WithBodyMode(anansi.BodyStream)),
	})
	if err != nil {
		t.Fatalf("Download(trunc): %v", err)
	}
	got, err := io.ReadAll(resp.BodyStream)
	_ = resp.Close()
	if err != nil {
		t.Fatalf("BodyStream(trunc) ReadAll err = %v", err)
	}
	if len(got) != 512 {
		t.Fatalf("BodyStream(trunc) len = %d, want 512", len(got))
	}
}

func TestPart2_SessionIDCookieJarAndStickyProfileIsolation(t *testing.T) {
	// 1. Cookie jar isolation between CallSessionID("a") and CallSessionID("b").
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if val := r.URL.Query().Get("set"); val != "" {
			http.SetCookie(w, &http.Cookie{Name: "sid", Value: val, Path: "/"})
			w.WriteHeader(http.StatusOK)
			return
		}
		c, err := r.Cookie("sid")
		if err != nil {
			_, _ = w.Write([]byte("none"))
			return
		}
		_, _ = w.Write([]byte(c.Value))
	}))
	t.Cleanup(srv.Close)

	dl := anansi.NewHTTPDownloader(anansi.WithCookies(true))
	t.Cleanup(func() { _ = dl.Close() })
	client, err := anansi.NewClient(anansi.WithClientDownloader(dl))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	if _, err := client.Get(context.Background(), srv.URL+"/?set=alpha", anansi.CallSessionID("a")); err != nil {
		t.Fatalf("set cookie A: %v", err)
	}
	if _, err := client.Get(context.Background(), srv.URL+"/?set=beta", anansi.CallSessionID("b")); err != nil {
		t.Fatalf("set cookie B: %v", err)
	}
	respA, err := client.Get(context.Background(), srv.URL+"/", anansi.CallSessionID("a"))
	if err != nil || string(respA.Body) != "alpha" {
		t.Fatalf("session A cookie = (%q, %v), want alpha", respA.Body, err)
	}
	respB, err := client.Get(context.Background(), srv.URL+"/", anansi.CallSessionID("b"))
	if err != nil || string(respB.Body) != "beta" {
		t.Fatalf("session B cookie = (%q, %v), want beta", respB.Body, err)
	}
	if dl.CookieJarCount() != 2 {
		t.Fatalf("CookieJarCount = %d, want 2", dl.CookieJarCount())
	}

	// 2. Sticky browser profile isolation + independent rotation per SessionID.
	profiles := []anansi.BrowserProfile{
		{Name: "p1", UA: "UA-1", Weight: 1},
		{Name: "p2", UA: "UA-2", Weight: 1},
		{Name: "p3", UA: "UA-3", Weight: 1},
	}
	var seq atomic.Int64
	picker := anansi.NewProfilePicker(
		anansi.WithProfiles(profiles...),
		anansi.WithProfileRand(func(n int) int {
			return int(seq.Add(1)-1) % n
		}),
	)
	var status atomic.Int32
	status.Store(200)
	mw := anansi.IdentityMiddleware(picker, anansi.WithRotateOnStatus(403))
	run := mw(func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
		return &anansi.Response{
			Request:    attempt.Request,
			StatusCode: int(status.Load()),
			URL:        attempt.Request.URL,
			Body:       []byte(attempt.Profile.Name),
		}, nil
	})

	reqA := anansi.NewRequest("https://sticky.example.com/1")
	_ = reqA.SetMeta(anansi.SessionIDMetaKey, "a")
	reqB := anansi.NewRequest("https://sticky.example.com/1")
	_ = reqB.SetMeta(anansi.SessionIDMetaKey, "b")

	rA1, _ := run(context.Background(), &anansi.Attempt{Request: reqA.CloneForAttempt()})
	rB1, _ := run(context.Background(), &anansi.Attempt{Request: reqB.CloneForAttempt()})
	if string(rA1.Body) == string(rB1.Body) {
		t.Fatalf("expected distinct sticky profiles for sessions a and b, both got %q", rA1.Body)
	}
	// Trigger 403 rotation on session A only; session B must stay pinned to rB1.
	status.Store(403)
	_, _ = run(context.Background(), &anansi.Attempt{Request: reqA.CloneForAttempt()})
	status.Store(200)
	rA2, _ := run(context.Background(), &anansi.Attempt{Request: reqA.CloneForAttempt()})
	rB2, _ := run(context.Background(), &anansi.Attempt{Request: reqB.CloneForAttempt()})
	if string(rA2.Body) == string(rA1.Body) {
		t.Fatalf("expected session A to rotate after 403, stayed %q", rA2.Body)
	}
	if string(rB2.Body) != string(rB1.Body) {
		t.Fatalf("session B should remain pinned to %q, got %q", rB1.Body, rB2.Body)
	}
}

func TestPart2_ClosedSentinelsEngineRunAndErr(t *testing.T) {
	// Engine.Err() exposes invalid init error.
	badEng := anansi.NewEngine(anansi.WithMemoryBloomDedup(0, 0.01))
	if badEng.Err() == nil {
		t.Fatal("expected Engine.Err() != nil for invalid bloom config")
	}
	_ = badEng.Close()

	// Engine.Run after Close returns ErrEngineClosed.
	eng := anansi.NewEngine()
	if eng.Err() != nil {
		t.Fatalf("unexpected Engine.Err(): %v", eng.Err())
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Engine.Close: %v", err)
	}
	if err := eng.Run(context.Background(), nil); !errors.Is(err, anansi.ErrEngineClosed) {
		t.Fatalf("Engine.Run(after Close) = %v, want ErrEngineClosed", err)
	}

	// HTTPDownloader.Download after Close returns ErrDownloaderClosed.
	httpDL := anansi.NewHTTPDownloader()
	_ = httpDL.Close()
	if _, err := httpDL.Download(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://example.com")}); !errors.Is(err, anansi.ErrDownloaderClosed) {
		t.Fatalf("HTTPDownloader.Download(after Close) = %v, want ErrDownloaderClosed", err)
	}

	// FallbackDownloader.Download after Close returns ErrDownloaderClosed.
	fbDL, err := anansi.NewFallbackDownloader([]anansi.Downloader{anansi.NewHTTPDownloader()}, anansi.WithCloseFallbacks(true))
	if err != nil {
		t.Fatalf("NewFallbackDownloader: %v", err)
	}
	_ = fbDL.Close()
	if _, err := fbDL.Download(context.Background(), &anansi.Attempt{Request: anansi.NewRequest("https://example.com")}); !errors.Is(err, anansi.ErrDownloaderClosed) {
		t.Fatalf("FallbackDownloader.Download(after Close) = %v, want ErrDownloaderClosed", err)
	}

	// Client.Do after Close returns ErrClientClosed.
	cl, err := anansi.NewClient()
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_ = cl.Close()
	if _, err := cl.Do(context.Background(), anansi.NewRequest("https://example.com")); !errors.Is(err, anansi.ErrClientClosed) {
		t.Fatalf("Client.Do(after Close) = %v, want ErrClientClosed", err)
	}

	// MemoryDeadLetterSink WriteBatch AND ReadBatch after Close return ErrDeadLetterSinkClosed.
	dlq := anansi.NewMemoryDeadLetterSink(10)
	_ = dlq.Close()
	if err := dlq.WriteBatch(context.Background(), []anansi.DeadLetterRecord{{ID: "1"}}); !errors.Is(err, anansi.ErrDeadLetterSinkClosed) {
		t.Fatalf("MemoryDeadLetterSink.WriteBatch(after Close) = %v, want ErrDeadLetterSinkClosed", err)
	}
	if _, err := dlq.ReadBatch(context.Background(), 10); !errors.Is(err, anansi.ErrDeadLetterSinkClosed) {
		t.Fatalf("MemoryDeadLetterSink.ReadBatch(after Close) = %v, want ErrDeadLetterSinkClosed", err)
	}

	// All 10 closed-component errors must be non-fallback and non-retryable.
	closedSentinels := []error{
		anansi.ErrEngineClosed,
		anansi.ErrDownloaderClosed,
		anansi.ErrClientClosed,
		anansi.ErrDeadLetterSinkClosed,
		anansi.ErrFrontierClosed,
		anansi.ErrFilterClosed,
		anansi.ErrRateLimiterClosed,
		anansi.ErrProxyPoolClosed,
		anansi.ErrAccountPoolClosed,
		anansi.ErrPipelineClosed,
	}
	for _, sentinel := range closedSentinels {
		if !anansi.IsNonFallbackError(sentinel) {
			t.Errorf("IsNonFallbackError(%v) = false, want true", sentinel)
		}
		if anansi.IsRetryable(sentinel) {
			t.Errorf("IsRetryable(%v) = true, want false", sentinel)
		}
		if anansi.DefaultShouldFallback(anansi.NewRequest("https://example.com"), nil, sentinel) {
			t.Errorf("DefaultShouldFallback(%v) = true, want false", sentinel)
		}
	}

	// Ensure unused net import is covered via ResolveSafeDialer baseDial test.
	called := false
	sd := anansi.ResolveSafeDialer(nil, true, func(_ context.Context, _, _ string) (net.Conn, error) {
		called = true
		return nil, errors.New("stub")
	})
	_, _ = sd.DialContext(context.Background(), "tcp", "93.184.216.34:80")
	if !called {
		t.Fatal("ResolveSafeDialer did not wire baseDial")
	}
}
