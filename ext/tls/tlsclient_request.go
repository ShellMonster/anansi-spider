package tls

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
	fhttp "github.com/bogdanfinn/fhttp"
)

// buildFHTTPRequest converts an anansi.Request (including POST/PUT/PATCH bodies)
// into a bogdanfinn/fhttp request with coherent profile headers and wire HeaderOrder.
func buildFHTTPRequest(
	ctx context.Context,
	req *anansi.Request,
	browserProfile *anansi.BrowserProfile,
	method string,
	profile Profile,
	applyDefaults bool,
) (*fhttp.Request, error) {
	return buildFHTTPRequestForAttempt(ctx, req, browserProfile, nil, method, profile, applyDefaults)
}

// buildFHTTPRequestForAttempt behaves like buildFHTTPRequest and, when
// overriddenProfile is non-nil (meaning MetaTLSProfile or ProfileResolver
// overrode Attempt.Profile), ignores req.Headers entries whose key/value were
// stamped by IdentityMiddleware from overriddenProfile so the overridden TLS
// profile emits coherent headers instead of a TLS/HTTP chimera.
func buildFHTTPRequestForAttempt(
	ctx context.Context,
	req *anansi.Request,
	browserProfile *anansi.BrowserProfile,
	overriddenProfile *anansi.BrowserProfile,
	method string,
	profile Profile,
	applyDefaults bool,
) (*fhttp.Request, error) {
	var bodyReader io.Reader
	if len(req.Body) > 0 {
		bodyReader = bytes.NewReader(req.Body)
	}

	freq, err := fhttp.NewRequestWithContext(ctx, method, req.URL, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("anansi/tls: build fhttp request: %w", err)
	}
	if len(req.Body) > 0 {
		bodyBytes := req.Body
		freq.ContentLength = int64(len(bodyBytes))
		freq.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(bodyBytes)), nil
		}
	}

	explicitFetchMode := isRequestFetchMode(req)
	useTemplate := browserProfile == nil && profile.activeTemplate() != nil
	var tmpl *compiledProfileTemplate
	if useTemplate {
		tmpl = profile.compiled
	}

	defaultCap := len(profile.DefaultHeaders)
	if useTemplate {
		if explicitFetchMode {
			defaultCap = len(tmpl.fetchHeaders)
		} else {
			defaultCap = len(tmpl.docHeaders)
		}
	} else if browserProfile != nil && len(browserProfile.Headers) > defaultCap {
		defaultCap = len(browserProfile.Headers)
	}
	freq.Header = make(fhttp.Header, len(req.Headers)+defaultCap+3)

	if applyDefaults {
		if useTemplate {
			if explicitFetchMode {
				maps.Copy(freq.Header, tmpl.fetchHeaders)
			} else {
				maps.Copy(freq.Header, tmpl.docHeaders)
			}
		} else if browserProfile != nil && (browserProfile.UA != "" || len(browserProfile.Headers) > 0) {
			for k, v := range browserProfile.Headers {
				if explicitFetchMode && (anansi.IsNavOnlyHeader(k) || anansi.IsFetchOverrideHeader(k)) {
					continue
				}
				if explicitFetchMode && browserProfile.Kind != anansi.ProfileCrawler &&
					(strings.EqualFold(k, "Accept") || strings.EqualFold(k, "Priority")) {
					continue
				}
				freq.Header[fhttp.CanonicalHeaderKey(k)] = []string{v}
			}
			if browserProfile.UA != "" {
				freq.Header["User-Agent"] = []string{browserProfile.UA}
			}
		} else {
			browserFetch := profile.isBrowserFetchProfile()
			for k, vals := range profile.DefaultHeaders {
				if len(vals) == 0 {
					continue
				}
				if explicitFetchMode && (anansi.IsNavOnlyHeader(k) || anansi.IsFetchOverrideHeader(k)) {
					continue
				}
				if explicitFetchMode && browserFetch && (strings.EqualFold(k, "Accept") || strings.EqualFold(k, "Priority")) {
					continue
				}
				for _, v := range vals {
					freq.Header.Add(k, v)
				}
			}
			if profile.UserAgent != "" {
				freq.Header.Set("User-Agent", profile.UserAgent)
			}
		}
	}

	var tmplExtras []string
	if useTemplate && applyDefaults {
		if explicitFetchMode {
			tmplExtras = tmpl.fetchExtras
		} else {
			tmplExtras = tmpl.docExtras
		}
	}
	var addedExtras []string
	recordExtra := func(ck string) {
		if !useTemplate {
			return
		}
		lk := lowerHeaderName(ck)
		if _, inOrder := tmpl.orderSet[lk]; !inOrder {
			addedExtras = append(addedExtras, lk)
		}
	}

	// Caller headers always override profile defaults, except entries stamped by
	// IdentityMiddleware from an overridden Attempt.Profile.
	callerSetSecFetchSite := false
	for k, vals := range req.Headers {
		if strings.EqualFold(k, "Host") {
			if len(vals) > 0 && vals[0] != "" {
				freq.Host = vals[0]
			}
			continue
		}
		if applyDefaults && overriddenProfile != nil && isStampedByOverriddenProfile(req, k, vals, overriddenProfile, explicitFetchMode) {
			continue
		}
		ck := fhttp.CanonicalHeaderKey(k)
		if ck == "Sec-Fetch-Site" {
			callerSetSecFetchSite = true
		}
		if len(vals) == 0 {
			delete(freq.Header, ck)
			continue
		}
		freq.Header[ck] = slices.Clone(vals)
		recordExtra(ck)
	}

	// For fetch/XHR requests on browser profiles, fill default Accept,
	// Priority, and Sec-Fetch-* headers only when absent on the outgoing
	// request (matching IdentityMiddleware). Non-browser profiles (e.g.,
	// crawlers or native Android OkHttp4) skip browser Fetch Metadata/Priority.
	emitBrowserFetchDefaults := false
	if browserProfile != nil {
		emitBrowserFetchDefaults = browserProfile.Kind != anansi.ProfileCrawler
	} else {
		emitBrowserFetchDefaults = profile.isBrowserFetchProfile()
	}
	if applyDefaults && explicitFetchMode && emitBrowserFetchDefaults {
		if freq.Header.Get("Accept") == "" {
			freq.Header["Accept"] = []string{"*/*"}
			recordExtra("Accept")
		}
		if freq.Header.Get("Priority") == "" {
			freq.Header["Priority"] = []string{"u=1, i"}
			recordExtra("Priority")
		}
		if freq.Header.Get("Sec-Fetch-Dest") == "" {
			freq.Header["Sec-Fetch-Dest"] = []string{"empty"}
			recordExtra("Sec-Fetch-Dest")
		}
		if freq.Header.Get("Sec-Fetch-Mode") == "" {
			freq.Header["Sec-Fetch-Mode"] = []string{"cors"}
			recordExtra("Sec-Fetch-Mode")
		}
		if freq.Header.Get("Sec-Fetch-Site") == "" {
			site, _ := deriveRequestSecFetchSite(freq.Header, req.URL)
			freq.Header["Sec-Fetch-Site"] = []string{site}
			recordExtra("Sec-Fetch-Site")
		}
	} else if applyDefaults && !explicitFetchMode && !callerSetSecFetchSite && emitBrowserFetchDefaults && strings.EqualFold(strings.TrimSpace(freq.Header.Get("Sec-Fetch-Site")), "none") {
		if site, ok := deriveRequestSecFetchSite(freq.Header, req.URL); ok {
			freq.Header["Sec-Fetch-Site"] = []string{site}
		}
	}

	// Apply wire header ordering.
	if useTemplate {
		if len(tmplExtras) == 0 && len(addedExtras) == 0 {
			freq.Header[fhttp.HeaderOrderKey] = tmpl.headerOrder
		} else {
			var mergedExtras []string
			switch {
			case len(tmplExtras) == 0:
				mergedExtras = addedExtras
			case len(addedExtras) == 0:
				mergedExtras = tmplExtras
			default:
				mergedExtras = make([]string, 0, len(tmplExtras)+len(addedExtras))
				mergedExtras = append(mergedExtras, tmplExtras...)
				mergedExtras = append(mergedExtras, addedExtras...)
			}
			if len(mergedExtras) > 1 {
				slices.Sort(mergedExtras)
				mergedExtras = slices.Compact(mergedExtras)
			}
			ordered := make([]string, len(tmpl.headerOrder)+len(mergedExtras))
			copy(ordered, tmpl.headerOrder)
			copy(ordered[len(tmpl.headerOrder):], mergedExtras)
			freq.Header[fhttp.HeaderOrderKey] = ordered
		}
		if len(tmpl.pseudoOrder) > 0 {
			freq.Header[fhttp.PHeaderOrderKey] = tmpl.pseudoOrder
		}
		return freq, nil
	}

	applyDynamicHeaderOrder(freq, browserProfile, profile)
	return freq, nil
}

func applyDynamicHeaderOrder(freq *fhttp.Request, browserProfile *anansi.BrowserProfile, profile Profile) {
	var order []string
	preserveBrowserSlots := false
	switch {
	case browserProfile != nil && len(browserProfile.HeaderOrder) > 0:
		order = browserProfile.HeaderOrder
		preserveBrowserSlots = true
	case len(profile.HeaderOrder) > 0:
		order = profile.HeaderOrder
	default:
		order = anansi.ChromeHeaderOrder()
	}

	ordered := make([]string, 0, len(order)+len(freq.Header)+2)
	seen := make(map[string]struct{}, len(order)+len(freq.Header)+2)
	for _, h := range order {
		lh := strings.ToLower(strings.TrimSpace(h))
		if lh == "" {
			continue
		}
		if _, dup := seen[lh]; dup {
			continue
		}
		ordered = append(ordered, lh)
		seen[lh] = struct{}{}
	}
	if preserveBrowserSlots {
		for _, slot := range []string{"referer", "cookie"} {
			if _, ok := seen[slot]; !ok {
				ordered = append(ordered, slot)
				seen[slot] = struct{}{}
			}
		}
	}

	var extras []string
	for k := range freq.Header {
		if k == fhttp.HeaderOrderKey || k == fhttp.PHeaderOrderKey {
			continue
		}
		lk := lowerHeaderName(k)
		if _, ok := seen[lk]; ok {
			continue
		}
		seen[lk] = struct{}{}
		extras = append(extras, lk)
	}
	if len(extras) > 1 {
		slices.Sort(extras)
	}
	ordered = append(ordered, extras...)
	freq.Header[fhttp.HeaderOrderKey] = ordered

	if len(profile.PseudoHeaderOrder) > 0 {
		freq.Header[fhttp.PHeaderOrderKey] = slices.Clone(profile.PseudoHeaderOrder)
	}
}

func isStampedByOverriddenProfile(req *anansi.Request, key string, vals []string, overridden *anansi.BrowserProfile, explicitFetchMode bool) bool {
	if overridden == nil || len(vals) != 1 {
		return false
	}
	val := vals[0]
	if strings.EqualFold(key, "User-Agent") && overridden.UA != "" && val == overridden.UA {
		return true
	}
	if explicitFetchMode && overridden.Kind != anansi.ProfileCrawler {
		switch {
		case strings.EqualFold(key, "Accept"):
			return val == "*/*"
		case strings.EqualFold(key, "Priority"):
			return val == "u=1, i"
		case strings.EqualFold(key, "Sec-Fetch-Dest"):
			return val == "empty"
		case strings.EqualFold(key, "Sec-Fetch-Mode"):
			return val == "cors"
		case strings.EqualFold(key, "Sec-Fetch-Site"):
			var site string
			if req != nil {
				site, _ = deriveRequestSecFetchSite(req.Headers, req.URL)
			} else {
				site = "none"
			}
			return val == site
		case anansi.IsNavOnlyHeader(key):
			return false
		}
	}
	if !explicitFetchMode && overridden.Kind != anansi.ProfileCrawler && strings.EqualFold(key, "Sec-Fetch-Site") {
		if expected, hasDefault := overridden.LookupHeader(key); hasDefault && strings.EqualFold(strings.TrimSpace(expected), "none") {
			if req != nil {
				if site, ok := deriveRequestSecFetchSite(req.Headers, req.URL); ok {
					return val == site
				}
			}
		}
	}
	if expected, ok := overridden.LookupHeader(key); ok && val == expected {
		return true
	}
	return false
}

func deriveRequestSecFetchSite(headers interface{ Get(string) string }, targetURL string) (string, bool) {
	if headers == nil {
		return "none", false
	}
	src := strings.TrimSpace(headers.Get("Origin"))
	if src == "" {
		src = strings.TrimSpace(headers.Get("Referer"))
	}
	if src == "" {
		return "none", false
	}
	return anansi.DeriveSecFetchSite(src, targetURL), true
}

func isRequestFetchMode(req *anansi.Request) bool {
	if req == nil {
		return false
	}
	if mode, ok := req.Meta(anansi.RequestModeMetaKey); ok {
		return mode == anansi.ModeFetch
	}
	if req.Headers != nil {
		if sfMode := strings.TrimSpace(req.Headers.Get("Sec-Fetch-Mode")); sfMode != "" && !strings.EqualFold(sfMode, "navigate") {
			return true
		}
		if sfDest := strings.TrimSpace(req.Headers.Get("Sec-Fetch-Dest")); sfDest != "" && !strings.EqualFold(sfDest, "document") {
			return true
		}
	}
	return false
}

func cloneFHTTPHeader(h fhttp.Header) http.Header {
	if h == nil {
		return make(http.Header)
	}
	out := make(http.Header, len(h))
	for k, vals := range h {
		if k == fhttp.HeaderOrderKey || k == fhttp.PHeaderOrderKey {
			continue
		}
		cp := make([]string, len(vals))
		copy(cp, vals)
		out[k] = cp
	}
	return out
}
