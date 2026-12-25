package rod

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/internal/strutil"
)

func resolveProxyConfig(attemptProxy *anansi.ProxyEndpoint, fallbackProxy, bypassList string) (*proxyConfig, error) {
	var rawURL, proxyID string
	if attemptProxy != nil && strings.TrimSpace(attemptProxy.URL) != "" {
		rawURL = strings.TrimSpace(attemptProxy.URL)
		proxyID = strings.TrimSpace(attemptProxy.ID)
	} else if strings.TrimSpace(fallbackProxy) != "" {
		rawURL = strings.TrimSpace(fallbackProxy)
	}
	if rawURL == "" {
		return nil, nil
	}

	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("rod: invalid proxy URL %q: %w", anansi.RedactURL(rawURL), anansi.SanitizeURLError(err, rawURL))
	}
	if parsed.Scheme == "" || parsed.Host == "" || parsed.Hostname() == "" {
		return nil, fmt.Errorf("rod: invalid proxy URL %q", anansi.RedactURL(rawURL))
	}
	scheme := strings.ToLower(parsed.Scheme)
	switch scheme {
	case "http", "https":
	case "socks4", "socks5", "socks5h":
		if parsed.User != nil {
			return nil, fmt.Errorf("rod: authenticated %s proxy is not supported by Chromium (use HTTP/HTTPS proxy or local forwarder)", scheme)
		}
		if scheme == "socks5h" {
			// Chromium's socks5:// already performs remote DNS resolution;
			// socks5h:// is unrecognized and fails with ERR_NO_SUPPORTED_PROXIES.
			scheme = "socks5"
		}
	default:
		return nil, fmt.Errorf("rod: unsupported proxy scheme %q in %q", parsed.Scheme, anansi.RedactURL(rawURL))
	}

	var username, password string
	if parsed.User != nil {
		username = parsed.User.Username()
		password, _ = parsed.User.Password()
	}

	egressIP := anansi.RedactProxyID(proxyID)
	if egressIP == "" {
		egressIP = parsed.Hostname()
	}

	return &proxyConfig{
		Server:     scheme + "://" + parsed.Host,
		Username:   username,
		Password:   password,
		BypassList: strings.TrimSpace(bypassList),
		EgressIP:   egressIP,
	}, nil
}

func prepareRequestHeaders(defaultUA string, defaultExtra, reqHeaders http.Header, profile *anansi.BrowserProfile) (
	userAgent string,
	acceptLang string,
	extra map[string]string,
	cookies []cookieSpec,
) {
	chromiumProfile := isChromiumProfile(profile)
	userAgent = strings.TrimSpace(defaultUA)
	if chromiumProfile && strings.TrimSpace(profile.UA) != "" {
		userAgent = strings.TrimSpace(profile.UA)
	}
	merged := make(http.Header)
	copyHTTPHeaders(merged, defaultExtra, nil)
	for k, vals := range reqHeaders {
		// Per-request headers override configured defaults for the same header name.
		merged.Del(k)
		for _, v := range vals {
			merged.Add(k, v)
		}
	}

	if ua := strings.TrimSpace(merged.Get("User-Agent")); ua != "" {
		// Ignore a mismatched non-Chromium profile UA stamped onto req.Headers
		// (e.g., Firefox/Safari from IdentityMiddleware) so Chromium falls back
		// cleanly to its native Chrome UA rather than emitting a non-Chromium UA
		// over Blink/BoringSSL.
		if profile == nil || chromiumProfile || ua != strings.TrimSpace(profile.UA) {
			userAgent = ua
		}
	}
	if al := strings.TrimSpace(merged.Get("Accept-Language")); al != "" {
		if profile == nil || chromiumProfile {
			acceptLang = al
		} else if pal, ok := profile.LookupHeader("Accept-Language"); !ok || al != strings.TrimSpace(pal) {
			acceptLang = al
		}
	} else if chromiumProfile {
		if pal, ok := profile.LookupHeader("Accept-Language"); ok {
			acceptLang = strings.TrimSpace(pal)
		}
	}

	if cookieVals := merged.Values("Cookie"); len(cookieVals) > 0 {
		cookies = parseCookieHeaders(cookieVals)
	}

	var profileAccept, profileAcceptLang string
	if profile != nil {
		if v, ok := profile.LookupHeader("Accept"); ok {
			profileAccept = strings.TrimSpace(v)
		}
		if v, ok := profile.LookupHeader("Accept-Language"); ok {
			profileAcceptLang = strings.TrimSpace(v)
		}
	}

	extra = make(map[string]string)
	for k, vals := range merged {
		if len(vals) == 0 {
			continue
		}
		if isExcludedExtraHeader(k) {
			continue
		}
		joined := strings.Join(vals, ", ")
		if joined == "" {
			continue
		}
		lower := strings.ToLower(strings.TrimSpace(k))
		if lower == "accept" && profileAccept != "" && joined == profileAccept {
			continue
		}
		if lower == "accept-language" && (userAgent != "" || (profileAcceptLang != "" && joined == profileAcceptLang)) {
			continue
		}
		extra[k] = joined
	}
	if len(extra) == 0 {
		extra = nil
	}
	return userAgent, acceptLang, extra, cookies
}

func isExcludedExtraHeader(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	switch lower {
	case "user-agent", "cookie", "host", "content-length", "connection", "transfer-encoding",
		"proxy-authorization",
		"upgrade-insecure-requests", "accept-encoding", "priority",
		"device-memory", "dpr", "viewport-width":
		return true
	}
	return strings.HasPrefix(lower, "sec-fetch-") ||
		lower == "sec-ch-ua" ||
		strings.HasPrefix(lower, "sec-ch-ua-")
}

func parseCookieHeaders(values []string) []cookieSpec {
	if len(values) == 0 {
		return nil
	}
	// Use Go stdlib net/http's RFC 6265 Cookie header parser.
	synthetic := &http.Request{
		Header: http.Header{"Cookie": values},
	}
	parsed := synthetic.Cookies()
	if len(parsed) == 0 {
		return nil
	}
	out := make([]cookieSpec, 0, len(parsed))
	for _, c := range parsed {
		if c.Name == "" {
			continue
		}
		out = append(out, cookieSpec{
			Name:  c.Name,
			Value: c.Value,
		})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func buildInitScripts(stealth bool, locale string, custom []string) []string {
	if !stealth && len(custom) == 0 {
		return nil
	}
	out := make([]string, 0, len(custom)+1)
	if stealth {
		out = append(out, buildStealthScript(locale))
	}
	for _, s := range custom {
		if strings.TrimSpace(s) != "" {
			out = append(out, s)
		}
	}
	return out
}

func waitWithContextOrCancel(ctx context.Context, d time.Duration, cancelCh <-chan struct{}) error {
	if cancelCh == nil {
		return anansi.SleepContext(ctx, d)
	}
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-cancelCh:
		return ErrPageCrashed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func enforceBodyLimit(html string, maxBytes int64, truncate bool, finalURL string) ([]byte, error) {
	if maxBytes > 0 && int64(len(html)) > maxBytes {
		if !truncate {
			return nil, &anansi.BodyTooLargeError{
				Limit: maxBytes,
				URL:   finalURL,
			}
		}
		return strutil.TrimIncompleteUTF8([]byte(html[:maxBytes])), nil
	}
	return []byte(html), nil
}
