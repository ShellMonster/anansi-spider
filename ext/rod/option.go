package rod

import (
	"net/http"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// Option customizes a RenderDownloader created by NewRenderDownloader.
type Option func(*Config)

// WithPoolSize sets the maximum number of concurrent BrowserContext sessions.
func WithPoolSize(n int) Option {
	return func(c *Config) { c.PoolSize = n }
}

// WithMaxBrowsers sets the maximum number of pooled Chromium browser processes.
func WithMaxBrowsers(n int) Option {
	return func(c *Config) { c.MaxBrowsers = n }
}

// WithMaxUsesPerBrowser recycles a Chromium process after n completed downloads.
func WithMaxUsesPerBrowser(n int) Option {
	return func(c *Config) { c.MaxUsesPerBrowser = n }
}

// WithExecutablePath sets an explicit Chromium/Chrome binary path.
func WithExecutablePath(path string) Option {
	return func(c *Config) { c.ExecutablePath = path }
}

// WithControlURL connects to an existing remote DevTools WebSocket URL.
func WithControlURL(wsURL string) Option {
	return func(c *Config) { c.ControlURL = wsURL }
}

// WithLightweightCDP enables graceful degradation for lightweight CDP backends
// (such as Lightpanda) that return method-not-found (-32601) on optional
// Chromium-specific enhancement domains while preserving core navigation and
// strict security boundaries (SafeDialer, AllowedHosts).
func WithLightweightCDP(enabled bool) Option {
	return func(c *Config) { c.LightweightCDP = enabled }
}

// WithHeadless toggles headless mode for locally launched Chromium processes.
func WithHeadless(headless bool) Option {
	return func(c *Config) { c.Headless = headless }
}

// WithNoSandbox toggles the --no-sandbox Chromium flag.
func WithNoSandbox(noSandbox bool) Option {
	return func(c *Config) { c.NoSandbox = noSandbox }
}

// WithExtraArgs appends extra command-line arguments to local Chromium launches.
func WithExtraArgs(args ...string) Option {
	return func(c *Config) { c.ExtraArgs = append(c.ExtraArgs, args...) }
}

// WithRequestTimeout sets the default per-attempt download timeout.
func WithRequestTimeout(d time.Duration) Option {
	return func(c *Config) { c.RequestTimeout = d }
}

// WithLaunchTimeout sets the timeout for launching and connecting to Chromium.
func WithLaunchTimeout(d time.Duration) Option {
	return func(c *Config) { c.LaunchTimeout = d }
}

// WithCloseTimeout sets the graceful shutdown grace period before force-killing.
func WithCloseTimeout(d time.Duration) Option {
	return func(c *Config) { c.CloseTimeout = d }
}

// WithDefaultRenderWait sets the fallback post-load wait duration.
func WithDefaultRenderWait(d time.Duration) Option {
	return func(c *Config) { c.DefaultRenderWait = d }
}

// WithWaitUntil selects the navigation lifecycle event to await.
func WithWaitUntil(w WaitUntil) Option {
	return func(c *Config) { c.WaitUntil = w }
}

// WithMaxBodyBytes sets the maximum rendered HTML body size in bytes.
func WithMaxBodyBytes(n int64) Option {
	return func(c *Config) { c.MaxBodyBytes = n }
}

// WithTruncateOnMaxBody controls whether oversized HTML is truncated instead of
// returning *anansi.BodyTooLargeError.
func WithTruncateOnMaxBody(truncate bool) Option {
	return func(c *Config) { c.TruncateOnMaxBody = truncate }
}

// WithDisableImages blocks image network requests during page rendering.
func WithDisableImages(disable bool) Option {
	return func(c *Config) { c.DisableImages = disable }
}

// WithBlockedResourceTypes blocks the given Chromium resource categories.
func WithBlockedResourceTypes(types ...ResourceType) Option {
	return func(c *Config) { c.BlockedResourceTypes = append(c.BlockedResourceTypes, types...) }
}

// WithStealth toggles stealth script injection via EvalOnNewDocument.
func WithStealth(enabled bool) Option {
	return func(c *Config) { c.Stealth = enabled }
}

// WithInitScripts registers additional JavaScript snippets evaluated via
// EvalOnNewDocument before page scripts run.
func WithInitScripts(scripts ...string) Option {
	return func(c *Config) { c.InitScripts = append(c.InitScripts, scripts...) }
}

// WithUserAgent sets the default User-Agent override when not specified by the
// Request headers.
func WithUserAgent(ua string) Option {
	return func(c *Config) { c.UserAgent = ua }
}

// WithExtraHeaders sets default extra HTTP headers sent on rendered requests.
func WithExtraHeaders(h http.Header) Option {
	return func(c *Config) {
		if h == nil {
			c.ExtraHeaders = nil
			return
		}
		c.ExtraHeaders = h.Clone()
	}
}

// WithProxy sets a fallback proxy URL used when Attempt.Proxy is nil.
func WithProxy(proxyURL string) Option {
	return func(c *Config) { c.Proxy = proxyURL }
}

// WithProxyBypassList sets Chromium's per-BrowserContext proxy bypass list.
func WithProxyBypassList(list string) Option {
	return func(c *Config) { c.ProxyBypassList = list }
}

// WithIgnoreCertErrors ignores TLS certificate errors on created browsers.
func WithIgnoreCertErrors(ignore bool) Option {
	return func(c *Config) { c.IgnoreCertErrors = ignore }
}

// WithViewport sets the default page viewport dimensions.
func WithViewport(vp Viewport) Option {
	return func(c *Config) { c.Viewport = vp }
}

// WithLocale sets the browser locale override (e.g. "en-US", "fr-FR").
func WithLocale(locale string) Option {
	return func(c *Config) { c.Locale = locale }
}

// WithTimezone sets the IANA timezone override (e.g. "America/New_York", "UTC").
func WithTimezone(tz string) Option {
	return func(c *Config) { c.Timezone = tz }
}

// WithBlockPrivateIPs enables or disables SSRF protection against private,
// loopback, link-local/cloud metadata, and special-use IP ranges on initial
// URLs, redirects, and in-page subresource requests.
func WithBlockPrivateIPs(block bool) Option {
	return func(c *Config) { c.BlockPrivateIPs = block }
}

// WithSafeDialer installs a custom anansi.SafeDialer for validating initial
// navigation URLs and intercepted CDP Fetch requests.
func WithSafeDialer(sd *anansi.SafeDialer) Option {
	return func(c *Config) { c.SafeDialer = sd }
}

// WithAllowedHosts restricts initial navigation URLs and main-frame
// Fetch.requestPaused navigations to exact hosts or "*.example.com" subdomain
// wildcards. Disallowed destinations fail with anansi.ErrHostNotAllowed.
func WithAllowedHosts(hosts ...string) Option {
	return func(c *Config) {
		c.AllowedHosts = trimNonEmptyHosts(hosts)
	}
}

// withBrowserFactory injects a custom browserFactory for unit tests.
func withBrowserFactory(f browserFactory) Option {
	return func(c *Config) { c.factory = f }
}
