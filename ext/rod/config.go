package rod

import (
	"net/http"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

const (
	defaultPoolSize          = 4
	defaultMaxBrowsers       = 1
	defaultMaxUsesPerBrowser = 500
	defaultRequestTimeout    = 30 * time.Second
	defaultLaunchTimeout     = 30 * time.Second
	defaultCloseTimeout      = 5 * time.Second
	defaultMaxBodyBytes      = 16 << 20 // 16 MiB, aligned with anansi.HTTPDownloader
	defaultViewportWidth     = 1366
	defaultViewportHeight    = 768
)

// WaitUntil selects the Chromium page lifecycle event awaited after navigation.
type WaitUntil string

const (
	// WaitDOMContentLoaded waits until the main frame emits DOMContentLoaded.
	WaitDOMContentLoaded WaitUntil = "domcontentloaded"

	// WaitLoad waits until the main frame emits the load event (window.onload).
	WaitLoad WaitUntil = "load"

	// WaitNetworkIdle waits until the main frame emits networkIdle (0 active
	// network connections for 500ms).
	WaitNetworkIdle WaitUntil = "networkidle"

	// WaitNetworkAlmostIdle waits until the main frame emits networkAlmostIdle
	// (at most 2 active network connections for 500ms).
	WaitNetworkAlmostIdle WaitUntil = "networkalmostidle"
)

// ResourceType identifies a Chromium network resource category that may be
// intercepted and blocked during page rendering.
type ResourceType string

const (
	ResourceImage      ResourceType = "Image"
	ResourceMedia      ResourceType = "Media"
	ResourceFont       ResourceType = "Font"
	ResourceStylesheet ResourceType = "Stylesheet"
	ResourceOther      ResourceType = "Other"
)

// Viewport configures the browser page viewport dimensions.
type Viewport struct {
	Width             int
	Height            int
	DeviceScaleFactor float64
	Mobile            bool
}

// Config configures a RenderDownloader and its managed Chromium browser pool.
type Config struct {
	// PoolSize bounds the maximum number of concurrent BrowserContext render
	// sessions across the pool (default 4).
	PoolSize int

	// MaxBrowsers bounds the maximum number of managed Chromium browser
	// processes kept in the pool (default 1, clamped to [1, PoolSize]).
	MaxBrowsers int

	// MaxUsesPerBrowser recycles a managed Chromium process after serving this
	// many requests (default 500; 0 disables automatic recycling).
	MaxUsesPerBrowser int

	// ExecutablePath overrides automatic local Chromium binary discovery.
	ExecutablePath string

	// ControlURL connects to an already-running remote Chromium DevTools
	// WebSocket endpoint instead of launching local Chromium processes.
	ControlURL string

	// LightweightCDP enables graceful degradation for minimal/lightweight CDP
	// backends (such as Lightpanda connected via ControlURL) that do not
	// implement every Chromium-specific CDP domain. When enabled, unsupported
	// (-32601) errors on optional enhancement domains (Browser.setDownloadBehavior,
	// Inspector.enable, Emulation.*, Page.addScriptToEvaluateOnNewDocument,
	// Page.setLifecycleEventsEnabled, Page.createIsolatedWorld) degrade
	// gracefully instead of aborting Download. Core navigation and security
	// boundaries (SafeDialer, AllowedHosts, Fetch interception) never weaken.
	LightweightCDP bool

	// Headless controls whether local Chromium launches in headless mode
	// (default true).
	Headless bool

	// NoSandbox appends --no-sandbox when launching local Chromium (useful in
	// unprivileged Linux containers).
	NoSandbox bool

	// ExtraArgs appends additional CLI flags when launching local Chromium.
	ExtraArgs []string

	// RequestTimeout is the fallback per-attempt timeout when
	// Attempt.Request.Timeout is <= 0 (default 30s).
	RequestTimeout time.Duration

	// LaunchTimeout bounds launching and connecting to a Chromium process
	// (default 30s).
	LaunchTimeout time.Duration

	// CloseTimeout bounds graceful CDP shutdown before force-killing the
	// Chromium process group (default 5s).
	CloseTimeout time.Duration

	// DefaultRenderWait is the fallback post-load wait when
	// Attempt.Request.RenderWait is <= 0 (default 0).
	DefaultRenderWait time.Duration

	// WaitUntil selects the navigation lifecycle event to await (default WaitLoad).
	WaitUntil WaitUntil

	// MaxBodyBytes caps the rendered HTML body size in bytes (default 16 MiB).
	MaxBodyBytes int64

	// TruncateOnMaxBody truncates oversized rendered HTML to MaxBodyBytes
	// instead of returning *anansi.BodyTooLargeError.
	TruncateOnMaxBody bool

	// DisableImages blocks Image network requests during rendering.
	DisableImages bool

	// BlockedResourceTypes blocks additional network resource categories during
	// rendering.
	BlockedResourceTypes []ResourceType

	// Stealth injects an anti-automation init script via EvalOnNewDocument and
	// disables Chromium's AutomationControlled blink feature when launching.
	Stealth bool

	// InitScripts are additional JavaScript snippets evaluated on every new
	// document before page scripts execute.
	InitScripts []string

	// UserAgent sets a default User-Agent when the request does not provide one.
	UserAgent string

	// ExtraHeaders sets default extra HTTP headers sent with every rendered
	// request; per-request headers take precedence.
	ExtraHeaders http.Header

	// Proxy sets a fallback proxy URL when Attempt.Proxy is nil.
	Proxy string

	// ProxyBypassList sets Chromium's optional per-BrowserContext proxy bypass
	// list (e.g. "<-loopback>" to route loopback traffic through proxies).
	ProxyBypassList string

	// IgnoreCertErrors ignores TLS certificate errors on created browser
	// instances (useful with MITM/intercepting proxies or self-signed targets).
	IgnoreCertErrors bool

	// Viewport overrides the page viewport dimensions (default 1366x768).
	Viewport Viewport

	// Locale overrides the browser locale (e.g. "en-US", "fr-FR"). When set,
	// local Chromium launches with --lang=<locale>, each incognito session
	// applies Emulation.setLocaleOverride, and Emulation.setUserAgentOverride
	// propagates AcceptLanguage natively in C++ across Window and Workers.
	Locale string

	// Timezone overrides the browser timezone via Emulation.setTimezoneOverride
	// using an IANA timezone identifier (e.g. "America/New_York", "Asia/Tokyo").
	Timezone string

	// BlockPrivateIPs enables SSRF protection using a default anansi.SafeDialer
	// so private, loopback, link-local/cloud metadata, and special-use IP ranges
	// are rejected on initial navigation, redirects, and in-page subresources.
	BlockPrivateIPs bool

	// SafeDialer installs a custom anansi.SafeDialer for validating initial
	// navigation URLs and every intercepted CDP Fetch request.
	SafeDialer *anansi.SafeDialer

	// AllowedHosts, when non-empty, restricts initial navigation URLs and
	// main-frame Fetch.requestPaused navigations to exact hosts or
	// "*.example.com" subdomain wildcards. Violations return
	// anansi.ErrHostNotAllowed.
	AllowedHosts []string

	// factory overrides browser launching for deterministic unit testing.
	factory browserFactory
}

// DefaultConfig returns production-tuned RenderDownloader defaults.
func DefaultConfig() Config {
	return Config{
		PoolSize:          defaultPoolSize,
		MaxBrowsers:       defaultMaxBrowsers,
		MaxUsesPerBrowser: defaultMaxUsesPerBrowser,
		Headless:          true,
		RequestTimeout:    defaultRequestTimeout,
		LaunchTimeout:     defaultLaunchTimeout,
		CloseTimeout:      defaultCloseTimeout,
		WaitUntil:         WaitLoad,
		MaxBodyBytes:      defaultMaxBodyBytes,
		Viewport: Viewport{
			Width:             defaultViewportWidth,
			Height:            defaultViewportHeight,
			DeviceScaleFactor: 1,
		},
	}
}

func (c *Config) normalize() {
	if c.PoolSize <= 0 {
		c.PoolSize = defaultPoolSize
	}
	if c.MaxBrowsers <= 0 {
		c.MaxBrowsers = defaultMaxBrowsers
	}
	if c.MaxBrowsers > c.PoolSize {
		c.MaxBrowsers = c.PoolSize
	}
	if c.MaxUsesPerBrowser < 0 {
		c.MaxUsesPerBrowser = 0
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = defaultRequestTimeout
	}
	if c.LaunchTimeout <= 0 {
		c.LaunchTimeout = defaultLaunchTimeout
	}
	if c.CloseTimeout <= 0 {
		c.CloseTimeout = defaultCloseTimeout
	}
	c.WaitUntil = normalizeWaitUntil(c.WaitUntil)
	if c.MaxBodyBytes <= 0 {
		c.MaxBodyBytes = defaultMaxBodyBytes
	}
	if c.Viewport.Width <= 0 {
		c.Viewport.Width = defaultViewportWidth
	}
	if c.Viewport.Height <= 0 {
		c.Viewport.Height = defaultViewportHeight
	}
	if c.Viewport.DeviceScaleFactor <= 0 {
		c.Viewport.DeviceScaleFactor = 1
	}
	if len(c.ExtraArgs) > 0 {
		cp := make([]string, len(c.ExtraArgs))
		copy(cp, c.ExtraArgs)
		c.ExtraArgs = cp
	}
	if len(c.InitScripts) > 0 {
		cp := make([]string, len(c.InitScripts))
		copy(cp, c.InitScripts)
		c.InitScripts = cp
	}
	if c.ExtraHeaders != nil {
		c.ExtraHeaders = c.ExtraHeaders.Clone()
	}
	c.Locale = strings.TrimSpace(c.Locale)
	c.Timezone = strings.TrimSpace(c.Timezone)
	c.SafeDialer = anansi.ResolveSafeDialer(c.SafeDialer, c.BlockPrivateIPs, nil)
	c.AllowedHosts = trimNonEmptyHosts(c.AllowedHosts)
	c.BlockedResourceTypes = normalizeBlockedResources(c.DisableImages, c.BlockedResourceTypes)
}

func trimNonEmptyHosts(hosts []string) []string {
	if len(hosts) == 0 {
		return nil
	}
	out := make([]string, 0, len(hosts))
	for _, h := range hosts {
		if trimmed := strings.TrimSpace(h); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func normalizeWaitUntil(w WaitUntil) WaitUntil {
	switch WaitUntil(strings.ToLower(strings.TrimSpace(string(w)))) {
	case WaitDOMContentLoaded:
		return WaitDOMContentLoaded
	case WaitLoad:
		return WaitLoad
	case WaitNetworkIdle:
		return WaitNetworkIdle
	case WaitNetworkAlmostIdle:
		return WaitNetworkAlmostIdle
	default:
		return WaitLoad
	}
}

func normalizeBlockedResources(disableImages bool, types []ResourceType) []ResourceType {
	if !disableImages && len(types) == 0 {
		return nil
	}
	seen := make(map[ResourceType]struct{}, len(types)+1)
	out := make([]ResourceType, 0, len(types)+1)
	if disableImages {
		seen[ResourceImage] = struct{}{}
		out = append(out, ResourceImage)
	}
	for _, rt := range types {
		rt = ResourceType(strings.TrimSpace(string(rt)))
		if rt == "" {
			continue
		}
		if _, dup := seen[rt]; dup {
			continue
		}
		seen[rt] = struct{}{}
		out = append(out, rt)
	}
	return out
}
