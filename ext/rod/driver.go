package rod

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	gorod "github.com/go-rod/rod"
	"github.com/go-rod/rod/lib/cdp"
	"github.com/go-rod/rod/lib/proto"
)

type proxyConfig struct {
	Server     string
	Username   string
	Password   string
	BypassList string
	EgressIP   string
}

type cookieSpec struct {
	Name  string
	Value string
}

type sessionOptions struct {
	TargetURL         string
	Proxy             *proxyConfig
	UserAgent         string
	AcceptLanguage    string
	Locale            string
	Timezone          string
	ExtraHeaders      map[string]string
	SameOriginHeaders map[string]string
	Cookies           []cookieSpec
	InitScripts       []string
	BlockedResources  []ResourceType
	Viewport          Viewport
	IgnoreCertErrors  bool
	SafeDialer        *anansi.SafeDialer
	AllowedHosts      []string
}

type navigationResult struct {
	FinalURL   string
	StatusCode int
	Headers    http.Header
}

// pageSession abstracts a single isolated incognito BrowserContext + Page so
// RenderDownloader logic can be unit-tested without launching Chromium.
type pageSession interface {
	Navigate(ctx context.Context, targetURL string, waitUntil WaitUntil) (navigationResult, error)
	HTML(ctx context.Context, maxBytes int64, truncate bool) (string, error)
	WaitSelector(ctx context.Context, selector string, timeout time.Duration) error
	RunAction(ctx context.Context, action RenderAction) error
	EnableXHRCapture(ctx context.Context, patterns []string, maxCount int, maxBytes int64) error
	CapturedXHRs() []CapturedXHR
	CaptureScreenshot(ctx context.Context, format string, quality int, fullPage bool, maxBytes int64) ([]byte, error)
	ApplyStorageState(ctx context.Context, targetURL string, state StorageState) error
	ExportStorageState(ctx context.Context, targetURL string) (*StorageState, error)
	Close(ctx context.Context) error
}

// browserDriver abstracts a single managed Chromium browser process.
type browserDriver interface {
	NewIncognitoSession(ctx context.Context, opts sessionOptions) (pageSession, error)
	Alive() bool
	PID() int
	Close(ctx context.Context) error
}

// browserFactory launches or connects a browserDriver.
type browserFactory interface {
	Launch(ctx context.Context) (browserDriver, error)
}

type rodFactory struct {
	cfg    Config
	onExit func()
}

func newRodFactory(cfg Config) *rodFactory {
	return &rodFactory{cfg: cfg}
}

func (f *rodFactory) setOnExit(fn func()) {
	f.onExit = fn
}

func (f *rodFactory) Launch(ctx context.Context) (browserDriver, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	launchCtx, cancel := context.WithTimeout(ctx, f.cfg.LaunchTimeout)
	defer cancel()

	if wsURL := strings.TrimSpace(f.cfg.ControlURL); wsURL != "" {
		return f.connectRemote(launchCtx, wsURL)
	}
	return f.launchLocal(launchCtx)
}

type rodBrowserDriver struct {
	browser      *gorod.Browser
	cdpClient    *cdp.Client
	stopBrowser  func()
	cmd          *exec.Cmd
	pid          int
	userDataDir  string
	exitCh       chan struct{}
	closeTimeout time.Duration
	remote       bool

	closed    atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

func (d *rodBrowserDriver) Alive() bool {
	if d.closed.Load() {
		return false
	}
	if d.exitCh != nil {
		select {
		case <-d.exitCh:
			return false
		default:
		}
	}
	return true
}

func (d *rodBrowserDriver) PID() int {
	return d.pid
}

func (d *rodBrowserDriver) NewIncognitoSession(ctx context.Context, opts sessionOptions) (pageSession, error) {
	if !d.Alive() {
		return nil, errors.New("rod: browser process is not alive")
	}

	var guardProxy *ssrfGuardProxy
	createReq := proto.TargetCreateBrowserContext{
		DisposeOnDetach: true,
	}
	if opts.SafeDialer != nil {
		gp, err := newSSRFGuardProxy(opts.SafeDialer, opts.Proxy)
		if err != nil {
			return nil, err
		}
		guardProxy = gp
		createReq.ProxyServer = "http://" + gp.Addr()
		// Force loopback traffic through ssrfGuardProxy so 127.0.0.1/::1/localhost
		// cannot bypass SafeDialer even from workers or WebSockets (B-01).
		createReq.ProxyBypassList = "<-loopback>"
	} else if opts.Proxy != nil {
		createReq.ProxyServer = opts.Proxy.Server
		createReq.ProxyBypassList = opts.Proxy.BypassList
	}

	var ctxRes proto.TargetCreateBrowserContextResult
	if err := callCDP(ctx, d.cdpClient, "", createReq, &ctxRes); err != nil {
		if guardProxy != nil {
			_ = guardProxy.Close()
		}
		return nil, fmt.Errorf("rod: create incognito browser context: %w", err)
	}
	contextID := ctxRes.BrowserContextID

	cleanup := func(targetID proto.TargetTargetID) {
		_ = closeTargetAndContext(ctx, d.cdpClient, targetID, contextID, d.closeTimeout)
		if guardProxy != nil {
			_ = guardProxy.Close()
		}
	}

	// Suppress unintended file downloads in this incognito context so binary/PDF
	// attachment navigations never write files to disk or stall navigation.
	if err := callCDP(ctx, d.cdpClient, "", proto.BrowserSetDownloadBehavior{
		Behavior:         proto.BrowserSetDownloadBehaviorBehaviorDeny,
		BrowserContextID: contextID,
	}, nil); err != nil {
		cleanup("")
		return nil, fmt.Errorf("rod: set download behavior deny: %w", err)
	}

	var targetRes proto.TargetCreateTargetResult
	if err := callCDP(ctx, d.cdpClient, "", proto.TargetCreateTarget{
		URL:              "about:blank",
		BrowserContextID: contextID,
	}, &targetRes); err != nil {
		cleanup("")
		return nil, fmt.Errorf("rod: create page in incognito context: %w", err)
	}
	targetID := targetRes.TargetID

	var attachRes proto.TargetAttachToTargetResult
	if err := callCDP(ctx, d.cdpClient, "", proto.TargetAttachToTarget{
		TargetID: targetID,
		Flatten:  true,
	}, &attachRes); err != nil {
		cleanup(targetID)
		return nil, fmt.Errorf("rod: attach to page target: %w", err)
	}
	sessionID := attachRes.SessionID
	frameID := proto.PageFrameID(targetID)

	if opts.Viewport.Width > 0 && opts.Viewport.Height > 0 {
		scale := opts.Viewport.DeviceScaleFactor
		if scale <= 0 {
			scale = 1
		}
		if err := callCDP(ctx, d.cdpClient, sessionID, proto.EmulationSetDeviceMetricsOverride{
			Width:             opts.Viewport.Width,
			Height:            opts.Viewport.Height,
			DeviceScaleFactor: scale,
			Mobile:            opts.Viewport.Mobile,
		}, nil); err != nil {
			cleanup(targetID)
			return nil, fmt.Errorf("rod: set viewport: %w", err)
		}
	}

	if opts.Locale != "" {
		if err := callCDP(ctx, d.cdpClient, sessionID, proto.EmulationSetLocaleOverride{
			Locale: toICULocale(opts.Locale),
		}, nil); err != nil {
			cleanup(targetID)
			return nil, fmt.Errorf("rod: set locale override %q: %w", opts.Locale, err)
		}
	}

	if opts.Timezone != "" {
		if err := callCDP(ctx, d.cdpClient, sessionID, proto.EmulationSetTimezoneOverride{
			TimezoneID: opts.Timezone,
		}, nil); err != nil {
			cleanup(targetID)
			return nil, fmt.Errorf("rod: set timezone override %q: %w", opts.Timezone, err)
		}
	}

	if opts.UserAgent != "" {
		acceptLang := opts.AcceptLanguage
		if acceptLang == "" && opts.Locale != "" {
			acceptLang = strings.Join(localeLanguages(opts.Locale), ",")
		}
		if err := callCDP(ctx, d.cdpClient, sessionID, proto.NetworkSetUserAgentOverride{
			UserAgent:      opts.UserAgent,
			AcceptLanguage: acceptLang,
		}, nil); err != nil {
			cleanup(targetID)
			return nil, fmt.Errorf("rod: set user-agent: %w", err)
		}
	}

	if len(opts.ExtraHeaders) > 0 {
		if err := callCDP(ctx, d.cdpClient, sessionID, setExtraHTTPHeadersReq{
			Headers: opts.ExtraHeaders,
		}, nil); err != nil {
			cleanup(targetID)
			return nil, fmt.Errorf("rod: set extra HTTP headers: %w", err)
		}
	}

	if len(opts.Cookies) > 0 {
		cookieParams := make([]*proto.NetworkCookieParam, 0, len(opts.Cookies))
		for _, c := range opts.Cookies {
			cookieParams = append(cookieParams, &proto.NetworkCookieParam{
				Name:  c.Name,
				Value: c.Value,
				URL:   opts.TargetURL,
			})
		}
		if err := callCDP(ctx, d.cdpClient, sessionID, proto.NetworkSetCookies{
			Cookies: cookieParams,
		}, nil); err != nil {
			cleanup(targetID)
			return nil, fmt.Errorf("rod: set cookies: %w", err)
		}
	}

	for _, script := range opts.InitScripts {
		if strings.TrimSpace(script) == "" {
			continue
		}
		if err := callCDP(ctx, d.cdpClient, sessionID, proto.PageAddScriptToEvaluateOnNewDocument{
			Source: script,
		}, nil); err != nil {
			cleanup(targetID)
			return nil, fmt.Errorf("rod: add init script: %w", err)
		}
	}

	sess := &rodPageSession{
		browser:            d.browser,
		cdpClient:          d.cdpClient,
		contextID:          contextID,
		targetID:           targetID,
		sessionID:          sessionID,
		frameID:            frameID,
		guardProxy:         guardProxy,
		closeTimeout:       d.closeTimeout,
		mainFrameBlockedCh: make(chan struct{}),
		crashCh:            make(chan struct{}),
	}

	// Only pass proxy credentials to Chromium's Fetch.authRequired when not
	// already handled in Go by guardProxy.
	chromiumProxy := opts.Proxy
	if guardProxy != nil {
		chromiumProxy = nil
	}
	if err := sess.startSessionHandlers(
		ctx,
		opts.TargetURL,
		chromiumProxy,
		opts.BlockedResources,
		opts.SameOriginHeaders,
		opts.SafeDialer,
		opts.AllowedHosts,
	); err != nil {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), d.closeTimeout)
		_ = sess.Close(cleanCtx)
		cleanCancel()
		return nil, err
	}

	return sess, nil
}

// closeTargetAndContext closes the target at the browser-process level (avoiding
// rod's Page.Close targetsLock contention and renderer-side beforeunload/modal
// dialog hangs) and disposes the incognito BrowserContext under two separate
// fresh context.WithoutCancel timeouts so a hung target close can never starve
// BrowserContext disposal.
func closeTargetAndContext(
	ctx context.Context,
	client *cdp.Client,
	targetID proto.TargetTargetID,
	contextID proto.BrowserBrowserContextID,
	timeout time.Duration,
) error {
	if client == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	baseCtx := context.WithoutCancel(ctx)
	if timeout <= 0 {
		timeout = defaultCloseTimeout
	}

	var errs []error
	if targetID != "" {
		pageCtx, pageCancel := context.WithTimeout(baseCtx, timeout)
		err := callCDP(pageCtx, client, "", proto.TargetCloseTarget{
			TargetID: targetID,
		}, nil)
		pageCancel()
		if err != nil {
			errs = append(errs, fmt.Errorf("rod: close target %q: %w", targetID, err))
		}
	}
	if contextID != "" {
		disposeCtx, disposeCancel := context.WithTimeout(baseCtx, timeout)
		err := callCDP(disposeCtx, client, "", proto.TargetDisposeBrowserContext{
			BrowserContextID: contextID,
		}, nil)
		disposeCancel()
		if err != nil {
			errs = append(errs, fmt.Errorf("rod: dispose browser context %q: %w", contextID, err))
		}
	}
	return errors.Join(errs...)
}
