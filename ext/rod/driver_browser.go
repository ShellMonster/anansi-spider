package rod

import (
	"context"
	"errors"
	"fmt"
	"os"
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

func (d *rodBrowserDriver) initBrowser(ctx context.Context, ignoreCertErrors bool) error {
	if ignoreCertErrors {
		if err := callCDP(ctx, d.cdpClient, "", proto.SecuritySetIgnoreCertificateErrors{Ignore: true}, nil); err != nil {
			return fmt.Errorf("rod: set ignore cert errors: %w", err)
		}
	}
	if d.stealth {
		if err := d.ensureBrowserWorkerStealth(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (f *rodFactory) connectRemote(ctx context.Context, wsURL string) (browserDriver, error) {
	browser, client, stopBrowser, err := connectBrowser(ctx, wsURL)
	if err != nil {
		return nil, fmt.Errorf("rod: connect remote browser %q: %w", anansi.RedactURL(wsURL), anansi.SanitizeURLError(err, wsURL))
	}
	drv := &rodBrowserDriver{
		browser:        browser,
		cdpClient:      client,
		stopBrowser:    stopBrowser,
		closeTimeout:   f.cfg.CloseTimeout,
		remote:         true,
		stealth:        f.cfg.Stealth,
		lightweightCDP: f.cfg.LightweightCDP,
	}
	if err := drv.initBrowser(ctx, f.cfg.IgnoreCertErrors); err != nil {
		stopBrowser()
		return nil, err
	}
	return drv, nil
}

func (f *rodFactory) launchLocal(ctx context.Context) (browserDriver, error) {
	binPath, err := resolveExecutablePath(f.cfg.ExecutablePath)
	if err != nil {
		return nil, err
	}

	userDataDir, err := os.MkdirTemp("", "anansi-rod-*")
	if err != nil {
		return nil, fmt.Errorf("rod: create temp user-data-dir: %w", err)
	}
	if err := seedChromiumPreferences(userDataDir, f.cfg); err != nil {
		_ = os.RemoveAll(userDataDir)
		return nil, err
	}

	probedStealthUA := f.resolveStealthProcessUA(ctx, binPath)
	args := buildChromiumArgsWithUA(f.cfg, userDataDir, probedStealthUA)
	cmd := exec.Command(binPath, args...)
	setProcessGroup(cmd)

	scanner := newDevToolsScanner()
	cmd.Stderr = scanner

	if err := cmd.Start(); err != nil {
		_ = os.RemoveAll(userDataDir)
		return nil, fmt.Errorf("rod: start chromium %q: %w", binPath, err)
	}

	pid := 0
	if cmd.Process != nil {
		pid = cmd.Process.Pid
	}

	exitCh := make(chan struct{})
	var exitErr atomic.Pointer[error]
	onExit := f.onExit
	go func() {
		werr := cmd.Wait()
		if werr != nil {
			exitErr.Store(&werr)
		}
		close(exitCh)
		if onExit != nil {
			onExit()
		}
	}()

	cleanupOnFail := func() {
		killProcessGroup(pid)
		<-exitCh
		_ = os.RemoveAll(userDataDir)
	}

	var wsURL string
	select {
	case wsURL = <-scanner.wsCh:
	case <-exitCh:
		_ = os.RemoveAll(userDataDir)
		var waitErr error
		if p := exitErr.Load(); p != nil {
			waitErr = *p
		}
		tail := scanner.tailString()
		if tail != "" {
			return nil, fmt.Errorf("rod: chromium exited before DevTools ready (%v): %s", waitErr, tail)
		}
		return nil, fmt.Errorf("rod: chromium exited before DevTools ready: %v", waitErr)
	case <-ctx.Done():
		cleanupOnFail()
		return nil, fmt.Errorf("rod: wait for chromium DevTools URL: %w", ctx.Err())
	}

	browser, client, stopBrowser, err := connectBrowser(ctx, wsURL)
	if err != nil {
		cleanupOnFail()
		return nil, fmt.Errorf("rod: connect chromium DevTools %q: %w", anansi.RedactURL(wsURL), anansi.SanitizeURLError(err, wsURL))
	}

	drv := &rodBrowserDriver{
		browser:        browser,
		cdpClient:      client,
		stopBrowser:    stopBrowser,
		cmd:            cmd,
		pid:            pid,
		userDataDir:    userDataDir,
		exitCh:         exitCh,
		closeTimeout:   f.cfg.CloseTimeout,
		stealth:        f.cfg.Stealth,
		lightweightCDP: f.cfg.LightweightCDP,
	}
	if err := drv.initBrowser(ctx, f.cfg.IgnoreCertErrors); err != nil {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), f.cfg.CloseTimeout)
		_ = callCDP(cleanCtx, client, "", proto.BrowserClose{}, nil)
		cleanCancel()
		stopBrowser()
		cleanupOnFail()
		return nil, err
	}
	return drv, nil
}

// connectBrowser dials wsURL explicitly over cdp.WebSocket with a
// browser-lifetime context (kept alive for rod's CDP event loop until
// stopBrowser is invoked on Close) while honoring launchCtx cancellation and
// timeout during both the WebSocket dial/handshake and Connect handshake.
//
// Calling stopBrowser cancels browserCtx and closes the underlying WebSocket
// so remote WithControlURL teardown terminates cdp.consumeMessages() and
// browser.initEvents() with zero socket or goroutine leaks (without sending
// Browser.close to the shared remote browser).
func connectBrowser(launchCtx context.Context, wsURL string) (*gorod.Browser, *cdp.Client, func(), error) {
	ws := &cdp.WebSocket{}
	if err := ws.Connect(launchCtx, wsURL, nil); err != nil {
		return nil, nil, nil, err
	}

	browserCtx, cancelBrowser := context.WithCancel(context.Background())
	var stopOnce sync.Once
	stopBrowser := func() {
		stopOnce.Do(func() {
			cancelBrowser()
			_ = ws.Close()
		})
	}
	stopWatch := context.AfterFunc(launchCtx, stopBrowser)

	client := cdp.New().Start(ws)
	browser := gorod.New().Client(client).NoDefaultDevice().Context(browserCtx)
	err := browser.Connect()
	if err == nil {
		// Enable Target.targetCreated discovery once at browser level so
		// sessions can immediately close unexpected child popup targets (B-01).
		_ = callCDP(launchCtx, client, "", proto.TargetSetDiscoverTargets{Discover: true}, nil)
	}
	if !stopWatch() {
		stopBrowser()
		if launchCtx.Err() != nil {
			return nil, nil, nil, launchCtx.Err()
		}
		if err != nil {
			return nil, nil, nil, err
		}
		return nil, nil, nil, context.Canceled
	}
	if err != nil {
		stopBrowser()
		return nil, nil, nil, err
	}
	return browser, client, stopBrowser, nil
}

func (d *rodBrowserDriver) Close(ctx context.Context) error {
	d.closeOnce.Do(func() {
		d.closed.Store(true)
		d.stopBrowserWorkerStealth()

		closeTimeout := d.closeTimeout
		if closeTimeout <= 0 {
			closeTimeout = defaultCloseTimeout
		}

		// Close via CDP using a fresh bounded context so an already-canceled
		// caller context cannot skip shutting down Chromium.
		cdpCtx, cancel := context.WithTimeout(context.Background(), closeTimeout)
		defer cancel()

		var errs []error
		if d.browser != nil && !d.remote {
			if err := d.browser.Context(cdpCtx).Close(); err != nil {
				// Ignore benign errors when Chromium is already exiting.
				if d.exitCh == nil {
					errs = append(errs, err)
				}
			}
		}
		if d.stopBrowser != nil {
			d.stopBrowser()
		}

		if d.exitCh != nil {
			grace := closeTimeout
			if grace > time.Second {
				grace = time.Second
			}
			timer := time.NewTimer(grace)
			select {
			case <-d.exitCh:
				timer.Stop()
			case <-timer.C:
				killProcessGroup(d.pid)
				<-d.exitCh
			}
			// Always signal the process group after exit as well to catch any
			// lingering child helper processes (crashpad, renderer, GPU).
			killProcessGroup(d.pid)
		}

		if d.userDataDir != "" {
			if err := os.RemoveAll(d.userDataDir); err != nil {
				errs = append(errs, err)
			}
		}

		_ = ctx // caller ctx acknowledged; cleanup is intentionally bounded and unconditional
		d.closeErr = errors.Join(errs...)
	})
	return d.closeErr
}

func (d *rodBrowserDriver) resolveNativeUserAgent(ctx context.Context) (string, string, error) {
	d.nativeUAMu.Lock()
	if d.nativeUAResolved {
		ua := d.nativeUA
		product := d.nativeProduct
		d.nativeUAMu.Unlock()
		return ua, product, nil
	}
	d.nativeUAMu.Unlock()

	var ver proto.BrowserGetVersionResult
	if err := callCDP(ctx, d.cdpClient, "", proto.BrowserGetVersion{}, &ver); err != nil {
		if isUnsupportedCDPError(err) {
			d.nativeUAMu.Lock()
			d.nativeUA = ""
			d.nativeProduct = ""
			d.nativeUAResolved = true
			d.nativeUAMu.Unlock()
			return "", "", nil
		}
		return "", "", err
	}
	ua := strings.TrimSpace(ver.UserAgent)
	product := strings.TrimSpace(ver.Product)
	d.nativeUAMu.Lock()
	d.nativeUA = ua
	d.nativeProduct = product
	d.nativeUAResolved = true
	d.nativeUAMu.Unlock()
	return ua, product, nil
}

func (d *rodBrowserDriver) configurePageSession(
	ctx context.Context,
	sessionID proto.TargetSessionID,
	opts sessionOptions,
) (resolvedSessionOverrides, error) {
	if opts.Viewport.Width > 0 && opts.Viewport.Height > 0 {
		scale := opts.Viewport.DeviceScaleFactor
		if scale <= 0 {
			scale = 1
		}
		screenW, screenH := alignedWindowSize(opts.Viewport)
		if err := callCDP(ctx, d.cdpClient, sessionID, proto.EmulationSetDeviceMetricsOverride{
			Width:             opts.Viewport.Width,
			Height:            opts.Viewport.Height,
			DeviceScaleFactor: scale,
			Mobile:            opts.Viewport.Mobile,
			ScreenWidth:       &screenW,
			ScreenHeight:      &screenH,
		}, nil); err != nil && !ignoreLightweightCDPError(d.lightweightCDP, "Emulation.setDeviceMetricsOverride", err) {
			return resolvedSessionOverrides{}, fmt.Errorf("rod: set viewport: %w", err)
		}
	}

	acceptLang := opts.AcceptLanguage
	if strings.TrimSpace(acceptLang) == "" && opts.UserAgentOverride != nil {
		acceptLang = opts.UserAgentOverride.AcceptLanguage
	}
	effectiveLocale := resolveEffectiveLocaleForMode(opts.Locale, acceptLang, opts.Stealth || d.stealth)
	if effectiveLocale != "" {
		if err := callCDP(ctx, d.cdpClient, sessionID, proto.EmulationSetLocaleOverride{
			Locale: toICULocale(effectiveLocale),
		}, nil); err != nil && !ignoreLightweightCDPError(d.lightweightCDP, "Emulation.setLocaleOverride", err) {
			return resolvedSessionOverrides{}, fmt.Errorf("rod: set locale override %q: %w", effectiveLocale, err)
		}
	}

	if opts.Timezone != "" {
		if err := callCDP(ctx, d.cdpClient, sessionID, proto.EmulationSetTimezoneOverride{
			TimezoneID: opts.Timezone,
		}, nil); err != nil && !ignoreLightweightCDPError(d.lightweightCDP, "Emulation.setTimezoneOverride", err) {
			return resolvedSessionOverrides{}, fmt.Errorf("rod: set timezone override %q: %w", opts.Timezone, err)
		}
	}

	uaOverride, err := d.resolveSessionUAOverride(ctx, opts, effectiveLocale)
	if err != nil {
		return resolvedSessionOverrides{}, err
	}
	if err := applyUserAgentOverride(ctx, d.cdpClient, sessionID, d.lightweightCDP, uaOverride); err != nil {
		return resolvedSessionOverrides{}, err
	}

	if extraHeaders := filterRedundantExtraHeaders(opts.ExtraHeaders, uaOverride); len(extraHeaders) > 0 {
		if err := callCDP(ctx, d.cdpClient, sessionID, setExtraHTTPHeadersReq{
			Headers: extraHeaders,
		}, nil); err != nil {
			return resolvedSessionOverrides{}, fmt.Errorf("rod: set extra HTTP headers: %w", err)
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
			return resolvedSessionOverrides{}, fmt.Errorf("rod: set cookies: %w", err)
		}
	}

	for _, script := range opts.InitScripts {
		if strings.TrimSpace(script) == "" {
			continue
		}
		if err := callCDP(ctx, d.cdpClient, sessionID, proto.PageAddScriptToEvaluateOnNewDocument{
			Source: script,
		}, nil); err != nil {
			if ignoreLightweightCDPError(d.lightweightCDP, "Page.addScriptToEvaluateOnNewDocument", err) {
				break
			}
			return resolvedSessionOverrides{}, fmt.Errorf("rod: add init script: %w", err)
		}
	}

	return resolvedSessionOverrides{
		uaOverride:      uaOverride,
		effectiveLocale: effectiveLocale,
	}, nil
}
