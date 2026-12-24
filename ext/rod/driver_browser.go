package rod

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	gorod "github.com/go-rod/rod"
	"github.com/go-rod/rod/lib/cdp"
	"github.com/go-rod/rod/lib/proto"
)

func (f *rodFactory) connectRemote(ctx context.Context, wsURL string) (browserDriver, error) {
	browser, client, stopBrowser, err := connectBrowser(ctx, wsURL)
	if err != nil {
		return nil, fmt.Errorf("rod: connect remote browser %q: %w", anansi.RedactURL(wsURL), anansi.SanitizeURLError(err, wsURL))
	}
	if f.cfg.IgnoreCertErrors {
		if err := callCDP(ctx, client, "", proto.SecuritySetIgnoreCertificateErrors{Ignore: true}, nil); err != nil {
			stopBrowser()
			return nil, fmt.Errorf("rod: set ignore cert errors: %w", err)
		}
	}
	return &rodBrowserDriver{
		browser:      browser,
		cdpClient:    client,
		stopBrowser:  stopBrowser,
		closeTimeout: f.cfg.CloseTimeout,
		remote:       true,
	}, nil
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

	args := buildChromiumArgs(f.cfg, userDataDir)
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
	if f.cfg.IgnoreCertErrors {
		if err := callCDP(ctx, client, "", proto.SecuritySetIgnoreCertificateErrors{Ignore: true}, nil); err != nil {
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), f.cfg.CloseTimeout)
			_ = callCDP(cleanCtx, client, "", proto.BrowserClose{}, nil)
			cleanCancel()
			stopBrowser()
			cleanupOnFail()
			return nil, fmt.Errorf("rod: set ignore cert errors: %w", err)
		}
	}

	return &rodBrowserDriver{
		browser:      browser,
		cdpClient:    client,
		stopBrowser:  stopBrowser,
		cmd:          cmd,
		pid:          pid,
		userDataDir:  userDataDir,
		exitCh:       exitCh,
		closeTimeout: f.cfg.CloseTimeout,
	}, nil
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
