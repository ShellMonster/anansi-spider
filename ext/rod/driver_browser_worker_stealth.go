package rod

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/go-rod/rod/lib/proto"
)

var (
	// browserWorkerTargetFilter attaches only shared and service workers at the
	// browser level so page-level FrameAutoAttacher handles dedicated workers
	// without double-pausing service workers in Blink.
	browserWorkerTargetFilter = proto.TargetTargetFilter{
		{Type: "shared_worker"},
		{Type: "service_worker"},
	}

	// pageWorkerTargetFilter attaches only dedicated workers at the page level.
	pageWorkerTargetFilter = proto.TargetTargetFilter{
		{Type: "worker"},
	}
)

func (d *rodBrowserDriver) registerWorkerStealth(contextID proto.BrowserBrowserContextID, cfg *workerStealthConfig) {
	if d == nil || contextID == "" || cfg == nil {
		return
	}
	d.workerStealthMu.Lock()
	if d.workerStealthByContext == nil {
		d.workerStealthByContext = make(map[proto.BrowserBrowserContextID]*workerStealthConfig)
	}
	d.workerStealthByContext[contextID] = cfg
	d.workerStealthMu.Unlock()
}

func (d *rodBrowserDriver) unregisterWorkerStealth(contextID proto.BrowserBrowserContextID) {
	if d == nil || contextID == "" {
		return
	}
	d.workerStealthMu.Lock()
	delete(d.workerStealthByContext, contextID)
	d.workerStealthMu.Unlock()
}

func (d *rodBrowserDriver) lookupWorkerStealth(info *proto.TargetTargetInfo) *workerStealthConfig {
	if d == nil || info == nil || info.BrowserContextID == "" || !isWorkerTargetType(info.Type) {
		return nil
	}
	d.workerStealthMu.RLock()
	cfg := d.workerStealthByContext[info.BrowserContextID]
	d.workerStealthMu.RUnlock()
	return cfg
}

// ensureBrowserWorkerStealth subscribes to browser-level Target.attachedToTarget
// events and enables browser-level Target.setAutoAttach for shared_worker and
// service_worker targets once per rodBrowserDriver.
//
// The event subscription starts BEFORE sending Target.setAutoAttach so any
// immediately attached paused targets are guaranteed to receive
// Runtime.runIfWaitingForDebugger without deadlocking.
func (d *rodBrowserDriver) ensureBrowserWorkerStealth(ctx context.Context) error {
	if d == nil || d.cdpClient == nil || d.browser == nil {
		return nil
	}

	d.browserAutoAttachMu.Lock()
	defer d.browserAutoAttachMu.Unlock()

	if d.browserAutoAttachDone || d.closed.Load() {
		return nil
	}

	loopCtx, stopLoop := context.WithCancel(context.Background())
	msgs := d.browser.Context(loopCtx).Event()
	done := make(chan struct{})

	go func() {
		defer close(done)
		var (
			handlerWG sync.WaitGroup
			workerSem = make(chan struct{}, maxConcurrentWorkerStealthHandlers)
		)
		for msg := range msgs {
			if msg == nil || msg.SessionID != "" || msg.Method != "Target.attachedToTarget" {
				continue
			}
			var ev proto.TargetAttachedToTarget
			if !msg.Load(&ev) {
				continue
			}
			d.handleBrowserWorkerAttached(loopCtx, &ev, workerSem, &handlerWG)
		}
		handlerWG.Wait()
	}()

	err := callCDP(ctx, d.cdpClient, "", proto.TargetSetAutoAttach{
		AutoAttach:             true,
		WaitForDebuggerOnStart: true,
		Flatten:                true,
		Filter:                 browserWorkerTargetFilter,
	}, nil)
	if err != nil {
		stopLoop()
		<-done
		if ignoreLightweightCDPError(d.lightweightCDP, "Target.setAutoAttach", err) {
			d.browserAutoAttachDone = true
			return nil
		}
		if isInvalidParamsCDPError(err) {
			slog.Debug("rod: browser-level Target.setAutoAttach filter unsupported; skipping browser worker auto-attach", "err", err)
			d.browserAutoAttachDone = true
			return nil
		}
		return fmt.Errorf("rod: enable browser target auto-attach: %w", err)
	}

	d.stopBrowserWorkerLoop = stopLoop
	d.browserWorkerDone = done
	d.browserAutoAttachDone = true
	return nil
}

func (d *rodBrowserDriver) stopBrowserWorkerStealth() {
	if d == nil {
		return
	}
	d.browserAutoAttachMu.Lock()
	stopLoop := d.stopBrowserWorkerLoop
	done := d.browserWorkerDone
	d.stopBrowserWorkerLoop = nil
	d.browserWorkerDone = nil
	d.browserAutoAttachDone = true
	d.browserAutoAttachMu.Unlock()

	if stopLoop != nil {
		stopLoop()
	}
	if done != nil {
		<-done
	}
}

func (d *rodBrowserDriver) handleBrowserWorkerAttached(
	ctx context.Context,
	ev *proto.TargetAttachedToTarget,
	sem chan struct{},
	wg *sync.WaitGroup,
) {
	if ev == nil || ev.SessionID == "" {
		return
	}
	if cfg := d.lookupWorkerStealth(ev.TargetInfo); cfg != nil {
		dispatchWorkerStealth(ctx, d.cdpClient, ev.SessionID, cfg, ev.WaitingForDebugger, sem, wg)
		return
	}
	if ev.WaitingForDebugger {
		dispatchWorkerResumeOnly(ctx, d.cdpClient, ev.SessionID, wg)
	}
}
