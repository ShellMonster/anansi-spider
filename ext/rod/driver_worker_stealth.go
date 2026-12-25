package rod

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-rod/rod/lib/cdp"
	"github.com/go-rod/rod/lib/proto"
)

const (
	maxConcurrentWorkerStealthHandlers = 16
	workerStealthOverrideTimeout       = 2 * time.Second
)

type resolvedSessionOverrides struct {
	uaOverride      *proto.EmulationSetUserAgentOverride
	effectiveLocale string
}

type workerStealthConfig struct {
	uaOverride *proto.EmulationSetUserAgentOverride
	locale     string
}

func (d *rodBrowserDriver) resolveSessionUAOverride(
	ctx context.Context,
	opts sessionOptions,
	effectiveLocale string,
) (*proto.EmulationSetUserAgentOverride, error) {
	stealth := opts.Stealth || d.stealth
	uaOverride := opts.UserAgentOverride
	ua := strings.TrimSpace(opts.UserAgent)
	var nativeProduct string

	if stealth && opts.ProfileUA != nil {
		nativeUA, product, err := d.resolveNativeUserAgent(ctx)
		if err != nil {
			return nil, fmt.Errorf("rod: resolve native user-agent: %w", err)
		}
		hostGOOS := runtime.GOOS
		if d.remote {
			hostGOOS = ""
		}
		if !profileMatchesNativeBrowser(opts.ProfileUA, nativeUA, product, hostGOOS) {
			// Drop mismatched cross-version, cross-OS, or cross-brand profile
			// UA overrides so Window, Workers, JS APIs, and TLS JA4 stay
			// coherent with the running Chromium while preserving
			// opts.AcceptLanguage.
			uaOverride = nil
			ua = nativeUA
			nativeProduct = product
		}
	}

	if uaOverride != nil {
		needSanitize := stealth && (strings.Contains(uaOverride.UserAgent, "HeadlessChrome/") ||
			strings.Contains(uaOverride.UserAgent, "HeadlessEdg/"))
		wantLang := ""
		if strings.TrimSpace(uaOverride.AcceptLanguage) == "" && effectiveLocale != "" {
			wantLang = cdpAcceptLanguage(opts.AcceptLanguage, effectiveLocale)
		}
		if needSanitize || wantLang != "" {
			cp := *uaOverride
			if needSanitize {
				cp.UserAgent = sanitizeHeadlessUserAgent(cp.UserAgent)
			}
			if wantLang != "" {
				cp.AcceptLanguage = wantLang
			}
			return &cp, nil
		}
		return uaOverride, nil
	}

	needNative := stealth || cdpAcceptLanguage(opts.AcceptLanguage, effectiveLocale) != ""
	if ua == "" && needNative {
		nativeUA, product, err := d.resolveNativeUserAgent(ctx)
		if err != nil {
			return nil, fmt.Errorf("rod: resolve native user-agent: %w", err)
		}
		ua = nativeUA
		nativeProduct = product
	}
	if ua == "" {
		return nil, nil
	}
	if stealth {
		ua = sanitizeHeadlessUserAgent(ua)
	}
	override := buildUserAgentOverride(ua, opts.AcceptLanguage, effectiveLocale, nil)
	if override != nil && nativeProduct != "" {
		enrichUserAgentMetadataFromProduct(override, nativeProduct)
	}
	return override, nil
}

// enrichUserAgentMetadataFromProduct upgrades reduced Chromium UA versions
// (e.g. "156.0.0.0" from User-Agent Reduction) in UserAgentMetadata with the
// real full version reported by Browser.getVersion's Product field when the
// major versions match.
func enrichUserAgentMetadataFromProduct(override *proto.EmulationSetUserAgentOverride, nativeProduct string) {
	if override == nil || override.UserAgentMetadata == nil {
		return
	}
	brand := "Google Chrome"
	for _, b := range override.UserAgentMetadata.Brands {
		if b != nil && b.Brand == "Microsoft Edge" {
			brand = "Microsoft Edge"
			break
		}
	}
	prod := sanitizeHeadlessUserAgent(nativeProduct)
	var prodVer string
	if brand == "Microsoft Edge" {
		prodVer = extractTokenVersion(prod, "Edg/")
	}
	if prodVer == "" {
		prodVer = extractTokenVersion(prod, "Chrome/")
	}
	if prodVer == "" {
		prodVer = extractTokenVersion(prod, "Edg/")
	}
	if prodVer == "" {
		return
	}
	curFull := strings.TrimSpace(override.UserAgentMetadata.FullVersion)
	prodMajor, _, _ := strings.Cut(prodVer, ".")
	curMajor, _, _ := strings.Cut(curFull, ".")
	if prodMajor == "" || prodMajor != curMajor {
		return
	}
	if curFull == prodVer || !strings.HasSuffix(curFull, ".0.0.0") {
		return
	}
	_, secFullList := anansi.ChromiumSecCHUA(brand, prodMajor, prodVer)
	override.UserAgentMetadata.FullVersion = prodVer
	if fullList := parseSecCHUABrands(secFullList); len(fullList) > 0 {
		override.UserAgentMetadata.FullVersionList = fullList
	}
}

func applyUserAgentOverride(
	ctx context.Context,
	client *cdp.Client,
	sessionID proto.TargetSessionID,
	lightweight bool,
	uaOverride *proto.EmulationSetUserAgentOverride,
) error {
	if uaOverride == nil {
		return nil
	}
	if err := callCDP(ctx, client, sessionID, *uaOverride, nil); err != nil {
		if isUnsupportedCDPError(err) {
			fbErr := callCDP(ctx, client, sessionID, proto.NetworkSetUserAgentOverride{
				UserAgent:         uaOverride.UserAgent,
				AcceptLanguage:    uaOverride.AcceptLanguage,
				Platform:          uaOverride.Platform,
				UserAgentMetadata: uaOverride.UserAgentMetadata,
			}, nil)
			if fbErr != nil && !ignoreLightweightCDPError(lightweight, "Network.setUserAgentOverride", fbErr) {
				return fmt.Errorf("rod: set user-agent: %w", fbErr)
			}
			return nil
		}
		return fmt.Errorf("rod: set user-agent: %w", err)
	}
	return nil
}

func isWorkerTargetType(targetType proto.TargetTargetInfoType) bool {
	switch targetType {
	case "service_worker", "shared_worker", "worker":
		return true
	default:
		return false
	}
}

func (s *rodPageSession) needsWorkerStealth() bool {
	return s.stealth && (s.workerUAOverride != nil || s.workerLocale != "")
}

func (s *rodPageSession) enableWorkerStealthAutoAttach(ctx context.Context) error {
	if !s.needsWorkerStealth() {
		return nil
	}
	err := callCDP(ctx, s.cdpClient, s.sessionID, proto.TargetSetAutoAttach{
		AutoAttach:             true,
		WaitForDebuggerOnStart: true,
		Flatten:                true,
		Filter:                 pageWorkerTargetFilter,
	}, nil)
	if err != nil && isInvalidParamsCDPError(err) {
		// Older CDP implementations may reject the experimental filter parameter;
		// retry without Filter so dedicated/service workers still pause for overrides.
		err = callCDP(ctx, s.cdpClient, s.sessionID, proto.TargetSetAutoAttach{
			AutoAttach:             true,
			WaitForDebuggerOnStart: true,
			Flatten:                true,
		}, nil)
	}
	if err != nil && !ignoreLightweightCDPError(s.lightweightCDP, "Target.setAutoAttach", err) {
		return fmt.Errorf("rod: enable target auto-attach: %w", err)
	}
	return nil
}

func (s *rodPageSession) isOwnedPageWorkerTarget(ev *proto.TargetAttachedToTarget) bool {
	if ev == nil || ev.SessionID == "" || ev.SessionID == s.sessionID || ev.TargetInfo == nil {
		return false
	}
	if !isWorkerTargetType(ev.TargetInfo.Type) {
		return false
	}
	if s.contextID != "" {
		return ev.TargetInfo.BrowserContextID == s.contextID
	}
	return ev.TargetInfo.BrowserContextID == ""
}

func (s *rodPageSession) handlePageWorkerAttached(
	ctx context.Context,
	ev *proto.TargetAttachedToTarget,
	sem chan struct{},
	wg *sync.WaitGroup,
) {
	if ev == nil || ev.SessionID == "" || ev.SessionID == s.sessionID {
		return
	}
	if s.needsWorkerStealth() && s.isOwnedPageWorkerTarget(ev) {
		cfg := &workerStealthConfig{
			uaOverride: s.workerUAOverride,
			locale:     s.workerLocale,
		}
		dispatchWorkerStealth(ctx, s.cdpClient, ev.SessionID, cfg, ev.WaitingForDebugger, sem, wg)
		return
	}
	if ev.WaitingForDebugger {
		dispatchWorkerResumeOnly(ctx, s.cdpClient, ev.SessionID, wg)
	}
}

func applyWorkerStealthOverrides(
	ctx context.Context,
	client *cdp.Client,
	workerSessionID proto.TargetSessionID,
	cfg *workerStealthConfig,
	waitingForDebugger bool,
) {
	workerCtx, cancel := context.WithTimeout(ctx, workerStealthOverrideTimeout)
	defer cancel()
	if waitingForDebugger {
		defer resumeWorkerIfWaiting(ctx, client, workerSessionID)
	}
	if cfg == nil {
		return
	}
	if cfg.locale != "" {
		_ = callCDP(workerCtx, client, workerSessionID, proto.EmulationSetLocaleOverride{
			Locale: toICULocale(cfg.locale),
		}, nil)
	}
	if cfg.uaOverride != nil {
		_ = applyUserAgentOverride(workerCtx, client, workerSessionID, true, cfg.uaOverride)
	}
}

func resumeWorkerIfWaiting(
	ctx context.Context,
	client *cdp.Client,
	workerSessionID proto.TargetSessionID,
) {
	if client == nil || workerSessionID == "" || ctx.Err() != nil {
		return
	}
	resumeCtx, cancel := context.WithTimeout(ctx, workerStealthOverrideTimeout)
	defer cancel()
	_ = callCDP(resumeCtx, client, workerSessionID, proto.RuntimeRunIfWaitingForDebugger{}, nil)
}

func dispatchWorkerResumeOnly(
	ctx context.Context,
	client *cdp.Client,
	workerSessionID proto.TargetSessionID,
	wg *sync.WaitGroup,
) bool {
	if client == nil || workerSessionID == "" || ctx.Err() != nil {
		return false
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		resumeWorkerIfWaiting(ctx, client, workerSessionID)
	}()
	return true
}

// dispatchWorkerStealth runs worker stealth overrides on a bounded,
// WaitGroup-tracked goroutine without blocking the CDP event loop. If sem is
// saturated and waitingForDebugger is true, it immediately spawns a lightweight
// Runtime.runIfWaitingForDebugger fallback so a paused worker never freezes.
func dispatchWorkerStealth(
	ctx context.Context,
	client *cdp.Client,
	workerSessionID proto.TargetSessionID,
	cfg *workerStealthConfig,
	waitingForDebugger bool,
	sem chan struct{},
	wg *sync.WaitGroup,
) bool {
	if client == nil || workerSessionID == "" || ctx.Err() != nil {
		return false
	}
	select {
	case sem <- struct{}{}:
	default:
		if waitingForDebugger {
			return dispatchWorkerResumeOnly(ctx, client, workerSessionID, wg)
		}
		return false
	}
	wg.Add(1)
	go func() {
		defer func() {
			<-sem
			wg.Done()
		}()
		applyWorkerStealthOverrides(ctx, client, workerSessionID, cfg, waitingForDebugger)
	}()
	return true
}

// filterRedundantExtraHeaders drops Accept-Language from Network.setExtraHTTPHeaders
// when Emulation.setUserAgentOverride already configured AcceptLanguage natively
// so Chromium preserves canonical wire header ordering without duplicate overrides.
func filterRedundantExtraHeaders(extra map[string]string, uaOverride *proto.EmulationSetUserAgentOverride) map[string]string {
	if len(extra) == 0 || uaOverride == nil || uaOverride.AcceptLanguage == "" {
		return extra
	}
	hasAcceptLang := false
	for k := range extra {
		if strings.EqualFold(strings.TrimSpace(k), "accept-language") {
			hasAcceptLang = true
			break
		}
	}
	if !hasAcceptLang {
		return extra
	}
	filtered := make(map[string]string, len(extra)-1)
	for k, v := range extra {
		if strings.EqualFold(strings.TrimSpace(k), "accept-language") {
			continue
		}
		filtered[k] = v
	}
	return filtered
}
