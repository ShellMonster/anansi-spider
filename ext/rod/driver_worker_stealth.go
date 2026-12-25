package rod

import (
	"context"
	"fmt"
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

func (d *rodBrowserDriver) resolveSessionUAOverride(
	ctx context.Context,
	opts sessionOptions,
	effectiveLocale string,
) (*proto.EmulationSetUserAgentOverride, error) {
	if opts.UserAgentOverride != nil {
		if opts.Stealth && strings.Contains(opts.UserAgentOverride.UserAgent, "HeadlessChrome/") {
			cp := *opts.UserAgentOverride
			cp.UserAgent = sanitizeHeadlessUserAgent(cp.UserAgent)
			return &cp, nil
		}
		return opts.UserAgentOverride, nil
	}

	ua := strings.TrimSpace(opts.UserAgent)
	var nativeProduct string
	needNative := opts.Stealth || cdpAcceptLanguage(opts.AcceptLanguage, effectiveLocale) != ""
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
	if opts.Stealth {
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
	prod := sanitizeHeadlessUserAgent(nativeProduct)
	prodVer := extractTokenVersion(prod, "Chrome/")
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
	brand := "Google Chrome"
	for _, b := range override.UserAgentMetadata.Brands {
		if b != nil && b.Brand == "Microsoft Edge" {
			brand = "Microsoft Edge"
			break
		}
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

func (s *rodPageSession) needsWorkerStealth() bool {
	return s.stealth && (s.workerUAOverride != nil || s.workerLocale != "")
}

func (s *rodPageSession) enableWorkerStealthAutoAttach(ctx context.Context) error {
	if !s.needsWorkerStealth() {
		return nil
	}
	if err := callCDP(ctx, s.cdpClient, s.sessionID, proto.TargetSetAutoAttach{
		AutoAttach:             true,
		WaitForDebuggerOnStart: false,
		Flatten:                true,
	}, nil); err != nil && !ignoreLightweightCDPError(s.lightweightCDP, "Target.setAutoAttach", err) {
		return fmt.Errorf("rod: enable target auto-attach: %w", err)
	}
	return nil
}

func (s *rodPageSession) isOwnedWorkerTarget(ev *proto.TargetAttachedToTarget) bool {
	if ev == nil || ev.SessionID == "" || ev.SessionID == s.sessionID || ev.TargetInfo == nil {
		return false
	}
	switch ev.TargetInfo.Type {
	case "service_worker", "shared_worker", "worker":
	default:
		return false
	}
	if s.contextID != "" && ev.TargetInfo.BrowserContextID != "" && ev.TargetInfo.BrowserContextID != s.contextID {
		return false
	}
	return true
}

func (s *rodPageSession) applyWorkerStealthOverrides(
	ctx context.Context,
	workerSessionID proto.TargetSessionID,
	waitingForDebugger bool,
) {
	workerCtx, cancel := context.WithTimeout(ctx, workerStealthOverrideTimeout)
	defer cancel()

	if s.workerLocale != "" {
		_ = callCDP(workerCtx, s.cdpClient, workerSessionID, proto.EmulationSetLocaleOverride{
			Locale: toICULocale(s.workerLocale),
		}, nil)
	}
	if s.workerUAOverride != nil {
		_ = applyUserAgentOverride(workerCtx, s.cdpClient, workerSessionID, true, s.workerUAOverride)
	}
	if waitingForDebugger {
		_ = callCDP(workerCtx, s.cdpClient, workerSessionID, proto.RuntimeRunIfWaitingForDebugger{}, nil)
	}
}

// dispatchWorkerStealthNonBlocking dispatches fn on a bounded, WaitGroup-tracked
// goroutine without ever blocking the CDP event loop if worker overrides burst.
func dispatchWorkerStealthNonBlocking(
	ctx context.Context,
	sem chan struct{},
	wg *sync.WaitGroup,
	fn func(),
) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case sem <- struct{}{}:
	default:
		return false
	}
	wg.Add(1)
	go func() {
		defer func() {
			<-sem
			wg.Done()
		}()
		fn()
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
