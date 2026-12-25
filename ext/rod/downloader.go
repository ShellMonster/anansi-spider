package rod

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

var _ anansi.Downloader = (*RenderDownloader)(nil)

// RenderDownloader implements anansi.Downloader using a pooled headless
// Chromium browser backend powered by github.com/go-rod/rod.
//
// Each Download call executes inside its own fresh incognito BrowserContext
// and tears down the Page and BrowserContext before returning, preventing any
// cookie, storage, header, or proxy leakage between concurrent requests.
type RenderDownloader struct {
	cfg  Config
	pool *browserPool
}

// NewRenderDownloader creates a RenderDownloader initialized with DefaultConfig
// and customized with opts.
func NewRenderDownloader(opts ...Option) *RenderDownloader {
	cfg := DefaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return NewRenderDownloaderWithConfig(cfg)
}

// NewRenderDownloaderWithConfig creates a RenderDownloader from cfg.
func NewRenderDownloaderWithConfig(cfg Config) *RenderDownloader {
	cfg.normalize()
	factory := cfg.factory
	if factory == nil {
		factory = newRodFactory(cfg)
	}
	return &RenderDownloader{
		cfg:  cfg,
		pool: newBrowserPool(cfg, factory),
	}
}

// Download renders attempt.Request.URL in an isolated incognito BrowserContext
// and returns the rendered HTML, final URL, HTTP status code, and headers.
func (d *RenderDownloader) Download(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
	if attempt == nil || attempt.Request == nil {
		return nil, errors.New("rod: download attempt or request is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	req := attempt.Request
	parsedURL, err := anansi.ValidateHTTPURL(req.URL)
	if err != nil {
		return nil, fmt.Errorf("rod: invalid request URL: %w", err)
	}
	targetURL := strings.TrimSpace(req.URL)

	if len(d.cfg.AllowedHosts) > 0 {
		if err := anansi.CheckAllowedHost(parsedURL.Hostname(), d.cfg.AllowedHosts); err != nil {
			return nil, fmt.Errorf("rod: disallowed destination host %q: %w", parsedURL.Hostname(), err)
		}
	}

	spec, hasSpec, err := extractRenderSpec(req)
	if err != nil {
		return nil, err
	}
	if hasSpec {
		if err := spec.Validate(); err != nil {
			return nil, err
		}
	}

	storageState, hasStorageState, err := extractStorageState(req)
	if err != nil {
		return nil, err
	}
	if hasStorageState {
		if _, _, _, err := prepareStorageStateForTarget(targetURL, storageState); err != nil {
			return nil, err
		}
	}

	proxyCfg, err := resolveProxyConfig(attempt.Proxy, d.cfg.Proxy, d.cfg.ProxyBypassList)
	if err != nil {
		return nil, err
	}

	timeout := req.Timeout
	if timeout <= 0 {
		timeout = d.cfg.RequestTimeout
	}
	reqCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	if d.cfg.SafeDialer != nil {
		if err := d.cfg.SafeDialer.CheckHost(reqCtx, parsedURL.Hostname()); err != nil {
			return nil, fmt.Errorf("rod: destination %q blocked: %w", anansi.RedactURL(targetURL), err)
		}
	}

	userAgent, acceptLang, extraHeaders, cookies := prepareRequestHeaders(
		d.cfg.UserAgent,
		d.cfg.ExtraHeaders,
		req.Headers,
		attempt.Profile,
	)
	effectiveLocale := resolveEffectiveLocaleForMode(d.cfg.Locale, acceptLang, d.cfg.Stealth)
	uaOverride := buildUserAgentOverride(userAgent, acceptLang, effectiveLocale, attempt.Profile)
	var profileUA *anansi.BrowserProfile
	if d.cfg.Stealth && isProfileStampedUserAgent(d.cfg.UserAgent, userAgent, attempt.Profile) {
		profileUA = attempt.Profile
	}
	pageExtraHeaders, sameOriginHeaders := splitOriginSensitiveHeaders(extraHeaders, anansi.AccountHeaderKeys(req)...)

	initScripts := buildInitScripts(d.cfg.Stealth, d.cfg.Locale, d.cfg.InitScripts)

	pb, err := d.pool.Acquire(reqCtx)
	if err != nil {
		return nil, err
	}

	healthy := true
	defer func() {
		d.pool.Release(pb, healthy)
	}()

	var sessionStorageState *StorageState
	if hasStorageState {
		ss := storageState
		sessionStorageState = &ss
	}

	start := time.Now()
	sess, err := pb.driver.NewIncognitoSession(reqCtx, sessionOptions{
		TargetURL:         targetURL,
		Proxy:             proxyCfg,
		UserAgent:         userAgent,
		AcceptLanguage:    acceptLang,
		UserAgentOverride: uaOverride,
		ProfileUA:         profileUA,
		Locale:            d.cfg.Locale,
		Timezone:          d.cfg.Timezone,
		ExtraHeaders:      pageExtraHeaders,
		SameOriginHeaders: sameOriginHeaders,
		Cookies:           cookies,
		StorageState:      sessionStorageState,
		InitScripts:       initScripts,
		BlockedResources:  d.cfg.BlockedResourceTypes,
		Viewport:          d.cfg.Viewport,
		Stealth:           d.cfg.Stealth,
		IgnoreCertErrors:  d.cfg.IgnoreCertErrors,
		SafeDialer:        d.cfg.SafeDialer,
		AllowedHosts:      d.cfg.AllowedHosts,
	})
	if err != nil {
		// If the context did not trigger the failure or the browser died, treat
		// the browser process as unhealthy so the pool recycles it cleanly.
		if reqCtx.Err() == nil || !pb.driver.Alive() {
			healthy = false
		}
		return nil, err
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(reqCtx), d.cfg.CloseTimeout)
		defer closeCancel()
		if closeErr := sess.Close(closeCtx); closeErr != nil {
			healthy = false
		}
	}()

	if hasStorageState {
		if err := sess.ApplyStorageState(reqCtx, targetURL, storageState); err != nil {
			if !pb.driver.Alive() {
				healthy = false
			}
			return nil, err
		}
	}

	var xhrPatterns []string
	if hasSpec {
		xhrPatterns = spec.nonEmptyXHRPatterns()
		if len(xhrPatterns) > 0 {
			if err := sess.EnableXHRCapture(reqCtx, xhrPatterns, spec.effectiveMaxXHRCaptures(), spec.effectiveMaxXHRBodyBytes()); err != nil {
				if !pb.driver.Alive() {
					healthy = false
				}
				return nil, err
			}
		}
	}

	navRes, err := sess.Navigate(reqCtx, targetURL, d.cfg.WaitUntil)
	if err != nil {
		if !pb.driver.Alive() {
			healthy = false
		}
		return nil, err
	}

	if hasStorageState {
		if disarmer, ok := sess.(interface{ ClearStorageStateInitScript(context.Context) error }); ok {
			if err := disarmer.ClearStorageStateInitScript(reqCtx); err != nil {
				if !pb.driver.Alive() {
					healthy = false
				}
				return nil, err
			}
		}
	}

	renderWait := req.RenderWait
	if renderWait <= 0 {
		renderWait = d.cfg.DefaultRenderWait
	}
	if renderWait > 0 {
		var crashCh <-chan struct{}
		if cn, ok := sess.(interface{ CrashCh() <-chan struct{} }); ok {
			crashCh = cn.CrashCh()
		}
		if err := waitWithContextOrCancel(reqCtx, renderWait, crashCh); err != nil {
			if cn, ok := sess.(interface{ CrashErr() error }); ok {
				if crashErr := cn.CrashErr(); crashErr != nil {
					return nil, crashErr
				}
			}
			return nil, err
		}
	}

	if hasSpec {
		if err := executeRenderSpec(reqCtx, sess, spec); err != nil {
			if !pb.driver.Alive() {
				healthy = false
			}
			return nil, err
		}
	}

	finalURL := navRes.FinalURL
	if hasSpec || renderWait > 0 {
		if cu, ok := sess.(interface{ CurrentURL(context.Context) string }); ok {
			if cur := cu.CurrentURL(reqCtx); cur != "" {
				finalURL = cur
			}
		}
	}
	if finalURL == "" {
		finalURL = targetURL
	}

	html, err := sess.HTML(reqCtx, d.cfg.MaxBodyBytes, d.cfg.TruncateOnMaxBody)
	if err != nil {
		var btl *anansi.BodyTooLargeError
		if errors.As(err, &btl) {
			if btl.URL == "" {
				btl.URL = finalURL
			}
			return nil, err
		}
		if !pb.driver.Alive() {
			healthy = false
		}
		return nil, err
	}

	var artifacts RenderArtifacts
	if hasSpec {
		artifacts, err = collectRenderArtifacts(reqCtx, sess, spec, xhrPatterns, finalURL, d.cfg.MaxBodyBytes)
		if err != nil {
			var btl *anansi.BodyTooLargeError
			if errors.As(err, &btl) {
				if btl.URL == "" {
					btl.URL = finalURL
				}
				return nil, err
			}
			if !pb.driver.Alive() {
				healthy = false
			}
			return nil, err
		}
	}

	elapsed := time.Since(start)

	body, err := enforceBodyLimit(html, d.cfg.MaxBodyBytes, d.cfg.TruncateOnMaxBody, finalURL)
	if err != nil {
		return nil, err
	}

	headers := navRes.Headers
	if headers == nil {
		headers = make(http.Header)
	} else {
		headers = headers.Clone()
	}

	egressIP := ""
	if proxyCfg != nil {
		egressIP = proxyCfg.EgressIP
	}

	respReq := req
	if !artifacts.empty() {
		respReq = req.CloneForAttempt()
		if err := respReq.SetMeta(RenderArtifactsMetaKey, artifacts); err != nil {
			return nil, fmt.Errorf("rod: attach render artifacts: %w", err)
		}
	}

	return &anansi.Response{
		Request:    respReq,
		StatusCode: navRes.StatusCode,
		URL:        finalURL,
		Headers:    headers,
		Body:       body,
		Elapsed:    elapsed,
		EgressIP:   egressIP,
	}, nil
}

func executeRenderSpec(ctx context.Context, sess pageSession, spec RenderSpec) error {
	if strings.TrimSpace(spec.WaitSelector) != "" {
		if err := sess.WaitSelector(ctx, spec.WaitSelector, spec.WaitSelectorTimeout); err != nil {
			return err
		}
	}
	for _, act := range spec.Actions {
		if err := sess.RunAction(ctx, act); err != nil {
			return err
		}
	}
	return nil
}

func collectRenderArtifacts(
	ctx context.Context,
	sess pageSession,
	spec RenderSpec,
	xhrPatterns []string,
	finalURL string,
	maxBodyBytes int64,
) (RenderArtifacts, error) {
	var artifacts RenderArtifacts
	if len(xhrPatterns) > 0 {
		artifacts.XHRs = sess.CapturedXHRs()
	}
	if spec.CaptureScreenshot {
		shot, err := sess.CaptureScreenshot(ctx, spec.effectiveScreenshotFormat(), spec.ScreenshotQuality, spec.ScreenshotFullPage, maxBodyBytes)
		if err != nil {
			return RenderArtifacts{}, err
		}
		artifacts.Screenshot = shot
	}
	if spec.CaptureStorageState {
		state, err := sess.ExportStorageState(ctx, finalURL)
		if err != nil {
			return RenderArtifacts{}, err
		}
		artifacts.StorageState = state
	}
	return artifacts, nil
}

// Close idempotently closes the downloader and kills all managed Chromium
// process groups so no orphan browser processes remain.
func (d *RenderDownloader) Close() error {
	if d == nil || d.pool == nil {
		return nil
	}
	return d.pool.Close()
}
