package tls

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	fhttp "github.com/bogdanfinn/fhttp"
)

type tlsClientEngine struct {
	cfg           Config
	safeDialer    *anansi.SafeDialer
	baseDial      func(ctx context.Context, network, addr string) (net.Conn, error)
	fhttpJar      fhttp.CookieJar
	fhttpRedirect func(req *fhttp.Request, via []*fhttp.Request) error

	mu            sync.RWMutex
	closed        bool
	pool          map[tlsClientKey]*pooledTLSClient
	poolBySession map[string]map[tlsClientKey]struct{}
	proxyJars     map[cookieJarKey]*pooledCookieJar
	jarsBySession map[string]map[cookieJarKey]struct{}
	lastSweep     atomic.Int64
	closedCount   atomic.Int64
}

func newTLSClientEngine(
	cfg Config,
	baseDial func(ctx context.Context, network, addr string) (net.Conn, error),
	safeDialer *anansi.SafeDialer,
) *tlsClientEngine {
	e := &tlsClientEngine{
		cfg:           cfg,
		safeDialer:    safeDialer,
		baseDial:      baseDial,
		pool:          make(map[tlsClientKey]*pooledTLSClient),
		poolBySession: make(map[string]map[tlsClientKey]struct{}),
	}
	if cfg.CookieJar != nil {
		e.fhttpJar = &cookieJarAdapter{jar: cfg.CookieJar}
	} else if cfg.EnableCookies {
		e.proxyJars = make(map[cookieJarKey]*pooledCookieJar)
		e.jarsBySession = make(map[string]map[cookieJarKey]struct{})
	}
	if cfg.FollowRedirects && cfg.CheckRedirect != nil {
		e.fhttpRedirect = adaptCheckRedirect(cfg.CheckRedirect)
	}
	e.lastSweep.Store(cfg.now().UnixNano())
	return e
}

func (e *tlsClientEngine) do(
	ctx context.Context,
	attempt *anansi.Attempt,
	origHost string,
	method string,
	profile Profile,
	browserProfile *anansi.BrowserProfile,
) (*rawResponse, error) {
	useProxy := attempt.Proxy != nil && strings.TrimSpace(attempt.Proxy.URL) != ""
	proxyRawURL := ""
	if useProxy {
		proxyRawURL = attempt.Proxy.URL
	}
	targetIP := strings.TrimSpace(attempt.TargetIP)
	normOrigHost := normalizeHost(origHost)

	if len(e.cfg.AllowedHosts) > 0 {
		if err := anansi.CheckAllowedHost(origHost, e.cfg.AllowedHosts); err != nil {
			return nil, fmt.Errorf("anansi/tls: disallowed destination host %q: %w", origHost, err)
		}
	}

	if e.safeDialer != nil {
		if useProxy {
			if checkErr := e.safeDialer.CheckHost(ctx, origHost); checkErr != nil {
				return nil, fmt.Errorf("anansi/tls: blocked destination host %q: %w", origHost, checkErr)
			}
		} else if targetIP != "" {
			targetHost, _ := anansi.ExtractTargetIPHost(targetIP)
			if checkErr := e.safeDialer.CheckHost(ctx, targetHost); checkErr != nil {
				return nil, fmt.Errorf("anansi/tls: blocked TargetIP %q: %w", attempt.TargetIP, checkErr)
			}
			// Enforce SafeDialer IP/host-suffix/blocked-DNS policy on the URL
			// hostname as well so TargetIP cannot bypass blocked suffixes
			// (e.g., .internal/.local/.localhost) or blocked IP literals.
			if checkErr := e.safeDialer.CheckHost(ctx, origHost); checkErr != nil {
				if errors.Is(checkErr, anansi.ErrBlockedAddress) || ctx.Err() != nil {
					return nil, fmt.Errorf("anansi/tls: blocked destination host %q: %w", origHost, checkErr)
				}
			}
		} else {
			if checkErr := e.safeDialer.CheckHost(ctx, origHost); checkErr != nil {
				return nil, fmt.Errorf("anansi/tls: blocked destination host %q: %w", origHost, checkErr)
			}
		}
	}

	// Guard explicit Host header overrides (case-insensitive scan) against
	// both AllowedHosts and SafeDialer to match HTTPDownloader parity.
	if err := e.checkHostHeaderOverrides(ctx, attempt.Request, normOrigHost); err != nil {
		return nil, err
	}

	accountID := strings.TrimSpace(anansi.RequestAccountID(attempt.Request))
	sessionID := strings.TrimSpace(anansi.RequestSessionID(attempt.Request))
	client, egressIP, release, err := e.getClient(profile, attempt.Proxy, accountID, sessionID, origHost, targetIP)
	if err != nil {
		return nil, err
	}

	var overriddenProfile *anansi.BrowserProfile
	if attempt.Profile != nil && browserProfile == nil {
		overriddenProfile = attempt.Profile
	}
	reqCtx := withRedirectAccountHeaderKeys(ctx, attempt.Request)
	freq, err := buildFHTTPRequestForAttempt(reqCtx, attempt.Request, browserProfile, overriddenProfile, method, profile, e.cfg.ApplyProfileHeaders)
	if err != nil {
		release()
		return nil, err
	}

	start := time.Now()
	fresp, err := client.Do(freq)
	if err != nil {
		release()
		if useProxy {
			err = anansi.SanitizeURLError(err, proxyRawURL)
		}
		return nil, err
	}
	elapsed := time.Since(start)

	finalURL := attempt.Request.URL
	if fresp.Request != nil && fresp.Request.URL != nil {
		finalURL = fresp.Request.URL.String()
	}

	// Pre-body Content-Type allow/deny gate: close socket immediately without
	// draining or decompressing when the response Content-Type is disallowed.
	if ctErr := e.checkContentType(fresp.Header, fresp.StatusCode, finalURL); ctErr != nil {
		if fresp.Body != nil {
			_ = fresp.Body.Close()
		}
		release()
		return nil, ctErr
	}

	return &rawResponse{
		statusCode:    fresp.StatusCode,
		finalURL:      finalURL,
		headers:       cloneFHTTPHeader(fresp.Header),
		body:          fresp.Body,
		contentLength: fresp.ContentLength,
		uncompressed:  fresp.Uncompressed,
		proto:         fresp.Proto,
		elapsed:       elapsed,
		egressIP:      egressIP,
		release:       release,
	}, nil
}

func (e *tlsClientEngine) checkHostHeaderOverrides(ctx context.Context, req *anansi.Request, normOrigHost string) error {
	if req == nil || len(req.Headers) == 0 || (len(e.cfg.AllowedHosts) == 0 && e.safeDialer == nil) {
		return nil
	}
	for k, vals := range req.Headers {
		if !strings.EqualFold(k, "Host") {
			continue
		}
		for _, v := range vals {
			rawHost := strings.TrimSpace(v)
			if rawHost == "" {
				continue
			}
			hostOverride, ok := anansi.ExtractTargetIPHost(rawHost)
			if !ok || normalizeHost(hostOverride) == normOrigHost {
				continue
			}
			if len(e.cfg.AllowedHosts) > 0 {
				if checkErr := anansi.CheckAllowedHost(hostOverride, e.cfg.AllowedHosts); checkErr != nil {
					return fmt.Errorf("anansi/tls: disallowed Host header %q: %w", rawHost, checkErr)
				}
			}
			if e.safeDialer != nil {
				if checkErr := e.safeDialer.CheckHost(ctx, hostOverride); checkErr != nil {
					return fmt.Errorf("anansi/tls: blocked Host header %q: %w", rawHost, checkErr)
				}
			}
		}
	}
	return nil
}

func (e *tlsClientEngine) checkContentType(headers fhttp.Header, statusCode int, finalURL string) error {
	if len(e.cfg.BlockedContentTypes) == 0 && len(e.cfg.AllowedContentTypes) == 0 {
		return nil
	}
	rawCT := ""
	if headers != nil {
		rawCT = strings.TrimSpace(headers.Get("Content-Type"))
	}
	ctErr := anansi.CheckResponseContentType(statusCode, rawCT, e.cfg.AllowedContentTypes, e.cfg.BlockedContentTypes)
	if ctErr != nil {
		var disallowed *anansi.DisallowedContentTypeError
		if errors.As(ctErr, &disallowed) {
			disallowed.URL = finalURL
		}
	}
	return ctErr
}
