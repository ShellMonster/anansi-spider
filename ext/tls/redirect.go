package tls

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/ShellMonster/anansi-spider/anansi"
	fhttp "github.com/bogdanfinn/fhttp"
)

type redirectAccountHeadersCtxKey struct{}

func withRedirectAccountHeaderKeys(ctx context.Context, req *anansi.Request) context.Context {
	keys := anansi.AccountHeaderKeys(req)
	if len(keys) == 0 {
		return ctx
	}
	return context.WithValue(ctx, redirectAccountHeadersCtxKey{}, keys)
}

func redirectAccountHeaderKeys(nextReq *fhttp.Request, via []*fhttp.Request) []string {
	if nextReq != nil {
		if keys, ok := nextReq.Context().Value(redirectAccountHeadersCtxKey{}).([]string); ok && len(keys) > 0 {
			return keys
		}
	}
	if len(via) > 0 && via[0] != nil {
		if keys, ok := via[0].Context().Value(redirectAccountHeadersCtxKey{}).([]string); ok && len(keys) > 0 {
			return keys
		}
	}
	return nil
}

// stripSensitiveRedirectHeaders defends against both fhttp's consecutive-hop
// header re-attachment bug (where fhttp compares consecutive hops rather than
// the initial origin and can re-attach initial headers on hop 2+) and
// cross-origin / https->non-https scheme-downgrade leaks across standard
// credential headers, custom auth/API-key headers, and Account.Headers keys.
func stripSensitiveRedirectHeaders(nextReq *fhttp.Request, via []*fhttp.Request, accountHeaderKeys []string) {
	if nextReq == nil || nextReq.Header == nil || len(via) == 0 || via[0] == nil || via[0].URL == nil {
		return
	}
	originURL := via[0].URL
	strip := !anansi.SameOrigin(originURL, nextReq.URL)
	if !strip {
		for _, hop := range via[1:] {
			if hop == nil || !anansi.SameOrigin(originURL, hop.URL) {
				strip = true
				break
			}
		}
	}
	if !strip {
		return
	}
	for k := range nextReq.Header {
		if k == fhttp.HeaderOrderKey || k == fhttp.PHeaderOrderKey {
			continue
		}
		if anansi.IsSensitiveAuthHeader(k, accountHeaderKeys...) {
			delete(nextReq.Header, k)
		}
	}
}

func (e *tlsClientEngine) redirectFunc(
	useProxy bool,
	boundHost string,
	boundIP string,
) func(req *fhttp.Request, via []*fhttp.Request) error {
	sd := e.safeDialer
	allowedHosts := e.cfg.AllowedHosts
	userRedirect := e.fhttpRedirect
	return func(nextReq *fhttp.Request, via []*fhttp.Request) error {
		if nextReq == nil || nextReq.URL == nil {
			return fmt.Errorf("%w: missing redirect URL", anansi.ErrBlockedAddress)
		}
		if _, err := anansi.ValidateHTTPURL(nextReq.URL.String()); err != nil {
			return fmt.Errorf("anansi/tls: invalid redirect URL: %w", err)
		}

		nextHost := nextReq.URL.Hostname()
		normNextHost := normalizeHost(nextHost)
		if len(allowedHosts) > 0 {
			if err := anansi.CheckAllowedHost(nextHost, allowedHosts); err != nil {
				return fmt.Errorf("anansi/tls: disallowed redirect host %q: %w", nextHost, err)
			}
			if nextReq.Host != "" {
				if hostOverride, ok := anansi.ExtractTargetIPHost(nextReq.Host); ok && normalizeHost(hostOverride) != normNextHost {
					if err := anansi.CheckAllowedHost(hostOverride, allowedHosts); err != nil {
						return fmt.Errorf("anansi/tls: disallowed redirect Host header %q: %w", nextReq.Host, err)
					}
				}
			}
		}

		if sd != nil {
			if !useProxy && boundHost != "" && boundIP != "" && normNextHost == boundHost {
				targetHost, _ := anansi.ExtractTargetIPHost(boundIP)
				if checkErr := sd.CheckHost(nextReq.Context(), targetHost); checkErr != nil {
					return fmt.Errorf("anansi/tls: blocked redirect TargetIP %q: %w", boundIP, checkErr)
				}
				if checkErr := sd.CheckHost(nextReq.Context(), nextHost); checkErr != nil {
					if errors.Is(checkErr, anansi.ErrBlockedAddress) || nextReq.Context().Err() != nil {
						return fmt.Errorf("anansi/tls: blocked redirect host %q: %w", nextHost, checkErr)
					}
				}
			} else {
				if checkErr := sd.CheckHost(nextReq.Context(), nextHost); checkErr != nil {
					return fmt.Errorf("anansi/tls: blocked redirect host %q: %w", nextHost, checkErr)
				}
			}
			if nextReq.Host != "" {
				if hostOverride, ok := anansi.ExtractTargetIPHost(nextReq.Host); ok && normalizeHost(hostOverride) != normNextHost {
					if checkErr := sd.CheckHost(nextReq.Context(), hostOverride); checkErr != nil {
						return fmt.Errorf("anansi/tls: blocked redirect Host header %q: %w", nextReq.Host, checkErr)
					}
				}
			}
		}

		// Strip sensitive credentials on any cross-origin or https->http hop
		// BEFORE invoking caller CheckRedirect so hooks see clean headers and
		// any intentional caller re-injection is honored.
		stripSensitiveRedirectHeaders(nextReq, via, redirectAccountHeaderKeys(nextReq, via))

		if userRedirect != nil {
			return userRedirect(nextReq, via)
		}
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		return nil
	}
}

func adaptCheckRedirect(fn func(req *http.Request, via []*http.Request) error) func(req *fhttp.Request, via []*fhttp.Request) error {
	return func(req *fhttp.Request, via []*fhttp.Request) error {
		stdReq := fhttpToStdRequestView(req)
		stdVia := make([]*http.Request, len(via))
		for i, v := range via {
			stdVia[i] = fhttpToStdRequestView(v)
		}
		err := fn(stdReq, stdVia)
		if errors.Is(err, http.ErrUseLastResponse) {
			return fhttp.ErrUseLastResponse
		}
		if err != nil {
			return err
		}
		applyStdRedirectMutations(req, stdReq)
		return nil
	}
}

func applyStdRedirectMutations(dst *fhttp.Request, src *http.Request) {
	if dst == nil || src == nil {
		return
	}
	dst.Host = src.Host
	var (
		headerOrder, hasHeaderOrder   = dst.Header[fhttp.HeaderOrderKey]
		pHeaderOrder, hasPHeaderOrder = dst.Header[fhttp.PHeaderOrderKey]
	)
	updated := make(fhttp.Header, len(src.Header)+2)
	for k, vals := range src.Header {
		if k == fhttp.HeaderOrderKey || k == fhttp.PHeaderOrderKey {
			continue
		}
		updated[k] = slices.Clone(vals)
	}
	if hasHeaderOrder {
		updated[fhttp.HeaderOrderKey] = headerOrder
	}
	if hasPHeaderOrder {
		updated[fhttp.PHeaderOrderKey] = pHeaderOrder
	}
	dst.Header = updated
}

func fhttpToStdRequestView(req *fhttp.Request) *http.Request {
	if req == nil {
		return nil
	}
	return &http.Request{
		Method: req.Method,
		URL:    req.URL,
		Header: cloneFHTTPHeader(req.Header),
		Host:   req.Host,
	}
}
