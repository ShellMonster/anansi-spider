package rod

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-rod/rod/lib/proto"
)

func (s *rodPageSession) ApplyStorageState(ctx context.Context, targetURL string, state StorageState) error {
	if err := s.checkSessionFault(ctx, nil); err != nil {
		return err
	}
	targetOrigin, scopedCookies, localStorage, err := prepareStorageStateForTarget(targetURL, state)
	if err != nil {
		return err
	}

	actCtx, cancel := s.withCrashCancel(ctx)
	defer cancel()

	for _, c := range scopedCookies {
		req := proto.NetworkSetCookie{
			Name:     c.Name,
			Value:    c.Value,
			URL:      targetURL,
			Path:     c.Path,
			Secure:   c.Secure,
			HTTPOnly: c.HTTPOnly,
		}
		if strings.TrimSpace(c.Domain) != "" {
			req.Domain = strings.TrimSpace(c.Domain)
		}
		if c.Expires > 0 {
			req.Expires = proto.TimeSinceEpoch(c.Expires)
		}
		if c.SameSite != "" {
			if norm, ok := normalizeSameSite(c.SameSite); ok {
				req.SameSite = proto.NetworkCookieSameSite(norm)
			}
		}
		var res proto.NetworkSetCookieResult
		err := callCDP(actCtx, s.cdpClient, s.sessionID, req, &res)
		if fault := s.checkSessionFault(ctx, err); fault != nil {
			return fault
		}
		if err != nil {
			return fmt.Errorf("rod: set storage cookie %q: %w", c.Name, err)
		}
	}

	if len(localStorage) > 0 {
		script, err := buildLocalStorageInitScript(targetOrigin, localStorage)
		if err != nil {
			return fmt.Errorf("rod: build localStorage init script: %w", err)
		}
		var addRes proto.PageAddScriptToEvaluateOnNewDocumentResult
		err = callCDP(actCtx, s.cdpClient, s.sessionID, proto.PageAddScriptToEvaluateOnNewDocument{
			Source: script,
		}, &addRes)
		if fault := s.checkSessionFault(ctx, err); fault != nil {
			return fault
		}
		if err != nil {
			return fmt.Errorf("rod: install localStorage init script: %w", err)
		}
		s.storageInitScriptID = addRes.Identifier
	}

	return nil
}

func (s *rodPageSession) ClearStorageStateInitScript(ctx context.Context) error {
	if s == nil || s.storageInitScriptID == "" {
		return nil
	}
	id := s.storageInitScriptID
	s.storageInitScriptID = ""
	if err := s.checkSessionFault(ctx, nil); err != nil {
		return err
	}
	actCtx, cancel := s.withCrashCancel(ctx)
	defer cancel()

	err := callCDP(actCtx, s.cdpClient, s.sessionID, proto.PageRemoveScriptToEvaluateOnNewDocument{
		Identifier: id,
	}, nil)
	if fault := s.checkSessionFault(ctx, err); fault != nil {
		return fault
	}
	if err != nil {
		return fmt.Errorf("rod: remove localStorage init script: %w", err)
	}
	return nil
}

func (s *rodPageSession) ExportStorageState(ctx context.Context, targetURL string) (*StorageState, error) {
	if err := s.checkSessionFault(ctx, nil); err != nil {
		return nil, err
	}
	expectedOrigin, ok := anansi.CanonicalOrigin(targetURL)
	if !ok {
		return &StorageState{}, nil
	}

	parsedTarget, err := url.Parse(strings.TrimSpace(targetURL))
	if err != nil {
		return nil, fmt.Errorf("rod: export storage state invalid target URL: %w", err)
	}
	targetHost := anansi.CanonicalHost(parsedTarget.Hostname())

	cookieQueryURL := strings.TrimSpace(targetURL)
	if parsedTarget.Path == "" {
		cookieQueryURL = expectedOrigin + "/"
	}

	actCtx, cancel := s.withCrashCancel(ctx)
	defer cancel()

	var cookieRes proto.NetworkGetCookiesResult
	err = callCDP(actCtx, s.cdpClient, s.sessionID, proto.NetworkGetCookies{
		Urls: []string{cookieQueryURL},
	}, &cookieRes)
	if fault := s.checkSessionFault(ctx, err); fault != nil {
		return nil, fault
	}
	if err != nil {
		return nil, fmt.Errorf("rod: export storage cookies: %w", err)
	}

	var cookies []StorageCookie
	if len(cookieRes.Cookies) > 0 {
		cookies = make([]StorageCookie, 0, len(cookieRes.Cookies))
		for _, c := range cookieRes.Cookies {
			if c == nil || c.Name == "" {
				continue
			}
			if c.Domain != "" && !cookieDomainMatchesHost(c.Domain, targetHost) {
				continue
			}
			sc := StorageCookie{
				Name:     c.Name,
				Value:    c.Value,
				Domain:   c.Domain,
				Path:     c.Path,
				HTTPOnly: c.HTTPOnly,
				Secure:   c.Secure,
				SameSite: string(c.SameSite),
			}
			if !c.Session && c.Expires > 0 {
				sc.Expires = float64(c.Expires)
			}
			cookies = append(cookies, sc)
		}
	}

	exportScript, err := buildLocalStorageExportScript(expectedOrigin)
	if err != nil {
		return nil, fmt.Errorf("rod: build localStorage export script: %w", err)
	}
	var evalRes proto.RuntimeEvaluateResult
	err = callCDP(actCtx, s.cdpClient, s.sessionID, proto.RuntimeEvaluate{
		Expression:    exportScript,
		ReturnByValue: true,
	}, &evalRes)
	if fault := s.checkSessionFault(ctx, err); fault != nil {
		return nil, fault
	}
	if err != nil {
		return nil, fmt.Errorf("rod: export localStorage: %w", err)
	}

	var lsMap map[string]string
	if evalRes.Result != nil && !evalRes.Result.Value.Get("mismatch").Bool() {
		itemsVal := evalRes.Result.Value.Get("items")
		if rawMap := itemsVal.Map(); len(rawMap) > 0 {
			lsMap = make(map[string]string, len(rawMap))
			for k, v := range rawMap {
				lsMap[k] = v.Str()
			}
		}
	}

	return &StorageState{
		Origin:       expectedOrigin,
		Cookies:      cookies,
		LocalStorage: lsMap,
	}, nil
}
