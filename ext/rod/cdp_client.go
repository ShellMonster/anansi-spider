package rod

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-rod/rod/lib/cdp"
	"github.com/go-rod/rod/lib/proto"
)

// callCDP invokes a CDP method directly on the underlying *cdp.Client without
// routing through rod.Browser.Call, avoiding unbounded per-session entries in
// rod.Browser.states (sync.Map) across disposed incognito sessions (B-03).
//
// Context is passed explicitly per call (never stored in any struct, ADR-05).
func callCDP(
	ctx context.Context,
	client *cdp.Client,
	sessionID proto.TargetSessionID,
	req proto.Request,
	res any,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	bin, err := client.Call(ctx, string(sessionID), req.ProtoReq(), req)
	if err != nil {
		return err
	}
	if res == nil || len(bin) == 0 {
		return nil
	}
	return json.Unmarshal(bin, res)
}

// setExtraHTTPHeadersReq serializes Network.setExtraHTTPHeaders directly from
// map[string]string without needing gson.JSON wrappers.
type setExtraHTTPHeadersReq struct {
	Headers map[string]string `json:"headers"`
}

func (setExtraHTTPHeadersReq) ProtoReq() string {
	return (proto.NetworkSetExtraHTTPHeaders{}).ProtoReq()
}

// splitOriginSensitiveHeaders partitions extra headers into page-wide safe
// headers and origin-scoped sensitive headers using anansi.IsSensitiveAuthHeader
// (plus any Account.Headers keys from anansi.AccountHeaderKeys) so credentials,
// CSRF/XSRF tokens, and custom account headers are never installed page-wide
// via Network.setExtraHTTPHeaders or leaked cross-origin (B-02).
func splitOriginSensitiveHeaders(extra map[string]string, extraSensitiveKeys ...string) (pageWide, sameOrigin map[string]string) {
	if len(extra) == 0 {
		return nil, nil
	}
	for k, v := range extra {
		if anansi.IsSensitiveAuthHeader(k, extraSensitiveKeys...) {
			if sameOrigin == nil {
				sameOrigin = make(map[string]string)
			}
			sameOrigin[k] = v
		} else {
			if pageWide == nil {
				pageWide = make(map[string]string)
			}
			pageWide[k] = v
		}
	}
	return pageWide, sameOrigin
}

// mergeFetchHeaders merges inject into Chromium's existing paused request
// headers (replacing any case-insensitive duplicate keys) for
// Fetch.continueRequest.
func mergeFetchHeaders(existing proto.NetworkHeaders, inject map[string]string) []*proto.FetchHeaderEntry {
	if len(inject) == 0 {
		return nil
	}
	overrideLower := make(map[string]struct{}, len(inject))
	for k := range inject {
		overrideLower[strings.ToLower(k)] = struct{}{}
	}
	out := make([]*proto.FetchHeaderEntry, 0, len(existing)+len(inject))
	for k, v := range existing {
		if _, dup := overrideLower[strings.ToLower(k)]; dup {
			continue
		}
		out = append(out, &proto.FetchHeaderEntry{
			Name:  k,
			Value: v.Str(),
		})
	}
	for k, v := range inject {
		out = append(out, &proto.FetchHeaderEntry{
			Name:  k,
			Value: v,
		})
	}
	return out
}

// stripFetchHeaders removes any headers present in strip from existing.
// Returns (nil, false) if none of the sensitive keys were present.
func stripFetchHeaders(existing proto.NetworkHeaders, strip map[string]string) ([]*proto.FetchHeaderEntry, bool) {
	if len(existing) == 0 || len(strip) == 0 {
		return nil, false
	}
	stripLower := make(map[string]struct{}, len(strip))
	for k := range strip {
		stripLower[strings.ToLower(k)] = struct{}{}
	}
	found := false
	for k := range existing {
		if _, match := stripLower[strings.ToLower(k)]; match {
			found = true
			break
		}
	}
	if !found {
		return nil, false
	}
	out := make([]*proto.FetchHeaderEntry, 0, len(existing))
	for k, v := range existing {
		if _, match := stripLower[strings.ToLower(k)]; match {
			continue
		}
		out = append(out, &proto.FetchHeaderEntry{
			Name:  k,
			Value: v.Str(),
		})
	}
	return out, true
}

func convertNetworkHeaders(raw proto.NetworkHeaders) http.Header {
	h := make(http.Header, len(raw))
	for k, v := range raw {
		val := v.Str()
		if strings.Contains(val, "\n") {
			for _, part := range strings.Split(val, "\n") {
				h.Add(k, part)
			}
		} else {
			h.Add(k, val)
		}
	}
	return h
}

// copyHTTPHeaders appends values from src into dst, skipping any key for which
// skip returns true (when non-nil).
func copyHTTPHeaders(dst, src http.Header, skip func(key string) bool) {
	for k, vals := range src {
		if skip != nil && skip(k) {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func isBlockedNavigationError(errText string) bool {
	switch strings.TrimSpace(errText) {
	case "net::ERR_UNSAFE_REDIRECT", "net::ERR_DISALLOWED_URL_SCHEME":
		return true
	default:
		return false
	}
}

func isCrashedCDPError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "target crashed") ||
		strings.Contains(msg, "session closed") ||
		strings.Contains(msg, "target closed") ||
		strings.Contains(msg, "session with given id not found")
}

const (
	cdpErrMethodNotFound = -32601
	cdpErrInvalidParams  = -32602
)

// isUnsupportedCDPError reports whether err is a CDP JSON-RPC method-not-found
// (-32601) or unsupported-command error returned by lightweight CDP servers
// (such as Lightpanda) for Chromium-only optional domains.
func isUnsupportedCDPError(err error) bool {
	if err == nil {
		return false
	}
	var cdpErr *cdp.Error
	if errors.As(err, &cdpErr) && cdpErr != nil {
		return isUnsupportedCDPCodeOrMessage(cdpErr.Code, cdpErr.Message)
	}
	return false
}

func isUnsupportedCDPCodeOrMessage(code int, message string) bool {
	if code == cdpErrMethodNotFound {
		return true
	}
	if code == cdpErrInvalidParams {
		return false
	}
	msg := strings.ToLower(message)
	return strings.Contains(msg, "method not found") ||
		strings.Contains(msg, "unknown command") ||
		strings.Contains(msg, "not implemented")
}

func isInvalidParamsCDPError(err error) bool {
	if err == nil {
		return false
	}
	var cdpErr *cdp.Error
	if errors.As(err, &cdpErr) && cdpErr != nil {
		if cdpErr.Code == cdpErrInvalidParams {
			return true
		}
		msg := strings.ToLower(cdpErr.Message)
		return strings.Contains(msg, "invalid parameters") || strings.Contains(msg, "invalid params")
	}
	return false
}

// isFrameNotFoundError reports whether err indicates that the requested
// PageFrameID is no longer valid (e.g., after a cross-process or top-level
// frame swap during navigation/redirects).
func isFrameNotFoundError(err error) bool {
	if err == nil || isCrashedCDPError(err) || isUnsupportedCDPError(err) {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "no frame for given id found") ||
		strings.Contains(msg, "frame with the given id was not found") ||
		strings.Contains(msg, "frame not found")
}

// isStaleExecutionContextError reports whether a Runtime.evaluate error was
// caused by a previously created isolated execution context being invalidated
// by a frame navigation rather than a renderer crash.
func isStaleExecutionContextError(err error) bool {
	if err == nil || isCrashedCDPError(err) {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "cannot find context with specified id") ||
		strings.Contains(msg, "execution context was destroyed") ||
		strings.Contains(msg, "unique context not found")
}

func ignoreLightweightCDPError(lightweight bool, method string, err error) bool {
	if !lightweight || !isUnsupportedCDPError(err) {
		return false
	}
	slog.Debug("rod: skipping unsupported optional CDP method in lightweight mode", "method", method, "err", err)
	return true
}

// htmlExtractExpression builds a self-contained JS expression that counts
// UTF-8 byte lengths incrementally over UTF-16 code units with zero buffer
// allocation, stopping as soon as maxBytes is exceeded so V8 never allocates
// a TextEncoder Uint8Array and CDP never transfers > maxBytes UTF-8 (B-04).
func htmlExtractExpression(maxBytes int64, truncate bool) string {
	return fmt.Sprintf(`(() => {
		const maxBytes = %d;
		const truncate = %t;
		const html = document.documentElement ? document.documentElement.outerHTML : (document.body ? document.body.outerHTML : '');
		if (maxBytes <= 0) {
			return { tooLarge: false, html: html };
		}
		const len = html.length;
		if (!truncate && len > maxBytes) {
			return { tooLarge: true, html: '' };
		}
		if (len * 3 <= maxBytes) {
			return { tooLarge: false, html: html };
		}
		let bytes = 0;
		let i = 0;
		while (i < len) {
			const c = html.charCodeAt(i);
			let charBytes = 1;
			let step = 1;
			if (c < 0x80) {
				charBytes = 1;
			} else if (c < 0x800) {
				charBytes = 2;
			} else if (c >= 0xD800 && c <= 0xDBFF && i + 1 < len) {
				const next = html.charCodeAt(i + 1);
				if (next >= 0xDC00 && next <= 0xDFFF) {
					charBytes = 4;
					step = 2;
				} else {
					charBytes = 3;
				}
			} else {
				charBytes = 3;
			}
			if (bytes + charBytes > maxBytes) {
				if (!truncate) {
					return { tooLarge: true, html: '' };
				}
				return { tooLarge: false, html: html.slice(0, i) };
			}
			bytes += charBytes;
			i += step;
		}
		return { tooLarge: false, html: html };
	})()`, maxBytes, truncate)
}

func lifecycleTargets(w WaitUntil) []proto.PageLifecycleEventName {
	switch normalizeWaitUntil(w) {
	case WaitDOMContentLoaded:
		return []proto.PageLifecycleEventName{
			proto.PageLifecycleEventNameDOMContentLoaded,
			proto.PageLifecycleEventNameLoad,
			proto.PageLifecycleEventNameNetworkAlmostIdle,
			proto.PageLifecycleEventNameNetworkIdle,
		}
	case WaitNetworkAlmostIdle:
		return []proto.PageLifecycleEventName{
			proto.PageLifecycleEventNameNetworkAlmostIdle,
			proto.PageLifecycleEventNameNetworkIdle,
		}
	case WaitNetworkIdle:
		return []proto.PageLifecycleEventName{
			proto.PageLifecycleEventNameNetworkIdle,
		}
	default: // WaitLoad
		return []proto.PageLifecycleEventName{
			proto.PageLifecycleEventNameLoad,
			proto.PageLifecycleEventNameNetworkAlmostIdle,
			proto.PageLifecycleEventNameNetworkIdle,
		}
	}
}

func isLifecycleSatisfied(seen map[proto.PageLifecycleEventName]bool, targets []proto.PageLifecycleEventName) bool {
	if len(seen) == 0 {
		return false
	}
	for _, t := range targets {
		if seen[t] {
			return true
		}
	}
	return false
}
