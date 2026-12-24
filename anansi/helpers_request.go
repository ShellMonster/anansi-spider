package anansi

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

var builtinTrackingParams = map[string]struct{}{
	"fbclid": {}, "gclid": {}, "dclid": {}, "gbraid": {}, "wbraid": {}, "msclkid": {}, "mc_cid": {},
	"mc_eid": {}, "spm": {}, "scm": {}, "igshid": {}, "yclid": {}, "_ga": {}, "_gl": {}, "_hsenc": {},
	"_hsmi": {}, "ref_src": {}, "ref_url": {}, "si": {}, "vero_id": {}, "mkt_tok": {},
}

// ParseCookieHeader parses a raw browser Cookie header value (with or without
// a leading case-insensitive "Cookie:" prefix) into stdlib HTTP cookies.
// Leading/trailing semicolons and empty segments are ignored. Empty or
// whitespace-only inputs return (nil, nil).
func ParseCookieHeader(raw string) ([]*http.Cookie, error) {
	s := strings.TrimSpace(raw)
	if len(s) >= 7 && strings.EqualFold(s[:7], "cookie:") {
		s = strings.TrimSpace(s[7:])
	}
	if s == "" {
		return nil, nil
	}
	var parts []string
	for seg := range strings.SplitSeq(s, ";") {
		if seg = strings.TrimSpace(seg); seg != "" {
			parts = append(parts, seg)
		}
	}
	if len(parts) == 0 {
		return nil, nil
	}
	cookies, err := http.ParseCookie(strings.Join(parts, "; "))
	if err != nil {
		return nil, fmt.Errorf("anansi: parse cookie header: %w", err)
	}
	return cookies, nil
}

// StripTrackingParams removes common marketing and analytics query parameters
// (such as utm_*, fbclid, gclid, spm, etc.) and any caller-supplied extraParams
// (exact case-insensitive names or trailing-* prefixes like "trk_*") from
// rawURL. Remaining query parameter order, path, and fragment are preserved;
// if no parameters are removed, rawURL is returned unchanged.
func StripTrackingParams(rawURL string, extraParams ...string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("anansi: parse URL %q: %w", RedactURL(rawURL), SanitizeURLError(err, rawURL))
	}
	if u.RawQuery == "" {
		return rawURL, nil
	}
	extras := make([]string, 0, len(extraParams))
	for _, p := range extraParams {
		if p = strings.ToLower(strings.TrimSpace(p)); p != "" {
			extras = append(extras, p)
		}
	}
	parts := strings.Split(u.RawQuery, "&")
	kept, removed := make([]string, 0, len(parts)), false
	for _, part := range parts {
		rawKey, _, _ := strings.Cut(part, "=")
		key, err := url.QueryUnescape(rawKey)
		if err != nil {
			key = rawKey
		}
		lk := strings.ToLower(key)
		_, drop := builtinTrackingParams[lk]
		for k := 0; !drop && !strings.HasPrefix(lk, "utm_") && k < len(extras); k++ {
			pref, hasWild := strings.CutSuffix(extras[k], "*")
			drop = (hasWild && strings.HasPrefix(lk, pref)) || lk == extras[k]
		}
		if drop || strings.HasPrefix(lk, "utm_") {
			removed = true
		} else {
			kept = append(kept, part)
		}
	}
	if !removed {
		return rawURL, nil
	}
	u.RawQuery = strings.Join(kept, "&")
	u.ForceQuery = u.ForceQuery && u.RawQuery != ""
	return u.String(), nil
}

func applyCURLHeader(headers http.Header, raw string) error {
	if !isValidHeaderValue(raw) {
		return errors.New("anansi: cURL header contains invalid control character")
	}
	if name, v, ok := strings.Cut(raw, ":"); ok {
		if !isHTTPToken(name) {
			return fmt.Errorf("anansi: cURL invalid header name %q", name)
		}
		v = strings.Trim(v, " \t")
		if v == "" {
			headers.Del(name)
			return nil
		}
		if strings.EqualFold(name, "Host") {
			if !isValidHostHeader(v) {
				return fmt.Errorf("anansi: cURL invalid Host header %q", v)
			}
			headers.Set("Host", v)
			return nil
		}
		if strings.EqualFold(name, "Cookie") {
			appendCookieHeader(headers, v)
			return nil
		}
		headers.Add(name, v)
		return nil
	}
	if name, ok := strings.CutSuffix(raw, ";"); ok {
		if !isHTTPToken(name) {
			return fmt.Errorf("anansi: cURL invalid header name %q", name)
		}
		if strings.EqualFold(name, "Host") {
			return errors.New("anansi: cURL Host header must not be empty")
		}
		headers.Add(name, "")
	}
	return nil
}

func isHTTPToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			continue
		}
		switch c {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		default:
			return false
		}
	}
	return true
}

func isValidHeaderValue(v string) bool {
	for i := 0; i < len(v); i++ {
		if c := v[i]; (c < 0x20 && c != '\t') || c == 0x7f {
			return false
		}
	}
	return true
}

func isValidHostHeader(host string) bool {
	if host == "" {
		return false
	}
	for i := 0; i < len(host); i++ {
		c := host[i]
		if c <= 0x20 || c == 0x7f || c == '/' || c == '?' || c == '#' || c == '@' || c == '\\' {
			return false
		}
	}
	u, err := url.Parse("http://" + host)
	if err != nil {
		return false
	}
	return u.User == nil && u.Path == "" && u.RawQuery == "" && !u.ForceQuery && u.Fragment == "" && u.Opaque == "" && u.Host == host && u.Hostname() != ""
}

func sanitizeRawQuery(raw string) (string, error) {
	var b strings.Builder
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c < 0x20 || c == 0x7f {
			return "", errors.New("anansi: cURL -G query data contains invalid control character")
		}
		switch c {
		case ' ', '#', '"', '<', '>', '`':
			if b.Len() == 0 {
				b.Grow(len(raw) + 8)
				b.WriteString(raw[:i])
			}
			fmt.Fprintf(&b, "%%%02X", c)
		default:
			if b.Len() > 0 {
				b.WriteByte(c)
			}
		}
	}
	if b.Len() == 0 {
		return raw, nil
	}
	return b.String(), nil
}

func appendCookieHeader(h http.Header, raw string) {
	if v := strings.Trim(raw, " \t"); v != "" {
		if cur := h.Get("Cookie"); cur != "" {
			v = cur + "; " + v
		}
		h.Set("Cookie", v)
	}
}
