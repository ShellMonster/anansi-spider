package anansi

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxParseCURLBytes     = 1 << 20 // 1 MiB
	curlIgnoredValueFlags = " -m --max-time --connect-timeout -o --output -x --proxy -U --proxy-user --proxy-header --noproxy --max-redirs --retry --retry-delay --retry-max-time -c --cookie-jar -D --dump-header -w --write-out --cacert --capath --cert --key --resolve --interface --limit-rate --ciphers --tls-max --unix-socket -r --range -K --config "
)

var (
	curlFlags = map[string]byte{
		"-X": 'X', "--request": 'X', "-H": 'H', "--header": 'H', "-b": 'b', "--cookie": 'b',
		"-A": 'A', "--user-agent": 'A', "-e": 'e', "--referer": 'e', "-u": 'u', "--user": 'u',
		"-d": 'd', "--data": 'd', "--data-raw": 'd', "--data-binary": 'd', "--data-ascii": 'd',
		"--data-urlencode": 'E', "--url": 'L', "-I": 'I', "--head": 'I', "-G": 'G', "--get": 'G',
	}
	ansiCEscapes = map[byte]byte{
		'\'': '\'', '"': '"', '\\': '\\', '?': '?', 'a': '\a', 'b': '\b',
		'e': 0x1b, 'E': 0x1b, 'f': '\f', 'n': '\n', 'r': '\r', 't': '\t', 'v': '\v',
	}
	ansiHexWidths         = map[byte]int{'x': 2, 'u': 4, 'U': 8}
	builtinTrackingParams = map[string]struct{}{
		"fbclid": {}, "gclid": {}, "dclid": {}, "gbraid": {}, "wbraid": {}, "msclkid": {}, "mc_cid": {},
		"mc_eid": {}, "spm": {}, "scm": {}, "igshid": {}, "yclid": {}, "_ga": {}, "_gl": {}, "_hsenc": {},
		"_hsmi": {}, "ref_src": {}, "ref_url": {}, "si": {}, "vero_id": {}, "mkt_tok": {},
	}
)

// ParseCookieHeader parses a raw browser Cookie header value (with or without
// a leading case-insensitive "Cookie:" prefix) into stdlib HTTP cookies.
// Empty or whitespace-only inputs return (nil, nil).
func ParseCookieHeader(raw string) ([]*http.Cookie, error) {
	s := strings.TrimSpace(raw)
	if len(s) >= 7 && strings.EqualFold(s[:7], "cookie:") {
		s = strings.TrimSpace(s[7:])
	}
	if s == "" {
		return nil, nil
	}
	cookies, err := http.ParseCookie(s)
	if err != nil {
		return nil, fmt.Errorf("anansi: parse cookie header: %w", err)
	}
	return cookies, nil
}

// ParseCURL parses a browser DevTools "Copy as cURL" command into an Anansi
// Request, validating the resolved target URL with ValidateHTTPURL. Caller
// opts are applied after parsed fields so callers can override method,
// headers, handler, timeout, or metadata.
func ParseCURL(curlCmd string, opts ...RequestOption) (*Request, error) {
	if len(curlCmd) > maxParseCURLBytes {
		return nil, fmt.Errorf("anansi: cURL command exceeds %d-byte limit", maxParseCURLBytes)
	}
	tokens, err := tokenizeShell(curlCmd)
	if err != nil {
		return nil, fmt.Errorf("anansi: parse cURL: %w", err)
	}
	if len(tokens) == 0 {
		return nil, errors.New("anansi: empty cURL command")
	}

	idx := 0
	if strings.EqualFold(tokens[0], "curl") || strings.EqualFold(tokens[0], "curl.exe") {
		idx = 1
	}
	var targetURL, explicitMethod string
	var headFlag, useGet, hasData bool
	var dataParts []string
	headers := make(http.Header)
	handleFlag := func(flag, inline string, hasInline bool) (consumedValue bool, err error) {
		k := curlFlags[flag]
		if k == 0 && !strings.ContainsRune(flag, ' ') && strings.Contains(curlIgnoredValueFlags, " "+flag+" ") {
			k = '!'
		}
		if k == 'I' {
			headFlag = true
			return false, nil
		}
		if k == 'G' {
			useGet = true
			return false, nil
		}
		if k == 0 {
			return false, nil
		}
		val := inline
		if !hasInline {
			if idx >= len(tokens) {
				return false, fmt.Errorf("anansi: cURL flag %q requires a value", flag)
			}
			val, idx = tokens[idx], idx+1
		}
		switch k {
		case 'X':
			explicitMethod = strings.TrimSpace(val)
		case 'H':
			if name, v, ok := strings.Cut(val, ":"); ok {
				if name, v = strings.TrimSpace(name), strings.TrimSpace(v); name != "" && v == "" {
					headers.Del(name)
				} else if strings.EqualFold(name, "cookie") {
					appendCookieHeader(headers, v)
				} else if name != "" {
					headers.Add(name, v)
				}
			} else if name, ok := strings.CutSuffix(val, ";"); ok && strings.TrimSpace(name) != "" {
				headers.Add(strings.TrimSpace(name), "")
			}
		case 'b':
			appendCookieHeader(headers, val)
		case 'A':
			headers.Set("User-Agent", val)
		case 'e':
			headers.Set("Referer", val)
		case 'u':
			headers.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(val)))
		case 'd', 'E':
			if k == 'E' {
				if name, v, ok := strings.Cut(val, "="); ok && name != "" {
					val = name + "=" + url.QueryEscape(v)
				} else {
					val = url.QueryEscape(strings.TrimPrefix(val, "="))
				}
			}
			dataParts, hasData = append(dataParts, val), true
		case 'L':
			targetURL = val
		}
		return true, nil
	}

	for endOfFlags := false; idx < len(tokens); {
		tok := tokens[idx]
		idx++
		if endOfFlags || !strings.HasPrefix(tok, "-") || tok == "-" {
			if targetURL == "" {
				targetURL = tok
			}
		} else if tok == "--" {
			endOfFlags = true
		} else if strings.HasPrefix(tok, "--") {
			flag, val, hasEq := strings.Cut(tok, "=")
			if _, err := handleFlag(flag, val, hasEq); err != nil {
				return nil, err
			}
		} else {
			for j := 1; j < len(tok); j++ {
				tookVal, err := handleFlag("-"+string(tok[j]), tok[j+1:], j+1 < len(tok))
				if err != nil {
					return nil, err
				}
				if tookVal {
					break
				}
			}
		}
	}

	if strings.TrimSpace(targetURL) == "" {
		return nil, errors.New("anansi: cURL command missing URL")
	}
	parsedURL, err := ValidateHTTPURL(targetURL)
	if err != nil {
		return nil, err
	}
	joinedData := strings.Join(dataParts, "&")
	if useGet && hasData && joinedData != "" {
		if parsedURL.RawQuery != "" {
			joinedData = parsedURL.RawQuery + "&" + joinedData
		}
		parsedURL.RawQuery = joinedData
	}
	method := http.MethodGet
	if explicitMethod != "" {
		method = strings.ToUpper(explicitMethod)
	} else if headFlag {
		method = http.MethodHead
	} else if hasData && !useGet {
		method = http.MethodPost
	}

	req := NewRequest(parsedURL.String(), WithMethod(method))
	if len(headers) > 0 {
		req.Headers = headers
	}
	if hasData && !useGet {
		req.Body = []byte(joinedData)
	}
	for _, opt := range opts {
		if opt != nil {
			opt(req)
		}
	}
	return req, nil
}

func appendCookieHeader(h http.Header, raw string) {
	if v := strings.TrimSpace(raw); v != "" {
		if cur := h.Get("Cookie"); cur != "" {
			v = cur + "; " + v
		}
		h.Set("Cookie", v)
	}
}

func tokenizeShell(s string) ([]string, error) {
	var tokens []string
	var buf strings.Builder
	hasToken, n := false, len(s)
	for i := 0; i < n; {
		switch c := s[i]; {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			if hasToken {
				tokens, hasToken = append(tokens, buf.String()), false
				buf.Reset()
			}
			i++
		case c == '\\':
			if strings.HasPrefix(s[i+1:], "\n") {
				i += 2
			} else if strings.HasPrefix(s[i+1:], "\r\n") {
				i += 3
			} else if hasToken = true; i+1 < n {
				buf.WriteByte(s[i+1])
				i += 2
			} else {
				buf.WriteByte('\\')
				i++
			}
		case c == '\'':
			end := strings.IndexByte(s[i+1:], '\'')
			if end < 0 {
				return nil, errors.New("unclosed single quote")
			}
			hasToken, i = true, i+end+2
			buf.WriteString(s[i-end-1 : i-1])
		case c == '$' && strings.HasPrefix(s[i+1:], "'"):
			next, err := readANSICQuoted(s, i+2, &buf)
			if err != nil {
				return nil, err
			}
			hasToken, i = true, next
		case c == '"':
			for hasToken, i = true, i+1; i < n && s[i] != '"'; {
				if s[i] == '\\' && strings.HasPrefix(s[i+1:], "\n") {
					i += 2
				} else if s[i] == '\\' && strings.HasPrefix(s[i+1:], "\r\n") {
					i += 3
				} else if s[i] == '\\' && i+1 < n && strings.IndexByte(`"\$`+"`", s[i+1]) >= 0 {
					buf.WriteByte(s[i+1])
					i += 2
				} else {
					buf.WriteByte(s[i])
					i++
				}
			}
			if i >= n {
				return nil, errors.New("unclosed double quote")
			}
			i++
		default:
			hasToken = true
			buf.WriteByte(c)
			i++
		}
	}
	if hasToken {
		tokens = append(tokens, buf.String())
	}
	return tokens, nil
}

func readANSICQuoted(s string, i int, buf *strings.Builder) (int, error) {
	for n := len(s); i < n; {
		if s[i] == '\'' {
			return i + 1, nil
		}
		if s[i] != '\\' {
			buf.WriteByte(s[i])
			i++
			continue
		}
		if i+1 >= n {
			return 0, errors.New("unclosed ANSI-C quote")
		}
		esc := s[i+1]
		i += 2
		if mapped, ok := ansiCEscapes[esc]; ok {
			buf.WriteByte(mapped)
		} else if maxD := ansiHexWidths[esc]; maxD > 0 {
			end := i
			for end < n && end-i < maxD && strings.IndexByte("0123456789abcdefABCDEF", s[end]) >= 0 {
				end++
			}
			if v, err := strconv.ParseUint(s[i:end], 16, 64); end > i && err == nil && (esc == 'x' || v <= utf8.MaxRune) {
				if esc == 'x' {
					buf.WriteByte(byte(v))
				} else {
					buf.WriteRune(rune(v))
				}
				i = end
			} else {
				buf.WriteString(`\` + string(esc))
			}
		} else if esc >= '0' && esc <= '7' {
			end := i
			for end < n && end-i < 2 && s[end] >= '0' && s[end] <= '7' {
				end++
			}
			v, _ := strconv.ParseUint(s[i-1:end], 8, 8)
			buf.WriteByte(byte(v))
			i = end
		} else {
			buf.WriteString(`\` + string(esc))
		}
	}
	return 0, errors.New("unclosed ANSI-C quote")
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
