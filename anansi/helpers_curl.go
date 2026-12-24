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
	curlIgnoredValueFlags = " -m --max-time --connect-timeout -o --output -x --proxy -U --proxy-user --proxy-header" +
		" --noproxy --proxy1.0 --preproxy --socks4 --socks4a --socks5 --socks5-hostname --proxy-pass" +
		" --proxy-cacert --proxy-capath --proxy-cert --proxy-key --proxy-ciphers --proxy-tlsuser --proxy-tlspassword" +
		" --haproxy-clientip --proxy-service-name --proxy-pinnedpubkey --proxy-crlfile --proxy-cert-type --proxy-key-type --proxy-tls13-ciphers" +
		" --max-redirs --retry --retry-delay --retry-max-time -c --cookie-jar -D --dump-header -w --write-out" +
		" --cacert --capath --cert --key --resolve --interface --limit-rate --ciphers --tls-max --unix-socket -r --range -K --config "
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
	ansiHexWidths = map[byte]int{'x': 2, 'u': 4, 'U': 8}
)

// ParseCURL parses a browser DevTools "Copy as cURL" command into an Anansi
// Request, validating the resolved target URL with ValidateHTTPURL as well as
// HTTP method tokens, header names/values, and Host syntax. Caller opts are
// applied after parsed fields so callers can override method, headers,
// handler, timeout, or metadata.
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
			if !isHTTPToken(val) {
				return false, fmt.Errorf("anansi: cURL invalid HTTP method %q", val)
			}
			explicitMethod = val
		case 'H':
			if err := applyCURLHeader(headers, val); err != nil {
				return false, err
			}
		case 'b':
			if !isValidHeaderValue(val) {
				return false, errors.New("anansi: cURL cookie value contains invalid control character")
			}
			appendCookieHeader(headers, val)
		case 'A':
			if !isValidHeaderValue(val) {
				return false, errors.New("anansi: cURL User-Agent value contains invalid control character")
			}
			headers.Set("User-Agent", val)
		case 'e':
			if !isValidHeaderValue(val) {
				return false, errors.New("anansi: cURL Referer value contains invalid control character")
			}
			headers.Set("Referer", val)
		case 'u':
			if !isValidHeaderValue(val) {
				return false, errors.New("anansi: cURL Basic Auth value contains invalid control character")
			}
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
		encodedQuery, err := sanitizeRawQuery(joinedData)
		if err != nil {
			return nil, err
		}
		if parsedURL.RawQuery != "" {
			parsedURL.RawQuery += "&" + encodedQuery
		} else {
			parsedURL.RawQuery = encodedQuery
		}
	}
	finalURL := parsedURL.String()
	if _, err := ValidateHTTPURL(finalURL); err != nil {
		return nil, err
	}
	method := http.MethodGet
	if explicitMethod != "" {
		method = strings.ToUpper(explicitMethod)
	} else if headFlag {
		method = http.MethodHead
	} else if hasData && !useGet {
		method = http.MethodPost
	}

	req := NewRequest(finalURL, WithMethod(method))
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
