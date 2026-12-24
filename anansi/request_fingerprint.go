package anansi

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"unsafe"
)

var emptyBodySHA256 = sha256.Sum256(nil)

type fpCacheEntry struct {
	method string
	url    string
	fp     string
}

// Fingerprint computes a versioned canonical SHA-256 fingerprint prefixed with
// "fp1:" over the normalized HTTP method, canonicalized URL (lowercased
// scheme/host, default port stripped, empty path normalized to "/", query
// parameters sorted without silent drops, fragment stripped), and request body
// digest.
func (r *Request) Fingerprint() (string, error) {
	if r == nil {
		return "", errors.New("anansi: cannot fingerprint nil request")
	}
	if len(r.Body) == 0 {
		if entry := (*fpCacheEntry)(atomic.LoadPointer(&r.fpCache)); entry != nil &&
			entry.method == r.Method && entry.url == r.URL {
			return entry.fp, nil
		}
	}

	if strings.TrimSpace(r.URL) == "" {
		return "", errors.New("anansi: cannot fingerprint empty URL")
	}

	method := normalizeFingerprintMethod(r.Method)
	var bodySum [sha256.Size]byte
	if len(r.Body) == 0 {
		bodySum = emptyBodySHA256
	} else {
		bodySum = sha256.Sum256(r.Body)
	}

	var fp string
	if appendSlash, ok := isCleanCanonicalHTTPURL(r.URL); ok {
		fp = formatFingerprintDigest(hashFingerprintParts(method, r.URL, appendSlash, bodySum))
	} else {
		canonURL, err := canonicalizeURLForFingerprint(r.URL)
		if err != nil {
			return "", err
		}
		fp = formatFingerprintDigest(hashFingerprintParts(method, canonURL, false, bodySum))
	}

	if len(r.Body) == 0 {
		atomic.StorePointer(&r.fpCache, unsafe.Pointer(&fpCacheEntry{
			method: r.Method,
			url:    r.URL,
			fp:     fp,
		}))
	}
	return fp, nil
}

func normalizeFingerprintMethod(raw string) string {
	switch raw {
	case "", http.MethodGet:
		return http.MethodGet
	case http.MethodPost:
		return http.MethodPost
	case http.MethodHead:
		return http.MethodHead
	case http.MethodPut:
		return http.MethodPut
	case http.MethodDelete:
		return http.MethodDelete
	case http.MethodPatch:
		return http.MethodPatch
	case http.MethodOptions:
		return http.MethodOptions
	default:
		m := strings.ToUpper(strings.TrimSpace(raw))
		if m == "" {
			return http.MethodGet
		}
		return m
	}
}

// isCleanCanonicalHTTPURL checks whether raw is already an exact canonical
// lowercase http:// or https:// ASCII URL with no query, fragment, userinfo,
// default port, uppercase host, trailing dot, or percent-escapes.
// When ok is true and appendSlash is true, the canonical URL is raw + "/".
func isCleanCanonicalHTTPURL(raw string) (appendSlash bool, ok bool) {
	var schemeLen int
	var isHTTPS bool
	if strings.HasPrefix(raw, "http://") {
		schemeLen = 7
	} else if strings.HasPrefix(raw, "https://") {
		schemeLen = 8
		isHTTPS = true
	} else {
		return false, false
	}

	rest := raw[schemeLen:]
	if len(rest) == 0 {
		return false, false
	}

	slashIdx := strings.IndexByte(rest, '/')
	var hostPort, path string
	if slashIdx < 0 {
		hostPort = rest
		appendSlash = true
	} else {
		hostPort = rest[:slashIdx]
		path = rest[slashIdx:]
	}
	if len(hostPort) == 0 {
		return false, false
	}

	host := hostPort
	if colon := strings.IndexByte(hostPort, ':'); colon >= 0 {
		host = hostPort[:colon]
		port := hostPort[colon+1:]
		if len(port) == 0 {
			return false, false
		}
		for i := range len(port) {
			c := port[i]
			if c < '0' || c > '9' {
				return false, false
			}
		}
		if (!isHTTPS && port == "80") || (isHTTPS && port == "443") {
			return false, false
		}
	}
	if len(host) == 0 || host[len(host)-1] == '.' {
		return false, false
	}
	for i := range len(host) {
		c := host[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '.') {
			return false, false
		}
	}

	for i := range len(path) {
		c := path[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '/' || c == '-' || c == '_' || c == '.' || c == '~') {
			return false, false
		}
		if c == '/' && i+1 < len(path) && (path[i+1] == '/' || path[i+1] == '.') {
			return false, false
		}
	}

	return appendSlash, true
}

func canonicalizeURLForFingerprint(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("anansi: parse URL for fingerprint: %w", err)
	}

	u.Scheme = strings.ToLower(u.Scheme)
	if u.Host != "" {
		host := canonicalHost(u.Hostname())
		port := u.Port()
		if (u.Scheme == "http" && port == "80") || (u.Scheme == "https" && port == "443") {
			port = ""
		}
		if strings.Contains(host, ":") && strings.HasPrefix(u.Host, "[") {
			host = "[" + host + "]"
		}
		if port != "" {
			u.Host = host + ":" + port
		} else {
			u.Host = host
		}
		if u.Path == "" {
			u.Path = "/"
		}
	}

	if escaped := u.EscapedPath(); escaped != "" {
		cleaned := cleanFingerprintPath(normalizeRawPathDots(escaped))
		if cleaned != escaped {
			if unescaped, uerr := url.PathUnescape(cleaned); uerr == nil {
				u.Path = unescaped
				u.RawPath = cleaned
			}
		}
	}

	u.Fragment = ""
	u.RawFragment = ""

	if u.RawQuery != "" {
		u.RawQuery = canonicalizeQueryForFingerprint(u.RawQuery)
	}

	return u.String(), nil
}

func normalizeRawPathDots(rawPath string) string {
	if !strings.Contains(rawPath, "%2e") && !strings.Contains(rawPath, "%2E") {
		return rawPath
	}
	s := strings.ReplaceAll(rawPath, "%2e", ".")
	return strings.ReplaceAll(s, "%2E", ".")
}

func cleanFingerprintPath(p string) string {
	if p == "" {
		return ""
	}
	trailingSlash := strings.HasSuffix(p, "/") ||
		strings.HasSuffix(p, "/.") ||
		strings.HasSuffix(p, "/..") ||
		p == "." || p == ".."
	cleaned := path.Clean(p)
	if cleaned == "." {
		return "."
	}
	if trailingSlash && !strings.HasSuffix(cleaned, "/") {
		cleaned += "/"
	}
	return cleaned
}

func canonicalizeQueryForFingerprint(rawQuery string) string {
	q, err := url.ParseQuery(rawQuery)
	if err == nil {
		for k, vals := range q {
			if len(vals) > 1 {
				slices.Sort(vals)
				q[k] = vals
			}
		}
		return q.Encode()
	}

	// Fallback when rawQuery contains ';', invalid '%' escapes, or >10,000 params:
	// preserve every non-empty raw '&'-separated segment sorted lexicographically
	// so distinct URLs never collide due to url.Values silent drops (F-07).
	parts := strings.Split(rawQuery, "&")
	kept := parts[:0]
	for _, part := range parts {
		if part != "" {
			kept = append(kept, part)
		}
	}
	slices.Sort(kept)
	return strings.Join(kept, "&")
}

func hashFingerprintParts(method, canonURL string, appendSlash bool, bodySum [sha256.Size]byte) [sha256.Size]byte {
	extra := 0
	if appendSlash {
		extra = 1
	}
	totalLen := len(method) + 1 + len(canonURL) + extra + 1 + sha256.Size
	if totalLen <= 512 {
		var buf [512]byte
		n := copy(buf[:], method)
		buf[n] = '\n'
		n++
		n += copy(buf[n:], canonURL)
		if appendSlash {
			buf[n] = '/'
			n++
		}
		buf[n] = '\n'
		n++
		n += copy(buf[n:], bodySum[:])
		return sha256.Sum256(buf[:n])
	}

	h := sha256.New()
	_, _ = h.Write([]byte(method))
	_, _ = h.Write([]byte{'\n'})
	_, _ = h.Write([]byte(canonURL))
	if appendSlash {
		_, _ = h.Write([]byte{'/'})
	}
	_, _ = h.Write([]byte{'\n'})
	_, _ = h.Write(bodySum[:])
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return sum
}

func formatFingerprintDigest(sum [sha256.Size]byte) string {
	var out [4 + sha256.Size*2]byte
	out[0], out[1], out[2], out[3] = 'f', 'p', '1', ':'
	hex.Encode(out[4:], sum[:])
	return string(out[:])
}
