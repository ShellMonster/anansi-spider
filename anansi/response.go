package anansi

import (
	json "encoding/json/v2"
	"errors"
	"fmt"
	"html"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/internal/ringcache"
	"github.com/ShellMonster/anansi-spider/internal/strutil"
)

const defaultMaxJSONStreamBytes = 16 << 20 // 16 MiB

// Response holds the downloaded HTTP or browser-rendered result for a Request.
type Response struct {
	Request    *Request
	StatusCode int
	URL        string
	Headers    http.Header
	Body       []byte
	BodyStream io.ReadCloser
	Elapsed    time.Duration
	EgressIP   string
	TargetIP   string
	FromCache  bool

	maxJSONBytes int64
	streamClosed uint32
}

// SetMaxJSONBytes sets the maximum number of bytes Response.JSON will read from
// BodyStream before returning *BodyTooLargeError. Values <= 0 reset the limit
// to the default (16 MiB).
func (resp *Response) SetMaxJSONBytes(limit int64) {
	if resp == nil {
		return
	}
	if limit <= 0 {
		resp.maxJSONBytes = 0
		return
	}
	if limit > math.MaxInt64-1 {
		limit = math.MaxInt64 - 1
	}
	resp.maxJSONBytes = limit
}

// MaxJSONBytes returns the configured BodyStream JSON byte limit on resp (0 if
// unset, in which case Response.JSON defaults to 16 MiB).
func (resp *Response) MaxJSONBytes() int64 {
	if resp == nil {
		return 0
	}
	return resp.maxJSONBytes
}

// JSON decodes the response body into T using Go 1.27 encoding/json/v2.
// If Body is empty and BodyStream is non-nil, it streams directly from
// BodyStream via json.UnmarshalRead bounded by MaxJSONBytes (default 16 MiB).
func (resp *Response) JSON[T any]() (T, error) {
	var zero T
	if resp == nil {
		return zero, errors.New("anansi: cannot decode JSON from nil response")
	}
	var out T
	if len(resp.Body) > 0 || resp.BodyStream == nil {
		if err := json.Unmarshal(resp.Body, &out, jsonUnmarshalOpts); err != nil {
			return zero, fmt.Errorf("anansi: decode response JSON: %w", err)
		}
		return out, nil
	}
	limit := resp.maxJSONBytes
	if limit <= 0 {
		limit = defaultMaxJSONStreamBytes
	}
	if limit > math.MaxInt64-1 {
		limit = math.MaxInt64 - 1
	}
	lr := &io.LimitedReader{R: resp.BodyStream, N: limit + 1}
	err := json.UnmarshalRead(lr, &out, jsonUnmarshalOpts)
	if lr.N <= 0 {
		return zero, &BodyTooLargeError{
			Limit: limit,
			URL:   resp.URL,
		}
	}
	if err != nil {
		return zero, fmt.Errorf("anansi: decode response stream JSON: %w", err)
	}
	return out, nil
}

// Bytes returns the buffered response body bytes, or nil if resp is nil.
func (resp *Response) Bytes() []byte {
	if resp == nil {
		return nil
	}
	return resp.Body
}

// Text returns the buffered response body as a string, or "" if resp is nil.
func (resp *Response) Text() string {
	if resp == nil {
		return ""
	}
	return string(resp.Body)
}

// Close closes BodyStream if present. Calling Close multiple times or
// concurrently with Read is safe and never mutates resp.BodyStream.
func (resp *Response) Close() error {
	if resp == nil || resp.BodyStream == nil {
		return nil
	}
	stream := resp.BodyStream
	if _, ok := stream.(*streamBodyCloser); ok {
		return stream.Close()
	}
	if !atomic.CompareAndSwapUint32(&resp.streamClosed, 0, 1) {
		return nil
	}
	return stream.Close()
}

const maxRegexCacheEntries = 512

var regexCache = ringcache.New[*regexp.Regexp](maxRegexCacheEntries)

func compileCachedRegex(pattern string) (*regexp.Regexp, error) {
	if cached, ok := regexCache.Get(pattern); ok {
		return cached, nil
	}
	// Compile outside lock so slow/complex patterns never stall concurrent lookups.
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, fmt.Errorf("anansi: compile regex %q: %w", pattern, err)
	}
	return regexCache.Put(pattern, re), nil
}

// ResolveURL resolves rawRef relative to resp.URL (falling back to
// resp.Request.URL if resp.URL is empty).
func ResolveURL(resp *Response, rawRef string) (string, error) {
	if resp == nil {
		return "", errors.New("anansi: cannot resolve URL against nil response")
	}
	baseRaw := strings.TrimSpace(resp.URL)
	if baseRaw == "" && resp.Request != nil {
		baseRaw = strings.TrimSpace(resp.Request.URL)
	}
	if baseRaw == "" {
		return "", errors.New("anansi: response has no base URL")
	}

	baseURL, err := url.Parse(baseRaw)
	if err != nil {
		return "", fmt.Errorf("anansi: parse base URL %q: %w", baseRaw, err)
	}
	refURL, err := url.Parse(strings.TrimSpace(rawRef))
	if err != nil {
		return "", fmt.Errorf("anansi: parse reference URL %q: %w", rawRef, err)
	}
	return baseURL.ResolveReference(refURL).String(), nil
}

// RegexFindAll returns all non-overlapping matches of pattern in resp.Body.
// Compiled regular expressions are cached across calls.
func RegexFindAll(resp *Response, pattern string) ([]string, error) {
	re, err := compileCachedRegex(pattern)
	if err != nil {
		return nil, err
	}
	if resp == nil || len(resp.Body) == 0 {
		return nil, nil
	}
	return re.FindAllString(string(resp.Body), -1), nil
}

// RegexFindFirst returns the first match of pattern in resp.Body and whether
// any match was found. Compiled regular expressions are cached across calls.
func RegexFindFirst(resp *Response, pattern string) (string, bool, error) {
	re, err := compileCachedRegex(pattern)
	if err != nil {
		return "", false, err
	}
	if resp == nil || len(resp.Body) == 0 {
		return "", false, nil
	}
	loc := re.FindIndex(resp.Body)
	if loc == nil {
		return "", false, nil
	}
	return string(resp.Body[loc[0]:loc[1]]), true, nil
}

// RegexFindSubmatch returns the first match and its capturing submatches for
// pattern in resp.Body.
func RegexFindSubmatch(resp *Response, pattern string) ([]string, bool, error) {
	re, err := compileCachedRegex(pattern)
	if err != nil {
		return nil, false, err
	}
	if resp == nil || len(resp.Body) == 0 {
		return nil, false, nil
	}
	m := re.FindStringSubmatch(string(resp.Body))
	if m == nil {
		return nil, false, nil
	}
	return m, true, nil
}

// ExtractAttrValues scans resp.Body for HTML start tags matching tag (case-
// insensitive) and extracts HTML-unescaped values of attr (case-insensitive)
// using zero external dependencies.
func ExtractAttrValues(resp *Response, tag, attr string) []string {
	if resp == nil || len(resp.Body) == 0 {
		return nil
	}
	tag = strings.ToLower(strings.TrimSpace(tag))
	attr = strings.ToLower(strings.TrimSpace(attr))
	if tag == "" || attr == "" {
		return nil
	}

	s := string(resp.Body)
	n := len(s)
	var out []string

	for i := 0; i < n; {
		lt := strings.IndexByte(s[i:], '<')
		if lt < 0 {
			break
		}
		i += lt

		// Skip HTML comments: <!-- ... -->
		if strings.HasPrefix(s[i:], "<!--") {
			end := strings.Index(s[i+4:], "-->")
			if end < 0 {
				break
			}
			i += 4 + end + 3
			continue
		}

		i++ // consume '<'
		if i >= n {
			break
		}

		// Skip closing tags, declarations, processing instructions.
		if s[i] == '/' || s[i] == '!' || s[i] == '?' {
			continue
		}

		// Parse tag name.
		nameStart := i
		for i < n && isHTMLNameChar(s[i]) {
			i++
		}
		if i == nameStart {
			continue
		}
		matchedTag := strutil.ASCIIEqualFold(s[nameStart:i], tag)

		// Scan attributes until unquoted '>'.
		for i < n {
			i = skipASCIIWhitespace(s, i)
			if i >= n {
				break
			}
			if s[i] == '>' {
				i++
				break
			}
			if s[i] == '/' {
				i++
				continue
			}

			// Parse attribute name.
			attrStart := i
			for i < n && !isASCIIWhitespace(s[i]) && s[i] != '=' && s[i] != '>' && s[i] != '/' {
				i++
			}
			attrName := s[attrStart:i]
			i = skipASCIIWhitespace(s, i)

			// Boolean attribute without '='.
			if i >= n || s[i] != '=' {
				continue
			}
			i++ // consume '='
			i = skipASCIIWhitespace(s, i)
			if i >= n {
				break
			}

			var val string
			switch s[i] {
			case '"', '\'':
				quote := s[i]
				i++
				valStart := i
				for i < n && s[i] != quote {
					i++
				}
				val = s[valStart:i]
				if i < n && s[i] == quote {
					i++
				}
			default:
				valStart := i
				for i < n && !isASCIIWhitespace(s[i]) && s[i] != '>' {
					i++
				}
				val = s[valStart:i]
			}

			if matchedTag && strutil.ASCIIEqualFold(attrName, attr) {
				out = append(out, html.UnescapeString(val))
			}
		}
	}

	return out
}

// ExtractLinks extracts all <a href="..."> links from resp and resolves each
// relative to resp.URL, ignoring empty or unparseable references.
func ExtractLinks(resp *Response) []string {
	hrefs := ExtractAttrValues(resp, "a", "href")
	if len(hrefs) == 0 {
		return nil
	}
	links := make([]string, 0, len(hrefs))
	for _, href := range hrefs {
		href = strings.TrimSpace(href)
		if href == "" {
			continue
		}
		resolved, err := ResolveURL(resp, href)
		if err != nil {
			continue
		}
		links = append(links, resolved)
	}
	return links
}

func isHTMLNameChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == ':' || c == '_'
}

func isASCIIWhitespace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f'
}

func skipASCIIWhitespace(s string, i int) int {
	for i < len(s) && isASCIIWhitespace(s[i]) {
		i++
	}
	return i
}
