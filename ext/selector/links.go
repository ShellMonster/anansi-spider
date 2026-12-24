package selector

import (
	"bytes"
	"io"
	"net/url"
	"strings"

	"golang.org/x/net/html"
)

// maxBaseHrefBytes caps accepted <base href> lengths to prevent O(N * len(base))
// link-rewriting amplification bombs (SEL-01).
const maxBaseHrefBytes = 2048

// MakeAbsoluteLinks rewrites relative URLs in <a href>, <img src>, <link href>,
// and <script src> attributes to absolute URLs resolved against the document's
// first valid <base href> (resolved against baseURL if relative) or baseURL
// using golang.org/x/net/html's HTML tokenizer.
//
// Fragment-only links (#anchor), non-relative schemes (mailto:, javascript:,
// tel:, data:, blob:, about:), already-absolute URLs, and malformed URLs are
// preserved unchanged. Content inside <script> bodies and HTML comments is
// never modified.
func MakeAbsoluteLinks(htmlStr, baseURL string) string {
	if htmlStr == "" {
		return htmlStr
	}
	var fallback *url.URL
	if trimmed := strings.TrimSpace(baseURL); trimmed != "" {
		if u, err := url.Parse(trimmed); err == nil && u.IsAbs() {
			fallback = u
		}
	}
	effectiveBase := resolveDocumentBaseURL(htmlStr, fallback)
	if effectiveBase == nil {
		return htmlStr
	}
	maxOut := max(DefaultMaxDecodeBytes, int64(len(htmlStr)))
	return makeAbsoluteLinksWithBase(htmlStr, effectiveBase, maxOut)
}

func makeAbsoluteLinksWithBase(htmlStr string, base *url.URL, maxOutputBytes int64) string {
	if htmlStr == "" || base == nil || !base.IsAbs() {
		return htmlStr
	}
	var out strings.Builder
	growCap := len(htmlStr) + 64
	if maxOutputBytes > 0 && int64(growCap) > maxOutputBytes {
		growCap = int(maxOutputBytes)
	}
	out.Grow(growCap)
	rewriteAbsoluteLinks(strings.NewReader(htmlStr), len(htmlStr), base, maxOutputBytes, &out)
	return out.String()
}

func makeAbsoluteLinksWithBaseBytes(src []byte, base *url.URL, maxOutputBytes int64) []byte {
	if len(src) == 0 || base == nil || !base.IsAbs() {
		return src
	}
	var out bytes.Buffer
	growCap := len(src) + 64
	if maxOutputBytes > 0 && int64(growCap) > maxOutputBytes {
		growCap = int(maxOutputBytes)
	}
	out.Grow(growCap)
	rewriteAbsoluteLinks(bytes.NewReader(src), len(src), base, maxOutputBytes, &out)
	return out.Bytes()
}

type linkBuffer interface {
	Write([]byte) (int, error)
	WriteString(string) (int, error)
}

func rewriteAbsoluteLinks(r io.Reader, inputLen int, base *url.URL, maxOutputBytes int64, out linkBuffer) {
	z := html.NewTokenizer(r)
	baseOrigin := computeBaseOrigin(base)
	bounded := maxOutputBytes > 0
	budget := maxOutputBytes - int64(inputLen)

	for {
		tt := z.Next()
		if tt == html.ErrorToken {
			if raw := z.Raw(); len(raw) > 0 {
				_, _ = out.Write(raw)
			}
			break
		}

		raw := z.Raw()
		if tt != html.StartTagToken && tt != html.SelfClosingTagToken {
			_, _ = out.Write(raw)
			continue
		}

		targetAttr := targetLinkAttr(raw)
		if targetAttr == "" {
			_, _ = out.Write(raw)
			continue
		}

		tok := z.Token()
		changed := false
		for i := range tok.Attr {
			if strings.EqualFold(tok.Attr[i].Key, targetAttr) {
				if resolved, ok := resolveAttrURL(tok.Attr[i].Val, base, baseOrigin); ok {
					tok.Attr[i].Val = resolved
					changed = true
				}
			}
		}

		if changed {
			rewritten := tok.String()
			growth := int64(len(rewritten)) - int64(len(raw))
			if !bounded || growth <= budget {
				_, _ = out.WriteString(rewritten)
				if bounded {
					budget -= growth
				}
			} else {
				_, _ = out.Write(raw)
			}
		} else {
			_, _ = out.Write(raw)
		}
	}
}

// resolveDocumentBaseURL scans htmlStr for the first <base> element outside
// <template> and before <body> that defines an href attribute (per WHATWG HTML
// §4.2.3) and resolves it against fallback. Only the first <base href> element
// is evaluated: if it is empty or invalid, fallback is returned immediately so
// subsequent <base> elements cannot hijack link resolution.
func resolveDocumentBaseURL(htmlStr string, fallback *url.URL) *url.URL {
	if htmlStr == "" || !hasBaseTagHint(htmlStr) {
		return fallback
	}
	return resolveDocumentBaseURLFromReader(strings.NewReader(htmlStr), fallback)
}

func resolveDocumentBaseURLBytes(b []byte, fallback *url.URL) *url.URL {
	if len(b) == 0 || !hasBaseTagHint(b) {
		return fallback
	}
	return resolveDocumentBaseURLFromReader(bytes.NewReader(b), fallback)
}

func resolveDocumentBaseURLFromReader(r io.Reader, fallback *url.URL) *url.URL {
	z := html.NewTokenizer(r)
	templateDepth := 0
	for {
		tt := z.Next()
		switch tt {
		case html.ErrorToken:
			return fallback
		case html.StartTagToken, html.SelfClosingTagToken:
			name, hasAttr := z.TagName()
			if bytes.EqualFold(name, []byte("template")) {
				// <template> is a non-void HTML5 element; even <template/>
				// opens an inert template scope in html.Parse (SEL-02).
				templateDepth++
				continue
			}
			if templateDepth > 0 {
				continue
			}
			if bytes.EqualFold(name, []byte("body")) {
				return fallback
			}
			if !hasAttr || !bytes.EqualFold(name, []byte("base")) {
				continue
			}
			for {
				k, v, more := z.TagAttr()
				if bytes.EqualFold(k, []byte("href")) {
					if resolved := parseBaseHref(string(v), fallback); resolved != nil {
						return resolved
					}
					return fallback
				}
				if !more {
					break
				}
			}
		case html.EndTagToken:
			name, _ := z.TagName()
			if bytes.EqualFold(name, []byte("template")) && templateDepth > 0 {
				templateDepth--
			}
		}
	}
}

func hasBaseTagHint[S ~string | ~[]byte](s S) bool {
	for i := 0; i+5 <= len(s); i++ {
		if s[i] != '<' {
			continue
		}
		if (s[i+1]|0x20) == 'b' &&
			(s[i+2]|0x20) == 'a' &&
			(s[i+3]|0x20) == 's' &&
			(s[i+4]|0x20) == 'e' &&
			(i+5 == len(s) || !isASCIIAlpha(s[i+5])) {
			return true
		}
	}
	return false
}

func parseBaseHref(rawHref string, fallback *url.URL) *url.URL {
	trimmed := cleanURLAttr(rawHref)
	if len(trimmed) > maxBaseHrefBytes {
		return nil
	}
	if trimmed == "" || strings.HasPrefix(trimmed, "#") {
		if isValidHTTPBaseURL(fallback) {
			return fallback
		}
		return nil
	}
	if hasPreservedScheme(trimmed) {
		return nil
	}
	ref, err := url.Parse(trimmed)
	if err != nil {
		return nil
	}

	if ref.Scheme != "" {
		scheme := strings.ToLower(ref.Scheme)
		if scheme != "http" && scheme != "https" {
			return nil
		}
		if ref.Host != "" && ref.Opaque == "" {
			if isValidHTTPBaseURL(ref) && len(ref.String()) <= maxBaseHrefBytes {
				return ref
			}
			return nil
		}
		// Reject explicit empty authority (e.g. "http://", "https:///path").
		if strings.HasPrefix(strings.ToLower(trimmed), scheme+"://") {
			return nil
		}
		// Same-scheme hostless reference (e.g. "https:sub/page.html" or
		// "https:/sub/page.html"): resolve relative portion against fallback.
		if fallback == nil || !strings.EqualFold(fallback.Scheme, scheme) {
			return nil
		}
		rest := trimmed[len(scheme)+1:]
		if strings.HasPrefix(rest, "//") {
			return nil
		}
		if rest == "" {
			if isValidHTTPBaseURL(fallback) {
				return fallback
			}
			return nil
		}
		relRef, err := url.Parse(rest)
		if err != nil || relRef.Scheme != "" || relRef.Host != "" {
			return nil
		}
		resolved := fallback.ResolveReference(relRef)
		if !isValidHTTPBaseURL(resolved) || len(resolved.String()) > maxBaseHrefBytes {
			return nil
		}
		return resolved
	}

	if fallback == nil {
		return nil
	}
	resolved := fallback.ResolveReference(ref)
	if !isValidHTTPBaseURL(resolved) || len(resolved.String()) > maxBaseHrefBytes {
		return nil
	}
	return resolved
}

func isValidHTTPBaseURL(u *url.URL) bool {
	if u == nil || u.Opaque != "" {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return false
	}
	return u.Host != "" && u.Hostname() != ""
}
