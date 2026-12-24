package anansi

import (
	"container/list"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"sync"
)

// AcceptCHCache records HTTPS-only per-origin Accept-CH opt-in directives in a
// bounded LRU cache and replays ONLY opted-in high-entropy Client Hints in
// canonical Chrome order.
type AcceptCHCache struct {
	maxOrigins int

	mu      sync.Mutex
	entries map[string]*acceptCHEntry
	lru     *list.List
}

type acceptCHEntry struct {
	origin   string
	wildcard bool
	hints    map[string]struct{} // canonical header names
	elem     *list.Element
}

// NewAcceptCHCache creates a bounded HTTPS-only Accept-CH origin cache.
func NewAcceptCHCache(maxOrigins ...int) *AcceptCHCache {
	limit := defaultAcceptCHMaxOrigins
	if len(maxOrigins) > 0 && maxOrigins[0] > 0 {
		limit = maxOrigins[0]
	}
	return &AcceptCHCache{
		maxOrigins: limit,
		entries:    make(map[string]*acceptCHEntry),
		lru:        list.New(),
	}
}

// Record parses Accept-CH response headers for an HTTPS origin. Non-HTTPS URLs
// are strictly ignored per the Client Hints secure-context specification.
func (c *AcceptCHCache) Record(rawURL string, headers http.Header) {
	if c == nil || headers == nil {
		return
	}
	origin, ok := httpsOrigin(rawURL)
	if !ok {
		return
	}
	vals := headers.Values("Accept-CH")
	if len(vals) == 0 {
		return
	}

	wildcard := false
	hints := make(map[string]struct{})
	for _, raw := range vals {
		for token := range strings.SplitSeq(raw, ",") {
			tok := strings.TrimSpace(token)
			tok = strings.Trim(tok, `"`)
			if tok == "" {
				continue
			}
			if tok == "*" {
				wildcard = true
				continue
			}
			if canon, exists := canonicalHintName[strings.ToLower(tok)]; exists {
				hints[canon] = struct{}{}
			}
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if existing, exists := c.entries[origin]; exists {
		existing.wildcard = wildcard
		existing.hints = hints
		c.lru.MoveToFront(existing.elem)
		return
	}

	ent := &acceptCHEntry{
		origin:   origin,
		wildcard: wildcard,
		hints:    hints,
	}
	ent.elem = c.lru.PushFront(ent)
	c.entries[origin] = ent

	for len(c.entries) > c.maxOrigins {
		back := c.lru.Back()
		if back == nil {
			break
		}
		evicted := back.Value.(*acceptCHEntry)
		c.lru.Remove(back)
		delete(c.entries, evicted.origin)
	}
}

// HintsFor returns the opted-in high-entropy Client Hints for rawURL and
// profile in canonical Chrome order. Non-HTTPS URLs always return nil.
func (c *AcceptCHCache) HintsFor(rawURL string, profile *BrowserProfile) []HintHeader {
	if c == nil || profile == nil || len(profile.HighEntropyHints) == 0 {
		return nil
	}
	origin, ok := httpsOrigin(rawURL)
	if !ok {
		return nil
	}

	c.mu.Lock()
	ent, exists := c.entries[origin]
	if !exists {
		c.mu.Unlock()
		return nil
	}
	c.lru.MoveToFront(ent.elem)
	wildcard := ent.wildcard
	var allowed map[string]struct{}
	if !wildcard {
		allowed = maps.Clone(ent.hints)
	}
	c.mu.Unlock()

	var out []HintHeader
	for _, name := range canonicalHighEntropyHintOrder {
		if !wildcard {
			if _, ok := allowed[name]; !ok {
				continue
			}
		}
		val, has := lookupHeaderCaseInsensitive(profile.HighEntropyHints, name)
		if !has {
			continue
		}
		out = append(out, HintHeader{Name: name, Value: val})
	}
	return out
}

func lookupHeaderCaseInsensitive(m map[string]string, target string) (string, bool) {
	if v, ok := m[target]; ok {
		return v, true
	}
	for k, v := range m {
		if strings.EqualFold(k, target) {
			return v, true
		}
	}
	return "", false
}

func httpsOrigin(rawURL string) (string, bool) {
	u, err := url.Parse(rawURL)
	if err != nil || !strings.EqualFold(u.Scheme, "https") {
		return "", false
	}
	host := canonicalHost(u.Hostname())
	if host == "" {
		return "", false
	}
	port := u.Port()
	if port == "443" {
		port = ""
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	if port != "" {
		return "https://" + host + ":" + port, true
	}
	return "https://" + host, true
}

// CanonicalOrigin normalizes an HTTP or HTTPS URL to its canonical
// "scheme://host[:port]" origin string (lowercase scheme/host, trailing FQDN
// dots stripped, IPv6 bracketed, default ports :80/:443 omitted). Returns
// ("", false) for invalid or non-HTTP(S) URLs.
func CanonicalOrigin(rawURL string) (string, bool) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", false
	}
	host := CanonicalHost(u.Hostname())
	if host == "" {
		return "", false
	}
	port := u.Port()
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		port = ""
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	if port != "" {
		return scheme + "://" + host + ":" + port, true
	}
	return scheme + "://" + host, true
}
