package robots

import (
	"bytes"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	maxCrawlDelay = 24 * time.Hour
	maxRules      = 4096
	maxSitemaps   = 128
)

type rule struct {
	pattern string
	allow   bool
}

type group struct {
	agents     []string
	rules      []rule
	crawlDelay time.Duration
}

// Policy represents parsed RFC 9309 robots.txt rules effective for a specific
// crawler User-Agent on an origin.
type Policy struct {
	disallowAll bool
	rules       []rule
	crawlDelay  time.Duration
	sitemaps    []string
}

// DisallowAll returns a Policy that denies all paths.
func DisallowAll() *Policy {
	return &Policy{disallowAll: true}
}

// Allowed reports whether path (a request path with optional query string, or
// a full HTTP(S) URL) is permitted by this policy under RFC 9309 longest-match
// precedence with Allow winning ties over Disallow.
func (p *Policy) Allowed(path string) bool {
	if p == nil {
		return true
	}
	if p.disallowAll {
		return false
	}
	if len(p.rules) == 0 {
		return true
	}

	target := normalizeTargetPath(path)

	bestLen := -1
	bestAllow := true
	for _, r := range p.rules {
		if !matchPattern(r.pattern, target) {
			continue
		}
		n := len(r.pattern)
		if n > bestLen || (n == bestLen && r.allow && !bestAllow) {
			bestLen = n
			bestAllow = r.allow
		}
	}
	return bestAllow
}

// CrawlDelay returns the Crawl-delay duration specified for the matched
// User-Agent group, or 0 if unset.
func (p *Policy) CrawlDelay() time.Duration {
	if p == nil {
		return 0
	}
	return p.crawlDelay
}

// Sitemaps returns a copy of all Sitemap URLs declared in the robots.txt file.
func (p *Policy) Sitemaps() []string {
	if p == nil || len(p.sitemaps) == 0 {
		return nil
	}
	return slices.Clone(p.sitemaps)
}

// Parse parses a robots.txt document according to RFC 9309 for userAgent
// (exact/prefix case-insensitive matching falling back to "*").
func Parse(body []byte, userAgent string) *Policy {
	body = bytes.TrimPrefix(body, []byte{0xef, 0xbb, 0xbf})

	var groups []*group
	var cur *group
	seenRuleInGroup := false

	var sitemaps []string
	seenSitemap := make(map[string]struct{})

	for rest := string(body); len(rest) > 0; {
		rawLine, next, ok := nextLine(rest)
		if !ok {
			break
		}
		rest = next
		line := rawLine
		if idx := strings.IndexByte(line, '#'); idx >= 0 {
			line = line[:idx]
		}
		line = strings.Trim(line, " \t")
		if line == "" {
			continue
		}
		colon := strings.IndexByte(line, ':')
		if colon <= 0 {
			continue
		}

		field := strings.ToLower(strings.Trim(line[:colon], " \t"))
		value := strings.Trim(line[colon+1:], " \t")

		switch field {
		case "sitemap":
			if value != "" && len(sitemaps) < maxSitemaps {
				if _, dup := seenSitemap[value]; !dup {
					seenSitemap[value] = struct{}{}
					sitemaps = append(sitemaps, value)
				}
			}

		case "user-agent":
			if value == "" {
				continue
			}
			if cur == nil || seenRuleInGroup {
				cur = &group{}
				groups = append(groups, cur)
				seenRuleInGroup = false
			}
			cur.agents = append(cur.agents, strings.ToLower(value))

		case "allow":
			if cur == nil {
				continue
			}
			seenRuleInGroup = true
			if value == "" || len(cur.rules) >= maxRules {
				continue
			}
			cur.rules = append(cur.rules, rule{
				pattern: normalizePercent(value),
				allow:   true,
			})

		case "disallow":
			if cur == nil {
				continue
			}
			seenRuleInGroup = true
			if value == "" || len(cur.rules) >= maxRules {
				// Per RFC 9309 §2.2.2, empty Disallow matches nothing (allow all).
				continue
			}
			cur.rules = append(cur.rules, rule{
				pattern: normalizePercent(value),
				allow:   false,
			})

		case "crawl-delay":
			if cur == nil {
				continue
			}
			seenRuleInGroup = true
			if d, ok := parseCrawlDelay(value); ok && d > cur.crawlDelay {
				cur.crawlDelay = d
			}
		}
	}

	policy := &Policy{
		sitemaps: sitemaps,
	}
	if len(groups) == 0 {
		return policy
	}

	lowerUA := strings.ToLower(strings.TrimSpace(userAgent))
	bestSpecificLen := 0
	if lowerUA != "" {
		for _, g := range groups {
			for _, ag := range g.agents {
				if ag == "*" {
					continue
				}
				if strings.HasPrefix(lowerUA, ag) && len(ag) > bestSpecificLen {
					bestSpecificLen = len(ag)
				}
			}
		}
	}

	for _, g := range groups {
		matched := false
		if bestSpecificLen > 0 {
			for _, ag := range g.agents {
				if ag != "*" && len(ag) == bestSpecificLen && strings.HasPrefix(lowerUA, ag) {
					matched = true
					break
				}
			}
		} else {
			for _, ag := range g.agents {
				if ag == "*" {
					matched = true
					break
				}
			}
		}
		if !matched {
			continue
		}
		if rem := maxRules - len(policy.rules); rem > 0 {
			if len(g.rules) > rem {
				policy.rules = append(policy.rules, g.rules[:rem]...)
			} else {
				policy.rules = append(policy.rules, g.rules...)
			}
		}
		if g.crawlDelay > policy.crawlDelay {
			policy.crawlDelay = g.crawlDelay
		}
	}

	return policy
}

func nextLine(s string) (line, rest string, ok bool) {
	if len(s) == 0 {
		return "", "", false
	}
	for i := 0; i < len(s); i++ {
		if s[i] == '\n' {
			return s[:i], s[i+1:], true
		}
		if s[i] == '\r' {
			if i+1 < len(s) && s[i+1] == '\n' {
				return s[:i], s[i+2:], true
			}
			return s[:i], s[i+1:], true
		}
	}
	return s, "", true
}

func parseCrawlDelay(raw string) (time.Duration, bool) {
	if raw == "" {
		return 0, false
	}
	secs, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(secs) || math.IsInf(secs, 0) || secs <= 0 {
		return 0, false
	}
	if secs >= maxCrawlDelay.Seconds() {
		return maxCrawlDelay, true
	}
	return time.Duration(secs * float64(time.Second)), true
}

func normalizeTargetPath(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "/"
	}
	if strings.Contains(s, "://") {
		if u, err := url.Parse(s); err == nil && u != nil && u.Scheme != "" {
			s = u.RequestURI()
		}
	}
	if idx := strings.IndexByte(s, '#'); idx >= 0 {
		s = s[:idx]
	}
	if s == "" {
		return "/"
	}
	if s[0] != '/' {
		s = "/" + s
	}
	return normalizePercent(s)
}

// normalizePercent normalizes RFC 3986 percent-encoding per RFC 9309 §2.2.2:
// unreserved characters are decoded while reserved/non-ASCII escapes have
// their hex digits uppercased.
func normalizePercent(s string) string {
	if !strings.ContainsRune(s, '%') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) {
			hi, ok1 := fromHex(s[i+1])
			lo, ok2 := fromHex(s[i+2])
			if ok1 && ok2 {
				ch := (hi << 4) | lo
				if isRFC3986Unreserved(ch) {
					b.WriteByte(ch)
				} else {
					const hexDigits = "0123456789ABCDEF"
					b.WriteByte('%')
					b.WriteByte(hexDigits[hi])
					b.WriteByte(hexDigits[lo])
				}
				i += 2
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func fromHex(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}

func isRFC3986Unreserved(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '-' || c == '.' || c == '_' || c == '~'
}

// matchPattern matches path against an RFC 9309 pattern supporting "*"
// wildcards and trailing "$" end-of-path anchors in O(N) time and O(1) memory.
func matchPattern(pattern, path string) bool {
	if pattern == "" {
		return false
	}
	anchored := false
	if strings.HasSuffix(pattern, "$") {
		anchored = true
		pattern = pattern[:len(pattern)-1]
	}

	pi, ti := 0, 0
	starP, starT := -1, -1

	for ti < len(path) {
		if pi < len(pattern) && pattern[pi] == '*' {
			for pi < len(pattern) && pattern[pi] == '*' {
				pi++
			}
			if !anchored && pi == len(pattern) {
				return true
			}
			starP = pi
			starT = ti
		} else if pi < len(pattern) && pattern[pi] == path[ti] {
			pi++
			ti++
		} else if !anchored && pi == len(pattern) {
			return true
		} else if starP != -1 {
			starT++
			ti = starT
			pi = starP
		} else {
			return false
		}
	}

	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}
	return pi == len(pattern)
}
