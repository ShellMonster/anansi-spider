package anansi

import (
	"net/url"
	"slices"
	"strings"
)

type urlPrefixRuleEntry struct {
	host       string // lowercased exact host or wildcard suffix (without "*.")
	wildcard   bool
	pathPrefix string // always starts with "/"
	rule       RateRule
}

type wildcardDomainRuleEntry struct {
	suffix string // lowercased suffix without leading "*."
	rule   RateRule
}

type policySnapshot struct {
	hasDefault       bool
	defaultRule      RateRule
	hasGlobal        bool
	globalRule       RateRule
	hasTargetIP      bool
	targetIPRule     RateRule
	hasAccountDomain bool
	accountDomain    RateRule
	hasEgressIP      bool
	egressIPRule     RateRule
	hasEgressDomain  bool
	egressDomain     RateRule

	exactDomains    map[string]RateRule
	wildcardDomains []wildcardDomainRuleEntry // sorted by len(suffix) DESC
	exactPrefixes   map[string][]urlPrefixRuleEntry
	wildcardPrefix  []urlPrefixRuleEntry // sorted by len(host) DESC, len(pathPrefix) DESC
}

func newEmptyPolicySnapshot() *policySnapshot {
	return &policySnapshot{
		exactDomains:  make(map[string]RateRule),
		exactPrefixes: make(map[string][]urlPrefixRuleEntry),
	}
}

func (s *policySnapshot) clone() *policySnapshot {
	cp := *s
	cp.exactDomains = make(map[string]RateRule, len(s.exactDomains))
	for k, v := range s.exactDomains {
		cp.exactDomains[k] = v
	}
	cp.wildcardDomains = slices.Clone(s.wildcardDomains)
	cp.exactPrefixes = make(map[string][]urlPrefixRuleEntry, len(s.exactPrefixes))
	for k, v := range s.exactPrefixes {
		cp.exactPrefixes[k] = slices.Clone(v)
	}
	cp.wildcardPrefix = slices.Clone(s.wildcardPrefix)
	return &cp
}

// PolicyBuilder constructs or mutates a policy snapshot for atomic hot-swap via
// PolicyRegistry.UpdateRules.
type PolicyBuilder struct {
	snap *policySnapshot
}

// DefaultRule configures the fallback domain RateRule when no exact or wildcard
// rule matches.
func (b *PolicyBuilder) DefaultRule(rule RateRule) *PolicyBuilder {
	b.snap.hasDefault = true
	b.snap.defaultRule = rule
	return b
}

// GlobalRule configures an optional ScopeGlobal RateRule applied to all requests.
func (b *PolicyBuilder) GlobalRule(rule RateRule) *PolicyBuilder {
	b.snap.hasGlobal = true
	b.snap.globalRule = rule
	return b
}

// TargetIPRule configures a ScopeTargetIP RateRule applied when target IP
// resolution is active.
func (b *PolicyBuilder) TargetIPRule(rule RateRule) *PolicyBuilder {
	b.snap.hasTargetIP = true
	b.snap.targetIPRule = rule
	return b
}

// AccountDomainRule configures a ScopeAccountDomain RateRule applied per
// (accountID, host) pair when an AccountPool lease is active on the request.
func (b *PolicyBuilder) AccountDomainRule(rule RateRule) *PolicyBuilder {
	b.snap.hasAccountDomain = true
	b.snap.accountDomain = rule
	return b
}

// EgressIPRule configures a ScopeEgressIP RateRule applied per selected proxy.
func (b *PolicyBuilder) EgressIPRule(rule RateRule) *PolicyBuilder {
	b.snap.hasEgressIP = true
	b.snap.egressIPRule = rule
	return b
}

// EgressDomainRule configures a ScopeEgressDomain RateRule applied per (proxy, host) pair.
func (b *PolicyBuilder) EgressDomainRule(rule RateRule) *PolicyBuilder {
	b.snap.hasEgressDomain = true
	b.snap.egressDomain = rule
	return b
}

// DomainRule registers a RateRule for an exact host (e.g. "api.example.com") or
// wildcard domain (e.g. "*.example.com").
func (b *PolicyBuilder) DomainRule(pattern string, rule RateRule) *PolicyBuilder {
	p := canonicalHost(pattern)
	if p == "" {
		return b
	}
	if strings.HasPrefix(p, "*.") {
		suffix := strings.TrimPrefix(p, "*.")
		if suffix == "" {
			return b
		}
		replaced := false
		for i := range b.snap.wildcardDomains {
			if b.snap.wildcardDomains[i].suffix == suffix {
				b.snap.wildcardDomains[i].rule = rule
				replaced = true
				break
			}
		}
		if !replaced {
			b.snap.wildcardDomains = append(b.snap.wildcardDomains, wildcardDomainRuleEntry{
				suffix: suffix,
				rule:   rule,
			})
			slices.SortFunc(b.snap.wildcardDomains, func(a, b wildcardDomainRuleEntry) int {
				if len(a.suffix) != len(b.suffix) {
					return len(b.suffix) - len(a.suffix)
				}
				return strings.Compare(a.suffix, b.suffix)
			})
		}
		return b
	}
	b.snap.exactDomains[p] = rule
	return b
}

// URLPrefixRule registers a RateRule for a host + path prefix such as
// "example.com/api/v1", "https://example.com/api/v1", or "*.example.com/api".
func (b *PolicyBuilder) URLPrefixRule(prefix string, rule RateRule) *PolicyBuilder {
	host, pathPrefix, ok := parsePrefixPattern(prefix)
	if !ok {
		return b
	}
	if strings.HasPrefix(host, "*.") {
		suffix := strings.TrimPrefix(host, "*.")
		if suffix == "" {
			return b
		}
		replaced := false
		for i := range b.snap.wildcardPrefix {
			if b.snap.wildcardPrefix[i].host == suffix && b.snap.wildcardPrefix[i].pathPrefix == pathPrefix {
				b.snap.wildcardPrefix[i].rule = rule
				replaced = true
				break
			}
		}
		if !replaced {
			b.snap.wildcardPrefix = append(b.snap.wildcardPrefix, urlPrefixRuleEntry{
				host:       suffix,
				wildcard:   true,
				pathPrefix: pathPrefix,
				rule:       rule,
			})
			slices.SortFunc(b.snap.wildcardPrefix, func(a, b urlPrefixRuleEntry) int {
				if len(a.host) != len(b.host) {
					return len(b.host) - len(a.host)
				}
				if len(a.pathPrefix) != len(b.pathPrefix) {
					return len(b.pathPrefix) - len(a.pathPrefix)
				}
				return strings.Compare(a.pathPrefix, b.pathPrefix)
			})
		}
		return b
	}

	list := b.snap.exactPrefixes[host]
	replaced := false
	for i := range list {
		if list[i].pathPrefix == pathPrefix {
			list[i].rule = rule
			replaced = true
			break
		}
	}
	if !replaced {
		list = append(list, urlPrefixRuleEntry{
			host:       host,
			pathPrefix: pathPrefix,
			rule:       rule,
		})
		slices.SortFunc(list, func(a, b urlPrefixRuleEntry) int {
			if len(a.pathPrefix) != len(b.pathPrefix) {
				return len(b.pathPrefix) - len(a.pathPrefix)
			}
			return strings.Compare(a.pathPrefix, b.pathPrefix)
		})
	}
	b.snap.exactPrefixes[host] = list
	return b
}

func parsePrefixPattern(pattern string) (host, pathPrefix string, ok bool) {
	p := strings.TrimSpace(pattern)
	if p == "" {
		return "", "", false
	}
	if strings.Contains(p, "://") {
		u, err := url.Parse(p)
		if err != nil {
			return "", "", false
		}
		host = canonicalHost(u.Hostname())
		if host == "" {
			return "", "", false
		}
		pathPrefix = u.Path
		if pathPrefix == "" {
			pathPrefix = "/"
		}
		return host, pathPrefix, true
	}

	if idx := strings.IndexByte(p, '/'); idx >= 0 {
		host = canonicalHost(p[:idx])
		pathPrefix = p[idx:]
	} else {
		host = canonicalHost(p)
		pathPrefix = "/"
	}
	if host == "" {
		return "", "", false
	}
	return host, pathPrefix, true
}
