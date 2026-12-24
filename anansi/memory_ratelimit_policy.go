package anansi

import (
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
)

// PolicyRegistry implements PolicyProvider with lock-free atomic.Pointer reads
// and atomic hot-swappable rule updates.
//
// Matching precedence:
//  1. Exact host + longest matching URLPrefixRule
//  2. Exact host DomainRule
//  3. Wildcard host (*.example.com) + longest matching URLPrefixRule
//  4. Most-specific wildcard DomainRule (*.example.com)
//  5. DefaultRule
type PolicyRegistry struct {
	writeMu sync.Mutex
	snap    atomic.Pointer[policySnapshot]
}

var _ PolicyProvider = (*PolicyRegistry)(nil)

// NewPolicyRegistry creates an empty hot-swappable PolicyRegistry.
func NewPolicyRegistry() *PolicyRegistry {
	reg := &PolicyRegistry{}
	reg.snap.Store(newEmptyPolicySnapshot())
	return reg
}

// UpdateRules atomically replaces the active rule snapshot using a fresh builder.
func (p *PolicyRegistry) UpdateRules(fn func(*PolicyBuilder)) {
	if fn == nil {
		return
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	b := &PolicyBuilder{snap: newEmptyPolicySnapshot()}
	fn(b)
	p.snap.Store(b.snap)
}

func (p *PolicyRegistry) mutate(fn func(*PolicyBuilder)) *PolicyRegistry {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	next := p.snap.Load().clone()
	fn(&PolicyBuilder{snap: next})
	p.snap.Store(next)
	return p
}

// DefaultRule sets the fallback domain RateRule and returns the registry for chaining.
func (p *PolicyRegistry) DefaultRule(rule RateRule) *PolicyRegistry {
	return p.mutate(func(b *PolicyBuilder) { b.DefaultRule(rule) })
}

// GlobalRule sets the ScopeGlobal RateRule and returns the registry for chaining.
func (p *PolicyRegistry) GlobalRule(rule RateRule) *PolicyRegistry {
	return p.mutate(func(b *PolicyBuilder) { b.GlobalRule(rule) })
}

// DomainRule registers an exact or wildcard (*.example.com) domain rule and
// returns the registry for chaining.
func (p *PolicyRegistry) DomainRule(pattern string, rule RateRule) *PolicyRegistry {
	return p.mutate(func(b *PolicyBuilder) { b.DomainRule(pattern, rule) })
}

// URLPrefixRule registers a host+pathPrefix rule and returns the registry for chaining.
func (p *PolicyRegistry) URLPrefixRule(prefix string, rule RateRule) *PolicyRegistry {
	return p.mutate(func(b *PolicyBuilder) { b.URLPrefixRule(prefix, rule) })
}

// TargetIPRule sets the ScopeTargetIP RateRule and returns the registry for chaining.
func (p *PolicyRegistry) TargetIPRule(rule RateRule) *PolicyRegistry {
	return p.mutate(func(b *PolicyBuilder) { b.TargetIPRule(rule) })
}

// AccountDomainRule sets the ScopeAccountDomain RateRule and returns the registry for chaining.
func (p *PolicyRegistry) AccountDomainRule(rule RateRule) *PolicyRegistry {
	return p.mutate(func(b *PolicyBuilder) { b.AccountDomainRule(rule) })
}

// EgressIPRule sets the ScopeEgressIP RateRule and returns the registry for chaining.
func (p *PolicyRegistry) EgressIPRule(rule RateRule) *PolicyRegistry {
	return p.mutate(func(b *PolicyBuilder) { b.EgressIPRule(rule) })
}

// EgressDomainRule sets the ScopeEgressDomain RateRule and returns the registry for chaining.
func (p *PolicyRegistry) EgressDomainRule(rule RateRule) *PolicyRegistry {
	return p.mutate(func(b *PolicyBuilder) { b.EgressDomainRule(rule) })
}

// NeedsTargetIP reports whether the active snapshot contains a ScopeTargetIP rule.
func (p *PolicyRegistry) NeedsTargetIP() bool {
	return p.snap.Load().hasTargetIP
}

// ResolveBucket returns the Mercator bucket key for req. Explicit Request.BucketKey
// takes precedence; otherwise host (or host+pathPrefix when a URLPrefixRule matches)
// is used.
func (p *PolicyRegistry) ResolveBucket(req *Request) string {
	if req == nil {
		return "default"
	}
	if req.BucketKey != "" {
		return req.BucketKey
	}
	host, path := extractHostPath(req.URL)
	if host == "" {
		return "default"
	}
	snap := p.snap.Load()
	_, key, ok := snap.matchDomainRule(host, path)
	if ok && key != "" {
		return key
	}
	return host
}

// ResolveConstraints resolves ordered RateConstraints for req, proxy, and targetIP
// using a lock-free atomic snapshot read.
func (p *PolicyRegistry) ResolveConstraints(req *Request, proxy *ProxyEndpoint, targetIP string) []RateConstraint {
	snap := p.snap.Load()
	var constraints []RateConstraint

	if snap.hasGlobal && ruleActive(snap.globalRule) {
		constraints = append(constraints, RateConstraint{
			Scope: ScopeGlobal,
			Key:   "global",
			Rule:  snap.globalRule,
		})
	}

	var host, path string
	if req != nil {
		host, path = extractHostPath(req.URL)
	}
	if host == "" {
		host = "default"
	}

	if rule, key, ok := snap.matchDomainRule(host, path); ok && ruleActive(rule) {
		constraints = append(constraints, RateConstraint{
			Scope: ScopeDomain,
			Key:   key,
			Rule:  rule,
		})
	}

	if targetIP != "" && snap.hasTargetIP && ruleActive(snap.targetIPRule) {
		constraints = append(constraints, RateConstraint{
			Scope: ScopeTargetIP,
			Key:   targetIP,
			Rule:  snap.targetIPRule,
		})
	}

	if snap.hasAccountDomain && ruleActive(snap.accountDomain) {
		if accountID := RequestAccountID(req); accountID != "" {
			constraints = append(constraints, RateConstraint{
				Scope: ScopeAccountDomain,
				Key:   accountID + "@" + host,
				Rule:  snap.accountDomain,
			})
		}
	}

	if proxy != nil {
		proxyKey := proxy.ID
		if proxyKey == "" {
			proxyKey = DeriveProxyID(proxy.URL)
		}
		if proxyKey != "" {
			if snap.hasEgressIP && ruleActive(snap.egressIPRule) {
				constraints = append(constraints, RateConstraint{
					Scope: ScopeEgressIP,
					Key:   proxyKey,
					Rule:  snap.egressIPRule,
				})
			}
			if snap.hasEgressDomain && ruleActive(snap.egressDomain) {
				constraints = append(constraints, RateConstraint{
					Scope: ScopeEgressDomain,
					Key:   proxyKey + "@" + host,
					Rule:  snap.egressDomain,
				})
			}
		}
	}

	return constraints
}

func (s *policySnapshot) matchDomainRule(host, path string) (rule RateRule, key string, ok bool) {
	// 1. Exact host + longest matching URLPrefixRule.
	if list := s.exactPrefixes[host]; len(list) > 0 {
		for _, entry := range list {
			if strings.HasPrefix(path, entry.pathPrefix) {
				return entry.rule, host + entry.pathPrefix, true
			}
		}
	}

	// 2. Exact host DomainRule.
	if r, exists := s.exactDomains[host]; exists {
		return r, host, true
	}

	// 3. Wildcard host + longest matching URLPrefixRule.
	for _, entry := range s.wildcardPrefix {
		if matchWildcardHost(host, entry.host) && strings.HasPrefix(path, entry.pathPrefix) {
			return entry.rule, host + entry.pathPrefix, true
		}
	}

	// 4. Most-specific wildcard DomainRule (*.example.com).
	for _, entry := range s.wildcardDomains {
		if matchWildcardHost(host, entry.suffix) {
			return entry.rule, host, true
		}
	}

	// 5. DefaultRule.
	if s.hasDefault {
		return s.defaultRule, host, true
	}

	return RateRule{}, "", false
}

func matchWildcardHost(host, suffix string) bool {
	if len(host) <= len(suffix)+1 {
		return false
	}
	return strings.HasSuffix(host, suffix) && host[len(host)-len(suffix)-1] == '.'
}

func ruleActive(r RateRule) bool {
	return r.Rate > 0 || r.MaxConcurrency > 0 || r.MinInterval > 0 || r.MaxInterval > 0
}

func extractHostPath(rawURL string) (host, path string) {
	if rawURL == "" {
		return "", "/"
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", "/"
	}
	host = canonicalHost(u.Hostname())
	path = u.Path
	if path == "" {
		path = "/"
	}
	return host, path
}
