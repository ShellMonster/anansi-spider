package anansi

import (
	"errors"
	"reflect"
	"strings"
)

const defaultDeadLetterMaxSize = 10000

// PolicyRule describes a declarative rate-limiting rule applied via
// WithRateLimit to configure a PolicyRegistry automatically.
//
// Matching rules:
//   - Non-empty Pattern:
//     - "*" maps to PolicyRegistry.DefaultRule(Rule).
//     - Patterns containing "/" (e.g. "api.example.com/v1" or
//       "https://api.example.com/v1") map to PolicyRegistry.URLPrefixRule.
//     - All other patterns (e.g. "example.com" or "*.example.com") map to
//       PolicyRegistry.DomainRule.
//   - Empty Pattern:
//     - ScopeGlobal maps to PolicyRegistry.GlobalRule(Rule).
//     - ScopeDomain maps to PolicyRegistry.DefaultRule(Rule).
//     - ScopeTargetIP maps to PolicyRegistry.TargetIPRule(Rule).
//     - ScopeAccountDomain maps to PolicyRegistry.AccountDomainRule(Rule).
//     - ScopeEgressIP maps to PolicyRegistry.EgressIPRule(Rule).
//     - ScopeEgressDomain maps to PolicyRegistry.EgressDomainRule(Rule).
type PolicyRule struct {
	Scope   RateScope
	Pattern string
	Rule    RateRule
}

// DefaultPolicyRule creates a fallback domain PolicyRule applied when no exact
// or wildcard domain rule matches.
func DefaultPolicyRule(rule RateRule) PolicyRule {
	return PolicyRule{Scope: ScopeDomain, Pattern: "*", Rule: rule}
}

// GlobalPolicyRule creates a ScopeGlobal PolicyRule applied to all requests.
func GlobalPolicyRule(rule RateRule) PolicyRule {
	return PolicyRule{Scope: ScopeGlobal, Rule: rule}
}

// DomainPolicyRule creates a PolicyRule for an exact host (e.g.
// "api.example.com") or wildcard domain (e.g. "*.example.com").
func DomainPolicyRule(pattern string, rule RateRule) PolicyRule {
	return PolicyRule{Scope: ScopeDomain, Pattern: pattern, Rule: rule}
}

// URLPrefixPolicyRule creates a PolicyRule for a host + path prefix (e.g.
// "api.example.com/v1" or "https://api.example.com/v1").
func URLPrefixPolicyRule(prefix string, rule RateRule) PolicyRule {
	return PolicyRule{Scope: ScopeDomain, Pattern: prefix, Rule: rule}
}

// TargetIPPolicyRule creates a ScopeTargetIP PolicyRule applied per resolved
// target IP address.
func TargetIPPolicyRule(rule RateRule) PolicyRule {
	return PolicyRule{Scope: ScopeTargetIP, Rule: rule}
}

// AccountDomainPolicyRule creates a ScopeAccountDomain PolicyRule applied per
// (accountID, host) pair when an AccountPool is configured.
func AccountDomainPolicyRule(rule RateRule) PolicyRule {
	return PolicyRule{Scope: ScopeAccountDomain, Rule: rule}
}

// EgressIPPolicyRule creates a ScopeEgressIP PolicyRule applied per proxy.
func EgressIPPolicyRule(rule RateRule) PolicyRule {
	return PolicyRule{Scope: ScopeEgressIP, Rule: rule}
}

// EgressDomainPolicyRule creates a ScopeEgressDomain PolicyRule applied per
// (proxy, host) pair.
func EgressDomainPolicyRule(rule RateRule) PolicyRule {
	return PolicyRule{Scope: ScopeEgressDomain, Rule: rule}
}

func applyPolicyRules(reg *PolicyRegistry, rules []PolicyRule) {
	for _, r := range rules {
		pattern := strings.TrimSpace(r.Pattern)
		if pattern != "" {
			switch {
			case pattern == "*":
				reg.DefaultRule(r.Rule)
			case strings.Contains(pattern, "/"):
				reg.URLPrefixRule(pattern, r.Rule)
			default:
				reg.DomainRule(pattern, r.Rule)
			}
			continue
		}

		switch r.Scope {
		case ScopeGlobal:
			reg.GlobalRule(r.Rule)
		case ScopeDomain:
			reg.DefaultRule(r.Rule)
		case ScopeTargetIP:
			reg.TargetIPRule(r.Rule)
		case ScopeAccountDomain:
			reg.AccountDomainRule(r.Rule)
		case ScopeEgressIP:
			reg.EgressIPRule(r.Rule)
		case ScopeEgressDomain:
			reg.EgressDomainRule(r.Rule)
		}
	}
}

// defaultSchemaItemBatchBuilder delegates columnar extraction to
// BuildItemBatchAny in pipeline.go (backed by internal/schema's compiled
// sync.Map extractor). When items of the same concrete Go type declare distinct
// dynamic TableName() values, it splits them by table name while preserving
// encounter order.
func defaultSchemaItemBatchBuilder(op WriteOp, items []any, updateCols []string) ([]*ItemBatch, error) {
	if len(items) == 0 {
		return nil, nil
	}

	for _, item := range items {
		if item == nil {
			return nil, errors.New("anansi: cannot emit nil item")
		}
		if rv := reflect.ValueOf(item); rv.Kind() == reflect.Pointer && rv.IsNil() {
			return nil, errors.New("anansi: cannot emit nil pointer item")
		}
	}

	var firstTable string
	splitNeeded := false
	if tn0, ok := items[0].(TableNamer); ok {
		firstTable = tn0.TableName()
		for i := 1; i < len(items); i++ {
			if tni, ok := items[i].(TableNamer); ok && tni.TableName() != firstTable {
				splitNeeded = true
				break
			}
		}
	}

	if !splitNeeded {
		batch, err := BuildItemBatchAny(op, items, updateCols...)
		if err != nil {
			return nil, err
		}
		return []*ItemBatch{batch}, nil
	}

	var order []string
	grouped := make(map[string][]any)
	for _, item := range items {
		tbl := firstTable
		if tn, ok := item.(TableNamer); ok {
			tbl = tn.TableName()
		}
		if _, exists := grouped[tbl]; !exists {
			order = append(order, tbl)
		}
		grouped[tbl] = append(grouped[tbl], item)
	}

	out := make([]*ItemBatch, 0, len(order))
	for _, tbl := range order {
		batch, err := BuildItemBatchAny(op, grouped[tbl], updateCols...)
		if err != nil {
			return nil, err
		}
		out = append(out, batch)
	}
	return out, nil
}

// NewAirSpider constructs a zero-config single-machine Engine bound to spider
// with MemoryFrontier, HTTPDownloader, compiled internal/schema BuildItemBatch,
// MemoryDeadLetterSink, ConsolePipeline (when no Pipeline is supplied), and
// automatic EgressPlanner wiring whenever rate limits or proxies are enabled.
//
// Cross-Ack historical deduplication is off by default and must be opted into
// explicitly via WithMemoryDedup(), WithMemoryBloomDedup(...), or
// WithFilter(...).
//
// Call eng.Start(ctx) (or eng.Run(ctx, spider)) to execute the crawl and
// defer eng.Close() to release owned default components.
func NewAirSpider(spider Spider, opts ...Option) (*Engine, error) {
	if spider == nil {
		return nil, errors.New("anansi: spider must not be nil")
	}

	allOpts := make([]Option, 0, len(opts)+1)
	allOpts = append(allOpts, func(c *engineConfig) {
		c.spider = spider
	})
	allOpts = append(allOpts, opts...)

	eng := NewEngine(allOpts...)
	if eng.initErr != nil {
		_ = eng.Close()
		return nil, eng.initErr
	}
	return eng, nil
}
