package redis

import (
	"github.com/ShellMonster/anansi-spider/anansi"
)

// canonicalizeConstraints sorts by (Scope, Key) and merges duplicate constraints
// keeping the strictest rule via root anansi SSOT helpers.
func canonicalizeConstraints(constraints []anansi.RateConstraint) []anansi.RateConstraint {
	out := make([]anansi.RateConstraint, len(constraints))
	copy(out, constraints)
	if len(out) <= 1 {
		return out
	}
	for i := 1; i < len(out); i++ {
		cur := out[i]
		j := i - 1
		for j >= 0 && anansi.CompareRateConstraint(cur, out[j]) < 0 {
			out[j+1] = out[j]
			j--
		}
		out[j+1] = cur
	}
	dedup := out[:1]
	for i := 1; i < len(out); i++ {
		last := &dedup[len(dedup)-1]
		if out[i].Scope == last.Scope && out[i].Key == last.Key {
			last.Rule = anansi.StricterRateRule(last.Rule, out[i].Rule)
			continue
		}
		dedup = append(dedup, out[i])
	}
	return dedup
}
