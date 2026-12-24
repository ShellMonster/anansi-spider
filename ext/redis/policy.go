package redis

import (
	"context"
	json "encoding/json/v2"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	goredis "github.com/redis/go-redis/v9"
)

const (
	policyFieldDefault = "default"
	policyPrefixURL    = "prefix:"

	defaultPolicyReloadTimeout = 5 * time.Second
)

var (
	policyFieldGlobal        = anansi.ScopeGlobal.String()
	policyFieldTargetIP      = anansi.ScopeTargetIP.String()
	policyFieldAccountDomain = anansi.ScopeAccountDomain.String()
	policyFieldEgressIP      = anansi.ScopeEgressIP.String()
	policyFieldEgressDomain  = anansi.ScopeEgressDomain.String()
	policyPrefixDomain       = anansi.ScopeDomain.String() + ":"
)

// PolicyProviderConfig configures RedisPolicyProvider.
type PolicyProviderConfig struct {
	Client          goredis.UniversalClient
	Spider          string
	RulesKey        string // optional override; defaults to {anansi:<spider>:policy}:rules
	Channel         string // optional override; defaults to {anansi:<spider>:policy}:reload
	DisablePubSub   bool   // when true, skips background Pub/Sub subscriber (manual Reload only)
	Fallback        func(*anansi.PolicyBuilder)
	OnReloadError   func(error)
	PollInterval    time.Duration // optional periodic fallback poll when > 0
}

// RedisPolicyProvider reads rate-limit rule snapshots from a Redis Hash and
// subscribes to a Redis Pub/Sub channel for hot-reload into a lock-free
// atomic.Pointer[anansi.PolicyRegistry] (ADR-03).
type RedisPolicyProvider struct {
	client        goredis.UniversalClient
	rulesKey      string
	channel       string
	fallback      func(*anansi.PolicyBuilder)
	onReloadError func(error)
	pollInterval  time.Duration

	registry atomic.Pointer[anansi.PolicyRegistry]

	stopOnce sync.Once
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

var _ anansi.PolicyProvider = (*RedisPolicyProvider)(nil)

// NewRedisPolicyProvider constructs a RedisPolicyProvider, performs an initial
// rule load from Redis, and starts background Pub/Sub hot-reload listening
// unless cfg.DisablePubSub is set.
func NewRedisPolicyProvider(ctx context.Context, cfg PolicyProviderConfig) (*RedisPolicyProvider, error) {
	if cfg.Client == nil {
		return nil, ErrNilClient
	}
	tag := featureTag(cfg.Spider, "policy")
	rulesKey := cfg.RulesKey
	if rulesKey == "" {
		rulesKey = tag + ":rules"
	}
	channel := cfg.Channel
	if channel == "" {
		channel = tag + ":reload"
	}

	p := &RedisPolicyProvider{
		client:        cfg.Client,
		rulesKey:      rulesKey,
		channel:       channel,
		fallback:      cfg.Fallback,
		onReloadError: cfg.OnReloadError,
		pollInterval:  cfg.PollInterval,
	}
	p.registry.Store(anansi.NewPolicyRegistry())

	if err := p.Reload(ctx); err != nil {
		return nil, err
	}

	if !cfg.DisablePubSub || cfg.PollInterval > 0 {
		subCtx, cancel := context.WithCancel(context.Background())
		p.cancel = cancel

		if !cfg.DisablePubSub {
			pubsub := p.client.Subscribe(subCtx, p.channel)
			// Ensure subscription is active before returning so immediate publishes are received.
			if _, err := pubsub.Receive(ctx); err != nil {
				_ = pubsub.Close()
				cancel()
				return nil, fmt.Errorf("anansi/redis: subscribe policy channel %q: %w", p.channel, err)
			}
			p.wg.Add(1)
			go p.watchPubSub(subCtx, pubsub)
		}

		if cfg.PollInterval > 0 {
			p.wg.Add(1)
			go p.pollLoop(subCtx)
		}
	}

	return p, nil
}

// RulesKey returns the Redis Hash key storing serialized rate rules.
func (p *RedisPolicyProvider) RulesKey() string { return p.rulesKey }

// Channel returns the Redis Pub/Sub channel name for reload notifications.
func (p *RedisPolicyProvider) Channel() string { return p.channel }

// ResolveBucket delegates lock-free to the current atomic PolicyRegistry snapshot.
func (p *RedisPolicyProvider) ResolveBucket(req *anansi.Request) string {
	return p.registry.Load().ResolveBucket(req)
}

// ResolveConstraints delegates lock-free to the current atomic PolicyRegistry snapshot.
func (p *RedisPolicyProvider) ResolveConstraints(req *anansi.Request, proxy *anansi.ProxyEndpoint, targetIP string) []anansi.RateConstraint {
	return p.registry.Load().ResolveConstraints(req, proxy, targetIP)
}

// NeedsTargetIP reports whether the active policy snapshot configures a ScopeTargetIP rule.
func (p *RedisPolicyProvider) NeedsTargetIP() bool {
	return p.registry.Load().NeedsTargetIP()
}

// Reload reads the Redis Hash snapshot and atomically swaps the PolicyRegistry.
func (p *RedisPolicyProvider) Reload(ctx context.Context) error {
	raw, err := p.client.HGetAll(ctx, p.rulesKey).Result()
	if err != nil {
		return fmt.Errorf("anansi/redis: load policy hash %q: %w", p.rulesKey, err)
	}

	reg := anansi.NewPolicyRegistry()
	var parseErr error
	reg.UpdateRules(func(b *anansi.PolicyBuilder) {
		if p.fallback != nil {
			p.fallback(b)
		}
		for field, val := range raw {
			rule, err := decodePolicyRule([]byte(val))
			if err != nil {
				parseErr = fmt.Errorf("anansi/redis: decode policy field %q: %w", field, err)
				return
			}
			applyPolicyField(b, field, rule)
		}
	})
	if parseErr != nil {
		return parseErr
	}

	p.registry.Store(reg)
	return nil
}

// SetRule writes a rule into the Redis policy Hash and publishes a reload signal.
// Valid field formats: "default", "global", "target_ip", "account_domain",
// "egress_ip", "egress_domain", "domain:<pattern>", "prefix:<pattern>".
func (p *RedisPolicyProvider) SetRule(ctx context.Context, field string, rule anansi.RateRule) error {
	f := strings.TrimSpace(field)
	if !isValidPolicyField(f) {
		return fmt.Errorf("anansi/redis: unsupported policy field %q", field)
	}
	if err := anansi.ValidateRateRule(rule); err != nil {
		return fmt.Errorf("anansi/redis: invalid policy field %q: %w", field, err)
	}
	data, err := anansi.MarshalWire(rule)
	if err != nil {
		return fmt.Errorf("anansi/redis: encode policy field %q: %w", field, err)
	}
	if err := p.client.HSet(ctx, p.rulesKey, f, data).Err(); err != nil {
		return fmt.Errorf("anansi/redis: set policy field %q: %w", field, err)
	}
	return p.PublishReload(ctx)
}

// DeleteRule removes a rule from the Redis policy Hash and publishes a reload signal.
func (p *RedisPolicyProvider) DeleteRule(ctx context.Context, field string) error {
	if err := p.client.HDel(ctx, p.rulesKey, field).Err(); err != nil {
		return fmt.Errorf("anansi/redis: delete policy field %q: %w", field, err)
	}
	return p.PublishReload(ctx)
}

// PublishReload notifies all subscribed workers to reload rules from the Redis Hash.
func (p *RedisPolicyProvider) PublishReload(ctx context.Context) error {
	if err := p.client.Publish(ctx, p.channel, "reload").Err(); err != nil {
		return fmt.Errorf("anansi/redis: publish policy reload: %w", err)
	}
	return nil
}

// Close stops background Pub/Sub and polling goroutines and waits for them to exit.
func (p *RedisPolicyProvider) Close() error {
	p.stopOnce.Do(func() {
		if p.cancel != nil {
			p.cancel()
		}
		p.wg.Wait()
	})
	return nil
}

func (p *RedisPolicyProvider) watchPubSub(ctx context.Context, pubsub *goredis.PubSub) {
	defer p.wg.Done()
	defer pubsub.Close()

	ch := pubsub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ch:
			if !ok {
				return
			}
			reloadCtx, cancel := context.WithTimeout(ctx, defaultPolicyReloadTimeout)
			err := p.Reload(reloadCtx)
			cancel()
			if err != nil && ctx.Err() == nil && p.onReloadError != nil {
				p.onReloadError(err)
			}
		}
	}
}

func (p *RedisPolicyProvider) pollLoop(ctx context.Context) {
	defer p.wg.Done()
	ticker := time.NewTicker(p.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reloadCtx, cancel := context.WithTimeout(ctx, defaultPolicyReloadTimeout)
			err := p.Reload(reloadCtx)
			cancel()
			if err != nil && ctx.Err() == nil && p.onReloadError != nil {
				p.onReloadError(err)
			}
		}
	}
}

func isValidPolicyField(field string) bool {
	switch {
	case field == policyFieldDefault,
		field == policyFieldGlobal,
		field == policyFieldTargetIP,
		field == policyFieldAccountDomain,
		field == policyFieldEgressIP,
		field == policyFieldEgressDomain:
		return true
	case strings.HasPrefix(field, policyPrefixDomain):
		return strings.TrimSpace(strings.TrimPrefix(field, policyPrefixDomain)) != ""
	case strings.HasPrefix(field, policyPrefixURL):
		return strings.TrimSpace(strings.TrimPrefix(field, policyPrefixURL)) != ""
	default:
		return false
	}
}

func applyPolicyField(b *anansi.PolicyBuilder, field string, rule anansi.RateRule) {
	f := strings.TrimSpace(field)
	switch {
	case f == policyFieldDefault:
		b.DefaultRule(rule)
	case f == policyFieldGlobal:
		b.GlobalRule(rule)
	case f == policyFieldTargetIP:
		b.TargetIPRule(rule)
	case f == policyFieldAccountDomain:
		b.AccountDomainRule(rule)
	case f == policyFieldEgressIP:
		b.EgressIPRule(rule)
	case f == policyFieldEgressDomain:
		b.EgressDomainRule(rule)
	case strings.HasPrefix(f, policyPrefixDomain):
		b.DomainRule(strings.TrimPrefix(f, policyPrefixDomain), rule)
	case strings.HasPrefix(f, policyPrefixURL):
		b.URLPrefixRule(strings.TrimPrefix(f, policyPrefixURL), rule)
	}
}

type plainPolicyRule struct {
	Rate           float64       `json:"rate"`
	Burst          int           `json:"burst"`
	MaxConcurrency int           `json:"max_concurrency"`
	Jitter         time.Duration `json:"jitter"`
	MinInterval    time.Duration `json:"min_interval"`
	MaxInterval    time.Duration `json:"max_interval"`
	Adaptive       struct {
		Enabled        bool          `json:"enabled"`
		MinRate        float64       `json:"min_rate"`
		MaxRate        float64       `json:"max_rate"`
		AdditiveStep   float64       `json:"additive_step"`
		Beta           float64       `json:"beta"`
		CooldownWindow time.Duration `json:"cooldown_window"`
	} `json:"adaptive"`
}

// decodePolicyRule accepts either a versioned WireEnvelope-encoded anansi.RateRule
// or a plain JSON object (PascalCase or snake_case, supporting both integer
// nanoseconds and Go duration strings like "200ms" via JSONUnmarshalOptions).
func decodePolicyRule(raw []byte) (anansi.RateRule, error) {
	if rule, err := anansi.UnmarshalWire[anansi.RateRule](raw); err == nil {
		if err := anansi.ValidateRateRule(rule); err != nil {
			return anansi.RateRule{}, err
		}
		return rule, nil
	}
	var rule anansi.RateRule
	if err := json.Unmarshal(raw, &rule, anansi.JSONUnmarshalOptions()); err != nil {
		return anansi.RateRule{}, err
	}
	var snake plainPolicyRule
	if err := json.Unmarshal(raw, &snake, anansi.JSONUnmarshalOptions()); err != nil {
		return anansi.RateRule{}, err
	}
	if rule.Rate == 0 {
		rule.Rate = snake.Rate
	}
	if rule.Burst == 0 {
		rule.Burst = snake.Burst
	}
	if rule.MaxConcurrency == 0 {
		rule.MaxConcurrency = snake.MaxConcurrency
	}
	if rule.Jitter == 0 {
		rule.Jitter = snake.Jitter
	}
	if rule.MinInterval == 0 {
		rule.MinInterval = snake.MinInterval
	}
	if rule.MaxInterval == 0 {
		rule.MaxInterval = snake.MaxInterval
	}
	if !rule.Adaptive.Enabled {
		rule.Adaptive.Enabled = snake.Adaptive.Enabled
	}
	if rule.Adaptive.MinRate == 0 {
		rule.Adaptive.MinRate = snake.Adaptive.MinRate
	}
	if rule.Adaptive.MaxRate == 0 {
		rule.Adaptive.MaxRate = snake.Adaptive.MaxRate
	}
	if rule.Adaptive.AdditiveStep == 0 {
		rule.Adaptive.AdditiveStep = snake.Adaptive.AdditiveStep
	}
	if rule.Adaptive.Beta == 0 {
		rule.Adaptive.Beta = snake.Adaptive.Beta
	}
	if rule.Adaptive.CooldownWindow == 0 {
		rule.Adaptive.CooldownWindow = snake.Adaptive.CooldownWindow
	}
	if err := anansi.ValidateRateRule(rule); err != nil {
		return anansi.RateRule{}, err
	}
	return rule, nil
}
