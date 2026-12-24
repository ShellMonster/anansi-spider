package anansi

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"
)

// AlertKind categorizes structured alerts emitted by HealthMonitor or spiders.
type AlertKind string

const (
	AlertHighFailureRate AlertKind = "high_failure_rate"
	AlertDeadLetters     AlertKind = "dead_letters"
	AlertStagnation      AlertKind = "stagnation"
	AlertError           AlertKind = "error"
	AlertInfo            AlertKind = "info"
)

// AlertSeverity indicates the urgency level of an Alert.
type AlertSeverity string

const (
	SeverityInfo     AlertSeverity = "info"
	SeverityWarning  AlertSeverity = "warning"
	SeverityCritical AlertSeverity = "critical"
)

// Alert is a structured operational notification delivered via a Notifier.
type Alert struct {
	Kind       AlertKind         `json:"kind"`
	Severity   AlertSeverity     `json:"severity"`
	Spider     string            `json:"spider,omitempty"`
	Title      string            `json:"title"`
	Message    string            `json:"message"`
	Fields     map[string]string `json:"fields,omitempty"`
	OccurredAt time.Time         `json:"occurred_at"`
}

// Notifier delivers operational Alerts to an external notification channel.
type Notifier interface {
	Notify(ctx context.Context, alert Alert) error
}

// NotifierFunc is a function adapter implementing Notifier.
type NotifierFunc func(ctx context.Context, alert Alert) error

// Notify invokes f(ctx, alert).
func (f NotifierFunc) Notify(ctx context.Context, alert Alert) error {
	return f(ctx, alert)
}

// NotifierOption customizes built-in HTTP webhook Notifiers.
type NotifierOption func(*webhookNotifierConfig)

type webhookNotifierConfig struct {
	client          *http.Client
	customClient    bool
	blockPrivateIPs bool
	safeDialer      *SafeDialer
	clock           func() time.Time
}

const (
	defaultNotifierTimeout     = 10 * time.Second
	maxNotifierRespBodyBytes   = 64 << 10
	defaultRateLimitMaxEntries = 4096
)

func defaultWebhookNotifierConfig(opts ...NotifierOption) webhookNotifierConfig {
	cfg := webhookNotifierConfig{
		clock: time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	cfg.safeDialer = ResolveSafeDialer(cfg.safeDialer, cfg.blockPrivateIPs, nil)
	if cfg.client == nil {
		if cfg.safeDialer != nil {
			cfg.client = newSafeWebhookHTTPClient(cfg.safeDialer)
		} else {
			cfg.client = &http.Client{Timeout: defaultNotifierTimeout}
		}
	} else if cfg.safeDialer != nil && !cfg.customClient {
		cfg.client = newSafeWebhookHTTPClient(cfg.safeDialer)
	}
	if cfg.clock == nil {
		cfg.clock = time.Now
	}
	return cfg
}

func newSafeWebhookHTTPClient(sd *SafeDialer) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DialContext = sd.DialContext
	return &http.Client{
		Timeout:   defaultNotifierTimeout,
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if req == nil || req.URL == nil {
				return fmt.Errorf("%w: missing redirect URL", ErrBlockedAddress)
			}
			if err := sd.CheckHost(req.Context(), req.URL.Hostname()); err != nil {
				return fmt.Errorf("anansi: blocked webhook redirect host %q: %w", req.URL.Hostname(), err)
			}
			if len(via) >= 10 {
				return errors.New("stopped after 10 redirects")
			}
			return nil
		},
	}
}

// WithNotifierHTTPClient injects a custom *http.Client for webhook delivery.
func WithNotifierHTTPClient(client *http.Client) NotifierOption {
	return func(c *webhookNotifierConfig) {
		if client != nil {
			c.client = client
			c.customClient = true
		}
	}
}

// WithNotifierBlockPrivateIPs configures the webhook notifier's default HTTP
// client to use SafeDialer, blocking private, loopback, link-local/IMDS, and
// special-use destinations on both initial requests and redirects.
func WithNotifierBlockPrivateIPs(block bool) NotifierOption {
	return func(c *webhookNotifierConfig) {
		c.blockPrivateIPs = block
	}
}

// WithNotifierSafeDialer installs a custom SafeDialer on webhook notifiers to
// validate destination hosts, redirects, and outbound connections.
func WithNotifierSafeDialer(sd *SafeDialer) NotifierOption {
	return func(c *webhookNotifierConfig) {
		c.safeDialer = sd
	}
}

// WithNotifierClock overrides the clock used for webhook signing timestamps.
func WithNotifierClock(fn func() time.Time) NotifierOption {
	return func(c *webhookNotifierConfig) {
		if fn != nil {
			c.clock = fn
		}
	}
}

func formatAlertText(alert Alert) string {
	var sb strings.Builder
	sev := strings.ToUpper(string(alert.Severity))
	if sev == "" {
		sev = "INFO"
	}
	sb.WriteString("[")
	sb.WriteString(sev)
	sb.WriteString("]")
	if alert.Spider != "" {
		sb.WriteString("[")
		sb.WriteString(alert.Spider)
		sb.WriteString("]")
	}
	if alert.Title != "" {
		sb.WriteString(" ")
		sb.WriteString(alert.Title)
	}
	if alert.Message != "" {
		sb.WriteString("\n")
		sb.WriteString(alert.Message)
	}
	if len(alert.Fields) > 0 {
		keys := make([]string, 0, len(alert.Fields))
		for k := range alert.Fields {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			sb.WriteString("\n")
			sb.WriteString(k)
			sb.WriteString(": ")
			sb.WriteString(alert.Fields[k])
		}
	}
	return sb.String()
}

func postJSONWebhook(ctx context.Context, client *http.Client, sd *SafeDialer, targetURL string, headers http.Header, payload any) error {
	if strings.TrimSpace(targetURL) == "" {
		return errors.New("anansi: webhook URL must not be empty")
	}
	body, err := json.Marshal(payload, jsonMarshalOpts)
	if err != nil {
		return fmt.Errorf("anansi: marshal webhook payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("anansi: build webhook request: %w", err)
	}
	if sd != nil {
		if checkErr := sd.CheckHost(ctx, req.URL.Hostname()); checkErr != nil {
			return fmt.Errorf("anansi: blocked webhook destination %q: %w", req.URL.Hostname(), checkErr)
		}
	}
	for k, vals := range headers {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("anansi: post webhook: %w", err)
	}
	defer func() {
		_, _ = io.CopyN(io.Discard, resp.Body, maxNotifierRespBodyBytes)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("anansi: webhook returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	return nil
}
