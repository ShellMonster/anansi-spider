package anansi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"
)

// feishuSign computes the Feishu/Lark custom bot HMAC-SHA256 signature over
// key = "<timestamp>\n<secret>" with an empty message body.
func feishuSign(timestamp int64, secret string) string {
	stringToSign := fmt.Sprintf("%d\n%s", timestamp, secret)
	mac := hmac.New(sha256.New, []byte(stringToSign))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

// dingTalkSign computes the DingTalk custom bot HMAC-SHA256 signature over
// "<timestampMs>\n<secret>" using secret as the HMAC key.
func dingTalkSign(timestampMs int64, secret string) string {
	stringToSign := fmt.Sprintf("%d\n%s", timestampMs, secret)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(stringToSign))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

type feishuPayload struct {
	Timestamp string            `json:"timestamp,omitempty"`
	Sign      string            `json:"sign,omitempty"`
	MsgType   string            `json:"msg_type"`
	Content   feishuTextContent `json:"content"`
}

type feishuTextContent struct {
	Text string `json:"text"`
}

// FeishuNotifier creates a zero-dependency Notifier targeting a Feishu/Lark
// custom bot webhook with optional timestamp+secret HMAC-SHA256 signing.
func FeishuNotifier(webhookURL, secret string, opts ...NotifierOption) Notifier {
	cfg := defaultWebhookNotifierConfig(opts...)
	return NotifierFunc(func(ctx context.Context, alert Alert) error {
		payload := feishuPayload{
			MsgType: "text",
			Content: feishuTextContent{Text: formatAlertText(alert)},
		}
		if secret != "" {
			ts := cfg.clock().Unix()
			payload.Timestamp = strconv.FormatInt(ts, 10)
			payload.Sign = feishuSign(ts, secret)
		}
		return postJSONWebhook(ctx, cfg.client, cfg.safeDialer, webhookURL, nil, payload)
	})
}

type textBotPayload struct {
	MsgType string         `json:"msgtype"`
	Text    textBotContent `json:"text"`
}

type textBotContent struct {
	Content string `json:"content"`
}

// DingTalkNotifier creates a zero-dependency Notifier targeting a DingTalk
// custom robot webhook with optional timestamp+secret HMAC-SHA256 signing.
func DingTalkNotifier(webhookURL, secret string, opts ...NotifierOption) Notifier {
	cfg := defaultWebhookNotifierConfig(opts...)
	return NotifierFunc(func(ctx context.Context, alert Alert) error {
		targetURL := webhookURL
		if secret != "" {
			u, err := url.Parse(webhookURL)
			if err != nil {
				return fmt.Errorf("anansi: parse dingtalk webhook URL: %w", err)
			}
			tsMs := cfg.clock().UnixMilli()
			q := u.Query()
			q.Set("timestamp", strconv.FormatInt(tsMs, 10))
			q.Set("sign", dingTalkSign(tsMs, secret))
			u.RawQuery = q.Encode()
			targetURL = u.String()
		}
		payload := textBotPayload{
			MsgType: "text",
			Text:    textBotContent{Content: formatAlertText(alert)},
		}
		return postJSONWebhook(ctx, cfg.client, cfg.safeDialer, targetURL, nil, payload)
	})
}

// WeComNotifier creates a zero-dependency Notifier targeting a WeCom
// (Enterprise WeChat) group robot webhook.
func WeComNotifier(webhookURL string, opts ...NotifierOption) Notifier {
	cfg := defaultWebhookNotifierConfig(opts...)
	return NotifierFunc(func(ctx context.Context, alert Alert) error {
		payload := textBotPayload{
			MsgType: "text",
			Text:    textBotContent{Content: formatAlertText(alert)},
		}
		return postJSONWebhook(ctx, cfg.client, cfg.safeDialer, webhookURL, nil, payload)
	})
}

// WebhookNotifier creates a zero-dependency generic JSON HTTP POST Notifier
// sending Alert payloads with optional custom headers.
func WebhookNotifier(webhookURL string, headers http.Header, opts ...NotifierOption) Notifier {
	cfg := defaultWebhookNotifierConfig(opts...)
	hdrClone := headers.Clone()
	return NotifierFunc(func(ctx context.Context, alert Alert) error {
		if alert.OccurredAt.IsZero() {
			alert.OccurredAt = cfg.clock()
		}
		return postJSONWebhook(ctx, cfg.client, cfg.safeDialer, webhookURL, hdrClone, alert)
	})
}

type alertDedupKey struct {
	kind   AlertKind
	spider string
}

type rateLimitedNotifier struct {
	inner      Notifier
	cooldown   time.Duration
	maxEntries int
	now        func() time.Time

	mu       sync.Mutex
	lastSent map[alertDedupKey]time.Time
}

// RateLimitedNotifier wraps inner to deduplicate alerts by (alert.Kind,
// alert.Spider) within cooldown using a bounded map so alert storms never spam
// notification channels or leak memory.
func RateLimitedNotifier(inner Notifier, cooldown time.Duration) Notifier {
	if inner == nil {
		return NotifierFunc(func(context.Context, Alert) error { return nil })
	}
	if cooldown <= 0 {
		return inner
	}
	return &rateLimitedNotifier{
		inner:      inner,
		cooldown:   cooldown,
		maxEntries: defaultRateLimitMaxEntries,
		now:        time.Now,
		lastSent:   make(map[alertDedupKey]time.Time),
	}
}

func (n *rateLimitedNotifier) Notify(ctx context.Context, alert Alert) error {
	key := alertDedupKey{kind: alert.Kind, spider: alert.Spider}
	now := n.now()

	n.mu.Lock()
	if prev, ok := n.lastSent[key]; ok && now.Sub(prev) < n.cooldown {
		n.mu.Unlock()
		return nil
	}
	if len(n.lastSent) >= n.maxEntries {
		n.pruneLocked(now)
	}
	n.lastSent[key] = now
	n.mu.Unlock()

	if err := n.inner.Notify(ctx, alert); err != nil {
		// Roll back reservation on delivery failure so transient errors don't
		// silence subsequent retries.
		n.mu.Lock()
		if cur, ok := n.lastSent[key]; ok && cur.Equal(now) {
			delete(n.lastSent, key)
		}
		n.mu.Unlock()
		return err
	}
	return nil
}

func (n *rateLimitedNotifier) pruneLocked(now time.Time) {
	for k, ts := range n.lastSent {
		if now.Sub(ts) >= n.cooldown {
			delete(n.lastSent, k)
		}
	}
	if len(n.lastSent) < n.maxEntries {
		return
	}
	// Evict the oldest entry if all entries are still within cooldown.
	var oldestKey alertDedupKey
	var oldestTime time.Time
	first := true
	for k, ts := range n.lastSent {
		if first || ts.Before(oldestTime) {
			oldestKey = k
			oldestTime = ts
			first = false
		}
	}
	if !first {
		delete(n.lastSent, oldestKey)
	}
}
