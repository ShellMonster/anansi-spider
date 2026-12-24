package rod

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

const (
	// DefaultMaxRenderActions is the maximum number of declarative actions
	// permitted in a single RenderSpec.
	DefaultMaxRenderActions = 32

	// DefaultMaxXHRCaptures is the default upper bound on captured XHR/Fetch
	// responses per RenderSpec attempt.
	DefaultMaxXHRCaptures = 32

	// DefaultMaxXHRBodyBytes is the default per-capture body byte cap (1 MiB).
	DefaultMaxXHRBodyBytes int64 = 1 << 20

	maxXHRCapturesLimit  = 256
	maxXHRBodyBytesLimit = 16 << 20
)

// ErrInvalidRenderSpec is wrapped by errors returned when a RenderSpec fails
// validation or cannot be decoded from Request metadata.
var ErrInvalidRenderSpec = errors.New("rod: invalid render spec")

// RenderSpecMetaKey stores a WireEnvelope-serializable RenderSpec inside
// Request.RawMeta so interactive browser rendering works identically across
// local AirSpider and distributed Redis Frontier crawls.
var RenderSpecMetaKey = anansi.NewMetaKey[RenderSpec]("_anansi_rod_render_spec")

// RenderArtifactsMetaKey stores attempt-local captured RenderArtifacts on
// Response.Request (a per-attempt clone; the caller's original Request is never
// mutated).
var RenderArtifactsMetaKey = anansi.NewMetaKey[RenderArtifacts]("_anansi_rod_render_artifacts")

// ActionType identifies one declarative browser interaction step in RenderSpec.
type ActionType string

const (
	ActionClick  ActionType = "click"
	ActionFill   ActionType = "fill"
	ActionScroll ActionType = "scroll"
	ActionWait   ActionType = "wait"
	ActionEval   ActionType = "eval"
)

// RenderAction describes one WireEnvelope-serializable page interaction step
// executed sequentially after navigation.
type RenderAction struct {
	Type     ActionType    `json:"type"`
	Selector string        `json:"selector,omitempty"`
	Value    string        `json:"value,omitempty"`
	Script   string        `json:"script,omitempty"`
	ScrollY  int           `json:"scroll_y,omitempty"`
	Delay    time.Duration `json:"delay,omitzero"`
	Timeout  time.Duration `json:"timeout,omitzero"`
}

// RenderSpec configures declarative post-navigation waiting, interactive page
// actions, XHR/Fetch capture, screenshot capture, and StorageState export for
// a single rendered Request. All fields are JSON/WireEnvelope serializable.
type RenderSpec struct {
	WaitSelector        string         `json:"wait_selector,omitempty"`
	WaitSelectorTimeout time.Duration  `json:"wait_selector_timeout,omitzero"`
	Actions             []RenderAction `json:"actions,omitempty"`
	CaptureXHRPatterns  []string       `json:"capture_xhr_patterns,omitempty"`
	MaxXHRCaptures      int            `json:"max_xhr_captures,omitzero"`
	MaxXHRBodyBytes     int64          `json:"max_xhr_body_bytes,omitzero"`
	CaptureScreenshot   bool           `json:"capture_screenshot,omitzero"`
	ScreenshotFormat    string         `json:"screenshot_format,omitempty"`
	ScreenshotQuality   int            `json:"screenshot_quality,omitzero"`
	ScreenshotFullPage  bool           `json:"screenshot_full_page,omitzero"`
	CaptureStorageState bool           `json:"capture_storage_state,omitzero"`
}

// WithRenderSpec attaches spec to a Request via RenderSpecMetaKey and enables
// browser rendering (Request.Render = true).
func WithRenderSpec(spec RenderSpec) anansi.RequestOption {
	return func(r *anansi.Request) {
		r.Render = true
		_ = r.SetMeta(RenderSpecMetaKey, spec)
	}
}

// Validate checks that s contains only valid action types, bounded counts, and
// non-negative timeouts/limits.
func (s RenderSpec) Validate() error {
	if s.WaitSelectorTimeout < 0 {
		return fmt.Errorf("%w: wait_selector_timeout must not be negative", ErrInvalidRenderSpec)
	}
	if len(s.Actions) > DefaultMaxRenderActions {
		return fmt.Errorf("%w: actions count %d exceeds max %d", ErrInvalidRenderSpec, len(s.Actions), DefaultMaxRenderActions)
	}
	for i, act := range s.Actions {
		if err := validateRenderAction(i, act); err != nil {
			return err
		}
	}
	if s.MaxXHRCaptures < 0 {
		return fmt.Errorf("%w: max_xhr_captures must not be negative", ErrInvalidRenderSpec)
	}
	if s.MaxXHRCaptures > maxXHRCapturesLimit {
		return fmt.Errorf("%w: max_xhr_captures %d exceeds max %d", ErrInvalidRenderSpec, s.MaxXHRCaptures, maxXHRCapturesLimit)
	}
	if s.MaxXHRBodyBytes < 0 {
		return fmt.Errorf("%w: max_xhr_body_bytes must not be negative", ErrInvalidRenderSpec)
	}
	if s.MaxXHRBodyBytes > maxXHRBodyBytesLimit {
		return fmt.Errorf("%w: max_xhr_body_bytes %d exceeds max %d", ErrInvalidRenderSpec, s.MaxXHRBodyBytes, maxXHRBodyBytesLimit)
	}
	if format := strings.ToLower(strings.TrimSpace(s.ScreenshotFormat)); format != "" && format != "png" && format != "jpeg" {
		return fmt.Errorf("%w: unsupported screenshot_format %q (want png or jpeg)", ErrInvalidRenderSpec, s.ScreenshotFormat)
	}
	if s.ScreenshotQuality < 0 || s.ScreenshotQuality > 100 {
		return fmt.Errorf("%w: screenshot_quality %d out of range [0, 100]", ErrInvalidRenderSpec, s.ScreenshotQuality)
	}
	return nil
}

func validateRenderAction(idx int, act RenderAction) error {
	if act.Delay < 0 {
		return fmt.Errorf("%w: action[%d] delay must not be negative", ErrInvalidRenderSpec, idx)
	}
	if act.Timeout < 0 {
		return fmt.Errorf("%w: action[%d] timeout must not be negative", ErrInvalidRenderSpec, idx)
	}
	switch act.Type {
	case ActionClick:
		if strings.TrimSpace(act.Selector) == "" {
			return fmt.Errorf("%w: action[%d] click requires selector", ErrInvalidRenderSpec, idx)
		}
	case ActionFill:
		if strings.TrimSpace(act.Selector) == "" {
			return fmt.Errorf("%w: action[%d] fill requires selector", ErrInvalidRenderSpec, idx)
		}
	case ActionScroll:
		// Scroll supports Selector, ScrollY offset, or default scroll-to-bottom.
	case ActionWait:
		if act.Delay <= 0 && strings.TrimSpace(act.Selector) == "" {
			return fmt.Errorf("%w: action[%d] wait requires delay > 0 or selector", ErrInvalidRenderSpec, idx)
		}
	case ActionEval:
		if strings.TrimSpace(act.Script) == "" {
			return fmt.Errorf("%w: action[%d] eval requires script", ErrInvalidRenderSpec, idx)
		}
	default:
		return fmt.Errorf("%w: action[%d] has invalid type %q", ErrInvalidRenderSpec, idx, act.Type)
	}
	return nil
}

func (s RenderSpec) effectiveMaxXHRCaptures() int {
	if s.MaxXHRCaptures <= 0 {
		return DefaultMaxXHRCaptures
	}
	return s.MaxXHRCaptures
}

func (s RenderSpec) effectiveMaxXHRBodyBytes() int64 {
	if s.MaxXHRBodyBytes <= 0 {
		return DefaultMaxXHRBodyBytes
	}
	return s.MaxXHRBodyBytes
}

func (s RenderSpec) effectiveScreenshotFormat() string {
	if f := strings.ToLower(strings.TrimSpace(s.ScreenshotFormat)); f != "" {
		return f
	}
	return "png"
}

func (s RenderSpec) nonEmptyXHRPatterns() []string {
	if len(s.CaptureXHRPatterns) == 0 {
		return nil
	}
	out := make([]string, 0, len(s.CaptureXHRPatterns))
	for _, p := range s.CaptureXHRPatterns {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func extractRenderSpec(req *anansi.Request) (RenderSpec, bool, error) {
	if req == nil || len(req.RawMeta) == 0 {
		return RenderSpec{}, false, nil
	}
	if _, exists := req.RawMeta[RenderSpecMetaKey.Name()]; !exists {
		return RenderSpec{}, false, nil
	}
	spec, ok := req.Meta(RenderSpecMetaKey)
	if !ok {
		return RenderSpec{}, false, fmt.Errorf("%w: failed to decode render spec metadata", ErrInvalidRenderSpec)
	}
	return spec, true, nil
}

// CapturedXHR holds a bounded snapshot of one XHR or Fetch response intercepted
// during rendering.
type CapturedXHR struct {
	URL          string      `json:"url"`
	Method       string      `json:"method,omitempty"`
	StatusCode   int         `json:"status_code"`
	Headers      http.Header `json:"headers,omitempty"`
	Body         []byte      `json:"body,omitempty"`
	Truncated    bool        `json:"truncated,omitzero"`
	ResourceType string      `json:"resource_type,omitempty"`
}

// RenderArtifacts carries structured artifacts captured during a rendered
// Download attempt without altering root anansi.Response fields.
type RenderArtifacts struct {
	XHRs         []CapturedXHR `json:"xhrs,omitempty"`
	Screenshot   []byte        `json:"screenshot,omitempty"`
	StorageState *StorageState `json:"storage_state,omitempty"`
}

func (a RenderArtifacts) empty() bool {
	return len(a.XHRs) == 0 && len(a.Screenshot) == 0 && a.StorageState == nil
}

// Artifacts decodes the attempt-local RenderArtifacts attached to resp, if any.
func Artifacts(resp *anansi.Response) (RenderArtifacts, bool) {
	if resp == nil || resp.Request == nil {
		return RenderArtifacts{}, false
	}
	return resp.Request.Meta(RenderArtifactsMetaKey)
}

// CapturedXHRs returns XHR/Fetch responses captured during rendering of resp.
func CapturedXHRs(resp *anansi.Response) []CapturedXHR {
	art, ok := Artifacts(resp)
	if !ok || len(art.XHRs) == 0 {
		return nil
	}
	return art.XHRs
}

// Screenshot returns the captured PNG or JPEG screenshot bytes from resp, if any.
func Screenshot(resp *anansi.Response) []byte {
	art, ok := Artifacts(resp)
	if !ok || len(art.Screenshot) == 0 {
		return nil
	}
	return art.Screenshot
}

// ExportedStorageState returns the same-origin StorageState exported after
// rendering resp, if requested via RenderSpec.CaptureStorageState.
func ExportedStorageState(resp *anansi.Response) (*StorageState, bool) {
	art, ok := Artifacts(resp)
	if !ok || art.StorageState == nil {
		return nil, false
	}
	return art.StorageState, true
}

func matchAnyXHRPattern(patterns []string, rawURL string) bool {
	if rawURL == "" || len(patterns) == 0 {
		return false
	}
	for _, p := range patterns {
		if matchXHRPattern(p, rawURL) {
			return true
		}
	}
	return false
}

// matchXHRPattern matches rawURL against pattern. Patterns containing '*' or
// '?' are evaluated as wildcards (with '*' crossing '/'): full URLs match the
// entire URL, while '/'-prefixed globs also match against the URL's RequestURI
// (path + query). All other non-empty patterns perform substring matching.
func matchXHRPattern(pattern, rawURL string) bool {
	p := strings.TrimSpace(pattern)
	if p == "" {
		return false
	}
	if strings.ContainsAny(p, "*?") {
		if matchGlob(p, rawURL) {
			return true
		}
		if strings.HasPrefix(p, "/") {
			if u, err := url.Parse(rawURL); err == nil && u != nil {
				return matchGlob(p, u.RequestURI())
			}
		}
		return false
	}
	return strings.Contains(rawURL, p)
}

func matchGlob(pattern, text string) bool {
	pi, ti := 0, 0
	starIdx, matchIdx := -1, 0
	for ti < len(text) {
		if pi < len(pattern) && (pattern[pi] == '?' || pattern[pi] == text[ti]) {
			pi++
			ti++
		} else if pi < len(pattern) && pattern[pi] == '*' {
			starIdx = pi
			matchIdx = ti
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			ti = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}
	return pi == len(pattern)
}

func decodeXHRBody(raw string, base64Encoded bool, maxBytes int64) ([]byte, bool) {
	if base64Encoded {
		dec := base64.NewDecoder(base64.StdEncoding, strings.NewReader(raw))
		if maxBytes > 0 {
			buf, err := io.ReadAll(io.LimitReader(dec, maxBytes+1))
			if err != nil {
				return copyBoundedString(raw, maxBytes)
			}
			if int64(len(buf)) > maxBytes {
				return bytes.Clone(buf[:maxBytes]), true
			}
			if int64(cap(buf)) > maxBytes {
				return bytes.Clone(buf), false
			}
			return buf, false
		}
		buf, err := io.ReadAll(dec)
		if err != nil {
			return copyBoundedString(raw, 0)
		}
		return buf, false
	}
	return copyBoundedString(raw, maxBytes)
}

func copyBoundedString(raw string, maxBytes int64) ([]byte, bool) {
	if maxBytes > 0 && int64(len(raw)) > maxBytes {
		out := make([]byte, maxBytes)
		copy(out, raw[:maxBytes])
		return out, true
	}
	if len(raw) == 0 {
		return nil, false
	}
	out := make([]byte, len(raw))
	copy(out, raw)
	return out, false
}
