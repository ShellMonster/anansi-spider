package anansi

import (
	"bytes"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
	"unsafe"
	"uuid"
)

// HandlerID identifies a parser handler registered in a Router.
type HandlerID string

// BodyMode controls how a Downloader surfaces the HTTP response body.
type BodyMode uint8

const (
	// BodyBuffered reads the response body (bounded by io.LimitReader) into
	// Response.Body before returning.
	BodyBuffered BodyMode = iota

	// BodyStream leaves the response body unread on Response.BodyStream for
	// streaming consumption by the handler.
	BodyStream
)

// MetaKey is a typed key for reading and writing structured metadata on a Request.
type MetaKey[T any] struct {
	name string
}

// NewMetaKey constructs a typed MetaKey with the given serialized key name.
func NewMetaKey[T any](name string) MetaKey[T] {
	return MetaKey[T]{name: name}
}

// Name returns the underlying serialized metadata key name.
func (k MetaKey[T]) Name() string {
	return k.name
}

// Request represents a single crawl unit scheduled through the Frontier and
// dispatched to a Downloader and Router handler.
type Request struct {
	ID           string            `json:"id"`
	URL          string            `json:"url"`
	Method       string            `json:"method"`
	Headers      http.Header       `json:"headers,omitempty"`
	Body         []byte            `json:"body,omitempty"`
	Priority     int               `json:"priority,omitempty"`
	BucketKey    string            `json:"bucket_key,omitempty"`
	Handler      HandlerID         `json:"handler,omitempty"`
	MaxRetries   int               `json:"max_retries,omitzero"`
	Timeout      time.Duration     `json:"timeout,omitzero"`
	BodyMode     BodyMode          `json:"body_mode,omitzero"`
	FilterRepeat bool              `json:"filter_repeat,omitzero"`
	Render       bool              `json:"render,omitzero"`
	RenderWait   time.Duration     `json:"render_wait,omitzero"`
	RootTaskID   string            `json:"root_task_id,omitempty"`
	RawMeta      map[string][]byte `json:"raw_meta,omitempty"`

	// fpCache stores an immutable *fpCacheEntry accessed via sync/atomic so
	// repeated Fingerprint() calls on unchanged empty-body requests are O(1)
	// and race-free while keeping Request value-copyable (go vet clean).
	fpCache unsafe.Pointer
}

// RequestOption configures a Request constructed by NewRequest.
type RequestOption func(*Request)

// NewRequest allocates a new Request with a time-ordered UUIDv7 ID, GET method,
// and FilterRepeat enabled by default.
//
// FilterRepeat controls whether this request participates in deduplication when
// a Filter is active on the Engine. Cross-Ack historical deduplication is
// explicit and requires WithMemoryDedup(), WithMemoryBloomDedup(...), or
// WithFilter(...) on NewEngine / NewAirSpider.
func NewRequest(rawURL string, opts ...RequestOption) *Request {
	r := &Request{
		ID:           uuid.NewV7().String(),
		URL:          rawURL,
		Method:       http.MethodGet,
		FilterRepeat: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r
}

// WithID overrides the generated UUIDv7 Request.ID.
func WithID(id string) RequestOption {
	return func(r *Request) { r.ID = id }
}

// WithMethod sets the HTTP method.
func WithMethod(method string) RequestOption {
	return func(r *Request) { r.Method = method }
}

// WithHeader sets a single header key/value pair on the Request.
func WithHeader(key, value string) RequestOption {
	return func(r *Request) {
		if r.Headers == nil {
			r.Headers = make(http.Header)
		}
		r.Headers.Set(key, value)
	}
}

// WithHeaders replaces the Request headers with a clone of h.
func WithHeaders(h http.Header) RequestOption {
	return func(r *Request) {
		if h == nil {
			r.Headers = nil
			return
		}
		r.Headers = h.Clone()
	}
}

// WithBody sets the request body bytes. Callers must treat body as immutable
// once passed to Request.
func WithBody(body []byte) RequestOption {
	return func(r *Request) { r.Body = body }
}

// WithPriority sets the scheduling priority (lower values execute earlier).
func WithPriority(priority int) RequestOption {
	return func(r *Request) { r.Priority = priority }
}

// WithBucketKey sets an explicit Mercator Frontier bucket key.
func WithBucketKey(key string) RequestOption {
	return func(r *Request) { r.BucketKey = key }
}

// WithHandler sets the target Router HandlerID.
func WithHandler(id HandlerID) RequestOption {
	return func(r *Request) { r.Handler = id }
}

// WithMaxRetries sets the per-request maximum retry count.
func WithMaxRetries(n int) RequestOption {
	return func(r *Request) { r.MaxRetries = n }
}

// WithTimeout sets the per-attempt download timeout.
func WithTimeout(d time.Duration) RequestOption {
	return func(r *Request) { r.Timeout = d }
}

// WithBodyMode sets whether the response body should be buffered or streamed.
func WithBodyMode(mode BodyMode) RequestOption {
	return func(r *Request) { r.BodyMode = mode }
}

// WithFilterRepeat toggles deduplication filtering for this Request.
func WithFilterRepeat(enabled bool) RequestOption {
	return func(r *Request) { r.FilterRepeat = enabled }
}

// WithRender toggles headless browser rendering for this Request.
func WithRender(enabled bool) RequestOption {
	return func(r *Request) { r.Render = enabled }
}

// WithRenderWait sets the post-navigation wait duration for rendered requests.
func WithRenderWait(d time.Duration) RequestOption {
	return func(r *Request) { r.RenderWait = d }
}

// WithRootTaskID associates the request with a Control Plane SeedTask ID.
func WithRootTaskID(taskID string) RequestOption {
	return func(r *Request) { r.RootTaskID = taskID }
}

// CloneForAttempt creates a per-attempt copy of the Request that shares the
// immutable Body slice while deep-copying Headers and RawMeta so middlewares
// and retries cannot mutate shared state.
func (r *Request) CloneForAttempt() *Request {
	if r == nil {
		return nil
	}
	clone := Request{
		ID:           r.ID,
		URL:          r.URL,
		Method:       r.Method,
		Body:         r.Body,
		Priority:     r.Priority,
		BucketKey:    r.BucketKey,
		Handler:      r.Handler,
		MaxRetries:   r.MaxRetries,
		Timeout:      r.Timeout,
		BodyMode:     r.BodyMode,
		FilterRepeat: r.FilterRepeat,
		Render:       r.Render,
		RenderWait:   r.RenderWait,
		RootTaskID:   r.RootTaskID,
		fpCache:      atomic.LoadPointer(&r.fpCache),
	}
	if r.Headers != nil {
		clone.Headers = r.Headers.Clone()
	}
	if r.RawMeta != nil {
		clone.RawMeta = make(map[string][]byte, len(r.RawMeta))
		for k, v := range r.RawMeta {
			if v == nil {
				clone.RawMeta[k] = nil
				continue
			}
			cp := make([]byte, len(v))
			copy(cp, v)
			clone.RawMeta[k] = cp
		}
	}
	return &clone
}

// SetMeta encodes val using encoding/json/v2 and stores it under key in
// Request.RawMeta.
func (r *Request) SetMeta[T any](key MetaKey[T], val T) error {
	if r == nil {
		return errors.New("anansi: cannot set meta on nil request")
	}
	if key.name == "" {
		return errors.New("anansi: meta key name must not be empty")
	}
	data, err := json.Marshal(val, jsonMarshalOpts)
	if err != nil {
		return fmt.Errorf("anansi: marshal meta %q: %w", key.name, err)
	}
	if r.RawMeta == nil {
		r.RawMeta = make(map[string][]byte)
	}
	r.RawMeta[key.name] = data
	return nil
}

// Meta decodes the value stored under key from Request.RawMeta using
// encoding/json/v2. It returns (zero, false) if the key is absent or invalid.
func (r *Request) Meta[T any](key MetaKey[T]) (T, bool) {
	var zero T
	if r == nil || key.name == "" || len(r.RawMeta) == 0 {
		return zero, false
	}
	raw, ok := r.RawMeta[key.name]
	if !ok {
		return zero, false
	}
	var out T
	if err := json.Unmarshal(raw, &out, jsonUnmarshalOpts); err != nil {
		return zero, false
	}
	return out, true
}

func canonicalHost(host string) string {
	return CanonicalHost(host)
}

// WireVersion is the current schema version for serialized WireEnvelope records.
const WireVersion = 1

var (
	jsonMarshalOpts = json.WithMarshalers(json.MarshalToFunc(func(enc *jsontext.Encoder, d time.Duration) error {
		return enc.WriteToken(jsontext.Int(int64(d)))
	}))

	jsonUnmarshalOpts = json.WithUnmarshalers(json.UnmarshalFromFunc(func(dec *jsontext.Decoder, d *time.Duration) error {
		tok, err := dec.ReadToken()
		if err != nil {
			return err
		}
		switch tok.Kind() {
		case 'n':
			*d = 0
			return nil
		case '"':
			parsed, err := time.ParseDuration(tok.String())
			if err != nil {
				return err
			}
			*d = parsed
			return nil
		case '0':
			ns, err := tok.Int()
			if err != nil {
				return err
			}
			*d = time.Duration(ns)
			return nil
		default:
			return fmt.Errorf("anansi: unexpected JSON token kind %q for time.Duration", tok.Kind())
		}
	}))
)

// JSONMarshalOptions returns the shared encoding/json/v2 marshal options used
// across anansi wire payloads, Request metadata, and Client JSON requests
// (encoding time.Duration as integer nanoseconds for v1 compatibility).
func JSONMarshalOptions() json.Options {
	return jsonMarshalOpts
}

// JSONUnmarshalOptions returns the shared encoding/json/v2 unmarshal options
// used across anansi wire payloads, Request metadata, and Response.JSON
// (decoding time.Duration from integer nanoseconds, Go duration strings, or null).
func JSONUnmarshalOptions() json.Options {
	return jsonUnmarshalOpts
}

// WireEnvelope wraps versioned JSON payloads stored in durable backends such as
// Redis Frontier payload hashes and DeadLetterSink records (ADR-08).
type WireEnvelope struct {
	Version int            `json:"v"`
	Payload jsontext.Value `json:"p"`
}

type typedWireEnvelope[T any] struct {
	Version int `json:"v"`
	Payload T   `json:"p"`
}

var wireV1Prefix = []byte(`{"v":1,"p":`)

// MarshalWire encodes val into a versioned WireEnvelope JSON payload using
// Go 1.27 encoding/json/v2 in a single pass.
func MarshalWire[T any](val T) ([]byte, error) {
	out, err := json.Marshal(typedWireEnvelope[T]{
		Version: WireVersion,
		Payload: val,
	}, jsonMarshalOpts)
	if err != nil {
		return nil, fmt.Errorf("anansi: marshal wire envelope: %w", err)
	}
	return out, nil
}

// UnmarshalWire decodes a versioned WireEnvelope JSON payload into T using
// Go 1.27 encoding/json/v2.
func UnmarshalWire[T any](data []byte) (T, error) {
	var zero T

	// Fast path for canonical {"v":1,"p":...} envelopes: decode the inner
	// payload directly without allocating an intermediate jsontext.Value copy.
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) > len(wireV1Prefix) &&
		bytes.HasPrefix(trimmed, wireV1Prefix) &&
		trimmed[len(trimmed)-1] == '}' {
		payloadView := trimmed[len(wireV1Prefix) : len(trimmed)-1]
		var out T
		if err := json.Unmarshal(payloadView, &out, jsonUnmarshalOpts); err == nil {
			return out, nil
		}
	}

	var env WireEnvelope
	if err := json.Unmarshal(data, &env, jsonUnmarshalOpts); err != nil {
		return zero, fmt.Errorf("anansi: unmarshal wire envelope: %w", err)
	}
	if env.Version != WireVersion {
		return zero, fmt.Errorf("anansi: unsupported wire version %d (want %d)", env.Version, WireVersion)
	}
	var out T
	if err := json.Unmarshal(env.Payload, &out, jsonUnmarshalOpts); err != nil {
		return zero, fmt.Errorf("anansi: unmarshal wire payload: %w", err)
	}
	return out, nil
}
