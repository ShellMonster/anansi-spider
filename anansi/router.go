package anansi

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
)

// DefaultHandler is the HandlerID associated with the Router's default route.
const DefaultHandler HandlerID = ""

// HandlerFunc processes a downloaded Response within an explicit Context and
// request-scoped Scope.
type HandlerFunc func(ctx context.Context, scope *Scope, resp *Response) error

// Spider defines a crawl specification: its unique name, a pull-based seed
// iterator, and route registration.
type Spider interface {
	Name() string
	Seed(ctx context.Context) iter.Seq2[*Request, error]
	Register(r *Router)
}

// SeedRequests returns a reusable pull-based seed iterator yielding defensive
// clones of reqs in order. Nil entries are skipped.
//
// Input requests are cloned via CloneForAttempt at construction and again on
// each yielded element so concurrent or repeated Engine runs never race or
// mutate caller-owned Request structs, Headers, or RawMeta while preserving
// explicit Request.ID values. Always returns a non-nil iterator.
func SeedRequests(reqs ...*Request) iter.Seq2[*Request, error] {
	snapshot := make([]*Request, 0, len(reqs))
	for _, req := range reqs {
		if req != nil {
			snapshot = append(snapshot, req.CloneForAttempt())
		}
	}
	if len(snapshot) == 0 {
		return func(func(*Request, error) bool) {}
	}
	return func(yield func(*Request, error) bool) {
		for _, req := range snapshot {
			if !yield(req.CloneForAttempt(), nil) {
				return
			}
		}
	}
}

// SeedURLs returns a reusable pull-based seed iterator that lazily constructs
// NewRequest(rawURL, opts...) for each URL in urls.
//
// Both urls and opts are cloned at construction time. Each iteration mints a
// fresh UUIDv7 Request.ID (unless overridden by WithID in opts) without
// allocating an intermediate []*Request slice. Empty or malformed URLs are
// yielded unmodified so Engine seed validation applies identically to
// NewRequest. Always returns a non-nil iterator.
func SeedURLs(urls []string, opts ...RequestOption) iter.Seq2[*Request, error] {
	if len(urls) == 0 {
		return func(func(*Request, error) bool) {}
	}
	urlsCopy := slices.Clone(urls)
	optsCopy := slices.Clone(opts)
	return func(yield func(*Request, error) bool) {
		for _, rawURL := range urlsCopy {
			if !yield(NewRequest(rawURL, optsCopy...), nil) {
				return
			}
		}
	}
}

// Validator validates a Response before it is dispatched to a HandlerFunc.
// Returning an error triggers retry, drop, or dead-letter handling according to
// errors.go classification helpers.
type Validator interface {
	Validate(ctx context.Context, resp *Response) error
}

// RequestModifier is an optional interface a Spider may implement to inspect or
// mutate an attempt-scoped Request right before the Engine executes the
// middleware/downloader chain (outside the concurrency slot per Invariant 1).
// Returning a non-nil error skips downloading and routes the request through
// standard Engine error disposition (ErrDrop, Fatal, or retry/dead-letter).
type RequestModifier interface {
	ModifyRequest(ctx context.Context, req *Request) error
}

// LifecycleHooks is an optional interface a Spider may implement to execute
// startup initialization before seeding/workers begin and teardown cleanup
// after Phase 2 graceful draining finishes.
type LifecycleHooks interface {
	OnStart(ctx context.Context) error
	OnEnd(ctx context.Context) error
}

// ExceptionHandler is an optional interface a Spider may implement to inspect,
// mutate, or replace a failed Request right before NackRetry is scheduled.
// Returning a non-nil *Request replaces the Request for the retry; returning a
// non-nil error overrides retry disposition (e.g. ErrDrop, Fatal(err), or
// Retry(err, WithRetryAfter(...))).
type ExceptionHandler interface {
	OnException(ctx context.Context, req *Request, resp *Response, err error) (*Request, error)
}

// FailedHandler is an optional interface a Spider may implement to handle
// terminal failures right before DeadLetterSink persistence.
type FailedHandler interface {
	OnFailed(ctx context.Context, req *Request, resp *Response, err error) error
}

// Route describes a handler binding registered on a Router.
type Route struct {
	ID HandlerID
}

// Router maps Request.Handler IDs to HandlerFunc implementations.
type Router struct {
	handlers       map[HandlerID]HandlerFunc
	defaultHandler HandlerFunc
}

// NewRouter creates an empty Router.
func NewRouter() *Router {
	return &Router{
		handlers: make(map[HandlerID]HandlerFunc),
	}
}

// Handle registers fn for the given HandlerID. Passing DefaultHandler registers
// the default handler.
func (r *Router) Handle(id HandlerID, fn HandlerFunc) Route {
	if id == DefaultHandler {
		return r.Default(fn)
	}
	if r.handlers == nil {
		r.handlers = make(map[HandlerID]HandlerFunc)
	}
	r.handlers[id] = fn
	return Route{ID: id}
}

// Default registers the handler used when Request.Handler is empty.
func (r *Router) Default(fn HandlerFunc) Route {
	r.defaultHandler = fn
	return Route{ID: DefaultHandler}
}

// Lookup resolves id to a HandlerFunc. An empty id resolves to the Default
// handler; a non-empty id requires an exact match and returns (nil, false) if
// missing so the engine can surface ErrHandlerNotFound.
func (r *Router) Lookup(id HandlerID) (HandlerFunc, bool) {
	if r == nil {
		return nil, false
	}
	if id == DefaultHandler {
		if r.defaultHandler == nil {
			return nil, false
		}
		return r.defaultHandler, true
	}
	fn, ok := r.handlers[id]
	if !ok || fn == nil {
		return nil, false
	}
	return fn, true
}

// Routes returns the deterministically sorted list of registered HandlerIDs,
// including DefaultHandler if a default handler is registered.
func (r *Router) Routes() []HandlerID {
	if r == nil {
		return nil
	}
	out := make([]HandlerID, 0, len(r.handlers)+1)
	if r.defaultHandler != nil {
		out = append(out, DefaultHandler)
	}
	for id, fn := range r.handlers {
		if fn != nil {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

// ScopeSink bridges a handler's *Scope calls to the Engine's CommitBarrier,
// ItemBuffer, Frontier, and Downloader.
type ScopeSink interface {
	EmitRequest(req *Request) error
	EmitItem(op WriteOp, item any, updateCols []string) error
	Fetch(ctx context.Context, req *Request) (*Response, error)
	AfterItems(fn func(context.Context) error)
	AfterRequests(fn func(context.Context) error)
}

// Scope provides handler-scoped operations for emitting child requests,
// emitting typed items, performing synchronous sub-fetches, and registering
// post-commit hooks. Scope never stores a context.Context (ADR-05).
type Scope struct {
	req  *Request
	sink ScopeSink
}

// NewScope constructs a Scope bound to req and sink.
func NewScope(req *Request, sink ScopeSink) *Scope {
	return &Scope{
		req:  req,
		sink: sink,
	}
}

// Request returns the current Request being processed by the handler.
func (s *Scope) Request() *Request {
	if s == nil {
		return nil
	}
	return s.req
}

// EmitRequest schedules a child Request through the current lease's
// CommitBarrier.
func (s *Scope) EmitRequest(req *Request) error {
	if s == nil || s.sink == nil {
		return errors.New("anansi: scope has no sink")
	}
	if req == nil {
		return errors.New("anansi: cannot emit nil request")
	}
	if err := validateEmittedRequest(req); err != nil {
		return err
	}
	return s.sink.EmitRequest(req)
}

func validateEmittedRequest(req *Request) error {
	if strings.TrimSpace(req.URL) == "" {
		return errors.New("anansi: cannot emit request with empty URL")
	}
	if _, err := ValidateHTTPURL(req.URL); err != nil {
		return fmt.Errorf("anansi: invalid emitted request URL: %w", err)
	}
	if req.FilterRepeat {
		if _, err := req.Fingerprint(); err != nil {
			return err
		}
	}
	return nil
}

// Fetch executes a synchronous sub-request using the engine's downloader and
// egress pipeline under the explicit ctx.
func (s *Scope) Fetch(ctx context.Context, req *Request) (*Response, error) {
	if s == nil || s.sink == nil {
		return nil, errors.New("anansi: scope has no sink")
	}
	if req == nil {
		return nil, errors.New("anansi: cannot fetch nil request")
	}
	return s.sink.Fetch(ctx, req)
}

// EmitItem emits a typed item for save/upsert persistence via the columnar
// ItemBuffer and Pipeline.
func (s *Scope) EmitItem[T any](item T) error {
	if s == nil || s.sink == nil {
		return errors.New("anansi: scope has no sink")
	}
	return s.sink.EmitItem(OpSave, item, nil)
}

// EmitUpdateItem emits a typed item for partial update persistence, updating
// only the specified updateCols (or all non-key columns if empty).
func (s *Scope) EmitUpdateItem[T any](item T, updateCols ...string) error {
	if s == nil || s.sink == nil {
		return errors.New("anansi: scope has no sink")
	}
	return s.sink.EmitItem(OpUpdate, item, updateCols)
}

// AfterItems registers a callback executed after all items emitted in this
// Scope have been durably committed by the Pipeline.
func (s *Scope) AfterItems(fn func(context.Context) error) {
	if s == nil || s.sink == nil || fn == nil {
		return
	}
	s.sink.AfterItems(fn)
}

// AfterRequests registers a callback executed after all child requests emitted
// in this Scope have been pushed to the Frontier.
func (s *Scope) AfterRequests(fn func(context.Context) error) {
	if s == nil || s.sink == nil || fn == nil {
		return
	}
	s.sink.AfterRequests(fn)
}
