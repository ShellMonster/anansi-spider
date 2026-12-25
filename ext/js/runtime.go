package js

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/grafana/sobek"
)

const (
	// DefaultTimeout is the default hard wall-clock limit per JS evaluation.
	DefaultTimeout = 500 * time.Millisecond

	// DefaultMaxCallStack is the default maximum JS call stack depth.
	DefaultMaxCallStack = 256

	// DefaultMaxScriptBytes is the default maximum input script size (1 MiB).
	DefaultMaxScriptBytes = 1 << 20

	// DefaultMaxOutputBytes is the default maximum output payload size (2 MiB).
	DefaultMaxOutputBytes = 2 << 20
)

// Sentinel errors returned by Sandbox operations.
var (
	ErrSandboxClosed    = errors.New("anansi/js: sandbox closed")
	ErrTimeout          = errors.New("anansi/js: execution timeout")
	ErrScriptTooLarge   = errors.New("anansi/js: script exceeds max bytes")
	ErrOutputTooLarge   = errors.New("anansi/js: output exceeds max bytes")
	ErrValueNotFound    = errors.New("anansi/js: value not found")
	ErrNotCallable      = errors.New("anansi/js: target is not callable")
	ErrInvalidConfig    = errors.New("anansi/js: invalid configuration")
	ErrUnsupportedValue = errors.New("anansi/js: unsupported value")
)

type config struct {
	timeout          time.Duration
	maxCallStack     int
	maxScriptBytes   int
	maxOutputBytes   int
	globals          map[string]any
	safeBrowserStubs bool
	err              error
}

// Option customizes a Sandbox created by New.
type Option func(*config)

// WithTimeout sets the hard wall-clock execution limit enforced via
// sobek.Runtime.Interrupt. Defaults to DefaultTimeout (500ms).
func WithTimeout(d time.Duration) Option {
	return func(c *config) {
		c.timeout = d
	}
}

// WithMaxCallStack sets the maximum JS call stack depth enforced via
// sobek.Runtime.SetMaxCallStackSize. Defaults to DefaultMaxCallStack (256).
func WithMaxCallStack(depth int) Option {
	return func(c *config) {
		c.maxCallStack = depth
	}
}

// WithMaxScriptBytes sets the maximum allowed input script length in bytes.
// Defaults to DefaultMaxScriptBytes (1 MiB).
func WithMaxScriptBytes(n int) Option {
	return func(c *config) {
		c.maxScriptBytes = n
	}
}

// WithMaxOutputBytes sets the maximum allowed output size in bytes for
// Eval, Call, EvalJSONBytes, and ExtractGlobalJSON. Defaults to
// DefaultMaxOutputBytes (2 MiB).
func WithMaxOutputBytes(n int) Option {
	return func(c *config) {
		c.maxOutputBytes = n
	}
}

// WithGlobals sets read-only global bindings injected into every fresh sandbox
// execution. The supplied map and nested maps/slices are defensively cloned at
// construction time and again per execution so mutations never leak across runs
// or back to the caller.
func WithGlobals(globals map[string]any) Option {
	cloned, err := cloneGlobalsMap(globals)
	return func(c *config) {
		if err != nil {
			if c.err == nil {
				c.err = err
			}
			return
		}
		c.globals = cloned
	}
}

// WithSafeBrowserStubs toggles minimal harmless browser global aliases
// (window = self = globalThis) so SSR scripts assigning window.__INITIAL_STATE__
// execute without ReferenceError, without emulating DOM, network, or storage.
// Enabled by default.
func WithSafeBrowserStubs(enabled bool) Option {
	return func(c *config) {
		c.safeBrowserStubs = enabled
	}
}

// Sandbox executes untrusted JavaScript snippets in fresh, bounded, isolated
// pure-Go sobek runtimes. All methods are safe for concurrent use.
type Sandbox struct {
	cfg       config
	closed    atomic.Bool
	closeOnce sync.Once
	closedCh  chan struct{}
}

// New constructs a Sandbox with the provided options.
func New(opts ...Option) (*Sandbox, error) {
	cfg := config{
		timeout:          DefaultTimeout,
		maxCallStack:     DefaultMaxCallStack,
		maxScriptBytes:   DefaultMaxScriptBytes,
		maxOutputBytes:   DefaultMaxOutputBytes,
		safeBrowserStubs: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.err != nil {
		return nil, cfg.err
	}
	if cfg.timeout <= 0 {
		return nil, fmt.Errorf("%w: timeout must be positive (got %v)", ErrInvalidConfig, cfg.timeout)
	}
	if cfg.maxCallStack <= 0 {
		return nil, fmt.Errorf("%w: maxCallStack must be positive (got %d)", ErrInvalidConfig, cfg.maxCallStack)
	}
	if cfg.maxScriptBytes <= 0 {
		return nil, fmt.Errorf("%w: maxScriptBytes must be positive (got %d)", ErrInvalidConfig, cfg.maxScriptBytes)
	}
	if cfg.maxOutputBytes <= 0 {
		return nil, fmt.Errorf("%w: maxOutputBytes must be positive (got %d)", ErrInvalidConfig, cfg.maxOutputBytes)
	}
	return &Sandbox{
		cfg:      cfg,
		closedCh: make(chan struct{}),
	}, nil
}

// Close marks the Sandbox closed, interrupts any in-flight evaluations with
// ErrSandboxClosed, and causes subsequent calls to fail closed immediately.
// Close is idempotent and safe for concurrent use.
func (s *Sandbox) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		close(s.closedCh)
	})
	return nil
}

func (s *Sandbox) checkReady(ctx context.Context) (context.Context, error) {
	if s == nil || s.closed.Load() {
		return nil, ErrSandboxClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return ctx, nil
}

func (s *Sandbox) checkScriptSize(script string) error {
	if len(script) > s.cfg.maxScriptBytes {
		return fmt.Errorf("%w: %d bytes exceeds limit %d", ErrScriptTooLarge, len(script), s.cfg.maxScriptBytes)
	}
	return nil
}

type vmEnv struct {
	vm                 *sobek.Runtime
	isArrayBufferView  sobek.Callable
	stringValueOf      sobek.Callable
	getOwnPropDesc     sobek.Callable
	symbolDesc         sobek.Callable
	dataViewByteLength sobek.Callable
	refErrorProto      *sobek.Object
	closed             *atomic.Bool
}

func captureIntrinsics(vm *sobek.Runtime, closed *atomic.Bool) *vmEnv {
	env := &vmEnv{
		vm:     vm,
		closed: closed,
	}
	if abVal := vm.Get("ArrayBuffer"); abVal != nil && !sobek.IsUndefined(abVal) {
		if abObj := abVal.ToObject(vm); abObj != nil {
			env.isArrayBufferView, _ = sobek.AssertFunction(abObj.Get("isView"))
		}
	}
	if strVal := vm.Get("String"); strVal != nil && !sobek.IsUndefined(strVal) {
		if proto := strVal.ToObject(vm).Get("prototype"); proto != nil && !sobek.IsUndefined(proto) {
			env.stringValueOf, _ = sobek.AssertFunction(proto.ToObject(vm).Get("valueOf"))
		}
	}
	if refErrVal := vm.Get("ReferenceError"); refErrVal != nil && !sobek.IsUndefined(refErrVal) {
		if proto := refErrVal.ToObject(vm).Get("prototype"); proto != nil && !sobek.IsUndefined(proto) {
			env.refErrorProto = proto.ToObject(vm)
		}
	}
	objVal := vm.Get("Object")
	if objVal != nil && !sobek.IsUndefined(objVal) {
		objCtor := objVal.ToObject(vm)
		if getDesc, ok := sobek.AssertFunction(objCtor.Get("getOwnPropertyDescriptor")); ok {
			env.getOwnPropDesc = getDesc
			env.symbolDesc = captureGetter(vm, objCtor, getDesc, "Symbol", "description")
			env.dataViewByteLength = captureGetter(vm, objCtor, getDesc, "DataView", "byteLength")
		}
	}
	return env
}

func captureGetter(vm *sobek.Runtime, objCtor *sobek.Object, getDesc sobek.Callable, ctorName, prop string) sobek.Callable {
	ctorVal := vm.Get(ctorName)
	if ctorVal == nil || sobek.IsUndefined(ctorVal) {
		return nil
	}
	proto := ctorVal.ToObject(vm).Get("prototype")
	if proto == nil || sobek.IsUndefined(proto) {
		return nil
	}
	desc, err := getDesc(objCtor, proto, vm.ToValue(prop))
	if err != nil || desc == nil || sobek.IsUndefined(desc) || sobek.IsNull(desc) {
		return nil
	}
	getter, _ := sobek.AssertFunction(desc.ToObject(vm).Get("get"))
	return getter
}

// run executes fn inside a fresh, isolated sobek.Runtime guarded by a bounded
// interrupt watchdog and panic recovery. The watchdog goroutine is guaranteed
// to exit before run returns.
func (s *Sandbox) run(ctx context.Context, fn func(runCtx context.Context, env *vmEnv) error) (retErr error) {
	ctx, err := s.checkReady(ctx)
	if err != nil {
		return err
	}

	vm := sobek.New()
	vm.SetMaxCallStackSize(s.cfg.maxCallStack)

	// Capture built-in intrinsics before any untrusted script runs so scripts
	// cannot tamper with type checks or primitive unwrapping.
	env := captureIntrinsics(vm, &s.closed)

	if s.cfg.safeBrowserStubs {
		globalObj := vm.GlobalObject()
		if err := globalObj.Set("window", globalObj); err != nil {
			return fmt.Errorf("anansi/js: init window stub: %w", err)
		}
		if err := globalObj.Set("self", globalObj); err != nil {
			return fmt.Errorf("anansi/js: init self stub: %w", err)
		}
	}

	if len(s.cfg.globals) > 0 {
		perRunGlobals, err := cloneGlobalsMap(s.cfg.globals)
		if err != nil {
			return err
		}
		for k, v := range perRunGlobals {
			if err := vm.Set(k, v); err != nil {
				return fmt.Errorf("anansi/js: set global %q: %w", k, err)
			}
		}
	}

	runCtx, cancel := context.WithTimeout(ctx, s.cfg.timeout)
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		select {
		case <-s.closedCh:
			vm.Interrupt(ErrSandboxClosed)
		case <-runCtx.Done():
			if ctxErr := ctx.Err(); ctxErr != nil {
				vm.Interrupt(ctxErr)
			} else {
				vm.Interrupt(ErrTimeout)
			}
		case <-done:
		}
	}()

	// LIFO defer order: panic recovery runs first (while the watchdog is still
	// active so any recovered *sobek.Exception is materialized safely), then
	// watchdog cleanup deterministically stops and joins the watchdog goroutine.
	defer func() {
		close(done)
		wg.Wait()
		cancel()
	}()
	defer func() {
		if r := recover(); r != nil {
			retErr = normalizePanic(r, ctx, runCtx, env, s)
		}
	}()

	if err := fn(runCtx, env); err != nil {
		return normalizeError(err, ctx, runCtx, env, s)
	}
	return nil
}

func normalizeError(err error, ctx, runCtx context.Context, env *vmEnv, s *Sandbox) error {
	if err == nil {
		return nil
	}
	if ie, ex := extractSobekError(err); ie != nil {
		if cause, ok := ie.Value().(error); ok && cause != nil {
			if errors.Is(cause, ErrTimeout) || errors.Is(cause, ErrSandboxClosed) {
				return cause
			}
			return fmt.Errorf("anansi/js: %w", cause)
		}
		if s != nil && s.closed.Load() {
			return ErrSandboxClosed
		}
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: %v", ErrTimeout, ie.Value())
	} else if ex != nil {
		maxBytes := DefaultMaxOutputBytes
		if s != nil {
			maxBytes = s.cfg.maxOutputBytes
		}
		return materializeException(env, ex, maxBytes)
	}
	if errors.Is(err, context.DeadlineExceeded) && (ctx == nil || ctx.Err() == nil) && runCtx != nil && runCtx.Err() != nil {
		if s != nil && s.closed.Load() {
			return ErrSandboxClosed
		}
		return ErrTimeout
	}
	return err
}

func normalizePanic(r any, ctx, runCtx context.Context, env *vmEnv, s *Sandbox) error {
	if err, ok := r.(error); ok {
		return normalizeError(err, ctx, runCtx, env, s)
	}
	if val, ok := r.(sobek.Value); ok {
		maxBytes := DefaultMaxOutputBytes
		if s != nil {
			maxBytes = s.cfg.maxOutputBytes
		}
		return materializeValueException(env, val, maxBytes)
	}
	return fmt.Errorf("anansi/js: panic during execution: %v", r)
}
