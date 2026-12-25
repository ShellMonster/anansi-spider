package js

import (
	"context"
	json "encoding/json/v2"
	"fmt"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/grafana/sobek"
)

// Eval executes script in a fresh isolated runtime and exports the result to a
// plain Go value (string, int64, float64, bool, map[string]any, []any, or nil).
// Both script size and exported output size are strictly bounded.
func (s *Sandbox) Eval(ctx context.Context, script string) (any, error) {
	if _, err := s.checkReady(ctx); err != nil {
		return nil, err
	}
	if err := s.checkScriptSize(script); err != nil {
		return nil, err
	}

	var result any
	err := s.run(ctx, func(runCtx context.Context, env *vmEnv) error {
		val, runErr := env.vm.RunString(script)
		if runErr != nil {
			return runErr
		}
		out, expErr := exportValueBounded(runCtx, env, val, s.cfg.maxOutputBytes)
		if expErr != nil {
			return expErr
		}
		result = out
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// EvalJSONBytes executes script in a fresh isolated runtime and serializes the
// result via the sandbox's incremental byte-budgeted Go JSON serializer bounded
// by MaxOutputBytes. Returns ErrValueNotFound when script evaluates to undefined
// or a non-JSON-serializable value (such as a function or symbol).
func (s *Sandbox) EvalJSONBytes(ctx context.Context, script string) ([]byte, error) {
	if _, err := s.checkReady(ctx); err != nil {
		return nil, err
	}
	if err := s.checkScriptSize(script); err != nil {
		return nil, err
	}

	var out []byte
	err := s.run(ctx, func(runCtx context.Context, env *vmEnv) error {
		val, runErr := env.vm.RunString(script)
		if runErr != nil {
			return runErr
		}
		raw, serErr := stringifyBounded(runCtx, env, val, s.cfg.maxOutputBytes)
		if serErr != nil {
			return serErr
		}
		out = raw
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// EvalJSON executes script in s and decodes its JSON result into T using the
// shared anansi.JSONUnmarshalOptions() SSOT codec.
func EvalJSON[T any](ctx context.Context, s *Sandbox, script string) (T, error) {
	var zero T
	raw, err := s.EvalJSONBytes(ctx, script)
	if err != nil {
		return zero, err
	}
	var out T
	if err := json.Unmarshal(raw, &out, anansi.JSONUnmarshalOptions()); err != nil {
		return zero, fmt.Errorf("anansi/js: decode eval JSON: %w", err)
	}
	return out, nil
}

// Call loads script into a fresh isolated runtime, resolves the global function
// named fnName (supporting dotted property paths such as "signer.sign"), invokes
// it with args, and exports the return value bounded by MaxOutputBytes.
func (s *Sandbox) Call(ctx context.Context, script, fnName string, args ...any) (any, error) {
	if _, err := s.checkReady(ctx); err != nil {
		return nil, err
	}
	if err := s.checkScriptSize(script); err != nil {
		return nil, err
	}
	if len(fnName) > s.cfg.maxScriptBytes {
		return nil, fmt.Errorf("%w: function name %d bytes exceeds limit %d", ErrScriptTooLarge, len(fnName), s.cfg.maxScriptBytes)
	}
	trimmedFn := strings.TrimSpace(fnName)
	if trimmedFn == "" {
		return nil, fmt.Errorf("%w: empty function name", ErrNotCallable)
	}

	clonedArgs := make([]any, len(args))
	for i, arg := range args {
		c, err := cloneValue(arg)
		if err != nil {
			return nil, fmt.Errorf("anansi/js: clone arg %d: %w", i, err)
		}
		clonedArgs[i] = c
	}

	var result any
	err := s.run(ctx, func(runCtx context.Context, env *vmEnv) error {
		if _, runErr := env.vm.RunString(script); runErr != nil {
			return runErr
		}
		thisVal, fnVal, err := resolveCallable(env, trimmedFn, s.cfg.maxOutputBytes)
		if err != nil {
			return err
		}
		if fnVal == nil || sobek.IsUndefined(fnVal) || sobek.IsNull(fnVal) {
			return fmt.Errorf("%w: %s", ErrValueNotFound, truncateLabel(trimmedFn))
		}
		callable, ok := sobek.AssertFunction(fnVal)
		if !ok {
			return fmt.Errorf("%w: %s", ErrNotCallable, truncateLabel(trimmedFn))
		}
		jsArgs := make([]sobek.Value, len(clonedArgs))
		for i, a := range clonedArgs {
			jsArgs[i] = env.vm.ToValue(a)
		}
		val, callErr := callable(thisVal, jsArgs...)
		if callErr != nil {
			return callErr
		}
		out, expErr := exportValueBounded(runCtx, env, val, s.cfg.maxOutputBytes)
		if expErr != nil {
			return expErr
		}
		result = out
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func resolveCallable(env *vmEnv, path string, maxBytes int) (thisVal sobek.Value, target sobek.Value, err error) {
	thisVal, target, err = resolvePropertyPath(env.vm, path)
	if err != nil {
		return nil, nil, err
	}
	if (target == nil || sobek.IsUndefined(target)) && isSimpleJSIdentifier(path) {
		val, runErr := env.vm.RunString("(" + path + "\n)")
		if runErr == nil {
			return sobek.Undefined(), val, nil
		}
		if _, ex := extractSobekError(runErr); ex != nil {
			jsErr := materializeException(env, ex, maxBytes)
			if isJSReferenceError(jsErr) {
				return sobek.Undefined(), sobek.Undefined(), nil
			}
			return nil, nil, jsErr
		}
		return nil, nil, runErr
	}
	return thisVal, target, nil
}

func resolvePropertyPath(vm *sobek.Runtime, path string) (thisVal sobek.Value, target sobek.Value, err error) {
	parts := strings.Split(path, ".")
	for _, p := range parts {
		if p == "" {
			return nil, nil, fmt.Errorf("%w: invalid function path %q", ErrNotCallable, truncateLabel(path))
		}
	}
	var current sobek.Value = vm.GlobalObject()
	thisVal = sobek.Undefined()
	var resolveErr error
	ex := vm.Try(func() {
		for i, part := range parts {
			if current == nil || sobek.IsUndefined(current) || sobek.IsNull(current) {
				target = sobek.Undefined()
				return
			}
			obj := current.ToObject(vm)
			next := obj.Get(part)
			if i == len(parts)-1 {
				if i > 0 {
					thisVal = obj
				}
				target = next
				return
			}
			current = next
		}
	})
	if ex != nil {
		return nil, nil, ex
	}
	return thisVal, target, resolveErr
}
