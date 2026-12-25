package js

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"unicode"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/grafana/sobek"
)

// ExtractGlobalJSON runs script in a fresh isolated sandbox, evaluates expr
// (for example "window.__INITIAL_STATE__" or "__NUXT__"), and serializes the
// resulting value via the captured built-in JSON.stringify bounded by
// MaxOutputBytes.
//
// If expr resolves to undefined, null, an undeclared identifier, or a
// non-JSON-serializable value, ExtractGlobalJSON returns an error wrapping
// ErrValueNotFound.
func (s *Sandbox) ExtractGlobalJSON(ctx context.Context, script, expr string) ([]byte, error) {
	if _, err := s.checkReady(ctx); err != nil {
		return nil, err
	}
	if err := s.checkScriptSize(script); err != nil {
		return nil, err
	}
	trimmedExpr := strings.TrimSpace(expr)
	if trimmedExpr == "" {
		return nil, fmt.Errorf("%w: empty expression", ErrValueNotFound)
	}
	if len(trimmedExpr) > s.cfg.maxScriptBytes {
		return nil, fmt.Errorf("%w: expression exceeds limit %d", ErrScriptTooLarge, s.cfg.maxScriptBytes)
	}

	var out []byte
	err := s.run(ctx, func(env *vmEnv) error {
		if _, runErr := env.vm.RunString(script); runErr != nil {
			return runErr
		}
		val, evalErr := evalExtractExpr(env.vm, trimmedExpr)
		if evalErr != nil {
			return evalErr
		}
		if val == nil || sobek.IsUndefined(val) || sobek.IsNull(val) {
			return fmt.Errorf("%w: %s", ErrValueNotFound, trimmedExpr)
		}
		raw, serErr := stringifyBounded(env, val, s.cfg.maxOutputBytes)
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

// ExtractGlobal runs script in s, extracts expr via ExtractGlobalJSON, and
// decodes the JSON bytes into T using anansi.JSONUnmarshalOptions().
func ExtractGlobal[T any](ctx context.Context, s *Sandbox, script, expr string) (T, error) {
	var zero T
	raw, err := s.ExtractGlobalJSON(ctx, script, expr)
	if err != nil {
		return zero, err
	}
	var out T
	if err := json.Unmarshal(raw, &out, anansi.JSONUnmarshalOptions()); err != nil {
		return zero, fmt.Errorf("anansi/js: decode extracted global %q: %w", expr, err)
	}
	return out, nil
}

// ExtractFirstGlobalJSON scans candidate scripts in order (for example inline
// <script> bodies extracted from an HTML response) and returns the JSON bytes
// from the first script where expr resolves to a non-null, non-undefined value.
//
// Each candidate runs in its own fresh isolated sandbox. Unrelated scripts that
// do not define expr, exceed MaxScriptBytes, or fail due to absent DOM/browser
// globals are skipped. Fatal sandbox/context errors (ErrSandboxClosed,
// context.Canceled, context.DeadlineExceeded, ErrTimeout, ErrOutputTooLarge)
// abort immediately.
func (s *Sandbox) ExtractFirstGlobalJSON(ctx context.Context, scripts []string, expr string) ([]byte, error) {
	ctx, err := s.checkReady(ctx)
	if err != nil {
		return nil, err
	}
	trimmedExpr := strings.TrimSpace(expr)
	if trimmedExpr == "" {
		return nil, fmt.Errorf("%w: empty expression", ErrValueNotFound)
	}
	if len(trimmedExpr) > s.cfg.maxScriptBytes {
		return nil, fmt.Errorf("%w: expression exceeds limit %d", ErrScriptTooLarge, s.cfg.maxScriptBytes)
	}

	for _, script := range scripts {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if s.closed.Load() {
			return nil, ErrSandboxClosed
		}
		if strings.TrimSpace(script) == "" {
			continue
		}
		raw, extractErr := s.ExtractGlobalJSON(ctx, script, trimmedExpr)
		if extractErr == nil {
			return raw, nil
		}
		if isFatalExtractError(extractErr) {
			return nil, extractErr
		}
	}
	return nil, fmt.Errorf("%w: %s", ErrValueNotFound, trimmedExpr)
}

// ExtractFirstGlobal scans scripts via ExtractFirstGlobalJSON and decodes the
// first matching JSON payload into T using anansi.JSONUnmarshalOptions().
func ExtractFirstGlobal[T any](ctx context.Context, s *Sandbox, scripts []string, expr string) (T, error) {
	var zero T
	raw, err := s.ExtractFirstGlobalJSON(ctx, scripts, expr)
	if err != nil {
		return zero, err
	}
	var out T
	if err := json.Unmarshal(raw, &out, anansi.JSONUnmarshalOptions()); err != nil {
		return zero, fmt.Errorf("anansi/js: decode extracted global %q: %w", expr, err)
	}
	return out, nil
}

func evalExtractExpr(vm *sobek.Runtime, expr string) (sobek.Value, error) {
	val, err := vm.RunString("(" + expr + "\n)")
	if err != nil {
		if isJSReferenceError(err) {
			return nil, fmt.Errorf("%w: %s", ErrValueNotFound, expr)
		}
		return nil, err
	}
	return val, nil
}

func isSimpleJSIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		if i == 0 {
			if r != '_' && r != '$' && !unicode.IsLetter(r) {
				return false
			}
			continue
		}
		if r != '_' && r != '$' && !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			return false
		}
	}
	return true
}

func isJSReferenceError(err error) bool {
	var ex *sobek.Exception
	if !errors.As(err, &ex) || ex == nil {
		return false
	}
	val := ex.Value()
	if val == nil {
		return false
	}
	return strings.HasPrefix(val.String(), "ReferenceError:")
}

func isFatalExtractError(err error) bool {
	return errors.Is(err, ErrSandboxClosed) ||
		errors.Is(err, ErrTimeout) ||
		errors.Is(err, ErrOutputTooLarge) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}
