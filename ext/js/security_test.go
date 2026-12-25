package js_test

import (
	"context"
	"errors"
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/ext/js"
	"github.com/grafana/sobek"
)

// Defined types with exported methods (value and pointer receivers) used to
// verify cloneValue never exposes host Go methods into sobek.
type secretInt int

func (s secretInt) Leak() string { return "leaked-int" }

type secretPtrInt int

func (s *secretPtrInt) Leak() string { return "leaked-ptr-int" }

type secretSlice []int

func (s secretSlice) Leak() string { return "leaked-slice" }

type secretMap map[string]int

func (m secretMap) Leak() string { return "leaked-map" }

type secretKey string

func (k secretKey) Leak() string { return "leaked-key" }

type secretStruct struct {
	X int
}

func (s secretStruct) Leak() string { return "leaked-struct" }

// Methodless defined types used to verify cloneValue normalizes them to plain
// built-in Go types that round-trip cleanly in Eval and EvalJSONBytes.
type myInt int
type myStr string
type mySlice []myInt
type myMap map[myStr]myInt

func TestAdversarialExceptionMaterialization(t *testing.T) {
	sb, err := js.New(
		js.WithTimeout(2*time.Second),
		js.WithMaxOutputBytes(4096),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sb.Close()

	ctx := context.Background()

	cases := []struct {
		name         string
		script       string
		wantContains string
		maxErrLen    int
	}{
		{
			name:         "null_proto_object",
			script:       `throw Object.create(null);`,
			wantContains: "[object Object]",
			maxErrLen:    128,
		},
		{
			name:         "infinite_toString_object",
			script:       `throw { toString() { while (true) {} } };`,
			wantContains: "[object Object]",
			maxErrLen:    128,
		},
		{
			name:         "proxy_getPrototypeOf_bomb",
			script:       `let n = 0; throw new Proxy({}, { getPrototypeOf() { if (++n > 2) { while (true) {} } return null; } });`,
			wantContains: "Proxy",
			maxErrLen:    128,
		},
		{
			name:         "revoked_proxy",
			script:       `const r = Proxy.revocable({}, {}); r.revoke(); throw r.proxy;`,
			wantContains: "Proxy",
			maxErrLen:    128,
		},
		{
			name:         "error_getter_bomb",
			script:       `const e = new Error("safe"); Object.defineProperty(e, "message", { get() { while (true) {} } }); throw e;`,
			wantContains: "Error",
			maxErrLen:    128,
		},
		{
			name:         "error_proxy_prototype_bomb",
			script:       `const e = new Error("hi"); Object.setPrototypeOf(e, new Proxy({}, { getPrototypeOf() { while (true) {} } })); throw e;`,
			wantContains: "Error: hi",
			maxErrLen:    128,
		},
		{
			name:         "error_object_message_toString_bomb",
			script:       `const e = new Error(); e.message = { toString() { while (true) {} } }; throw e;`,
			wantContains: "Error",
			maxErrLen:    128,
		},
		{
			name:         "rope_64MiB_string",
			script:       `let s = "x".repeat(1024); for (let i = 0; i < 16; i++) s = s + s; throw s;`,
			wantContains: "...",
			maxErrLen:    600,
		},
		{
			name:         "giant_bigint",
			script:       `throw (1n << 100000000n);`,
			wantContains: "<big.Int>",
			maxErrLen:    128,
		},
		{
			name:         "rope_64MiB_symbol",
			script:       `let s = "x".repeat(1024); for (let i = 0; i < 16; i++) s = s + s; throw Symbol(s);`,
			wantContains: "Symbol(",
			maxErrLen:    600,
		},
		{
			name:         "empty_symbol",
			script:       `throw Symbol();`,
			wantContains: "Symbol()",
			maxErrLen:    128,
		},
		{
			name:         "undefined_primitive",
			script:       `throw undefined;`,
			wantContains: "undefined",
			maxErrLen:    128,
		},
		{
			name:         "null_primitive",
			script:       `throw null;`,
			wantContains: "null",
			maxErrLen:    128,
		},
		{
			name:         "bool_and_number_small_bigint",
			script:       `throw 42n;`,
			wantContains: "42n",
			maxErrLen:    128,
		},
	}

	var collected []error
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			_, evalErr := sb.Eval(ctx, tc.script)
			elapsed := time.Since(start)
			if evalErr == nil {
				t.Fatal("expected error, got nil")
			}
			if elapsed > time.Second {
				t.Fatalf("Eval(%s) took too long: %v", tc.name, elapsed)
			}

			// Live *sobek.Exception must NEVER escape Sandbox.run.
			var rawEx *sobek.Exception
			if errors.As(evalErr, &rawEx) {
				t.Fatalf("live *sobek.Exception escaped Sandbox.run: %T", evalErr)
			}

			// Calling Error() and errors.Is() after Sandbox.run returns must be
			// instant, panic-free, and bounded.
			postStart := time.Now()
			msg := evalErr.Error()
			isNotFound := errors.Is(evalErr, js.ErrValueNotFound)
			if postElapsed := time.Since(postStart); postElapsed > 200*time.Millisecond {
				t.Fatalf("post-run Error()/errors.Is() hung: %v", postElapsed)
			}
			if isNotFound {
				t.Fatalf("unexpected ErrValueNotFound match for %q", msg)
			}
			if len(msg) > tc.maxErrLen {
				t.Fatalf("error message length %d exceeds bound %d: %q", len(msg), tc.maxErrLen, msg)
			}
			if !strings.Contains(msg, tc.wantContains) {
				t.Fatalf("error message %q does not contain %q", msg, tc.wantContains)
			}
			collected = append(collected, evalErr)
		})
	}

	// Concurrent err.Error() and errors.Is() across goroutines under -race.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, e := range collected {
				if e.Error() == "" {
					t.Errorf("empty error string")
				}
				if errors.Is(e, js.ErrValueNotFound) {
					t.Errorf("unexpected ErrValueNotFound match")
				}
			}
		}()
	}
	wg.Wait()

	// ExtractFirstGlobalJSON skips malicious throwing scripts cleanly and finds
	// the valid payload without panicking or hanging.
	scripts := []string{
		`throw Object.create(null);`,
		`throw { toString() { while (true) {} } };`,
		`let n = 0; throw new Proxy({}, { getPrototypeOf() { if (++n > 2) { while (true) {} } return null; } });`,
		`window.__STATE__ = { ok: true };`,
	}
	start := time.Now()
	raw, err := sb.ExtractFirstGlobalJSON(ctx, scripts, "window.__STATE__")
	if err != nil {
		t.Fatalf("ExtractFirstGlobalJSON with malicious preceding scripts: %v", err)
	}
	if string(raw) != `{"ok":true}` {
		t.Fatalf("ExtractFirstGlobalJSON = %s, want {\"ok\":true}", string(raw))
	}
	if time.Since(start) > time.Second {
		t.Fatalf("ExtractFirstGlobalJSON took too long: %v", time.Since(start))
	}

	// ExtractGlobalJSON expression throwing Object.create(null) or Proxy must
	// not panic or hang and must not falsely map to ErrValueNotFound.
	for _, expr := range []string{
		`(() => { throw Object.create(null); })()`,
		`(() => { let n = 0; throw new Proxy({}, { getPrototypeOf() { if (++n > 2) { while (true) {} } return null; } }); })()`,
	} {
		_, exErr := sb.ExtractGlobalJSON(ctx, ``, expr)
		if exErr == nil {
			t.Fatalf("ExtractGlobalJSON(%s) expected error, got nil", expr)
		}
		if errors.Is(exErr, js.ErrValueNotFound) {
			t.Fatalf("ExtractGlobalJSON(%s) falsely matched ErrValueNotFound: %v", expr, exErr)
		}
		_ = exErr.Error()
	}
}

func TestAdversarialBoxedSymbolToPrimitiveBypass(t *testing.T) {
	sb, err := js.New(
		js.WithTimeout(2*time.Second),
		js.WithMaxOutputBytes(256),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sb.Close()

	ctx := context.Background()

	// Normal symbols and empty symbol round-trip cleanly via symbolDesc.
	if got, err := sb.Eval(ctx, `Symbol("hello")`); err != nil || got != "hello" {
		t.Fatalf("Eval(Symbol(hello)) = %v, %v; want hello", got, err)
	}
	if got, err := sb.Eval(ctx, `Symbol()`); err != nil || got != "" {
		t.Fatalf("Eval(Symbol()) = %v, %v; want empty string", got, err)
	}
	if got, err := sb.Eval(ctx, `Object(Symbol())`); err != nil || got != "" {
		t.Fatalf("Eval(Object(Symbol())) = %v, %v; want empty string", got, err)
	}

	// Boxed Object(Symbol("a")) with hostile Symbol.toPrimitive returning 64 MiB
	// rope must NOT invoke toPrimitive or allocate 64 MiB.
	ropeTrap := `(() => {
		const s = Object(Symbol("a"));
		let rope = "x".repeat(1024);
		for (let i = 0; i < 16; i++) rope = rope + rope;
		Object.defineProperty(s, Symbol.toPrimitive, { value: () => rope });
		return s;
	})()`
	start := time.Now()
	got, err := sb.Eval(ctx, ropeTrap)
	if err != nil {
		t.Fatalf("Eval(boxed Symbol 64MiB rope toPrimitive): %v", err)
	}
	if got != "a" {
		t.Fatalf("Eval(boxed Symbol rope trap) = %q, want \"a\"", got)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("boxed Symbol rope trap took too long: %v", elapsed)
	}

	// Boxed Object(Symbol("a")) with hostile Symbol.toPrimitive returning giant
	// BigInt (1n << 20000000n) must NOT invoke toPrimitive or stall on decimal
	// stringification.
	bigIntTrap := `(() => {
		const s = Object(Symbol("a"));
		Object.defineProperty(s, Symbol.toPrimitive, { value: () => (1n << 20000000n) });
		return s;
	})()`
	start = time.Now()
	got, err = sb.Eval(ctx, bigIntTrap)
	if err != nil {
		t.Fatalf("Eval(boxed Symbol giant BigInt toPrimitive): %v", err)
	}
	if got != "a" {
		t.Fatalf("Eval(boxed Symbol giant BigInt trap) = %q, want \"a\"", got)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("boxed Symbol giant BigInt trap took too long: %v", elapsed)
	}

	// Boxed Object(Symbol("a")) with infinite-loop Symbol.toPrimitive must NOT run.
	loopTrap := `(() => {
		const s = Object(Symbol("a"));
		Object.defineProperty(s, Symbol.toPrimitive, { value: () => { while (true) {} } });
		return s;
	})()`
	got, err = sb.Eval(ctx, loopTrap)
	if err != nil || got != "a" {
		t.Fatalf("Eval(boxed Symbol loop trap) = %v, %v; want \"a\"", got, err)
	}
}

func TestAdversarialCloneValueDefinedTypesAndHostMethods(t *testing.T) {
	sbPlain, err := js.New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sbPlain.Close()

	ctx := context.Background()

	ptrVal := secretPtrInt(7)
	var nilSecretPtr *secretInt

	rejected := []struct {
		name string
		val  any
	}{
		{"secret_int_value_method", secretInt(42)},
		{"secret_ptr_int_value", secretPtrInt(7)},
		{"secret_ptr_int_pointer", &ptrVal},
		{"secret_int_nil_pointer", nilSecretPtr},
		{"secret_slice", secretSlice{1, 2, 3}},
		{"secret_map", secretMap{"a": 1}},
		{"secret_struct", secretStruct{X: 1}},
		{"slice_of_secret_int", []secretInt{1, 2}},
		{"empty_slice_of_secret_int", []secretInt{}},
		{"array_of_secret_int", [2]secretInt{1, 2}},
		{"map_of_secret_int", map[string]secretInt{"a": 1}},
		{"empty_map_of_secret_int", map[string]secretInt{}},
		{"map_with_secret_key", map[secretKey]int{"k": 1}},
	}

	for _, tc := range rejected {
		t.Run("globals_"+tc.name, func(t *testing.T) {
			if _, err := js.New(js.WithGlobals(map[string]any{"x": tc.val})); !errors.Is(err, js.ErrInvalidConfig) {
				t.Fatalf("WithGlobals(%s) err = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
		t.Run("call_"+tc.name, func(t *testing.T) {
			if _, err := sbPlain.Call(ctx, `function f(x) { return x; }`, "f", tc.val); !errors.Is(err, js.ErrInvalidConfig) {
				t.Fatalf("Call(%s) err = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}

	// Methodless defined types, time.Duration, time.Time, and *big.Int normalize
	// cleanly with zero exposed Go methods.
	refTime := time.Date(2026, 12, 25, 10, 20, 30, 0, time.UTC)
	sb, err := js.New(js.WithGlobals(map[string]any{
		"num":   myInt(99),
		"dur":   250 * time.Millisecond,
		"str":   myStr("hello"),
		"slice": mySlice{1, 2, 3},
		"mp":    myMap{"k": 7},
		"ts":    refTime,
		"big":   big.NewInt(123456),
		"uptr":  uintptr(17),
	}))
	if err != nil {
		t.Fatalf("New(normalized globals): %v", err)
	}
	defer sb.Close()

	// Verify Eval round-trips.
	if got, err := sb.Eval(ctx, `num`); err != nil || got != int64(99) {
		t.Fatalf("Eval(myInt) = %T(%v), %v; want int64(99)", got, got, err)
	}
	if got, err := sb.Eval(ctx, `dur`); err != nil || got != int64(250*time.Millisecond) {
		t.Fatalf("Eval(time.Duration) = %T(%v), %v; want int64(250000000)", got, got, err)
	}
	if got, err := sb.Eval(ctx, `str`); err != nil || got != "hello" {
		t.Fatalf("Eval(myStr) = %T(%v), %v; want hello", got, got, err)
	}
	if got, err := sb.Eval(ctx, `ts`); err != nil || got != "2026-12-25T10:20:30Z" {
		t.Fatalf("Eval(time.Time) = %T(%v), %v; want RFC3339 string", got, got, err)
	}
	if got, err := sb.Eval(ctx, `uptr`); err != nil || got != int64(17) {
		t.Fatalf("Eval(uintptr) = %T(%v), %v; want int64(17)", got, got, err)
	}
	if got, err := sb.Eval(ctx, `big`); err != nil {
		t.Fatalf("Eval(*big.Int): %v", err)
	} else if bi, ok := got.(*big.Int); !ok || bi.Int64() != 123456 {
		t.Fatalf("Eval(*big.Int) = %T(%v), want *big.Int(123456)", got, got)
	}

	// Verify EvalJSONBytes round-trips for myInt, time.Duration, mySlice, myMap, time.Time.
	if raw, err := sb.EvalJSONBytes(ctx, `({ num, dur, str, slice, mp, ts, uptr })`); err != nil {
		t.Fatalf("EvalJSONBytes(normalized globals): %v", err)
	} else {
		want := `{"num":99,"dur":250000000,"str":"hello","slice":[1,2,3],"mp":{"k":7},"ts":"2026-12-25T10:20:30Z","uptr":17}`
		if string(raw) != want {
			t.Fatalf("EvalJSONBytes = %s, want %s", string(raw), want)
		}
	}

	// Verify NO host Go methods are exposed on any normalized global.
	checks, err := sb.Eval(ctx, `({
		numIsNum: typeof num === "number",
		durIsNum: typeof dur === "number" && typeof dur.Seconds === "undefined" && typeof dur.Milliseconds === "undefined",
		tsIsStr: typeof ts === "string" && typeof ts.Format === "undefined" && typeof ts.UTC === "undefined",
		bigIsBigInt: typeof big === "bigint" && typeof big.SetInt64 === "undefined" && typeof big.Add === "undefined",
		uptrIsNum: typeof uptr === "number"
	})`)
	if err != nil {
		t.Fatalf("Eval(no host methods check): %v", err)
	}
	for k, v := range checks.(map[string]any) {
		if v != true {
			t.Fatalf("host method isolation check %q failed: %#v", k, checks)
		}
	}

	// Also verify Call normalizes myInt and time.Duration arguments cleanly.
	got, err := sbPlain.Call(ctx, `function add(a, b) { return a + b; }`, "add", myInt(99), 250*time.Millisecond)
	if err != nil || got != int64(99+250*time.Millisecond) {
		t.Fatalf("Call(myInt, time.Duration) = %T(%v), %v", got, got, err)
	}
}
