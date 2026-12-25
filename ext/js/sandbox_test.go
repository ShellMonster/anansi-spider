package js_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/ext/js"
)

func TestSandboxEvalTypesAndJSON(t *testing.T) {
	sb, err := js.New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sb.Close()

	ctx := context.Background()

	tests := []struct {
		name   string
		script string
		check  func(t *testing.T, got any)
	}{
		{
			name:   "int64",
			script: `40 + 2`,
			check: func(t *testing.T, got any) {
				v, ok := got.(int64)
				if !ok || v != 42 {
					t.Fatalf("got %T(%v), want int64(42)", got, got)
				}
			},
		},
		{
			name:   "float64",
			script: `3.5 * 2.25`,
			check: func(t *testing.T, got any) {
				v, ok := got.(float64)
				if !ok || v != 7.875 {
					t.Fatalf("got %T(%v), want float64(7.875)", got, got)
				}
			},
		},
		{
			name:   "string",
			script: `"anansi" + "-" + "spider"`,
			check: func(t *testing.T, got any) {
				if got != "anansi-spider" {
					t.Fatalf("got %T(%v), want anansi-spider", got, got)
				}
			},
		},
		{
			name:   "bool",
			script: `10 > 3`,
			check: func(t *testing.T, got any) {
				if got != true {
					t.Fatalf("got %T(%v), want true", got, got)
				}
			},
		},
		{
			name:   "null_and_undefined",
			script: `null`,
			check: func(t *testing.T, got any) {
				if got != nil {
					t.Fatalf("got %T(%v), want nil", got, got)
				}
			},
		},
		{
			name:   "object_and_array",
			script: `({ id: 7, tags: ["go", "js"], nested: { ok: true } })`,
			check: func(t *testing.T, got any) {
				m, ok := got.(map[string]any)
				if !ok {
					t.Fatalf("got %T, want map[string]any", got)
				}
				if m["id"] != int64(7) {
					t.Fatalf("id = %v, want 7", m["id"])
				}
				tags, ok := m["tags"].([]any)
				if !ok || len(tags) != 2 || tags[0] != "go" || tags[1] != "js" {
					t.Fatalf("tags = %#v", m["tags"])
				}
				nested, ok := m["nested"].(map[string]any)
				if !ok || nested["ok"] != true {
					t.Fatalf("nested = %#v", m["nested"])
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sb.Eval(ctx, tc.script)
			if err != nil {
				t.Fatalf("Eval(%q): %v", tc.script, err)
			}
			tc.check(t, got)
		})
	}

	// EvalJSON[T] with anansi.JSONUnmarshalOptions() supporting time.Duration.
	type payload struct {
		Token   string        `json:"token"`
		Version int           `json:"version"`
		TTL     time.Duration `json:"ttl"`
	}
	decoded, err := js.EvalJSON[payload](ctx, sb, `({ token: "abc123", version: 2, ttl: "250ms" })`)
	if err != nil {
		t.Fatalf("EvalJSON: %v", err)
	}
	if decoded.Token != "abc123" || decoded.Version != 2 || decoded.TTL != 250*time.Millisecond {
		t.Fatalf("unexpected decoded payload: %+v", decoded)
	}

	// EvalJSONBytes returns ErrValueNotFound for undefined.
	if _, err := sb.EvalJSONBytes(ctx, `undefined`); !errors.Is(err, js.ErrValueNotFound) {
		t.Fatalf("EvalJSONBytes(undefined) err = %v, want ErrValueNotFound", err)
	}
}

func TestSandboxCall(t *testing.T) {
	sb, err := js.New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sb.Close()

	ctx := context.Background()

	// Pure-JS token signing / XOR obfuscation decoder.
	script := `
		function signToken(path, ts, secret) {
			const input = path + "|" + ts + "|" + secret;
			let h = 2166136261 >>> 0;
			for (let i = 0; i < input.length; i++) {
				h ^= input.charCodeAt(i);
				h = Math.imul(h, 16777619) >>> 0;
			}
			return h.toString(16).padStart(8, "0");
		}
		const decodeHex = (hex) => {
			let out = "";
			for (let i = 0; i < hex.length; i += 2) {
				out += String.fromCharCode(parseInt(hex.slice(i, i + 2), 16) ^ 0x5a);
			}
			return out;
		};
		window.signer = {
			prefix: "v1:",
			sign(v) { return this.prefix + v.toUpperCase(); }
		};
		const notAFunc = 123;
	`

	sig, err := sb.Call(ctx, script, "signToken", "/api/items", 1700000000, "k9")
	if err != nil {
		t.Fatalf("Call(signToken): %v", err)
	}
	sigStr, ok := sig.(string)
	if !ok || len(sigStr) != 8 {
		t.Fatalf("unexpected signature: %T(%v)", sig, sig)
	}

	// Deterministic across fresh VMs.
	sig2, err := sb.Call(ctx, script, "signToken", "/api/items", 1700000000, "k9")
	if err != nil || sig2 != sig {
		t.Fatalf("non-deterministic signature: %v vs %v (err=%v)", sig2, sig, err)
	}

	// Lexical const arrow function.
	// "hi" XOR 0x5a -> 'h'(0x68)^0x5a=0x32, 'i'(0x69)^0x5a=0x33 -> "3233"
	decoded, err := sb.Call(ctx, script, "decodeHex", "3233")
	if err != nil || decoded != "hi" {
		t.Fatalf("Call(decodeHex) = %v, %v; want hi", decoded, err)
	}

	// Dotted method call preserves `this`.
	dotted, err := sb.Call(ctx, script, "window.signer.sign", "ok")
	if err != nil || dotted != "v1:OK" {
		t.Fatalf("Call(window.signer.sign) = %v, %v; want v1:OK", dotted, err)
	}

	// Missing and non-callable errors.
	if _, err := sb.Call(ctx, script, "doesNotExist"); !errors.Is(err, js.ErrValueNotFound) {
		t.Fatalf("missing fn err = %v, want ErrValueNotFound", err)
	}
	if _, err := sb.Call(ctx, script, "notAFunc"); !errors.Is(err, js.ErrNotCallable) {
		t.Fatalf("non-callable err = %v, want ErrNotCallable", err)
	}

	// Mutating a passed Go map inside JS must not mutate caller's map.
	argMap := map[string]any{"k": "orig"}
	if _, err := sb.Call(ctx, `function mutate(o) { o.k = "pwned"; return o.k; }`, "mutate", argMap); err != nil {
		t.Fatalf("Call(mutate): %v", err)
	}
	if argMap["k"] != "orig" {
		t.Fatalf("caller map was mutated: %v", argMap)
	}
}

func TestExtractGlobalSSRAndErrors(t *testing.T) {
	sb, err := js.New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sb.Close()

	ctx := context.Background()

	type product struct {
		SKU   string  `json:"sku"`
		Price float64 `json:"price"`
	}
	type ssrState struct {
		Title    string    `json:"title"`
		Products []product `json:"products"`
	}

	// Standard window.__INITIAL_STATE__ assignment.
	ssrScript := `
		window.__INITIAL_STATE__ = {
			title: "Catalog",
			products: [
				{ sku: "A1", price: 19.99 },
				{ sku: "B2", price: 49.50 }
			]
		};
	`
	state, err := js.ExtractGlobal[ssrState](ctx, sb, ssrScript, "window.__INITIAL_STATE__")
	if err != nil {
		t.Fatalf("ExtractGlobal: %v", err)
	}
	if state.Title != "Catalog" || len(state.Products) != 2 || state.Products[1].SKU != "B2" {
		t.Fatalf("unexpected SSR state: %+v", state)
	}

	// Nuxt-style IIFE hydration payload.
	nuxtScript := `
		window.__NUXT__ = (function(a, b) {
			return { title: a, products: [{ sku: b, price: 9.5 }] };
		})("NuxtShop", "NX-1");
	`
	nuxtState, err := js.ExtractGlobal[ssrState](ctx, sb, nuxtScript, "window.__NUXT__")
	if err != nil {
		t.Fatalf("ExtractGlobal(NUXT): %v", err)
	}
	if nuxtState.Title != "NuxtShop" || len(nuxtState.Products) != 1 || nuxtState.Products[0].SKU != "NX-1" {
		t.Fatalf("unexpected NUXT state: %+v", nuxtState)
	}

	// Lexical const binding.
	constState, err := js.ExtractGlobal[map[string]int](ctx, sb, `const __DATA__ = { count: 9 };`, "__DATA__")
	if err != nil || constState["count"] != 9 {
		t.Fatalf("ExtractGlobal(const) = %v, %v", constState, err)
	}

	// Tampering with JSON.stringify must NOT hijack output.
	tamperScript := `
		window.__STATE__ = { real: true };
		JSON.stringify = function() { return '{"real":false}'; };
		JSON = null;
	`
	tamperGot, err := js.ExtractGlobal[map[string]bool](ctx, sb, tamperScript, "window.__STATE__")
	if err != nil || !tamperGot["real"] {
		t.Fatalf("JSON.stringify tampering succeeded or failed: %v, %v", tamperGot, err)
	}

	// undefined, null, undeclared -> ErrValueNotFound.
	for _, tc := range []struct {
		name, script, expr string
	}{
		{"undefined_prop", `window.other = 1;`, `window.__INITIAL_STATE__`},
		{"null_prop", `window.__INITIAL_STATE__ = null;`, `window.__INITIAL_STATE__`},
		{"undeclared_ident", `var x = 1;`, `__MISSING__`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := sb.ExtractGlobalJSON(ctx, tc.script, tc.expr); !errors.Is(err, js.ErrValueNotFound) {
				t.Fatalf("got err=%v, want ErrValueNotFound", err)
			}
		})
	}

	// Circular reference fails cleanly without panic.
	circularScript := `window.__CIRC__ = {}; window.__CIRC__.self = window.__CIRC__;`
	if _, err := sb.ExtractGlobalJSON(ctx, circularScript, "window.__CIRC__"); err == nil {
		t.Fatal("expected error for circular reference, got nil")
	}
	if _, err := sb.Eval(ctx, `const a = {}; a.self = a; a`); err == nil {
		t.Fatal("expected Eval error for circular reference, got nil")
	}

	// ExtractFirstGlobal skips unrelated DOM/analytics scripts and returns match.
	scripts := []string{
		`   `,
		`document.documentElement.classList.add("js");`,
		`var unrelated = 123;`,
		ssrScript,
		`window.__INITIAL_STATE__ = { title: "SecondShouldNotBeUsed", products: [] };`,
	}
	first, err := js.ExtractFirstGlobal[ssrState](ctx, sb, scripts, "window.__INITIAL_STATE__")
	if err != nil {
		t.Fatalf("ExtractFirstGlobal: %v", err)
	}
	if first.Title != "Catalog" {
		t.Fatalf("ExtractFirstGlobal title = %q, want Catalog", first.Title)
	}

	if _, err := sb.ExtractFirstGlobalJSON(ctx, []string{`var a = 1;`, `document.title = "x";`}, "window.__MISSING__"); !errors.Is(err, js.ErrValueNotFound) {
		t.Fatalf("ExtractFirstGlobalJSON missing err = %v, want ErrValueNotFound", err)
	}
}

func TestSandboxIsolationAndSecurityDefaults(t *testing.T) {
	callerGlobals := map[string]any{
		"env": "prod",
		"cfg": map[string]any{"retries": 3},
	}
	sb, err := js.New(js.WithGlobals(callerGlobals))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sb.Close()

	// Mutating caller map after New must not affect sandbox.
	callerGlobals["env"] = "mutated-by-caller"
	callerGlobals["cfg"].(map[string]any)["retries"] = 999

	ctx := context.Background()

	// Page A pollutes Object.prototype, window, and injected globals.
	_, err = sb.Eval(ctx, `
		Object.prototype.pwned = 1;
		window.leakedSecret = "top-secret";
		cfg.retries = 0;
		env = "hacked";
		true;
	`)
	if err != nil {
		t.Fatalf("page A eval: %v", err)
	}

	// Page B must observe a completely clean runtime and pristine globals.
	got, err := sb.Eval(ctx, `({
		pwned: ({}).pwned === undefined,
		secret: window.leakedSecret === undefined,
		env: env,
		retries: cfg.retries,
		sameGlobal: window === self && self === globalThis,
		noOS: typeof os === "undefined",
		noFS: typeof fs === "undefined",
		noNet: typeof net === "undefined",
		noHTTP: typeof http === "undefined",
		noRequire: typeof require === "undefined",
		noProcess: typeof process === "undefined",
		noFetch: typeof fetch === "undefined",
		noDocument: typeof document === "undefined"
	})`)
	if err != nil {
		t.Fatalf("page B eval: %v", err)
	}
	m := got.(map[string]any)
	for _, k := range []string{"pwned", "secret", "sameGlobal", "noOS", "noFS", "noNet", "noHTTP", "noRequire", "noProcess", "noFetch", "noDocument"} {
		if m[k] != true {
			t.Fatalf("security/isolation invariant %q failed: %#v", k, m)
		}
	}
	if m["env"] != "prod" || m["retries"] != int64(3) {
		t.Fatalf("globals leaked/mutated: env=%v retries=%v", m["env"], m["retries"])
	}

	// WithSafeBrowserStubs(false) omits window and self.
	sbNoStubs, err := js.New(js.WithSafeBrowserStubs(false))
	if err != nil {
		t.Fatalf("New(noStubs): %v", err)
	}
	defer sbNoStubs.Close()
	res, err := sbNoStubs.Eval(ctx, `typeof window === "undefined" && typeof self === "undefined"`)
	if err != nil || res != true {
		t.Fatalf("WithSafeBrowserStubs(false) got %v, %v; want true", res, err)
	}
}

func TestSandboxTimeoutCancelAndZeroGoroutineLeaks(t *testing.T) {
	sb, err := js.New(js.WithTimeout(40 * time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sb.Close()

	// Warm up runtime before capturing goroutine baseline.
	if _, err := sb.Eval(context.Background(), `1 + 1`); err != nil {
		t.Fatalf("warmup eval: %v", err)
	}
	runtime.GC()
	baseline := runtime.NumGoroutine()

	// Hard wall-clock timeout stops infinite loop promptly.
	start := time.Now()
	_, err = sb.Eval(context.Background(), `while (true) {}`)
	elapsed := time.Since(start)
	if !errors.Is(err, js.ErrTimeout) {
		t.Fatalf("infinite loop err = %v, want ErrTimeout", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("timeout took too long: %v", elapsed)
	}

	// Hostile getter looping forever during export is also interrupted.
	_, err = sb.Eval(context.Background(), `Object.defineProperty({}, "x", { enumerable: true, get() { while (true) {} } })`)
	if !errors.Is(err, js.ErrTimeout) {
		t.Fatalf("hostile getter err = %v, want ErrTimeout", err)
	}

	// Context cancellation stops execution promptly.
	longSB, err := js.New(js.WithTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("New(long): %v", err)
	}
	defer longSB.Close()

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(30*time.Millisecond, cancel)
	start = time.Now()
	_, err = longSB.Eval(ctx, `while (true) {}`)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled eval err = %v, want context.Canceled", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("cancel took too long: %v", time.Since(start))
	}

	// Run a burst of fast evaluations + timeouts and verify no goroutine leaks.
	for i := 0; i < 20; i++ {
		if _, err := sb.Eval(context.Background(), `1 + 2`); err != nil {
			t.Fatalf("burst eval %d: %v", i, err)
		}
	}
	runtime.GC()
	after := runtime.NumGoroutine()
	if after > baseline+2 {
		t.Fatalf("potential goroutine leak: baseline=%d after=%d", baseline, after)
	}
}

func TestSandboxMaxCallStackAndSizeBounds(t *testing.T) {
	sb, err := js.New(
		js.WithMaxCallStack(64),
		js.WithMaxScriptBytes(128),
		js.WithMaxOutputBytes(256),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sb.Close()

	ctx := context.Background()

	// Stack overflow caught safely without crashing.
	if _, err := sb.Eval(ctx, `function f() { return f(); } f()`); err == nil {
		t.Fatal("expected stack overflow error, got nil")
	}

	// MaxScriptBytes enforcement.
	bigScript := strings.Repeat(" ", 129)
	if _, err := sb.Eval(ctx, bigScript); !errors.Is(err, js.ErrScriptTooLarge) {
		t.Fatalf("Eval big script err = %v, want ErrScriptTooLarge", err)
	}
	if _, err := sb.EvalJSONBytes(ctx, bigScript); !errors.Is(err, js.ErrScriptTooLarge) {
		t.Fatalf("EvalJSONBytes big script err = %v, want ErrScriptTooLarge", err)
	}
	if _, err := sb.ExtractGlobalJSON(ctx, bigScript, "window.x"); !errors.Is(err, js.ErrScriptTooLarge) {
		t.Fatalf("ExtractGlobalJSON big script err = %v, want ErrScriptTooLarge", err)
	}

	// MaxOutputBytes enforcement across Eval, EvalJSONBytes, ExtractGlobalJSON, sparse arrays, typed arrays, boxed strings, and multi-byte UTF-8.
	if _, err := sb.Eval(ctx, `"a".repeat(300)`); !errors.Is(err, js.ErrOutputTooLarge) {
		t.Fatalf("Eval big string err = %v, want ErrOutputTooLarge", err)
	}
	if _, err := sb.Eval(ctx, `"中".repeat(100)`); !errors.Is(err, js.ErrOutputTooLarge) {
		t.Fatalf("Eval multi-byte UTF-8 err = %v, want ErrOutputTooLarge", err)
	}
	if _, err := sb.Eval(ctx, `new String("a".repeat(300))`); !errors.Is(err, js.ErrOutputTooLarge) {
		t.Fatalf("Eval boxed string err = %v, want ErrOutputTooLarge", err)
	}
	if _, err := sb.Eval(ctx, `new Array(1000000)`); !errors.Is(err, js.ErrOutputTooLarge) {
		t.Fatalf("Eval sparse array err = %v, want ErrOutputTooLarge", err)
	}
	if _, err := sb.Eval(ctx, `new Uint8Array(1000000)`); !errors.Is(err, js.ErrOutputTooLarge) {
		t.Fatalf("Eval typed array err = %v, want ErrOutputTooLarge", err)
	}
	// Plain objects with numeric "length"/"byteLength" fields must NOT trigger false positives.
	plainObj, err := sb.Eval(ctx, `({ length: 5000, byteLength: 999999 })`)
	if err != nil {
		t.Fatalf("Eval plain object with length/byteLength failed: %v", err)
	}
	if m := plainObj.(map[string]any); m["length"] != int64(5000) || m["byteLength"] != int64(999999) {
		t.Fatalf("unexpected plain object: %#v", m)
	}
	if _, err := sb.EvalJSONBytes(ctx, `({ s: "x".repeat(300) })`); !errors.Is(err, js.ErrOutputTooLarge) {
		t.Fatalf("EvalJSONBytes big output err = %v, want ErrOutputTooLarge", err)
	}
	if _, err := sb.ExtractGlobalJSON(ctx, `window.big = "x".repeat(300);`, `window.big`); !errors.Is(err, js.ErrOutputTooLarge) {
		t.Fatalf("ExtractGlobalJSON big output err = %v, want ErrOutputTooLarge", err)
	}

	// ExtractFirstGlobalJSON aborts immediately on ErrOutputTooLarge.
	_, err = sb.ExtractFirstGlobalJSON(ctx, []string{`window.big = "x".repeat(300);`, `window.big = "ok";`}, `window.big`)
	if !errors.Is(err, js.ErrOutputTooLarge) {
		t.Fatalf("ExtractFirstGlobalJSON big output err = %v, want ErrOutputTooLarge", err)
	}
}

func TestSandboxInvalidConfig(t *testing.T) {
	cyclic := map[string]any{}
	cyclic["self"] = cyclic

	cases := []struct {
		name string
		opt  js.Option
	}{
		{"zero_timeout", js.WithTimeout(0)},
		{"neg_timeout", js.WithTimeout(-time.Second)},
		{"zero_stack", js.WithMaxCallStack(0)},
		{"zero_script_bytes", js.WithMaxScriptBytes(0)},
		{"zero_output_bytes", js.WithMaxOutputBytes(0)},
		{"cyclic_globals", js.WithGlobals(cyclic)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := js.New(tc.opt); !errors.Is(err, js.ErrInvalidConfig) {
				t.Fatalf("New(%s) err = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}
}

func TestSandboxCloseIdempotentAndConcurrentStress(t *testing.T) {
	sb, err := js.New(js.WithTimeout(2 * time.Second))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Concurrent evaluations under -race.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				script := fmt.Sprintf(`window.__S__ = { g: %d, i: %d };`, id, i)
				got, err := js.ExtractGlobal[map[string]int](context.Background(), sb, script, "window.__S__")
				if err != nil {
					t.Errorf("worker %d iter %d: %v", id, i, err)
					return
				}
				if got["g"] != id || got["i"] != i {
					t.Errorf("worker %d iter %d: wrong result %v", id, i, got)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	// Closing interrupts an in-flight infinite loop with ErrSandboxClosed.
	errCh := make(chan error, 1)
	go func() {
		_, evalErr := sb.Eval(context.Background(), `while (true) {}`)
		errCh <- evalErr
	}()
	time.Sleep(25 * time.Millisecond)

	// Idempotent concurrent Close().
	var closeWg sync.WaitGroup
	for i := 0; i < 8; i++ {
		closeWg.Add(1)
		go func() {
			defer closeWg.Done()
			if err := sb.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
	}
	closeWg.Wait()

	if evalErr := <-errCh; !errors.Is(evalErr, js.ErrSandboxClosed) {
		t.Fatalf("in-flight eval after Close err = %v, want ErrSandboxClosed", evalErr)
	}

	// Fail-closed after Close().
	if _, err := sb.Eval(context.Background(), `1 + 1`); !errors.Is(err, js.ErrSandboxClosed) {
		t.Fatalf("Eval after Close err = %v, want ErrSandboxClosed", err)
	}
	if _, err := sb.EvalJSONBytes(context.Background(), `1 + 1`); !errors.Is(err, js.ErrSandboxClosed) {
		t.Fatalf("EvalJSONBytes after Close err = %v, want ErrSandboxClosed", err)
	}
	if _, err := sb.Call(context.Background(), `function f(){return 1}`, "f"); !errors.Is(err, js.ErrSandboxClosed) {
		t.Fatalf("Call after Close err = %v, want ErrSandboxClosed", err)
	}
	if _, err := sb.ExtractGlobalJSON(context.Background(), `window.x = 1;`, "window.x"); !errors.Is(err, js.ErrSandboxClosed) {
		t.Fatalf("ExtractGlobalJSON after Close err = %v, want ErrSandboxClosed", err)
	}
	if _, err := sb.ExtractFirstGlobalJSON(context.Background(), []string{`window.x = 1;`}, "window.x"); !errors.Is(err, js.ErrSandboxClosed) {
		t.Fatalf("ExtractFirstGlobalJSON after Close err = %v, want ErrSandboxClosed", err)
	}
}

func BenchmarkSandboxEval(b *testing.B) {
	sb, err := js.New()
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	defer sb.Close()

	ctx := context.Background()
	script := `(() => { let s = 0; for (let i = 0; i < 32; i++) s += i * 3; return s; })()`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := sb.Eval(ctx, script); err != nil {
			b.Fatalf("Eval: %v", err)
		}
	}
}

func BenchmarkExtractGlobalJSON(b *testing.B) {
	sb, err := js.New()
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	defer sb.Close()

	ctx := context.Background()
	script := `window.__INITIAL_STATE__ = { page: 1, items: [{ id: "sku-1", price: 19.99 }, { id: "sku-2", price: 29.99 }] };`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := sb.ExtractGlobalJSON(ctx, script, "window.__INITIAL_STATE__"); err != nil {
			b.Fatalf("ExtractGlobalJSON: %v", err)
		}
	}
}
