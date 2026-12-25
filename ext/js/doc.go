// Package js provides a pure-Go, zero-CGO, sandboxed lightweight ECMAScript
// evaluator built on github.com/grafana/sobek for Anansi Spider crawlers.
//
// It is designed for low-memory (< 10 MB), fast, bounded JavaScript evaluation
// such as extracting SSR state payloads (window.__INITIAL_STATE__, __NUXT__),
// decoding obfuscated inline scripts, and computing pure-JS signatures or
// tokens without launching a headless Chromium instance.
//
// Security and isolation guarantees:
//   - Every evaluation executes in a fresh, isolated sobek.Runtime with zero
//     cross-page state or prototype-pollution leakage.
//   - Execution time is strictly bounded by both context.Context and the
//     sandbox's hard wall-clock timeout via a deterministically cleaned-up
//     interrupt watchdog (zero goroutine leaks).
//   - Input script size, call stack depth, and output size are bounded.
//   - No host OS, filesystem, network, or Node/DOM APIs are exposed by default;
//     safe browser stubs expose only window = self = globalThis.
package js
