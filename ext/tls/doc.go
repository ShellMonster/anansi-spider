// Package tls provides a TLS and HTTP/2 fingerprint impersonation
// anansi.Downloader backed by github.com/bogdanfinn/tls-client and
// github.com/bogdanfinn/fhttp.
//
// Key capabilities:
//   - 18 verified built-in browser profiles (Chrome, Firefox, Safari, iOS, Android)
//     with coherent User-Agent, default headers, and wire HeaderOrder.
//   - Native Attempt.Profile (*anansi.BrowserProfile) bridge and MetaTLSProfile
//     per-request override so anansi.IdentityMiddleware and ext/tls share a single
//     coherent browser identity without double-picking.
//   - curl_cffi-grade CustomFingerprint support with strict JA3 and Akamai HTTP/2
//     parsers (ParseJA3, ParseAkamaiH2), extension permutation, GREASE, optional
//     HTTP/3 enabling (WithEnableHTTP3), and deterministic canonical pool keys.
//   - Bounded, ref-counted per-(profile, proxy, H3) client pooling with LRU and idle
//     TTL eviction that never closes an in-flight request or active BodyStream.
//   - Pooled multi-encoding response decompression (gzip, deflate zlib/raw, br,
//     zstd) with post-decompression MaxBodyBytes bomb protection and 64 KiB
//     keep-alive drain on close.
//   - Host-bound Attempt.TargetIP direct dialing (preserving cross-host redirects
//     and HTTP/2 reconnects) and a WithDialContext hook for SSRF/custom dialers.
//   - Pure exported IsTLSHandshakeError classifier designed to plug directly
//     into composable fallback downloaders (such as anansi.FallbackDownloader).
package tls
