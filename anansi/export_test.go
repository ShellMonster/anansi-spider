package anansi

// Test-only white-box probe methods compiled exclusively during `go test` so
// external tests (`package anansi_test`) can assert bounded cache behavior
// without exposing internal metrics on the public `go doc` / pkg.go.dev API.

// CookieJarCount returns the number of currently cached scoped cookie jars.
func (d *HTTPDownloader) CookieJarCount() int {
	return d.cookieJarCount()
}

// ProxyTransportCount returns the number of currently cached per-proxy transports.
func (d *HTTPDownloader) ProxyTransportCount() int {
	return d.proxyTransportCount()
}

// KeyCount returns the total number of tracked keys across all 64 shards.
func (r *MemoryRateLimiter) KeyCount() int {
	return r.keyCount()
}

// SessionCount returns the number of active cached sticky sessions.
func (p *ProfilePicker) SessionCount() int {
	return p.sessionCount()
}
