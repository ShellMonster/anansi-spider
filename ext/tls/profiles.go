package tls

import (
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/bogdanfinn/tls-client/profiles"
)

// MetaTLSProfile is a typed anansi.Request metadata key that overrides the
// TLS/HTTP2 profile name (built-in profile, alias, tls-client key, or
// registered custom profile) for an individual Request.
var MetaTLSProfile = anansi.NewMetaKey[string]("_anansi_tls_profile")

// Profile defines a coherent browser TLS, HTTP/2, and HTTP header identity.
// Every built-in profile pairs a verified bogdanfinn/tls-client key (present in
// profiles.MappedTLSClients) with wire header ordering and consistent default
// headers.
type Profile struct {
	// Name is a stable identifier for logging, metrics, and LookupProfile.
	Name string
	// Browser identifies the browser family ("chrome", "firefox", "safari", "android").
	Browser string
	// Mobile reports whether this profile represents a mobile device.
	Mobile bool
	// TLSClientKey is the exact key in github.com/bogdanfinn/tls-client/profiles.MappedTLSClients.
	TLSClientKey string
	// UserAgent is the coherent User-Agent string for this profile.
	UserAgent string
	// HeaderOrder specifies the lowercase HTTP header wire order for fhttp/tls-client.
	HeaderOrder []string
	// PseudoHeaderOrder optionally overrides HTTP/2 pseudo-header order when non-empty.
	PseudoHeaderOrder []string
	// DefaultHeaders holds coherent default headers (e.g., Accept, Accept-Encoding,
	// Accept-Language, Sec-CH-UA* for Chromium, Sec-Fetch-*). Caller-provided
	// headers on anansi.Request always take precedence over DefaultHeaders.
	DefaultHeaders http.Header

	// customClientProfile holds a pre-compiled tls-client ClientProfile built
	// from a CustomFingerprint. When non-nil, tlsClientEngine uses it directly
	// instead of looking up TLSClientKey in profiles.MappedTLSClients.
	customClientProfile *profiles.ClientProfile
	// customPoolKey is the deterministic canonical hash key for pooling custom
	// fingerprints so distinct specs never share a cached tls-client instance.
	customPoolKey string
	// hasOnlyH3ALPN records whether a CustomFingerprint specified only "h3" in
	// ALPNProtocols so clients with HTTP/3 disabled fail fast instead of
	// emitting an RFC 7301-illegal empty ALPN extension.
	hasOnlyH3ALPN bool
	// compiled holds a precompiled read-only fhttp.Header and HeaderOrder
	// template to eliminate per-request map/string allocations.
	compiled *compiledProfileTemplate
}

// Clone returns a deep copy of Profile so callers can safely customize it
// without mutating built-in package variables.
func (p Profile) Clone() Profile {
	cp := p
	cp.compiled = nil
	if p.HeaderOrder != nil {
		cp.HeaderOrder = slices.Clone(p.HeaderOrder)
	}
	if p.PseudoHeaderOrder != nil {
		cp.PseudoHeaderOrder = slices.Clone(p.PseudoHeaderOrder)
	}
	if p.DefaultHeaders != nil {
		cp.DefaultHeaders = p.DefaultHeaders.Clone()
	}
	return cp
}

// isZero reports whether the profile carries neither a custom ClientProfile nor
// a tls-client key.
func (p Profile) isZero() bool {
	return p.customClientProfile == nil && strings.TrimSpace(p.TLSClientKey) == ""
}

// DefaultProfile returns the default desktop Chrome TLS/HTTP2 profile
// (matching tls-client's DefaultClientProfile, Chrome_150).
func DefaultProfile() Profile {
	return ProfileChrome150.Clone()
}

// BuiltinProfiles returns defensive clones of all built-in browser profiles.
func BuiltinProfiles() []Profile {
	out := make([]Profile, len(builtinProfileList))
	for i, p := range builtinProfileList {
		out[i] = p.Clone()
	}
	return out
}

// LookupProfile finds a built-in profile by name, tls-client key, family alias
// ("chrome", "firefox", "safari", "edge", "ios", "android", "crawler"), root
// anansi.BrowserProfile.TLSKey alias, or direct bogdanfinn/tls-client
// MappedTLSClients key, case-insensitively.
func LookupProfile(name string) (Profile, bool) {
	trimmed := strings.TrimSpace(name)
	key := strings.ToLower(trimmed)
	if key == "" {
		return Profile{}, false
	}
	if p, ok := builtinProfileMap[key]; ok {
		return p.Clone(), true
	}
	if exactKey, _, ok := resolveTLSClientProfileWithKey(trimmed); ok {
		return Profile{
			Name:         exactKey,
			TLSClientKey: exactKey,
		}, true
	}
	return Profile{}, false
}

func resolveTLSClientProfileWithKey(key string) (string, profiles.ClientProfile, bool) {
	k := strings.TrimSpace(key)
	if k == "" {
		return "", profiles.ClientProfile{}, false
	}
	if cp, ok := profiles.MappedTLSClients[k]; ok {
		return k, cp, true
	}
	lk := strings.ToLower(k)
	if cp, ok := profiles.MappedTLSClients[lk]; ok {
		return lk, cp, true
	}
	return "", profiles.ClientProfile{}, false
}

// ResolveTLSClientProfile looks up key in profiles.MappedTLSClients.
// It checks exact match first (preserving keys with uppercase suffixes such as
// "chrome_133_PSK") and then lowercase match.
func ResolveTLSClientProfile(key string) (profiles.ClientProfile, bool) {
	_, cp, ok := resolveTLSClientProfileWithKey(key)
	return cp, ok
}

// AvailableTLSClientProfiles returns the sorted list of all profile keys
// registered in the installed bogdanfinn/tls-client version.
func AvailableTLSClientProfiles() []string {
	keys := slices.Collect(maps.Keys(profiles.MappedTLSClients))
	slices.Sort(keys)
	return keys
}
