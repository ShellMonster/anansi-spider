package rod

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
)

const (
	maxStorageCookies      = 512
	maxStorageLocalEntries = 1024
)

var (
	// ErrInvalidStorageState is returned when a StorageState payload is malformed
	// or exceeds safety bounds.
	ErrInvalidStorageState = errors.New("rod: invalid storage state")

	// ErrStorageStateOriginMismatch is returned when StorageState.LocalStorage
	// cannot be bound to the exact canonical origin of the target URL.
	ErrStorageStateOriginMismatch = errors.New("rod: storage state origin mismatch")
)

// StorageStateMetaKey stores a WireEnvelope-serializable ephemeral StorageState
// inside Request.RawMeta for injection into an isolated incognito BrowserContext.
var StorageStateMetaKey = anansi.NewMetaKey[StorageState]("_anansi_rod_storage_state")

// StorageCookie represents a single browser cookie carried inside StorageState.
type StorageCookie struct {
	Name     string  `json:"name"`
	Value    string  `json:"value"`
	Domain   string  `json:"domain,omitempty"`
	Path     string  `json:"path,omitempty"`
	Expires  float64 `json:"expires,omitzero"`
	HTTPOnly bool    `json:"http_only,omitzero"`
	Secure   bool    `json:"secure,omitzero"`
	SameSite string  `json:"same_site,omitempty"`
}

// StorageState holds ephemeral, per-attempt browser cookies and same-origin
// localStorage entries that can be imported into or exported from an isolated
// incognito BrowserContext without touching shared on-disk Chrome profiles.
type StorageState struct {
	Origin       string            `json:"origin,omitempty"`
	Cookies      []StorageCookie   `json:"cookies,omitempty"`
	LocalStorage map[string]string `json:"local_storage,omitempty"`
}

// WithStorageState attaches state to a Request via StorageStateMetaKey. When
// state carries cookies or localStorage entries and the request does not
// already carry an explicit SessionIDMetaKey, it also stamps a deterministic
// session ID derived from the canonical StorageState SHA-256 digest so response
// caches bypass unauthenticated caching and isolate per-state keys.
func WithStorageState(state StorageState) anansi.RequestOption {
	return func(r *anansi.Request) {
		if r == nil {
			return
		}
		_ = r.SetMeta(StorageStateMetaKey, state)
		if (len(state.Cookies) > 0 || len(state.LocalStorage) > 0) && anansi.RequestSessionID(r) == "" {
			_ = r.SetMeta(anansi.SessionIDMetaKey, "rod-storage:"+storageStateDigest(state)[:32])
		}
	}
}

func storageStateDigest(state StorageState) string {
	h := sha256.New()

	origin := strings.TrimSpace(state.Origin)
	if canon, ok := anansi.CanonicalOrigin(origin); ok {
		origin = canon
	}
	writeHashString(h, "origin", origin)

	if len(state.Cookies) > 0 {
		cookies := make([]StorageCookie, len(state.Cookies))
		for i, c := range state.Cookies {
			c.Domain = strings.ToLower(strings.TrimSpace(c.Domain))
			if norm, ok := normalizeSameSite(c.SameSite); ok {
				c.SameSite = norm
			} else {
				c.SameSite = strings.TrimSpace(c.SameSite)
			}
			if c.Expires == 0 {
				c.Expires = 0
			}
			cookies[i] = c
		}
		slices.SortFunc(cookies, compareStorageCookies)
		writeHashString(h, "cookies", strconv.Itoa(len(cookies)))
		for _, c := range cookies {
			writeHashString(h, "name", c.Name)
			writeHashString(h, "value", c.Value)
			writeHashString(h, "domain", c.Domain)
			writeHashString(h, "path", c.Path)
			writeHashString(h, "expires", strconv.FormatUint(math.Float64bits(c.Expires), 16))
			writeHashString(h, "http_only", strconv.FormatBool(c.HTTPOnly))
			writeHashString(h, "secure", strconv.FormatBool(c.Secure))
			writeHashString(h, "same_site", c.SameSite)
		}
	} else {
		writeHashString(h, "cookies", "0")
	}

	if len(state.LocalStorage) > 0 {
		keys := make([]string, 0, len(state.LocalStorage))
		for k := range state.LocalStorage {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		writeHashString(h, "local_storage", strconv.Itoa(len(keys)))
		for _, k := range keys {
			writeHashString(h, "k", k)
			writeHashString(h, "v", state.LocalStorage[k])
		}
	} else {
		writeHashString(h, "local_storage", "0")
	}

	return hex.EncodeToString(h.Sum(nil))
}

func compareStorageCookies(a, b StorageCookie) int {
	if c := cmp.Compare(a.Name, b.Name); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Domain, b.Domain); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Path, b.Path); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Value, b.Value); c != 0 {
		return c
	}
	if c := cmp.Compare(a.SameSite, b.SameSite); c != 0 {
		return c
	}
	if c := cmp.Compare(math.Float64bits(a.Expires), math.Float64bits(b.Expires)); c != 0 {
		return c
	}
	if a.HTTPOnly != b.HTTPOnly {
		if a.HTTPOnly {
			return 1
		}
		return -1
	}
	if a.Secure != b.Secure {
		if a.Secure {
			return 1
		}
		return -1
	}
	return 0
}

func writeHashString(h hash.Hash, label, val string) {
	_, _ = h.Write([]byte(label))
	_, _ = h.Write([]byte("="))
	_, _ = h.Write([]byte(strconv.Itoa(len(val))))
	_, _ = h.Write([]byte(":"))
	_, _ = h.Write([]byte(val))
	_, _ = h.Write([]byte("\n"))
}

// Validate checks that s has well-formed origin, cookie, and localStorage fields.
func (s StorageState) Validate() error {
	if strings.TrimSpace(s.Origin) != "" {
		if _, ok := anansi.CanonicalOrigin(s.Origin); !ok {
			return fmt.Errorf("%w: invalid origin %q", ErrInvalidStorageState, s.Origin)
		}
	}
	if len(s.Cookies) > maxStorageCookies {
		return fmt.Errorf("%w: cookies count %d exceeds max %d", ErrInvalidStorageState, len(s.Cookies), maxStorageCookies)
	}
	for i, c := range s.Cookies {
		if strings.TrimSpace(c.Name) == "" {
			return fmt.Errorf("%w: cookie[%d] name must not be empty", ErrInvalidStorageState, i)
		}
		if c.SameSite != "" {
			if _, ok := normalizeSameSite(c.SameSite); !ok {
				return fmt.Errorf("%w: cookie[%d] invalid same_site %q", ErrInvalidStorageState, i, c.SameSite)
			}
		}
	}
	if len(s.LocalStorage) > maxStorageLocalEntries {
		return fmt.Errorf("%w: local_storage entries %d exceeds max %d", ErrInvalidStorageState, len(s.LocalStorage), maxStorageLocalEntries)
	}
	return nil
}

func extractStorageState(req *anansi.Request) (StorageState, bool, error) {
	if req == nil || len(req.RawMeta) == 0 {
		return StorageState{}, false, nil
	}
	if _, exists := req.RawMeta[StorageStateMetaKey.Name()]; !exists {
		return StorageState{}, false, nil
	}
	state, ok := req.Meta(StorageStateMetaKey)
	if !ok {
		return StorageState{}, false, fmt.Errorf("%w: failed to decode storage state metadata", ErrInvalidStorageState)
	}
	return state, true, nil
}

// prepareStorageStateForTarget validates state against targetURL using root
// SSOT anansi.CanonicalOrigin, rejects cross-origin LocalStorage injection, and
// filters Cookies strictly to those matching the target host/origin.
func prepareStorageStateForTarget(targetURL string, state StorageState) (
	targetOrigin string,
	scopedCookies []StorageCookie,
	localStorage map[string]string,
	err error,
) {
	if err := state.Validate(); err != nil {
		return "", nil, nil, err
	}
	parsedTarget, err := anansi.ValidateHTTPURL(targetURL)
	if err != nil {
		return "", nil, nil, fmt.Errorf("%w: invalid target URL: %v", ErrInvalidStorageState, err)
	}
	targetOrigin, ok := anansi.CanonicalOrigin(targetURL)
	if !ok {
		return "", nil, nil, fmt.Errorf("%w: target URL has no canonical origin", ErrInvalidStorageState)
	}
	targetHost := anansi.CanonicalHost(parsedTarget.Hostname())
	isHTTPS := strings.EqualFold(parsedTarget.Scheme, "https")

	stateOrigin := ""
	if strings.TrimSpace(state.Origin) != "" {
		stateOrigin, _ = anansi.CanonicalOrigin(state.Origin)
	}

	if len(state.LocalStorage) > 0 {
		if stateOrigin == "" {
			return "", nil, nil, fmt.Errorf("%w: local_storage requires explicit origin matching %q", ErrStorageStateOriginMismatch, targetOrigin)
		}
		if stateOrigin != targetOrigin {
			return "", nil, nil, fmt.Errorf("%w: storage state origin %q does not match target origin %q", ErrStorageStateOriginMismatch, stateOrigin, targetOrigin)
		}
		localStorage = make(map[string]string, len(state.LocalStorage))
		for k, v := range state.LocalStorage {
			localStorage[k] = v
		}
	}

	if len(state.Cookies) > 0 {
		scopedCookies = make([]StorageCookie, 0, len(state.Cookies))
		for _, c := range state.Cookies {
			if strings.TrimSpace(c.Name) == "" {
				continue
			}
			if c.Secure && !isHTTPS {
				continue
			}
			if strings.TrimSpace(c.Domain) == "" {
				// Host-only cookie belongs to stateOrigin when declared; never
				// inject onto a mismatched origin.
				if stateOrigin != "" && stateOrigin != targetOrigin {
					continue
				}
				scopedCookies = append(scopedCookies, c)
				continue
			}
			if !cookieDomainMatchesHost(c.Domain, targetHost) {
				continue
			}
			scopedCookies = append(scopedCookies, c)
		}
	}

	return targetOrigin, scopedCookies, localStorage, nil
}

// cookieDomainMatchesHost reports whether a cookie Domain attribute matches
// targetHost per RFC 6265 domain-matching rules without permitting IP suffix
// matches or cross-domain injection.
func cookieDomainMatchesHost(cookieDomain, targetHost string) bool {
	trimmed := strings.TrimSpace(cookieDomain)
	if trimmed == "" {
		return false
	}
	normDomain := anansi.CanonicalHost(strings.TrimPrefix(trimmed, "."))
	normHost := anansi.CanonicalHost(targetHost)
	if normDomain == "" || normHost == "" {
		return false
	}
	if normHost == normDomain {
		return true
	}
	if net.ParseIP(normHost) != nil || net.ParseIP(normDomain) != nil {
		return false
	}
	return strings.HasSuffix(normHost, "."+normDomain)
}

func normalizeSameSite(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "strict":
		return "Strict", true
	case "lax":
		return "Lax", true
	case "none":
		return "None", true
	default:
		return "", false
	}
}

// buildLocalStorageInitScript generates an EvalOnNewDocument script that
// populates window.localStorage ONLY when the top-level document's canonical
// origin exactly equals expectedOrigin.
func buildLocalStorageInitScript(expectedOrigin string, items map[string]string) (string, error) {
	originJSON, err := json.Marshal(expectedOrigin)
	if err != nil {
		return "", err
	}
	itemsJSON, err := json.Marshal(items)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(`(() => {
		try {
			const expected = %s;
			const proto = String(window.location.protocol || '').toLowerCase();
			const host = String(window.location.hostname || '').toLowerCase().replace(/\.+$/, '');
			let port = String(window.location.port || '');
			if ((proto === 'http:' && port === '80') || (proto === 'https:' && port === '443')) {
				port = '';
			}
			const origin = proto + '//' + host + (port ? ':' + port : '');
			if (window.top !== window.self || origin !== expected) {
				return;
			}
			const items = %s;
			for (const [k, v] of Object.entries(items)) {
				window.localStorage.setItem(k, v);
			}
		} catch (_) {}
	})();`, originJSON, itemsJSON), nil
}

// buildLocalStorageExportScript generates a Runtime.evaluate expression that
// snapshots window.localStorage ONLY when the active document matches
// expectedOrigin.
func buildLocalStorageExportScript(expectedOrigin string) (string, error) {
	originJSON, err := json.Marshal(expectedOrigin)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(`((expected) => {
		try {
			const proto = String(window.location.protocol || '').toLowerCase();
			const host = String(window.location.hostname || '').toLowerCase().replace(/\.+$/, '');
			let port = String(window.location.port || '');
			if ((proto === 'http:' && port === '80') || (proto === 'https:' && port === '443')) {
				port = '';
			}
			const origin = proto + '//' + host + (port ? ':' + port : '');
			if (origin !== expected) {
				return { mismatch: true, origin: origin, items: {} };
			}
			const out = {};
			const ls = window.localStorage;
			for (let i = 0; i < ls.length; i++) {
				const k = ls.key(i);
				if (k !== null) {
					const v = ls.getItem(k);
					out[k] = v === null ? '' : String(v);
				}
			}
			return { mismatch: false, origin: origin, items: out };
		} catch (_) {
			return { mismatch: false, origin: '', items: {} };
		}
	})(%s)`, originJSON), nil
}
