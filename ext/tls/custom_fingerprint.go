package tls

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/bogdanfinn/tls-client/profiles"
	utls "github.com/bogdanfinn/utls"
)

// ErrInvalidFingerprint is returned when a JA3 string, Akamai HTTP/2
// fingerprint string, or CustomFingerprint configuration is malformed.
var ErrInvalidFingerprint = errors.New("anansi/tls: invalid custom fingerprint")

// CustomFingerprint defines a curl_cffi-grade custom TLS (JA3) and/or HTTP/2
// (Akamai H2) browser fingerprint that compiles into a bogdanfinn/tls-client
// profiles.ClientProfile.
type CustomFingerprint struct {
	// Name is an optional identifier for logging and profile lookup.
	Name string
	// JA3 is an optional 5-field JA3 fingerprint string. When empty, TLS
	// ClientHello behavior is inherited from BaseProfile (or DefaultClientProfile).
	JA3 string
	// AkamaiH2 is an optional 4-field Akamai HTTP/2 fingerprint string. When
	// empty, HTTP/2 settings are inherited from BaseProfile (or DefaultClientProfile).
	AkamaiH2 string
	// ALPNProtocols configures the TLS ALPN extension protocols (default ["h2", "http/1.1"]).
	ALPNProtocols []string
	// PermuteExtensions enables Chrome-style TLS extension order randomization
	// per connection while keeping GREASE, padding, and PSK fixed.
	PermuteExtensions bool
	// GREASE enables TLS GREASE injection for cipher suites, supported groups,
	// supported versions, key shares, and framing GREASE extensions.
	GREASE bool
	// CertCompressionAlgos specifies RFC 8879 certificate compression algorithms
	// ("brotli", "zlib", "zstd") when extension 27 is present in JA3.
	CertCompressionAlgos []string
	// SignatureAlgorithms overrides the signature_algorithms (extension 13) list.
	SignatureAlgorithms []uint16
	// SupportedVersions overrides the supported_versions (extension 43) list.
	SupportedVersions []uint16
	// RecordSizeLimit sets RFC 8449 record_size_limit (extension 28) when present.
	RecordSizeLimit uint16
	// HeaderOrder optionally specifies lowercase HTTP wire header ordering.
	HeaderOrder []string
	// DefaultHeaders optionally supplies coherent default HTTP headers.
	DefaultHeaders http.Header
	// BaseProfile optionally names a built-in or MappedTLSClients profile to
	// inherit defaults from when only overriding JA3 or AkamaiH2.
	BaseProfile string
}

// Clone returns a deep copy of fp.
func (fp CustomFingerprint) Clone() CustomFingerprint {
	cp := fp
	if fp.ALPNProtocols != nil {
		cp.ALPNProtocols = slices.Clone(fp.ALPNProtocols)
	}
	if fp.CertCompressionAlgos != nil {
		cp.CertCompressionAlgos = slices.Clone(fp.CertCompressionAlgos)
	}
	if fp.SignatureAlgorithms != nil {
		cp.SignatureAlgorithms = slices.Clone(fp.SignatureAlgorithms)
	}
	if fp.SupportedVersions != nil {
		cp.SupportedVersions = slices.Clone(fp.SupportedVersions)
	}
	if fp.HeaderOrder != nil {
		cp.HeaderOrder = slices.Clone(fp.HeaderOrder)
	}
	if fp.DefaultHeaders != nil {
		cp.DefaultHeaders = fp.DefaultHeaders.Clone()
	}
	return cp
}

// CanonicalKey computes a deterministic SHA-256 pool key over all TLS and
// HTTP/2 fingerprint-affecting fields so distinct CustomFingerprints never
// share a cached tls_client.HttpClient.
func (fp CustomFingerprint) CanonicalKey() string {
	h := sha256.New()
	writeField := func(label, val string) {
		_, _ = h.Write([]byte(label))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(val))
		_, _ = h.Write([]byte{'\n'})
	}

	writeField("base", strings.ToLower(strings.TrimSpace(fp.BaseProfile)))
	writeField("ja3", strings.TrimSpace(fp.JA3))
	writeField("h2", strings.TrimSpace(fp.AkamaiH2))

	alpn := fp.ALPNProtocols
	if len(alpn) == 0 {
		alpn = []string{"h2", "http/1.1"}
	}
	writeField("alpn", strings.Join(alpn, ","))
	writeField("permute", strconv.FormatBool(fp.PermuteExtensions))
	writeField("grease", strconv.FormatBool(fp.GREASE))

	comp := make([]string, len(fp.CertCompressionAlgos))
	for i, c := range fp.CertCompressionAlgos {
		comp[i] = strings.ToLower(strings.TrimSpace(c))
	}
	writeField("certcomp", strings.Join(comp, ","))
	writeField("sigalgs", joinUint16Dash(fp.SignatureAlgorithms))
	writeField("versions", joinUint16Dash(fp.SupportedVersions))
	writeField("recsize", strconv.FormatUint(uint64(fp.RecordSizeLimit), 10))

	return "custom:" + hex.EncodeToString(h.Sum(nil))
}

// BuildClientProfile validates fp and translates it into a bogdanfinn/tls-client
// profiles.ClientProfile using bogdanfinn/utls ClientHelloSpec and fhttp/http2
// frame parameters.
func (fp CustomFingerprint) BuildClientProfile() (profiles.ClientProfile, error) {
	return fp.buildClientProfile(false)
}

func (fp CustomFingerprint) buildClientProfile(disableHTTP3 bool) (profiles.ClientProfile, error) {
	hasJA3 := strings.TrimSpace(fp.JA3) != ""
	hasH2 := strings.TrimSpace(fp.AkamaiH2) != ""
	hasBase := strings.TrimSpace(fp.BaseProfile) != ""
	if !hasJA3 && !hasH2 && !hasBase {
		return profiles.ClientProfile{}, fmt.Errorf("%w: CustomFingerprint requires at least one of JA3, AkamaiH2, or BaseProfile", ErrInvalidFingerprint)
	}

	baseCP := profiles.DefaultClientProfile
	if hasBase {
		resolved, ok := resolveBaseClientProfile(fp.BaseProfile)
		if !ok {
			return profiles.ClientProfile{}, fmt.Errorf("%w: %w: %q", ErrInvalidFingerprint, ErrUnknownProfile, fp.BaseProfile)
		}
		baseCP = resolved
	}

	alpn, err := validateALPNProtocols(fp.ALPNProtocols)
	if err != nil {
		return profiles.ClientProfile{}, err
	}
	if disableHTTP3 && hasOnlyH3ALPN(fp.ALPNProtocols) {
		return profiles.ClientProfile{}, fmt.Errorf("%w: ALPNProtocols must contain at least one non-h3 protocol when HTTP/3 is disabled", ErrInvalidFingerprint)
	}

	certCompAlgos, err := parseCertCompressionAlgos(fp.CertCompressionAlgos)
	if err != nil {
		return profiles.ClientProfile{}, err
	}

	if err := validateSupportedVersions(fp.SupportedVersions); err != nil {
		return profiles.ClientProfile{}, err
	}

	var clientHelloID utls.ClientHelloID
	if hasJA3 {
		ja3Spec, err := ParseJA3(fp.JA3)
		if err != nil {
			return profiles.ClientProfile{}, err
		}
		clientHelloID = buildJA3ClientHelloID(fp, ja3Spec, alpn, certCompAlgos)
	} else {
		clientHelloID = baseCP.GetClientHelloId()
		if fp.PermuteExtensions {
			baseID := clientHelloID
			clientHelloID = utls.ClientHelloID{
				Client:               "Custom",
				Version:              fp.CanonicalKey()[7:19],
				RandomExtensionOrder: true,
				SpecFactory: func() (utls.ClientHelloSpec, error) {
					spec, err := baseID.ToSpec()
					if err != nil {
						spec, err = utls.UTLSIdToSpec(baseID)
						if err != nil {
							return utls.ClientHelloSpec{}, err
						}
					}
					spec.Extensions = utls.ShuffleChromeTLSExtensions(spec.Extensions)
					return spec, nil
				},
			}
		}
	}

	if err := validateClientHelloID(clientHelloID, disableHTTP3); err != nil {
		return profiles.ClientProfile{}, err
	}

	// Start with HTTP/2 and HTTP/3 parameters from baseCP, then apply AkamaiH2 overrides.
	settings := baseCP.GetSettings()
	settingsOrder := baseCP.GetSettingsOrder()
	pseudoHeaderOrder := baseCP.GetPseudoHeaderOrder()
	connectionFlow := baseCP.GetConnectionFlow()
	priorities := baseCP.GetPriorities()
	headerPriority := baseCP.GetHeaderPriority()
	streamID := baseCP.GetStreamID()
	allowHTTP := baseCP.GetAllowHTTP()
	http3Settings := baseCP.GetHttp3Settings()
	http3SettingsOrder := baseCP.GetHttp3SettingsOrder()
	http3PriorityParam := baseCP.GetHttp3PriorityParam()
	http3PseudoHeaderOrder := baseCP.GetHttp3PseudoHeaderOrder()
	http3SendGreaseFrames := baseCP.GetHttp3SendGreaseFrames()

	if hasH2 {
		h2Spec, err := ParseAkamaiH2(fp.AkamaiH2)
		if err != nil {
			return profiles.ClientProfile{}, err
		}
		settings = h2Spec.Settings
		settingsOrder = h2Spec.SettingsOrder
		pseudoHeaderOrder = h2Spec.PseudoHeaderOrder
		connectionFlow = h2Spec.ConnectionFlow
		priorities = h2Spec.Priorities
		headerPriority = nil
		streamID = 0
	}

	return profiles.NewClientProfile(
		clientHelloID,
		settings,
		settingsOrder,
		pseudoHeaderOrder,
		connectionFlow,
		priorities,
		headerPriority,
		streamID,
		allowHTTP,
		http3Settings,
		http3SettingsOrder,
		http3PriorityParam,
		http3PseudoHeaderOrder,
		http3SendGreaseFrames,
	), nil
}

// toProfile compiles fp into an internal Profile carrying the pre-built
// ClientProfile and canonical pool key.
func (fp CustomFingerprint) toProfile() (Profile, error) {
	return fp.toProfileWithDisableH3(true)
}

func (fp CustomFingerprint) toProfileWithDisableH3(disableHTTP3 bool) (Profile, error) {
	cp, err := fp.buildClientProfile(disableHTTP3)
	if err != nil {
		return Profile{}, err
	}

	canonicalKey := fp.CanonicalKey()

	var p Profile
	if strings.TrimSpace(fp.BaseProfile) != "" {
		if base, ok := LookupProfile(fp.BaseProfile); ok {
			p = base
		}
	}

	name := strings.TrimSpace(fp.Name)
	if name == "" {
		if p.Name != "" {
			name = p.Name + "_custom"
		} else {
			name = "custom_" + canonicalKey[7:19]
		}
	}
	p.Name = name
	p.TLSClientKey = ""
	p.customClientProfile = &cp
	p.customPoolKey = canonicalKey
	p.hasOnlyH3ALPN = hasOnlyH3ALPN(fp.ALPNProtocols)

	if len(fp.HeaderOrder) > 0 {
		order := make([]string, 0, len(fp.HeaderOrder))
		for _, h := range fp.HeaderOrder {
			lh := strings.ToLower(strings.TrimSpace(h))
			if lh != "" {
				order = append(order, lh)
			}
		}
		p.HeaderOrder = order
	}

	if fp.DefaultHeaders != nil {
		if p.DefaultHeaders == nil {
			p.DefaultHeaders = make(http.Header, len(fp.DefaultHeaders))
		}
		for k, vals := range fp.DefaultHeaders {
			p.DefaultHeaders[http.CanonicalHeaderKey(k)] = slices.Clone(vals)
		}
		if ua := fp.DefaultHeaders.Get("User-Agent"); ua != "" {
			p.UserAgent = ua
		}
	}

	if pOrder := cp.GetPseudoHeaderOrder(); len(pOrder) > 0 {
		p.PseudoHeaderOrder = slices.Clone(pOrder)
	}

	p.compileTemplate()
	return p, nil
}
