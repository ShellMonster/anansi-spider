package tls

import (
	"fmt"
	"strings"

	"github.com/bogdanfinn/tls-client/profiles"
	utls "github.com/bogdanfinn/utls"
)

func resolveBaseClientProfile(name string) (profiles.ClientProfile, bool) {
	if p, ok := LookupProfile(name); ok {
		if cp, ok := ResolveTLSClientProfile(p.TLSClientKey); ok {
			return cp, true
		}
	}
	return ResolveTLSClientProfile(name)
}

const (
	maxALPNProtocolLen     = 255
	maxALPNProtocolListLen = 65533 // RFC 7301 §3.1: 2-byte extension payload (2 + list) <= 65535
)

func validateALPNProtocols(protos []string) ([]string, error) {
	if len(protos) == 0 {
		return []string{"h2", "http/1.1"}, nil
	}
	out := make([]string, 0, len(protos))
	totalEncoded := 0
	for _, proto := range protos {
		p := strings.TrimSpace(proto)
		if p == "" {
			return nil, fmt.Errorf("%w: ALPNProtocols contains empty protocol", ErrInvalidFingerprint)
		}
		if len(p) > maxALPNProtocolLen {
			return nil, fmt.Errorf("%w: ALPN protocol length %d exceeds RFC 7301 max %d bytes", ErrInvalidFingerprint, len(p), maxALPNProtocolLen)
		}
		totalEncoded += 1 + len(p)
		if totalEncoded > maxALPNProtocolListLen {
			return nil, fmt.Errorf("%w: total ALPN protocol list length %d exceeds RFC 7301 max %d bytes", ErrInvalidFingerprint, totalEncoded, maxALPNProtocolListLen)
		}
		out = append(out, p)
	}
	return out, nil
}

func hasOnlyH3ALPN(protos []string) bool {
	if len(protos) == 0 {
		return false
	}
	for _, proto := range protos {
		if strings.TrimSpace(proto) != "h3" {
			return false
		}
	}
	return true
}

func parseCertCompressionAlgos(algos []string) ([]utls.CertCompressionAlgo, error) {
	if len(algos) == 0 {
		return nil, nil
	}
	out := make([]utls.CertCompressionAlgo, 0, len(algos))
	for _, raw := range algos {
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "brotli":
			out = append(out, utls.CertCompressionBrotli)
		case "zlib":
			out = append(out, utls.CertCompressionZlib)
		case "zstd":
			out = append(out, utls.CertCompressionZstd)
		default:
			return nil, fmt.Errorf("%w: unknown cert compression algorithm %q", ErrInvalidFingerprint, raw)
		}
	}
	return out, nil
}

func validateSupportedVersions(versions []uint16) error {
	if len(versions) == 0 {
		return nil
	}
	nonGREASE := 0
	for _, v := range versions {
		if isGREASEUint16(v) {
			continue
		}
		if !isSupportedTLSVersion(v) {
			return fmt.Errorf("%w: unsupported TLS version 0x%04x (%d) in SupportedVersions (must be 0x0301..0x0304)", ErrInvalidFingerprint, v, v)
		}
		nonGREASE++
	}
	if nonGREASE == 0 {
		return fmt.Errorf("%w: SupportedVersions must contain at least one non-GREASE TLS version", ErrInvalidFingerprint)
	}
	return nil
}

// validateClientHelloID dry-runs bogdanfinn/utls ClientHello state construction
// with panic recovery so any invalid JA3 extension ordering, session extension
// constraint, empty ALPN extension, or utls assertion panic surfaces eagerly as
// ErrInvalidFingerprint instead of crashing or failing during a live TLS handshake.
func validateClientHelloID(clientHelloID utls.ClientHelloID, disableHTTP3 bool) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: utls handshake state panicked: %v", ErrInvalidFingerprint, r)
		}
	}()
	uconn := utls.UClient(nil, &utls.Config{
		ServerName:   "example.com",
		OmitEmptyPsk: true,
	}, clientHelloID, clientHelloID.RandomExtensionOrder, false, disableHTTP3)
	if buildErr := uconn.BuildHandshakeState(); buildErr != nil {
		return fmt.Errorf("%w: build ClientHello state: %w", ErrInvalidFingerprint, buildErr)
	}
	for _, ext := range uconn.Extensions {
		if alpnExt, ok := ext.(*utls.ALPNExtension); ok && len(alpnExt.AlpnProtocols) == 0 {
			return fmt.Errorf("%w: ALPN extension has no protocols remaining", ErrInvalidFingerprint)
		}
	}
	return nil
}
