package tls

import (
	"fmt"
	"strconv"
	"strings"

	utls "github.com/bogdanfinn/utls"
)

// JA3Spec is the parsed representation of a 5-field JA3 TLS fingerprint:
//
//	TLSVersion,Ciphers,Extensions,Curves,PointFormats
type JA3Spec struct {
	TLSVersion   uint16
	Ciphers      []uint16
	Extensions   []uint16
	Curves       []uint16
	PointFormats []uint8
}

// String formats s back into a canonical 5-field JA3 string.
func (s *JA3Spec) String() string {
	if s == nil {
		return ""
	}
	return strings.Join([]string{
		strconv.FormatUint(uint64(s.TLSVersion), 10),
		joinUint16Dash(s.Ciphers),
		joinUint16Dash(s.Extensions),
		joinUint16Dash(s.Curves),
		joinUint8Dash(s.PointFormats),
	}, ",")
}

// ParseJA3 parses and strictly validates a 5-field JA3 string
// ("TLSVersion,Ciphers,Extensions,Curves,PointFormats").
// Malformed inputs or out-of-range numeric values return ErrInvalidFingerprint.
func ParseJA3(ja3 string) (*JA3Spec, error) {
	trimmed := strings.TrimSpace(ja3)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty JA3 string", ErrInvalidFingerprint)
	}

	parts := strings.Split(trimmed, ",")
	if len(parts) != 5 {
		return nil, fmt.Errorf("%w: JA3 must have 5 comma-separated fields, got %d", ErrInvalidFingerprint, len(parts))
	}

	if parts[0] == "" {
		return nil, fmt.Errorf("%w: JA3 TLS version is empty", ErrInvalidFingerprint)
	}
	tlsVer, err := strconv.ParseUint(parts[0], 10, 16)
	if err != nil || !isSupportedTLSVersion(uint16(tlsVer)) {
		return nil, fmt.Errorf("%w: invalid JA3 TLS version %q (must be 769..772)", ErrInvalidFingerprint, parts[0])
	}

	if parts[1] == "" {
		return nil, fmt.Errorf("%w: JA3 ciphers list is empty", ErrInvalidFingerprint)
	}
	ciphers, err := parseUint16DashList(parts[1], "cipher")
	if err != nil {
		return nil, err
	}

	extensions, err := parseOptionalUint16DashList(parts[2], "extension")
	if err != nil {
		return nil, err
	}
	greaseExtCount := 0
	seenExts := make(map[uint16]struct{}, len(extensions))
	for i, extID := range extensions {
		if isGREASEUint16(extID) {
			greaseExtCount++
			if greaseExtCount > 2 {
				return nil, fmt.Errorf("%w: JA3 contains more than 2 GREASE extensions", ErrInvalidFingerprint)
			}
			continue
		}
		if _, dup := seenExts[extID]; dup {
			return nil, fmt.Errorf("%w: JA3 contains duplicate extension %d", ErrInvalidFingerprint, extID)
		}
		seenExts[extID] = struct{}{}
		if extID == utls.ExtensionPreSharedKey && i != len(extensions)-1 {
			return nil, fmt.Errorf("%w: JA3 pre_shared_key extension (%d) must be the final extension", ErrInvalidFingerprint, utls.ExtensionPreSharedKey)
		}
	}

	curves, err := parseOptionalUint16DashList(parts[3], "curve")
	if err != nil {
		return nil, err
	}

	pointFormats, err := parseOptionalUint8DashList(parts[4], "point format")
	if err != nil {
		return nil, err
	}

	return &JA3Spec{
		TLSVersion:   uint16(tlsVer),
		Ciphers:      ciphers,
		Extensions:   extensions,
		Curves:       curves,
		PointFormats: pointFormats,
	}, nil
}

func parseOptionalUint16DashList(raw, field string) ([]uint16, error) {
	if raw == "" {
		return nil, nil
	}
	return parseUint16DashList(raw, field)
}

func parseUint16DashList(raw, field string) ([]uint16, error) {
	tokens := strings.Split(raw, "-")
	out := make([]uint16, 0, len(tokens))
	for _, tok := range tokens {
		if tok == "" {
			return nil, fmt.Errorf("%w: empty JA3 %s token in %q", ErrInvalidFingerprint, field, raw)
		}
		v, err := strconv.ParseUint(tok, 10, 16)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid JA3 %s value %q", ErrInvalidFingerprint, field, tok)
		}
		out = append(out, uint16(v))
	}
	return out, nil
}

func parseOptionalUint8DashList(raw, field string) ([]uint8, error) {
	if raw == "" {
		return nil, nil
	}
	tokens := strings.Split(raw, "-")
	out := make([]uint8, 0, len(tokens))
	for _, tok := range tokens {
		if tok == "" {
			return nil, fmt.Errorf("%w: empty JA3 %s token in %q", ErrInvalidFingerprint, field, raw)
		}
		v, err := strconv.ParseUint(tok, 10, 8)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid JA3 %s value %q", ErrInvalidFingerprint, field, tok)
		}
		out = append(out, uint8(v))
	}
	return out, nil
}

func joinUint16Dash(vals []uint16) string {
	if len(vals) == 0 {
		return ""
	}
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = strconv.FormatUint(uint64(v), 10)
	}
	return strings.Join(parts, "-")
}

func joinUint8Dash(vals []uint8) string {
	if len(vals) == 0 {
		return ""
	}
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = strconv.FormatUint(uint64(v), 10)
	}
	return strings.Join(parts, "-")
}

func isGREASEUint16(v uint16) bool {
	return (v&0x0f0f) == 0x0a0a && (v>>8) == (v&0xff)
}

func isSupportedTLSVersion(v uint16) bool {
	return v >= utls.VersionTLS10 && v <= utls.VersionTLS13
}
