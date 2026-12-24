package tls

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/bogdanfinn/fhttp/http2"
)

const (
	maxHTTP2WindowUpdate = (1 << 31) - 1 // RFC 7540 Section 6.9 (2,147,483,647)
	maxHTTP2StreamID     = (1 << 31) - 1 // RFC 7540 Section 5.1.1
)

// AkamaiH2Spec is the parsed representation of an Akamai HTTP/2 fingerprint:
//
//	SETTINGS|WINDOW_UPDATE|PRIORITIES|PSEUDO_HEADER_ORDER
type AkamaiH2Spec struct {
	Settings          map[http2.SettingID]uint32
	SettingsOrder     []http2.SettingID
	ConnectionFlow    uint32
	Priorities        []http2.Priority
	PseudoHeaderOrder []string
}

// ParseAkamaiH2 parses and strictly validates a 4-field Akamai HTTP/2
// fingerprint string ("SETTINGS|WINDOW_UPDATE|PRIORITIES|PSEUDO_HEADER_ORDER").
//
// Supported syntax:
//   - SETTINGS pairs separated by ";" or "," with ID/value separated by ":" or "=".
//   - WINDOW_UPDATE as a 31-bit unsigned integer ("0" or "00" disables initial WINDOW_UPDATE).
//   - PRIORITIES as "0", empty, or comma-separated "streamID:exclusive:depStreamID:weight"
//     frames (Akamai weight is 1..256 and converted to RFC 7540 zero-indexed uint8 weight-1).
//   - PSEUDO_HEADER_ORDER as 4 unique comma-separated tokens from {m, a, s, p}
//     mapping to {:method, :authority, :scheme, :path}.
func ParseAkamaiH2(akamai string) (*AkamaiH2Spec, error) {
	trimmed := strings.TrimSpace(akamai)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty Akamai H2 string", ErrInvalidFingerprint)
	}

	parts := strings.Split(trimmed, "|")
	if len(parts) != 4 {
		return nil, fmt.Errorf("%w: Akamai H2 must have 4 pipe-separated fields, got %d", ErrInvalidFingerprint, len(parts))
	}

	settings, settingsOrder, err := parseAkamaiSettings(parts[0])
	if err != nil {
		return nil, err
	}

	connFlow, err := parseAkamaiWindowUpdate(parts[1])
	if err != nil {
		return nil, err
	}

	priorities, err := parseAkamaiPriorities(parts[2])
	if err != nil {
		return nil, err
	}

	pseudoOrder, err := parseAkamaiPseudoHeaders(parts[3])
	if err != nil {
		return nil, err
	}

	return &AkamaiH2Spec{
		Settings:          settings,
		SettingsOrder:     settingsOrder,
		ConnectionFlow:    connFlow,
		Priorities:        priorities,
		PseudoHeaderOrder: pseudoOrder,
	}, nil
}

func parseAkamaiSettings(raw string) (map[http2.SettingID]uint32, []http2.SettingID, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, nil, fmt.Errorf("%w: Akamai H2 SETTINGS field is empty", ErrInvalidFingerprint)
	}

	// Normalize "," and ";" pair separators without swallowing empty pairs.
	normalized := strings.ReplaceAll(s, ",", ";")
	pairs := strings.Split(normalized, ";")

	settings := make(map[http2.SettingID]uint32, len(pairs))
	order := make([]http2.SettingID, 0, len(pairs))
	seen := make(map[http2.SettingID]struct{}, len(pairs))

	for _, pair := range pairs {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			return nil, nil, fmt.Errorf("%w: empty Akamai H2 setting pair in %q", ErrInvalidFingerprint, raw)
		}

		var idStr, valStr string
		hasColon := strings.Contains(pair, ":")
		hasEq := strings.Contains(pair, "=")
		switch {
		case hasColon && hasEq:
			return nil, nil, fmt.Errorf("%w: ambiguous Akamai H2 setting separator in %q", ErrInvalidFingerprint, pair)
		case hasColon:
			var ok bool
			idStr, valStr, ok = strings.Cut(pair, ":")
			if !ok || strings.Contains(valStr, ":") {
				return nil, nil, fmt.Errorf("%w: malformed Akamai H2 setting %q", ErrInvalidFingerprint, pair)
			}
		case hasEq:
			var ok bool
			idStr, valStr, ok = strings.Cut(pair, "=")
			if !ok || strings.Contains(valStr, "=") {
				return nil, nil, fmt.Errorf("%w: malformed Akamai H2 setting %q", ErrInvalidFingerprint, pair)
			}
		default:
			return nil, nil, fmt.Errorf("%w: missing Akamai H2 setting delimiter in %q", ErrInvalidFingerprint, pair)
		}

		idVal, err := strconv.ParseUint(strings.TrimSpace(idStr), 10, 16)
		if err != nil || idVal == 0 {
			return nil, nil, fmt.Errorf("%w: invalid Akamai H2 setting ID %q", ErrInvalidFingerprint, idStr)
		}
		settingVal, err := strconv.ParseUint(strings.TrimSpace(valStr), 10, 32)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: invalid Akamai H2 setting value %q", ErrInvalidFingerprint, valStr)
		}

		sid := http2.SettingID(idVal)
		settings[sid] = uint32(settingVal)
		if _, dup := seen[sid]; !dup {
			seen[sid] = struct{}{}
			order = append(order, sid)
		}
	}

	return settings, order, nil
}

func parseAkamaiWindowUpdate(raw string) (uint32, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("%w: Akamai H2 WINDOW_UPDATE field is empty", ErrInvalidFingerprint)
	}
	v, err := strconv.ParseUint(s, 10, 32)
	if err != nil || v > maxHTTP2WindowUpdate {
		return 0, fmt.Errorf("%w: invalid Akamai H2 WINDOW_UPDATE %q", ErrInvalidFingerprint, raw)
	}
	return uint32(v), nil
}

func parseAkamaiPriorities(raw string) ([]http2.Priority, error) {
	s := strings.TrimSpace(raw)
	if s == "" || s == "0" {
		return nil, nil
	}

	frames := strings.Split(s, ",")
	out := make([]http2.Priority, 0, len(frames))
	for _, frame := range frames {
		frame = strings.TrimSpace(frame)
		if frame == "" {
			return nil, fmt.Errorf("%w: empty Akamai H2 priority frame in %q", ErrInvalidFingerprint, raw)
		}
		fields := strings.Split(frame, ":")
		if len(fields) != 4 {
			return nil, fmt.Errorf("%w: Akamai H2 priority frame %q must have 4 colon-separated fields", ErrInvalidFingerprint, frame)
		}

		streamID, err := strconv.ParseUint(strings.TrimSpace(fields[0]), 10, 32)
		if err != nil || streamID == 0 || streamID > maxHTTP2StreamID {
			return nil, fmt.Errorf("%w: invalid Akamai H2 priority streamID %q", ErrInvalidFingerprint, fields[0])
		}

		exclStr := strings.TrimSpace(fields[1])
		var exclusive bool
		switch exclStr {
		case "0":
			exclusive = false
		case "1":
			exclusive = true
		default:
			return nil, fmt.Errorf("%w: invalid Akamai H2 priority exclusive flag %q", ErrInvalidFingerprint, fields[1])
		}

		depID, err := strconv.ParseUint(strings.TrimSpace(fields[2]), 10, 32)
		if err != nil || depID > maxHTTP2StreamID {
			return nil, fmt.Errorf("%w: invalid Akamai H2 priority depStreamID %q", ErrInvalidFingerprint, fields[2])
		}

		// Akamai reports weight in RFC 7540 logical range 1..256; http2.PriorityParam.Weight
		// stores the zero-indexed wire byte (weight - 1).
		weight, err := strconv.ParseUint(strings.TrimSpace(fields[3]), 10, 16)
		if err != nil || weight < 1 || weight > 256 {
			return nil, fmt.Errorf("%w: invalid Akamai H2 priority weight %q (must be 1..256)", ErrInvalidFingerprint, fields[3])
		}

		out = append(out, http2.Priority{
			StreamID: uint32(streamID),
			PriorityParam: http2.PriorityParam{
				StreamDep: uint32(depID),
				Exclusive: exclusive,
				Weight:    uint8(weight - 1),
			},
		})
	}
	return out, nil
}

func parseAkamaiPseudoHeaders(raw string) ([]string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, fmt.Errorf("%w: Akamai H2 pseudo-header order is empty", ErrInvalidFingerprint)
	}
	tokens := strings.Split(s, ",")
	if len(tokens) != 4 {
		return nil, fmt.Errorf("%w: Akamai H2 pseudo-header order must have 4 tokens, got %d", ErrInvalidFingerprint, len(tokens))
	}

	out := make([]string, 0, 4)
	seen := make(map[string]struct{}, 4)
	for _, tok := range tokens {
		t := strings.TrimSpace(tok)
		var hdr string
		switch t {
		case "m":
			hdr = ":method"
		case "a":
			hdr = ":authority"
		case "s":
			hdr = ":scheme"
		case "p":
			hdr = ":path"
		default:
			return nil, fmt.Errorf("%w: unknown Akamai H2 pseudo-header token %q", ErrInvalidFingerprint, tok)
		}
		if _, dup := seen[hdr]; dup {
			return nil, fmt.Errorf("%w: duplicate Akamai H2 pseudo-header token %q", ErrInvalidFingerprint, tok)
		}
		seen[hdr] = struct{}{}
		out = append(out, hdr)
	}
	return out, nil
}
