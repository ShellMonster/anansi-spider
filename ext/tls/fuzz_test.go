package tls

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/bogdanfinn/fhttp/http2"
	utls "github.com/bogdanfinn/utls"
)

func FuzzParseJA3(f *testing.F) {
	seeds := []string{
		"771,4865-4866-4867-49195-49199,0-23-65281-10-11-35-16-5-13-18-51-45-43-27-17513,29-23-24,0",
		"771,4865-4866-4867,2570-0-23-10-11-13-51-43-6682,29-23,0",
		"771,4865,0-10-41,29,0",
		"771,4865,41-0,29,0",                  // PSK not last -> must fail
		"771,4865,0-0,29,0",                   // duplicate extension -> must fail
		"771,4865,2570-6682-10794,29,0",       // >2 GREASE extensions -> must fail
		"768,4865,0,29,0",                     // SSL 3.0 -> must fail
		"773,4865,0,29,0",                     // > TLS 1.3 -> must fail
		"771,,0,29,0",                         // empty ciphers -> must fail
		"771,4865,0,29",                       // 4 fields -> must fail
		"",                                    // empty -> must fail
		"771,4865,0-10,29,256",                // point format > uint8 -> must fail
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, input string) {
		spec1, err1 := ParseJA3(input)
		spec2, err2 := ParseJA3(input)

		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("ParseJA3(%q) nondeterministic error: %v vs %v", input, err1, err2)
		}
		if err1 != nil {
			if !errors.Is(err1, ErrInvalidFingerprint) {
				t.Fatalf("ParseJA3(%q) error %v does not wrap ErrInvalidFingerprint", input, err1)
			}
			return
		}

		// Determinism check.
		if spec1.String() != spec2.String() {
			t.Fatalf("ParseJA3(%q) nondeterministic String(): %q vs %q", input, spec1.String(), spec2.String())
		}

		// Invariants on valid JA3Spec.
		if spec1.TLSVersion < utls.VersionTLS10 || spec1.TLSVersion > utls.VersionTLS13 {
			t.Fatalf("ParseJA3(%q) accepted invalid TLSVersion %d", input, spec1.TLSVersion)
		}
		if len(spec1.Ciphers) == 0 {
			t.Fatalf("ParseJA3(%q) accepted empty ciphers", input)
		}

		greaseCount := 0
		seen := make(map[uint16]struct{}, len(spec1.Extensions))
		for i, ext := range spec1.Extensions {
			if isGREASEUint16(ext) {
				greaseCount++
				continue
			}
			if _, dup := seen[ext]; dup {
				t.Fatalf("ParseJA3(%q) accepted duplicate non-GREASE extension %d", input, ext)
			}
			seen[ext] = struct{}{}
			if ext == utls.ExtensionPreSharedKey && i != len(spec1.Extensions)-1 {
				t.Fatalf("ParseJA3(%q) accepted PSK extension not at end: %v", input, spec1.Extensions)
			}
		}
		if greaseCount > 2 {
			t.Fatalf("ParseJA3(%q) accepted %d GREASE extensions (> 2)", input, greaseCount)
		}

		// Canonical round-trip stability.
		rt, err := ParseJA3(spec1.String())
		if err != nil {
			t.Fatalf("ParseJA3(roundtrip %q) failed: %v", spec1.String(), err)
		}
		if rt.String() != spec1.String() {
			t.Fatalf("roundtrip mismatch: %q vs %q", rt.String(), spec1.String())
		}
	})
}

func FuzzParseAkamaiH2(f *testing.F) {
	seeds := []string{
		"1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p",
		"1=65536,3=100,4=131072,5=16384|12517377|3:0:0:201,5:0:0:101|m,p,a,s",
		"1:65536;4:131072|00||m,s,a,p",
		"1:65536|2147483648|0|m,a,s,p",      // window update > 2^31-1 -> fail
		"1:65536|15663105|3:0:0:0|m,a,s,p",  // weight 0 -> fail
		"1:65536|15663105|3:0:0:257|m,a,s,p", // weight 257 -> fail
		"1:65536|15663105|0|m,a,s,s",        // duplicate pseudo-header -> fail
		"1:65536|15663105|0|m,a,s",          // only 3 pseudo-headers -> fail
		"1:65536=1|15663105|0|m,a,s,p",      // ambiguous delimiter -> fail
		"0:65536|15663105|0|m,a,s,p",        // setting ID 0 -> fail
		"",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	validPseudos := map[string]struct{}{
		":method":    {},
		":authority": {},
		":scheme":    {},
		":path":      {},
	}

	f.Fuzz(func(t *testing.T, input string) {
		spec1, err1 := ParseAkamaiH2(input)
		spec2, err2 := ParseAkamaiH2(input)

		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("ParseAkamaiH2(%q) nondeterministic error: %v vs %v", input, err1, err2)
		}
		if err1 != nil {
			if !errors.Is(err1, ErrInvalidFingerprint) {
				t.Fatalf("ParseAkamaiH2(%q) error %v does not wrap ErrInvalidFingerprint", input, err1)
			}
			return
		}

		// Determinism checks.
		if spec1.ConnectionFlow != spec2.ConnectionFlow ||
			!slices.Equal(spec1.SettingsOrder, spec2.SettingsOrder) ||
			!slices.Equal(spec1.PseudoHeaderOrder, spec2.PseudoHeaderOrder) ||
			len(spec1.Priorities) != len(spec2.Priorities) {
			t.Fatalf("ParseAkamaiH2(%q) nondeterministic output", input)
		}

		// Invariants on valid AkamaiH2Spec.
		if len(spec1.Settings) == 0 || len(spec1.Settings) != len(spec1.SettingsOrder) {
			t.Fatalf("ParseAkamaiH2(%q) invalid settings/order counts: %d vs %d", input, len(spec1.Settings), len(spec1.SettingsOrder))
		}
		for _, id := range spec1.SettingsOrder {
			if id == http2.SettingID(0) {
				t.Fatalf("ParseAkamaiH2(%q) accepted setting ID 0", input)
			}
			if _, ok := spec1.Settings[id]; !ok {
				t.Fatalf("ParseAkamaiH2(%q) SettingsOrder ID %d missing from Settings map", input, id)
			}
		}
		if spec1.ConnectionFlow > maxHTTP2WindowUpdate {
			t.Fatalf("ParseAkamaiH2(%q) ConnectionFlow %d exceeds max %d", input, spec1.ConnectionFlow, maxHTTP2WindowUpdate)
		}
		for _, pr := range spec1.Priorities {
			if pr.StreamID == 0 || pr.StreamID > maxHTTP2StreamID {
				t.Fatalf("ParseAkamaiH2(%q) invalid priority StreamID %d", input, pr.StreamID)
			}
			if pr.PriorityParam.StreamDep > maxHTTP2StreamID {
				t.Fatalf("ParseAkamaiH2(%q) invalid priority StreamDep %d", input, pr.PriorityParam.StreamDep)
			}
		}
		if len(spec1.PseudoHeaderOrder) != 4 {
			t.Fatalf("ParseAkamaiH2(%q) len(PseudoHeaderOrder) = %d, want 4", input, len(spec1.PseudoHeaderOrder))
		}
		seen := make(map[string]struct{}, 4)
		for _, ph := range spec1.PseudoHeaderOrder {
			if _, ok := validPseudos[ph]; !ok {
				t.Fatalf("ParseAkamaiH2(%q) unknown pseudo header %q", input, ph)
			}
			if _, dup := seen[ph]; dup {
				t.Fatalf("ParseAkamaiH2(%q) duplicate pseudo header %q", input, ph)
			}
			seen[ph] = struct{}{}
		}
	})
}

func FuzzCustomFingerprintBuild(f *testing.F) {
	f.Add(
		"771,4865-4866-4867-49195-49199,0-23-65281-10-11-35-16-5-13-18-51-45-43-27-17513,29-23-24,0",
		"1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p",
		false,
		false,
	)
	f.Add(
		"771,4865-4866-4867,0-10-11-13-43-51-45-21,29-23,0",
		"",
		true,
		true,
	)
	f.Add(
		"",
		"1:65536;4:131072|12517377|3:0:0:201|m,p,a,s",
		false,
		false,
	)
	f.Add("771,4865,0-41,29,0", "", false, false)
	f.Add("bad-ja3", "bad-h2", false, false)
	f.Add("", "", false, false)

	f.Fuzz(func(t *testing.T, ja3, akamaiH2 string, permute, grease bool) {
		if len(ja3) > 2048 || len(akamaiH2) > 2048 {
			return
		}
		fp := CustomFingerprint{
			JA3:               ja3,
			AkamaiH2:          akamaiH2,
			PermuteExtensions: permute,
			GREASE:            grease,
		}

		// Must NEVER panic inside uTLS ClientHelloSpec / BuildHandshakeState construction.
		cp, err := fp.BuildClientProfile()
		if err != nil {
			if !errors.Is(err, ErrInvalidFingerprint) {
				t.Fatalf("BuildClientProfile error %v does not wrap ErrInvalidFingerprint", err)
			}
			return
		}

		// Deterministic CanonicalKey on valid CustomFingerprint.
		k1 := fp.CanonicalKey()
		k2 := fp.Clone().CanonicalKey()
		if !strings.HasPrefix(k1, "custom:") || k1 != k2 {
			t.Fatalf("CanonicalKey invariant violated: k1=%q k2=%q", k1, k2)
		}
		if len(cp.GetPseudoHeaderOrder()) == 0 {
			t.Fatalf("valid BuildClientProfile produced empty PseudoHeaderOrder")
		}
	})
}
