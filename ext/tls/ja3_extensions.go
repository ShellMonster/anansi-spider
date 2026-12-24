package tls

import (
	"crypto/sha256"
	"slices"
	"strings"

	utls "github.com/bogdanfinn/utls"
)

const defaultRecordLimit = 16385 // Firefox default record_size_limit (0x4001)

var (
	defaultSignatureAlgorithms = []utls.SignatureScheme{
		utls.ECDSAWithP256AndSHA256,
		utls.PSSWithSHA256,
		utls.PKCS1WithSHA256,
		utls.ECDSAWithP384AndSHA384,
		utls.PSSWithSHA384,
		utls.PKCS1WithSHA384,
		utls.PSSWithSHA512,
		utls.PKCS1WithSHA512,
		utls.PKCS1WithSHA1,
	}

	defaultDelegatedCredAlgos = []utls.SignatureScheme{
		utls.ECDSAWithP256AndSHA256,
		utls.ECDSAWithP384AndSHA384,
		utls.ECDSAWithP521AndSHA512,
		utls.ECDSAWithSHA1,
	}
)

func buildJA3ClientHelloID(
	fp CustomFingerprint,
	ja3Spec *JA3Spec,
	alpn []string,
	certCompAlgos []utls.CertCompressionAlgo,
) utls.ClientHelloID {
	// Snapshot immutable slices so SpecFactory is race-free across concurrent handshakes.
	ciphers := make([]uint16, 0, len(ja3Spec.Ciphers)+1)
	hasGREASECipher := false
	for _, c := range ja3Spec.Ciphers {
		if isGREASEUint16(c) {
			hasGREASECipher = true
			ciphers = append(ciphers, utls.GREASE_PLACEHOLDER)
		} else {
			ciphers = append(ciphers, c)
		}
	}
	if fp.GREASE && !hasGREASECipher {
		ciphers = append([]uint16{utls.GREASE_PLACEHOLDER}, ciphers...)
	}

	curves := make([]utls.CurveID, 0, len(ja3Spec.Curves)+1)
	hasGREASECurve := false
	for _, c := range ja3Spec.Curves {
		if isGREASEUint16(c) {
			hasGREASECurve = true
			curves = append(curves, utls.CurveID(utls.GREASE_PLACEHOLDER))
		} else {
			curves = append(curves, utls.CurveID(c))
		}
	}
	if fp.GREASE && !hasGREASECurve {
		curves = append([]utls.CurveID{utls.CurveID(utls.GREASE_PLACEHOLDER)}, curves...)
	}

	pointFormats := slices.Clone(ja3Spec.PointFormats)
	if len(pointFormats) == 0 {
		pointFormats = []uint8{utls.PointFormatUncompressed}
	}

	sigAlgs := make([]utls.SignatureScheme, 0, len(fp.SignatureAlgorithms))
	if len(fp.SignatureAlgorithms) > 0 {
		for _, s := range fp.SignatureAlgorithms {
			if isGREASEUint16(s) {
				sigAlgs = append(sigAlgs, utls.SignatureScheme(utls.GREASE_PLACEHOLDER))
			} else {
				sigAlgs = append(sigAlgs, utls.SignatureScheme(s))
			}
		}
	} else {
		sigAlgs = slices.Clone(defaultSignatureAlgorithms)
	}

	supportedVersions := make([]uint16, 0, len(fp.SupportedVersions)+2)
	if len(fp.SupportedVersions) > 0 {
		hasGREASEVer := false
		for _, v := range fp.SupportedVersions {
			if isGREASEUint16(v) {
				hasGREASEVer = true
				supportedVersions = append(supportedVersions, utls.GREASE_PLACEHOLDER)
			} else {
				supportedVersions = append(supportedVersions, v)
			}
		}
		if fp.GREASE && !hasGREASEVer {
			supportedVersions = append([]uint16{utls.GREASE_PLACEHOLDER}, supportedVersions...)
		}
	} else {
		if fp.GREASE {
			supportedVersions = append(supportedVersions, utls.GREASE_PLACEHOLDER)
		}
		supportedVersions = append(supportedVersions, utls.VersionTLS13, utls.VersionTLS12)
	}

	compAlgos := slices.Clone(certCompAlgos)
	if len(compAlgos) == 0 {
		compAlgos = []utls.CertCompressionAlgo{utls.CertCompressionBrotli}
	}

	recordLimit := fp.RecordSizeLimit
	if recordLimit == 0 {
		recordLimit = defaultRecordLimit
	}

	alpnCopy := slices.Clone(alpn)
	extIDs := slices.Clone(ja3Spec.Extensions)
	hasSupportedVersionsExt := slices.Contains(extIDs, utls.ExtensionSupportedVersions)
	hasKeyShareExt := slices.Contains(extIDs, utls.ExtensionKeyShare)
	tlsVer := ja3Spec.TLSVersion
	synthesizeTLS13 := tlsVer == utls.VersionTLS13 && !hasSupportedVersionsExt
	grease := fp.GREASE
	permute := fp.PermuteExtensions

	keyShareGroups := selectKeyShareGroups(ja3Spec.Curves, grease)

	clientName := "Custom"
	versionTag := fp.CanonicalKey()[7:19]
	if strings.TrimSpace(fp.Name) != "" {
		versionTag = strings.TrimSpace(fp.Name)
	}

	return utls.ClientHelloID{
		Client:               clientName,
		Version:              versionTag,
		RandomExtensionOrder: permute,
		SpecFactory: func() (utls.ClientHelloSpec, error) {
			exts := make([]utls.TLSExtension, 0, len(extIDs)+4)
			for _, extID := range extIDs {
				exts = append(exts, buildTLSExtension(
					extID,
					curves,
					pointFormats,
					sigAlgs,
					alpnCopy,
					compAlgos,
					recordLimit,
					supportedVersions,
					keyShareGroups,
				))
			}

			if synthesizeTLS13 {
				var synth []utls.TLSExtension
				synth = append(synth, &utls.SupportedVersionsExtension{Versions: slices.Clone(supportedVersions)})
				if !hasKeyShareExt {
					ks := make([]utls.KeyShare, len(keyShareGroups))
					for i, item := range keyShareGroups {
						ks[i] = utls.KeyShare{Group: item.Group, Data: slices.Clone(item.Data)}
					}
					synth = append(synth, &utls.KeyShareExtension{KeyShares: ks})
				}
				insertAt := trailingInsertIndex(exts)
				exts = slices.Insert(exts, insertAt, synth...)
			}

			if grease {
				exts = ensureGREASEExtensions(exts)
			}
			if permute {
				exts = utls.ShuffleChromeTLSExtensions(exts)
			}

			spec := utls.ClientHelloSpec{
				CipherSuites:       slices.Clone(ciphers),
				CompressionMethods: []uint8{utls.CompressionNone},
				Extensions:         exts,
				GetSessionID:       sha256.Sum256,
			}
			if !hasSupportedVersionsExt && !synthesizeTLS13 {
				spec.TLSVersMin = utls.VersionTLS10
				spec.TLSVersMax = tlsVer
			}
			return spec, nil
		},
	}
}

func selectKeyShareGroups(rawCurves []uint16, grease bool) []utls.KeyShare {
	var shares []utls.KeyShare
	if grease {
		shares = append(shares, utls.KeyShare{
			Group: utls.CurveID(utls.GREASE_PLACEHOLDER),
			Data:  []byte{0},
		})
	}

	// Pick supported TLS 1.3 key share curve(s) from the JA3 curves list.
	var addedPrimary bool
	for _, c := range rawCurves {
		cid := utls.CurveID(c)
		switch cid {
		case utls.X25519MLKEM768:
			shares = append(shares, utls.KeyShare{Group: cid})
		case utls.X25519, utls.CurveP256, utls.CurveP384, utls.CurveP521:
			shares = append(shares, utls.KeyShare{Group: cid})
			addedPrimary = true
		}
		if addedPrimary {
			break
		}
	}
	if !addedPrimary {
		shares = append(shares, utls.KeyShare{Group: utls.X25519})
	}
	return shares
}

func buildTLSExtension(
	extID uint16,
	curves []utls.CurveID,
	pointFormats []uint8,
	sigAlgs []utls.SignatureScheme,
	alpn []string,
	compAlgos []utls.CertCompressionAlgo,
	recordLimit uint16,
	supportedVersions []uint16,
	keyShares []utls.KeyShare,
) utls.TLSExtension {
	if isGREASEUint16(extID) {
		return &utls.UtlsGREASEExtension{}
	}

	switch extID {
	case utls.ExtensionServerName:
		return &utls.SNIExtension{}
	case utls.ExtensionStatusRequest:
		return &utls.StatusRequestExtension{}
	case utls.ExtensionSupportedCurves:
		return &utls.SupportedCurvesExtension{Curves: slices.Clone(curves)}
	case utls.ExtensionSupportedPoints:
		return &utls.SupportedPointsExtension{SupportedPoints: slices.Clone(pointFormats)}
	case utls.ExtensionSignatureAlgorithms:
		return &utls.SignatureAlgorithmsExtension{SupportedSignatureAlgorithms: slices.Clone(sigAlgs)}
	case utls.ExtensionALPN:
		return &utls.ALPNExtension{AlpnProtocols: slices.Clone(alpn)}
	case utls.ExtensionStatusRequestV2:
		return &utls.StatusRequestV2Extension{}
	case utls.ExtensionSCT:
		return &utls.SCTExtension{}
	case utls.ExtensionPadding:
		return &utls.UtlsPaddingExtension{GetPaddingLen: utls.BoringPaddingStyle}
	case utls.ExtensionExtendedMasterSecret:
		return &utls.ExtendedMasterSecretExtension{}
	case utls.ExtensionCompressCertificate:
		return &utls.UtlsCompressCertExtension{Algorithms: slices.Clone(compAlgos)}
	case utls.ExtensionRecordSizeLimit:
		return &utls.FakeRecordSizeLimitExtension{Limit: recordLimit}
	case utls.ExtensionDelegatedCredentials:
		return &utls.DelegatedCredentialsExtension{SupportedSignatureAlgorithms: slices.Clone(defaultDelegatedCredAlgos)}
	case utls.ExtensionSessionTicket:
		return &utls.SessionTicketExtension{}
	case utls.ExtensionPreSharedKey:
		return &utls.UtlsPreSharedKeyExtension{}
	case utls.ExtensionEarlyData:
		return &utls.GenericExtension{Id: utls.ExtensionEarlyData}
	case utls.ExtensionSupportedVersions:
		return &utls.SupportedVersionsExtension{Versions: slices.Clone(supportedVersions)}
	case utls.ExtensionCookie:
		return &utls.CookieExtension{}
	case utls.ExtensionPSKModes:
		return &utls.PSKKeyExchangeModesExtension{Modes: []uint8{utls.PskModeDHE}}
	case utls.ExtensionSignatureAlgorithmsCert:
		return &utls.SignatureAlgorithmsCertExtension{SupportedSignatureAlgorithms: slices.Clone(sigAlgs)}
	case utls.ExtensionKeyShare:
		ks := make([]utls.KeyShare, len(keyShares))
		for i, item := range keyShares {
			ks[i] = utls.KeyShare{Group: item.Group, Data: slices.Clone(item.Data)}
		}
		return &utls.KeyShareExtension{KeyShares: ks}
	case utls.ExtensionNextProtoNeg:
		return &utls.NPNExtension{}
	case utls.ExtensionALPSOld:
		return &utls.ApplicationSettingsExtension{SupportedProtocols: []string{"h2"}}
	case utls.ExtensionALPS:
		return &utls.ApplicationSettingsExtensionNew{SupportedProtocols: []string{"h2"}}
	case utls.ExtensionECH:
		return utls.BoringGREASEECH()
	case utls.ExtensionRenegotiationInfo:
		return &utls.RenegotiationInfoExtension{Renegotiation: utls.RenegotiateOnceAsClient}
	default:
		return &utls.GenericExtension{Id: extID}
	}
}

// trailingInsertIndex returns the insertion index immediately before any
// trailing padding or pre_shared_key extensions (RFC 8446 Section 4.2.11).
func trailingInsertIndex(exts []utls.TLSExtension) int {
	insertAt := len(exts)
	for insertAt > 0 {
		switch exts[insertAt-1].(type) {
		case *utls.UtlsPaddingExtension, utls.PreSharedKeyExtension:
			insertAt--
		default:
			return insertAt
		}
	}
	return insertAt
}

func ensureGREASEExtensions(exts []utls.TLSExtension) []utls.TLSExtension {
	greaseCount := 0
	for _, ext := range exts {
		if _, ok := ext.(*utls.UtlsGREASEExtension); ok {
			greaseCount++
		}
	}
	if greaseCount >= 2 {
		return exts
	}
	if len(exts) == 0 {
		return []utls.TLSExtension{&utls.UtlsGREASEExtension{}}
	}
	if _, ok := exts[0].(*utls.UtlsGREASEExtension); !ok {
		exts = append([]utls.TLSExtension{&utls.UtlsGREASEExtension{}}, exts...)
		greaseCount++
		if greaseCount >= 2 {
			return exts
		}
	}

	// Place trailing GREASE right before any trailing padding or PSK extension.
	insertAt := trailingInsertIndex(exts)
	if insertAt <= 1 {
		return exts
	}
	if _, ok := exts[insertAt-1].(*utls.UtlsGREASEExtension); !ok {
		exts = slices.Insert(exts, insertAt, utls.TLSExtension(&utls.UtlsGREASEExtension{}))
	}
	return exts
}
